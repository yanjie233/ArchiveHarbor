// Package service wires durable task state to transfer, archive, media, and billing.
package service

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/yanjie233/ArchiveHarbor/internal/app"
	"github.com/yanjie233/ArchiveHarbor/internal/archive"
	"github.com/yanjie233/ArchiveHarbor/internal/billing"
	"github.com/yanjie233/ArchiveHarbor/internal/config"
	"github.com/yanjie233/ArchiveHarbor/internal/media"
	"github.com/yanjie233/ArchiveHarbor/internal/scheduler"
	"github.com/yanjie233/ArchiveHarbor/internal/telegram"
)

// Transfer is implemented by telegram.Adapter and is injectable for offline deployments/tests.
type Transfer interface {
	Download(context.Context, telegram.Inbound, string, telegram.Progress, telegram.Gate) error
}

// Delivery must invoke App.Deliver (or equivalent) so billing settlement follows delivery.
type Delivery func(context.Context, app.Task, string, string, []telegram.MediaItem, int64, error) error

type Engine struct {
	cfg           config.Config
	store         *billing.Store
	transfer      Transfer
	pool          *scheduler.Pool
	disk          *scheduler.DiskBudget
	mu            sync.Mutex
	gates         map[string]*scheduler.Gate
	active        map[string]context.CancelFunc
	inflight      map[string]bool
	passwords     map[string]string
	passwordUntil map[string]time.Time
	cancelled     map[string]bool
	root          context.Context
	deliver       Delivery
}

func New(cfg config.Config, store *billing.Store, transfer Transfer) *Engine {
	workers := cfg.Runtime.Workers
	if workers < 1 {
		workers = 1
	}
	return &Engine{cfg: cfg, store: store, transfer: transfer, pool: scheduler.NewPool(workers), gates: map[string]*scheduler.Gate{}, active: map[string]context.CancelFunc{}, inflight: map[string]bool{}, passwords: map[string]string{}, passwordUntil: map[string]time.Time{}, cancelled: map[string]bool{}}
}
func (e *Engine) SetDelivery(fn Delivery) { e.mu.Lock(); e.deliver = fn; e.mu.Unlock() }
func (e *Engine) BindApp(a *app.App) {
	if a != nil {
		e.SetDelivery(a.Deliver)
	}
}
func (e *Engine) Run(ctx context.Context) error {
	if e.store == nil {
		return errors.New("billing store is required")
	}
	if err := os.MkdirAll(e.cfg.Storage.WorkDir, 0700); err != nil {
		return err
	}
	if err := e.recover(ctx); err != nil {
		return err
	}
	e.mu.Lock()
	e.root = ctx
	e.disk = scheduler.NewDiskBudget(func() (int64, error) {
		var st syscall.Statfs_t
		err := syscall.Statfs(e.cfg.Storage.WorkDir, &st)
		return int64(st.Bavail) * int64(st.Bsize), err
	}, e.cfg.Limits.DiskReserveBytes)
	e.mu.Unlock()
	defer e.pool.Close()
	tasks, err := e.store.ListTasks(ctx, 0, 100000, 0)
	if err != nil {
		return err
	}
	for _, t := range tasks {
		if t.State == "queued" {
			e.submit(t.ID)
		}
	}
	<-ctx.Done()
	return ctx.Err()
}
func (e *Engine) submit(id string) {
	e.mu.Lock()
	ctx := e.root
	if ctx == nil {
		e.mu.Unlock()
		return
	}
	if e.inflight[id] {
		e.mu.Unlock()
		return
	}
	e.inflight[id] = true
	e.mu.Unlock()
	e.pool.Submit(ctx, func(ctx context.Context) {
		defer func() { e.mu.Lock(); delete(e.inflight, id); e.mu.Unlock() }()
		_ = e.runTask(ctx, id)
	})
}
func id() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
func (e *Engine) gate(id string) *scheduler.Gate {
	e.mu.Lock()
	defer e.mu.Unlock()
	g := e.gates[id]
	if g == nil {
		g = scheduler.NewGate()
		e.gates[id] = g
	}
	return g
}
func (e *Engine) Start(ctx context.Context, in telegram.Inbound) (app.Task, error) {
	if e.store == nil {
		return app.Task{}, errors.New("billing store is required")
	}
	if in.SenderID <= 0 || in.Size <= 0 || in.Document == nil {
		return app.Task{}, errors.New("a downloadable document with a positive size is required")
	}
	if max := e.cfg.Limits.MaxArchiveBytes; max > 0 && in.Size > max {
		return app.Task{}, fmt.Errorf("archive exceeds %d byte limit", max)
	}
	if _, err := e.store.GetUser(ctx, in.SenderID); err != nil {
		if !errors.Is(err, billing.ErrNotFound) && !errors.Is(err, sql.ErrNoRows) {
			return app.Task{}, fmt.Errorf("look up user allowlist membership: %w", err)
		}
		if len(e.cfg.Telegram.AllowedUserIDs) > 0 {
			return app.Task{}, errors.New("user is not on the configured allowlist")
		}
		if err = e.store.AddUser(ctx, in.SenderID, "free"); err != nil {
			return app.Task{}, fmt.Errorf("register user: %w", err)
		}
	}
	tid, err := id()
	if err != nil {
		return app.Task{}, err
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return app.Task{}, err
	}
	name := filepath.Base(in.Filename)
	if name == "." || name == "" {
		name = "archive"
	}
	bt := billing.Task{ID: tid, Name: name, ArchiveBytes: in.Size, State: "password_choice", SourceMetadata: string(raw)}
	if _, err = e.store.Reserve(ctx, in.SenderID, bt, time.Now()); err != nil {
		return app.Task{}, err
	}
	return app.Task{ID: tid, Name: name, Size: in.Size, UserID: in.SenderID, State: "password_choice"}, nil
}
func (e *Engine) ChoosePassword(ctx context.Context, tid, choice, password string) error {
	t, err := e.store.GetTask(ctx, tid)
	if err != nil {
		return err
	}
	if t.State != "password_choice" && t.State != "password_input" {
		return errors.New("task is not waiting for a password choice")
	}
	if choice != "yes" && choice != "no" && choice != "skip" {
		return billing.ErrInvalid
	}
	state := "password_choice"
	if choice == "yes" {
		state = "password_input"
		deadline := time.Now().Add(10 * time.Minute)
		e.mu.Lock()
		e.passwordUntil[tid] = deadline
		e.mu.Unlock()
		go e.expirePassword(tid, deadline)
	} else {
		e.mu.Lock()
		delete(e.passwords, tid)
		delete(e.passwordUntil, tid)
		e.mu.Unlock()
	}
	return e.store.UpdateTaskProgress(ctx, tid, state, t.DownloadedBytes, t.StatusMessageID, t.PromptMessageID, choice, "", t.SourceMetadata)
}
func (e *Engine) Queue(ctx context.Context, tid, choice, password string) error {
	t, err := e.store.GetTask(ctx, tid)
	if err != nil {
		return err
	}
	if choice != "yes" && choice != "no" && choice != "skip" {
		return billing.ErrInvalid
	}
	if choice == "yes" && (strings.TrimSpace(password) == "" || time.Now().After(e.passwordDeadline(tid))) {
		return errors.New("password missing or password entry expired")
	}
	if choice != "yes" {
		password = ""
	}
	e.mu.Lock()
	if choice == "yes" {
		e.passwords[tid] = password
	} else {
		delete(e.passwords, tid)
	}
	delete(e.passwordUntil, tid)
	e.mu.Unlock()
	if err = e.store.UpdateTaskProgress(ctx, tid, "queued", t.DownloadedBytes, t.StatusMessageID, t.PromptMessageID, choice, "", t.SourceMetadata); err != nil {
		e.mu.Lock()
		delete(e.passwords, tid)
		e.mu.Unlock()
		return err
	}
	e.mu.Lock()
	rootReady := e.root != nil
	e.mu.Unlock()
	if rootReady {
		e.submit(tid)
	}
	return nil
}
func (e *Engine) passwordDeadline(id string) time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.passwordUntil[id]
}
func (e *Engine) Cancel(ctx context.Context, tid string) error {
	t, err := e.store.GetTask(ctx, tid)
	if err != nil {
		return err
	}
	e.mu.Lock()
	cancel := e.active[tid]
	e.cancelled[tid] = true
	delete(e.passwords, tid)
	delete(e.passwordUntil, tid)
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if t.State == "queued" || t.State == "password_choice" || t.State == "password_input" {
		if err = e.store.Settle(ctx, tid, 0, "refunded", time.Now()); err != nil && !errors.Is(err, billing.ErrAlreadySettled) {
			return err
		}
		return nil
	}
	return nil
}
func (e *Engine) Pause(tid string)  { e.gate(tid).Pause(time.Minute) }
func (e *Engine) Resume(tid string) { e.gate(tid).Resume() }
func (e *Engine) Profile(ctx context.Context, uid int64) (app.Profile, error) {
	u, err := e.store.GetUser(ctx, uid)
	if err != nil {
		return app.Profile{}, err
	}
	now := time.Now()
	d, err := e.store.Balance(ctx, uid, "daily", "", now)
	if err != nil {
		return app.Profile{}, err
	}
	w, err := e.store.Balance(ctx, uid, "weekly", "", now)
	if err != nil {
		return app.Profile{}, err
	}
	c, err := e.store.Balance(ctx, uid, "checkin", "", now)
	if err != nil {
		return app.Profile{}, err
	}
	mode := "preview"
	if p, x := e.store.Preferences(ctx, uid); x == nil {
		var v struct {
			Mode string `json:"mode"`
		}
		_ = json.Unmarshal(p, &v)
		if v.Mode != "" {
			mode = v.Mode
		}
	}
	unlimited := u.Membership == "admin"
	return app.Profile{UserID: uid, Group: u.Membership, Mode: mode, PremiumUntil: u.PremiumUntil.Format(time.RFC3339), Daily: d.Available, Weekly: w.Available, Checkin: c.Available, Locked: d.Locked, Unlimited: unlimited}, nil
}
func (e *Engine) Checkin(ctx context.Context, uid int64) (int64, error) {
	return e.store.CheckIn(ctx, uid, time.Now())
}
func (e *Engine) SetMode(ctx context.Context, uid int64, mode string) error {
	if mode != "preview" && mode != "lossless" {
		return billing.ErrInvalid
	}
	return e.store.SetPreferences(ctx, uid, map[string]string{"mode": mode})
}
func (e *Engine) ListTasks(ctx context.Context, uid int64, offset int, admin bool) ([]app.Task, error) {
	owner := uid
	if admin {
		owner = 0
	}
	ts, err := e.store.ListTasks(ctx, owner, 10, offset)
	if err != nil {
		return nil, err
	}
	out := make([]app.Task, 0, len(ts))
	for _, t := range ts {
		out = append(out, app.Task{ID: t.ID, Name: t.Name, Size: t.ArchiveBytes, UserID: t.UserID, State: t.State, PasswordMode: t.PasswordMode})
	}
	return out, nil
}
func (e *Engine) Redeem(ctx context.Context, uid int64, code string) error {
	return e.store.RedeemCDK(ctx, code, uid, time.Now())
}
func (e *Engine) isAdmin(uid int64) bool {
	for _, owner := range e.cfg.Telegram.OwnerIDs {
		if owner == uid {
			return true
		}
	}
	if e.store != nil {
		u, err := e.store.GetUser(context.Background(), uid)
		return err == nil && u.Membership == "admin"
	}
	return false
}

func (e *Engine) Admin(ctx context.Context, uid int64, _ string, args []string) (string, error) {
	if !e.isAdmin(uid) {
		return "", errors.New("admin access denied")
	}

	if len(args) == 0 {
		return "用法：/admin cdk <天数> [数量] | limits <free|premium> <日字节> <周字节> | queue <free|premium> <人数> | user <UID> <日字节> <周字节> | workers <数量> | cdks | revoke <CDK> | allow add <UID> | allow list", nil
	}
	toInt := func(i int, min, max int64) (int64, error) {
		if len(args) <= i {
			return 0, billing.ErrInvalid
		}
		v, err := strconv.ParseInt(args[i], 10, 64)
		if err != nil || v < min || (max > 0 && v > max) {
			return 0, billing.ErrInvalid
		}
		return v, nil
	}
	switch args[0] {
	case "cdk":
		days, err := toInt(1, 1, 365)
		if err != nil {
			return "", err
		}
		n := int64(1)
		if len(args) > 2 {
			n, err = toInt(2, 1, 100)
			if err != nil {
				return "", err
			}
		}
		codes, err := e.store.CreateCDKs(ctx, int(n), int(days))
		if err != nil {
			return "", err
		}
		return strings.Join(codes, "\n"), nil
	case "cdks":
		items, err := e.store.ListCDKs(ctx)
		if err != nil {
			return "", err
		}
		var b strings.Builder
		for _, x := range items {
			fmt.Fprintf(&b, "%s %d天 redeemed_by=%d revoked=%t\n", x.Code, x.DurationDays, x.RedeemedBy, x.Revoked)
		}
		return strings.TrimSpace(b.String()), nil
	case "revoke":
		if len(args) != 2 {
			return "", billing.ErrInvalid
		}
		if err := e.store.RevokeCDK(ctx, args[1]); err != nil {
			return "", err
		}
		return "已撤销：" + args[1], nil
	case "allow":
		if len(args) == 3 && args[1] == "add" {
			target, err := toInt(2, 1, 1<<62)
			if err != nil {
				return "", err
			}
			if err = e.store.AddUser(ctx, target, "free"); err != nil {
				return "", err
			}
			return fmt.Sprintf("已添加用户 %d。", target), nil
		}
		if len(args) == 2 && args[1] == "list" {
			users, err := e.store.Users(ctx, 200, 0)
			if err != nil {
				return "", err
			}
			var b strings.Builder
			for _, u := range users {
				fmt.Fprintf(&b, "%d %s\n", u.ID, u.Membership)
			}
			return strings.TrimSpace(b.String()), nil
		}
		return "", billing.ErrInvalid
	case "limits":
		if len(args) != 4 {
			return "", billing.ErrInvalid
		}
		daily, err := toInt(2, 0, 1<<62)
		if err != nil {
			return "", err
		}
		weekly, err := toInt(3, 0, 1<<62)
		if err != nil {
			return "", err
		}
		l, err := e.store.GetSettings(ctx)
		if err != nil {
			return "", err
		}
		switch args[1] {
		case "free":
			l.FreeDaily, l.FreeWeekly = daily, weekly
		case "premium":
			l.PremiumDaily, l.PremiumWeekly = daily, weekly
		default:
			return "", billing.ErrInvalid
		}
		if err = e.store.SetLimits(ctx, l); err != nil {
			return "", err
		}
		return "默认日/周额度已更新。", nil
	case "queue":
		if len(args) != 3 {
			return "", billing.ErrInvalid
		}
		n, err := toInt(2, 0, 100000)
		if err != nil {
			return "", err
		}
		l, err := e.store.GetSettings(ctx)
		if err != nil {
			return "", err
		}
		switch args[1] {
		case "free":
			l.FreeQueue = int(n)
		case "premium":
			l.PremiumQueue = int(n)
		default:
			return "", billing.ErrInvalid
		}
		if err = e.store.SetLimits(ctx, l); err != nil {
			return "", err
		}
		return "用户排队上限已更新。", nil
	case "user":
		if len(args) != 4 {
			return "", billing.ErrInvalid
		}
		target, err := toInt(1, 1, 1<<62)
		if err != nil {
			return "", err
		}
		daily, err := toInt(2, 0, 1<<62)
		if err != nil {
			return "", err
		}
		weekly, err := toInt(3, 0, 1<<62)
		if err != nil {
			return "", err
		}
		if _, err = e.store.GetUser(ctx, target); err != nil {
			return "", err
		}
		if err = e.store.SetMembership(ctx, target, "premium", time.Time{}, daily, weekly, 0); err != nil {
			return "", err
		}
		return fmt.Sprintf("用户 %d 高级版日/周额度已设置。", target), nil
	case "workers":
		n, err := toInt(1, 1, 128)
		if err != nil {
			return "", err
		}
		e.pool.SetLimit(int(n))
		return fmt.Sprintf("全局并发任务数已设置为 %d。", n), nil
	default:
		return "", billing.ErrInvalid
	}
}
func (e *Engine) Finish(ctx context.Context, tid string, charged int64, processErr error) error {
	status := "settled"
	if charged == 0 && processErr != nil {
		status = "refunded"
	}
	return e.store.Settle(ctx, tid, charged, status, time.Now())
}
func (e *Engine) Process(ctx context.Context, t app.Task, mode, password string) ([]telegram.MediaItem, int64, error) {
	items, charged, err := e.process(ctx, t, mode, password)
	return items, charged, err
}
func (e *Engine) process(ctx context.Context, t app.Task, mode, password string) ([]telegram.MediaItem, int64, error) {
	if e.transfer == nil {
		return nil, 0, errors.New("Telegram transfer is not configured")
	}
	bt, err := e.store.GetTask(ctx, t.ID)
	if err != nil {
		return nil, 0, err
	}
	var in telegram.Inbound
	if err = json.Unmarshal([]byte(bt.SourceMetadata), &in); err != nil {
		return nil, 0, err
	}
	dir := filepath.Join(e.cfg.Storage.WorkDir, t.ID)
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, 0, err
	}
	src := filepath.Join(dir, filepath.Base(bt.Name))
	g := e.gate(t.ID)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	e.mu.Lock()
	e.active[t.ID] = cancel
	e.mu.Unlock()
	defer func() { e.mu.Lock(); delete(e.active, t.ID); e.mu.Unlock() }()
	if e.disk != nil {
		if err = e.disk.Reserve(t.ID, bt.ArchiveBytes+e.cfg.Limits.MaxExtractedBytes); err != nil {
			_ = e.store.UpdateTask(ctx, t.ID, "disk_wait", bt.DownloadedBytes)
			return nil, 0, err
		}
		defer e.disk.Release(t.ID)
	}
	progress := func(cur, total int64) { _ = e.store.UpdateTask(ctx, t.ID, "downloading", cur) }
	if err = e.store.UpdateTask(ctx, t.ID, "downloading", bt.DownloadedBytes); err != nil {
		return nil, 0, err
	}
	if err = e.transfer.Download(ctx, in, src, progress, g); err != nil {
		return nil, 0, err
	}
	st, err := os.Stat(src)
	if err != nil {
		return nil, 0, err
	}
	charged := st.Size()
	if err = e.store.UpdateTask(ctx, t.ID, "extracting", charged); err != nil {
		return nil, charged, err
	}
	lim := archive.DefaultLimits()
	if e.cfg.Limits.MaxExtractedBytes > 0 {
		lim.MaxExtractedBytes = e.cfg.Limits.MaxExtractedBytes
	}
	if e.cfg.Limits.MaxSingleFileBytes > 0 {
		lim.MaxSingleFileBytes = e.cfg.Limits.MaxSingleFileBytes
	}
	if e.cfg.Limits.MaxEntries > 0 {
		lim.MaxEntries = e.cfg.Limits.MaxEntries
	}
	lim.MaxCompressionRatio = float64(e.cfg.Limits.MaxCompressionRatio)
	p, err := archive.PlanWithOptions(ctx, []string{src}, lim, archive.Options{SevenZip: e.cfg.Runtime.SevenZip, Password: password})
	if err != nil {
		return nil, charged, err
	}
	if e.disk != nil {
		// The archive has already been downloaded, so its bytes are reflected
		// in statfs free space. Only reserve future extraction output here.
		if err = e.disk.Reserve(t.ID, p.TotalBytes); err != nil {
			return nil, charged, err
		}
	}
	_, err = archive.Extract(ctx, p, filepath.Join(dir, "extracted"), archive.Options{SevenZip: e.cfg.Runtime.SevenZip, Password: password, Pause: g.Wait})
	if err != nil {
		return nil, charged, err
	}
	paths := make([]string, 0, len(p.Entries))
	for _, x := range p.Entries {
		if !x.Directory {
			paths = append(paths, filepath.Join(dir, "extracted", filepath.FromSlash(x.Name)))
		}
	}
	mm := media.Preview
	if mode == "lossless" {
		mm = media.Lossless
	}
	proc := media.Processor{Options: media.Options{FFmpeg: e.cfg.Runtime.FFmpeg, FFprobe: e.cfg.Runtime.FFprobe}}
	items, err := proc.Plan(ctx, paths, mm, filepath.Join(dir, "media"))
	if err != nil {
		return nil, charged, err
	}
	out := make([]telegram.MediaItem, 0, len(items))
	for _, it := range items {
		k := string(it.Type)
		if k == "" {
			k = telegram.MediaDocument
		}
		out = append(out, telegram.MediaItem{Kind: k, Path: it.Path, Filename: filepath.Base(it.OriginalName), MIMEType: it.MIME, Thumbnail: it.Thumbnail, Width: it.Width, Height: it.Height, Duration: int(it.Duration.Seconds())})
	}
	return out, charged, nil
}
func (e *Engine) recover(ctx context.Context) error {
	items, err := e.store.ListTasks(ctx, 0, 100000, 0)
	if err != nil {
		return err
	}
	for _, t := range items {
		if t.SettlementStatus != "locked" {
			continue
		}
		switch t.State {
		case "queued":
			// A queued password is held only in memory. Refunding is safer than
			// rerunning an encrypted archive without its password after restart.
			if t.PasswordMode == "yes" {
				if err = e.store.Settle(ctx, t.ID, 0, "refunded", time.Now()); err != nil && !errors.Is(err, billing.ErrAlreadySettled) {
					return err
				}
			}
		case "downloading", "extracting", "disk_wait", "paused":
			// Remove partial output before retrying: Extract uses O_EXCL and
			// cannot safely resume a half-written work directory.
			if err = os.RemoveAll(filepath.Join(e.cfg.Storage.WorkDir, t.ID)); err != nil {
				return fmt.Errorf("remove partial task workdir %s: %w", t.ID, err)
			}
			if err = e.store.UpdateTask(ctx, t.ID, "queued", t.DownloadedBytes); err != nil {
				return err
			}
		case "password_choice", "password_input":
			// Password prompts and entered passwords are process-local UI state.
			// They cannot be resumed safely after restart, so release their quota
			// reservation instead of leaving an unreachable locked task forever.
			if err = e.store.Settle(ctx, t.ID, 0, "refunded", time.Now()); err != nil && !errors.Is(err, billing.ErrAlreadySettled) {
				return err
			}
		default:
			if err = e.store.Settle(ctx, t.ID, t.DownloadedBytes, "settled", time.Now()); err != nil && !errors.Is(err, billing.ErrAlreadySettled) {
				return err
			}
		}
	}
	return nil
}
func (e *Engine) expirePassword(id string, deadline time.Time) {
	d := time.Until(deadline)
	if d > 0 {
		timer := time.NewTimer(d)
		defer timer.Stop()
		<-timer.C
	}
	e.mu.Lock()
	if !e.passwordUntil[id].Equal(deadline) {
		e.mu.Unlock()
		return
	}
	delete(e.passwordUntil, id)
	delete(e.passwords, id)
	e.mu.Unlock()
	ctx := context.Background()
	t, err := e.store.GetTask(ctx, id)
	if err == nil && t.State == "password_input" {
		_ = e.store.Settle(ctx, id, 0, "refunded", time.Now())
	}
}
func (e *Engine) takePassword(id string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.passwords[id]
	delete(e.passwords, id)
	delete(e.passwordUntil, id)
	return p
}
func (e *Engine) RunTask(ctx context.Context, t app.Task, mode, password string) ([]telegram.MediaItem, int64, error) {
	return e.process(ctx, t, mode, password)
}
func (e *Engine) runTask(ctx context.Context, id string) error {
	bt, err := e.store.GetTask(ctx, id)
	if err != nil {
		return err
	}
	t := app.Task{ID: bt.ID, Name: bt.Name, Size: bt.ArchiveBytes, UserID: bt.UserID, State: bt.State, PasswordMode: bt.PasswordMode}
	mode := "preview"
	if p, x := e.Profile(ctx, bt.UserID); x == nil && p.Mode != "" {
		mode = p.Mode
	}
	password := e.takePassword(id)
	items, charged, processErr := e.Process(ctx, t, mode, password)
	defer func() {
		if cleanupErr := os.RemoveAll(filepath.Join(e.cfg.Storage.WorkDir, id)); cleanupErr != nil {
			// Cleanup is best effort; the task settlement below remains authoritative.
			// Keep the failure visible to operators without exposing archive contents.
			fmt.Printf("archiveharbor: cleanup task %s: %v\n", id, cleanupErr)
		}
	}()
	e.mu.Lock()
	cancelled := e.cancelled[id]
	delete(e.cancelled, id)
	deliver := e.deliver
	e.mu.Unlock()
	if cancelled {
		return e.Finish(context.Background(), id, charged, context.Canceled)
	}
	if processErr != nil && ctx.Err() != nil {
		return e.Finish(context.Background(), id, charged, processErr)
	}
	if deliver != nil {
		return deliver(ctx, t, password, mode, items, charged, processErr)
	}
	return e.Finish(ctx, id, charged, processErr)
}

var _ app.Backend = (*Engine)(nil)
