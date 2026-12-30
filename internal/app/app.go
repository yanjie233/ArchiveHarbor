package app

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yanjie233/ArchiveHarbor/internal/config"
	"github.com/yanjie233/ArchiveHarbor/internal/telegram"
	"github.com/yanjie233/ArchiveHarbor/internal/ui"
)

type Bot interface {
	Start(context.Context, telegram.Handlers) error
	SendText(context.Context, int64, string, []telegram.ButtonRow) (int32, error)
	EditText(context.Context, int64, int32, string, []telegram.ButtonRow) error
	IsMember(context.Context, int64, int64) (bool, error)
	SendMedia(context.Context, int64, telegram.MediaItem, telegram.Progress, telegram.Gate) (telegram.Receipt, error)
	Reuse(context.Context, int64, telegram.Receipt, string) (telegram.Receipt, error)
}
type RuntimeBackend interface{ Run(context.Context) error }
type Task struct {
	ID, Name            string
	Size                int64
	UserID              int64
	State, PasswordMode string
}
type Profile struct {
	UserID                         int64
	Group, Mode, PremiumUntil      string
	Daily, Weekly, Checkin, Locked int64
	Unlimited                      bool
}
type Backend interface {
	Start(context.Context, telegram.Inbound) (Task, error)
	Checkin(context.Context, int64) (int64, error)
	ChoosePassword(context.Context, string, string, string) error
	Queue(context.Context, string, string, string) error
	Cancel(context.Context, string) error
	Profile(context.Context, int64) (Profile, error)
	SetMode(context.Context, int64, string) error
	ListTasks(context.Context, int64, int, bool) ([]Task, error)
	Redeem(context.Context, int64, string) error
	Admin(context.Context, int64, string, []string) (string, error)
	Process(context.Context, Task, string, string) ([]telegram.MediaItem, int64, error)
	Finish(context.Context, string, int64, error) error
}
type pending struct {
	task     Task
	phase    string
	until    time.Time
	promptID int32
}
type App struct {
	cfg     config.Config
	bot     Bot
	service Backend
	mu      sync.Mutex
	pending map[int64]pending
}

func New(cfg config.Config, bot Bot, service Backend) *App {
	return &App{cfg: cfg, bot: bot, service: service, pending: map[int64]pending{}}
}
func (a *App) Run(ctx context.Context) error {
	if a.bot == nil || a.service == nil {
		return errors.New("app bot and backend are required")
	}
	if runtime, ok := a.service.(RuntimeBackend); ok {
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		workerErr := make(chan error, 1)
		go func() { workerErr <- runtime.Run(runCtx) }()
		botErr := a.bot.Start(runCtx, telegram.Handlers{Message: a.HandleMessage, Callback: a.HandleCallback})
		if botErr != nil {
			cancel()
			<-workerErr
			return botErr
		}
		select {
		case err := <-workerErr:
			cancel()
			if err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
			return nil
		case <-ctx.Done():
			cancel()
			<-workerErr
			return ctx.Err()
		}
	}
	return a.bot.Start(ctx, telegram.Handlers{Message: a.HandleMessage, Callback: a.HandleCallback})
}
func (a *App) member(ctx context.Context, uid, chat int64) bool {
	ok, err := a.bot.IsMember(ctx, a.cfg.Telegram.RequiredChannelID, uid)
	if err == nil && ok {
		return true
	}
	_, _ = a.bot.SendText(ctx, chat, "请先订阅指定频道后再使用机器人。", []telegram.ButtonRow{{{Text: "加入频道", URL: a.cfg.Telegram.JoinURL}}})
	return false
}
func (a *App) HandleMessage(ctx context.Context, in telegram.Inbound) {
	if in.SenderID <= 0 || in.ChatID <= 0 || !a.member(ctx, in.SenderID, in.ChatID) {
		return
	}
	text := strings.TrimSpace(in.Text)
	if strings.HasPrefix(text, "/") {
		a.command(ctx, in)
		return
	}
	a.mu.Lock()
	p, waiting := a.pending[in.SenderID]
	a.mu.Unlock()
	if waiting && (p.phase == "choice" || p.phase == "password") && in.Document != nil {
		_, _ = a.bot.SendText(ctx, in.ChatID, "当前已有压缩包任务，请先处理或取消它，再发送下一个压缩包。", nil)
		return
	}
	if waiting && p.phase == "password" {
		if in.Text == "" {
			if in.Document != nil {
				_, _ = a.bot.SendText(ctx, in.ChatID, "请先回复当前密码提示；当前任务处理完后再发送下一个压缩包。", nil)
			}
			return
		}
		if len(in.Text) > 256 {
			_, _ = a.bot.SendText(ctx, in.ChatID, "密码过长，请重新输入（最多 256 个字符）。", nil)
			return
		}
		if in.ReplyToMessageID != p.promptID {
			_, _ = a.bot.SendText(ctx, in.ChatID, "请回复机器人的密码提示消息输入密码。", nil)
			return
		}
		if err := a.service.Queue(ctx, p.task.ID, "yes", in.Text); err != nil {
			if cancelErr := a.service.Cancel(context.Background(), p.task.ID); cancelErr != nil {
				_, _ = a.bot.SendText(ctx, in.ChatID, "密码任务暂时无法排队，请联系管理员；未确认退费。", nil)
			} else {
				_, _ = a.bot.SendText(ctx, in.ChatID, "密码任务已失效或超时，额度已退还，请重新发送压缩包。", nil)
			}
			a.mu.Lock()
			delete(a.pending, in.SenderID)
			a.mu.Unlock()
			return
		}
		a.mu.Lock()
		delete(a.pending, in.SenderID)
		a.mu.Unlock()
		_, _ = a.bot.SendText(ctx, in.ChatID, "已收到密码，任务已排队。", nil)
		return
	}
	if in.Document == nil {
		return
	}
	task, err := a.service.Start(ctx, in)
	if err != nil {
		_, _ = a.bot.SendText(ctx, in.ChatID, "无法创建任务："+err.Error(), nil)
		return
	}
	a.mu.Lock()
	a.pending[in.SenderID] = pending{task: task, phase: "choice"}
	a.mu.Unlock()
	if _, err = a.bot.SendText(ctx, in.ChatID, ui.PasswordQuestion, passwordQuestion(task.ID)); err != nil {
		a.mu.Lock()
		delete(a.pending, in.SenderID)
		a.mu.Unlock()
		_ = a.service.Cancel(context.Background(), task.ID)
		_, _ = a.bot.SendText(ctx, in.ChatID, "无法显示密码选项，任务已取消并退还预占额度。", nil)
	}
}
func (a *App) HandleCallback(ctx context.Context, cb telegram.Callback) {
	if cb.SenderID <= 0 || cb.ChatID <= 0 || !a.member(ctx, cb.SenderID, cb.ChatID) {
		return
	}
	p := strings.SplitN(string(cb.Data), ":", 3)
	if len(p) < 2 {
		return
	}
	switch p[0] {
	case "password":
		if len(p) == 3 {
			a.choose(ctx, cb, p[1], p[2])
		}
	case "cancel":
		if len(p) == 3 {
			switch p[1] {
			case "confirm":
				a.cancel(ctx, cb, p[2])
			case "resume":
				a.resume(ctx, cb, p[2])
			default:
				a.requestCancel(ctx, cb, p[2])
			}
		}
	case "mode":
		if len(p) == 2 && (p[1] == "preview" || p[1] == "lossless") {
			if a.service.SetMode(ctx, cb.SenderID, p[1]) == nil {
				_, _ = a.bot.SendText(ctx, cb.ChatID, "发送模式已更新。", nil)
			}
		}
	case "page":
		if len(p) == 2 {
			n, e := strconv.Atoi(p[1])
			if e == nil {
				a.tasks(ctx, cb.ChatID, cb.SenderID, max(0, n), false)
			}
		}
	case "checkin":
		v, e := a.service.Checkin(ctx, cb.SenderID)
		if e != nil {
			_, _ = a.bot.SendText(ctx, cb.ChatID, "签到失败："+e.Error(), nil)
		} else {
			_, _ = a.bot.SendText(ctx, cb.ChatID, fmt.Sprintf("签到成功，获得 %d 字节额度。", v), nil)
		}
	case "redeem":
		_, _ = a.bot.SendText(ctx, cb.ChatID, "发送 /me CDK_CODE 兑换高级版。", nil)
	}
}
func (a *App) choose(ctx context.Context, cb telegram.Callback, choice, id string) {
	a.mu.Lock()
	v, ok := a.pending[cb.SenderID]
	if !ok || v.task.ID != id || v.phase != "choice" {
		a.mu.Unlock()
		return
	}
	a.mu.Unlock()
	switch choice {
	case "yes":
		if a.service.ChoosePassword(ctx, id, "yes", "") != nil {
			return
		}
		_ = a.bot.EditText(ctx, cb.ChatID, cb.MessageID, "请回复此提示消息发送压缩包密码。密码只用于本次任务。", nil)
		v.phase = "password"
		v.promptID = cb.MessageID
		a.mu.Lock()
		a.pending[cb.SenderID] = v
		a.mu.Unlock()
	case "no", "skip":
		if err := a.service.ChoosePassword(ctx, id, choice, ""); err != nil {
			_ = a.bot.EditText(ctx, cb.ChatID, cb.MessageID, "任务状态已失效，请重新发送压缩包。", nil)
			return
		}
		if err := a.service.Queue(ctx, id, choice, ""); err != nil {
			if cancelErr := a.service.Cancel(context.Background(), id); cancelErr != nil {
				_ = a.bot.EditText(ctx, cb.ChatID, cb.MessageID, "任务暂时无法排队，请联系管理员；未确认退费。", nil)
			} else {
				_ = a.bot.EditText(ctx, cb.ChatID, cb.MessageID, "任务无法排队，额度已退还。", nil)
			}
			return
		}
		a.mu.Lock()
		delete(a.pending, cb.SenderID)
		a.mu.Unlock()
		_ = a.bot.EditText(ctx, cb.ChatID, cb.MessageID, "任务已排队。", nil)
	case "cancel":
		if pauser, supported := a.service.(interface{ Pause(string) }); supported {
			pauser.Pause(id)
		}
		a.mu.Lock()
		v.phase = "cancel"
		v.until = time.Now().Add(time.Minute)
		a.pending[cb.SenderID] = v
		a.mu.Unlock()
		a.cancelPrompt(ctx, cb, id)
		go func(uid int64, id string) {
			timer := time.NewTimer(time.Minute)
			defer timer.Stop()
			<-timer.C
			a.mu.Lock()
			cur, exists := a.pending[uid]
			if exists && cur.task.ID == id && cur.phase == "cancel" {
				delete(a.pending, uid)
				a.mu.Unlock()
				_ = a.service.Cancel(context.Background(), id)
				return
			}
			a.mu.Unlock()
		}(cb.SenderID, id)
	}
}
func passwordQuestion(id string) []telegram.ButtonRow {
	return []telegram.ButtonRow{{{Text: "有密码", Data: "password:yes:" + id}, {Text: "无密码", Data: "password:no:" + id}}, {{Text: "跳过", Data: "password:skip:" + id}, {Text: "取消", Data: "password:cancel:" + id}}}
}

func (a *App) cancelPrompt(ctx context.Context, cb telegram.Callback, id string) {
	_ = a.bot.EditText(ctx, cb.ChatID, cb.MessageID, "确认取消？此确认将在 60 秒后过期。", []telegram.ButtonRow{{{Text: "确认取消", Data: "cancel:confirm:" + id}, {Text: "继续", Data: "cancel:resume:" + id}}})
}
func (a *App) cancel(ctx context.Context, cb telegram.Callback, id string) {
	a.mu.Lock()
	v, ok := a.pending[cb.SenderID]
	if !ok || v.task.ID != id || v.phase != "cancel" || time.Now().After(v.until) {
		a.mu.Unlock()
		return
	}
	delete(a.pending, cb.SenderID)
	a.mu.Unlock()
	if e := a.service.Cancel(ctx, id); e != nil {
		return
	}
	_ = a.bot.EditText(ctx, cb.ChatID, cb.MessageID, "任务已取消。", nil)
}
func (a *App) resume(ctx context.Context, cb telegram.Callback, id string) {
	a.mu.Lock()
	v, ok := a.pending[cb.SenderID]
	if ok && v.task.ID == id && v.phase == "cancel" {
		delete(a.pending, cb.SenderID)
	}
	a.mu.Unlock()
	if ok && v.task.ID == id {
		if resumer, supported := a.service.(interface{ Resume(string) }); supported {
			resumer.Resume(id)
		}
		_ = a.bot.EditText(ctx, cb.ChatID, cb.MessageID, "任务继续。", passwordQuestion(id))
	}
}
func (a *App) requestCancel(ctx context.Context, cb telegram.Callback, id string) {
	a.mu.Lock()
	v, ok := a.pending[cb.SenderID]
	a.mu.Unlock()
	if ok && v.task.ID == id {
		if pauser, supported := a.service.(interface{ Pause(string) }); supported {
			pauser.Pause(id)
		}
		a.cancelPrompt(ctx, cb, id)
	}
}
func (a *App) command(ctx context.Context, in telegram.Inbound) {
	f := strings.Fields(strings.TrimPrefix(strings.TrimSpace(in.Text), "/"))
	if len(f) == 0 {
		return
	}
	cmd := strings.ToLower(strings.SplitN(f[0], "@", 2)[0])
	args := f[1:]
	switch cmd {
	case "start":
		_, _ = a.bot.SendText(ctx, in.ChatID, "发送压缩包开始处理。使用 /me 查看额度、/task 查看任务、/about 查看规则。", nil)
	case "me":
		if len(args) > 0 {
			e := a.service.Redeem(ctx, in.SenderID, args[0])
			msg := "兑换成功。"
			if e != nil {
				msg = "兑换失败：" + e.Error()
			}
			_, _ = a.bot.SendText(ctx, in.ChatID, msg, nil)
			return
		}
		p, e := a.service.Profile(ctx, in.SenderID)
		if e != nil {
			return
		}
		_, _ = a.bot.SendText(ctx, in.ChatID, (ui.Account{UID: p.UserID, Group: p.Group, Mode: p.Mode, PremiumUntil: p.PremiumUntil, Daily: p.Daily, Weekly: p.Weekly, Checkin: p.Checkin, Locked: p.Locked, Unlimited: p.Unlimited}).Text(), []telegram.ButtonRow{{{Text: "签到", Data: "checkin"}, {Text: "兑换 CDK", Data: "redeem"}}, {{Text: "预览", Data: "mode:preview"}, {Text: "无损", Data: "mode:lossless"}}})
	case "task", "tasks":
		a.tasks(ctx, in.ChatID, in.SenderID, 0, false)
	case "admin":
		if !a.isAdmin(in.SenderID) {
			_, _ = a.bot.SendText(ctx, in.ChatID, "无权使用管理员功能。", nil)
			return
		}
		out, e := a.service.Admin(ctx, in.SenderID, strings.Join(args, " "), args)
		if e != nil {
			out = e.Error()
		}
		if out != "" {
			_, _ = a.bot.SendText(ctx, in.ChatID, out, nil)
		}
	case "about":
		_, _ = a.bot.SendText(ctx, in.ChatID, "支持 ZIP、TAR、GZIP、BZIP2、XZ、7Z、RAR 等格式；具备安全路径保护和容量限制。预览按媒体类型发送，无损模式保留原文件字节。", nil)
	}
}
func (a *App) isAdmin(uid int64) bool {
	for _, id := range a.cfg.Telegram.OwnerIDs {
		if id == uid {
			return true
		}
	}
	return false
}
func (a *App) tasks(ctx context.Context, chat, uid int64, offset int, admin bool) {
	if !admin && a.isAdmin(uid) {
		admin = true
	}
	if !admin {
		p, e := a.service.Profile(ctx, uid)
		if e == nil && p.Group == "admin" {
			admin = true
		}
	}
	owner := uid
	if admin {
		owner = 0
	}
	ts, e := a.service.ListTasks(ctx, owner, offset, admin)
	if e != nil {
		return
	}
	if len(ts) == 0 {
		_, _ = a.bot.SendText(ctx, chat, "暂无任务。", nil)
		return
	}
	var b strings.Builder
	for i, t := range ts {
		fmt.Fprintf(&b, "%d. %s — %s (%s)\n", offset+i+1, t.Name, t.ID, t.State)
	}
	_, _ = a.bot.SendText(ctx, chat, b.String(), []telegram.ButtonRow{{{Text: "上一页", Data: fmt.Sprintf("page:%d", max(0, offset-10))}, {Text: "下一页", Data: fmt.Sprintf("page:%d", offset+10)}}})
}
func (a *App) Deliver(ctx context.Context, t Task, password, mode string, items []telegram.MediaItem, charged int64, processErr error) error {
	var first error
	for _, item := range items {
		if first != nil {
			break
		}
		item.Caption = ui.HistoryCaption(t.Name, t.UserID, password)
		_, e := a.bot.SendMedia(ctx, a.cfg.Telegram.HistoryChannelID, item, nil, nil)
		if e != nil {
			if first == nil {
				first = e
			}
			continue
		}
		// Private messages from Bot API may not populate the MTProto peer cache;
		// use a fresh Bot API file upload for the private copy.
		_, e = a.bot.SendMedia(ctx, t.UserID, item, nil, nil)
		if e != nil && first == nil {
			first = e
		}
	}
	if e := a.service.Finish(ctx, t.ID, charged, processErr); first == nil {
		first = e
	}
	return first
}
func (a *App) Process(ctx context.Context, t Task, mode, password string) error {
	items, charged, e := a.service.Process(ctx, t, mode, password)
	return a.Deliver(ctx, t, password, mode, items, charged, e)
}
