package billing

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"sync"
	"time"

	"github.com/yanjie233/ArchiveHarbor/internal/clock"
)

var (
	ErrAlreadySettled = errors.New("task already settled")
	ErrNotFound       = errors.New("not found")
	ErrInsufficient   = errors.New("insufficient quota")
	ErrQueueFull      = errors.New("queue limit reached")
	ErrInvalid        = errors.New("invalid argument")
)

type Limits struct {
	FreeDaily, FreeWeekly, PremiumDaily, PremiumWeekly int64
	FreeQueue, PremiumQueue                            int
}
type Task struct {
	ID                                                    string `json:"id"`
	UserID                                                int64  `json:"user_id"`
	Name                                                  string `json:"name"`
	ArchiveBytes, DownloadedBytes, ChargedBytes           int64
	State, SettlementStatus, PasswordMode, SourceMetadata string
	StatusMessageID, PromptMessageID                      int64
	LockedCheckin, LockedDaily, LockedWeekly              int64
	DailyKey, WeeklyKey, CheckinKey                       string
	CreatedAt, UpdatedAt                                  time.Time
}
type BalanceInfo struct{ Capacity, Used, Locked, Available int64 }
type User struct {
	ID                      int64
	Membership              string
	PremiumUntil            time.Time
	DailyLimit, WeeklyLimit int64
	QueueLimit              int
}
type LedgerEntry struct {
	ID                            int64
	UserID                        int64
	TaskID, Kind, PeriodKey, Note string
	Amount                        int64
	CreatedAt                     time.Time
}
type CDK struct {
	Code         string
	DurationDays int
	RedeemedBy   int64
	CreatedAt    time.Time
	Revoked      bool
}
type Store struct {
	db        *sql.DB
	limits    Limits // defaults used only when initializing durable settings
	mu        sync.Mutex
	userLocks map[int64]*sync.Mutex
}

func New(db *sql.DB, l Limits) (*Store, error) {
	if db == nil {
		return nil, ErrInvalid
	}
	s := &Store{db: db, limits: l, userLocks: map[int64]*sync.Mutex{}}
	_, e := db.Exec(`PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS users(user_id INTEGER PRIMARY KEY,membership TEXT NOT NULL DEFAULT 'free',premium_until INTEGER NOT NULL DEFAULT 0,daily_limit INTEGER NOT NULL DEFAULT 0,weekly_limit INTEGER NOT NULL DEFAULT 0,queue_limit INTEGER NOT NULL DEFAULT 0,preferences TEXT NOT NULL DEFAULT '{}');
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS buckets(user_id INTEGER NOT NULL,kind TEXT NOT NULL,period_key TEXT NOT NULL,capacity INTEGER NOT NULL,used INTEGER NOT NULL DEFAULT 0 CHECK(used>=0),locked INTEGER NOT NULL DEFAULT 0 CHECK(locked>=0),PRIMARY KEY(user_id,kind,period_key));
CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,user_id INTEGER NOT NULL,name TEXT NOT NULL,archive_bytes INTEGER NOT NULL,downloaded_bytes INTEGER NOT NULL DEFAULT 0,charged_bytes INTEGER NOT NULL DEFAULT 0,state TEXT NOT NULL,settlement_status TEXT NOT NULL,password_mode TEXT NOT NULL DEFAULT '',source_metadata TEXT NOT NULL DEFAULT '',status_message_id INTEGER NOT NULL DEFAULT 0,prompt_message_id INTEGER NOT NULL DEFAULT 0,locked_checkin INTEGER NOT NULL DEFAULT 0,locked_daily INTEGER NOT NULL DEFAULT 0,locked_weekly INTEGER NOT NULL DEFAULT 0,daily_key TEXT NOT NULL,weekly_key TEXT NOT NULL,checkin_key TEXT NOT NULL,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS tasks_user_state ON tasks(user_id,state);
CREATE TABLE IF NOT EXISTS checkins(user_id INTEGER NOT NULL,period_key TEXT NOT NULL,amount INTEGER NOT NULL,PRIMARY KEY(user_id,period_key));
CREATE TABLE IF NOT EXISTS ledger(id INTEGER PRIMARY KEY AUTOINCREMENT,user_id INTEGER NOT NULL,task_id TEXT NOT NULL DEFAULT '',kind TEXT NOT NULL,period_key TEXT NOT NULL DEFAULT '',amount INTEGER NOT NULL,note TEXT NOT NULL DEFAULT '',created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS cdks(code TEXT PRIMARY KEY,duration_days INTEGER NOT NULL,redeemed_by INTEGER NOT NULL DEFAULT 0,created_at INTEGER NOT NULL,revoked INTEGER NOT NULL DEFAULT 0);`)
	if e != nil {
		return nil, e
	}
	_, e = db.Exec(`INSERT OR IGNORE INTO settings(key,value) VALUES ('free_daily',?),('free_weekly',?),('premium_daily',?),('premium_weekly',?),('free_queue',?),('premium_queue',?)`, l.FreeDaily, l.FreeWeekly, l.PremiumDaily, l.PremiumWeekly, l.FreeQueue, l.PremiumQueue)
	return s, e
}
func (s *Store) tx(ctx context.Context, fn func(*sql.Conn) error) error {
	c, e := s.db.Conn(ctx)
	if e != nil {
		return e
	}
	defer c.Close()
	if _, e = c.ExecContext(ctx, "BEGIN IMMEDIATE"); e != nil {
		return e
	}
	if e = fn(c); e != nil {
		_, _ = c.ExecContext(ctx, "ROLLBACK")
		return e
	}
	_, e = c.ExecContext(ctx, "COMMIT")
	return e
}
func (s *Store) lock(uid int64) func() {
	s.mu.Lock()
	m := s.userLocks[uid]
	if m == nil {
		m = &sync.Mutex{}
		s.userLocks[uid] = m
	}
	s.mu.Unlock()
	m.Lock()
	return m.Unlock
}
func dayKey(t time.Time) string  { return clock.DayKey(t) }
func weekKey(t time.Time) string { return clock.WeekKey(t) }
func readSettings(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) (Limits, error) {
	var l Limits
	vals := []any{&l.FreeDaily, &l.FreeWeekly, &l.PremiumDaily, &l.PremiumWeekly, &l.FreeQueue, &l.PremiumQueue}
	keys := []string{"free_daily", "free_weekly", "premium_daily", "premium_weekly", "free_queue", "premium_queue"}
	for i, k := range keys {
		var raw string
		if e := q.QueryRowContext(ctx, "SELECT value FROM settings WHERE key=?", k).Scan(&raw); e != nil {
			return l, e
		}
		if _, e := fmt.Sscan(raw, vals[i]); e != nil {
			return l, e
		}
	}
	return l, nil
}
func limitsForQuery(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, uid int64, now time.Time) (User, error) {
	var u User
	var pu int64
	e := q.QueryRowContext(ctx, "SELECT user_id,membership,premium_until,daily_limit,weekly_limit,queue_limit FROM users WHERE user_id=?", uid).Scan(&u.ID, &u.Membership, &pu, &u.DailyLimit, &u.WeeklyLimit, &u.QueueLimit)
	if e != nil {
		return u, e
	}
	if pu > 0 {
		u.PremiumUntil = time.Unix(pu, 0)
	}
	l, e := readSettings(ctx, q)
	if e != nil {
		return u, e
	}
	applyLimits(&u, l, now)
	return u, nil
}
func applyLimits(u *User, l Limits, now time.Time) {
	premium := u.Membership == "premium" && (u.PremiumUntil.IsZero() || u.PremiumUntil.After(now)) || u.Membership == "admin"
	if u.Membership == "admin" {
		u.DailyLimit = math.MaxInt64
		u.WeeklyLimit = math.MaxInt64
		u.QueueLimit = math.MaxInt32
	} else if premium {
		if u.DailyLimit <= 0 {
			u.DailyLimit = l.PremiumDaily
		}
		if u.WeeklyLimit <= 0 {
			u.WeeklyLimit = l.PremiumWeekly
		}
		if u.QueueLimit <= 0 {
			u.QueueLimit = l.PremiumQueue
		}
	} else {
		u.DailyLimit = l.FreeDaily
		u.WeeklyLimit = l.FreeWeekly
		u.QueueLimit = l.FreeQueue
	}
}
func (s *Store) limitsFor(ctx context.Context, uid int64, now time.Time) (User, error) {
	return limitsForQuery(ctx, s.db, uid, now)
}
func validLimits(l Limits) bool {
	return l.FreeDaily >= 0 && l.FreeWeekly >= 0 && l.PremiumDaily >= 0 && l.PremiumWeekly >= 0 && l.FreeQueue >= 0 && l.PremiumQueue >= 0
}
func (s *Store) GetSettings(ctx context.Context) (Limits, error) { return readSettings(ctx, s.db) }
func (s *Store) SetLimits(ctx context.Context, l Limits) error {
	if !validLimits(l) {
		return ErrInvalid
	}
	return s.tx(ctx, func(c *sql.Conn) error {
		vals := []any{l.FreeDaily, l.FreeWeekly, l.PremiumDaily, l.PremiumWeekly, l.FreeQueue, l.PremiumQueue}
		keys := []string{"free_daily", "free_weekly", "premium_daily", "premium_weekly", "free_queue", "premium_queue"}
		for i, k := range keys {
			if _, e := c.ExecContext(ctx, "INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", k, fmt.Sprint(vals[i])); e != nil {
				return e
			}
		}
		return nil
	})
}
func (s *Store) SetSetting(ctx context.Context, key, value string) error {
	if key != "limits" {
		return ErrInvalid
	}
	var l Limits
	if _, e := fmt.Sscanf(value, "%d,%d,%d,%d,%d,%d", &l.FreeDaily, &l.FreeWeekly, &l.PremiumDaily, &l.PremiumWeekly, &l.FreeQueue, &l.PremiumQueue); e != nil || !validLimits(l) {
		return ErrInvalid
	}
	return s.SetLimits(ctx, l)
}
func (s *Store) Users(ctx context.Context, limit, offset int) ([]User, error) {
	if limit < 1 {
		limit = 100
	}
	rows, e := s.db.QueryContext(ctx, "SELECT user_id,membership,premium_until,daily_limit,weekly_limit,queue_limit FROM users ORDER BY user_id LIMIT ? OFFSET ?", limit, offset)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []User{}
	for rows.Next() {
		var u User
		var until int64
		if e = rows.Scan(&u.ID, &u.Membership, &until, &u.DailyLimit, &u.WeeklyLimit, &u.QueueLimit); e != nil {
			return nil, e
		}
		if until > 0 {
			u.PremiumUntil = time.Unix(until, 0)
		}
		out = append(out, u)
	}
	return out, rows.Err()
}
func (s *Store) IsAllowed(ctx context.Context, id int64) (bool, error) {
	var n int
	e := s.db.QueryRowContext(ctx, "SELECT 1 FROM users WHERE user_id=?", id).Scan(&n)
	if errors.Is(e, sql.ErrNoRows) {
		return false, nil
	}
	return e == nil, e
}
func (s *Store) AddUser(ctx context.Context, id int64, membership string) error {
	if id <= 0 {
		return ErrInvalid
	}
	if membership != "free" && membership != "premium" && membership != "admin" {
		return ErrInvalid
	}
	return s.tx(ctx, func(c *sql.Conn) error {
		if _, e := c.ExecContext(ctx, "INSERT INTO users(user_id,membership) VALUES(?,?) ON CONFLICT(user_id) DO NOTHING", id, membership); e != nil {
			return e
		}
		if membership == "admin" {
			_, e := c.ExecContext(ctx, "UPDATE users SET membership='admin',premium_until=0,daily_limit=0,weekly_limit=0,queue_limit=0 WHERE user_id=?", id)
			return e
		}
		return nil
	})
}
func (s *Store) GetUser(ctx context.Context, id int64) (User, error) {
	var u User
	var pu int64
	var q int
	e := s.db.QueryRowContext(ctx, "SELECT user_id,membership,premium_until,daily_limit,weekly_limit,queue_limit FROM users WHERE user_id=?", id).Scan(&u.ID, &u.Membership, &pu, &u.DailyLimit, &u.WeeklyLimit, &q)
	u.QueueLimit = q
	u.PremiumUntil = time.Unix(pu, 0)
	return u, e
}
func (s *Store) SetMembership(ctx context.Context, id int64, membership string, until time.Time, daily, weekly int64, queue int) error {
	if membership != "free" && membership != "premium" && membership != "admin" {
		return ErrInvalid
	}
	return s.tx(ctx, func(c *sql.Conn) error {
		r, e := c.ExecContext(ctx, "UPDATE users SET membership=?,premium_until=?,daily_limit=?,weekly_limit=?,queue_limit=? WHERE user_id=?", membership, until.Unix(), daily, weekly, queue, id)
		if e != nil {
			return e
		}
		n, _ := r.RowsAffected()
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}
func (s *Store) CheckIn(ctx context.Context, id int64, now time.Time) (int64, error) {
	amount, err := rand.Int(rand.Reader, big.NewInt(1_900_000_001))
	if err != nil {
		return 0, err
	}
	awarded := amount.Int64() + 100_000_000
	if err = s.addCheckin(ctx, id, awarded, now, true); err != nil {
		return 0, err
	}
	return awarded, nil
}
func (s *Store) AddCheckin(ctx context.Context, id, amount int64, now time.Time) error {
	return s.addCheckin(ctx, id, amount, now, false)
}
func (s *Store) addCheckin(ctx context.Context, id, amount int64, now time.Time, public bool) error {
	if id <= 0 || amount < 0 || (public && (amount < 100_000_000 || amount > 2_000_000_000)) {
		return ErrInvalid
	}
	day, week := dayKey(now), weekKey(now)
	return s.tx(ctx, func(c *sql.Conn) error {
		var exists int
		if e := c.QueryRowContext(ctx, "SELECT 1 FROM users WHERE user_id=?", id).Scan(&exists); e != nil {
			return e
		}
		if _, e := c.ExecContext(ctx, "INSERT INTO checkins VALUES(?,?,?)", id, day, amount); e != nil {
			return e
		}
		if _, e := c.ExecContext(ctx, "INSERT INTO buckets(user_id,kind,period_key,capacity) VALUES(?,'checkin',?,?) ON CONFLICT(user_id,kind,period_key) DO UPDATE SET capacity=capacity+excluded.capacity", id, week, amount); e != nil {
			return e
		}
		_, e := c.ExecContext(ctx, "INSERT INTO ledger(user_id,kind,period_key,amount,created_at) VALUES(?,'checkin',?,?,?)", id, day, amount, now.Unix())
		return e
	})
}
func (s *Store) ensureBucket(ctx context.Context, c *sql.Conn, id int64, kind, key string, capacity int64) error {
	if kind == "checkin" {
		_, e := c.ExecContext(ctx, "INSERT INTO buckets(user_id,kind,period_key,capacity) VALUES(?,?,?,?) ON CONFLICT(user_id,kind,period_key) DO NOTHING", id, kind, key, capacity)
		return e
	}
	_, e := c.ExecContext(ctx, "INSERT INTO buckets(user_id,kind,period_key,capacity) VALUES(?,?,?,?) ON CONFLICT(user_id,kind,period_key) DO UPDATE SET capacity=excluded.capacity", id, kind, key, capacity)
	return e
}
func (s *Store) Reserve(ctx context.Context, id int64, t Task, now time.Time) (Task, error) {
	return s.reserveAt(ctx, id, t.ArchiveBytes, t, now)
}
func (s *Store) ReserveFor(ctx context.Context, id, amount int64, t Task, now time.Time) (Task, error) {
	return s.reserveAt(ctx, id, amount, t, now)
}
func (s *Store) ReserveAt(ctx context.Context, id int64, amount int64, t Task, now time.Time) error {
	_, e := s.reserveAt(ctx, id, amount, t, now)
	return e
}
func (s *Store) reserveAt(ctx context.Context, id int64, amount int64, t Task, now time.Time) (Task, error) {
	if amount < 0 || t.ID == "" || id <= 0 || amount != t.ArchiveBytes {
		return Task{}, ErrInvalid
	}
	unlock := s.lock(id)
	defer unlock()
	dk, wk, ck := dayKey(now), weekKey(now), weekKey(now)
	var out Task
	e := s.tx(ctx, func(c *sql.Conn) error {
		u, err := limitsForQuery(ctx, c, id, now)
		if err != nil {
			return err
		}
		var active int
		err = c.QueryRowContext(ctx, "SELECT COUNT(*) FROM tasks WHERE user_id=? AND settlement_status='locked'", id).Scan(&active)
		if err != nil {
			return err
		}
		if active >= u.QueueLimit {
			return ErrQueueFull
		}
		if err = s.ensureBucket(ctx, c, id, "daily", dk, u.DailyLimit); err != nil {
			return err
		}
		if err = s.ensureBucket(ctx, c, id, "weekly", wk, u.WeeklyLimit); err != nil {
			return err
		}
		if err = s.ensureBucket(ctx, c, id, "checkin", ck, 0); err != nil {
			return err
		}
		var dc, du, dl, wc, wu, wl, cc, cu, cl int64
		for _, x := range []struct {
			k                 string
			cap, used, locked *int64
		}{{"daily", &dc, &du, &dl}, {"weekly", &wc, &wu, &wl}, {"checkin", &cc, &cu, &cl}} {
			key := wk
			if x.k == "daily" {
				key = dk
			}
			if err = c.QueryRowContext(ctx, "SELECT capacity,used,locked FROM buckets WHERE user_id=? AND kind=? AND period_key=?", id, x.k, key).Scan(x.cap, x.used, x.locked); err != nil {
				return err
			}
		}
		avail := min64(max64(0, dc-du-dl), max64(0, wc-wu-wl)) + max64(0, cc-cu-cl)
		if amount > avail {
			return ErrInsufficient
		}
		ch := min64(amount, max64(0, cc-cu-cl))
		rest := amount - ch
		if rest > max64(0, dc-du-dl) || rest > max64(0, wc-wu-wl) {
			return ErrInsufficient
		}
		if ch > 0 {
			if _, err = c.ExecContext(ctx, "UPDATE buckets SET locked=locked+? WHERE user_id=? AND kind='checkin' AND period_key=?", ch, id, ck); err != nil {
				return err
			}
		}
		if rest > 0 {
			if _, err = c.ExecContext(ctx, "UPDATE buckets SET locked=locked+? WHERE user_id=? AND kind='daily' AND period_key=?", rest, id, dk); err != nil {
				return err
			}
			if _, err = c.ExecContext(ctx, "UPDATE buckets SET locked=locked+? WHERE user_id=? AND kind='weekly' AND period_key=?", rest, id, wk); err != nil {
				return err
			}
		}
		state := t.State
		if state == "" {
			state = "queued"
		}
		if state == "done" || state == "cancelled" || state == "error" {
			return ErrInvalid
		}
		ts := now.Unix()
		_, err = c.ExecContext(ctx, `INSERT INTO tasks(id,user_id,name,archive_bytes,downloaded_bytes,charged_bytes,state,settlement_status,password_mode,source_metadata,status_message_id,prompt_message_id,locked_checkin,locked_daily,locked_weekly,daily_key,weekly_key,checkin_key,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, t.ID, id, t.Name, t.ArchiveBytes, t.DownloadedBytes, 0, state, "locked", t.PasswordMode, t.SourceMetadata, t.StatusMessageID, t.PromptMessageID, ch, rest, rest, dk, wk, ck, ts, ts)
		if err != nil {
			return err
		}
		_, err = c.ExecContext(ctx, "INSERT INTO ledger(user_id,task_id,kind,amount,note,created_at) VALUES(?,?,?,?,?,?)", id, t.ID, "reserve", amount, "task reservation", ts)
		out = t
		out.UserID = id
		out.State = state
		out.SettlementStatus = "locked"
		out.LockedCheckin = ch
		out.LockedDaily = rest
		out.LockedWeekly = rest
		out.DailyKey = dk
		out.WeeklyKey = wk
		out.CheckinKey = ck
		out.CreatedAt = now
		out.UpdatedAt = now
		return err
	})
	return out, e
}
func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
func (s *Store) scanTask(row interface{ Scan(...any) error }) (Task, error) {
	var t Task
	var cr, up int64
	e := row.Scan(&t.ID, &t.UserID, &t.Name, &t.ArchiveBytes, &t.DownloadedBytes, &t.ChargedBytes, &t.State, &t.SettlementStatus, &t.PasswordMode, &t.SourceMetadata, &t.StatusMessageID, &t.PromptMessageID, &t.LockedCheckin, &t.LockedDaily, &t.LockedWeekly, &t.DailyKey, &t.WeeklyKey, &t.CheckinKey, &cr, &up)
	t.CreatedAt = time.Unix(cr, 0)
	t.UpdatedAt = time.Unix(up, 0)
	return t, e
}

const taskCols = "id,user_id,name,archive_bytes,downloaded_bytes,charged_bytes,state,settlement_status,password_mode,source_metadata,status_message_id,prompt_message_id,locked_checkin,locked_daily,locked_weekly,daily_key,weekly_key,checkin_key,created_at,updated_at"

func (s *Store) GetTask(ctx context.Context, id string) (Task, error) {
	return s.scanTask(s.db.QueryRowContext(ctx, "SELECT "+taskCols+" FROM tasks WHERE id=?", id))
}
func (s *Store) Settle(ctx context.Context, id string, charged int64, status string, now time.Time) error {
	if status != "settled" && status != "refunded" {
		return ErrInvalid
	}
	return s.tx(ctx, func(c *sql.Conn) error {
		var t Task
		t, e := s.scanTask(c.QueryRowContext(ctx, "SELECT "+taskCols+" FROM tasks WHERE id=?", id))
		if e != nil {
			return e
		}
		if t.SettlementStatus != "locked" {
			return ErrAlreadySettled
		}
		charge := charged
		lockedTotal := t.LockedCheckin + t.LockedDaily
		if charge < 0 || charge > lockedTotal {
			return ErrInvalid
		}
		refund := lockedTotal - charge
		for _, b := range []struct {
			k, key     string
			lock, keep int64
		}{{"checkin", t.CheckinKey, t.LockedCheckin, min64(charge, t.LockedCheckin)}, {"daily", t.DailyKey, t.LockedDaily, max64(0, charge-t.LockedCheckin)}, {"weekly", t.WeeklyKey, t.LockedWeekly, max64(0, charge-t.LockedCheckin)}} {
			if b.lock == 0 {
				continue
			}
			keep := b.keep
			if b.k == "weekly" {
				keep = max64(0, charge-t.LockedCheckin)
			}
			used := keep
			if b.k == "checkin" {
				used = min64(charge, t.LockedCheckin)
			}
			r, e := c.ExecContext(ctx, "UPDATE buckets SET locked=locked-?,used=used+? WHERE user_id=? AND kind=? AND period_key=? AND locked>=?", b.lock, used, t.UserID, b.k, b.key, b.lock)
			if e != nil {
				return e
			}
			n, e := r.RowsAffected()
			if e != nil {
				return e
			}
			if n != 1 {
				return ErrInvalid
			}
		}
		final := "settled"
		if status == "refunded" {
			final = "refunded"
		}
		r, e := c.ExecContext(ctx, "UPDATE tasks SET settlement_status=?,charged_bytes=?,state=CASE WHEN ?='refunded' THEN 'cancelled' ELSE 'done' END,updated_at=? WHERE id=? AND settlement_status='locked'", final, charge, status, now.Unix(), id)
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e != nil {
			return e
		}
		if n != 1 {
			return ErrAlreadySettled
		}
		_, e = c.ExecContext(ctx, "INSERT INTO ledger(user_id,task_id,kind,amount,note,created_at) VALUES(?,?,?,?,?,?)", t.UserID, id, status, charge, fmt.Sprintf("charged=%d refund=%d", charge, refund), now.Unix())
		return e
	})
}
func (s *Store) Balance(ctx context.Context, id int64, kind, key string, now time.Time) (BalanceInfo, error) {
	if kind == "daily" && key == "" {
		key = dayKey(now)
	}
	if kind == "weekly" && key == "" {
		key = weekKey(now)
	}
	if kind == "checkin" && key == "" {
		key = weekKey(now)
	}
	if kind == "daily" || kind == "weekly" {
		var cap int64
		err := s.tx(ctx, func(c *sql.Conn) error {
			u, e := limitsForQuery(ctx, c, id, now)
			if e != nil {
				return e
			}
			cap = u.DailyLimit
			if kind == "weekly" {
				cap = u.WeeklyLimit
			}
			return s.ensureBucket(ctx, c, id, kind, key, cap)
		})
		if err != nil {
			return BalanceInfo{}, err
		}
	}
	var b BalanceInfo
	err := s.db.QueryRowContext(ctx, "SELECT capacity,used,locked FROM buckets WHERE user_id=? AND kind=? AND period_key=?", id, kind, key).Scan(&b.Capacity, &b.Used, &b.Locked)
	if errors.Is(err, sql.ErrNoRows) {
		return BalanceInfo{}, nil
	}
	b.Available = max64(0, b.Capacity-b.Used-b.Locked)
	return b, err
}
func (s *Store) Recover(ctx context.Context, now time.Time) error {
	tasks, e := s.ListTasks(ctx, 0, 100000, 0)
	if e != nil {
		return e
	}
	for _, t := range tasks {
		if t.SettlementStatus != "locked" {
			continue
		}
		charge := t.DownloadedBytes
		if t.State == "done" || t.State == "sending" || t.State == "extracting" {
			charge = t.ArchiveBytes
		}
		if t.State == "password_input" || t.State == "password_choice" {
			charge = 0
		}
		terminal := t.State == "queued" || t.State == "password_choice" || t.State == "password_input" || t.State == "disk_wait"
		status := "settled"
		if terminal {
			status = "refunded"
		}
		if e = s.Settle(ctx, t.ID, charge, status, now); e != nil && !errors.Is(e, ErrAlreadySettled) {
			return e
		}
	}
	return nil
}
func (s *Store) UpdateTaskProgress(ctx context.Context, id, state string, downloaded, statusMessage, promptMessage int64, passwordMode, password, metadata string) error {
	r, e := s.db.ExecContext(ctx, "UPDATE tasks SET state=?,downloaded_bytes=max(downloaded_bytes,?),status_message_id=?,prompt_message_id=?,password_mode=?,source_metadata=?,updated_at=? WHERE id=? AND settlement_status='locked'", state, downloaded, statusMessage, promptMessage, passwordMode, metadata, time.Now().Unix(), id)
	if e != nil {
		return e
	}
	n, _ := r.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
func (s *Store) Ledger(ctx context.Context, user int64, limit, offset int) ([]LedgerEntry, error) {
	if limit < 1 {
		limit = 100
	}
	rows, e := s.db.QueryContext(ctx, "SELECT id,user_id,task_id,kind,period_key,amount,note,created_at FROM ledger WHERE (?=0 OR user_id=?) ORDER BY id DESC LIMIT ? OFFSET ?", user, user, limit, offset)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []LedgerEntry{}
	for rows.Next() {
		var x LedgerEntry
		var ts int64
		if e = rows.Scan(&x.ID, &x.UserID, &x.TaskID, &x.Kind, &x.PeriodKey, &x.Amount, &x.Note, &ts); e != nil {
			return nil, e
		}
		x.CreatedAt = time.Unix(ts, 0)
		out = append(out, x)
	}
	return out, rows.Err()
}
func (s *Store) UpdateTask(ctx context.Context, id, state string, downloaded int64) error {
	valid := map[string]bool{"queued": true, "password_choice": true, "password_input": true, "disk_wait": true, "downloading": true, "extracting": true, "sending": true, "paused": true, "done": true, "cancelled": true, "error": true}
	if !valid[state] || downloaded < 0 {
		return ErrInvalid
	}
	r, e := s.db.ExecContext(ctx, "UPDATE tasks SET state=?,downloaded_bytes=max(downloaded_bytes,?),updated_at=? WHERE id=? AND settlement_status='locked'", state, downloaded, time.Now().Unix(), id)
	if e != nil {
		return e
	}
	n, _ := r.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
func (s *Store) SetPreferences(ctx context.Context, id int64, p any) error {
	var raw string
	if text, ok := p.(json.RawMessage); ok {
		raw = string(text)
	} else if text, ok := p.(string); ok {
		raw = text
	} else {
		b, err := json.Marshal(p)
		if err != nil {
			return err
		}
		raw = string(b)
	}
	if !json.Valid([]byte(raw)) {
		return ErrInvalid
	}
	r, e := s.db.ExecContext(ctx, "UPDATE users SET preferences=? WHERE user_id=?", raw, id)
	if e != nil {
		return e
	}
	n, _ := r.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
func (s *Store) Preferences(ctx context.Context, id int64) (json.RawMessage, error) {
	var p string
	e := s.db.QueryRowContext(ctx, "SELECT preferences FROM users WHERE user_id=?", id).Scan(&p)
	return json.RawMessage(p), e
}
func (s *Store) CreateCDKs(ctx context.Context, n, days int) ([]string, error) {
	if n < 1 || days < 1 || days > 365 {
		return nil, ErrInvalid
	}
	if n > 10000 {
		return nil, ErrInvalid
	}
	codes := make([]string, n)
	e := s.tx(ctx, func(c *sql.Conn) error {
		for i := range codes {
			b := make([]byte, 6)
			if _, e := rand.Read(b); e != nil {
				return e
			}
			codes[i] = strings.ToUpper(hex.EncodeToString(b))
			if _, e := c.ExecContext(ctx, "INSERT INTO cdks(code,duration_days,created_at) VALUES(?,?,?)", codes[i], days, time.Now().Unix()); e != nil {
				return e
			}
		}
		return nil
	})
	return codes, e
}
func (s *Store) RedeemCDK(ctx context.Context, code string, user int64, now time.Time) error {
	if user <= 0 {
		return ErrInvalid
	}
	return s.tx(ctx, func(c *sql.Conn) error {
		var days int
		var redeemed, revoked int
		e := c.QueryRowContext(ctx, "SELECT duration_days,redeemed_by,revoked FROM cdks WHERE code=?", code).Scan(&days, &redeemed, &revoked)
		if e != nil {
			return e
		}
		if redeemed != 0 || revoked != 0 {
			return ErrInvalid
		}
		r, e := c.ExecContext(ctx, "UPDATE cdks SET redeemed_by=? WHERE code=? AND redeemed_by=0 AND revoked=0", user, code)
		if e != nil {
			return e
		}
		n, _ := r.RowsAffected()
		if n != 1 {
			return ErrInvalid
		}
		var until int64
		var membership string
		e = c.QueryRowContext(ctx, "SELECT premium_until,membership FROM users WHERE user_id=?", user).Scan(&until, &membership)
		if e != nil {
			return e
		}
		base := now.Unix()
		if until > base {
			base = until
		}
		_, e = c.ExecContext(ctx, "UPDATE users SET membership='premium',premium_until=? WHERE user_id=?", time.Unix(base, 0).AddDate(0, 0, days).Unix(), user)
		return e
	})
}
func (s *Store) RevokeCDK(ctx context.Context, code string) error {
	r, e := s.db.ExecContext(ctx, "UPDATE cdks SET revoked=1 WHERE code=? AND redeemed_by=0", code)
	if e != nil {
		return e
	}
	n, _ := r.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
func (s *Store) ListCDKs(ctx context.Context) ([]CDK, error) {
	rows, e := s.db.QueryContext(ctx, "SELECT code,duration_days,redeemed_by,created_at,revoked FROM cdks ORDER BY created_at,code")
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []CDK
	for rows.Next() {
		var x CDK
		var ts int64
		var r int
		e = rows.Scan(&x.Code, &x.DurationDays, &x.RedeemedBy, &ts, &r)
		x.CreatedAt = time.Unix(ts, 0)
		x.Revoked = r != 0
		out = append(out, x)
	}
	return out, rows.Err()
}
func (s *Store) ListTasks(ctx context.Context, user int64, limit, offset int) ([]Task, error) {
	if limit < 1 {
		limit = 50
	}
	rows, e := s.db.QueryContext(ctx, "SELECT "+taskCols+" FROM tasks WHERE (?=0 OR user_id=?) ORDER BY created_at DESC LIMIT ? OFFSET ?", user, user, limit, offset)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []Task{}
	for rows.Next() {
		t, e := s.scanTask(rows)
		if e != nil {
			return nil, e
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

var _ = big.NewInt
