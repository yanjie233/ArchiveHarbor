package service

import (
	"context"
	"database/sql"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/yanjie233/ArchiveHarbor/internal/billing"
	"github.com/yanjie233/ArchiveHarbor/internal/config"
	"github.com/yanjie233/ArchiveHarbor/internal/telegram"
)

func testEngine(t *testing.T) (*Engine, *billing.Store) {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+t.TempDir()+"/service.db?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store, err := billing.New(db, billing.Limits{FreeDaily: 1 << 30, FreeWeekly: 1 << 30, FreeQueue: 5, PremiumQueue: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AddUser(context.Background(), 4, "free"); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.Storage.WorkDir = t.TempDir()
	return New(cfg, store, nil), store
}

func TestStartRejectsUsersOutsideAllowlist(t *testing.T) {
	e, _ := testEngine(t)
	e.cfg.Telegram.AllowedUserIDs = []int64{4}
	_, err := e.Start(context.Background(), telegram.Inbound{SenderID: 99, Size: 1, Filename: "blocked.zip", Document: &telegram.DocumentReference{ID: 1}})
	if err == nil {
		t.Fatal("user outside configured allowlist was admitted")
	}
}

func TestStartAutomaticallyRegistersWhenAllowlistIsEmpty(t *testing.T) {
	e, store := testEngine(t)
	task, err := e.Start(context.Background(), telegram.Inbound{SenderID: 99, Size: 1, Filename: "open.zip", Document: &telegram.DocumentReference{ID: 1}})
	if err != nil {
		t.Fatalf("empty allowlist should admit a channel member: %v", err)
	}
	if task.UserID != 99 {
		t.Fatalf("task registered to user %d, want 99", task.UserID)
	}
	user, err := store.GetUser(context.Background(), 99)
	if err != nil || user.Membership != "free" {
		t.Fatalf("auto-registered user = %+v, err=%v; want free membership", user, err)
	}
}

func TestStartPersistsInboundWithoutPassword(t *testing.T) {
	e, store := testEngine(t)
	in := telegram.Inbound{SenderID: 4, ChatID: 4, MessageID: 9, Filename: "a.zip", Size: 12, Document: &telegram.DocumentReference{ID: 8, AccessHash: 2, DCID: 3}}
	task, err := e.Start(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	persisted, err := store.GetTask(context.Background(), task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.State != "password_choice" || persisted.ArchiveBytes != 12 || persisted.SourceMetadata == "" {
		t.Fatalf("inbound not durably held for choice: %+v", persisted)
	}
	if err = e.ChoosePassword(context.Background(), task.ID, "yes", ""); err != nil {
		t.Fatal(err)
	}
	if err = e.Queue(context.Background(), task.ID, "yes", "sensitive-secret"); err != nil {
		t.Fatal(err)
	}
	if persisted, err = store.GetTask(context.Background(), task.ID); err != nil {
		t.Fatal(err)
	}
	if secret := e.passwords[task.ID]; secret != "sensitive-secret" {
		t.Fatal("password was not retained in ephemeral worker state")
	}
}

func TestRecoveryPreservesPasswordPromptAndQueuedTask(t *testing.T) {
	e, store := testEngine(t)
	ctx := context.Background()
	prompt, err := e.Start(ctx, telegram.Inbound{SenderID: 4, Size: 1, Filename: "prompt.zip", Document: &telegram.DocumentReference{ID: 1}})
	if err != nil {
		t.Fatal(err)
	}
	queued, err := e.Start(ctx, telegram.Inbound{SenderID: 4, Size: 1, Filename: "queued.zip", Document: &telegram.DocumentReference{ID: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if err = e.ChoosePassword(ctx, prompt.ID, "yes", ""); err != nil {
		t.Fatal(err)
	}
	if err = e.Queue(ctx, queued.ID, "no", ""); err != nil {
		t.Fatal(err)
	}
	e.mu.Lock()
	e.root = ctx
	e.mu.Unlock()
	if err = e.recover(ctx); err != nil {
		t.Fatal(err)
	}
	pt, err := store.GetTask(ctx, prompt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if pt.State != "cancelled" || pt.SettlementStatus != "refunded" {
		t.Fatalf("unrecoverable prompt task was not refunded: state=%s settlement=%s", pt.State, pt.SettlementStatus)
	}
	balance, err := store.Balance(ctx, 4, "daily", "", time.Now())
	if err != nil || balance.Locked != 1 {
		t.Fatalf("only the active queued task should remain locked: balance=%+v err=%v", balance, err)
	}
	qt, err := store.GetTask(ctx, queued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if qt.State != "queued" {
		t.Fatalf("queued task was lost: %s", qt.State)
	}
}
