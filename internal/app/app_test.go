package app

import (
	"context"
	"github.com/yanjie233/ArchiveHarbor/internal/config"
	"github.com/yanjie233/ArchiveHarbor/internal/telegram"
	"strings"
	"testing"
)

type fakeBot struct {
	handlers telegram.Handlers
	members  bool
	texts    []string
	rows     [][]telegram.ButtonRow
	media    []telegram.Receipt
}

func (b *fakeBot) Start(_ context.Context, h telegram.Handlers) error { b.handlers = h; return nil }
func (b *fakeBot) SendText(_ context.Context, _ int64, text string, rows []telegram.ButtonRow) (int32, error) {
	b.texts = append(b.texts, text)
	b.rows = append(b.rows, rows)
	return int32(len(b.texts)), nil
}
func (b *fakeBot) EditText(_ context.Context, _ int64, _ int32, text string, rows []telegram.ButtonRow) error {
	b.texts = append(b.texts, text)
	b.rows = append(b.rows, rows)
	return nil
}
func (b *fakeBot) IsMember(context.Context, int64, int64) (bool, error) { return b.members, nil }
func (b *fakeBot) SendMedia(context.Context, int64, telegram.MediaItem, telegram.Progress, telegram.Gate) (telegram.Receipt, error) {
	return telegram.Receipt{Kind: telegram.MediaPhoto, Ref: "preview-ref"}, nil
}
func (b *fakeBot) Reuse(_ context.Context, _ int64, r telegram.Receipt, _ string) (telegram.Receipt, error) {
	b.media = append(b.media, r)
	return r, nil
}

type fakeBackend struct {
	starts, choices, queued, canceled int
	choice, password, mode            string
}

func (s *fakeBackend) Start(context.Context, telegram.Inbound) (Task, error) {
	s.starts++
	return Task{ID: "t1", Name: "archive.zip", Size: 10}, nil
}
func (s *fakeBackend) Checkin(context.Context, int64) (int64, error) { return 100, nil }
func (s *fakeBackend) ChoosePassword(_ context.Context, _ string, choice, password string) error {
	s.choices++
	s.choice = choice
	s.password = password
	return nil
}
func (s *fakeBackend) Queue(_ context.Context, _ string, _ string, password string) error {
	s.queued++
	s.password = password
	return nil
}
func (s *fakeBackend) Cancel(context.Context, string) error { s.canceled++; return nil }
func (s *fakeBackend) Profile(context.Context, int64) (Profile, error) {
	return Profile{UserID: 7, Mode: "preview"}, nil
}
func (s *fakeBackend) SetMode(_ context.Context, _ int64, m string) error          { s.mode = m; return nil }
func (s *fakeBackend) ListTasks(context.Context, int64, int, bool) ([]Task, error) { return nil, nil }
func (s *fakeBackend) Redeem(context.Context, int64, string) error                 { return nil }
func (s *fakeBackend) Admin(context.Context, int64, string, []string) (string, error) {
	return "admin", nil
}
func (s *fakeBackend) Process(context.Context, Task, string, string) ([]telegram.MediaItem, int64, error) {
	return nil, 0, nil
}
func (s *fakeBackend) Finish(context.Context, string, int64, error) error { return nil }
func TestSecondArchiveCannotOverwritePendingChoice(t *testing.T) {
	bot := &fakeBot{members: true}
	backend := &fakeBackend{}
	cfg := config.Default()
	cfg.Telegram.RequiredChannelID = -100
	a := New(cfg, bot, backend)
	file := telegram.Inbound{SenderID: 7, ChatID: 7, Filename: "archive.zip", MediaKind: telegram.MediaDocument, Document: &telegram.DocumentReference{ID: 1}}
	a.HandleMessage(context.Background(), file)
	a.HandleMessage(context.Background(), file)
	if backend.starts != 1 || !strings.Contains(bot.texts[len(bot.texts)-1], "已有压缩包任务") {
		t.Fatalf("pending task was overwritten: starts=%d texts=%v", backend.starts, bot.texts)
	}
}

func TestPasswordChoicesQueueOnlyWhenResolvedAndMembershipGatesFiles(t *testing.T) {
	bot := &fakeBot{members: true}
	backend := &fakeBackend{}
	cfg := config.Default()
	cfg.Telegram.RequiredChannelID = -100
	a := New(cfg, bot, backend)
	file := telegram.Inbound{SenderID: 7, ChatID: 7, Filename: "archive.zip", MediaKind: telegram.MediaDocument, Document: &telegram.DocumentReference{ID: 1}}
	a.HandleMessage(context.Background(), file)
	if backend.starts != 1 || !strings.Contains(bot.texts[len(bot.texts)-1], "是否有密码") {
		t.Fatalf("archive did not start password prompt: %+v %+v", backend, bot.texts)
	}
	a.HandleCallback(context.Background(), telegram.Callback{SenderID: 7, ChatID: 7, MessageID: 1, Data: []byte("password:yes:t1")})
	if backend.choice != "yes" || backend.queued != 0 {
		t.Fatalf("yes choice should wait for password: %+v", backend)
	}
	replyID := int32(1)
	a.HandleMessage(context.Background(), telegram.Inbound{SenderID: 7, ChatID: 7, Text: "secret", ReplyToMessageID: replyID})
	if backend.password != "secret" || backend.queued != 1 {
		t.Fatalf("password was not queued: %+v", backend)
	}
	bot.members = false
	a.HandleMessage(context.Background(), file)
	if backend.starts != 1 || !strings.Contains(bot.texts[len(bot.texts)-1], "订阅") {
		t.Fatalf("membership did not gate archive input: %+v", backend)
	}
}
