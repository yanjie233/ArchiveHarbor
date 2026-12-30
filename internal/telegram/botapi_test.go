package telegram

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestInboundFromBotAPIMessageAndDocument(t *testing.T) {
	msg := &botAPIMessage{ID: 12, Date: 100, From: &botAPIUser{ID: 42}, Chat: botAPIChat{ID: 42, Type: "private"}, Text: "archive", ReplyTo: &botAPIMessage{ID: 11}, Document: &botAPIDoc{FileID: "remote-file", FileName: "a.zip", MIMEType: "application/zip", Size: 99}}
	got, ok := inboundFromBotAPI(msg)
	if !ok {
		t.Fatal("private user message was rejected")
	}
	if got.SenderID != 42 || got.ChatID != 42 || got.MessageID != 12 || got.ReplyToMessageID != 11 || got.Text != "archive" || got.Date != time.Unix(100, 0) || got.BotAPIFileID != "remote-file" || got.Filename != "a.zip" || got.Size != 99 {
		t.Fatalf("mapped inbound mismatch: %+v", got)
	}
	if _, ok := inboundFromBotAPI(&botAPIMessage{From: &botAPIUser{ID: 42}, Chat: botAPIChat{ID: -1, Type: "group"}}); ok {
		t.Fatal("group message must be ignored")
	}
}

func TestBotAPIPollUsesOffsetAndDispatches(t *testing.T) {
	var calls int
	var offsets []int64
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/bot123/deleteWebhook" {
			_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
			return
		}
		if r.URL.Path != "/bot123/getUpdates" {
			t.Errorf("path = %s", r.URL.Path)
		}
		var request botAPIGetUpdatesRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		mu.Lock()
		offsets = append(offsets, request.Offset)
		calls++
		callNum := calls
		mu.Unlock()
		var updates []botAPIUpdate
		if callNum == 1 {
			updates = []botAPIUpdate{{ID: 9, Message: &botAPIMessage{ID: 2, Date: 10, From: &botAPIUser{ID: 7}, Chat: botAPIChat{ID: 7, Type: "private"}, Text: "/start"}}}
		}
		_ = json.NewEncoder(w).Encode(botAPIEnvelope{OK: true, Result: mustJSON(updates)})
	}))
	defer srv.Close()
	api := newBotAPI("123")
	api.baseURL = srv.URL
	api.client = srv.Client()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var texts []string
	done := make(chan struct{})
	go func() {
		_ = api.poll(ctx, Handlers{Message: func(_ context.Context, in Inbound) { texts = append(texts, in.Text); cancel() }})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("poll did not stop after cancellation")
	}
	if !reflect.DeepEqual(texts, []string{"/start"}) {
		t.Fatalf("messages = %v", texts)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(offsets) < 1 || offsets[0] != 0 {
		t.Fatalf("offsets = %v", offsets)
	}
}

func TestBotAPIMemberAndCommands(t *testing.T) {
	calls := make([]string, 0, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.URL.Path)
		if r.URL.Path == "/bot123/getChatMember" {
			_, _ = w.Write([]byte(`{"ok":true,"result":{"status":"member"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
	}))
	defer srv.Close()
	api := newBotAPI("123")
	api.baseURL = srv.URL
	api.client = srv.Client()
	member, err := api.isMember(context.Background(), -1001, 42)
	if err != nil || !member {
		t.Fatalf("member=%t err=%v", member, err)
	}
	if err = api.setCommands(context.Background(), []Command{{Name: "start", Description: "go"}}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(calls, []string{"/bot123/getChatMember", "/bot123/setMyCommands"}) {
		t.Fatalf("calls=%v", calls)
	}
}

func TestBuildBotAPIKeyboard(t *testing.T) {
	got := buildBotAPIKeyboard([]ButtonRow{{{Text: "go", Data: "x"}, {Text: "join", URL: "https://t.me/a"}}})
	if len(got) != 1 || got[0][0]["callback_data"] != "x" || got[0][1]["url"] != "https://t.me/a" {
		t.Fatalf("keyboard = %#v", got)
	}
}

func mustJSON(v any) json.RawMessage { data, _ := json.Marshal(v); return data }
