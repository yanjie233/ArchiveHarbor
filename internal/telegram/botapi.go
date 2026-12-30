package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type botAPI struct {
	token   string
	baseURL string
	client  *http.Client
	mu      sync.Mutex
	offset  int64
}

func newBotAPI(token string) *botAPI {
	return &botAPI{token: token, baseURL: "https://api.telegram.org", client: &http.Client{Timeout: 40 * time.Second}}
}

type botAPIEnvelope struct {
	OK          bool            `json:"ok"`
	Result      json.RawMessage `json:"result"`
	ErrorCode   int             `json:"error_code"`
	Description string          `json:"description"`
}

func (b *botAPI) call(ctx context.Context, method string, input, output any) error {
	body, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.baseURL+"/bot"+b.token+"/"+method, strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return err
	}
	var env botAPIEnvelope
	if err = json.Unmarshal(data, &env); err != nil {
		return fmt.Errorf("decode Telegram Bot API %s response: %w", method, err)
	}
	if !env.OK {
		return fmt.Errorf("Telegram Bot API %s failed (%d): %s", method, env.ErrorCode, env.Description)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Telegram Bot API %s returned HTTP %s", method, resp.Status)
	}
	if output == nil {
		return nil
	}
	return json.Unmarshal(env.Result, output)
}

type botAPIUpdate struct {
	ID            int64           `json:"update_id"`
	Message       *botAPIMessage  `json:"message,omitempty"`
	CallbackQuery *botAPICallback `json:"callback_query,omitempty"`
}
type botAPIUser struct {
	ID int64 `json:"id"`
}
type botAPIChat struct {
	ID   int64  `json:"id"`
	Type string `json:"type"`
}
type botAPIMessage struct {
	ID       int32          `json:"message_id"`
	Date     int64          `json:"date"`
	From     *botAPIUser    `json:"from,omitempty"`
	Chat     botAPIChat     `json:"chat"`
	Text     string         `json:"text,omitempty"`
	ReplyTo  *botAPIMessage `json:"reply_to_message,omitempty"`
	Document *botAPIDoc     `json:"document,omitempty"`
}
type botAPIDoc struct {
	FileID   string `json:"file_id"`
	FileName string `json:"file_name"`
	MIMEType string `json:"mime_type"`
	Size     int64  `json:"file_size"`
}
type botAPICallback struct {
	ID      string         `json:"id"`
	From    *botAPIUser    `json:"from,omitempty"`
	Message *botAPIMessage `json:"message,omitempty"`
	Data    string         `json:"data,omitempty"`
}
type botAPIGetUpdatesRequest struct {
	Offset         int64    `json:"offset,omitempty"`
	Limit          int      `json:"limit,omitempty"`
	Timeout        int      `json:"timeout,omitempty"`
	AllowedUpdates []string `json:"allowed_updates,omitempty"`
}

func (b *botAPI) poll(ctx context.Context, handlers Handlers) error {
	if err := b.clearWebhook(ctx); err != nil {
		return fmt.Errorf("disable Telegram webhook before polling: %w", err)
	}
	slog.Info("Telegram Bot API polling started")
	for ctx.Err() == nil {
		b.mu.Lock()
		offset := b.offset
		b.mu.Unlock()
		var updates []botAPIUpdate
		err := b.call(ctx, "getUpdates", botAPIGetUpdatesRequest{Offset: offset, Limit: 100, Timeout: 25, AllowedUpdates: []string{"message", "callback_query"}}, &updates)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			slog.Error("Telegram Bot API polling failed", "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(2 * time.Second):
			}
			continue
		}
		for _, up := range updates {
			if msg := up.Message; msg != nil && handlers.Message != nil {
				if in, ok := inboundFromBotAPI(msg); ok {
					handlers.Message(ctx, in)
				}
			}
			if cb := up.CallbackQuery; cb != nil && cb.From != nil && cb.Message != nil && cb.Message.Chat.Type == "private" {
				if err := b.answerCallback(ctx, cb.ID); err != nil {
					slog.Warn("answer Telegram callback", "error", err)
				}
				if handlers.Callback != nil {
					handlers.Callback(ctx, Callback{SenderID: cb.From.ID, ChatID: cb.Message.Chat.ID, MessageID: cb.Message.ID, Data: []byte(cb.Data), APIQueryID: cb.ID})
				}
			}
			b.mu.Lock()
			if up.ID >= b.offset {
				b.offset = up.ID + 1
			}
			b.mu.Unlock()
		}
	}
	return nil
}
func (b *botAPI) clearWebhook(ctx context.Context) error {
	var ok bool
	return b.call(ctx, "deleteWebhook", map[string]bool{"drop_pending_updates": false}, &ok)
}
func (b *botAPI) sendText(ctx context.Context, chat int64, text string, rows []ButtonRow) (int32, error) {
	input := map[string]any{"chat_id": chat, "text": text}
	if len(rows) > 0 {
		input["reply_markup"] = map[string]any{"inline_keyboard": buildBotAPIKeyboard(rows)}
	}
	var msg botAPIMessage
	err := b.call(ctx, "sendMessage", input, &msg)
	return msg.ID, err
}
func (b *botAPI) editText(ctx context.Context, chat int64, id int32, text string, rows []ButtonRow) error {
	var ok bool
	return b.call(ctx, "editMessageText", map[string]any{"chat_id": chat, "message_id": id, "text": text, "reply_markup": map[string]any{"inline_keyboard": buildBotAPIKeyboard(rows)}}, &ok)
}
func (b *botAPI) answerCallback(ctx context.Context, id string) error {
	var ok bool
	return b.call(ctx, "answerCallbackQuery", map[string]string{"callback_query_id": id}, &ok)
}
func (b *botAPI) setCommands(ctx context.Context, commands []Command) error {
	items := make([]map[string]string, 0, len(commands))
	for _, c := range commands {
		items = append(items, map[string]string{"command": c.Name, "description": c.Description})
	}
	var ok bool
	return b.call(ctx, "setMyCommands", map[string]any{"commands": items}, &ok)
}
func (b *botAPI) isMember(ctx context.Context, chatID, userID int64) (bool, error) {
	var v struct {
		Status   string `json:"status"`
		IsMember bool   `json:"is_member"`
	}
	err := b.call(ctx, "getChatMember", map[string]int64{"chat_id": chatID, "user_id": userID}, &v)
	if err != nil {
		if strings.Contains(strings.ToUpper(err.Error()), "USER_NOT_PARTICIPANT") || strings.Contains(strings.ToUpper(err.Error()), "PARTICIPANT_ID_INVALID") {
			return false, nil
		}
		return false, err
	}
	switch v.Status {
	case "creator", "administrator", "member":
		return true, nil
	case "restricted":
		return v.IsMember, nil
	default:
		return false, nil
	}
}
func buildBotAPIKeyboard(rows []ButtonRow) [][]map[string]string {
	out := make([][]map[string]string, 0, len(rows))
	for _, row := range rows {
		buttons := make([]map[string]string, 0, len(row))
		for _, btn := range row {
			item := map[string]string{"text": btn.Text}
			if btn.URL != "" {
				item["url"] = btn.URL
			} else {
				item["callback_data"] = btn.Data
			}
			buttons = append(buttons, item)
		}
		out = append(out, buttons)
	}
	return out
}
func inboundFromBotAPI(msg *botAPIMessage) (Inbound, bool) {
	if msg == nil || msg.From == nil || msg.Chat.Type != "private" || msg.From.ID <= 0 || msg.Chat.ID <= 0 {
		return Inbound{}, false
	}
	in := Inbound{MessageID: msg.ID, SenderID: msg.From.ID, ChatID: msg.Chat.ID, Text: msg.Text, Date: time.Unix(msg.Date, 0)}
	if msg.ReplyTo != nil {
		in.ReplyToMessageID = msg.ReplyTo.ID
	}
	if msg.Document != nil {
		in.Document = &DocumentReference{Size: msg.Document.Size, MIMEType: msg.Document.MIMEType}
		in.BotAPIFileID = msg.Document.FileID
		in.Filename = msg.Document.FileName
		in.MIMEType = msg.Document.MIMEType
		in.Size = msg.Document.Size
		in.MediaKind = MediaDocument
	}
	return in, true
}
func (b *botAPI) download(ctx context.Context, fileID, dst string, progress Progress, gate Gate, total int64) error {
	if fileID == "" {
		return errors.New("Telegram Bot API file_id is empty")
	}
	var f struct {
		FilePath string `json:"file_path"`
		FileSize int64  `json:"file_size"`
	}
	if err := b.call(ctx, "getFile", map[string]string{"file_id": fileID}, &f); err != nil {
		return err
	}
	if f.FilePath == "" {
		return errors.New("Telegram Bot API getFile returned no file_path")
	}
	parts := strings.Split(f.FilePath, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.baseURL+"/file/bot"+b.token+"/"+strings.Join(parts, "/"), nil)
	if err != nil {
		return err
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Telegram Bot API file download returned HTTP %s", resp.Status)
	}
	if total <= 0 {
		total = f.FileSize
	}
	if err = os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	defer out.Close()
	buf := make([]byte, 256*1024)
	var copied int64
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		if gate != nil {
			if err = gate.Wait(ctx); err != nil {
				return err
			}
		}
		n, re := resp.Body.Read(buf)
		if n > 0 {
			w, we := out.Write(buf[:n])
			if we != nil {
				return we
			}
			copied += int64(w)
			if progress != nil {
				progress(copied, total)
			}
		}
		if re == io.EOF {
			break
		}
		if re != nil {
			return re
		}
	}
	return out.Sync()
}
