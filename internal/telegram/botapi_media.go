package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
)

func (b *botAPI) sendDocument(ctx context.Context, chat int64, item MediaItem) (Receipt, error) {
	return b.sendMultipartMedia(ctx, "sendDocument", chat, item)
}
func (b *botAPI) sendPhoto(ctx context.Context, chat int64, item MediaItem) (Receipt, error) {
	return b.sendMultipartMedia(ctx, "sendPhoto", chat, item)
}
func (b *botAPI) sendMultipartMedia(ctx context.Context, method string, chat int64, item MediaItem) (Receipt, error) {
	info, err := os.Stat(item.Path)
	if err != nil {
		return Receipt{}, err
	}
	if info.Size() > 49<<20 {
		return Receipt{}, fmt.Errorf("Bot API upload %d bytes exceeds 49 MB; local Bot API is not configured", info.Size())
	}
	file, err := os.Open(item.Path)
	if err != nil {
		return Receipt{}, err
	}
	defer file.Close()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if err = form.WriteField("chat_id", strconv.FormatInt(chat, 10)); err != nil {
		return Receipt{}, err
	}
	if item.Caption != "" {
		if err = form.WriteField("caption", item.Caption); err != nil {
			return Receipt{}, err
		}
	}
	filename := item.Filename
	if filename == "" {
		filename = filepath.Base(item.Path)
	}
	field := "document"
	if method == "sendPhoto" {
		field = "photo"
	}
	part, err := form.CreateFormFile(field, filename)
	if err != nil {
		return Receipt{}, err
	}
	if _, err = io.Copy(part, file); err != nil {
		return Receipt{}, err
	}
	if err = form.Close(); err != nil {
		return Receipt{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.baseURL+"/bot"+b.token+"/"+method, &body)
	if err != nil {
		return Receipt{}, err
	}
	req.Header.Set("Content-Type", form.FormDataContentType())
	resp, err := b.client.Do(req)
	if err != nil {
		return Receipt{}, err
	}
	defer resp.Body.Close()
	var envelope struct {
		OK     bool `json:"ok"`
		Result struct {
			MessageID int32 `json:"message_id"`
		} `json:"result"`
		ErrorCode   int    `json:"error_code"`
		Description string `json:"description"`
	}
	if err = json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		return Receipt{}, err
	}
	if !envelope.OK {
		return Receipt{}, fmt.Errorf("Telegram Bot API %s failed (%d): %s", method, envelope.ErrorCode, envelope.Description)
	}
	return Receipt{MessageID: envelope.Result.MessageID, Kind: item.Kind}, nil
}
