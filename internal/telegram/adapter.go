package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	gogram "github.com/amarnathcjd/gogram/telegram"
)

const (
	MediaPhoto       = "photo"
	MediaDocument    = "document"
	MediaVideo       = "video"
	MediaAudio       = "audio"
	MediaAnimation   = "animation"
	defaultThreads   = 4
	defaultChunkSize = 512 * 1024
)

var (
	ErrNotMember    = errors.New("user is not a channel member")
	ErrInvalidMedia = errors.New("invalid media")
)

type Config struct {
	APIID             int32
	APIHash           string
	BotToken          string
	ChannelID         int64
	RequiredChannelID int64
	SessionPath       string
}

type Command struct {
	Name        string
	Description string
}
type Button struct {
	Text string `json:"text"`
	Data string `json:"data,omitempty"`
	URL  string `json:"url,omitempty"`
}
type ButtonRow []Button

type Inbound struct {
	MessageID        int32
	ReplyToMessageID int32
	SenderID         int64
	ChatID           int64
	Text             string
	Date             time.Time
	Filename         string
	MIMEType         string
	Size             int64
	MediaKind        string
	Document         *DocumentReference
	Photo            *PhotoReference
}
type Callback struct {
	QueryID   int64
	SenderID  int64
	MessageID int32
	ChatID    int64
	Data      []byte
}
type Handlers struct {
	Message  func(context.Context, Inbound)
	Callback func(context.Context, Callback)
}
type DocumentReference struct {
	ID            int64  `json:"id"`
	AccessHash    int64  `json:"access_hash"`
	FileReference []byte `json:"file_reference"`
	DCID          int32  `json:"dc_id"`
	MIMEType      string `json:"mime_type,omitempty"`
	Size          int64  `json:"size,omitempty"`
}
type PhotoReference struct {
	ID            int64  `json:"id"`
	AccessHash    int64  `json:"access_hash"`
	FileReference []byte `json:"file_reference"`
}
type ReusableReference struct {
	Kind     string             `json:"kind"`
	Document *DocumentReference `json:"document,omitempty"`
	Photo    *PhotoReference    `json:"photo,omitempty"`
}
type MediaItem struct {
	Kind      string
	Path      string
	Filename  string
	Caption   string
	MIMEType  string
	Thumbnail string
	Width     int
	Height    int
	Duration  int
	Streaming bool
}
type Receipt struct {
	MessageID int32  `json:"message_id"`
	Kind      string `json:"kind"`
	Ref       string `json:"ref,omitempty"`
}
type Progress func(current, total int64)
type Gate interface{ Wait(context.Context) error }
type Adapter struct {
	cfg     Config
	client  *gogram.Client
	mu      sync.RWMutex
	started bool
}

func New(cfg Config) (*Adapter, error) {
	if cfg.APIID <= 0 || cfg.APIHash == "" || cfg.BotToken == "" || cfg.ChannelID == 0 || cfg.RequiredChannelID == 0 || cfg.SessionPath == "" {
		return nil, errors.New("telegram api credentials, bot token, channel id and session path are required")
	}
	client, err := gogram.NewClient(gogram.ClientConfig{AppID: cfg.APIID, AppHash: cfg.APIHash, Session: cfg.SessionPath, SessionName: "archiveharbor", NoUpdates: false, NoPreconnect: true})
	if err != nil {
		return nil, fmt.Errorf("create Telegram client: %w", err)
	}
	return &Adapter{cfg: cfg, client: client}, nil
}

func (a *Adapter) Start(ctx context.Context, handlers Handlers) error {
	if handlers.Message == nil && handlers.Callback == nil {
		return errors.New("at least one update handler is required")
	}
	a.mu.Lock()
	if a.started {
		a.mu.Unlock()
		return errors.New("adapter already started")
	}
	a.started = true
	a.mu.Unlock()
	if handlers.Message != nil {
		messageHandler := func(m *gogram.NewMessage) error {
			if m == nil || m.Message == nil || m.Message.Out || !m.IsPrivate() {
				return nil
			}
			in := inboundFromMessage(m)
			handlers.Message(ctx, in)
			return nil
		}
		if handle := a.client.AddMessageHandler(string(gogram.OnNewMessage), messageHandler); handle == nil {
			a.mu.Lock()
			a.started = false
			a.mu.Unlock()
			return errors.New("gogram rejected private message handler")
		}
	}
	if handlers.Callback != nil {
		callbackHandler := func(q *gogram.CallbackQuery) error {
			if q == nil || q.OriginalUpdate == nil || !q.IsPrivate() {
				return nil
			}
			_, _ = a.client.AnswerCallbackQuery(q.QueryID, "")
			handlers.Callback(ctx, Callback{QueryID: q.QueryID, SenderID: q.GetSenderID(), MessageID: q.OriginalUpdate.MsgID, ChatID: q.GetChatID(), Data: append([]byte(nil), q.OriginalUpdate.Data...)})
			return nil
		}
		if handle := a.client.AddCallbackHandler(string(gogram.OnCallbackQuery), callbackHandler); handle == nil {
			a.mu.Lock()
			a.started = false
			a.mu.Unlock()
			return errors.New("gogram rejected private callback handler")
		}
	}
	if err := a.client.ConnectBot(a.cfg.BotToken); err != nil {
		a.mu.Lock()
		a.started = false
		a.mu.Unlock()
		return fmt.Errorf("connect Telegram bot: %w", err)
	}
	if err := a.client.St(); err != nil {
		a.mu.Lock()
		a.started = false
		a.mu.Unlock()
		return fmt.Errorf("start Telegram updates: %w", err)
	}
	go func() { <-ctx.Done(); _ = a.client.Stop(); a.mu.Lock(); a.started = false; a.mu.Unlock() }()
	return nil
}
func (a *Adapter) Close() error { return a.client.Stop() }

// SetCommands publishes bot commands to a chosen MTProto command scope.
func (a *Adapter) SetCommands(ctx context.Context, scope gogram.BotCommandScope, commands []Command) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if scope == nil {
		return errors.New("bot command scope is required")
	}
	items := make([]*gogram.BotCommand, 0, len(commands))
	for _, c := range commands {
		if c.Name == "" || c.Description == "" {
			return errors.New("command name and description are required")
		}
		items = append(items, &gogram.BotCommand{Command: c.Name, Description: c.Description})
	}
	ok, err := a.client.BotsSetBotCommands(scope, "en", items)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("Telegram declined bot command registration")
	}
	return nil
}

// Check verifies Telegram authorization, channel access, and send permission without sending a message.
func (a *Adapter) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.client.ConnectBot(a.cfg.BotToken); err != nil {
		return fmt.Errorf("connect Telegram bot: %w", err)
	}
	peer, err := a.client.ResolvePeer(a.cfg.ChannelID)
	if err != nil {
		return fmt.Errorf("resolve configured channel: %w", err)
	}
	channel, ok := peer.(*gogram.InputPeerChannel)
	if !ok {
		return fmt.Errorf("configured peer %T is not a channel", peer)
	}
	if _, err := a.client.ChannelsGetFullChannel(&gogram.InputChannelObj{ChannelID: channel.ChannelID, AccessHash: channel.AccessHash}); err != nil {
		return fmt.Errorf("inspect configured channel: %w", err)
	}
	requiredPeer, err := a.client.ResolvePeer(a.cfg.RequiredChannelID)
	if err != nil {
		return fmt.Errorf("resolve required membership channel: %w", err)
	}
	required, ok := requiredPeer.(*gogram.InputPeerChannel)
	if !ok {
		return fmt.Errorf("required peer %T is not a channel", requiredPeer)
	}
	if _, err := a.client.ChannelsGetFullChannel(&gogram.InputChannelObj{ChannelID: required.ChannelID, AccessHash: required.AccessHash}); err != nil {
		return fmt.Errorf("inspect required membership channel: %w", err)
	}
	me, err := a.client.GetMe()
	if err != nil {
		return fmt.Errorf("get bot identity: %w", err)
	}
	participant, err := a.client.ChannelsGetParticipant(&gogram.InputChannelObj{ChannelID: channel.ChannelID, AccessHash: channel.AccessHash}, &gogram.InputPeerUser{UserID: me.ID, AccessHash: me.AccessHash})
	if err != nil {
		return fmt.Errorf("check bot channel role: %w", err)
	}
	if participant == nil {
		return errors.New("check bot channel role: empty API result")
	}
	switch participant.Participant.(type) {
	case *gogram.ChannelParticipantAdmin:
		if participant.Participant.(*gogram.ChannelParticipantAdmin).AdminRights == nil || !participant.Participant.(*gogram.ChannelParticipantAdmin).AdminRights.PostMessages {
			return errors.New("bot must have channel post permission")
		}
		return nil
	case *gogram.ChannelParticipantCreator:
		return nil
	default:
		return fmt.Errorf("bot must be a channel admin; got %T", participant.Participant)
	}
}
func (a *Adapter) SendText(ctx context.Context, peer int64, text string, rows []ButtonRow) (int32, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	opts := &gogram.SendOptions{ParseMode: "", LinkPreview: false}
	if len(rows) > 0 {
		opts.ReplyMarkup = buildMarkup(rows)
	}
	m, err := a.client.SendMessage(peer, text, opts)
	if err != nil {
		return 0, err
	}
	return m.ID, nil
}
func (a *Adapter) EditText(ctx context.Context, peer int64, id int32, text string, rows []ButtonRow) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	opts := &gogram.SendOptions{ParseMode: "", LinkPreview: false}
	opts.ReplyMarkup = buildMarkup(rows)
	_, err := a.client.EditMessage(peer, id, text, opts)
	return err
}
func (a *Adapter) Delete(ctx context.Context, peer int64, ids ...int32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := a.client.DeleteMessages(peer, ids)
	return err
}

func (a *Adapter) IsMember(ctx context.Context, channelID, userID int64) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if channelID == 0 || userID <= 0 {
		return false, errors.New("channelID and userID must be non-zero/positive")
	}
	channel, err := a.client.ResolvePeer(channelID)
	if err != nil {
		return false, fmt.Errorf("resolve channel: %w", err)
	}
	input, ok := channel.(*gogram.InputPeerChannel)
	if !ok {
		return false, fmt.Errorf("resolve channel: peer %T is not a channel", channel)
	}
	user, err := a.client.ResolvePeer(userID)
	if err != nil {
		return false, fmt.Errorf("resolve user: %w", err)
	}
	result, err := a.client.ChannelsGetParticipant(&gogram.InputChannelObj{ChannelID: input.ChannelID, AccessHash: input.AccessHash}, user)
	if err != nil {
		if strings.Contains(strings.ToUpper(err.Error()), "USER_NOT_PARTICIPANT") || strings.Contains(strings.ToUpper(err.Error()), "PARTICIPANT_ID_INVALID") {
			return false, nil
		}
		return false, fmt.Errorf("check channel membership: %w", err)
	}
	if result == nil {
		return false, errors.New("check channel membership: empty API result")
	}
	switch result.Participant.(type) {
	case *gogram.ChannelParticipantLeft, *gogram.ChannelParticipantBanned:
		return false, nil
	case *gogram.ChannelParticipantSelf, *gogram.ChannelParticipantAdmin, *gogram.ChannelParticipantCreator, *gogram.ChannelParticipantObj:
		return true, nil
	default:
		return false, fmt.Errorf("check channel membership: unknown participant type %T", result.Participant)
	}
}

func (a *Adapter) Download(ctx context.Context, source Inbound, dst string, progress Progress, gate Gate) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if source.Document == nil {
		return errors.New("source has no downloadable document")
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	gw := &gatedWriterAt{file: f, ctx: ctx, gate: gate, progress: progress, total: source.Size}
	loc := &gogram.DocumentObj{ID: source.Document.ID, AccessHash: source.Document.AccessHash, FileReference: source.Document.FileReference, DcID: source.Document.DCID, MimeType: source.Document.MIMEType, Size: source.Document.Size}
	_, err = a.client.DownloadMedia(loc, &gogram.DownloadOptions{Buffer: gw, Threads: defaultThreads, ChunkSize: defaultChunkSize, Ctx: ctx})
	if err != nil {
		return err
	}
	return ctx.Err()
}

type gateReaderAt struct {
	file *os.File
	ctx  context.Context
	gate Gate
}

func (r *gateReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	if r.gate != nil {
		if e := r.gate.Wait(r.ctx); e != nil {
			return 0, e
		}
	}
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.file.ReadAt(p, off)
}
func fileSize(path string) (int64, error) {
	s, e := os.Stat(path)
	if e != nil {
		return 0, e
	}
	return s.Size(), nil
}

type gatedWriterAt struct {
	file     *os.File
	ctx      context.Context
	gate     Gate
	progress Progress
	total    int64
	mu       sync.Mutex
	written  int64
	ranges   []writeRange
}
type writeRange struct{ start, end int64 }

func (w *gatedWriterAt) WriteAt(p []byte, off int64) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if w.gate != nil {
		if err := w.gate.Wait(w.ctx); err != nil {
			return 0, err
		}
	}
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := w.file.WriteAt(p, off)
	w.mu.Lock()
	if n > 0 {
		w.ranges = append(w.ranges, writeRange{off, off + int64(n)})
		sort.Slice(w.ranges, func(i, j int) bool { return w.ranges[i].start < w.ranges[j].start })
		merged := w.ranges[:0]
		for _, r := range w.ranges {
			if len(merged) == 0 || r.start > merged[len(merged)-1].end {
				merged = append(merged, r)
			} else if r.end > merged[len(merged)-1].end {
				merged[len(merged)-1].end = r.end
			}
		}
		w.ranges = merged
		w.written = 0
		for _, r := range merged {
			w.written += r.end - r.start
		}
	}
	cur := w.written
	w.mu.Unlock()
	if w.progress != nil {
		w.progress(cur, w.total)
	}
	return n, err
}

func (a *Adapter) SendMedia(ctx context.Context, peer int64, item MediaItem, progress Progress, gate Gate) (Receipt, error) {
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	kind, err := outgoingKind(item)
	if err != nil {
		return Receipt{}, err
	}
	opts := mediaOptions(ctx, item, progress, gate, kind)
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	size, err := fileSize(item.Path)
	if err != nil {
		return Receipt{}, err
	}
	r, err := os.Open(item.Path)
	if err != nil {
		return Receipt{}, err
	}
	file, err := a.client.UploadFile(&gogram.ReaderAtSource{Reader: &gateReaderAt{file: r, ctx: ctx, gate: gate}, Size: size, Name: item.Filename}, opts.Upload)
	_ = r.Close()
	if err != nil {
		return Receipt{}, err
	}
	thumb, err := a.uploadThumbnail(item, opts)
	if err != nil {
		return Receipt{}, err
	}
	media := uploadedMedia(file, thumb, item, kind, opts)
	if err != nil {
		return Receipt{}, err
	}
	m, err := a.client.SendMedia(peer, media, opts)
	if err != nil {
		return Receipt{}, err
	}
	ref, err := referenceFromMessage(m, kind)
	if err != nil {
		return Receipt{}, err
	}
	return Receipt{MessageID: m.ID, Kind: kind, Ref: ref}, nil
}
func (a *Adapter) SendAlbum(ctx context.Context, peer int64, items []MediaItem, progress Progress, gate Gate) ([]Receipt, error) {
	valid, err := validateAlbum(items)
	if err != nil {
		return nil, err
	}
	out := make([]any, len(valid))
	for i, item := range valid {
		kind, e := outgoingKind(item)
		if e != nil {
			return nil, e
		}
		opts := mediaOptions(ctx, valid[i], progress, gate, kind)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		size, er := fileSize(valid[i].Path)
		if er != nil {
			return nil, er
		}
		r, er := os.Open(valid[i].Path)
		if er != nil {
			return nil, er
		}
		file, er := a.client.UploadFile(&gogram.ReaderAtSource{Reader: &gateReaderAt{file: r, ctx: ctx, gate: gate}, Size: size, Name: valid[i].Filename}, opts.Upload)
		_ = r.Close()
		if er != nil {
			return nil, er
		}
		thumb, er := a.uploadThumbnail(valid[i], opts)
		if er != nil {
			return nil, er
		}
		uploaded := uploadedMedia(file, thumb, valid[i], kind, opts)
		inputPeer, er := a.client.ResolvePeer(peer)
		if er != nil {
			return nil, er
		}
		serverMedia, er := a.client.MessagesUploadMedia("", inputPeer, uploaded)
		if er != nil {
			return nil, er
		}
		var albumInput gogram.InputMedia
		switch serverMedia.(type) {
		case *gogram.MessageMediaPhoto:
			photo, ok := serverMedia.(*gogram.MessageMediaPhoto)
			if !ok || photo.Photo == nil {
				return nil, ErrInvalidMedia
			}
			obj, ok := photo.Photo.(*gogram.PhotoObj)
			if !ok {
				return nil, ErrInvalidMedia
			}
			albumInput = &gogram.InputMediaPhoto{ID: &gogram.InputPhotoObj{ID: obj.ID, AccessHash: obj.AccessHash, FileReference: obj.FileReference}}
		case *gogram.MessageMediaDocument:
			doc, ok := serverMedia.(*gogram.MessageMediaDocument)
			if !ok || doc.Document == nil {
				return nil, ErrInvalidMedia
			}
			obj, ok := doc.Document.(*gogram.DocumentObj)
			if !ok {
				return nil, ErrInvalidMedia
			}
			albumInput = &gogram.InputMediaDocument{ID: &gogram.InputDocumentObj{ID: obj.ID, AccessHash: obj.AccessHash, FileReference: obj.FileReference}}
		default:
			return nil, fmt.Errorf("Telegram uploaded unsupported album media %T", serverMedia)
		}
		out[i] = &gogram.InputSingleMedia{Media: albumInput, Message: valid[i].Caption, RandomID: gogram.GenRandInt()}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	msgs, err := a.client.SendAlbum(peer, out, &gogram.MediaOptions{Upload: &gogram.UploadOptions{Threads: defaultThreads, ChunkSize: defaultChunkSize, Ctx: ctx, ProgressCallback: uploadProgress(progress), ProgressInterval: 1}})
	if err != nil {
		return nil, err
	}
	receipts := make([]Receipt, 0, len(msgs))
	for i, m := range msgs {
		kind, _ := outgoingKind(valid[i])
		ref, e := referenceFromMessage(m, kind)
		if e != nil {
			return nil, e
		}
		receipts = append(receipts, Receipt{MessageID: m.ID, Kind: kind, Ref: ref})
	}
	return receipts, nil
}
func (a *Adapter) Reuse(ctx context.Context, peer int64, receipt Receipt, caption string) (Receipt, error) {
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	var ref ReusableReference
	if err := json.Unmarshal([]byte(receipt.Ref), &ref); err != nil {
		return Receipt{}, err
	}
	if ref.Kind != receipt.Kind {
		return Receipt{}, ErrInvalidMedia
	}
	media, err := ref.inputMedia()
	if err != nil {
		return Receipt{}, err
	}
	m, err := a.client.SendMedia(peer, media, &gogram.MediaOptions{Caption: caption})
	if err != nil {
		return Receipt{}, err
	}
	encoded, err := json.Marshal(ref)
	if err != nil {
		return Receipt{}, err
	}
	return Receipt{MessageID: m.ID, Kind: ref.Kind, Ref: string(encoded)}, nil
}

// ReuseAlbum resends 2 to 10 previously sent media references as one album.
func (a *Adapter) ReuseAlbum(ctx context.Context, peer int64, receipts []Receipt, captions []string) ([]Receipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(receipts) < 2 || len(receipts) > 10 {
		return nil, errors.New("album must contain 2 to 10 items")
	}
	if len(captions) != 0 && len(captions) != len(receipts) {
		return nil, errors.New("caption count must match receipt count")
	}
	inputs := make([]any, len(receipts))
	for i, receipt := range receipts {
		var ref ReusableReference
		if err := json.Unmarshal([]byte(receipt.Ref), &ref); err != nil {
			return nil, err
		}
		if ref.Kind != receipt.Kind {
			return nil, ErrInvalidMedia
		}
		media, err := ref.inputMedia()
		if err != nil {
			return nil, err
		}
		if ref.Kind == MediaAudio || ref.Kind == MediaAnimation {
			return nil, errors.New("Telegram albums support photos, videos and documents only")
		}
		caption := ""
		if len(captions) > 0 {
			caption = captions[i]
		}
		inputs[i] = &gogram.InputSingleMedia{Media: media, Message: caption, RandomID: gogram.GenRandInt()}
	}
	msgs, err := a.client.SendAlbum(peer, inputs, &gogram.MediaOptions{ParseMode: "", Upload: &gogram.UploadOptions{Ctx: ctx, Threads: defaultThreads, ChunkSize: defaultChunkSize}})
	if err != nil {
		return nil, err
	}
	if len(msgs) != len(receipts) {
		return nil, fmt.Errorf("Telegram returned %d album messages for %d inputs", len(msgs), len(receipts))
	}
	out := make([]Receipt, len(msgs))
	for i, msg := range msgs {
		var ref ReusableReference
		if err := json.Unmarshal([]byte(receipts[i].Ref), &ref); err != nil {
			return nil, err
		}
		encoded, err := referenceFromMessage(msg, ref.Kind)
		if err != nil {
			return nil, err
		}
		out[i] = Receipt{MessageID: msg.ID, Kind: ref.Kind, Ref: encoded}
	}
	return out, nil
}

func (r ReusableReference) inputMedia() (gogram.InputMedia, error) {
	switch r.Kind {
	case MediaDocument, MediaVideo, MediaAudio, MediaAnimation:
		if r.Document == nil || r.Photo != nil {
			return nil, ErrInvalidMedia
		}
		d := r.Document
		return &gogram.InputMediaDocument{ID: &gogram.InputDocumentObj{ID: d.ID, AccessHash: d.AccessHash, FileReference: d.FileReference}}, nil
	case MediaPhoto:
		if r.Photo == nil || r.Document != nil {
			return nil, ErrInvalidMedia
		}
		p := r.Photo
		return &gogram.InputMediaPhoto{ID: &gogram.InputPhotoObj{ID: p.ID, AccessHash: p.AccessHash, FileReference: p.FileReference}}, nil
	default:
		return nil, ErrInvalidMedia
	}
}
func outgoingKind(item MediaItem) (string, error) {
	if item.Path == "" {
		return "", ErrInvalidMedia
	}
	switch item.Kind {
	case "", MediaDocument:
		return MediaDocument, nil
	case MediaPhoto, MediaVideo, MediaAudio, MediaAnimation:
		return item.Kind, nil
	default:
		return "", ErrInvalidMedia
	}
}
func validateAlbum(items []MediaItem) ([]MediaItem, error) {
	if len(items) < 2 || len(items) > 10 {
		return nil, fmt.Errorf("album must contain 2 to 10 items")
	}
	out := append([]MediaItem(nil), items...)
	for _, item := range out {
		kind, err := outgoingKind(item)
		if err != nil {
			return nil, err
		}
		if kind == MediaAudio || kind == MediaAnimation {
			return nil, fmt.Errorf("Telegram albums support photos, videos and documents only")
		}
	}
	return out, nil
}
func (a *Adapter) uploadThumbnail(item MediaItem, opts *gogram.MediaOptions) (gogram.InputFile, error) {
	if item.Thumbnail == "" {
		return nil, nil
	}
	size, err := fileSize(item.Thumbnail)
	if err != nil {
		return nil, fmt.Errorf("stat thumbnail: %w", err)
	}
	f, err := os.Open(item.Thumbnail)
	if err != nil {
		return nil, fmt.Errorf("open thumbnail: %w", err)
	}
	defer f.Close()
	thumb, err := a.client.UploadFile(&gogram.ReaderAtSource{Reader: &gateReaderAt{file: f, ctx: opts.Upload.Ctx}, Size: size, Name: filepath.Base(item.Thumbnail)}, opts.Upload)
	if err != nil {
		return nil, fmt.Errorf("upload thumbnail: %w", err)
	}
	return thumb, nil
}
func uploadedMedia(file, thumb gogram.InputFile, item MediaItem, kind string, opts *gogram.MediaOptions) gogram.InputMedia {
	if kind == MediaPhoto {
		return &gogram.InputMediaUploadedPhoto{File: file}
	}
	attrs := opts.Attributes
	if len(attrs) == 0 {
		attrs = []gogram.DocumentAttribute{&gogram.DocumentAttributeFilename{FileName: item.Filename}}
	}
	return &gogram.InputMediaUploadedDocument{File: file, Thumb: thumb, MimeType: opts.MimeType, Attributes: attrs, ForceFile: kind == MediaDocument}
}
func mediaOptions(ctx context.Context, item MediaItem, progress Progress, gate Gate, kind string) *gogram.MediaOptions {
	opts := &gogram.MediaOptions{Caption: item.Caption, FileName: item.Filename, ParseMode: "", MimeType: item.MIMEType, ForceDocument: kind == MediaDocument, Upload: &gogram.UploadOptions{Threads: defaultThreads, ChunkSize: defaultChunkSize, Ctx: ctx, ProgressCallback: uploadProgress(progress), ProgressInterval: 1}}
	opts.Thumb = item.Thumbnail
	switch kind {
	case MediaVideo:
		opts.Attributes = []gogram.DocumentAttribute{&gogram.DocumentAttributeFilename{FileName: item.Filename}, &gogram.DocumentAttributeVideo{Duration: float64(item.Duration), W: int32(item.Width), H: int32(item.Height), SupportsStreaming: item.Streaming}}
	case MediaAudio:
		opts.Attributes = []gogram.DocumentAttribute{&gogram.DocumentAttributeFilename{FileName: item.Filename}, &gogram.DocumentAttributeAudio{Duration: int32(item.Duration)}}
	case MediaAnimation:
		opts.Attributes = []gogram.DocumentAttribute{&gogram.DocumentAttributeFilename{FileName: item.Filename}, &gogram.DocumentAttributeAnimated{}}
	}
	return opts
}
func uploadProgress(fn Progress) func(*gogram.ProgressInfo) {
	if fn == nil {
		return nil
	}
	return func(p *gogram.ProgressInfo) {
		if p != nil {
			fn(p.Current, p.TotalSize)
		}
	}
}
func referenceFromMessage(m *gogram.NewMessage, kind string) (string, error) {
	if m == nil || m.Message == nil || m.Message.Media == nil {
		return "", errors.New("Telegram returned message without media")
	}
	ref := ReusableReference{Kind: kind}
	switch media := m.Message.Media.(type) {
	case *gogram.MessageMediaDocument:
		if kind == MediaPhoto {
			return "", ErrInvalidMedia
		}
		if d, ok := media.Document.(*gogram.DocumentObj); ok {
			ref.Document = &DocumentReference{ID: d.ID, AccessHash: d.AccessHash, FileReference: d.FileReference, DCID: d.DcID, MIMEType: d.MimeType, Size: d.Size}
		}
	case *gogram.MessageMediaPhoto:
		if kind != MediaPhoto {
			return "", ErrInvalidMedia
		}
		if p, ok := media.Photo.(*gogram.PhotoObj); ok {
			ref.Photo = &PhotoReference{ID: p.ID, AccessHash: p.AccessHash, FileReference: p.FileReference}
		}
	}
	if ref.Document == nil && ref.Photo == nil {
		return "", errors.New("Telegram returned unsupported media reference")
	}
	b, err := json.Marshal(ref)
	return string(b), err
}
func inboundFromMessage(m *gogram.NewMessage) Inbound {
	in := Inbound{MessageID: m.ID, Text: m.MessageText(), ChatID: m.ChatID()}
	if m.Message != nil {
		if sender, ok := m.Message.FromID.(*gogram.PeerUser); ok {
			in.SenderID = sender.UserID
		}
		in.Date = time.Unix(int64(m.Message.Date), 0)
		if reply, ok := m.Message.ReplyTo.(*gogram.MessageReplyHeaderObj); ok {
			in.ReplyToMessageID = reply.ReplyToMsgID
		}
		switch media := m.Message.Media.(type) {
		case *gogram.MessageMediaDocument:
			if d, ok := media.Document.(*gogram.DocumentObj); ok {
				in.MediaKind = MediaDocument
				in.Document = &DocumentReference{ID: d.ID, AccessHash: d.AccessHash, FileReference: d.FileReference, DCID: d.DcID, MIMEType: d.MimeType, Size: d.Size}
				in.Size = d.Size
				in.MIMEType = d.MimeType
				for _, attr := range d.Attributes {
					switch value := attr.(type) {
					case *gogram.DocumentAttributeFilename:
						in.Filename = value.FileName
					case *gogram.DocumentAttributeVideo:
						in.MediaKind = MediaVideo
					case *gogram.DocumentAttributeAudio:
						in.MediaKind = MediaAudio
					case *gogram.DocumentAttributeAnimated:
						in.MediaKind = MediaAnimation
					}
				}
			}
		case *gogram.MessageMediaPhoto:
			if p, ok := media.Photo.(*gogram.PhotoObj); ok {
				in.MediaKind = MediaPhoto
				in.Photo = &PhotoReference{ID: p.ID, AccessHash: p.AccessHash, FileReference: p.FileReference}
			}
		}
	}
	return in
}
func buildMarkup(rows []ButtonRow) gogram.ReplyMarkup {
	out := make([]*gogram.KeyboardButtonRow, 0, len(rows))
	for _, row := range rows {
		buttons := make([]gogram.KeyboardButton, 0, len(row))
		for _, b := range row {
			if b.URL != "" {
				buttons = append(buttons, &gogram.KeyboardButtonURL{Text: b.Text, URL: b.URL})
			} else {
				buttons = append(buttons, &gogram.KeyboardButtonCallback{Text: b.Text, Data: []byte(b.Data)})
			}
		}
		out = append(out, &gogram.KeyboardButtonRow{Buttons: buttons})
	}
	return &gogram.ReplyInlineMarkup{Rows: out}
}

type participantState struct{ kind string }

func (p participantState) isMember() (bool, error) {
	switch p.kind {
	case "member", "admin", "creator":
		return true, nil
	case "left", "banned":
		return false, nil
	default:
		return false, fmt.Errorf("unknown participant state %q", p.kind)
	}
}
