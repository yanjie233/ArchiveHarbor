package telegram

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	gogram "github.com/amarnathcjd/gogram/telegram"
)

func TestGogramEventRouterRejectsNamedHandler(t *testing.T) {
	client, err := gogram.NewClient(gogram.ClientConfig{AppID: 6, AppHash: "test", NoUpdates: false, NoPreconnect: true, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Stop()
	named := gogram.MessageHandler(func(*gogram.NewMessage) error { return nil })
	if handle := client.On(gogram.OnNewMessage, named); handle != nil {
		t.Fatal("named handler unexpectedly accepted by variadic router")
	}
}

func TestProductionRegistrationDispatchesShortMessage(t *testing.T) {
	client, err := gogram.NewClient(gogram.ClientConfig{AppID: 6, AppHash: "test", NoUpdates: false, NoPreconnect: true, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Stop()
	var mu sync.Mutex
	called := false
	got := Inbound{}
	messageHandler := func(m *gogram.NewMessage) error {
		if m == nil || m.Message == nil || m.Message.Out || !m.IsPrivate() {
			return nil
		}
		mu.Lock()
		got = inboundFromMessage(m)
		called = true
		mu.Unlock()
		return nil
	}
	if handle := client.On(gogram.OnNewMessage, messageHandler); handle == nil {
		t.Fatal("gogram rejected the direct production message handler")
	}
	client.Cache.UpdatePeersToCache([]gogram.User{&gogram.UserObj{ID: 7, AccessHash: 11}}, nil)
	gogram.HandleIncomingUpdates(&gogram.UpdateShortMessage{ID: 1, UserID: 7, Date: 1, Message: "/start"}, client)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		wasCalled, in := called, got
		mu.Unlock()
		if wasCalled {
			if in.Text != "/start" || in.SenderID != 7 || in.ChatID != 7 {
				t.Fatalf("unexpected inbound: %+v", in)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("production message handler did not run for incoming private /start")
}

func TestReusableReferenceRoundTripAndKindSafety(t *testing.T) {
	original := ReusableReference{Kind: MediaDocument, Document: &DocumentReference{ID: 19, AccessHash: 23, FileReference: []byte{1, 2, 3}}}
	encoded, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var decoded ReusableReference
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Kind != original.Kind || decoded.Document == nil || decoded.Document.ID != 19 || string(decoded.Document.FileReference) != string(original.Document.FileReference) {
		t.Fatalf("round trip mismatch: %+v", decoded)
	}
	media, err := decoded.inputMedia()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := media.(*gogram.InputMediaDocument); !ok {
		t.Fatalf("document ref mapped to %T", media)
	}
}

func TestMapParticipantState(t *testing.T) {
	cases := []struct {
		name        string
		participant any
		want        bool
	}{
		{"member", participantState{kind: "member"}, true},
		{"admin", participantState{kind: "admin"}, true},
		{"creator", participantState{kind: "creator"}, true},
		{"left", participantState{kind: "left"}, false},
		{"banned", participantState{kind: "banned"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.participant.(participantState).isMember()
			if err != nil || got != tc.want {
				t.Fatalf("got %v, %v; want %v, nil", got, err, tc.want)
			}
		})
	}
}

func TestMediaKindDetectionAndAlbumBounds(t *testing.T) {
	if got, err := outgoingKind(MediaItem{Path: "photo.jpg", Kind: MediaPhoto}); err != nil || got != MediaPhoto {
		t.Fatalf("photo kind: %q %v", got, err)
	}
	if got, err := outgoingKind(MediaItem{Path: "clip.mp4", MIMEType: "video/mp4"}); err != nil || got != MediaDocument {
		t.Fatalf("media defaults to lossless document: %q %v", got, err)
	}
	if _, err := validateAlbum(make([]MediaItem, 11)); err == nil {
		t.Fatal("expected album size validation error")
	}
}

func TestLogicalMediaKindsAndDocumentAttributes(t *testing.T) {
	for _, kind := range []string{MediaPhoto, MediaVideo, MediaAudio, MediaAnimation, MediaDocument} {
		got, err := outgoingKind(MediaItem{Path: "asset.bin", Kind: kind})
		if err != nil || got != kind {
			t.Errorf("kind %q => %q, %v", kind, got, err)
		}
	}
	for kind, want := range map[string]any{
		MediaVideo:     &gogram.DocumentAttributeVideo{},
		MediaAudio:     &gogram.DocumentAttributeAudio{},
		MediaAnimation: &gogram.DocumentAttributeAnimated{},
	} {
		opts := mediaOptions(context.Background(), MediaItem{Kind: kind, Filename: "asset", Duration: 17, Width: 640, Height: 360, Streaming: true}, nil, nil, kind)
		if len(opts.Attributes) != 2 {
			t.Fatalf("%s attributes = %#v", kind, opts.Attributes)
		}
		if reflect.TypeOf(opts.Attributes[1]) != reflect.TypeOf(want) {
			t.Errorf("%s attribute = %T, want %T", kind, opts.Attributes[1], want)
		}
		if opts.ForceDocument {
			t.Errorf("%s should use native Telegram media attributes", kind)
		}
	}
	if !mediaOptions(context.Background(), MediaItem{}, nil, nil, MediaDocument).ForceDocument {
		t.Fatal("document must be forced as file")
	}
}

func TestUploadedMediaAttachesUploadedThumbnailAndPreservesAttributes(t *testing.T) {
	dir := t.TempDir()
	thumb := dir + "/preview.jpg"
	if err := os.WriteFile(thumb, []byte("thumbnail"), 0600); err != nil {
		t.Fatal(err)
	}
	opts := mediaOptions(context.Background(), MediaItem{Kind: MediaVideo, Filename: "clip.mp4", MIMEType: "video/mp4", Thumbnail: thumb, Duration: 12, Width: 320, Height: 240, Streaming: true}, nil, nil, MediaVideo)
	media := uploadedMedia(&gogram.InputFileObj{}, &gogram.InputFileObj{}, MediaItem{Kind: MediaVideo, Filename: "clip.mp4", MIMEType: "video/mp4", Thumbnail: thumb, Duration: 12, Width: 320, Height: 240, Streaming: true}, MediaVideo, opts)
	doc, ok := media.(*gogram.InputMediaUploadedDocument)
	if !ok {
		t.Fatalf("got %T", media)
	}
	if doc.Thumb == nil {
		t.Fatal("uploaded thumbnail missing")
	}
	if len(doc.Attributes) != 2 {
		t.Fatalf("attributes = %#v", doc.Attributes)
	}
	if _, ok := doc.Attributes[1].(*gogram.DocumentAttributeVideo); !ok {
		t.Fatalf("video attribute lost: %T", doc.Attributes[1])
	}
	if doc.ForceFile {
		t.Fatal("video was forced to generic document")
	}
}

func TestReuseReferenceRequiresReceiptLogicalKind(t *testing.T) {
	for _, kind := range []string{MediaDocument, MediaVideo, MediaAudio, MediaAnimation} {
		r := ReusableReference{Kind: kind, Document: &DocumentReference{ID: 1}}
		if _, err := r.inputMedia(); err != nil {
			t.Errorf("%s reference rejected: %v", kind, err)
		}
	}
	r := ReusableReference{Kind: MediaVideo, Document: &DocumentReference{ID: 1}}
	b, _ := json.Marshal(r)
	var decoded ReusableReference
	_ = json.Unmarshal(b, &decoded)
	if decoded.Kind != MediaVideo {
		t.Fatalf("logical kind collapsed: %#v", decoded)
	}
	if _, err := decoded.inputMedia(); err != nil {
		t.Fatal(err)
	}
}

func TestBuildMarkupSupportsURLsAndEmptyKeyboard(t *testing.T) {
	markup, ok := buildMarkup([]ButtonRow{{{Text: "join", URL: "https://example.test"}, {Text: "do", Data: "x"}}}).(*gogram.ReplyInlineMarkup)
	if !ok || len(markup.Rows) != 1 || len(markup.Rows[0].Buttons) != 2 {
		t.Fatalf("unexpected markup %#v", markup)
	}
	if button, ok := markup.Rows[0].Buttons[0].(*gogram.KeyboardButtonURL); !ok || button.URL != "https://example.test" {
		t.Fatalf("URL button = %#v", markup.Rows[0].Buttons[0])
	}
	if _, ok := markup.Rows[0].Buttons[1].(*gogram.KeyboardButtonCallback); !ok {
		t.Fatalf("callback button = %T", markup.Rows[0].Buttons[1])
	}
	empty, ok := buildMarkup(nil).(*gogram.ReplyInlineMarkup)
	if !ok || len(empty.Rows) != 0 {
		t.Fatalf("empty markup doesn't clear rows: %#v", empty)
	}
}

func TestInboundReplyToAndKindAttributes(t *testing.T) {
	msg := &gogram.NewMessage{Message: &gogram.MessageObj{ID: 9, Date: 1, ReplyTo: &gogram.MessageReplyHeaderObj{ReplyToMsgID: 42}, Media: &gogram.MessageMediaDocument{Document: &gogram.DocumentObj{ID: 1, Attributes: []gogram.DocumentAttribute{&gogram.DocumentAttributeVideo{}}}}}}
	in := inboundFromMessage(msg)
	if in.ReplyToMessageID != 42 {
		t.Fatalf("reply target = %d", in.ReplyToMessageID)
	}
	if in.MediaKind != MediaVideo {
		t.Fatalf("logical inbound kind = %q", in.MediaKind)
	}
}

func TestGatedWriterProgressCountsUniqueBytes(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "progress")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var values []int64
	w := &gatedWriterAt{file: f, ctx: context.Background(), total: 6, progress: func(cur, _ int64) { values = append(values, cur) }}
	if _, err := w.WriteAt([]byte("abcd"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := w.WriteAt([]byte("cdef"), 2); err != nil {
		t.Fatal(err)
	}
	if values[len(values)-1] != 6 {
		t.Fatalf("unique-byte progress = %v", values)
	}
}

func TestAlbumValidatesSupportedLogicalKinds(t *testing.T) {
	for _, kind := range []string{MediaPhoto, MediaVideo, MediaDocument} {
		if _, err := validateAlbum([]MediaItem{{Path: "a", Kind: kind}, {Path: "b", Kind: kind}}); err != nil {
			t.Errorf("album kind %s rejected: %v", kind, err)
		}
	}
	for _, kind := range []string{MediaAudio, MediaAnimation} {
		if _, err := validateAlbum([]MediaItem{{Path: "a", Kind: kind}, {Path: "b", Kind: MediaPhoto}}); err == nil {
			t.Errorf("album kind %s accepted", kind)
		}
	}
}
