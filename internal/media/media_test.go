package media

import (
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

const ffmpegDir = "/root/.hermes/cache/scratch/archiveharbor-tools/ffmpeg"

func fixtureTool(t *testing.T, name string) string {
	t.Helper()
	p := filepath.Join(ffmpegDir, name)
	if _, err := os.Stat(p); err != nil {
		t.Skipf("fixture tool %s unavailable", p)
	}
	return p
}

func runFixture(t *testing.T, args ...string) {
	t.Helper()
	cmd := exec.Command(args[0], args[1:]...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("fixture command: %v: %s", err, out)
	}
}

func TestLosslessKeepsOriginalAndHash(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x.jpg")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	if err = jpeg.Encode(f, image.NewRGBA(image.Rect(0, 0, 32, 24)), nil); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := LosslessHash(p)
	if err != nil {
		t.Fatal(err)
	}
	items, err := (Processor{}).Plan(context.Background(), []string{p}, Lossless, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	after, err := LosslessHash(p)
	if err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatal("source changed")
	}
	if items[0].Path != p {
		t.Fatalf("path %q", items[0].Path)
	}
}

func TestPreviewResizesToLongEdgeAndBoundsBytes(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "portrait.jpg")
	im := image.NewRGBA(image.Rect(0, 0, 1200, 4000))
	for y := 0; y < 4000; y += 32 {
		for x := 0; x < 1200; x += 32 {
			im.Set(x, y, color.RGBA{uint8(x), uint8(y), uint8(x + y), 255})
		}
	}
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	if err = jpeg.Encode(f, im, &jpeg.Options{Quality: 96}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	outDir := t.TempDir()
	items, err := (Processor{}).Plan(context.Background(), []string{p}, Preview, outDir)
	if err != nil {
		t.Fatal(err)
	}
	it := items[0]
	if it.Type != Photo || it.Path == p || it.MIME != "image/jpeg" {
		t.Fatalf("unexpected item: %+v", it)
	}
	if it.Width != 768 || it.Height != 2560 {
		t.Fatalf("dimensions = %dx%d, want 768x2560", it.Width, it.Height)
	}
	st, err := os.Stat(it.Path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() > 10<<20 {
		t.Fatalf("preview has %d bytes", st.Size())
	}
}

func TestPreviewDecodesWebPAndRoutesAudioFormats(t *testing.T) {
	ffmpeg := fixtureTool(t, "ffmpeg")
	dir := t.TempDir()
	webp := filepath.Join(dir, "image.webp")
	runFixture(t, ffmpeg, "-v", "error", "-f", "lavfi", "-i", "color=c=red:s=64x48", "-frames:v", "1", "-c:v", "libwebp", "-y", webp)
	items, err := (Processor{Options: Options{FFmpeg: ffmpeg}}).Plan(context.Background(), []string{webp}, Preview, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if items[0].Type != Photo || items[0].Width != 64 || items[0].Height != 48 {
		t.Fatalf("webp: %+v", items[0])
	}
	for _, tc := range []struct{ ext, codec string }{{"flac", "flac"}, {"mp3", "libmp3lame"}, {"wav", "pcm_s16le"}, {"ogg", "libvorbis"}, {"m4a", "aac"}} {
		p := filepath.Join(dir, "audio."+tc.ext)
		runFixture(t, ffmpeg, "-v", "error", "-f", "lavfi", "-i", "sine=frequency=440:duration=0.2", "-c:a", tc.codec, "-y", p)
		got, err := (Processor{Options: Options{FFprobe: fixtureTool(t, "ffprobe")}}).Plan(context.Background(), []string{p}, Preview, t.TempDir())
		if err != nil {
			t.Fatalf("%s: %v", tc.ext, err)
		}
		if got[0].Type != Audio {
			t.Errorf("%s routed as %s (%s)", tc.ext, got[0].Type, got[0].MIME)
		}
	}
}

func TestVideoMetadataThumbnailAndMKVRemux(t *testing.T) {
	ffmpeg, ffprobe := fixtureTool(t, "ffmpeg"), fixtureTool(t, "ffprobe")
	dir := t.TempDir()
	mkv := filepath.Join(dir, "clip.mkv")
	runFixture(t, ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc=size=160x90:rate=10", "-f", "lavfi", "-i", "sine=frequency=440:duration=0.6", "-t", "0.6", "-c:v", "libx264", "-threads", "1", "-pix_fmt", "yuv420p", "-c:a", "aac", "-y", mkv)
	outDir := t.TempDir()
	items, err := (Processor{Options: Options{FFmpeg: ffmpeg, FFprobe: ffprobe}}).Plan(context.Background(), []string{mkv}, Preview, outDir)
	if err != nil {
		t.Fatal(err)
	}
	it := items[0]
	if it.Type != Video || it.Width != 160 || it.Height != 90 {
		t.Fatalf("video metadata: %+v", it)
	}
	if it.Duration < 590*time.Millisecond || it.Duration > 700*time.Millisecond {
		t.Fatalf("duration = %s", it.Duration)
	}
	if it.Thumbnail == "" {
		t.Fatalf("missing thumbnail: %+v", it)
	}
	thumb, err := os.Stat(it.Thumbnail)
	if err != nil {
		t.Fatal(err)
	}
	if thumb.Size() > 200<<10 {
		t.Fatalf("thumbnail bytes=%d", thumb.Size())
	}
	if it.Path == mkv || filepath.Ext(it.Path) != ".mp4" {
		t.Fatalf("mkv not remuxed: %+v", it)
	}
	data, err := exec.Command(ffprobe, "-v", "error", "-show_entries", "format=format_name", "-of", "json", it.Path).Output()
	if err != nil {
		t.Fatal(err)
	}
	var info struct {
		Format struct {
			Name string `json:"format_name"`
		} `json:"format"`
	}
	if err = json.Unmarshal(data, &info); err != nil {
		t.Fatal(err)
	}
	if info.Format.Name == "" || (info.Format.Name != "mov,mp4,m4a,3gp,3g2,mj2") {
		t.Fatalf("remux format %q", info.Format.Name)
	}
}
