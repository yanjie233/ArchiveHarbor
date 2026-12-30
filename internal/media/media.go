package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	_ "image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

type Mode int

const (
	Preview Mode = iota
	Lossless
)

type Kind string

const (
	Photo     Kind = "photo"
	Video     Kind = "video"
	Animation Kind = "animation"
	Audio     Kind = "audio"
	Document  Kind = "document"
)

type Item struct {
	Path, OriginalName, MIME, Thumbnail string
	Type                                Kind
	Width, Height                       int
	Duration                            time.Duration
}
type Options struct {
	FFmpeg, FFprobe                                 string
	MaxImageBytes                                   int64
	MaxDimension, ThumbnailWidth, ThumbnailMaxBytes int
	VideoMaxDuration                                time.Duration
}
type Processor struct{ Options Options }

func DefaultOptions() Options {
	return Options{MaxImageBytes: 10 << 20, MaxDimension: 2560, ThumbnailWidth: 320, ThumbnailMaxBytes: 200 << 10, VideoMaxDuration: 10 * time.Minute}
}
func options(in Options) Options {
	d := DefaultOptions()
	if in.MaxImageBytes > 0 {
		d.MaxImageBytes = in.MaxImageBytes
	}
	if in.MaxDimension > 0 {
		d.MaxDimension = in.MaxDimension
	}
	if in.ThumbnailWidth > 0 {
		d.ThumbnailWidth = in.ThumbnailWidth
	}
	if in.ThumbnailMaxBytes > 0 {
		d.ThumbnailMaxBytes = in.ThumbnailMaxBytes
	}
	if in.VideoMaxDuration > 0 {
		d.VideoMaxDuration = in.VideoMaxDuration
	}
	d.FFmpeg = in.FFmpeg
	d.FFprobe = in.FFprobe
	return d
}
func (p Processor) Plan(ctx context.Context, paths []string, mode Mode, workdir string) ([]Item, error) {
	if err := os.MkdirAll(workdir, 0700); err != nil {
		return nil, err
	}
	o := options(p.Options)
	items := make([]Item, 0, len(paths))
	for _, name := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		it, err := p.process(ctx, name, mode, workdir, o)
		if err != nil {
			return nil, err
		}
		items = append(items, it)
	}
	return items, nil
}
func sniff(path string) (string, error) {
	f, e := os.Open(path)
	if e != nil {
		return "", e
	}
	defer f.Close()
	b := make([]byte, 512)
	n, e := io.ReadFull(f, b)
	if e != nil && e != io.EOF && e != io.ErrUnexpectedEOF {
		return "", e
	}
	if n > 0 {
		b = b[:n]
	}
	return http.DetectContentType(b), nil
}
func (p Processor) process(ctx context.Context, name string, mode Mode, dir string, o Options) (Item, error) {
	mime, e := sniff(name)
	if e != nil {
		return Item{}, e
	}
	item := Item{Path: name, OriginalName: filepath.Base(name), MIME: mime, Type: Document}
	if mode == Lossless {
		return item, nil
	}
	// Signature based routing handles formats whose MIME depends on a filename.
	ext := strings.ToLower(filepath.Ext(name))
	if mime == "application/octet-stream" {
		switch ext {
		case ".mkv":
			mime = "video/x-matroska"
		case ".avi":
			mime = "video/x-msvideo"
		case ".flac":
			mime = "audio/flac"
		case ".mp3":
			mime = "audio/mpeg"
		case ".wav":
			mime = "audio/wav"
		case ".ogg":
			mime = "audio/ogg"
		case ".m4a":
			mime = "audio/mp4"
		case ".mp4":
			mime = "video/mp4"
		case ".mov":
			mime = "video/quicktime"
		case ".m4v":
			mime = "video/x-m4v"
		}
	}
	item.MIME = mime
	switch {
	case mime == "image/gif":
		item.Type = Animation
		return item, nil
	case strings.HasPrefix(mime, "image/") && (mime == "image/jpeg" || mime == "image/png" || mime == "image/webp"):
		var decoded image.Image
		if mime == "image/webp" {
			// Do not ask ffmpeg to fully decode untrusted dimensions before checking
			// the pixel budget. If ffprobe is unavailable, keep the file lossless.
			if o.FFmpeg == "" || o.FFprobe == "" {
				return item, nil
			}
			w, h, err := probeImageDimensions(ctx, o.FFprobe, name)
			if err != nil || !validImageDimensions(w, h) {
				return item, nil
			}
			tmp := outputPath(dir, name, ".decode.png")
			if err := run(ctx, o.FFmpeg, "-v", "error", "-i", name, "-frames:v", "1", "-y", tmp); err != nil {
				return item, nil
			}
			defer os.Remove(tmp)
			f, err := os.Open(tmp)
			if err != nil {
				return item, nil
			}
			cfg, _, cfgErr := image.DecodeConfig(f)
			f.Close()
			if cfgErr != nil || !validImageDimensions(cfg.Width, cfg.Height) {
				return item, nil
			}
			f, err = os.Open(tmp)
			if err != nil {
				return item, nil
			}
			decoded, _, err = image.Decode(f)
			f.Close()
			if err != nil {
				return item, nil
			}
		} else {
			f, err := os.Open(name)
			if err != nil {
				return item, err
			}
			cfg, _, err := image.DecodeConfig(f)
			f.Close()
			if err != nil {
				return item, nil
			}
			if !validImageDimensions(cfg.Width, cfg.Height) {
				return item, nil
			}
			f, err = os.Open(name)
			if err != nil {
				return item, err
			}
			decoded, _, err = image.Decode(f)
			f.Close()
			if err != nil {
				return item, nil
			}
		}
		b := decoded.Bounds()
		w, h := b.Dx(), b.Dy()
		item.Width, item.Height = w, h
		if w <= 0 || h <= 0 || float64(max(w, h))/float64(min(w, h)) > 20 {
			return item, nil
		}
		item.Type = Photo
		st, err := os.Stat(name)
		if err != nil {
			return item, err
		}
		if st.Size() <= o.MaxImageBytes && max(w, h) <= o.MaxDimension && w+h <= 10000 {
			return item, nil
		}
		dst := resizeLanczos(decoded, o.MaxDimension)
		item.Width, item.Height = dst.Bounds().Dx(), dst.Bounds().Dy()
		out, err := jpegBytes(dst, 94)
		if err != nil {
			return item, err
		}
		for _, q := range []int{93, 92} {
			if int64(len(out)) <= o.MaxImageBytes {
				break
			}
			out, err = jpegBytes(dst, q)
			if err != nil {
				return item, err
			}
		}
		if int64(len(out)) > o.MaxImageBytes {
			return item, nil
		}
		target := outputPath(dir, name, ".preview.jpg")
		if err = os.WriteFile(target, out, 0600); err != nil {
			return item, err
		}
		item.Path, item.MIME = target, "image/jpeg"
		return item, nil
	case strings.HasPrefix(mime, "audio/") || isAudioExt(ext):
		item.Type = Audio
		return item, nil
	case strings.HasPrefix(mime, "video/") || isVideoExt(ext):
		return processVideo(ctx, item, name, dir, o)
	default:
		return item, nil
	}
}
func isAudioExt(e string) bool {
	switch e {
	case ".flac", ".mp3", ".wav", ".ogg", ".m4a", ".aac", ".opus":
		return true
	}
	return false
}
func isVideoExt(e string) bool {
	switch e {
	case ".mp4", ".mov", ".m4v", ".mkv", ".avi":
		return true
	}
	return false
}
func validImageDimensions(w, h int) bool {
	const maxPixels int64 = 100_000_000
	return w > 0 && h > 0 && int64(w) <= maxPixels/int64(h)
}

func probeImageDimensions(ctx context.Context, ffprobe, path string) (int, int, error) {
	cmd := exec.CommandContext(ctx, ffprobe, "-v", "error", "-select_streams", "v:0", "-show_entries", "stream=width,height", "-of", "json", path)
	data, err := cmd.Output()
	if err != nil {
		return 0, 0, err
	}
	var result struct {
		Streams []struct {
			Width  int `json:"width"`
			Height int `json:"height"`
		} `json:"streams"`
	}
	if err = json.Unmarshal(data, &result); err != nil {
		return 0, 0, err
	}
	if len(result.Streams) == 0 {
		return 0, 0, fmt.Errorf("ffprobe returned no image stream")
	}
	return result.Streams[0].Width, result.Streams[0].Height, nil
}

func outputPath(dir, source, suffix string) string {
	sum := sha256.Sum256([]byte(filepath.Clean(source)))
	return filepath.Join(dir, fmt.Sprintf("%s.%x%s", filepath.Base(source), sum[:6], suffix))
}

func run(ctx context.Context, bin string, args ...string) error {
	c := exec.CommandContext(ctx, bin, args...)
	c.Stdout = io.Discard
	c.Stderr = io.Discard
	return c.Run()
}

type probe struct {
	Format struct {
		Duration string `json:"duration"`
	} `json:"format"`
	Streams []struct {
		CodecType string `json:"codec_type"`
		CodecName string `json:"codec_name"`
		Width     int    `json:"width"`
		Height    int    `json:"height"`
		Duration  string `json:"duration"`
	} `json:"streams"`
}

func processVideo(ctx context.Context, it Item, name, dir string, o Options) (Item, error) {
	if o.FFprobe == "" {
		return it, nil
	}
	cmd := exec.CommandContext(ctx, o.FFprobe, "-v", "error", "-show_entries", "format=duration:stream=codec_type,codec_name,width,height,duration", "-of", "json", name)
	data, err := cmd.Output()
	if err != nil {
		return it, nil
	}
	var meta probe
	if json.Unmarshal(data, &meta) != nil {
		return it, nil
	}
	var v, a *struct {
		CodecType string `json:"codec_type"`
		CodecName string `json:"codec_name"`
		Width     int    `json:"width"`
		Height    int    `json:"height"`
		Duration  string `json:"duration"`
	}
	for i := range meta.Streams {
		s := &meta.Streams[i]
		if s.CodecType == "video" && v == nil {
			v = s
		}
		if s.CodecType == "audio" && a == nil {
			a = s
		}
	}
	if v == nil {
		return it, nil
	}
	it.Type = Video
	it.Width, it.Height = v.Width, v.Height
	duration := meta.Format.Duration
	if duration == "" {
		duration = v.Duration
	}
	if sec, e := strconvParseFloat(duration); e == nil && sec >= 0 {
		it.Duration = time.Duration(sec * float64(time.Second))
	}
	if o.VideoMaxDuration > 0 && it.Duration > o.VideoMaxDuration {
		return it, nil
	}
	if o.FFmpeg != "" {
		thumb := outputPath(dir, name, ".thumb.jpg")
		for _, q := range []int{5, 10, 15} {
			filter := fmt.Sprintf("scale=w='if(gte(iw,ih),min(%d,iw),-2)':h='if(gte(iw,ih),-2,min(%d,ih))'", o.ThumbnailWidth, o.ThumbnailWidth)
			e := run(ctx, o.FFmpeg, "-v", "error", "-threads", "1", "-i", name, "-frames:v", "1", "-vf", filter, "-q:v", fmt.Sprint(q), "-y", thumb)
			if e != nil {
				continue
			}
			if st, e := os.Stat(thumb); e == nil && st.Size() <= int64(o.ThumbnailMaxBytes) {
				it.Thumbnail = thumb
				break
			}
		}
		if it.Thumbnail == "" {
			_ = os.Remove(thumb)
		}
	}
	ext := strings.ToLower(filepath.Ext(name))
	if (ext == ".mkv" || ext == ".avi") && o.FFmpeg != "" {
		if (v.CodecName != "h264" && v.CodecName != "hevc") || (a != nil && a.CodecName != "aac") {
			return it, nil
		}
		target := outputPath(dir, name, ".preview.mp4")
		if run(ctx, o.FFmpeg, "-v", "error", "-i", name, "-map", "0:v:0", "-map", "0:a?", "-c", "copy", "-movflags", "+faststart", "-threads", "1", "-y", target) == nil {
			it.Path = target
		} else {
			_ = os.Remove(target)
		}
	}
	return it, nil
}
func strconvParseFloat(s string) (float64, error) {
	var n float64
	_, err := fmt.Sscanf(s, "%f", &n)
	return n, err
}
func resizeLanczos(src image.Image, long int) *image.RGBA {
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	scale := math.Min(1, float64(long)/float64(max(w, h)))
	nw, nh := max(1, int(math.Round(float64(w)*scale))), max(1, int(math.Round(float64(h)*scale)))
	tmp := image.NewRGBA(image.Rect(0, 0, nw, h))
	dst := image.NewRGBA(image.Rect(0, 0, nw, nh))
	for y := 0; y < h; y++ {
		for x := 0; x < nw; x++ {
			cx := (float64(x)+.5)/float64(nw)*float64(w) - .5
			var r, g, bl, a, ws float64
			for i := int(math.Floor(cx)) - 3; i <= int(math.Floor(cx))+4; i++ {
				ix := min(max(i, 0), w-1)
				weight := lanczos((float64(i) - cx) * math.Min(1, float64(nw)/float64(w)))
				c := src.At(b.Min.X+ix, b.Min.Y+y)
				cr, cg, cb, ca := c.RGBA()
				r += float64(cr) * weight
				g += float64(cg) * weight
				bl += float64(cb) * weight
				a += float64(ca) * weight
				ws += weight
			}
			if ws != 0 {
				tmp.SetRGBA(x, y, colorRGBA(r/ws, g/ws, bl/ws, a/ws))
			}
		}
	}
	for y := 0; y < nh; y++ {
		cy := (float64(y)+.5)/float64(nh)*float64(h) - .5
		for x := 0; x < nw; x++ {
			var r, g, bl, a, ws float64
			for i := int(math.Floor(cy)) - 3; i <= int(math.Floor(cy))+4; i++ {
				iy := min(max(i, 0), h-1)
				weight := lanczos((float64(i) - cy) * math.Min(1, float64(nh)/float64(h)))
				rr, gg, bb, aa := tmp.At(x, iy).RGBA()
				r += float64(rr) * weight
				g += float64(gg) * weight
				bl += float64(bb) * weight
				a += float64(aa) * weight
				ws += weight
			}
			if ws != 0 {
				dst.SetRGBA(x, y, colorRGBA(r/ws, g/ws, bl/ws, a/ws))
			}
		}
	}
	return dst
}
func colorRGBA(r, g, b, a float64) (c color.RGBA) {
	return color.RGBA{uint8(clamp(r / 257)), uint8(clamp(g / 257)), uint8(clamp(b / 257)), uint8(clamp(a / 257))}
}
func clamp(v float64) float64 { return math.Max(0, math.Min(255, math.Round(v))) }
func lanczos(x float64) float64 {
	x = math.Abs(x)
	if x == 0 {
		return 1
	}
	if x >= 4 {
		return 0
	}
	return math.Sin(math.Pi*x) * math.Sin(math.Pi*x/4) / (math.Pi * math.Pi * x * x / 4)
}
func jpegBytes(im image.Image, q int) ([]byte, error) {
	var b bytes.Buffer
	err := jpeg.Encode(&b, im, &jpeg.Options{Quality: q})
	return b.Bytes(), err
}
func LosslessHash(path string) ([32]byte, error) {
	f, e := os.Open(path)
	if e != nil {
		return [32]byte{}, e
	}
	defer f.Close()
	h := sha256.New()
	if _, e = io.Copy(h, f); e != nil {
		return [32]byte{}, e
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}
func DecodePNG(r io.Reader) (image.Image, error) { return png.Decode(r) }
