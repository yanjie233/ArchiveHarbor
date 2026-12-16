// Package archive plans bounded extraction and writes only regular files beneath
// a caller-owned destination. 7zz is used for formats Go's standard library lacks.
package archive

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"compress/bzip2"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const ChunkSize = 1 << 20
const maxListingBytes = 16 << 20

type Limits struct {
	MaxExtractedBytes, MaxSingleFileBytes int64
	MaxEntries                            int
	MaxCompressionRatio                   float64
}

func DefaultLimits() Limits { return Limits{8 << 30, 1900 << 20, 300, 1000} }

type Entry struct {
	Source, Name, SourceName  string
	Size                      int64
	Directory                 bool
	format                    string
	index                     int
	streamOffset, streamTotal int64
}
type PlanResult struct {
	Entries        []Entry
	TotalBytes     int64
	DirectoryCount int
	Archives       []string
	limits         Limits
	sources        map[string]os.FileInfo
}
type Result struct {
	Files                     []string
	TotalBytes                int64
	FileCount, DirectoryCount int
}
type Options struct {
	SevenZip, Password string
	Progress           func(done, total int64)
	Pause              func(context.Context) error
}

var ErrUnsafePath = errors.New("archive contains an unsafe path")
var ErrLimit = errors.New("archive exceeds configured limits")
var ErrPasswordRequired = errors.New("archive password is required")
var ErrPassword = errors.New("archive password is incorrect")

// ParsePasswordError classifies diagnostic errors from archive tools. Callers
// should use errors.Is, since the original error remains available as context.
func ParsePasswordError(err error) error {
	if err == nil || errors.Is(err, ErrPassword) || errors.Is(err, ErrPasswordRequired) {
		return err
	}
	s := strings.ToLower(err.Error())
	if strings.Contains(s, "wrong password") || strings.Contains(s, "password is incorrect") || strings.Contains(s, "headers error") && strings.Contains(s, "password") {
		return fmt.Errorf("%w: %v", ErrPassword, err)
	}
	if strings.Contains(s, "enter password") || strings.Contains(s, "password required") || strings.Contains(s, "can not open encrypted archive") {
		return fmt.Errorf("%w: %v", ErrPasswordRequired, err)
	}
	return err
}
func safeName(s string) (string, error) {
	s = strings.ReplaceAll(s, "\\", "/")
	if strings.ContainsAny(s, "\x00\r\n") || strings.HasPrefix(s, "/") || (len(s) > 1 && s[1] == ':') {
		return "", ErrUnsafePath
	}
	s = path.Clean(s)
	if s == "." || s == "" {
		return "", nil
	}
	if s == ".." || strings.HasPrefix(s, "../") {
		return "", ErrUnsafePath
	}
	return s, nil
}
func checkpoint(ctx context.Context, opt Options) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if opt.Pause != nil {
		return opt.Pause(ctx)
	}
	return nil
}

// Plan is the compatibility entry point for unencrypted archives.
func Plan(ctx context.Context, paths []string, limits Limits, sevenZip string, progress func(int64, int64)) (*PlanResult, error) {
	return PlanWithOptions(ctx, paths, limits, Options{SevenZip: sevenZip, Progress: progress})
}

// PlanWithOptions validates the complete archive before any destination writes.
// Passwords are used only by the child process and are never retained in plans.
func PlanWithOptions(ctx context.Context, paths []string, limits Limits, opt Options) (*PlanResult, error) {
	if limits.MaxEntries <= 0 || limits.MaxExtractedBytes <= 0 || limits.MaxSingleFileBytes <= 0 || math.IsNaN(limits.MaxCompressionRatio) || math.IsInf(limits.MaxCompressionRatio, 0) || limits.MaxCompressionRatio < 0 {
		return nil, fmt.Errorf("invalid archive limits")
	}
	p := &PlanResult{limits: limits, sources: map[string]os.FileInfo{}}
	used := map[string]int{}
	for _, input := range paths {
		if err := checkpoint(ctx, opt); err != nil {
			return nil, err
		}
		file, err := filepath.Abs(input)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(file)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("archive source is not a regular file")
		}
		p.Archives = append(p.Archives, file)
		p.sources[file] = info
		before := p.TotalBytes
		ext := strings.ToLower(filepath.Ext(file))
		switch {
		case ext == ".zip":
			err = planZip(ctx, file, p, used, opt)
		case isTar(file):
			err = planTar(ctx, file, p, used, opt)
		default:
			err = planExternal(ctx, file, p, used, opt)
		}
		if err != nil {
			return nil, err
		}
		if limits.MaxCompressionRatio > 0 && p.TotalBytes > before && (info.Size() == 0 || float64(p.TotalBytes-before)/float64(info.Size()) > limits.MaxCompressionRatio) {
			return nil, ErrLimit
		}
	}
	// Names must not conflict with an earlier regular file's parent directory.
	regular := map[string]bool{}
	for _, e := range p.Entries {
		if !e.Directory {
			regular[e.Name] = true
		}
	}
	for _, e := range p.Entries {
		for dir := path.Dir(e.Name); dir != "."; dir = path.Dir(dir) {
			if regular[dir] {
				return nil, fmt.Errorf("archive file/directory conflict: %s", dir)
			}
		}
	}
	return p, nil
}
func isTar(file string) bool {
	low := strings.ToLower(file)
	for _, suffix := range []string{".tar", ".tar.gz", ".tgz", ".tar.bz2", ".tbz2", ".tbz", ".tar.xz", ".txz", ".gz", ".bz2", ".xz"} {
		if strings.HasSuffix(low, suffix) {
			return true
		}
	}
	return false
}
func planZip(ctx context.Context, file string, p *PlanResult, used map[string]int, opt Options) error {
	z, err := zip.OpenReader(file)
	if err != nil {
		return err
	}
	defer z.Close()
	encrypted := false
	for i, f := range z.File {
		if err = checkpoint(ctx, opt); err != nil {
			return err
		}
		n, err := safeName(f.Name)
		if err != nil {
			return err
		}
		if !f.Mode().IsRegular() && !f.FileInfo().IsDir() {
			return fmt.Errorf("unsupported special ZIP entry %q", f.Name)
		}
		if f.Flags&1 != 0 || f.Method == 99 {
			encrypted = true
		}
		if n == "" {
			continue
		}
		if f.UncompressedSize64 > math.MaxInt64 {
			return ErrLimit
		}
		if !f.FileInfo().IsDir() && p.limits.MaxCompressionRatio > 0 && f.UncompressedSize64 > 0 && (f.CompressedSize64 == 0 || float64(f.UncompressedSize64)/float64(f.CompressedSize64) > p.limits.MaxCompressionRatio) {
			return ErrLimit
		}
		if err = appendEntry(p, Entry{Source: file, Name: n, SourceName: f.Name, Size: int64(f.UncompressedSize64), Directory: f.FileInfo().IsDir(), format: "zip", index: i}, used); err != nil {
			return err
		}
	}
	if encrypted {
		if opt.Password == "" {
			return ErrPasswordRequired
		}
		if opt.SevenZip == "" {
			return fmt.Errorf("encrypted ZIP requires configured 7zz path")
		}
		if err = verify7z(ctx, file, opt); err != nil {
			return err
		}
		for i := range p.Entries {
			if p.Entries[i].Source == file {
				p.Entries[i].format = "7z"
			}
		}
		setStreamOffsets(p, file)
	}
	return nil
}
func appendEntry(p *PlanResult, e Entry, used map[string]int) error {
	l := p.limits
	if len(p.Entries) >= l.MaxEntries {
		return ErrLimit
	}
	if !e.Directory {
		if e.Size < 0 || e.Size > l.MaxSingleFileBytes || e.Size > l.MaxExtractedBytes-p.TotalBytes {
			return ErrLimit
		}
		p.TotalBytes += e.Size
	} else {
		p.DirectoryCount++
	}
	if e.SourceName == "" {
		e.SourceName = e.Name
	}
	base := e.Name
	// Reserve generated names as well, so literal "name (2)" cannot collide.
	if _, ok := used[base]; ok {
		ext := path.Ext(base)
		for n := 2; ; n++ {
			candidate := strings.TrimSuffix(base, ext) + fmt.Sprintf(" (%d)", n) + ext
			if _, exists := used[candidate]; !exists {
				e.Name = candidate
				break
			}
		}
	}
	used[e.Name] = 1
	p.Entries = append(p.Entries, e)
	return nil
}
func setStreamOffsets(p *PlanResult, file string) {
	sizes := map[string]int64{}
	for i := range p.Entries {
		e := &p.Entries[i]
		if e.Source == file && !e.Directory {
			e.streamOffset = sizes[e.SourceName]
			sizes[e.SourceName] += e.Size
		}
	}
	for i := range p.Entries {
		e := &p.Entries[i]
		if e.Source == file && !e.Directory {
			e.streamTotal = sizes[e.SourceName]
		}
	}
}
func passwordArgs(args []string, password string) []string {
	// An explicit dummy password prevents 7zz ever prompting on stdin. An absent
	// user password is still distinguished when interpreting tool diagnostics.
	if password == "" {
		password = "-"
	}
	return append(args, "-p"+password)
}
func commandError(ctx context.Context, operation string, err error, diagnostic string, password string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	diagnostic = strings.TrimSpace(diagnostic)
	classified := ParsePasswordError(errors.New(diagnostic))
	if errors.Is(classified, ErrPassword) || errors.Is(classified, ErrPasswordRequired) {
		if password == "" {
			return ErrPasswordRequired
		}
		return ErrPassword
	}
	// Do not return a command's arguments or arbitrary archive-controlled output.
	return fmt.Errorf("7zz %s failed: %w", operation, err)
}
func verify7z(ctx context.Context, file string, opt Options) error {
	args := passwordArgs([]string{"t", "-bso0", "-bsp0", "-spd"}, opt.Password)
	args = append(args, "--", file)
	cmd := exec.CommandContext(ctx, opt.SevenZip, args...)
	var diagnostic limitedBuffer
	diagnostic.max = 8192
	cmd.Stdout = &diagnostic
	cmd.Stderr = &diagnostic
	cmd.Stdin = strings.NewReader("")
	if err := cmd.Run(); err != nil {
		return commandError(ctx, "password verification", err, diagnostic.String(), opt.Password)
	}
	return nil
}

type listed struct {
	name                 string
	size                 int64
	dir, link, encrypted bool
}

func planExternal(ctx context.Context, file string, p *PlanResult, used map[string]int, opt Options) error {
	if opt.SevenZip == "" {
		return fmt.Errorf("unsupported archive format: configure 7zz path")
	}
	items, err := list7z(ctx, opt, file, p.limits.MaxEntries-len(p.Entries))
	if err != nil {
		return err
	}
	encrypted := false
	for i, it := range items {
		n, err := safeName(it.name)
		if err != nil {
			return err
		}
		if it.link {
			return fmt.Errorf("unsupported link or special archive entry")
		}
		encrypted = encrypted || it.encrypted
		if n == "" {
			continue
		}
		if err = appendEntry(p, Entry{Source: file, Name: n, SourceName: it.name, Size: it.size, Directory: it.dir, format: "7z", index: i}, used); err != nil {
			return err
		}
	}
	if encrypted {
		if opt.Password == "" {
			return ErrPasswordRequired
		}
		if err = verify7z(ctx, file, opt); err != nil {
			return err
		}
	}
	setStreamOffsets(p, file)
	return nil
}
func list7z(ctx context.Context, opt Options, file string, maxEntries int) ([]listed, error) {
	args := passwordArgs([]string{"l", "-slt", "-ba", "-spd", "-sccUTF-8"}, opt.Password)
	args = append(args, "--", file)
	cmd := exec.CommandContext(ctx, opt.SevenZip, args...)
	cmd.Stdin = strings.NewReader("")
	diagnostic := &limitedBuffer{max: 8192}
	cmd.Stderr = diagnostic
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	// Read with a hard ceiling; kill before Wait so a producer cannot block on
	// a full pipe after the limit is reached.
	bound := maxListingBytes
	if maxEntries >= 0 && maxEntries < maxListingBytes/8192-1 {
		bound = (maxEntries + 1) * 8192
	}
	raw, readErr := io.ReadAll(io.LimitReader(stdout, int64(bound)+1))
	if readErr != nil || len(raw) > bound {
		_ = cmd.Process.Kill()
		_ = stdout.Close()
		_ = cmd.Wait()
		if readErr != nil {
			return nil, readErr
		}
		return nil, ErrLimit
	}
	waitErr := cmd.Wait()
	if waitErr != nil {
		return nil, commandError(ctx, "listing", waitErr, diagnostic.String()+"\n"+string(raw), opt.Password)
	}
	return parseListing(string(raw), maxEntries)
}
func parseListing(raw string, maxEntries int) ([]listed, error) {
	var out []listed
	var cur listed
	havePath, haveSize := false, false
	flush := func() error {
		if !havePath && !haveSize {
			return nil
		}
		if !havePath || !haveSize {
			return fmt.Errorf("malformed 7zz listing: missing path or size")
		}
		if len(out) >= maxEntries {
			return ErrLimit
		}
		out = append(out, cur)
		cur = listed{}
		havePath = false
		haveSize = false
		return nil
	}
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if line == "" {
			if err := flush(); err != nil {
				return nil, err
			}
			continue
		}
		k, v, ok := strings.Cut(line, " = ")
		if !ok {
			return nil, fmt.Errorf("malformed 7zz listing")
		}
		switch k {
		case "Path":
			if havePath {
				return nil, fmt.Errorf("ambiguous 7zz listing path")
			}
			cur.name = v
			havePath = true
		case "Size":
			if haveSize {
				return nil, fmt.Errorf("ambiguous 7zz listing size")
			}
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("invalid 7zz listing size")
			}
			cur.size = n
			haveSize = true
		case "Folder":
			if v != "+" && v != "-" {
				return nil, fmt.Errorf("invalid 7zz folder flag")
			}
			cur.dir = v == "+"
		case "Encrypted":
			cur.encrypted = v == "+"
		case "Attributes":
			fields := strings.Fields(v)
			for _, f := range fields {
				if strings.HasPrefix(f, "D") {
					cur.dir = true
				}
				if len(f) >= 10 {
					if f[0] == 'd' {
						cur.dir = true
					} else if f[0] != '-' {
						cur.link = true
					}
				}
			}
		case "Symbolic Link", "Hard Link":
			if v != "" {
				cur.link = true
			}
		case "Mode":
			if strings.HasPrefix(v, "l") || strings.HasPrefix(v, "b") || strings.HasPrefix(v, "c") || strings.HasPrefix(v, "p") || strings.HasPrefix(v, "s") {
				cur.link = true
			}
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return out, nil
}
func planTar(ctx context.Context, file string, p *PlanResult, used map[string]int, opt Options) error {
	r, err := openTar(ctx, file, opt)
	if err != nil {
		return err
	}
	defer r.Close()
	tr := tar.NewReader(r)
	// Bound bytes consumed while scanning sparse payloads or metadata. tar.Next
	// skips each preceding body; wrapping the decompressed source enforces a total
	// bound as well as cancellation and pause during those skips.
	for i := 0; ; i++ {
		if err = checkpoint(ctx, opt); err != nil {
			return err
		}
		h, err := tr.Next()
		if err == io.EOF {
			return r.finish()
		}
		if err != nil {
			return err
		}
		n, err := safeName(h.Name)
		if err != nil {
			return err
		}
		dir := h.Typeflag == tar.TypeDir
		if !dir && h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA {
			return fmt.Errorf("unsupported tar entry type: %s", h.Name)
		}
		if n == "" {
			continue
		}
		if err = appendEntry(p, Entry{Source: file, Name: n, SourceName: h.Name, Size: h.Size, Directory: dir, format: "tar", index: i}, used); err != nil {
			return err
		}
	}
}

type tarStream struct {
	io.Reader
	close  func() error
	finish func() error
}

func (r *tarStream) Close() error { return r.close() }
func openTar(ctx context.Context, file string, opt Options) (*tarStream, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	var r io.Reader = bufio.NewReader(f)
	closeFn := f.Close
	finish := func() error { return nil }
	low := strings.ToLower(file)
	switch {
	case strings.HasSuffix(low, ".gz") || strings.HasSuffix(low, ".tgz"):
		g, e := gzip.NewReader(r)
		if e != nil {
			_ = f.Close()
			return nil, e
		}
		r = g
		closeFn = func() error { _ = g.Close(); return f.Close() }
	case strings.HasSuffix(low, ".bz2") || strings.HasSuffix(low, ".tbz") || strings.HasSuffix(low, ".tbz2"):
		r = bzip2.NewReader(r)
	case strings.HasSuffix(low, ".xz") || strings.HasSuffix(low, ".txz"):
		_ = f.Close()
		var cmd *exec.Cmd
		if bin, e := exec.LookPath("xz"); e == nil {
			cmd = exec.CommandContext(ctx, bin, "-dc", "--", file)
		} else if opt.SevenZip != "" {
			cmd = exec.CommandContext(ctx, opt.SevenZip, "x", "-so", "-spd", "--", file)
		} else {
			return nil, fmt.Errorf("xz decompression requires xz or configured 7zz")
		}
		cmd.Stdin = strings.NewReader("")
		stdout, e := cmd.StdoutPipe()
		if e != nil {
			return nil, e
		}
		if e = cmd.Start(); e != nil {
			return nil, e
		}
		r = stdout
		waited := false
		wait := func() error {
			if waited {
				return nil
			}
			waited = true
			err := cmd.Wait()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		closeFn = func() error {
			if !waited {
				_ = cmd.Process.Kill()
				_ = stdout.Close()
			}
			return wait()
		}
		finish = func() error {
			_, e := copyBounded(ctx, io.Discard, stdout, opt.Pause, 1<<20)
			if e != nil {
				_ = closeFn()
				return e
			}
			return wait()
		}
	}
	r = &checkedReader{ctx: ctx, r: r, pause: opt.Pause}
	return &tarStream{Reader: r, close: closeFn, finish: finish}, nil
}

type checkedReader struct {
	ctx   context.Context
	r     io.Reader
	pause func(context.Context) error
}

func (r *checkedReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.pause != nil {
		if err := r.pause(r.ctx); err != nil {
			return 0, err
		}
	}
	return r.r.Read(b)
}

func Extract(ctx context.Context, p *PlanResult, dest string, opt Options) (Result, error) {
	var res Result
	if p == nil {
		return res, fmt.Errorf("nil archive plan")
	}
	// os.Root prevents traversal through concurrently replaced directories and
	// symlinks. All child creation is relative to this open directory handle.
	if st, err := os.Lstat(dest); err == nil && st.Mode()&os.ModeSymlink != 0 {
		return res, ErrUnsafePath
	}
	if err := os.MkdirAll(dest, 0700); err != nil {
		return res, err
	}
	root, err := os.OpenRoot(dest)
	if err != nil {
		return res, err
	}
	defer root.Close()
	for file, old := range p.sources {
		now, e := os.Stat(file)
		if e != nil {
			return res, e
		}
		if !os.SameFile(old, now) || old.Size() != now.Size() || !old.ModTime().Equal(now.ModTime()) {
			return res, fmt.Errorf("archive changed after planning")
		}
	}
	for _, en := range p.Entries {
		if err = checkpoint(ctx, opt); err != nil {
			return res, err
		}
		n, e := safeName(en.Name)
		if e != nil || n == "" || n != en.Name {
			return res, ErrUnsafePath
		}
		if err = ensureDirectories(root, path.Dir(en.Name)); err != nil {
			return res, err
		}
		if en.Directory {
			if err = ensureDirectories(root, en.Name); err != nil {
				return res, err
			}
			res.DirectoryCount++
			continue
		}
		if en.Size < 0 || en.Size > p.TotalBytes-res.TotalBytes {
			return res, ErrLimit
		}
		if p.limits.MaxSingleFileBytes > 0 && en.Size > p.limits.MaxSingleFileBytes {
			return res, ErrLimit
		}
		f, e := root.OpenFile(filepath.FromSlash(en.Name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			return res, e
		}
		nbytes, e := extractEntry(ctx, en, f, opt)
		if e == nil && nbytes != en.Size {
			e = fmt.Errorf("size mismatch for %s", en.Name)
		}
		if ce := f.Close(); e == nil {
			e = ce
		}
		if e != nil {
			_ = root.Remove(filepath.FromSlash(en.Name))
			return res, e
		}
		res.Files = append(res.Files, en.Name)
		res.TotalBytes += nbytes
		res.FileCount++
		if opt.Progress != nil {
			opt.Progress(res.TotalBytes, p.TotalBytes)
		}
	}
	sort.Strings(res.Files)
	return res, nil
}
func ensureDirectories(root *os.Root, name string) error {
	cur := ""
	for _, part := range strings.Split(name, "/") {
		if part == "." || part == "" {
			continue
		}
		cur = path.Join(cur, part)
		err := root.Mkdir(filepath.FromSlash(cur), 0700)
		if err != nil && !os.IsExist(err) {
			return err
		}
		st, e := root.Lstat(filepath.FromSlash(cur))
		if e != nil {
			return e
		}
		if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return ErrUnsafePath
		}
	}
	return nil
}
func extractEntry(ctx context.Context, en Entry, w io.Writer, opt Options) (int64, error) {
	switch en.format {
	case "zip":
		z, err := zip.OpenReader(en.Source)
		if err != nil {
			return 0, err
		}
		defer z.Close()
		if en.index < 0 || en.index >= len(z.File) {
			return 0, fmt.Errorf("ZIP entry missing")
		}
		f := z.File[en.index]
		if f.Name != en.SourceName || f.UncompressedSize64 != uint64(en.Size) {
			return 0, fmt.Errorf("ZIP entry changed")
		}
		r, err := f.Open()
		if err != nil {
			return 0, err
		}
		defer r.Close()
		return copyBounded(ctx, w, r, opt.Pause, en.Size)
	case "tar":
		r, err := openTar(ctx, en.Source, opt)
		if err != nil {
			return 0, err
		}
		defer r.Close()
		tr := tar.NewReader(r)
		for i := 0; ; i++ {
			h, e := tr.Next()
			if e != nil {
				return 0, e
			}
			if i == en.index {
				if h.Name != en.SourceName || h.Size != en.Size || (h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA) {
					return 0, fmt.Errorf("tar entry changed")
				}
				return copyBounded(ctx, w, tr, opt.Pause, en.Size)
			}
		}
	case "7z":
		if opt.SevenZip == "" {
			return 0, fmt.Errorf("7zz extraction requires configured 7zz path")
		}
		args := passwordArgs([]string{"x", "-so", "-spd", "-bsp0"}, opt.Password)
		args = append(args, "--", en.Source, en.SourceName)
		cmd := exec.CommandContext(ctx, opt.SevenZip, args...)
		cmd.Stdin = strings.NewReader("")
		diagnostic := &limitedBuffer{max: 8192}
		cmd.Stderr = diagnostic
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			return 0, err
		}
		if err = cmd.Start(); err != nil {
			return 0, err
		}
		// 7zz -so concatenates entries with identical names in archive order. Keep
		// the desired interval while bounding and validating the entire stream.
		sw := &sectionWriter{w: w, start: en.streamOffset, end: en.streamOffset + en.Size}
		total, copyErr := copyBounded(ctx, sw, stdout, opt.Pause, en.streamTotal)
		if copyErr != nil {
			_ = cmd.Process.Kill()
			_ = stdout.Close()
		}
		waitErr := cmd.Wait()
		if copyErr != nil {
			return sw.written, copyErr
		}
		if waitErr != nil {
			return sw.written, commandError(ctx, "extraction", waitErr, diagnostic.String(), opt.Password)
		}
		if total != en.streamTotal {
			return sw.written, fmt.Errorf("archive stream size mismatch")
		}
		return sw.written, nil
	}
	return 0, fmt.Errorf("unsupported archive entry format")
}

type sectionWriter struct {
	w                        io.Writer
	start, end, pos, written int64
}

func (s *sectionWriter) Write(p []byte) (int, error) {
	begin, end := s.pos, s.pos+int64(len(p))
	s.pos = end
	a, b := begin, end
	if a < s.start {
		a = s.start
	}
	if b > s.end {
		b = s.end
	}
	if a < b {
		n, e := s.w.Write(p[a-begin : b-begin])
		s.written += int64(n)
		if e != nil {
			return 0, e
		}
		if int64(n) != b-a {
			return 0, io.ErrShortWrite
		}
	}
	return len(p), nil
}
func copyBounded(ctx context.Context, w io.Writer, r io.Reader, pause func(context.Context) error, max int64) (int64, error) {
	if max < 0 {
		return 0, ErrLimit
	}
	b := make([]byte, ChunkSize)
	var n int64
	for {
		if err := checkpoint(ctx, Options{Pause: pause}); err != nil {
			return n, err
		}
		k, e := r.Read(b)
		if k > 0 {
			if int64(k) > max-n {
				return n, ErrLimit
			}
			m, we := w.Write(b[:k])
			n += int64(m)
			if we != nil {
				return n, we
			}
			if m != k {
				return n, io.ErrShortWrite
			}
		}
		if e == io.EOF {
			return n, nil
		}
		if e != nil {
			return n, e
		}
	}
}

type limitedBuffer struct {
	b   strings.Builder
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	left := l.max - l.b.Len()
	if left > 0 {
		if len(p) > left {
			_, _ = l.b.Write(p[:left])
		} else {
			_, _ = l.b.Write(p)
		}
	}
	return len(p), nil
}
func (l *limitedBuffer) String() string { return l.b.String() }
