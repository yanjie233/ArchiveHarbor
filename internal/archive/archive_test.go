package archive

import (
	"archive/tar"
	"archive/zip"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const test7z = "/root/.hermes/cache/scratch/archiveharbor-tools/7z/7zz"

func zipFixture(t *testing.T, entries map[string]string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "a.zip")
	f, e := os.Create(p)
	if e != nil {
		t.Fatal(e)
	}
	z := zip.NewWriter(f)
	for n, v := range entries {
		w, e := z.Create(n)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = w.Write([]byte(v)); e != nil {
			t.Fatal(e)
		}
	}
	if e = z.Close(); e != nil {
		t.Fatal(e)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	return p
}

func TestPlanAndExtractZip(t *testing.T) {
	p := zipFixture(t, map[string]string{"dir/a.txt": "hello", "b.txt": "world"})
	plan, e := Plan(context.Background(), []string{p}, DefaultLimits(), "", nil)
	if e != nil {
		t.Fatal(e)
	}
	if len(plan.Entries) != 2 || plan.TotalBytes != 10 {
		t.Fatalf("plan: %+v", plan)
	}
	out := t.TempDir()
	got, e := Extract(context.Background(), plan, out, Options{})
	if e != nil {
		t.Fatal(e)
	}
	if got.FileCount != 2 || got.TotalBytes != 10 {
		t.Fatalf("result: %+v", got)
	}
	if b, e := os.ReadFile(filepath.Join(out, "dir/a.txt")); e != nil || string(b) != "hello" {
		t.Fatalf("content %q %v", b, e)
	}
}
func TestRejectZipTraversal(t *testing.T) {
	p := zipFixture(t, map[string]string{"../escape": "bad"})
	_, e := Plan(context.Background(), []string{p}, DefaultLimits(), "", nil)
	if !errorsIs(e, ErrUnsafePath) {
		t.Fatalf("wanted unsafe path, got %v", e)
	}
}
func TestDuplicateNamesAreMadeUnique(t *testing.T) {
	p := filepath.Join(t.TempDir(), "dup.zip")
	f, _ := os.Create(p)
	z := zip.NewWriter(f)
	for _, v := range []string{"a", "b"} {
		w, _ := z.Create("same.txt")
		_, _ = w.Write([]byte(v))
	}
	_ = z.Close()
	_ = f.Close()
	plan, e := Plan(context.Background(), []string{p}, DefaultLimits(), "", nil)
	if e != nil {
		t.Fatal(e)
	}
	out := t.TempDir()
	r, e := Extract(context.Background(), plan, out, Options{})
	if e != nil {
		t.Fatal(e)
	}
	if r.FileCount != 2 {
		t.Fatalf("%+v", r)
	}
	for n, want := range map[string]string{"same.txt": "a", "same (2).txt": "b"} {
		b, e := os.ReadFile(filepath.Join(out, n))
		if e != nil || string(b) != want {
			t.Fatalf("%s: %q %v", n, b, e)
		}
	}
}

func errorsIs(err, target error) bool {
	return err != nil && (err == target || strings.Contains(err.Error(), target.Error()))
}

func require7z(t *testing.T) {
	t.Helper()
	if _, e := os.Stat(test7z); e != nil {
		t.Skip("7zz fixture binary unavailable")
	}
}
func run7z(t *testing.T, args ...string) {
	t.Helper()
	c := exec.Command(test7z, args...)
	if b, e := c.CombinedOutput(); e != nil {
		t.Fatalf("7zz %v: %v: %s", args, e, b)
	}
}
func encryptedFixture(t *testing.T, typ string, extra ...string) string {
	t.Helper()
	require7z(t)
	d := t.TempDir()
	src := filepath.Join(d, "payload.txt")
	if e := os.WriteFile(src, []byte("secret payload"), 0600); e != nil {
		t.Fatal(e)
	}
	p := filepath.Join(d, "encrypted."+typ)
	args := []string{"a", "-t" + typ, "-psecret"}
	args = append(args, extra...)
	args = append(args, p, src)
	run7z(t, args...)
	return p
}
func TestEncryptedZipPasswordErrorsAndExtracts(t *testing.T) {
	for _, method := range []string{"AES256", "ZipCrypto"} {
		t.Run(method, func(t *testing.T) {
			p := encryptedFixture(t, "zip", "-mem="+method)
			_, err := PlanWithOptions(context.Background(), []string{p}, DefaultLimits(), Options{SevenZip: test7z})
			if !errorsIs(err, ErrPasswordRequired) {
				t.Fatalf("expected password required, got %v", err)
			}
			_, err = PlanWithOptions(context.Background(), []string{p}, DefaultLimits(), Options{SevenZip: test7z, Password: "wrong"})
			if err == nil || !errorsIs(err, ErrPassword) {
				t.Fatalf("expected password error, got %v", err)
			}
			plan, err := PlanWithOptions(context.Background(), []string{p}, DefaultLimits(), Options{SevenZip: test7z, Password: "secret"})
			if err != nil {
				t.Fatal(err)
			}
			out := t.TempDir()
			if _, err = Extract(context.Background(), plan, out, Options{SevenZip: test7z, Password: "secret"}); err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(filepath.Join(out, "payload.txt"))
			if err != nil || string(b) != "secret payload" {
				t.Fatalf("%q %v", b, err)
			}
		})
	}
}
func TestEncrypted7zHeaderAndPassword(t *testing.T) {
	p := encryptedFixture(t, "7z", "-mhe=on")
	_, e := PlanWithOptions(context.Background(), []string{p}, DefaultLimits(), Options{SevenZip: test7z})
	if !errorsIs(e, ErrPasswordRequired) {
		t.Fatalf("expected password required, got %v", e)
	}
	_, e = PlanWithOptions(context.Background(), []string{p}, DefaultLimits(), Options{SevenZip: test7z, Password: "wrong"})
	if !errorsIs(e, ErrPassword) {
		t.Fatalf("expected wrong password, got %v", e)
	}
	plan, e := PlanWithOptions(context.Background(), []string{p}, DefaultLimits(), Options{SevenZip: test7z, Password: "secret"})
	if e != nil {
		t.Fatal(e)
	}
	out := t.TempDir()
	_, e = Extract(context.Background(), plan, out, Options{SevenZip: test7z, Password: "secret"})
	if e != nil {
		t.Fatal(e)
	}
}
func TestTarCompressionFormatsIncludingXZ(t *testing.T) {
	require7z(t)
	d := t.TempDir()
	tarPath := filepath.Join(d, "fixture.tar")
	f, e := os.Create(tarPath)
	if e != nil {
		t.Fatal(e)
	}
	tw := tar.NewWriter(f)
	data := []byte("tar payload")
	if e = tw.WriteHeader(&tar.Header{Name: "folder/a.txt", Mode: 0600, Size: int64(len(data)), Typeflag: tar.TypeReg}); e != nil {
		t.Fatal(e)
	}
	if _, e = tw.Write(data); e != nil {
		t.Fatal(e)
	}
	_ = tw.Close()
	_ = f.Close()
	formats := []struct {
		ext     string
		command string
	}{{"tar", ""}, {"tar.gz", "gzip"}, {"tar.bz2", "bzip2"}, {"tar.xz", "xz"}}
	for _, tc := range formats {
		t.Run(tc.ext, func(t *testing.T) {
			p := tarPath
			if tc.command != "" {
				p = filepath.Join(d, "fixture."+tc.ext)
				c := exec.Command(tc.command, "-c", tarPath)
				b, e := c.Output()
				if e != nil {
					t.Fatalf("%s: %v", tc.command, e)
				}
				if e = os.WriteFile(p, b, 0600); e != nil {
					t.Fatal(e)
				}
			}
			plan, e := Plan(context.Background(), []string{p}, DefaultLimits(), test7z, nil)
			if e != nil {
				t.Fatal(e)
			}
			out := t.TempDir()
			_, e = Extract(context.Background(), plan, out, Options{SevenZip: test7z})
			if e != nil {
				t.Fatal(e)
			}
			b, e := os.ReadFile(filepath.Join(out, "folder/a.txt"))
			if e != nil || string(b) != string(data) {
				t.Fatalf("%q %v", b, e)
			}
		})
	}
}
func TestParseListingRejectsMalformedAndOverLimit(t *testing.T) {
	if _, err := parseListing("Path = file\nSize = nope\n", 2); err == nil {
		t.Fatal("expected invalid size rejection")
	}
	if _, err := parseListing("Path = file\n", 2); err == nil {
		t.Fatal("expected missing size rejection")
	}
	if _, err := parseListing("Path = one\nSize = 1\n\nPath = two\nSize = 2\n", 1); !errorsIs(err, ErrLimit) {
		t.Fatalf("expected entry limit, got %v", err)
	}
}
func TestExtractionRejectsFileDirectoryConflict(t *testing.T) {
	p := zipFixture(t, map[string]string{"x": "file", "x/child": "child"})
	if _, err := Plan(context.Background(), []string{p}, DefaultLimits(), "", nil); err == nil {
		t.Fatal("expected file/directory conflict")
	}
}

func TestExtractRejectsDestinationSymlink(t *testing.T) {
	p := zipFixture(t, map[string]string{"x/file": "data"})
	plan, e := Plan(context.Background(), []string{p}, DefaultLimits(), "", nil)
	if e != nil {
		t.Fatal(e)
	}
	out := t.TempDir()
	outside := t.TempDir()
	if e = os.Symlink(outside, filepath.Join(out, "x")); e != nil {
		t.Skip(e)
	}
	if _, e = Extract(context.Background(), plan, out, Options{}); e == nil {
		t.Fatal("expected symlink path rejection")
	}
	if _, e = os.Stat(filepath.Join(outside, "file")); !os.IsNotExist(e) {
		t.Fatalf("outside file created: %v", e)
	}
}
