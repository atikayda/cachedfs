package cachedfs

import (
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNew(t *testing.T) {
	dir := t.TempDir()

	if err := os.WriteFile(filepath.Join(dir, "test.txt"), []byte("hello"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "subdir"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "subdir", "nested.txt"), []byte("world"), 0644); err != nil {
		t.Fatal(err)
	}

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	if cfs.root != dir {
		t.Errorf("expected root %s, got %s", dir, cfs.root)
	}
}

func TestOpen(t *testing.T) {
	dir := t.TempDir()
	content := []byte("test content")

	if err := os.WriteFile(filepath.Join(dir, "test.txt"), content, 0644); err != nil {
		t.Fatal(err)
	}

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	f, err := cfs.Open("test.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	data, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != string(content) {
		t.Errorf("expected %q, got %q", content, data)
	}
}

func TestOpenDot(t *testing.T) {
	dir := t.TempDir()

	if err := os.WriteFile(filepath.Join(dir, "test.txt"), []byte("hello"), 0644); err != nil {
		t.Fatal(err)
	}

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	f, err := cfs.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}

	if !info.IsDir() {
		t.Error("expected root to be a directory")
	}
}

func TestReadDir(t *testing.T) {
	dir := t.TempDir()

	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("a"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b.txt"), []byte("b"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "c"), 0755); err != nil {
		t.Fatal(err)
	}

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	f, err := cfs.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	dirFile, ok := f.(fs.ReadDirFile)
	if !ok {
		t.Fatal("expected ReadDirFile interface")
	}

	entries, err := dirFile.ReadDir(-1)
	if err != nil {
		t.Fatal(err)
	}

	if len(entries) != 3 {
		t.Errorf("expected 3 entries, got %d", len(entries))
	}

	names := make(map[string]bool)
	for _, e := range entries {
		names[e.Name()] = true
	}

	if !names["a.txt"] || !names["b.txt"] || !names["c"] {
		t.Errorf("unexpected entries: %v", names)
	}
}

func TestSub(t *testing.T) {
	dir := t.TempDir()

	if err := os.Mkdir(filepath.Join(dir, "subdir"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "subdir", "file.txt"), []byte("nested"), 0644); err != nil {
		t.Fatal(err)
	}

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	sub, err := cfs.Sub("subdir")
	if err != nil {
		t.Fatal(err)
	}

	f, err := sub.Open("file.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	data, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != "nested" {
		t.Errorf("expected 'nested', got %q", data)
	}
}

func TestStaleWhileRevalidate(t *testing.T) {
	dir := t.TempDir()
	content1 := []byte("original")
	content2 := []byte("updated")

	if err := os.WriteFile(filepath.Join(dir, "test.txt"), content1, 0644); err != nil {
		t.Fatal(err)
	}

	cfs, err := New(dir, WithCacheTTL(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	f1, err := cfs.Open("test.txt")
	if err != nil {
		t.Fatal(err)
	}
	data1, _ := io.ReadAll(f1)
	f1.Close()

	if string(data1) != string(content1) {
		t.Errorf("expected %q, got %q", content1, data1)
	}

	time.Sleep(100 * time.Millisecond)

	if err := os.WriteFile(filepath.Join(dir, "test.txt"), content2, 0644); err != nil {
		t.Fatal(err)
	}

	f2, err := cfs.Open("test.txt")
	if err != nil {
		t.Fatal(err)
	}
	data2, _ := io.ReadAll(f2)
	f2.Close()

	if string(data2) != string(content1) {
		t.Errorf("stale-while-revalidate should return old content, got %q", data2)
	}

	time.Sleep(200 * time.Millisecond)

	f3, err := cfs.Open("test.txt")
	if err != nil {
		t.Fatal(err)
	}
	data3, _ := io.ReadAll(f3)
	f3.Close()

	if string(data3) != string(content2) {
		t.Errorf("expected updated content %q, got %q", content2, data3)
	}
}

func TestForceRecheck(t *testing.T) {
	dir := t.TempDir()
	content1 := []byte("original")
	content2 := []byte("updated")

	if err := os.WriteFile(filepath.Join(dir, "test.txt"), content1, 0644); err != nil {
		t.Fatal(err)
	}

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	if err := os.WriteFile(filepath.Join(dir, "test.txt"), content2, 0644); err != nil {
		t.Fatal(err)
	}

	cfs.ForceRecheck()

	time.Sleep(100 * time.Millisecond)

	f, err := cfs.Open("test.txt")
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(f)
	f.Close()

	if string(data) != string(content2) {
		t.Errorf("expected %q after ForceRecheck, got %q", content2, data)
	}
}

func TestOpenNotExist(t *testing.T) {
	dir := t.TempDir()

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	_, err = cfs.Open("nonexistent.txt")
	if err == nil {
		t.Fatal("expected error for nonexistent file")
	}

	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) {
		t.Errorf("expected PathError, got %T", err)
	}
}

func TestInvalidPath(t *testing.T) {
	dir := t.TempDir()

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	_, err = cfs.Open("../outside")
	if err == nil {
		t.Fatal("expected error for invalid path")
	}
}

func TestSeek(t *testing.T) {
	dir := t.TempDir()
	content := []byte("hello world")

	if err := os.WriteFile(filepath.Join(dir, "test.txt"), content, 0644); err != nil {
		t.Fatal(err)
	}

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	f, err := cfs.Open("test.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	seeker, ok := f.(io.Seeker)
	if !ok {
		t.Fatal("expected Seeker interface")
	}

	_, err = seeker.Seek(6, io.SeekStart)
	if err != nil {
		t.Fatal(err)
	}

	data, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != "world" {
		t.Errorf("expected 'world', got %q", data)
	}
}

func TestHTTPFS(t *testing.T) {
	dir := t.TempDir()

	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("<html>test</html>"), 0644); err != nil {
		t.Fatal(err)
	}

	cfs, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cfs.Close()

	httpFS := http.FS(cfs)
	f, err := httpFS.Open("index.html")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	data, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != "<html>test</html>" {
		t.Errorf("unexpected content: %s", data)
	}
}
