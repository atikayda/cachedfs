package cachedfs

import (
	"bytes"
	"io"
	"io/fs"
	"sort"
	"time"
)

type cachedFile struct {
	name   string
	entry  *cachedEntry
	parent *CachedFS
	reader *bytes.Reader
	offset int
	closed bool
}

func newCachedFile(name string, entry *cachedEntry, parent *CachedFS) *cachedFile {
	entry.mu.RLock()
	data := entry.data
	entry.mu.RUnlock()

	return &cachedFile{
		name:   name,
		entry:  entry,
		parent: parent,
		reader: bytes.NewReader(data),
	}
}

func (f *cachedFile) Read(b []byte) (int, error) {
	if f.closed {
		return 0, fs.ErrClosed
	}
	if f.entry.isDir {
		return 0, &fs.PathError{Op: "read", Path: f.name, Err: fs.ErrInvalid}
	}
	return f.reader.Read(b)
}

func (f *cachedFile) Seek(offset int64, whence int) (int64, error) {
	if f.closed {
		return 0, fs.ErrClosed
	}
	if f.entry.isDir {
		return 0, &fs.PathError{Op: "seek", Path: f.name, Err: fs.ErrInvalid}
	}
	return f.reader.Seek(offset, whence)
}

func (f *cachedFile) Close() error {
	f.closed = true
	return nil
}

func (f *cachedFile) Stat() (fs.FileInfo, error) {
	if f.closed {
		return nil, fs.ErrClosed
	}
	return &cachedFileInfo{name: f.name, entry: f.entry}, nil
}

func (f *cachedFile) ReadDir(n int) ([]fs.DirEntry, error) {
	if f.closed {
		return nil, fs.ErrClosed
	}
	if !f.entry.isDir {
		return nil, &fs.PathError{Op: "readdir", Path: f.name, Err: fs.ErrInvalid}
	}

	f.entry.mu.RLock()
	children := f.entry.children
	f.entry.mu.RUnlock()

	entries := make([]fs.DirEntry, 0, len(children))
	for _, childName := range children {
		childPath := childName
		if f.name != "" && f.name != "." {
			childPath = f.name + "/" + childName
		}

		f.parent.mu.RLock()
		childEntry, exists := f.parent.entries[childPath]
		f.parent.mu.RUnlock()

		if exists {
			entries = append(entries, &cachedDirEntry{name: childName, entry: childEntry})
		}
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})

	if n <= 0 {
		if f.offset >= len(entries) {
			return nil, nil
		}
		result := entries[f.offset:]
		f.offset = len(entries)
		return result, nil
	}

	if f.offset >= len(entries) {
		return nil, io.EOF
	}

	end := f.offset + n
	if end > len(entries) {
		end = len(entries)
	}

	result := entries[f.offset:end]
	f.offset = end

	if f.offset >= len(entries) && len(result) < n {
		return result, io.EOF
	}

	return result, nil
}

type cachedFileInfo struct {
	name  string
	entry *cachedEntry
}

func (i *cachedFileInfo) Name() string {
	if i.name == "" || i.name == "." {
		return "."
	}
	for j := len(i.name) - 1; j >= 0; j-- {
		if i.name[j] == '/' {
			return i.name[j+1:]
		}
	}
	return i.name
}

func (i *cachedFileInfo) Size() int64 {
	i.entry.mu.RLock()
	defer i.entry.mu.RUnlock()
	if i.entry.isDir {
		return 0
	}
	return i.entry.size
}

func (i *cachedFileInfo) Mode() fs.FileMode {
	i.entry.mu.RLock()
	defer i.entry.mu.RUnlock()
	return i.entry.mode
}

func (i *cachedFileInfo) ModTime() time.Time {
	i.entry.mu.RLock()
	defer i.entry.mu.RUnlock()
	return i.entry.modTime
}

func (i *cachedFileInfo) IsDir() bool {
	return i.entry.isDir
}

func (i *cachedFileInfo) Sys() any {
	return nil
}

type cachedDirEntry struct {
	name  string
	entry *cachedEntry
}

func (e *cachedDirEntry) Name() string {
	return e.name
}

func (e *cachedDirEntry) IsDir() bool {
	return e.entry.isDir
}

func (e *cachedDirEntry) Type() fs.FileMode {
	e.entry.mu.RLock()
	defer e.entry.mu.RUnlock()
	return e.entry.mode.Type()
}

func (e *cachedDirEntry) Info() (fs.FileInfo, error) {
	return &cachedFileInfo{name: e.name, entry: e.entry}, nil
}
