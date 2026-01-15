package cachedfs

import (
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	DefaultCacheTTL        = 5 * time.Minute
	DefaultRecheckInterval = 5 * time.Minute
	DefaultInotifyDebounce = 5 * time.Second
)

type cachedEntry struct {
	mu          sync.RWMutex
	data        []byte
	modTime     time.Time
	size        int64
	mode        fs.FileMode
	lastChecked time.Time
	isDir       bool
	children    []string
	loading     atomic.Bool
}

// CachedFS provides a cached view of a filesystem directory that implements fs.FS.
// It pre-caches all files at startup and serves them from memory, rechecking files
// periodically and refreshing stale entries in the background without blocking reads.
type CachedFS struct {
	root            string
	mu              sync.RWMutex
	entries         map[string]*cachedEntry
	cacheTTL        time.Duration
	recheckInterval time.Duration
	inotifyDebounce time.Duration
	stopCh          chan struct{}
	wg              sync.WaitGroup
	watcher         *FSNotifyWatcher
	useWatcher      bool
	disableSIGHUP   bool
	pendingRechecks sync.Map
}

// Option configures a CachedFS instance.
type Option func(*CachedFS)

// WithCacheTTL sets how long before a cached entry is considered stale.
// Default is 5 minutes.
func WithCacheTTL(ttl time.Duration) Option {
	return func(c *CachedFS) {
		c.cacheTTL = ttl
	}
}

// WithRecheckInterval sets how often the background recheck runs.
// Default is 5 minutes.
func WithRecheckInterval(interval time.Duration) Option {
	return func(c *CachedFS) {
		c.recheckInterval = interval
	}
}

// WithInotifyDebounce sets the delay before processing inotify events.
// Default is 5 seconds.
func WithInotifyDebounce(debounce time.Duration) Option {
	return func(c *CachedFS) {
		c.inotifyDebounce = debounce
	}
}

// WithFSNotify enables filesystem notifications via fsnotify.
// This will trigger rechecks when files change, in addition to the periodic recheck.
func WithFSNotify() Option {
	return func(c *CachedFS) {
		c.useWatcher = true
	}
}

// WithoutSIGHUP disables the SIGHUP handler.
// By default, SIGHUP triggers a full recheck of all cached files.
func WithoutSIGHUP() Option {
	return func(c *CachedFS) {
		c.disableSIGHUP = true
	}
}

// New creates a new CachedFS rooted at the given directory.
// It pre-caches all files, starts background recheck, and sets up SIGHUP handling.
func New(root string, opts ...Option) (*CachedFS, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}

	info, err := os.Stat(absRoot)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, &fs.PathError{Op: "open", Path: root, Err: fs.ErrInvalid}
	}

	cfs := &CachedFS{
		root:            absRoot,
		entries:         make(map[string]*cachedEntry),
		cacheTTL:        DefaultCacheTTL,
		recheckInterval: DefaultRecheckInterval,
		inotifyDebounce: DefaultInotifyDebounce,
		stopCh:          make(chan struct{}),
	}

	for _, opt := range opts {
		opt(cfs)
	}

	if err := cfs.precache(); err != nil {
		return nil, err
	}

	cfs.startBackgroundRecheck()

	if !cfs.disableSIGHUP {
		cfs.startSIGHUPHandler()
	}

	if cfs.useWatcher {
		if err := cfs.startWatcher(); err != nil {
			cfs.watcher = nil
		}
	}

	return cfs, nil
}

func (c *CachedFS) precache() error {
	return filepath.WalkDir(c.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}

		relPath, err := filepath.Rel(c.root, path)
		if err != nil {
			return nil
		}
		if relPath == "." {
			relPath = ""
		}

		info, err := d.Info()
		if err != nil {
			return nil
		}

		entry := &cachedEntry{
			modTime:     info.ModTime(),
			size:        info.Size(),
			mode:        info.Mode(),
			lastChecked: time.Now(),
			isDir:       d.IsDir(),
		}

		if !d.IsDir() {
			data, err := os.ReadFile(path)
			if err != nil {
				return nil
			}
			entry.data = data
		} else {
			entries, err := os.ReadDir(path)
			if err != nil {
				return nil
			}
			children := make([]string, 0, len(entries))
			for _, e := range entries {
				children = append(children, e.Name())
			}
			entry.children = children
		}

		c.mu.Lock()
		c.entries[relPath] = entry
		c.mu.Unlock()

		return nil
	})
}

func (c *CachedFS) startBackgroundRecheck() {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(c.recheckInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				c.recheckAll()
			case <-c.stopCh:
				return
			}
		}
	}()
}

func (c *CachedFS) startSIGHUPHandler() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGHUP)

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-sigCh:
				c.recheckAll()
			case <-c.stopCh:
				signal.Stop(sigCh)
				return
			}
		}
	}()
}

func (c *CachedFS) recheckAll() {
	c.mu.RLock()
	paths := make([]string, 0, len(c.entries))
	for path := range c.entries {
		paths = append(paths, path)
	}
	c.mu.RUnlock()

	for _, path := range paths {
		c.scheduleRecheck(path, 0)
	}
}

func (c *CachedFS) scheduleRecheck(relPath string, delay time.Duration) {
	if delay > 0 {
		if _, loaded := c.pendingRechecks.LoadOrStore(relPath, time.Now()); loaded {
			return
		}

		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			defer c.pendingRechecks.Delete(relPath)

			select {
			case <-time.After(delay):
				c.recheck(relPath)
			case <-c.stopCh:
				return
			}
		}()
	} else {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.recheck(relPath)
		}()
	}
}

func (c *CachedFS) recheck(relPath string) {
	c.mu.RLock()
	entry, exists := c.entries[relPath]
	c.mu.RUnlock()

	if !exists {
		c.maybeAddNewFile(relPath)
		return
	}

	if !entry.loading.CompareAndSwap(false, true) {
		return
	}
	defer entry.loading.Store(false)

	fullPath := filepath.Join(c.root, relPath)

	info, err := os.Stat(fullPath)
	if err != nil {
		if os.IsNotExist(err) {
			c.mu.Lock()
			delete(c.entries, relPath)
			c.mu.Unlock()
		}
		return
	}

	entry.mu.RLock()
	unchanged := entry.modTime.Equal(info.ModTime()) && entry.size == info.Size()
	entry.mu.RUnlock()

	if unchanged {
		entry.mu.Lock()
		entry.lastChecked = time.Now()
		entry.mu.Unlock()
		return
	}

	if info.IsDir() {
		entries, err := os.ReadDir(fullPath)
		if err != nil {
			return
		}
		children := make([]string, 0, len(entries))
		for _, e := range entries {
			children = append(children, e.Name())
		}

		entry.mu.Lock()
		entry.children = children
		entry.modTime = info.ModTime()
		entry.size = info.Size()
		entry.mode = info.Mode()
		entry.lastChecked = time.Now()
		entry.mu.Unlock()
	} else {
		data, err := os.ReadFile(fullPath)
		if err != nil {
			return
		}

		entry.mu.Lock()
		entry.data = data
		entry.modTime = info.ModTime()
		entry.size = info.Size()
		entry.mode = info.Mode()
		entry.lastChecked = time.Now()
		entry.mu.Unlock()
	}
}

func (c *CachedFS) maybeAddNewFile(relPath string) {
	fullPath := filepath.Join(c.root, relPath)

	info, err := os.Stat(fullPath)
	if err != nil {
		return
	}

	entry := &cachedEntry{
		modTime:     info.ModTime(),
		size:        info.Size(),
		mode:        info.Mode(),
		lastChecked: time.Now(),
		isDir:       info.IsDir(),
	}

	if !info.IsDir() {
		data, err := os.ReadFile(fullPath)
		if err != nil {
			return
		}
		entry.data = data
	} else {
		entries, err := os.ReadDir(fullPath)
		if err != nil {
			return
		}
		children := make([]string, 0, len(entries))
		for _, e := range entries {
			children = append(children, e.Name())
		}
		entry.children = children
	}

	c.mu.Lock()
	if _, exists := c.entries[relPath]; !exists {
		c.entries[relPath] = entry
	}
	c.mu.Unlock()

	// Update parent directory's children list
	if relPath != "" {
		parentPath := filepath.Dir(relPath)
		if parentPath == "." {
			parentPath = ""
		}
		c.mu.RLock()
		parentEntry, exists := c.entries[parentPath]
		c.mu.RUnlock()

		if exists {
			baseName := filepath.Base(relPath)
			parentEntry.mu.Lock()
			found := false
			for _, child := range parentEntry.children {
				if child == baseName {
					found = true
					break
				}
			}
			if !found {
				parentEntry.children = append(parentEntry.children, baseName)
			}
			parentEntry.mu.Unlock()
		}
	}
}

// Open implements fs.FS. It returns a cached file without blocking on refresh.
func (c *CachedFS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrInvalid}
	}

	relPath := name
	if relPath == "." {
		relPath = ""
	}

	c.mu.RLock()
	entry, exists := c.entries[relPath]
	c.mu.RUnlock()

	if !exists {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}

	entry.mu.RLock()
	isStale := time.Since(entry.lastChecked) > c.cacheTTL
	entry.mu.RUnlock()

	if isStale {
		c.scheduleRecheck(relPath, 0)
	}

	return newCachedFile(name, entry, c), nil
}

// Sub implements fs.SubFS.
func (c *CachedFS) Sub(dir string) (fs.FS, error) {
	if !fs.ValidPath(dir) {
		return nil, &fs.PathError{Op: "sub", Path: dir, Err: fs.ErrInvalid}
	}

	if dir == "." {
		return c, nil
	}

	c.mu.RLock()
	entry, exists := c.entries[dir]
	c.mu.RUnlock()

	if !exists {
		return nil, &fs.PathError{Op: "sub", Path: dir, Err: fs.ErrNotExist}
	}

	if !entry.isDir {
		return nil, &fs.PathError{Op: "sub", Path: dir, Err: fs.ErrInvalid}
	}

	return &subFS{parent: c, prefix: dir}, nil
}

// Close stops all background goroutines and releases resources.
func (c *CachedFS) Close() error {
	close(c.stopCh)

	if c.watcher != nil {
		c.watcher.Close()
	}

	c.wg.Wait()
	return nil
}

// ForceRecheck triggers an immediate recheck of all cached files.
func (c *CachedFS) ForceRecheck() {
	c.recheckAll()
}

type subFS struct {
	parent *CachedFS
	prefix string
}

func (s *subFS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrInvalid}
	}

	fullPath := name
	if name == "." {
		fullPath = s.prefix
	} else {
		fullPath = s.prefix + "/" + name
	}

	return s.parent.Open(fullPath)
}
