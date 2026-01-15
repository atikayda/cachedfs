package cachedfs

import (
	"io/fs"
	"os"
	"path/filepath"

	"github.com/fsnotify/fsnotify"
)

// FSNotifyWatcher wraps fsnotify to provide filesystem change notifications.
type FSNotifyWatcher struct {
	watcher *fsnotify.Watcher
	done    chan struct{}
}

func newFSNotifyWatcher() (*FSNotifyWatcher, error) {
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}

	return &FSNotifyWatcher{
		watcher: w,
		done:    make(chan struct{}),
	}, nil
}

func (w *FSNotifyWatcher) Close() error {
	close(w.done)
	return w.watcher.Close()
}

func (c *CachedFS) startWatcher() error {
	w, err := newFSNotifyWatcher()
	if err != nil {
		return err
	}
	c.watcher = w

	if err := c.addWatchRecursive(c.root); err != nil {
		w.Close()
		return err
	}

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case event, ok := <-w.watcher.Events:
				if !ok {
					return
				}
				c.handleWatchEvent(event)
			case <-w.watcher.Errors:
			case <-c.stopCh:
				return
			case <-w.done:
				return
			}
		}
	}()

	return nil
}

func (c *CachedFS) addWatchRecursive(dir string) error {
	return filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		return c.watcher.watcher.Add(path)
	})
}

func (c *CachedFS) handleWatchEvent(event fsnotify.Event) {
	relPath, err := filepath.Rel(c.root, event.Name)
	if err != nil {
		return
	}
	if relPath == "." {
		relPath = ""
	}

	if event.Has(fsnotify.Create) {
		parentPath := filepath.Dir(relPath)
		if parentPath == "." {
			parentPath = ""
		}
		c.scheduleRecheck(parentPath, c.inotifyDebounce)
	}

	c.scheduleRecheck(relPath, c.inotifyDebounce)

	if event.Has(fsnotify.Create) {
		fullPath := filepath.Join(c.root, relPath)
		info, err := os.Stat(fullPath)
		if err == nil && info.IsDir() {
			c.watcher.watcher.Add(fullPath)
		}
	}
}
