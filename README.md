# Cached FS

A drop-in replacement for `fs.FS` that serves files from disk with in-memory caching and background refresh.

## Features

- **Pre-caches all files at startup**
- **Stale-while-revalidate** - serves cached content immediately, refreshes in background
- **SIGHUP handling** - send SIGHUP to force immediate recheck of all files
- **Optional fsnotify** - automatically recheck files when they change on disk
- **Implements `fs.FS`** - works with `http.FileServer`, `template.ParseFS`, etc.

## Installation

```bash
go get github.com/atikayda/cachedfs
```

## Usage

```go
package main

import (
    "log"
    "net/http"

    cachedfs "github.com/atikayda/cachedfs"
)

func main() {
    cfs, err := cachedfs.New("./static")
    if err != nil {
        log.Fatal(err)
    }
    defer cfs.Close()

    http.Handle("/", http.FileServer(http.FS(cfs)))
    http.ListenAndServe(":8080", nil)
}
```

### With Options

```go
cfs, err := cachedfs.New("./static",
    cachedfs.WithCacheTTL(10 * time.Minute),       // How long before marking stale (default: 5m)
    cachedfs.WithRecheckInterval(5 * time.Minute), // Background recheck interval (default: 5m)
    cachedfs.WithFSNotify(),                       // Enable filesystem notifications
    cachedfs.WithInotifyDebounce(3 * time.Second), // Debounce for fs events (default: 5s)
    cachedfs.WithoutSIGHUP(),                      // Disable SIGHUP handler
)
```

### Subdirectories

```go
sub, err := cfs.Sub("assets")
http.Handle("/assets/", http.StripPrefix("/assets/", http.FileServer(http.FS(sub))))
```

### Force Refresh

```go
cfs.ForceRecheck()
```

Or send SIGHUP to the process: `kill -HUP <pid>`

## How It Works

1. On startup, walks the directory tree and caches all files in memory
2. `Open()` returns cached content immediately
3. If cache entry is older than TTL, schedules background recheck
4. Background recheck stats the file - if mtime/size unchanged, just updates timestamp
5. If file changed, reads new content and updates cache
6. SIGHUP triggers immediate recheck of all entries
7. With fsnotify enabled, file changes trigger debounced rechecks

## License

The Unlicense
