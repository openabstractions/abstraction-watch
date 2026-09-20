package watch

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// pollDirs is the polled directory source (WATCH-S2). It reads each folder's
// listing through Poll every `every` and signals when a listing differs. The
// first listing is read before it returns, so a write made right after is
// seen. A folder whose parent can be read and which is no longer there ends
// the source with ErrRootGone; a read that fails otherwise, such as a share
// that is briefly unreachable, keeps polling and signals on recovery.
func pollDirs(dirs []string, every time.Duration) (<-chan struct{}, func(), func() error, error) {
	var kept []string
	for _, dir := range dirs {
		info, err := os.Stat(dir)
		if (err == nil && !info.IsDir()) || (err != nil && folderGone(dir)) {
			continue
		}
		kept = append(kept, dir)
	}
	if len(kept) == 0 {
		return nil, nil, nil, errors.New("the directory cannot be watched")
	}
	sub := Poll(func() (folders, string, error) {
		gone, stamp, err := listing(kept)
		return folders{gone, stamp}, stamp, err
	}, every, 0)
	// Poll reads once before it returns. Each notice rereads before it is
	// told, so the first notice can already carry a later write; a notice is
	// compared with the last listing seen rather than skipped.
	last := sub.Current()
	out := newNotices()
	if last.gone {
		out.end(ErrRootGone)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer sub.Close()
		failing := false
		for {
			n, err := sub.Next(ctx)
			if err != nil {
				out.end(nil)
				return
			}
			if n.Now.gone {
				out.end(ErrRootGone)
				return
			}
			if n.Unavailable {
				failing = true
				continue
			}
			if n.Now.stamp != last.stamp || failing {
				out.signal()
			}
			last, failing = n.Now, false
		}
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
	return out.ch, stop, out.cause, nil
}

// folders is what a polled source reads: the folders' stamp, or that one of
// them is gone.
type folders struct {
	gone  bool
	stamp string
}

// listing reads the folders' entries into one stamp. gone reports a folder
// that was deleted or moved away.
func listing(dirs []string) (gone bool, stamp string, err error) {
	h := sha256.New()
	for _, dir := range dirs {
		info, err := os.Stat(dir)
		if err == nil && !info.IsDir() {
			return true, "", nil
		}
		var entries []os.DirEntry
		if err == nil {
			entries, err = readFolder(dir)
		}
		if err != nil {
			if folderGone(dir) {
				return true, "", nil
			}
			return false, "", err
		}
		fmt.Fprintf(h, "%s\x00%d\x00", dir, len(entries))
		for _, entry := range entries {
			fmt.Fprintf(h, "%s\x00", entry.Name())
			if info, err := entry.Info(); err == nil {
				fmt.Fprintf(h, "%d %d %d\x00", info.Size(), info.ModTime().UnixNano(), info.Mode())
			}
		}
	}
	return false, hex.EncodeToString(h.Sum(nil)), nil
}

// folderGone reports a folder that is absent while its parent can be read. An
// unreachable share reports its whole path absent, and its parent with it, so
// an outage is never taken for a deletion.
func folderGone(dir string) bool {
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		return false
	}
	clean := filepath.Clean(dir)
	parent := filepath.Dir(clean)
	if parent == clean {
		return false
	}
	info, err := os.Stat(parent)
	return err == nil && info.IsDir()
}

// dirPart is one directory source that a DirSource joins with others.
type dirPart struct {
	events <-chan struct{}
	stop   func()
	cause  func() error
}

// join merges directory sources into one. The first part to end ends the
// whole with its cause; stop stops every part.
func join(parts []dirPart) (<-chan struct{}, func(), func() error) {
	if len(parts) == 1 {
		return parts[0].events, parts[0].stop, parts[0].cause
	}
	out := newNotices()
	var wg sync.WaitGroup
	for _, p := range parts {
		wg.Add(1)
		go func(p dirPart) {
			defer wg.Done()
			for range p.events {
				out.signal()
			}
			out.end(p.cause())
		}(p)
	}
	var once sync.Once
	stop := func() {
		once.Do(func() {
			for _, p := range parts {
				p.stop()
			}
			wg.Wait()
			out.end(nil)
		})
	}
	return out.ch, stop, out.cause
}
