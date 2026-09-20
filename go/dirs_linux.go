package watch

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

const DirsPlatformAPI = "inotify"

// rootDeath is the inotify events that end a watch on the directory itself.
const rootDeath = syscall.IN_DELETE_SELF | syscall.IN_MOVE_SELF | syscall.IN_UNMOUNT | syscall.IN_IGNORED

// dirChanges is the inotify events a Dirs watch reads.
const dirChanges = syscall.IN_MODIFY | syscall.IN_CLOSE_WRITE | syscall.IN_MOVED_TO | syscall.IN_MOVED_FROM | syscall.IN_CREATE |
	syscall.IN_DELETE | syscall.IN_ATTRIB | syscall.IN_DELETE_SELF | syscall.IN_MOVE_SELF

func Dirs(dirs, _ []string) (<-chan struct{}, func(), func() error, error) {
	return linuxDirs(dirs, false, nil)
}

func nativePathGuard(dirs []string) (<-chan struct{}, func(), func() error, error) {
	return linuxDirs(dirs, true, nil)
}

func nativeDirectoryEvents(dir string, files []string) (<-chan struct{}, func(), func() error, error) {
	names := make(map[string]bool, len(files))
	for _, path := range files {
		names[filepath.Base(path)] = true
	}
	return linuxDirs([]string{dir}, false, names)
}

func linuxDirs(dirs []string, guard bool, names map[string]bool) (<-chan struct{}, func(), func() error, error) {
	if len(dirs) == 0 {
		return nil, nil, nil, errors.New("no watched directory exists yet")
	}
	fd, err := syscall.InotifyInit1(syscall.IN_NONBLOCK | syscall.IN_CLOEXEC)
	if err != nil {
		return nil, nil, nil, err
	}
	added := 0
	for _, dir := range dirs {
		mask := uint32(dirChanges)
		if guard {
			mask = rootDeath | syscall.IN_ATTRIB | syscall.IN_ONLYDIR | syscall.IN_DONT_FOLLOW
		}
		if _, err := syscall.InotifyAddWatch(fd, dir, mask); err == nil {
			added++
		} else if guard {
			syscall.Close(fd)
			return nil, nil, nil, err
		}
	}
	if added == 0 {
		syscall.Close(fd)
		return nil, nil, nil, errors.New("the directory cannot be watched")
	}
	// Non-blocking, so the runtime polls it and Close unblocks the read that is
	// waiting on it. A descriptor closed under a blocking read does not.
	f := os.NewFile(uintptr(fd), "inotify")
	out := newNotices()
	go func() {
		defer f.Close()
		changes := inotifyChanges{guard: guard, names: names, written: map[string]bool{}}
		buf := make([]byte, 4096)
		for {
			n, err := f.Read(buf)
			if err != nil {
				if errors.Is(err, os.ErrClosed) {
					out.end(nil)
				} else {
					out.end(err)
				}
				return
			}
			changed, err := changes.read(buf[:n])
			if err != nil {
				out.end(err)
				return
			}
			if changed {
				out.signal()
			}
		}
	}()
	return out.ch, func() { f.Close() }, out.cause, nil
}

// inotifyChanges reads inotify records as directory changes. A close after a
// write is a change. A close that wrote nothing is none, as on Windows and
// kqueue: a lock file opened and closed beside the file it guards would
// otherwise wake a watcher that takes that lock, which then wakes itself.
type inotifyChanges struct {
	guard   bool
	names   map[string]bool
	written map[string]bool
}

// read reports whether buf holds a relevant change, or ErrRootGone once the
// watched directory itself ends.
func (c *inotifyChanges) read(buf []byte) (bool, error) {
	changed := false
	// Each record is wd, mask, cookie, len, then len bytes of name.
	for off := 0; off+syscall.SizeofInotifyEvent <= len(buf); {
		mask := binary.NativeEndian.Uint32(buf[off+4:])
		size := int(binary.NativeEndian.Uint32(buf[off+12:]))
		selfAttributes := size == 0 && mask&syscall.IN_ATTRIB != 0
		if mask&rootDeath != 0 || c.guard && (selfAttributes || mask&syscall.IN_Q_OVERFLOW != 0) {
			return false, ErrRootGone
		}
		start := off + syscall.SizeofInotifyEvent
		if size < 0 || size > len(buf)-start {
			return !c.guard, nil
		}
		name := string(bytes.TrimRight(buf[start:start+size], "\x00"))
		off = start + size
		switch {
		case mask&syscall.IN_MODIFY != 0:
			// The writer's close reports this write.
			c.written[name] = true
			continue
		case mask&syscall.IN_CLOSE_WRITE != 0:
			if !c.written[name] {
				continue
			}
			delete(c.written, name)
		case mask&(syscall.IN_DELETE|syscall.IN_MOVED_FROM) != 0:
			delete(c.written, name)
		}
		if !c.guard && (c.names == nil || mask&syscall.IN_Q_OVERFLOW != 0 || name == "" || c.names[name]) {
			changed = true
		}
	}
	return changed, nil
}
