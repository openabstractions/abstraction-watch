package watch

import (
	"errors"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sys/windows"
)

// A hold keeps one directory read pending on the folder and, for moves of the
// folder itself, one on its parent, both on one completion port that nothing
// waits on. The file system completes a pending read as it makes a change,
// and the completion is queued to the port: a create, rename or removal before
// the call that made it returns, and an in-place write no later than the
// writer's handle closes. Changed takes what is queued without waiting, and
// arms the read again. While the folder's handle is open Windows refuses to
// rename any folder above it, so no parent further up needs a read.

const (
	heldFolder = 1
	heldParent = 2
)

type heldDir struct {
	h       windows.Handle
	overlap windows.Overlapped
	buffer  [4096]byte
	filter  uint32
	path    string
	pending bool
}

type windowsDirHold struct {
	mu     sync.Mutex
	port   windows.Handle
	dirs   []*heldDir
	leaves []string
	over   bool
	closed bool
}

type dirHold = *windowsDirHold

func newDirHold(dir string, files []string) (dirHold, error) {
	if polledDir(dir) {
		return nil, errors.New("the folder has no native notification")
	}
	h := &windowsDirHold{}
	for _, path := range files {
		h.leaves = append(h.leaves, filepath.Base(path))
	}
	folder, err := openHeldDir(dir, watchedChanges)
	if err != nil {
		return nil, err
	}
	h.dirs = append(h.dirs, folder)
	if h.port, err = windows.CreateIoCompletionPort(folder.h, 0, heldFolder, 1); err != nil {
		windows.CloseHandle(folder.h)
		return nil, err
	}
	// The parent watch only adds move detection; without it a move is still
	// seen at the folder's next completion.
	if parent := filepath.Dir(filepath.Clean(dir)); parent != filepath.Clean(dir) {
		if p, err := openHeldDir(parent, parentChanges); err == nil {
			if _, err := windows.CreateIoCompletionPort(p.h, h.port, heldParent, 1); err == nil {
				h.dirs = append(h.dirs, p)
			} else {
				windows.CloseHandle(p.h)
			}
		}
	}
	for _, d := range h.dirs {
		if err := d.arm(); err != nil {
			h.close()
			return nil, err
		}
	}
	return h, nil
}

func openHeldDir(dir string, filter uint32) (*heldDir, error) {
	name, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(name, windows.FILE_LIST_DIRECTORY,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		return nil, err
	}
	path, err := finalPath(h)
	if err != nil {
		windows.CloseHandle(h)
		return nil, err
	}
	return &heldDir{h: h, filter: filter, path: path}, nil
}

func (d *heldDir) arm() error {
	var n uint32
	err := windows.ReadDirectoryChanges(d.h, &d.buffer[0], uint32(len(d.buffer)), false, d.filter, &n, &d.overlap, 0)
	if err != nil && !errors.Is(err, windows.ERROR_IO_PENDING) {
		return err
	}
	// A synchronous success still queues its completion packet to the port.
	d.pending = true
	return nil
}

func (h *windowsDirHold) changed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.over || h.closed {
		return true
	}
	changed := false
	for {
		var n uint32
		var key uintptr
		var overlap *windows.Overlapped
		err := windows.GetQueuedCompletionStatus(h.port, &n, &key, &overlap, 0)
		if overlap == nil {
			if errors.Is(err, windows.WAIT_TIMEOUT) {
				return changed
			}
			// The port itself failed; nothing can be queued to it.
			h.over = true
			return true
		}
		if key != heldFolder && key != heldParent || int(key) > len(h.dirs) {
			h.over = true
			return true
		}
		d := h.dirs[key-1]
		d.pending = false
		// A failed read is a folder deleted or a handle that can no longer
		// watch. A folder at another path was moved.
		if err != nil || h.moved() {
			h.over = true
			return true
		}
		if key == heldFolder && (n > uint32(len(d.buffer)) || guardedNameChanged(d.buffer[:n], h.leaves, func() bool { return true })) {
			changed = true
		}
		if err := d.arm(); err != nil {
			h.over = true
			return true
		}
	}
}

// moved reports whether the held folder's handle now resolves to another
// path.
func (h *windowsDirHold) moved() bool {
	folder := h.dirs[0]
	now, err := finalPath(folder.h)
	return err == nil && !strings.EqualFold(now, folder.path)
}

func (h *windowsDirHold) ended() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.over || h.closed
}

// close cancels the pending reads and waits for their completions, which own
// the buffers until they arrive, before it closes the handles.
func (h *windowsDirHold) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	for _, d := range h.dirs {
		if d.pending {
			//unchecked: a read that already completed has nothing to cancel; its completion is drained below
			windows.CancelIoEx(d.h, &d.overlap)
		}
	}
	for h.port != 0 {
		waiting := false
		for _, d := range h.dirs {
			waiting = waiting || d.pending
		}
		if !waiting {
			break
		}
		var n uint32
		var key uintptr
		var overlap *windows.Overlapped
		//unchecked: every completion, failed or cancelled, only ends a pending read here
		windows.GetQueuedCompletionStatus(h.port, &n, &key, &overlap, windows.INFINITE)
		if overlap == nil {
			break
		}
		if (key == heldFolder || key == heldParent) && int(key) <= len(h.dirs) {
			h.dirs[key-1].pending = false
		}
	}
	for _, d := range h.dirs {
		//unchecked: release on close with no caller left to report a failure to
		windows.CloseHandle(d.h)
	}
	if h.port != 0 {
		//unchecked: release on close with no caller left to report a failure to
		windows.CloseHandle(h.port)
	}
}
