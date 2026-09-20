package watch

// DirHold keeps a native change notification on one local folder for named
// files in it, for a caller that holds something it read from those files.
// It runs no goroutine and no timer. Changed reads what the operating system
// has queued for the folder at that moment and waits for nothing. On Windows
// a create, rename or removal is queued before the call that made it returns,
// and an in-place write no later than the writer's handle closes, whichever
// process made it. While the hold is open, Windows refuses to rename any
// folder above the held folder.
//
// Changed reports true when a named file was created, written, renamed,
// removed, or had its attributes or security changed since the hold was made
// or Changed last reported, and when the notification overflowed. Once the
// folder is moved or removed, or the notification fails, every Changed reports
// true and Ended reports true; the caller closes the hold and makes a new one.
// A platform without a queue Changed can read refuses NativeDirHold, and the
// caller reads its files every time.
type DirHold struct {
	hold dirHold
}

// NativeDirHold arms the notification before it returns, so a change after
// it returns is reported by Changed.
func NativeDirHold(dir string, files []string) (*DirHold, error) {
	h, err := newDirHold(dir, files)
	if err != nil {
		return nil, err
	}
	return &DirHold{hold: h}, nil
}

// Changed reports whether a named file may have changed since the hold was
// made or Changed last reported true.
func (h *DirHold) Changed() bool { return h.hold.changed() }

// Ended reports whether the hold can report no more changes.
func (h *DirHold) Ended() bool { return h.hold.ended() }

// Close releases the notification. It is safe to call more than once.
func (h *DirHold) Close() { h.hold.close() }
