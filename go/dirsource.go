package watch

import (
	"context"
	"errors"
	"sync"
	"time"
)

// DirSource is a debounced directory source (WATCH-D2): Dirs settled by
// Settle, in one call. Changes reports once the folders have been still for
// the settle budget. It closes when the source ends, and Err is the cause.
type DirSource struct {
	changes   chan struct{}
	done      chan struct{}
	cancel    context.CancelFunc
	stop      func()
	cause     func() error
	mechanism Mechanism
	once      sync.Once
}

// NativeDirEvents arms a local directory notification before returning. It
// delivers changes immediately, so sustained writes cannot defer observation.
// The caller owns recovery when the returned channel closes or no native
// source is available. files names the leaves relevant to the observer; with
// none, every change in dir is reported.
func NativeDirEvents(dir string, files []string) (<-chan struct{}, func(), error) {
	if DirsPlatformAPI == "" || polledDir(dir) {
		return nil, nil, errors.New("the directory has no native notification")
	}
	events, stop, _, err := nativeDirectoryEvents(dir, files)
	return events, stop, err
}

// NewDirSource watches dirs and reports a change once they have been still for
// settle; a settle that is not positive is DefaultEvery. files names files
// inside dirs that a notifier needs for in-place writes (kqueue). The source is
// armed before it returns, as Dirs is.
//
// A folder on a remote or FUSE filesystem, and every folder on a platform
// without directory notification, is polled every DefaultEvery, and the
// source's Mechanism is then Polled (WATCH-S2).
func NewDirSource(dirs, files []string, settle time.Duration) (*DirSource, error) {
	return newDirSource(dirs, files, settle, polledDir)
}

func newDirSource(dirs, files []string, settle time.Duration, polled func(string) bool) (*DirSource, error) {
	if len(dirs) == 0 {
		return nil, errors.New("no watched directory exists yet")
	}
	var told, asked []string
	for _, dir := range dirs {
		if DirsPlatformAPI == "" || polled(dir) {
			asked = append(asked, dir)
		} else {
			told = append(told, dir)
		}
	}
	var parts []dirPart
	var failed error
	mechanism := DirsDeclared()
	if len(told) > 0 {
		events, stop, cause, err := Dirs(told, files)
		if err == nil {
			parts = append(parts, dirPart{events, stop, cause})
		}
		failed = err
	}
	if len(asked) > 0 {
		events, stop, cause, err := pollDirs(asked, DefaultEvery)
		if err == nil {
			parts = append(parts, dirPart{events, stop, cause})
			mechanism = Polled
		}
		failed = errors.Join(failed, err)
	}
	// A folder that is not watched fails the whole source: the parts already
	// armed stop, and the caller gets the cause.
	if failed != nil {
		for _, part := range parts {
			part.stop()
		}
		return nil, failed
	}
	events, stop, cause := join(parts)
	return settled(events, stop, cause, mechanism, settle), nil
}

func settled(events <-chan struct{}, stop func(), cause func() error, mechanism Mechanism, settle time.Duration) *DirSource {
	ctx, cancel := context.WithCancel(context.Background())
	s := &DirSource{
		changes:   make(chan struct{}, 1),
		done:      make(chan struct{}),
		cancel:    cancel,
		stop:      stop,
		cause:     cause,
		mechanism: mechanism,
	}
	go func() {
		defer close(s.done)
		// Settle calls signal on this goroutine, so no send follows the close.
		defer close(s.changes)
		Settle(ctx, events, settle, s.signal)
	}()
	return s
}

func (s *DirSource) signal() {
	select {
	case s.changes <- struct{}{}:
	default:
	}
}

// Changes carries one signal per settled burst; signals coalesce. It closes
// when the source ends or is closed.
func (s *DirSource) Changes() <-chan struct{} { return s.changes }

// Err is why Changes closed: nil after Close, otherwise the cause the source
// ended with, such as ErrRootGone for a watched directory deleted or moved.
func (s *DirSource) Err() error { return s.cause() }

// Mechanism is how this source learns of change (WATCH-S1).
func (s *DirSource) Mechanism() Mechanism { return s.mechanism }

// Close stops the source and waits for it; Changes is closed when it returns.
// It is safe to call more than once.
func (s *DirSource) Close() error {
	s.once.Do(func() {
		s.cancel()
		s.stop()
		<-s.done
	})
	return nil
}
