package watch

import (
	"context"
	"errors"
)

// ProcessExitHandle is a verified, already held process occurrence. Its
// duplicate is independently owned and carries a release function. A nil
// release and nil error report that the owner has no native exit handle.
// The handle is a process object on Windows and a pidfd on Linux, never a PID.
type ProcessExitHandle interface {
	DuplicateExitHandle() (handle uintptr, release func() error, err error)
}

// ExitSource delivers one native process exit. Only a genuine exit closes
// Exited. Done closes when waiting and native cleanup finish for any reason.
type ExitSource struct {
	mechanism Mechanism
	exited    chan struct{}
	done      chan struct{}
	cancel    context.CancelFunc
	err       error // published by closing done
}

type exitWait struct {
	wait    func() (exited bool, err error)
	stop    func()
	release func() error
}

// Exits arms a wait using an independently owned duplicate of pin. The
// caller may close its pin after Exits returns. A nil pin or an unavailable
// platform handle declares None and leaves Exited disabled. Close or cancel
// ctx to stop an armed source without reporting a process exit.
func Exits(ctx context.Context, pin ProcessExitHandle) (*ExitSource, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	source := &ExitSource{mechanism: None, done: make(chan struct{})}
	if pin == nil || ExitsPlatformAPI == "" {
		close(source.done)
		return source, nil
	}
	handle, release, err := pin.DuplicateExitHandle()
	if err != nil {
		return nil, err
	}
	if release == nil {
		close(source.done)
		return source, nil
	}
	waiter, err := newExitWait(handle)
	if err != nil {
		return nil, errors.Join(err, release())
	}
	work, cancel := context.WithCancel(ctx)
	source.mechanism = Native
	source.exited = make(chan struct{})
	source.cancel = cancel
	stopped := make(chan struct{})
	detachStop := context.AfterFunc(work, func() {
		waiter.stop()
		close(stopped)
	})
	go func() {
		exited, err := waiter.wait()
		if !detachStop() {
			<-stopped // The cancellation callback no longer references native handles.
		}
		cleanupErr := errors.Join(waiter.release(), release())
		if work.Err() != nil {
			exited, err = false, ctx.Err()
		}
		cancel()
		source.err = errors.Join(err, cleanupErr)
		if exited && err == nil {
			close(source.exited)
		}
		close(source.done)
	}()
	return source, nil
}

func (s *ExitSource) Exited() <-chan struct{} { return s.exited }
func (s *ExitSource) Done() <-chan struct{}   { return s.done }
func (s *ExitSource) Mechanism() Mechanism    { return s.mechanism }

// Err is the final failure, if any, once Done closes.
func (s *ExitSource) Err() error {
	select {
	case <-s.done:
		return s.err
	default:
		return nil
	}
}

// Close stops the wait and joins native cleanup. It is safe to call again.
func (s *ExitSource) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	<-s.done
	return s.err
}
