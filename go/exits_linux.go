package watch

import (
	"errors"
	"fmt"
	"sync"

	"golang.org/x/sys/unix"
)

const ExitsPlatformAPI = "poll(pidfd)"

func newExitWait(handle uintptr) (exitWait, error) {
	pidfd := int32(handle)
	if pidfd < 0 || uintptr(pidfd) != handle {
		return exitWait{}, unix.EBADF
	}
	var wake [2]int
	if err := unix.Pipe2(wake[:], unix.O_CLOEXEC); err != nil {
		return exitWait{}, err
	}
	var stopOnce sync.Once
	var stopErr error
	stop := func() { stopOnce.Do(func() { stopErr = unix.Close(wake[1]) }) }
	return exitWait{
		wait: func() (bool, error) {
			fds := []unix.PollFd{{Fd: int32(wake[0]), Events: unix.POLLIN}, {Fd: pidfd, Events: unix.POLLIN}}
			for {
				_, err := unix.Poll(fds, -1)
				if err == unix.EINTR {
					continue
				}
				if err != nil {
					return false, err
				}
				wakeEvents := fds[0].Revents
				if wakeEvents&(unix.POLLERR|unix.POLLNVAL) != 0 {
					return false, fmt.Errorf("watch: could not wait for cancellation pipe (events %#x)", wakeEvents)
				}
				if wakeEvents&(unix.POLLIN|unix.POLLHUP) != 0 {
					return false, nil
				}
				events := fds[1].Revents
				if events&(unix.POLLERR|unix.POLLNVAL) != 0 {
					return false, fmt.Errorf("watch: could not wait for pidfd (events %#x)", events)
				}
				if events&(unix.POLLIN|unix.POLLHUP) != 0 {
					return true, nil
				}
			}
		},
		stop: stop,
		release: func() error {
			stop()
			return errors.Join(stopErr, unix.Close(wake[0]))
		},
	}, nil
}
