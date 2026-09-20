package watch

import (
	"errors"
	"fmt"

	"golang.org/x/sys/windows"
)

const ExitsPlatformAPI = "WaitForMultipleObjects"

func newExitWait(handle uintptr) (exitWait, error) {
	stop, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		return exitWait{}, err
	}
	var stopErr error
	return exitWait{
		wait: func() (bool, error) {
			state, err := windows.WaitForMultipleObjects([]windows.Handle{stop, windows.Handle(handle)}, false, windows.INFINITE)
			if err != nil {
				return false, err
			}
			switch state {
			case windows.WAIT_OBJECT_0:
				return false, nil
			case windows.WAIT_OBJECT_0 + 1:
				return true, nil
			default:
				return false, fmt.Errorf("watch: unexpected process wait state %d", state)
			}
		},
		stop:    func() { stopErr = windows.SetEvent(stop) },
		release: func() error { return errors.Join(stopErr, windows.CloseHandle(stop)) },
	}, nil
}
