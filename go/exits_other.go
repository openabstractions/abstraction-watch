//go:build !windows && !linux

package watch

import "errors"

const ExitsPlatformAPI = ""

func newExitWait(uintptr) (exitWait, error) {
	return exitWait{}, errors.New("watch: no held process exit facility")
}
