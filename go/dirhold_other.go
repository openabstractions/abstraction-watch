//go:build !windows

package watch

import "errors"

// This platform has no hold yet: its caller reads its files every time.
type dirHold = noDirHold

type noDirHold struct{}

func newDirHold(string, []string) (dirHold, error) {
	return noDirHold{}, errors.New("this platform has no directory hold")
}

func (noDirHold) changed() bool { return true }
func (noDirHold) ended() bool   { return true }
func (noDirHold) close()        {}
