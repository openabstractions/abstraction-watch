//go:build !linux && !windows

package watch

import "errors"

func nativePathGuard([]string) (<-chan struct{}, func(), func() error, error) {
	return nil, nil, nil, errors.New("this platform has no native path guard")
}
