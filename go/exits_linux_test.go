package watch

import (
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func launchExitFixture(t *testing.T) exitFixtureChild {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pin := -1
	cmd := exec.Command(exe, "-test.run=^TestExitsOwnedChildFixture$", "--", exitChildArgument)
	cmd.SysProcAttr = &syscall.SysProcAttr{PidFD: &pin}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		t.Fatal(err)
	}
	var once sync.Once
	end := func(kill bool) {
		once.Do(func() {
			if kill {
				if err := cmd.Process.Kill(); err != nil {
					t.Error(err)
				}
			}
			if err := stdin.Close(); err != nil {
				t.Error(err)
			}
			if err := cmd.Wait(); !kill && err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(func() {
		end(true)
		if pin >= 0 {
			if err := unix.Close(pin); err != nil {
				t.Error(err)
			}
		}
	})
	if pin < 0 {
		t.Skip("kernel did not provide a launcher-owned child pidfd")
	}
	return exitFixtureChild{pin: func() (uintptr, func() error, error) {
		duplicate, err := unix.FcntlInt(uintptr(pin), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			return 0, nil, err
		}
		return uintptr(duplicate), func() error { return unix.Close(duplicate) }, nil
	}, end: end}
}
