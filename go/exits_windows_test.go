package watch

import (
	"os"
	"sync"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

func launchExitFixture(t *testing.T) exitFixtureChild {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := windows.ComposeCommandLine([]string{exe, "-test.run=^TestExitsOwnedChildFixture$", "--", exitChildArgument})
	line, err := windows.UTF16PtrFromString(command)
	if err != nil {
		t.Fatal(err)
	}
	var info windows.ProcessInformation
	startup := windows.StartupInfo{Cb: uint32(unsafe.Sizeof(windows.StartupInfo{}))}
	if err := windows.CreateProcess(nil, line, nil, nil, false,
		windows.CREATE_SUSPENDED|windows.CREATE_NO_WINDOW, nil, nil, &startup, &info); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	end := func(kill bool) {
		once.Do(func() {
			var err error
			if kill {
				err = windows.TerminateProcess(info.Process, 1)
			} else {
				_, err = windows.ResumeThread(info.Thread)
			}
			if err != nil {
				t.Error(err)
				if err := windows.TerminateProcess(info.Process, 1); err != nil {
					t.Error(err)
				}
			}
			state, err := windows.WaitForSingleObject(info.Process, windows.INFINITE)
			if err != nil || state != windows.WAIT_OBJECT_0 {
				t.Errorf("joining fixture child: state=%d err=%v", state, err)
			}
		})
	}
	t.Cleanup(func() {
		end(true)
		if err := windows.CloseHandle(info.Thread); err != nil {
			t.Error(err)
		}
		if err := windows.CloseHandle(info.Process); err != nil {
			t.Error(err)
		}
	})
	return exitFixtureChild{pin: func() (uintptr, func() error, error) {
		self := windows.CurrentProcess()
		var duplicate windows.Handle
		if err := windows.DuplicateHandle(self, info.Process, self, &duplicate, windows.SYNCHRONIZE, false, 0); err != nil {
			return 0, nil, err
		}
		return uintptr(duplicate), func() error { return windows.CloseHandle(duplicate) }, nil
	}, end: end}
}
