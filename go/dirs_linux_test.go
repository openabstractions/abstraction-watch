package watch

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// A lock file opened for writing and closed unwritten, as a CAS writer takes
// its lock beside the data file, is no change. A write to the data file is.
// The kernel queues each event at its system call, so every read below sees
// the events of the steps before it.
func TestAnUnwrittenCloseIsNoChange(t *testing.T) {
	dir := t.TempDir()
	lock, data := filepath.Join(dir, "decisions.json.lock"), filepath.Join(dir, "decisions.json")
	for _, path := range []string{lock, data} {
		if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fd, err := syscall.InotifyInit1(syscall.IN_NONBLOCK | syscall.IN_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if _, err := syscall.InotifyAddWatch(fd, dir, dirChanges); err != nil {
		t.Fatal(err)
	}
	changes := inotifyChanges{written: map[string]bool{}}
	read := func() bool {
		t.Helper()
		buf := make([]byte, 4096)
		n, err := syscall.Read(fd, buf)
		if err != nil {
			t.Fatal(err)
		}
		changed, err := changes.read(buf[:n])
		if err != nil {
			t.Fatal(err)
		}
		return changed
	}

	f, err := os.OpenFile(lock, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if read() {
		t.Fatal("a lock closed unwritten was reported as a change")
	}

	f, err = os.OpenFile(data, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("[]"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if !read() {
		t.Fatal("a write in place was not reported at its close")
	}
}
