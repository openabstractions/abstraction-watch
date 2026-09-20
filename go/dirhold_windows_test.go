package watch

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// A hold reports a change to its named file at the first Changed after the
// writing call returns, with no wait, and nothing for another file in the
// folder whose name cannot be a short alias of it. It runs no goroutine.
// While it is open a folder above the held folder cannot be renamed. Once its
// folder is moved, every Changed reports true and the hold has ended.
func TestDirHoldReportsAChangeBeforeTheWriterReturns(t *testing.T) {
	upper := filepath.Join(t.TempDir(), "upper-folder")
	dir := filepath.Join(upper, "held")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(dir, "state.json")
	if err := os.WriteFile(state, []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	goroutines := runtime.NumGoroutine()
	h, err := NativeDirHold(dir, []string{state})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if runtime.NumGoroutine() != goroutines {
		t.Fatal("the hold started a goroutine")
	}
	if h.Changed() {
		t.Fatal("a new hold reported a change")
	}
	if err := os.WriteFile(filepath.Join(dir, "another-settings-file.json"), []byte("other"), 0o600); err != nil {
		t.Fatal(err)
	}
	if h.Changed() {
		t.Fatal("another file's write was reported")
	}
	for round, write := range []func() error{
		func() error { return os.WriteFile(state, []byte("two"), 0o600) },
		func() error {
			next := filepath.Join(dir, "next.tmp")
			if err := os.WriteFile(next, []byte("three"), 0o600); err != nil {
				return err
			}
			return os.Rename(next, state)
		},
	} {
		if err := write(); err != nil {
			t.Fatal(err)
		}
		if !h.Changed() {
			t.Fatalf("round %d: the write was not reported to the next Changed", round)
		}
		if h.Changed() {
			t.Fatalf("round %d: one write was reported twice", round)
		}
	}
	if err := os.Rename(upper, upper+"-renamed"); err == nil {
		t.Fatal("a folder above the held folder was renamed")
	}
	if err := os.Rename(dir, dir+"-moved"); err != nil {
		t.Fatal(err)
	}
	if !h.Changed() || !h.Ended() {
		t.Fatal("the moved folder's hold did not end")
	}
}
