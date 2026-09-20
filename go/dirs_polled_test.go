package watch

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func everyFolder(string) bool { return true }

// A polled folder reports a write made after the source returned, declares
// Polled, and ends with ErrRootGone once it is deleted (WATCH-S2).
func TestPolledDirSourceSeesAWriteAndADeletion(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "watched")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	source, err := newDirSource([]string{dir}, nil, 50*time.Millisecond, everyFolder)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if got := source.Mechanism(); got != Polled {
		t.Fatalf("Mechanism() = %q, want polled", got)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitChange(t, source, 5*time.Second)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, source, 5*time.Second)
	if !errors.Is(source.Err(), ErrRootGone) {
		t.Fatalf("Err() = %v, want ErrRootGone", source.Err())
	}
}

// A write made before the poller's goroutine first runs is still a change: the
// first notice rereads, and the listing taken at the start is the baseline.
func TestPolledSourceHearsAWriteBeforeItsFirstNotice(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	dir := t.TempDir()
	events, stop, _, err := pollDirs([]string{dir}, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	// With one P, written before the newly launched poller can run.
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-events:
	case <-time.After(5 * time.Second):
		t.Fatal("a write made before the first notice was lost")
	}
}

// An unchanged polled folder stays silent, and Close ends it with no cause.
func TestPolledDirSourceIsSilentWhileNothingChanges(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	source, err := newDirSource([]string{dir}, nil, 50*time.Millisecond, everyFolder)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	select {
	case <-source.Changes():
		t.Fatal("an unchanged folder reported a change")
	case <-time.After(2500 * time.Millisecond):
	}
	source.Close()
	waitClosed(t, source, time.Second)
	if source.Err() != nil {
		t.Fatalf("Err() after Close = %v", source.Err())
	}
}

// A source over one polled and one told folder declares Polled and reports a
// change in either.
func TestMixedDirSourceIsPolledAndHearsBothFolders(t *testing.T) {
	if DirsPlatformAPI == "" {
		t.Skip("this platform polls every folder")
	}
	asked, told := t.TempDir(), t.TempDir()
	source, err := newDirSource([]string{asked, told}, nil, 50*time.Millisecond, func(dir string) bool { return dir == asked })
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if got := source.Mechanism(); got != Polled {
		t.Fatalf("Mechanism() = %q, want polled", got)
	}
	for _, dir := range []string{told, asked} {
		if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitChange(t, source, 5*time.Second)
	}
}

// A mixed source whose told folder cannot be watched natively fails with
// the cause, though its polled folder could be watched: a source never
// reports success for a folder it does not watch.
func TestMixedDirSourceFailsWhenItsToldFolderCannotBeWatched(t *testing.T) {
	if DirsPlatformAPI == "" {
		t.Skip("this platform polls every folder")
	}
	asked := t.TempDir()
	told := filepath.Join(t.TempDir(), "absent")
	source, err := newDirSource([]string{asked, told}, nil, 50*time.Millisecond, func(dir string) bool { return dir == asked })
	if err == nil {
		source.Close()
		t.Fatal("a source over a folder native notification refused reported success")
	}
}

// An unreachable share reports its parent absent too; that is an outage and
// keeps polling.
func TestAFolderUnderAnAbsentParentIsNotGone(t *testing.T) {
	root := t.TempDir()
	if !folderGone(filepath.Join(root, "deleted")) {
		t.Fatal("a folder absent under a readable parent is not gone")
	}
	if folderGone(filepath.Join(root, "absent", "watched")) {
		t.Fatal("a folder whose parent is absent was taken as gone")
	}
	if folderGone(root) {
		t.Fatal("a folder that exists was taken as gone")
	}
}

func waitChange(t *testing.T, source *DirSource, within time.Duration) {
	t.Helper()
	select {
	case _, ok := <-source.Changes():
		if !ok {
			t.Fatalf("Changes closed: %v", source.Err())
		}
	case <-time.After(within):
		t.Fatal("the change was not reported")
	}
}

func waitClosed(t *testing.T, source *DirSource, within time.Duration) {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case _, ok := <-source.Changes():
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("Changes stayed open")
		}
	}
}
