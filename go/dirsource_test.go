//go:build windows || linux || darwin || freebsd || netbsd || openbsd || dragonfly

package watch

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A burst of writes is one change once the folder has been still for the
// settle budget, and a local folder is told natively (WATCH-D2, S1).
func TestDirSourceSettlesABurstIntoOneChange(t *testing.T) {
	dir := t.TempDir()
	source, err := NewDirSource([]string{dir}, nil, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if got := source.Mechanism(); got != DirsDeclared() {
		t.Fatalf("Mechanism() = %q, want %q for a local folder", got, DirsDeclared())
	}
	for i := 0; i < 5; i++ {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("burst-%d.json", i)), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case _, ok := <-source.Changes():
		if !ok {
			t.Fatalf("Changes closed: %v", source.Err())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the burst was not reported")
	}
	select {
	case <-source.Changes():
		t.Fatal("one burst was reported twice")
	case <-time.After(500 * time.Millisecond):
	}
}

// A watched folder that is deleted closes Changes, and Err names the cause.
func TestDirSourceEndsWithTheCauseWhenItsFolderIsDeleted(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "watched")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	source, err := NewDirSource([]string{dir}, nil, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, source, 5*time.Second)
	if !errors.Is(source.Err(), ErrRootGone) {
		t.Fatalf("Err() = %v, want ErrRootGone", source.Err())
	}
}

// Close closes Changes with no cause, and a second Close is harmless.
func TestDirSourceCloseEndsWithNoCause(t *testing.T) {
	source, err := NewDirSource([]string{t.TempDir()}, nil, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	source.Close()
	source.Close()
	waitClosed(t, source, time.Second)
	if source.Err() != nil {
		t.Fatalf("Err() after Close = %v", source.Err())
	}
}

func TestDirSourceRefusesNoFolder(t *testing.T) {
	if _, err := NewDirSource(nil, nil, 0); err == nil {
		t.Fatal("a source with no folder was made")
	}
}
