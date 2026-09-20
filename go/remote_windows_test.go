package watch

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A folder reached through a share is polled (WATCH-S2): the public
// constructor declares Polled for \\localhost\C$\..., hears a write made on
// the local path, and ends with ErrRootGone when the folder is deleted.
func TestDirSourcePollsAFolderReachedThroughAShare(t *testing.T) {
	local := filepath.Join(t.TempDir(), "watched")
	if err := os.Mkdir(local, 0o755); err != nil {
		t.Fatal(err)
	}
	share := adminShare(t, local)
	if !polledDir(share) {
		t.Fatalf("%s is not taken as remote", share)
	}
	if polledDir(local) {
		t.Fatalf("%s is taken as remote", local)
	}
	source, err := NewDirSource([]string{share}, nil, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if got := source.Mechanism(); got != Polled {
		t.Fatalf("Mechanism() = %q for %s, want polled", got, share)
	}
	if err := os.WriteFile(filepath.Join(local, "config.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitChange(t, source, 5*time.Second)
	// The poller's reads share delete: the folder can be deleted on this
	// machine while it is watched through the share.
	if err := os.RemoveAll(local); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, source, 5*time.Second)
	if !errors.Is(source.Err(), ErrRootGone) {
		t.Fatalf("Err() = %v, want ErrRootGone", source.Err())
	}
}

func TestShareAndDevicePathsAreTold(t *testing.T) {
	for path, want := range map[string]bool{
		`\\server\share\config`:           true,
		`//server/share/config`:           true,
		`\\wsl$\Ubuntu\home`:              true,
		`\\wsl.localhost\Ubuntu\home`:     true,
		`\\?\UNC\server\share\config`:     true,
		`\\?\unc\server\share`:            true,
		`\\.\UNC\server\share`:            true,
		`\\?\C:\Users`:                    false,
		`\\.\pipe\abstraction`:            false,
		`C:\Users\person\AppData\Roaming`: false,
		`relative\folder`:                 false,
	} {
		if got := uncPath(path); got != want {
			t.Errorf("uncPath(%q) = %v, want %v", path, got, want)
		}
	}
	for path, want := range map[string]string{`c:\x`: "C:", `\\?\D:\x`: "D:", `\\server\share`: ""} {
		if got := driveOf(path); got != want {
			t.Errorf("driveOf(%q) = %q, want %q", path, got, want)
		}
	}
}

// adminShare is local's path through the machine's own administrative share.
func adminShare(t *testing.T, local string) string {
	t.Helper()
	abs, err := filepath.Abs(local)
	if err != nil {
		t.Fatal(err)
	}
	drive := driveOf(abs)
	if drive == "" {
		t.Skipf("%s is on no drive letter", abs)
	}
	share := `\\localhost\` + strings.TrimSuffix(drive, ":") + `$` + abs[len(drive):]
	if info, err := os.Stat(share); err != nil || !info.IsDir() {
		t.Skipf("the administrative share is not reachable: %v", err)
	}
	return share
}
