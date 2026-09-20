package watch

import (
	"bufio"
	"os"
	"strings"
	"testing"
	"time"
)

func TestNetworkAndFuseMagicArePolled(t *testing.T) {
	for _, magic := range []uint32{nfsMagic, smbMagic, cifsMagic, smb2Magic, v9fsMagic, fuseMagic} {
		if !remoteMagic(magic) {
			t.Errorf("magic %#x is not polled", magic)
		}
	}
	// ext4, tmpfs, btrfs, xfs and overlayfs.
	for _, magic := range []uint32{0xEF53, 0x01021994, 0x9123683E, 0x58465342, 0x794c7630} {
		if remoteMagic(magic) {
			t.Errorf("local magic %#x is polled", magic)
		}
	}
}

func TestALocalFolderIsTold(t *testing.T) {
	dir := t.TempDir()
	if polledDir(dir) {
		t.Fatalf("%s is taken as remote", dir)
	}
	source, err := NewDirSource([]string{dir}, nil, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if got := source.Mechanism(); got != Native {
		t.Fatalf("Mechanism() = %q, want native", got)
	}
}

// A network or FUSE mount on this machine, such as WSL's /mnt/c over 9p, is
// polled through the public constructor. The test only reads the mount.
func TestDirSourcePollsAMountedNetworkFolder(t *testing.T) {
	mount := networkMount(t)
	if !polledDir(mount) {
		t.Fatalf("%s is not taken as remote", mount)
	}
	source, err := NewDirSource([]string{mount}, nil, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if got := source.Mechanism(); got != Polled {
		t.Fatalf("Mechanism() = %q for %s, want polled", got, mount)
	}
	source.Close()
	waitClosed(t, source, 5*time.Second)
}

// networkMount is a readable mount point of a 9p, NFS, SMB or FUSE filesystem.
func networkMount(t *testing.T) string {
	t.Helper()
	f, err := os.Open("/proc/self/mounts")
	if err != nil {
		t.Skip(err)
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		fields := strings.Fields(scan.Text())
		if len(fields) < 3 {
			continue
		}
		point, kind := strings.ReplaceAll(fields[1], `\040`, " "), fields[2]
		switch {
		case kind == "9p", kind == "nfs", kind == "nfs4", kind == "cifs", kind == "smb3", strings.HasPrefix(kind, "fuse."):
		default:
			continue
		}
		if _, err := os.ReadDir(point); err == nil {
			return point
		}
	}
	t.Skip("no readable network or FUSE mount")
	return ""
}
