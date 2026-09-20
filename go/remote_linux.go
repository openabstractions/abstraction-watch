package watch

import "syscall"

// Filesystem magic numbers from statfs(2) whose contents other machines or
// processes change behind the kernel's back, where inotify misses changes.
const (
	nfsMagic  = 0x6969
	smbMagic  = 0x517B
	cifsMagic = 0xFF534D42
	smb2Magic = 0xFE534D42
	v9fsMagic = 0x01021997
	fuseMagic = 0x65735546
)

// polledDir reports a folder on NFS, SMB, 9p (WSL's /mnt drives) or FUSE
// (WATCH-S2).
func polledDir(dir string) bool {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return false
	}
	return remoteMagic(uint32(st.Type))
}

func remoteMagic(magic uint32) bool {
	switch magic {
	case nfsMagic, smbMagic, cifsMagic, smb2Magic, v9fsMagic, fuseMagic:
		return true
	}
	return false
}
