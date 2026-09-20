//go:build darwin || freebsd || netbsd || openbsd || dragonfly

package watch

import "strings"

// remoteMount reports a mount the kernel does not mark local (NFS, SMB, AFP)
// or a FUSE mount (WATCH-S2).
func remoteMount(local bool, fstype string) bool {
	if !local {
		return true
	}
	fstype = strings.ToLower(fstype)
	return strings.HasPrefix(fstype, "fuse") || strings.Contains(fstype, "fuse")
}
