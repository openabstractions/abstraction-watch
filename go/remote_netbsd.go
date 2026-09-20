package watch

import "golang.org/x/sys/unix"

// polledDir reports a folder on a remote or FUSE mount (WATCH-S2).
func polledDir(dir string) bool {
	var st unix.Statvfs_t
	if err := unix.Statvfs(dir, &st); err != nil {
		return false
	}
	return remoteMount(st.Flag&unix.MNT_LOCAL != 0, unix.ByteSliceToString(st.Fstypename[:]))
}
