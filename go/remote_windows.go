package watch

import (
	"path/filepath"
	"strings"

	"golang.org/x/sys/windows"
)

// polledDir reports a folder on a network share (WATCH-S2): a UNC path such as
// \\server\share or \\wsl$\distro, a drive Windows reports as remote, or a
// local path whose final path leads into a share through a link.
func polledDir(dir string) bool {
	path, err := filepath.Abs(dir)
	if err != nil {
		path = dir
	}
	if uncPath(path) {
		return true
	}
	if drive := driveOf(path); drive != "" {
		root, err := windows.UTF16PtrFromString(drive + `\`)
		if err == nil && windows.GetDriveType(root) == windows.DRIVE_REMOTE {
			return true
		}
	}
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return false
	}
	h, err := windows.CreateFile(name, 0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return false
	}
	defer windows.CloseHandle(h)
	final, err := finalPath(h)
	return err == nil && uncPath(final)
}

// uncPath reports a path that names a share: \\server\share, \\?\UNC\ or
// \\.\UNC\. A device path such as \\?\C:\ or \\.\pipe\ names no share.
func uncPath(path string) bool {
	path = strings.ReplaceAll(path, "/", `\`)
	upper := strings.ToUpper(path)
	switch {
	case strings.HasPrefix(upper, `\\?\UNC\`), strings.HasPrefix(upper, `\\.\UNC\`):
		return true
	case strings.HasPrefix(path, `\\?\`), strings.HasPrefix(path, `\\.\`):
		return false
	}
	return strings.HasPrefix(path, `\\`)
}

// driveOf is the drive letter a path is on, as "C:", or "" for none.
func driveOf(path string) string {
	path = strings.ReplaceAll(path, "/", `\`)
	if strings.HasPrefix(path, `\\?\`) || strings.HasPrefix(path, `\\.\`) {
		path = path[4:]
	}
	if len(path) >= 2 && path[1] == ':' {
		return strings.ToUpper(path[:2])
	}
	return ""
}
