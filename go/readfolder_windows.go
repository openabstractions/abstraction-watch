package watch

import (
	"os"
	"slices"
	"strings"

	"golang.org/x/sys/windows"
)

// readFolder lists a folder through a handle that shares delete. A share's
// client keeps a closed folder handle open on the server for a while, and
// os.ReadDir's handle would refuse a rename or deletion of the folder on that
// machine until then.
func readFolder(dir string) ([]os.DirEntry, error) {
	name, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(name, windows.FILE_LIST_DIRECTORY,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: dir, Err: err}
	}
	f := os.NewFile(uintptr(h), dir)
	defer f.Close()
	entries, err := f.ReadDir(-1)
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return entries, err
}
