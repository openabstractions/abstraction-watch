//go:build !windows

package watch

import "os"

// readFolder lists a folder.
func readFolder(dir string) ([]os.DirEntry, error) { return os.ReadDir(dir) }
