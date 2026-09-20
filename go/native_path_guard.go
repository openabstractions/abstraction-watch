package watch

import (
	"errors"
	"path/filepath"
)

// NewNativePathGuard watches each component of canonical local directory
// paths. It ends on namespace or access changes to a covered component and
// carries no content changes. It never uses the polling fallback.
func NewNativePathGuard(roots []string) (*DirSource, error) {
	seen := map[string]bool{}
	var dirs []string
	for _, root := range roots {
		root = filepath.Clean(root)
		if !filepath.IsAbs(root) || filepath.VolumeName(root) != "" && filepath.Dir(root) == root {
			return nil, errors.New("no native path guard for this root")
		}
		for dir := root; !seen[dir]; dir = filepath.Dir(dir) {
			if polledDir(dir) {
				return nil, errors.New("no native path guard for a polled folder")
			}
			seen[dir] = true
			dirs = append(dirs, dir)
		}
	}
	if len(dirs) == 0 {
		return nil, errors.New("no guarded directory")
	}
	events, stop, cause, err := nativePathGuard(dirs)
	if err != nil {
		return nil, err
	}
	return settled(events, stop, cause, Native, DefaultEvery), nil
}
