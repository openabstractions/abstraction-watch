//go:build !windows && !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package watch

// polledDir reports every folder: this platform has no directory
// notification, so a DirSource asks (WATCH-S2).
func polledDir(string) bool { return true }
