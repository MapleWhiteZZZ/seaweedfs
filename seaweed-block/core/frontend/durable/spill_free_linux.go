//go:build linux

package durable

import "syscall"

// spillFree returns the free bytes available to an unprivileged writer on
// the filesystem holding dir (the COW side files).
func spillFree(dir string) func() (int64, error) {
	return func() (int64, error) {
		free, _, err := fileSystemSpace(dir)
		return free, err
	}
}

// fileSystemSpace is what spillFree tells, and the size of the filesystem.
func fileSystemSpace(dir string) (free, size int64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), int64(st.Blocks) * int64(st.Bsize), nil
}

// allocatedBytes is the space path's file holds on disk (0 if unknown).
func allocatedBytes(path string) int64 {
	var st syscall.Stat_t
	if syscall.Stat(path, &st) != nil {
		return 0
	}
	return st.Blocks * 512
}
