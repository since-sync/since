//go:build linux

package logfile

import "syscall"

// freeBytes is the space a normal user can still write on the disk that
// holds dir.
func freeBytes(dir string) (uint64, bool) {
	var st syscall.Statfs_t
	if syscall.Statfs(dir, &st) != nil {
		return 0, false
	}
	return uint64(st.Bavail) * uint64(st.Bsize), true
}
