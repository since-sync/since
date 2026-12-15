//go:build linux || darwin

package observe

import (
	"path/filepath"
	"syscall"
)

// diskSpace reports the space available to the process and the total size
// of the filesystem holding path. The field types of Statfs_t differ
// between Linux and macOS, so each is converted explicitly.
func diskSpace(path string) (free, total uint64, ok bool) {
	var st syscall.Statfs_t
	if syscall.Statfs(filepath.Dir(absPath(path)), &st) != nil {
		return 0, 0, false
	}
	bsize := uint64(st.Bsize)
	return uint64(st.Bavail) * bsize, uint64(st.Blocks) * bsize, true
}

func absPath(p string) string {
	if a, err := filepath.Abs(p); err == nil {
		return a
	}
	return p
}
