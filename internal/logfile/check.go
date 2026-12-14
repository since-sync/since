package logfile

import (
	"fmt"
	"os"
	"path/filepath"
)

// Check looks at the place a log file would go, for check-config. It
// returns an error when the file could not be written there (the directory
// is missing and cannot be created, or the running user cannot write in it)
// and a warning when the rotated files could fill the disk. It changes
// nothing: a missing directory is judged by its nearest existing parent.
func Check(path string, maxBytes int64, maxFiles int) (warnings []string, err error) {
	abs, aerr := filepath.Abs(path)
	if aerr != nil {
		return nil, aerr
	}
	if st, err := os.Stat(abs); err == nil {
		if st.IsDir() {
			return nil, fmt.Errorf("log.file %s is a directory; name a file in it", path)
		}
		f, err := os.OpenFile(abs, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return nil, fmt.Errorf("log.file %s exists but cannot be written by the running user: %v", path, err)
		}
		f.Close()
	}

	dir := filepath.Dir(abs)
	existing := dir
	for {
		st, err := os.Stat(existing)
		if err == nil {
			if !st.IsDir() {
				return nil, fmt.Errorf("log directory %s: %s exists and is not a directory", dir, existing)
			}
			break
		}
		parent := filepath.Dir(existing)
		if parent == existing {
			return nil, fmt.Errorf("log directory %s does not exist and cannot be created: %v", dir, err)
		}
		existing = parent
	}
	// Creating a scratch file is the honest test of "writable by this
	// user": it covers permissions, read-only mounts and full inode tables.
	probe, err := os.CreateTemp(existing, ".since-log-check-*")
	if err != nil {
		if existing == dir {
			return nil, fmt.Errorf("log directory %s is not writable by the running user: %v", dir, err)
		}
		return nil, fmt.Errorf("log directory %s does not exist and cannot be created (%s is not writable by the running user): %v", dir, existing, err)
	}
	probe.Close()
	os.Remove(probe.Name())

	worst := uint64(maxBytes) * uint64(maxFiles+1)
	if free, ok := freeBytes(existing); ok && worst > free {
		warnings = append(warnings, fmt.Sprintf(
			"log.maxSizeMB times (log.maxFiles plus one) is up to %d MB of logs, but the disk holding %s has %d MB free; lower them or the log can fill the disk",
			worst>>20, dir, free>>20))
	}
	return warnings, nil
}
