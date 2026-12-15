//go:build !linux && !darwin

package observe

// diskSpace is not known on this system, so the disk gauges are left out.
func diskSpace(string) (free, total uint64, ok bool) { return 0, 0, false }
