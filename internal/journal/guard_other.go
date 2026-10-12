//go:build !linux

package journal

// Network filesystem detection is Linux-only; containers and servers run
// Linux. Elsewhere the check passes.
func networkFS(dir string) (string, bool) { return "", false }
