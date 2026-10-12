//go:build !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package journal

import (
	"context"
	"log/slog"
	"time"
)

// Platforms without Unix modes and flock (Windows) skip to enforce and no flock; the journal relies on
// both and rely on SQLite's own locking. They are development platforms,
// not a deployment target.
func enforcesModes() bool { return false }

func lockDir(ctx context.Context, dir string, wait time.Duration, log *slog.Logger) (func(), error) {
	return func() {}, nil
}

func sameDevice(a, b string) bool { return false }
