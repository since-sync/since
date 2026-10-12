//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package journal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

func enforcesModes() bool { return true }

// lockDir takes an exclusive lock on <dir>/since.lock and holds it until
// the returned func is called or the process exits. While another server
// holds it, it waits, logging every 30 seconds, so a rolling update hands
// the journal over instead of running two writers.
func lockDir(ctx context.Context, dir string, wait time.Duration, log *slog.Logger) (func(), error) {
	path := filepath.Join(dir, "since.lock")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("journal lock %s: %w", path, err)
	}
	deadline := time.Time{}
	if wait > 0 {
		deadline = time.Now().Add(wait)
	}
	lastLog := time.Time{}
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() {
				syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
				f.Close()
			}, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			f.Close()
			return nil, fmt.Errorf("journal lock %s: %w", path, err)
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			f.Close()
			return nil, fmt.Errorf("journal %s is in use by another since server; one journal has one writer", dir)
		}
		if time.Since(lastLog) > 30*time.Second {
			log.Warn("journal is in use by another since server; waiting for it to stop", "dir", dir)
			lastLog = time.Now()
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// sameDevice reports whether a and b are on the same filesystem device.
func sameDevice(a, b string) bool {
	var sa, sb syscall.Stat_t
	if syscall.Stat(a, &sa) != nil || syscall.Stat(b, &sb) != nil {
		return false
	}
	return sa.Dev == sb.Dev
}
