//go:build linux || darwin

package journal

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)) }

func TestPrepareCreatesPrivateFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "since.db")
	g, err := Prepare(context.Background(), path, GuardOptions{Log: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Release()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("journal mode = %04o, want 0600", perm)
	}
	dir, _ := os.Stat(filepath.Dir(path))
	if perm := dir.Mode().Perm(); perm&0o077 != 0 {
		t.Errorf("journal directory mode = %04o, want no group or other access", perm)
	}

	// SQLite's own files inherit the database file's mode.
	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Append(context.Background(), []Entry{{Table: "t", Key: "1", Op: Insert, Version: "h:1"}}, Position{Connector: "test", Pos: "0"}); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		info, err := os.Stat(path + suffix)
		if err != nil {
			t.Fatalf("%s should exist while the journal is open: %v", suffix, err)
		}
		if info.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s mode = %04o", suffix, info.Mode().Perm())
		}
	}
}

func TestPrepareRefusesReadableJournal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "since.db")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Prepare(context.Background(), path, GuardOptions{Log: quietLog()})
	if err == nil || !strings.Contains(err.Error(), "mode 0644") || !strings.Contains(err.Error(), "chmod 600") {
		t.Fatalf("a world-readable journal must be refused with the fix, got %v", err)
	}
	// After the fix it opens, and the lock was released on the refusal.
	os.Chmod(path, 0o600)
	g, err := Prepare(context.Background(), path, GuardOptions{Log: quietLog(), LockWait: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	g.Release()
}

func TestPrepareMovesDamagedJournalAside(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "since.db")
	// A real journal with an entry, then its header overwritten.
	g, err := Prepare(context.Background(), path, GuardOptions{Log: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	g.Release()
	f, _ := os.OpenFile(path, os.O_WRONLY, 0)
	f.WriteAt(bytes.Repeat([]byte{0xAB}, 4096), 0)
	f.Close()

	var buf bytes.Buffer
	g, err = Prepare(context.Background(), path, GuardOptions{Log: slog.New(slog.NewTextHandler(&buf, nil))})
	if err != nil {
		t.Fatalf("a damaged journal is replaced, not fatal: %v", err)
	}
	defer g.Release()
	if !strings.Contains(buf.String(), "moved aside") {
		t.Errorf("the replacement must be logged loudly: %s", buf.String())
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "since.db.corrupt-*"))
	if len(matches) == 0 {
		t.Error("the damaged file should be kept for inspection")
	}
	if info, _ := os.Stat(path); info.Size() != 0 {
		t.Error("a fresh, empty journal should take its place")
	}
	s, err = OpenSQLite(path)
	if err != nil {
		t.Fatalf("the fresh journal must open: %v", err)
	}
	s.Close()
}

func TestPrepareOneWriterPerJournal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "since.db")
	first, err := Prepare(context.Background(), path, GuardOptions{Log: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	_, err = Prepare(context.Background(), path, GuardOptions{Log: quietLog(), LockWait: 300 * time.Millisecond})
	if err == nil || !strings.Contains(err.Error(), "in use by another since server") {
		t.Fatalf("a second server must not share the journal: %v", err)
	}

	// A rolling update: the new server waits and takes over when the old
	// one stops.
	done := make(chan error, 1)
	go func() {
		g, err := Prepare(context.Background(), path, GuardOptions{Log: quietLog()})
		if g != nil {
			g.Release()
		}
		done <- err
	}()
	time.Sleep(400 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("the new server took the journal while the old one held it: %v", err)
	default:
	}
	first.Release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("handover: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the waiting server did not take the journal after release")
	}
}

func TestPrepareWaitStopsWithContext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "since.db")
	first, err := Prepare(context.Background(), path, GuardOptions{Log: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := Prepare(ctx, path, GuardOptions{Log: quietLog()}); err == nil {
		t.Fatal("shutdown during the wait must end it")
	}
}
