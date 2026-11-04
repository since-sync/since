package feedcore

import (
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes/rebuild"
)

// The feed's progress: behind from a BEGIN until its transaction is
// applied, caught up at a keepalive that finds nothing in flight, and no
// longer known to be caught up once the session ends.
func TestProgress(t *testing.T) {
	p := NewProgress()
	if p.CaughtUp() || p.LastKeepalive().IsZero() {
		t.Fatal("a new feed is not caught up, and its keepalive clock starts at once")
	}
	p.Keepalive(true)
	if !p.CaughtUp() {
		t.Fatal("an idle keepalive did not make the feed caught up")
	}
	at := time.Now().Add(-time.Minute)
	p.Began(at)
	if got, ok := p.OldestUnapplied(); p.CaughtUp() || !ok || !got.Equal(at) {
		t.Fatalf("after BEGIN: caught up %v, oldest %v %v", p.CaughtUp(), got, ok)
	}
	// A keepalive inside the transaction changes nothing.
	p.Keepalive(false)
	if p.CaughtUp() {
		t.Fatal("caught up inside a transaction")
	}
	p.Applied()
	if _, ok := p.OldestUnapplied(); ok || p.CaughtUp() {
		t.Fatal("applied: nothing unapplied, caught up only at the next keepalive")
	}
	if commit, _ := p.LastApplied(); !commit.Equal(at) {
		t.Fatalf("last applied commit %v", commit)
	}
	p.Keepalive(true)
	p.Down()
	if p.CaughtUp() {
		t.Fatal("still caught up after the session ended")
	}
	p.RebuildStarted(at)
	if got, ok := p.OldestUnapplied(); !ok || !got.Equal(at) {
		t.Fatalf("a running rebuild is the oldest unapplied: %v %v", got, ok)
	}
}

// While a rebuild runs, the progress reports it and its start is the
// oldest unapplied change; the written count only grows.
func TestRebuildProgress(t *testing.T) {
	p := NewProgress()
	if running, at, n := p.Rebuild(); running || !at.IsZero() || n != 0 {
		t.Fatalf("a new feed: %v %v %d", running, at, n)
	}
	start := time.Now().Add(-time.Minute)
	p.RebuildStarted(start)
	p.RebuildWrote(5)
	p.RebuildWrote(7)
	if running, at, n := p.Rebuild(); !running || !at.Equal(start) || n != 12 {
		t.Fatalf("running: %v %v %d", running, at, n)
	}
	if at, ok := p.OldestUnapplied(); !ok || !at.Equal(start) {
		t.Fatalf("oldest unapplied while rebuilding: %v %v", at, ok)
	}
	p.RebuildEnded(rebuild.Result{Reason: "r"})
	if running, _, n := p.Rebuild(); running || n != 12 {
		t.Fatalf("ended: %v %d", running, n)
	}
	if _, ok := p.OldestUnapplied(); ok {
		t.Fatal("nothing unapplied after the rebuild")
	}
	if p.LastRebuild().Reason != "r" {
		t.Fatal("the last rebuild is not recorded")
	}
}
