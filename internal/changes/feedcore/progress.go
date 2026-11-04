package feedcore

import (
	"sync"
	"time"

	"github.com/since-sync/since/internal/changes/rebuild"
)

// Progress is how far the feed is behind the source, for the gauges. The
// feed loop writes it and scrapes read it, so it is locked. On Postgres
// everything is measured against the primary's WAL end as its keepalives
// report it.
type Progress struct {
	mu sync.Mutex
	// caughtUp: at the last keepalive no transaction was in flight and
	// every one decoded before it was applied.
	caughtUp bool
	// keepaliveAt is when the last keepalive arrived; the start of the
	// feed until one has.
	keepaliveAt time.Time
	// pending is the commit time of the transaction decoded and not yet
	// applied, zero when there is none. pgoutput sends a transaction at
	// its commit, so there is at most one, and its BEGIN carries the
	// commit time.
	pending time.Time
	// appliedCommit and appliedAt are the commit time of the last applied
	// transaction and when it was applied.
	appliedCommit, appliedAt time.Time
	// rebuildFrom is when the running rebuild started, zero when none
	// runs.
	rebuildFrom time.Time
	// rebuildWritten counts the entries the rebuilds of this process
	// wrote.
	rebuildWritten int64
	// lastRebuild is what the last rebuild of this process did.
	lastRebuild rebuild.Result
}

// NewProgress returns the progress of a feed that starts now.
func NewProgress() *Progress { return &Progress{keepaliveAt: time.Now()} }

// RebuildStarted records that a rebuild started at.
func (p *Progress) RebuildStarted(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rebuildFrom = at
}

// RebuildEnded records that the running rebuild ended, finished or not,
// and what it did.
func (p *Progress) RebuildEnded(res rebuild.Result) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rebuildFrom = time.Time{}
	p.lastRebuild = res
}

// RebuildWrote adds the entries a rebuild batch wrote.
func (p *Progress) RebuildWrote(n int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rebuildWritten += n
}

// Began records a decoded BEGIN: the feed is behind until it is applied.
func (p *Progress) Began(commitAt time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.caughtUp = false
	p.pending = commitAt
}

// Applied records that the pending transaction is applied.
func (p *Progress) Applied() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.pending.IsZero() {
		p.appliedCommit, p.appliedAt = p.pending, time.Now()
	}
	p.pending = time.Time{}
}

// Keepalive records a keepalive; idle is true when nothing was in flight.
func (p *Progress) Keepalive(idle bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keepaliveAt = time.Now()
	p.caughtUp = idle && p.pending.IsZero()
}

// Down records that the feed stopped streaming: it is no longer known to
// be caught up, and what was pending stays pending.
func (p *Progress) Down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.caughtUp = false
}

// CaughtUp reports whether the feed was caught up at the last keepalive:
// nothing in flight and everything decoded applied.
func (p *Progress) CaughtUp() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.caughtUp
}

// OldestUnapplied is the commit time of the oldest source transaction the
// feed has decoded and not yet applied, or the start of the rebuild while
// one runs. ok is false when there is none.
func (p *Progress) OldestUnapplied() (at time.Time, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.rebuildFrom.IsZero() {
		return p.rebuildFrom, true
	}
	return p.pending, !p.pending.IsZero()
}

// LastKeepalive is when the last keepalive arrived (the start of the feed
// until one has).
func (p *Progress) LastKeepalive() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.keepaliveAt
}

// LastApplied is the commit time of the last applied source transaction
// and when it was applied (both zero before one is).
func (p *Progress) LastApplied() (commitAt, appliedAt time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.appliedCommit, p.appliedAt
}

// Rebuild reports the rebuild of since_changes: running is true while one
// runs, startedAt is when it started (zero when none runs), and written
// counts the entries every rebuild of this process has written, so it
// only grows.
func (p *Progress) Rebuild() (running bool, startedAt time.Time, written int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.rebuildFrom.IsZero(), p.rebuildFrom, p.rebuildWritten
}

// LastRebuild is what the last rebuild of this process did.
func (p *Progress) LastRebuild() rebuild.Result {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastRebuild
}
