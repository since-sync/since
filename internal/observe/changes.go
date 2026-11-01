package observe

import (
	"sync"
	"time"
)

// Series of the since_changes feed, in the order an operator reads them:
// how far pulls may serve, whether the feed has caught up with the source
// and how stale it is if not, when the source last spoke, and whether this
// instance is the one writing. Lag is measured against the primary's WAL
// end, as its keepalives report it.
const (
	GaugeChangesAppliedThrough = "since_changes_applied_through"
	// GaugeChangesCaughtUp is 1 when, at the last keepalive, nothing was
	// in flight and every decoded transaction was applied.
	GaugeChangesCaughtUp = "since_changes_caught_up"
	// GaugeChangesFeedLag is 0 when caught up, else now minus the commit
	// time of the oldest transaction decoded and not yet applied (or the
	// start of a running rebuild).
	GaugeChangesFeedLag = "since_changes_feed_lag_seconds"
	// GaugeChangesLastKeepaliveAge is how long ago the primary last sent
	// a keepalive. It grows while the feed is down, when the other two
	// cannot tell.
	GaugeChangesLastKeepaliveAge = "since_changes_last_keepalive_age_seconds"
	// GaugeChangesOldestUnapplied is that oldest commit time in unix
	// seconds, 0 when there is none: a lag with an old commit time is a
	// slow feeder, a lag with a recent one a large transaction arriving.
	GaugeChangesOldestUnapplied = "since_changes_oldest_unapplied_commit_timestamp_seconds"
	GaugeChangesLeaseHeld       = "since_changes_lease_held"
	// CounterChangesFailedSessions counts feed sessions that ended in an
	// error while writing since_changes: reconnects, lost leases, and a
	// transaction that cannot be applied, which repeats.
	CounterChangesFailedSessions = "since_changes_failed_sessions_total"
	// GaugeChangesRebuildRunning is 1 while a rebuild of since_changes
	// runs; the lag gauge is then the age of its start.
	GaugeChangesRebuildRunning = "since_changes_rebuild_running"
	// CounterChangesRebuildRowsWritten counts entries rebuilds wrote,
	// over the life of the process: only rows that differed from the
	// source are written, so a rebuild of a healthy table adds nothing.
	CounterChangesRebuildRowsWritten = "since_changes_rebuild_rows_written_total"
	// GaugeChangesPurgeHorizon is the purge horizon: deleted entries at
	// or below this position may have been purged, and a cursor below it
	// is answered purged.
	GaugeChangesPurgeHorizon = "since_changes_purge_horizon"
	// CounterChangesPurged counts deleted entries purged, over the life
	// of the process.
	CounterChangesPurged = "since_changes_purged_total"
	// GaugeLocalJournalBehind is how many positions the local journal's
	// copy lags applied_through. While it is above zero, pull may read
	// those positions from the database instead of the copy.
	GaugeLocalJournalBehind = "since_local_journal_behind_positions"
)

// LocalProgress is what the local journal tells the gauge.
type LocalProgress interface {
	// Behind is how many positions the copy lags applied_through.
	Behind() int64
}

// TrackLocalJournal starts the local journal gauge, read at each scrape.
func (o *Observer) TrackLocalJournal(p LocalProgress) {
	if o == nil || p == nil {
		return
	}
	o.metrics.SetFunc(GaugeLocalJournalBehind, func() float64 { return float64(p.Behind()) })
}

// FeedProgress is what the feed tells the since_changes gauges. The
// Postgres feed implements it.
type FeedProgress interface {
	// CaughtUp reports whether, at the last keepalive, nothing was in
	// flight and everything decoded was applied.
	CaughtUp() bool
	// OldestUnapplied is the commit time of the oldest transaction decoded
	// and not yet applied, or the start of a running rebuild.
	OldestUnapplied() (time.Time, bool)
	// LastKeepalive is when the primary last sent a keepalive.
	LastKeepalive() time.Time
	// LastApplied is the commit time of the last applied transaction and
	// when it was applied.
	LastApplied() (commitAt, appliedAt time.Time)
}

// changesState is what the computed gauges read at each scrape.
type changesState struct {
	mu   sync.Mutex
	feed FeedProgress
	now  func() time.Time

	// rebuildStart and rebuildWritten are what the last ChangesRebuild
	// saw, so the counter takes only the growth of one rebuild and a new
	// rebuild (another start time) counts from zero.
	rebuildStart   time.Time
	rebuildWritten int64
}

// TrackChanges starts the since_changes series at zero. The feeder's
// store reports into them through ChangesApplied and ChangesLease, and
// the feed through ChangesFeed. It is called once, when the server writes
// since_changes at all, so a server that does not never shows the series.
func (o *Observer) TrackChanges() {
	if o == nil {
		return
	}
	st := &changesState{now: time.Now}
	o.changes = st
	o.metrics.Set(GaugeChangesAppliedThrough, 0)
	o.metrics.Set(GaugeChangesLeaseHeld, 0)
	o.metrics.Add(CounterChangesFailedSessions, 0)
	o.metrics.Set(GaugeChangesRebuildRunning, 0)
	o.metrics.Add(CounterChangesRebuildRowsWritten, 0)
	o.metrics.Set(GaugeChangesPurgeHorizon, 0)
	o.metrics.Add(CounterChangesPurged, 0)
	o.metrics.SetFunc(GaugeChangesCaughtUp, st.caughtUp)
	o.metrics.SetFunc(GaugeChangesFeedLag, st.lag)
	o.metrics.SetFunc(GaugeChangesLastKeepaliveAge, st.keepaliveAge)
	o.metrics.SetFunc(GaugeChangesOldestUnapplied, st.oldest)
}

// ChangesFeed connects the feed whose progress the gauges show.
func (o *Observer) ChangesFeed(p FeedProgress) {
	if o == nil || o.changes == nil {
		return
	}
	o.changes.mu.Lock()
	o.changes.feed = p
	o.changes.mu.Unlock()
}

func (s *changesState) progress() FeedProgress {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.feed
}

func (s *changesState) caughtUp() float64 {
	if p := s.progress(); p != nil && p.CaughtUp() {
		return 1
	}
	return 0
}

// lag is 0 when caught up; else the age of the oldest unapplied commit;
// else, between transactions and before the next keepalive, how far
// behind the last applied transaction was when it was applied. Before the
// feed reports anything it is 0, and the keepalive age tells why.
func (s *changesState) lag() float64 {
	p := s.progress()
	if p == nil || p.CaughtUp() {
		return 0
	}
	if at, ok := p.OldestUnapplied(); ok {
		return max(0, s.now().Sub(at).Seconds())
	}
	if commit, applied := p.LastApplied(); !applied.IsZero() {
		return max(0, applied.Sub(commit).Seconds())
	}
	return 0
}

func (s *changesState) keepaliveAge() float64 {
	p := s.progress()
	if p == nil {
		return 0
	}
	return max(0, s.now().Sub(p.LastKeepalive()).Seconds())
}

func (s *changesState) oldest() float64 {
	p := s.progress()
	if p == nil {
		return 0
	}
	if at, ok := p.OldestUnapplied(); ok {
		return float64(at.UnixNano()) / 1e9
	}
	return 0
}

// ChangesApplied records that pulls may now serve through position
// through.
func (o *Observer) ChangesApplied(through int64) {
	if o == nil || o.changes == nil {
		return
	}
	o.metrics.Set(GaugeChangesAppliedThrough, float64(through))
}

// ChangesLease records whether this instance holds the writer lease.
func (o *Observer) ChangesLease(held bool) {
	if o == nil || o.changes == nil {
		return
	}
	v := 0.0
	if held {
		v = 1
	}
	o.metrics.Set(GaugeChangesLeaseHeld, v)
}

// ChangesPurged records that housekeeping purged rows deleted entries and
// that the purge horizon is now horizon (a pass that purged nothing
// reports the horizon alone).
func (o *Observer) ChangesPurged(rows, horizon int64) {
	if o == nil || o.changes == nil {
		return
	}
	if rows > 0 {
		o.metrics.Add(CounterChangesPurged, float64(rows))
	}
	o.metrics.Set(GaugeChangesPurgeHorizon, float64(horizon))
}

// ChangesSessionFailed counts a feed session that ended in an error.
func (o *Observer) ChangesSessionFailed() {
	if o == nil || o.changes == nil {
		return
	}
	o.metrics.Inc(CounterChangesFailedSessions)
}

// ChangesRebuild reports the feed's rebuild: whether one runs, when it
// started and how many entries it has written so far (the figures of the
// latest rebuild, running or finished). It may be called as often as
// convenient: the counter takes only what was written since the last
// call, and a rebuild with a new start time counts from zero.
func (o *Observer) ChangesRebuild(running bool, startedAt time.Time, written int64) {
	if o == nil || o.changes == nil {
		return
	}
	v := 0.0
	if running {
		v = 1
	}
	o.metrics.Set(GaugeChangesRebuildRunning, v)
	s := o.changes
	s.mu.Lock()
	if !startedAt.Equal(s.rebuildStart) {
		s.rebuildStart, s.rebuildWritten = startedAt, 0
	}
	delta := written - s.rebuildWritten
	if delta > 0 {
		s.rebuildWritten = written
	}
	s.mu.Unlock()
	if delta > 0 {
		o.metrics.Add(CounterChangesRebuildRowsWritten, float64(delta))
	}
}
