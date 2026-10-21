package observe

import (
	"sync"
	"time"
)

// Gauges of the since_changes feed, in the order an operator reads them:
// how far pulls may serve, how stale that is, and whether this instance is
// the one writing.
const (
	GaugeChangesAppliedThrough = "since_changes_applied_through"
	GaugeChangesFeedLag        = "since_changes_feed_lag_seconds"
	GaugeChangesLeaseHeld      = "since_changes_lease_held"
)

// changesState is what the feed lag is computed from at each scrape.
type changesState struct {
	mu sync.Mutex
	// lastCommit is the source commit time of the newest transaction
	// applied; zero until one has been.
	lastCommit time.Time
	now        func() time.Time
}

// TrackChanges starts the since_changes gauges at zero. The feeder's
// store reports into them through ChangesApplied and ChangesLease. It is
// called once, when the server writes since_changes at all, so a server
// that does not never shows the series.
func (o *Observer) TrackChanges() {
	if o == nil {
		return
	}
	st := &changesState{now: time.Now}
	o.changes = st
	o.metrics.Set(GaugeChangesAppliedThrough, 0)
	o.metrics.Set(GaugeChangesLeaseHeld, 0)
	o.metrics.SetFunc(GaugeChangesFeedLag, st.lag)
}

// lag is the age of the newest applied source transaction, 0 before there
// is one.
func (s *changesState) lag() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastCommit.IsZero() {
		return 0
	}
	return max(0, s.now().Sub(s.lastCommit).Seconds())
}

// ChangesApplied records that pulls may now serve through position
// through. commitAt is the source commit time of the newest transaction
// that moved it, or the zero time when the move carried no entry (the lag
// then keeps counting from the last known commit).
func (o *Observer) ChangesApplied(through int64, commitAt time.Time) {
	if o == nil || o.changes == nil {
		return
	}
	o.metrics.Set(GaugeChangesAppliedThrough, float64(through))
	if commitAt.IsZero() {
		return
	}
	o.changes.mu.Lock()
	if commitAt.After(o.changes.lastCommit) {
		o.changes.lastCommit = commitAt
	}
	o.changes.mu.Unlock()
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
