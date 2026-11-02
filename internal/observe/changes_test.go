package observe

import (
	"strings"
	"testing"
	"time"
)

func TestChangesGaugesAbsentUntilTracked(t *testing.T) {
	o := New(quiet(), nil)
	o.ChangesApplied(5)
	o.ChangesLease(true)
	o.ChangesSessionFailed()
	o.ChangesFeed(&fakeProgress{})
	if strings.Contains(o.Metrics().Render(), "since_changes_") {
		t.Errorf("an untracked observer rendered the since_changes series:\n%s", o.Metrics().Render())
	}
	var nilObs *Observer
	nilObs.TrackChanges()
	nilObs.ChangesApplied(1)
	nilObs.ChangesLease(true)
	nilObs.ChangesSessionFailed()
	nilObs.ChangesFeed(nil)
	nilObs.ChangesRebuild(true, time.Now(), 1)
	nilObs.ChangesPurged(1, 1)
	o.ChangesRebuild(true, time.Now(), 1)
	o.ChangesPurged(1, 1)
	if strings.Contains(o.Metrics().Render(), "since_changes_") {
		t.Errorf("an untracked observer rendered the rebuild series")
	}
}

// fakeProgress is a feed's progress set by hand.
type fakeProgress struct {
	caughtUp             bool
	oldest               time.Time
	keepalive            time.Time
	appliedCommit, appAt time.Time
}

func (f *fakeProgress) CaughtUp() bool { return f.caughtUp }
func (f *fakeProgress) OldestUnapplied() (time.Time, bool) {
	return f.oldest, !f.oldest.IsZero()
}
func (f *fakeProgress) LastKeepalive() time.Time            { return f.keepalive }
func (f *fakeProgress) LastApplied() (time.Time, time.Time) { return f.appliedCommit, f.appAt }

func TestChangesGauges(t *testing.T) {
	o := New(quiet(), nil)
	o.TrackChanges()
	now := time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)
	o.changes.now = func() time.Time { return now }
	m := o.Metrics()

	// No feed yet: zero everywhere, and the series exist.
	out := m.Render()
	for _, want := range []string{
		"# TYPE since_changes_applied_through gauge\nsince_changes_applied_through 0\n",
		"# TYPE since_changes_caught_up gauge\nsince_changes_caught_up 0\n",
		"# TYPE since_changes_feed_lag_seconds gauge\nsince_changes_feed_lag_seconds 0\n",
		"# TYPE since_changes_last_keepalive_age_seconds gauge\nsince_changes_last_keepalive_age_seconds 0\n",
		"# TYPE since_changes_oldest_unapplied_commit_timestamp_seconds gauge\nsince_changes_oldest_unapplied_commit_timestamp_seconds 0\n",
		"# TYPE since_changes_lease_held gauge\nsince_changes_lease_held 0\n",
		"# TYPE since_changes_failed_sessions_total counter\nsince_changes_failed_sessions_total 0\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}

	p := &fakeProgress{caughtUp: true, keepalive: now.Add(-2 * time.Second)}
	o.ChangesFeed(p)
	o.ChangesLease(true)
	o.ChangesApplied(42)
	// Caught up: no lag, however old the last commit is (an idle
	// database does not make the feed look behind).
	p.appliedCommit, p.appAt = now.Add(-time.Hour), now.Add(-time.Hour)
	if m.Value(GaugeChangesCaughtUp) != 1 || m.Value(GaugeChangesFeedLag) != 0 || m.Value(GaugeChangesLastKeepaliveAge) != 2 ||
		m.Value(GaugeChangesAppliedThrough) != 42 || m.Value(GaugeChangesLeaseHeld) != 1 {
		t.Errorf("caught up: %s", m.Render())
	}

	// A transaction decoded and not applied: the lag is its age, and its
	// commit time is shown.
	p.caughtUp, p.oldest = false, now.Add(-7*time.Second)
	if m.Value(GaugeChangesCaughtUp) != 0 || m.Value(GaugeChangesFeedLag) != 7 || m.Value(GaugeChangesOldestUnapplied) != float64(now.Add(-7*time.Second).Unix()) {
		t.Errorf("behind: %s", m.Render())
	}
	now = now.Add(3 * time.Second)
	if m.Value(GaugeChangesFeedLag) != 10 || m.Value(GaugeChangesLastKeepaliveAge) != 5 {
		t.Errorf("the lag and the keepalive age grow with the clock: %s", m.Render())
	}

	// Applied, no keepalive yet: the lag the last transaction had.
	p.oldest = time.Time{}
	p.appliedCommit, p.appAt = now.Add(-4*time.Second), now.Add(-time.Second)
	if m.Value(GaugeChangesFeedLag) != 3 || m.Value(GaugeChangesOldestUnapplied) != 0 {
		t.Errorf("between transactions: %s", m.Render())
	}

	o.ChangesSessionFailed()
	o.ChangesSessionFailed()
	if m.Value(CounterChangesFailedSessions) != 2 {
		t.Errorf("failed sessions = %v", m.Value(CounterChangesFailedSessions))
	}
	o.ChangesLease(false)
	if m.Value(GaugeChangesLeaseHeld) != 0 {
		t.Error("lease_held did not drop")
	}
}

func TestChangesRebuildSeries(t *testing.T) {
	o := New(quiet(), nil)
	o.TrackChanges()
	m := o.Metrics()
	out := m.Render()
	for _, want := range []string{
		"# TYPE since_changes_rebuild_running gauge\nsince_changes_rebuild_running 0\n",
		"# TYPE since_changes_rebuild_rows_written_total counter\nsince_changes_rebuild_rows_written_total 0\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}

	t0 := time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)
	o.ChangesRebuild(true, t0, 0)
	o.ChangesRebuild(true, t0, 40)
	o.ChangesRebuild(true, t0, 40) // polled again, nothing new
	o.ChangesRebuild(true, t0, 100)
	if m.Value(GaugeChangesRebuildRunning) != 1 || m.Value(CounterChangesRebuildRowsWritten) != 100 {
		t.Errorf("running: %s", m.Render())
	}
	o.ChangesRebuild(false, t0, 100)
	if m.Value(GaugeChangesRebuildRunning) != 0 || m.Value(CounterChangesRebuildRowsWritten) != 100 {
		t.Errorf("finished: %s", m.Render())
	}

	// A second rebuild counts from zero and the counter never goes back.
	t1 := t0.Add(time.Hour)
	o.ChangesRebuild(true, t1, 7)
	o.ChangesRebuild(false, t1, 9)
	if m.Value(GaugeChangesRebuildRunning) != 0 || m.Value(CounterChangesRebuildRowsWritten) != 109 {
		t.Errorf("second rebuild: %s", m.Render())
	}
}

// While a rebuild runs the feed reports its start as the oldest
// unapplied time and is not caught up, so the lag gauge is the age of the
// rebuild.
func TestChangesLagDuringRebuild(t *testing.T) {
	o := New(quiet(), nil)
	o.TrackChanges()
	now := time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)
	o.changes.now = func() time.Time { return now }
	p := &fakeProgress{oldest: now.Add(-90 * time.Second), keepalive: now}
	o.ChangesFeed(p)
	m := o.Metrics()
	if m.Value(GaugeChangesCaughtUp) != 0 || m.Value(GaugeChangesFeedLag) != 90 {
		t.Errorf("rebuilding: %s", m.Render())
	}
	now = now.Add(30 * time.Second)
	if m.Value(GaugeChangesFeedLag) != 120 {
		t.Errorf("lag grows with the rebuild: %s", m.Render())
	}
}

func TestChangesPurgeSeries(t *testing.T) {
	o := New(quiet(), nil)
	o.TrackChanges()
	m := o.Metrics()
	if m.Value(GaugeChangesPurgeHorizon) != 0 || m.Value(CounterChangesPurged) != 0 {
		t.Fatalf("purge series do not start at zero:\n%s", m.Render())
	}
	o.ChangesPurged(5000, 5000)
	o.ChangesPurged(300, 5300)
	o.ChangesPurged(0, 5300) // a pass that purged nothing reports the horizon alone
	if m.Value(GaugeChangesPurgeHorizon) != 5300 || m.Value(CounterChangesPurged) != 5300 {
		t.Errorf("horizon %v, purged %v, want 5300 and 5300", m.Value(GaugeChangesPurgeHorizon), m.Value(CounterChangesPurged))
	}
	for _, want := range []string{"since_changes_purge_horizon 5300", "since_changes_purged_total 5300"} {
		if !strings.Contains(m.Render(), want) {
			t.Errorf("missing %q in\n%s", want, m.Render())
		}
	}
}
