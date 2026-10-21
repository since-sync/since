package observe

import (
	"strings"
	"testing"
	"time"
)

func TestChangesGaugesAbsentUntilTracked(t *testing.T) {
	o := New(quiet(), nil)
	o.ChangesApplied(5, time.Now())
	o.ChangesLease(true)
	if strings.Contains(o.Metrics().Render(), "since_changes_") {
		t.Errorf("an untracked observer rendered the since_changes series:\n%s", o.Metrics().Render())
	}
	var nilObs *Observer
	nilObs.TrackChanges()
	nilObs.ChangesApplied(1, time.Now())
	nilObs.ChangesLease(true)
}

func TestChangesGauges(t *testing.T) {
	o := New(quiet(), nil)
	o.TrackChanges()
	now := time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)
	o.changes.now = func() time.Time { return now }
	m := o.Metrics()

	// Nothing applied yet: zero everywhere, and the series exist.
	out := m.Render()
	for _, want := range []string{
		"# TYPE since_changes_applied_through gauge\nsince_changes_applied_through 0\n",
		"# TYPE since_changes_feed_lag_seconds gauge\nsince_changes_feed_lag_seconds 0\n",
		"# TYPE since_changes_lease_held gauge\nsince_changes_lease_held 0\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}

	o.ChangesLease(true)
	o.ChangesApplied(42, now.Add(-7*time.Second))
	if m.Value(GaugeChangesLeaseHeld) != 1 || m.Value(GaugeChangesAppliedThrough) != 42 || m.Value(GaugeChangesFeedLag) != 7 {
		t.Errorf("after a transaction: lease %v applied %v lag %v", m.Value(GaugeChangesLeaseHeld), m.Value(GaugeChangesAppliedThrough), m.Value(GaugeChangesFeedLag))
	}
	if !strings.Contains(m.Render(), "since_changes_feed_lag_seconds 7\n") {
		t.Errorf("render lacks the computed lag:\n%s", m.Render())
	}

	// The lag grows with the clock, and a move without an entry keeps the
	// last known commit time instead of resetting it.
	now = now.Add(3 * time.Second)
	o.ChangesApplied(43, time.Time{})
	if m.Value(GaugeChangesAppliedThrough) != 43 || m.Value(GaugeChangesFeedLag) != 10 {
		t.Errorf("after an empty move: applied %v lag %v", m.Value(GaugeChangesAppliedThrough), m.Value(GaugeChangesFeedLag))
	}

	// An older commit time never moves the lag back.
	o.ChangesApplied(44, now.Add(-time.Hour))
	if m.Value(GaugeChangesFeedLag) != 10 {
		t.Errorf("an older commit time changed the lag to %v", m.Value(GaugeChangesFeedLag))
	}

	o.ChangesLease(false)
	if m.Value(GaugeChangesLeaseHeld) != 0 {
		t.Error("lease_held did not drop")
	}
}
