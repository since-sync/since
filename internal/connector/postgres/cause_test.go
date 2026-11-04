package postgres

import (
	"context"
	"log/slog"
	"strings"
	"testing"
)

// The generation a Postgres feed acquires says why in a stable `cause`
// attribute, as on MongoDB (feedcore.Cause*). The values here are
// restore_detected (the counter guard), token_lost (a replication slot
// that is gone, on the rebuild-needed line) and operator_rebuild.

func causeLog(r *changesRun) *syncBuffer {
	logs := &syncBuffer{}
	r.log = slog.New(slog.NewTextHandler(logs, nil))
	return logs
}

func linesWith(logs, cause, msg string) []string {
	var out []string
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, msg) && (strings.Contains(l, "cause="+cause+" ") || strings.HasSuffix(l, "cause="+cause)) {
			out = append(out, l)
		}
	}
	return out
}

func TestCauseRestoreDetected(t *testing.T) {
	r := newChangesRunWith(t, `"batchRows": 5000, "leaseSeconds": 4, "leaseRenewSeconds": 1`)
	logs := causeLog(r)
	r.start()
	r.settle()
	r.exec(`CREATE TABLE public.snapshot AS SELECT * FROM since.since_changes`)
	r.exec(`INSERT INTO shift_types VALUES (u(500), 42, 'After')`)
	r.waitFor("the write", func() bool { _, ok := r.entry("shift_types", uid(500)); return ok })
	r.exec(`DELETE FROM since.since_changes; INSERT INTO since.since_changes SELECT * FROM public.snapshot`)
	r.waitFor("a new generation after the restore", func() bool { return len(generations(t, r.pg)) == 2 })
	r.waitFor("the rebuild", func() bool { _, why, _ := r.feedState(); return why == "" && r.matchesSource() })
	got := linesWith(logs.String(), "restore_detected", "writer lease acquired")
	if len(got) != 1 || !strings.Contains(got[0], `"previous generation"=1`) || !strings.Contains(got[0], " generation=2 ") {
		t.Errorf("lease lines with cause=restore_detected: %q\n%s", got, logs.String())
	}
}

func TestCauseTokenLost(t *testing.T) {
	r := newChangesRun(t, 5000)
	logs := causeLog(r)
	r.start()
	r.settle()
	r.stop()
	r.exec(`SELECT pg_drop_replication_slot($1)`, r.slot)
	r.exec(`INSERT INTO shift_types VALUES (u(400), 42, 'Lost')`)
	r.start()
	got := linesWith(logs.String(), "token_lost", "since_changes needs a rebuild")
	if len(got) != 1 {
		t.Errorf("rebuild-needed lines with cause=token_lost: %q\n%s", got, logs.String())
	}
}

func TestCauseOperatorRebuild(t *testing.T) {
	r := newChangesRun(t, 5000)
	logs := causeLog(r)
	r.start()
	r.settle()
	r.stop()
	if _, err := r.feed.RebuildNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := linesWith(logs.String(), "operator_rebuild", "writer lease acquired")
	if len(got) != 1 || !strings.Contains(got[0], `"previous generation"=1`) || !strings.Contains(got[0], " generation=2 ") {
		t.Errorf("lease lines with cause=operator_rebuild: %q\n%s", got, logs.String())
	}
}

func TestCauseOperatorPurge(t *testing.T) {
	r := newChangesRun(t, 5000)
	logs := causeLog(r)
	r.start()
	r.settle()
	r.stop()
	// The fault wrapper does not purge; the real store does.
	r.feed.WriteChanges(r.pg, "feed-test")
	if _, err := r.feed.PurgeNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := linesWith(logs.String(), "operator_purge", "writer lease acquired")
	if len(got) != 1 || !strings.Contains(got[0], " generation=2 ") {
		t.Errorf("lease lines with cause=operator_purge: %q\n%s", got, logs.String())
	}
}
