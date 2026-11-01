package postgres

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// waitApplied waits until applied_through is at least pos.
func (e *e2e) waitApplied(pos int64) {
	e.t.Helper()
	for i := 0; i < 600; i++ {
		if n, err := e.pg.AppliedThrough(context.Background()); err == nil && n >= pos {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	e.t.Fatalf("applied_through never reached %d", pos)
}

// The boundary of a real purge, over HTTP, with the feed running: deleted
// entries are removed and the horizon moves, a pull cursor one below the
// horizon answers 409 purged, one at the horizon and one above it pull on,
// and a first sync (no cursor) still completes.
func TestE2EPurgeBoundary(t *testing.T) {
	e := newE2E(t)
	ctx := context.Background()
	tok := e.token("tenant_id:42", "site_id:7")
	good := e.steady(tok)
	c, err := changes.DecodeCursor(good)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := e.reader.db.Exec(`DELETE FROM shift_types WHERE id IN (u(1), u(2))`); err != nil {
		t.Fatal(err)
	}
	e.settle()
	// They were deleted long ago.
	if _, err := e.su.Exec(`UPDATE since.since_changes SET changed_at = now() - interval '200 days' WHERE deleted AND source_table <> '~since'`); err != nil {
		t.Fatal(err)
	}
	var aged int
	e.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE deleted AND source_table = 'shift_types'`).Scan(&aged)
	if aged != 2 {
		t.Fatalf("%d deleted shift_types entries, want 2", aged)
	}
	// Changes after the purged ones, still to come to a device at the
	// horizon.
	if _, err := e.reader.db.Exec(`INSERT INTO shift_types VALUES (u(10), 42, 'Late'), (u(11), 42, 'Later')`); err != nil {
		t.Fatal(err)
	}
	e.settle()

	res, err := changes.RunPurge(ctx, e.pg, "e2e", purgeOpts(1), nil, nil)
	if err != nil || res.Rows < 2 {
		t.Fatalf("purge = %+v %v", res, err)
	}
	horizon, _ := e.pg.PurgeHorizon(ctx)
	if horizon <= c.Pos || horizon != res.Horizon {
		t.Fatalf("horizon = %d (result %d), cursor position %d", horizon, res.Horizon, c.Pos)
	}
	if n := entryCount(t, e.su, `deleted AND source_table = 'shift_types'`); n != 0 {
		t.Errorf("%d deleted shift_types entries after the purge", n)
	}

	at := func(pos int64) string {
		x := c
		x.Pos = pos
		return changes.EncodeCursor(x)
	}
	for _, path := range []string{"/sync/pull?cursor=", "/sync/check?cursor="} {
		code, body := e.do("GET", path+url.QueryEscape(at(horizon-1)), tok, nil)
		if code != 409 || body["reason"] != changes.ReasonPurged {
			t.Errorf("%s at horizon-1: %d %v, want 409 purged", path, code, body)
		}
		for _, pos := range []int64{horizon, horizon + 1} {
			if code, body := e.do("GET", path+url.QueryEscape(at(pos)), tok, nil); code != 200 {
				t.Errorf("%s at %d (horizon %d): %d %v, want 200", path, pos, horizon, code, body)
			}
		}
	}
	// From the horizon a device still receives the later changes.
	e.waitFor(tok, at(horizon), "upsert", uid(10), uid(11))

	// The feed carries on after the purge.
	if _, err := e.reader.db.Exec(`INSERT INTO shift_types VALUES (u(12), 42, 'After')`); err != nil {
		t.Fatal(err)
	}
	e.waitFor(tok, at(horizon), "upsert", uid(12))

	// A device that starts from nothing completes its first sync, and
	// the cursor it ends on is vouched for.
	fresh := e.steady(tok)
	if code, _ := e.do("GET", "/sync/pull?cursor="+url.QueryEscape(fresh), tok, nil); code != 200 {
		t.Errorf("pull from the end of a first sync after a purge: %d", code)
	}
}

// The lease holder purges by itself: a pass runs when its session starts,
// reports the horizon and the count to the metrics, and leaves live
// entries and the bookkeeping alone.
func TestE2EFeedPurgesOnItsOwn(t *testing.T) {
	dbc, su := changesDatabase(t)
	// Old deleted entries of a table nobody syncs any more, and one live
	// entry of it (kept under removedTables: keep), below the counter.
	if _, err := su.Exec(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, changed_at, deleted)
		SELECT 'gone', 'd' || g, 'tenant_id:9', 'h:aa', 1, g, g, now() - interval '100 days', true FROM generate_series(1, 1200) g;
		INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, changed_at, deleted)
		VALUES ('gone', 'live', 'tenant_id:9', 'h:aa', 1, 1201, 1201, now() - interval '100 days', false);
		UPDATE since.since_changes SET data = '{"n": 1201}' WHERE source_table = '~since' AND doc_id IN ('position', 'applied_through')`); err != nil {
		t.Fatal(err)
	}
	e := newE2EOn(t, dbc, su, pushCfg)
	for i := 0; i < 200; i++ {
		if h, _ := e.pg.PurgeHorizon(context.Background()); h == 1200 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if h, _ := e.pg.PurgeHorizon(context.Background()); h != 1200 {
		t.Fatalf("horizon = %d, want 1200", h)
	}
	if n := entryCount(t, su, `source_table = 'gone' AND deleted`); n != 0 {
		t.Errorf("%d deleted entries of the removed table left", n)
	}
	if n := entryCount(t, su, `source_table = 'gone' AND NOT deleted`); n != 1 {
		t.Errorf("the live entry of the removed table: %d, want it kept", n)
	}
}
