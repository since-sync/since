package postgres

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/local"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/scope"
)

// A purge that removes a deleted entry the local journal had not copied yet,
// then a restart: the copy must not go on answering with the live entry that
// delete replaced. Before the fix the copy, caught up to applied_through
// again after the restart, still held the row's old live entry inside a
// large group; a first sync at a page size smaller than the group stopped
// before it (the row is gone, so it goes without an operation) and every
// pull after that was a waiting page, forever.
func TestLocalJournalPurgePastCopyThenRestart(t *testing.T) {
	e := newE2E(t)
	ctx := context.Background()
	db := e.reader.db
	t.Cleanup(func() { db.Exec(`DELETE FROM shift_types WHERE name LIKE 'group %'`) })

	// One source transaction, larger than a page.
	if _, err := db.Exec(`INSERT INTO shift_types SELECT u(1000 + g), 42, 'group ' || g FROM generate_series(1, 40) g`); err != nil {
		t.Fatal(err)
	}
	e.settle()

	path := filepath.Join(t.TempDir(), "local.db")
	j, err := local.Open(ctx, path, e.pg, local.Options{Retention: 90 * 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Cycle(ctx); err != nil {
		t.Fatal(err)
	}
	copied := j.CopiedThrough()

	// The server stops before the copy sees the delete.
	if _, err := db.Exec(`DELETE FROM shift_types WHERE id = u(1003)`); err != nil {
		t.Fatal(err)
	}
	e.settle()
	j.Close()
	if _, err := e.su.Exec(`UPDATE since.since_changes SET changed_at = now() - interval '200 days' WHERE deleted AND source_table = 'shift_types'`); err != nil {
		t.Fatal(err)
	}
	res, err := changes.RunPurge(ctx, e.pg, "e2e", purgeOpts(100), nil, nil)
	if err != nil || res.Rows < 1 {
		t.Fatalf("purge = %+v %v", res, err)
	}
	if res.Horizon <= copied {
		t.Fatalf("horizon %d is not past the copy's %d: the case under test did not arise", res.Horizon, copied)
	}

	// The restart: the same file, opened again and caught up.
	j, err = local.Open(ctx, path, e.pg, local.Options{Retention: 90 * 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	applied, _ := e.pg.AppliedThrough(ctx)
	for i := 0; i < 10 && j.CopiedThrough() < applied; i++ {
		if err := j.Cycle(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if !j.Ready() || j.CopiedThrough() < applied {
		t.Fatalf("copy ready %v through %d, applied_through %d", j.Ready(), j.CopiedThrough(), applied)
	}

	// A first sync at a page size smaller than the group completes.
	puller := engine.NewPuller(e.cfg, e.cat.tables, e.reader, e.pg, j)
	set, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	got := map[string]bool{}
	cursor, waits, done := "", 0, false
	for i := 0; i < 200 && !done; i++ {
		page, err := puller.Pull(ctx, set, cursor, 5)
		if err != nil {
			t.Fatal(err)
		}
		if page.RetryAfter > 0 {
			waits++
			if waits > 3 {
				t.Fatalf("pull %d: waiting page after waiting page at the same cursor (copy served %v)", i, j.CopiedThrough())
			}
		}
		for _, c := range page.Changes {
			if c.Table == "shift_types" && c.Op == "upsert" {
				got[c.Key["id"].(string)] = true
			}
		}
		cursor, done = page.Cursor, !page.More
	}
	if !done {
		t.Fatal("the first sync did not end")
	}
	if got[uid(1003)] {
		t.Error("the deleted row came back")
	}
	for g := int64(1); g <= 40; g++ {
		if g != 3 && !got[uid(1000+g)] {
			t.Errorf("row %d of the group missing", g)
		}
	}
	if copy, _ := j.Served(); copy == 0 {
		t.Error("no page was served from the copy")
	}
}
