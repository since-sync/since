package postgres

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/local"
)

// percentile is the p-th percentile (0..1) of ds, which it sorts.
func percentile(ds []time.Duration, p float64) time.Duration {
	slices.Sort(ds)
	i := int(float64(len(ds)-1) * p)
	return ds[i]
}

// The gate for the local journal (design section 8a): at a million
// entries, three scope keys and pages of 2,000 rows, selecting a page from
// the copy is faster than selecting it from the database, at the median
// and at the 99th percentile. If this fails, changes.localJournal must
// default to off.
func TestLocalJournalPageSelectionBeatsDatabase(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a million entries")
	}
	const (
		entries = 1_000_000
		limit   = 2000
		rounds  = 300
	)
	d, su := storeDatabase(t, true)
	s := openChangeStore(t, d, time.Minute)
	ctx := context.Background()
	scopes := []string{"site_id:7", "team_id:t1", "tenant_id:42"}
	// Positions 1..entries, spread over the three scope keys, a few
	// deleted, in tables of different names, as a busy tenant has them.
	if _, err := su.Exec(fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, changed_at, parent, deleted)
		SELECT 't' || (g %% 7), 'doc-' || lpad(g::text, 9, '0'), (ARRAY['site_id:7','team_id:t1','tenant_id:42'])[1 + g %% 3],
		       'h:' || md5(g::text), 1 + g %% 5, g, g - g %% 10, now() - make_interval(secs => (%d - g)), CASE WHEN g %% 4 = 0 THEN 'p' || (g %% 100) END, g %% 97 = 0
		FROM generate_series(1, %d) g`, entries, entries)); err != nil {
		t.Fatal(err)
	}
	if _, err := su.Exec(fmt.Sprintf(`UPDATE since.since_changes SET data = '{"n": %d}' WHERE source_table = '~since' AND doc_id IN ('position', 'applied_through')`, entries)); err != nil {
		t.Fatal(err)
	}
	if _, err := su.Exec(`ANALYZE since.since_changes`); err != nil {
		t.Fatal(err)
	}

	j, err := local.Open(ctx, filepath.Join(t.TempDir(), "local.db"), s, local.Options{BatchRows: 50000})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	began := time.Now()
	if err := j.Cycle(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("copied %d entries in %v", entries, time.Since(began).Round(time.Millisecond))
	if j.CopiedThrough() != entries || !j.Ready() {
		t.Fatalf("copied through %d, ready %v", j.CopiedThrough(), j.Ready())
	}

	// Pages from a spread of cursors, the same ones on both sources.
	cursor := func(i int) changes.Position {
		pos := int64(1 + (i*4999)%(entries-3*limit-10))
		return changes.Position{Pos: pos, Scope: "", DocID: ""}
	}
	timed := func(src changes.PageSource, i int) time.Duration {
		start := time.Now()
		out, err := src.Page(ctx, scopes, cursor(i), entries, limit, false)
		d := time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		if len(out) != limit {
			t.Fatalf("page of %d", len(out))
		}
		return d
	}
	// The copy and the database must agree before they are timed.
	for i := 0; i < 5; i++ {
		a, _ := j.Page(ctx, scopes, cursor(i), entries, limit, false)
		b, _ := s.Page(ctx, scopes, cursor(i), entries, limit, false)
		if len(a) != len(b) {
			t.Fatalf("page %d: copy %d entries, database %d", i, len(a), len(b))
		}
		for k := range a {
			if a[k].DocID != b[k].DocID || a[k].Scope != b[k].Scope || a[k].Position != b[k].Position || a[k].Deleted != b[k].Deleted {
				t.Fatalf("page %d entry %d differs: %+v vs %+v", i, k, a[k], b[k])
			}
		}
	}
	// Warm both, then time them alternately on the same cursors, so a
	// slow moment of the machine costs both sources alike.
	for i := 0; i < 20; i++ {
		timed(s, i)
		timed(j, i)
	}
	db, cp := make([]time.Duration, rounds), make([]time.Duration, rounds)
	for i := 0; i < rounds; i++ {
		if i%2 == 0 {
			db[i], cp[i] = timed(s, i), timed(j, i)
		} else {
			cp[i], db[i] = timed(j, i), timed(s, i)
		}
	}
	if from, _ := j.Served(); from == 0 {
		t.Fatal("the copy answered nothing")
	}
	dbP50, dbP99 := percentile(db, 0.5), percentile(db, 0.99)
	cpP50, cpP99 := percentile(cp, 0.5), percentile(cp, 0.99)
	t.Logf("page of %d, 3 scope keys, %d entries: database p50 %v p99 %v; copy p50 %v p99 %v", limit, entries, dbP50, dbP99, cpP50, cpP99)
	if cpP50 >= dbP50 || cpP99 >= dbP99 {
		t.Errorf("the copy is not faster: copy p50 %v p99 %v, database p50 %v p99 %v", cpP50, cpP99, dbP50, dbP99)
	}
}
