package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/local"
)

// purgeOpts are the options of a pass over entries older than 90 days.
func purgeOpts(batch int) changes.PurgeOptions {
	return changes.PurgeOptions{Retention: 90 * 24 * time.Hour, BatchRows: batch, TxLimit: 30 * time.Second}
}

// seedEntries writes entries straight into since_changes: positions
// from..to inclusive, as live rows ("l"), old deleted rows ("d") or young
// deleted rows ("y") by the kind function, and moves the position and
// applied_through counters to `to`.
func seedEntries(t *testing.T, su *sql.DB, from, to int64, kind func(pos int64) string) {
	t.Helper()
	for pos := from; pos <= to; pos++ {
		k := kind(pos)
		deleted := k != "l"
		age := "now()"
		if k == "d" {
			age = "now() - interval '200 days'"
		}
		if _, err := su.Exec(fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, changed_at, deleted)
			VALUES ('t', 'doc-%d', 'tenant_id:1', 'h:aa', 1, %d, %d, %s, %v)`, pos, pos, pos, age, deleted)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := su.Exec(fmt.Sprintf(`UPDATE since.since_changes SET data = jsonb_set(data, '{n}', '%d') WHERE source_table = '~since' AND doc_id IN ('position', 'applied_through')`, to)); err != nil {
		t.Fatal(err)
	}
}

func entryCount(t *testing.T, su *sql.DB, where string) int {
	t.Helper()
	var n int
	if err := su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table <> '~since' AND ` + where).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Purge by position with the horizon: the lowest old deleted entries go
// first, a batch is cut at a position and never in the middle of one, the
// horizon follows every batch, and live entries, young deleted entries
// and the bookkeeping rows stay.
func TestPurgeBatchesByPositionAndHorizon(t *testing.T) {
	d, su := storeDatabase(t, true)
	s := openChangeStore(t, d, time.Minute)
	ctx := context.Background()
	lease := mustAcquire(t, s, "w", time.Minute)

	// 1..40: every 5th live, every 7th young deleted, the rest old deleted.
	seedEntries(t, su, 1, 40, func(p int64) string {
		switch {
		case p%5 == 0:
			return "l"
		case p%7 == 0:
			return "y"
		}
		return "d"
	})
	// Two more old deleted entries at position 3 (another scope and
	// document), so a batch that ends at 3 must take them with it.
	if _, err := su.Exec(`INSERT INTO since.since_changes (source_table, doc_id, scope, position, txn, changed_at, deleted, edits) VALUES
		('t', 'twin-a', 'tenant_id:2', 3, 3, now() - interval '200 days', true, 1),
		('t', 'twin-b', 'tenant_id:3', 3, 3, now() - interval '200 days', true, 1)`); err != nil {
		t.Fatal(err)
	}
	oldDeleted := entryCount(t, su, `deleted AND changed_at < now() - interval '90 days'`)
	live := entryCount(t, su, `NOT deleted`)
	young := entryCount(t, su, `deleted AND changed_at > now() - interval '90 days'`)
	bookkeeping := func() int {
		var n int
		su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = '~since'`).Scan(&n)
		return n
	}
	book := bookkeeping()

	// A batch of 3 takes positions 1, 2 and 3, and the twins at 3 with
	// them: a batch is never cut in the middle of a position.
	b, err := s.PurgeBatch(ctx, "w", purgeOpts(3))
	if err != nil || b.Rows != 5 || b.Horizon != 3 {
		t.Fatalf("first batch = %+v %v, want 5 rows (the twins of position 3 included) and horizon 3", b, err)
	}
	if h, _ := s.PurgeHorizon(ctx); h != 3 {
		t.Fatalf("horizon = %d, want 3", h)
	}
	if n := entryCount(t, su, `position <= 3 AND deleted`); n != 0 {
		t.Errorf("%d deleted entries at or below the horizon", n)
	}

	var rowsSeen int64 = b.Rows
	var horizons []int64
	for {
		b, err := s.PurgeBatch(ctx, "w", purgeOpts(4))
		if err != nil {
			t.Fatal(err)
		}
		if b.Rows == 0 {
			break
		}
		rowsSeen += b.Rows
		horizons = append(horizons, b.Horizon)
	}
	for i := 1; i < len(horizons); i++ {
		if horizons[i] <= horizons[i-1] {
			t.Errorf("horizon went %d then %d", horizons[i-1], horizons[i])
		}
	}
	if rowsSeen != int64(oldDeleted) {
		t.Errorf("purged %d rows, want the %d old deleted ones", rowsSeen, oldDeleted)
	}
	if got := entryCount(t, su, `NOT deleted`); got != live {
		t.Errorf("live entries: %d, want %d", got, live)
	}
	if got := entryCount(t, su, `deleted`); got != young {
		t.Errorf("deleted entries left: %d, want the %d young ones", got, young)
	}
	if bookkeeping() != book {
		t.Errorf("bookkeeping rows: %d, want %d", bookkeeping(), book)
	}
	// The highest old deleted position below 40 and not 5k/7k: 39? 39 is
	// 3*13, old deleted, so the horizon is 39.
	horizon, _ := s.PurgeHorizon(ctx)
	if horizon != 39 {
		t.Fatalf("horizon = %d, want 39", horizon)
	}

	// The boundary: below the horizon cannot be vouched for, at it and
	// above can.
	cluster, _ := s.Identity(ctx)
	for _, tc := range []struct {
		pos  int64
		want string
	}{{horizon - 1, changes.ReasonPurged}, {horizon, ""}, {horizon + 1, ""}} {
		if got, err := s.Vouch(ctx, cluster, lease.GenerationID, tc.pos); err != nil || got != tc.want {
			t.Errorf("Vouch at %d = %q %v, want %q", tc.pos, got, err, tc.want)
		}
	}
	// Pull behaves the same on each side: after the horizon a page
	// carries every change above it (the live entry of 40; 35 is live too
	// but below), and nothing of what was purged is offered again.
	page := func(after int64) []int64 {
		es, err := s.Page(ctx, []string{"tenant_id:1"}, changes.Position{Pos: after}, 40, 100, false)
		if err != nil {
			t.Fatal(err)
		}
		var ps []int64
		for _, e := range es {
			ps = append(ps, e.Position)
		}
		return ps
	}
	if got := page(horizon); len(got) != 1 || got[0] != 40 {
		t.Errorf("page after the horizon = %v, want [40]", got)
	}
	if got := page(horizon + 1); len(got) != 1 || got[0] != 40 {
		t.Errorf("page after the horizon plus one = %v, want [40]", got)
	}
	for _, p := range page(0) {
		if p <= horizon {
			if n := entryCount(t, su, fmt.Sprintf("position = %d AND deleted AND changed_at < now() - interval '90 days'", p)); n != 0 {
				t.Errorf("a purged entry at %d is still offered", p)
			}
		}
	}

	// Nothing left: another pass changes nothing.
	b, err = s.PurgeBatch(ctx, "w", purgeOpts(10))
	if err != nil || b.Rows != 0 || b.Horizon != horizon {
		t.Errorf("empty batch = %+v %v", b, err)
	}
}

// A holder whose lease is gone cannot purge.
func TestPurgeIsFenced(t *testing.T) {
	d, su := storeDatabase(t, true)
	s := openChangeStore(t, d, time.Minute)
	other := openChangeStore(t, d, time.Minute)
	ctx := context.Background()
	mustAcquire(t, s, "w", time.Minute)
	seedEntries(t, su, 1, 10, func(int64) string { return "d" })
	if _, err := other.PurgeBatch(ctx, "intruder", purgeOpts(5)); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("a purge without the lease = %v, want ErrLeaseLost", err)
	}
	if _, err := other.PurgeGenerations(ctx, "intruder", time.Second); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("generation purge without the lease = %v, want ErrLeaseLost", err)
	}
	if n := entryCount(t, su, `deleted`); n != 10 {
		t.Errorf("%d entries left, want 10", n)
	}
}

// Generation rows whose whole range lies below the horizon are purged,
// oldest first as a prefix, and the newest always stays; a cursor of a
// purged generation is answered restored (the device downloads again
// either way).
func TestPurgeGenerationsBelowTheHorizon(t *testing.T) {
	d, su := storeDatabase(t, true)
	ctx := context.Background()
	const ttl = time.Minute
	w := openChangeStore(t, d, ttl)
	var gens []changes.Lease
	// Generation k starts at 10k-9 and writes ten positions: 1..10, 11..20, ...
	for range 5 {
		gens = append(gens, mustAcquire(t, w, "w", ttl))
		writePositions(t, w, "w", 10)
		if err := w.Release(ctx, "w"); err != nil {
			t.Fatal(err)
		}
	}
	gens = append(gens, mustAcquire(t, w, "w", ttl)) // generation 6, starts at 51, no positions yet
	setHorizon := func(n int64) {
		if _, err := su.Exec(`UPDATE since.since_changes SET data = jsonb_build_object('n', $1::bigint) WHERE source_table = '~since' AND doc_id = 'purge_horizon'`, n); err != nil {
			t.Fatal(err)
		}
	}
	purge := func() int {
		n, err := w.PurgeGenerations(ctx, "w", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	numbers := func() []int64 {
		var out []int64
		for _, g := range generations(t, w) {
			out = append(out, g.Number)
		}
		return out
	}
	eq := func(got, want []int64) bool {
		if len(got) != len(want) {
			return false
		}
		for i := range got {
			if got[i] != want[i] {
				return false
			}
		}
		return true
	}

	setHorizon(0)
	if n := purge(); n != 0 || !eq(numbers(), []int64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("horizon 0: purged %d, left %v", n, numbers())
	}
	// Generation 1 covers 1..10: its range is below a horizon of 11 and
	// not below 10 (position 10 is the horizon, still vouched for).
	setHorizon(10)
	if n := purge(); n != 0 {
		t.Fatalf("horizon 10: purged %d generations, generation 1 still holds position 10", n)
	}
	setHorizon(11)
	if n := purge(); n != 1 || !eq(numbers(), []int64{2, 3, 4, 5, 6}) {
		t.Fatalf("horizon 11: purged %d, left %v", n, numbers())
	}
	setHorizon(35)
	if n := purge(); n != 2 || !eq(numbers(), []int64{4, 5, 6}) {
		t.Fatalf("horizon 35: purged %d, left %v", n, numbers())
	}
	// The horizon above everything: the newest stays, and generation 5
	// (41..50) goes.
	setHorizon(1_000_000)
	if n := purge(); n != 2 || !eq(numbers(), []int64{6}) {
		t.Fatalf("horizon beyond all: purged %d, left %v", n, numbers())
	}
	if n := purge(); n != 0 {
		t.Fatalf("again: purged %d", n)
	}
	cluster, _ := w.Identity(ctx)
	setHorizon(0)
	if got, err := w.Vouch(ctx, cluster, gens[5].GenerationID, 50); err != nil || got != "" {
		t.Errorf("the newest generation vouches for its own: %q %v", got, err)
	}
	// The horizon set back by hand no longer explains the missing
	// generation row: restored. (At the real horizon it is purged; the
	// store suite covers that.)
	if got, err := w.Vouch(ctx, cluster, gens[0].GenerationID, 5); err != nil || got != changes.ReasonRestored {
		t.Errorf("a purged generation's cursor under a horizon set back = %q %v, want restored", got, err)
	}
	// Other bookkeeping rows are untouched.
	for _, doc := range []string{"lease", "position", "applied_through", "purge_horizon"} {
		var n int
		su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = '~since' AND doc_id = $1`, doc).Scan(&n)
		if n != 1 {
			t.Errorf("bookkeeping row %s: %d", doc, n)
		}
	}
	// The next acquisition still numbers on from the lease row.
	w.Release(ctx, "w")
	if g := mustAcquire(t, w, "w", ttl); g.Generation != 7 {
		t.Errorf("generation after the purge = %d, want 7", g.Generation)
	}
}

// The renewal records the position counter in the generation row ("end
// so far"); a new generation starts with its start minus one.
func TestRenewRecordsEndSoFar(t *testing.T) {
	d, _ := storeDatabase(t, true)
	ctx := context.Background()
	const ttl = time.Minute
	w := openChangeStore(t, d, ttl)
	mustAcquire(t, w, "w", ttl)
	if g := generations(t, w); len(g) != 1 || g[0].Start != 1 || g[0].End != 0 {
		t.Fatalf("new generation = %+v", g)
	}
	writePositions(t, w, "w", 25)
	if g := generations(t, w); g[0].End != 0 {
		t.Fatalf("end before a renewal = %d", g[0].End)
	}
	if ok, err := w.Renew(ctx, "w", ttl); err != nil || !ok {
		t.Fatalf("renew = %v %v", ok, err)
	}
	if g := generations(t, w); g[0].End != 25 {
		t.Fatalf("end after a renewal = %d, want 25", g[0].End)
	}
	w.Release(ctx, "w")
	mustAcquire(t, w, "w", ttl)
	g := generations(t, w)
	if len(g) != 2 || g[1].Start != 26 || g[1].End != 25 || g[0].End != 25 {
		t.Fatalf("generations = %+v", g)
	}
	writePositions(t, w, "w", 5)
	w.Renew(ctx, "w", ttl)
	g = generations(t, w)
	if g[0].End != 25 || g[1].End != 30 {
		t.Fatalf("renewal must touch only the current generation: %+v", g)
	}
	// A renewal by someone who does not hold the lease changes nothing
	// and says so.
	if ok, err := w.Renew(ctx, "stranger", ttl); err != nil || ok {
		t.Errorf("renew by a stranger = %v %v", ok, err)
	}
}

// The local journal trims the deleted entries a purge removed when it
// verifies against the new horizon, and matches since_changes afterwards.
func TestPurgeLocalJournalMatches(t *testing.T) {
	d, su := storeDatabase(t, true)
	s := openChangeStore(t, d, time.Minute)
	ctx := context.Background()
	lease := mustAcquire(t, s, "w", time.Minute)
	seedEntries(t, su, 1, 300, func(p int64) string {
		switch {
		case p%10 == 0:
			return "l"
		case p > 250 || p == 101:
			// 101 is young and below the horizon: the table keeps
			// it, so the copy must too.
			return "y"
		}
		return "d"
	})
	j, err := local.Open(ctx, filepath.Join(t.TempDir(), "local.db"), s, local.Options{BatchRows: 50, VerifyEvery: time.Nanosecond, Retention: 90 * 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	if err := j.Cycle(ctx); err != nil || j.CopiedThrough() != 300 || !j.Ready() {
		t.Fatalf("first cycle: copied %d ready %v: %v", j.CopiedThrough(), j.Ready(), err)
	}
	scopes := []string{"tenant_id:1"}
	all := func(src changes.PageSource, after int64) []changes.Entry {
		es, err := src.Page(ctx, scopes, changes.Position{Pos: after}, 300, 1000, false)
		if err != nil {
			t.Fatal(err)
		}
		return es
	}
	if got := all(j, 0); len(got) != 300 {
		t.Fatalf("the copy holds %d entries before the purge, want 300", len(got))
	}

	res, err := changes.RunPurge(ctx, s, "w", purgeOpts(40), nil, nil)
	if err != nil || res.Rows != 224 {
		t.Fatalf("purge = %+v %v, want 224 rows (250 minus the live ones and the young one)", res, err)
	}
	if res.Horizon != 249 {
		t.Fatalf("horizon = %d, want 249", res.Horizon)
	}
	// One cycle verifies against the new horizon and trims.
	if err := j.Cycle(ctx); err != nil {
		t.Fatal(err)
	}
	want, got := all(s, 0), all(j, 0)
	young := false
	for _, e := range want {
		young = young || e.DocID == "doc-101"
	}
	if !young {
		t.Fatal("the young deleted entry below the horizon is not in since_changes")
	}
	if len(got) != len(want) {
		t.Fatalf("the copy holds %d entries, since_changes %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Position != want[i].Position || got[i].DocID != want[i].DocID || got[i].Deleted != want[i].Deleted {
			t.Fatalf("entry %d differs: copy %+v, database %+v", i, got[i], want[i])
		}
	}

	// A first sync (from the beginning, the A0 rule) completes after the
	// purge: from position 0 it reads every live entry and the young
	// deleted ones, and the cursor it ends on is vouched for.
	cluster, _ := s.Identity(ctx)
	if r, err := s.Vouch(ctx, cluster, lease.GenerationID, got[len(got)-1].Position); err != nil || r != "" {
		t.Errorf("the end of a first sync after the purge = %q %v", r, err)
	}
	// A held cursor below the horizon is purged.
	if r, err := s.Vouch(ctx, cluster, lease.GenerationID, 100); err != nil || r != changes.ReasonPurged {
		t.Errorf("a held cursor below the horizon = %q %v, want purged", r, err)
	}
}
