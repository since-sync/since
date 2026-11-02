package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/scope"
)

// The rebuild against a database of its own, built from the fixture
// (changesDatabase): the first setup, a lost slot, a changed
// configuration, and a large table.

// synced is the configured tables of pushCfg.
var synced = []string{"assets", "employees", "shift_types", "training_records"}

// entryState is a live entry without its position, to compare tables
// built in different ways.
type entryState struct{ scope, version, parent string }

// liveEntries reads every live entry of the synced tables, with its
// position.
func (r *changesRun) liveEntries() (map[string]entryState, map[string]int64) {
	r.t.Helper()
	rows, err := r.su.Query(`SELECT source_table, doc_id, scope, coalesce(version, ''), coalesce(parent, ''), position
		FROM since.since_changes WHERE source_table <> '~since' AND NOT deleted`)
	if err != nil {
		r.t.Fatal(err)
	}
	defer rows.Close()
	states, positions := map[string]entryState{}, map[string]int64{}
	for rows.Next() {
		var table, doc string
		var e entryState
		var pos int64
		if err := rows.Scan(&table, &doc, &e.scope, &e.version, &e.parent, &pos); err != nil {
			r.t.Fatal(err)
		}
		states[table+"/"+doc], positions[table+"/"+doc] = e, pos
	}
	if err := rows.Err(); err != nil {
		r.t.Fatal(err)
	}
	return states, positions
}

// checkEqualsSource checks that the live entries are exactly the source
// rows, each with the version pull computes, and returns how many rows
// the source holds.
func (r *changesRun) checkEqualsSource() int {
	r.t.Helper()
	ctx := context.Background()
	reader := NewReader(r.cat, r.cfg)
	states, _ := r.liveEntries()
	n := 0
	for _, table := range r.cfg.TableNames() {
		var after *string
		for {
			rows, last, more, err := reader.ScanTable(ctx, table, after, 1000)
			if err != nil {
				r.t.Fatal(err)
			}
			for _, row := range rows {
				n++
				e, ok := states[table+"/"+row.Key]
				if !ok {
					r.t.Errorf("%s/%s: no live entry", table, row.Key)
					continue
				}
				if want := r.readerVersion(table, row.Key); e.version != want {
					r.t.Errorf("%s/%s: version %q, pull computes %q", table, row.Key, e.version, want)
				}
				delete(states, table+"/"+row.Key)
			}
			if !more || len(rows) == 0 {
				break
			}
			after = &last
		}
	}
	for k := range states {
		r.t.Errorf("%s: a live entry without a source row", k)
	}
	return n
}

// The first setup fills since_changes with the entries the feed writes
// for the same rows: delete every row and insert it again, and the feed's
// live entries equal the rebuild's.
func TestRebuildFirstSetupEqualsFeed(t *testing.T) {
	r := newChangesRun(t, 5000)
	r.start()
	rebuilt, _ := r.liveEntries()
	if len(rebuilt) == 0 {
		t.Fatal("the first setup wrote nothing")
	}
	r.checkEqualsSource()

	r.exec(`CREATE SCHEMA scratch`)
	for _, table := range synced {
		r.exec(fmt.Sprintf(`CREATE TABLE scratch.%s AS SELECT * FROM public.%s`, table, table))
	}
	inTx := func(stmts ...string) {
		t.Helper()
		tx, err := r.su.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		for _, q := range append([]string{`SET LOCAL session_replication_role = replica`}, stmts...) {
			if _, err := tx.Exec(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	var del, ins []string
	for _, table := range synced {
		del = append(del, `DELETE FROM public.`+table)
		ins = append(ins, fmt.Sprintf(`INSERT INTO public.%s SELECT * FROM scratch.%s`, table, table))
	}
	inTx(del...)
	r.waitFor("the deletes", func() bool { s, _ := r.liveEntries(); return len(s) == 0 })
	inTx(ins...)
	r.waitFor("the inserts", func() bool { s, _ := r.liveEntries(); return len(s) == len(rebuilt) })
	fed, _ := r.liveEntries()
	for k, want := range rebuilt {
		if got := fed[k]; got != want {
			t.Errorf("%s: fed %+v, rebuilt %+v", k, got, want)
		}
	}
	r.settle()
	r.checkInvariants()
}

// A slot lost under load: the restart rebuilds, since_changes equals the
// source, every row changed while the slot was gone has a new position,
// every row that did not change keeps its position, and a cursor from
// before is still vouched for.
func TestRebuildSlotLostUnderLoad(t *testing.T) {
	r := newChangesRun(t, 5000)
	r.start()
	r.settle()
	_, before := r.liveEntries()
	top, _ := r.counters()
	ctx := context.Background()
	gens, err := r.pg.Generations(ctx)
	if err != nil || len(gens) == 0 {
		t.Fatal(gens, err)
	}
	identity, err := r.pg.Identity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r.stop()
	r.exec(`SELECT pg_drop_replication_slot($1)`, r.slot)

	// Changes the lost slot never delivers.
	r.exec(`UPDATE employees SET title = 'gap' WHERE id = u(4)`)
	r.exec(`UPDATE employees SET site_id = 8 WHERE id = u(1)`) // its training record follows
	r.exec(`DELETE FROM training_records WHERE id = u(2)`)
	r.exec(`INSERT INTO shift_types VALUES (u(500), 42, 'Gap')`)
	changed := map[string]bool{
		"employees/" + uid(4): true, "employees/" + uid(1): true, "training_records/" + uid(1): true,
		"training_records/" + uid(2): true, "shift_types/" + uid(500): true,
	}

	// Load during the restart and the rebuild, on rows of its own.
	load := map[string]bool{}
	for i := int64(0); i < 50; i++ {
		load["shift_types/"+uid(700000+i)] = true
	}
	var stopLoad atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := int64(0); !stopLoad.Load(); i++ {
			r.su.Exec(`INSERT INTO shift_types VALUES (u(700000 + $1), 43, 'load') ON CONFLICT (id) DO UPDATE SET name = 'load again'`, i%50)
			time.Sleep(2 * time.Millisecond)
		}
	}()
	r.start()
	time.Sleep(200 * time.Millisecond)
	stopLoad.Store(true)
	wg.Wait()
	r.settle()

	res := r.feed.lastRebuild()
	if !strings.Contains(res.Reason, "replication slot ahead of recorded feed position") {
		t.Errorf("rebuild %+v, want the lost-slot reason", res)
	}
	r.checkEqualsSource()
	_, after := r.liveEntries()
	for k, p := range before {
		if load[k] {
			continue
		}
		q, live := after[k]
		switch {
		case changed[k] && live && q <= top:
			t.Errorf("%s changed while the slot was gone but kept position %d", k, q)
		case !changed[k] && q != p:
			t.Errorf("%s did not change but moved from %d to %d (live %v)", k, p, q, live)
		}
	}
	if q := after["shift_types/"+uid(500)]; q <= top {
		t.Errorf("the row inserted while the slot was gone is at %d", q)
	}
	if e, _ := r.entry("training_records", uid(1)); e.scope != empScope8 {
		t.Errorf("the child of the moved employee = %+v", e)
	}
	if !r.deletedIn("training_records", uid(2), empScope7) {
		t.Error("the row deleted while the slot was gone is not marked deleted")
	}
	if reason, err := r.pg.Vouch(ctx, identity, gens[len(gens)-1].ID, top); err != nil || reason != "" {
		t.Errorf("a cursor from before the loss: %q %v, want vouched for", reason, err)
	}
	r.checkInvariants()
}

// restartWith stops the feed and starts it again under another
// configuration (the same database).
func (r *changesRun) restartWith(src string) {
	r.t.Helper()
	r.stop()
	cfg := testConfig(r.t, src)
	cat, err := Open(context.Background(), r.d, cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { cat.Close() })
	r.cfg, r.cat = cfg, cat
	r.pg = cat.ChangeStore(cfg.Changes.Lease())
	r.store = &faultStore{Store: r.pg}
	r.start()
}

// A configuration change (a column excluded) rebuilds exactly the rows
// whose version changed.
func TestRebuildConfigChanged(t *testing.T) {
	r := newChangesRun(t, 5000)
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { "batchRows": 5000 },`, r.slot), 1)
	r.start()
	r.settle()
	states, before := r.liveEntries()
	oldHashes := r.cfg.Hash(r.cat.tables)

	r.restartWith(strings.Replace(src, `"exclude": ["password_hash"]`, `"exclude": ["password_hash", "notes"]`, 1))
	res := r.feed.lastRebuild()
	if res.Reason != changes.RebuildConfigChanged || res.FirstSetup {
		t.Fatalf("rebuild %+v, want config-changed", res)
	}
	hashes := r.storedHashes()
	now := r.cfg.Hash(r.cat.tables)
	if !maps.Equal(hashes, now) || hashes["employees"] == oldHashes["employees"] {
		t.Errorf("stored hashes %v, want the new configuration's %v", hashes, now)
	}
	if changed, _ := config.ChangedTables(oldHashes, now); !slices.Equal(changed, []string{"employees"}) {
		t.Errorf("excluding a column of employees changed the tables %v, want employees alone", changed)
	}
	if len(res.Tables) != 1 || res.Tables[0] != "employees" {
		t.Errorf("the rebuild covered %v, want employees alone", res.Tables)
	}
	if _, why, _ := r.feedState(); why != "" {
		t.Errorf("the rebuild mark is still set: %q", why)
	}
	_, after := r.liveEntries()
	rewritten := 0
	for k, p := range before {
		table, doc, _ := strings.Cut(k, "/")
		versionChanged := r.readerVersion(table, doc) != states[k].version
		if moved := after[k] != p; moved != versionChanged {
			t.Errorf("%s: version changed %v, position %d -> %d", k, versionChanged, p, after[k])
		}
		if versionChanged {
			rewritten++
			if table != "employees" {
				t.Errorf("%s: a table whose configuration did not change was rewritten", k)
			}
		}
	}
	if rewritten == 0 || int64(rewritten) != res.Written {
		t.Errorf("%d versions changed, the rebuild wrote %d", rewritten, res.Written)
	}
	r.checkEqualsSource()
	r.checkInvariants()

	// The next start finds the stored hash equal: no rebuild.
	r.restartWith(strings.Replace(src, `"exclude": ["password_hash"]`, `"exclude": ["password_hash", "notes"]`, 1))
	if res := r.feed.lastRebuild(); res.Reason != "" {
		t.Errorf("a rebuild ran with an unchanged configuration: %+v", res)
	}
}

// timedStore records how long every Since transaction stays open.
type timedStore struct {
	changes.Store
	mu                  sync.Mutex
	longestWrite        time.Duration
	longestRead         time.Duration
	writes, entryWrites int
}

func (s *timedStore) note(d time.Duration, write bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if write {
		s.writes++
		s.longestWrite = max(s.longestWrite, d)
	} else {
		s.longestRead = max(s.longestRead, d)
	}
}

func (s *timedStore) Begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	tx, err := s.Store.Begin(ctx, owner)
	if err != nil {
		return nil, err
	}
	return &timedTx{WriteTx: tx, s: s, began: time.Now()}, nil
}

func (s *timedStore) BeginRead(ctx context.Context) (changes.ReadTx, error) {
	tx, err := s.Store.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	return &timedRead{ReadTx: tx, s: s, began: time.Now()}, nil
}

type timedTx struct {
	changes.WriteTx
	s     *timedStore
	began time.Time
	done  bool
}

func (t *timedTx) end() {
	if !t.done {
		t.done = true
		t.s.note(time.Since(t.began), true)
	}
}

func (t *timedTx) Upsert(ctx context.Context, e []changes.Entry) error {
	t.s.mu.Lock()
	t.s.entryWrites += len(e)
	t.s.mu.Unlock()
	return t.WriteTx.Upsert(ctx, e)
}

func (t *timedTx) Commit(ctx context.Context) error   { defer t.end(); return t.WriteTx.Commit(ctx) }
func (t *timedTx) Rollback(ctx context.Context) error { defer t.end(); return t.WriteTx.Rollback(ctx) }

type timedRead struct {
	changes.ReadTx
	s     *timedStore
	began time.Time
	done  bool
}

func (t *timedRead) Rollback(ctx context.Context) error {
	if !t.done {
		t.done = true
		t.s.note(time.Since(t.began), false)
	}
	return t.ReadTx.Rollback(ctx)
}

// A table of 100,000 rows is rebuilt in batches, with no Since transaction
// open longer than the configured limit. Its integer keys sort differently
// as text ('10' before '9'), which must not make the delete phase mark a
// live entry deleted. A second rebuild, on demand, writes nothing.
func TestRebuildLargeTable(t *testing.T) {
	if testing.Short() {
		t.Skip("rebuilds 100,000 rows")
	}
	const rows, batch = 100000, 5000
	d, su := changesDatabase(t)
	for _, q := range []string{
		`CREATE TABLE public.counters (id integer PRIMARY KEY, tenant_id integer NOT NULL, n integer)`,
		`GRANT SELECT ON public.counters TO since_rw`,
		`ALTER PUBLICATION since_pub ADD TABLE public.counters`,
		fmt.Sprintf(`INSERT INTO public.counters SELECT g, 42 + g %% 2, g FROM generate_series(1, %d) g`, rows),
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	slot := fmt.Sprintf("since_test_%d", rand.Int63())
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { "batchRows": %d },`, slot, batch), 1)
	src = strings.Replace(src, `"tables": {`, `"tables": {
    "counters": { "scopes": { "tenant_id": true }, "writable": false },`, 1)
	cfg := testConfig(t, src)
	cat, err := Open(context.Background(), d, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	pg := cat.ChangeStore(cfg.Changes.Lease())
	timed := &timedStore{Store: pg}
	r := &changesRun{t: t, d: d, su: su, cfg: cfg, cat: cat, pg: pg, store: &faultStore{Store: timed}, slot: slot}
	began := time.Now()
	r.start()
	t.Logf("first setup of %d rows in %v", rows, time.Since(began).Round(time.Millisecond))

	res := r.feed.lastRebuild()
	if !res.FirstSetup || res.Scanned < rows || res.Deleted != 0 {
		t.Errorf("first setup %+v", res)
	}
	var n int
	su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'counters' AND NOT deleted`).Scan(&n)
	if n != rows {
		t.Errorf("%d live counters entries, want %d", n, rows)
	}
	if e, ok := r.entry("counters", "10"); !ok || e.scope != "tenant_id:42" {
		t.Errorf("counters/10 = %+v %v", e, ok)
	}
	timed.mu.Lock()
	longestWrite, longestRead, writes := timed.longestWrite, timed.longestRead, timed.writes
	timed.mu.Unlock()
	limit := cfg.Changes.Transaction()
	t.Logf("%d write transactions, longest %v; longest plan read %v", writes, longestWrite, longestRead)
	if longestWrite >= limit || longestRead >= limit {
		t.Errorf("a transaction ran %v (write) or %v (read), the limit is %v", longestWrite, longestRead, limit)
	}
	if writes < rows/batch {
		t.Errorf("%d write transactions for %d rows in batches of %d", writes, rows, batch)
	}

	// On demand, with the feed stopped: nothing differs, nothing is
	// written, no live entry is marked deleted.
	r.stop()
	before, _ := r.counters()
	reader := NewReader(cat, cfg)
	f := NewFeed(cat, cfg, d, reader, quietLog())
	f.WriteChanges(pg, "rebuild-test")
	again, err := f.RebuildNow(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	smallProbes := reader.probes("counters")
	if again.Reason != changes.RebuildOnDemand || again.Written != 0 || again.Deleted != 0 || again.Checked < rows {
		t.Errorf("on-demand rebuild %+v", again)
	}
	if after, _ := r.counters(); after != before {
		t.Errorf("the counter moved from %d to %d", before, after)
	}
	if running, _, written := f.Rebuild(); running || written != 0 {
		t.Errorf("Rebuild() after the end: running %v, written %d", running, written)
	}
	var mark sql.NullString
	su.QueryRow(`SELECT data::text FROM since.since_changes WHERE source_table = '~since' AND doc_id = $1`, changes.DocRebuild).Scan(&mark)
	if mark.Valid {
		t.Errorf("the rebuild mark is still set: %s", mark.String)
	}

	// The delete phase asks about probeRows keys per query. At the default
	// of 1000 it makes the queries the old fixed chunk of 1000 made; with
	// probeRows equal to the batch it makes at least 5 times fewer.
	if want := rows / config.DefaultProbeRows; smallProbes != want {
		t.Errorf("%d existence queries on counters at probeRows %d, want %d", smallProbes, config.DefaultProbeRows, want)
	}
	cfg.Changes.ProbeRows = batch
	reader = NewReader(cat, cfg)
	f = NewFeed(cat, cfg, d, reader, quietLog())
	f.WriteChanges(pg, "rebuild-test")
	if again, err = f.RebuildNow(context.Background()); err != nil || again.Written != 0 || again.Deleted != 0 {
		t.Fatalf("rebuild at probeRows %d: %+v %v", batch, again, err)
	}
	bigProbes := reader.probes("counters")
	t.Logf("delete phase existence queries: %d at probeRows %d, %d at probeRows %d", smallProbes, config.DefaultProbeRows, bigProbes, batch)
	if bigProbes == 0 || smallProbes < 5*bigProbes {
		t.Errorf("%d queries at probeRows %d against %d at %d: want at least 5 times fewer", smallProbes, config.DefaultProbeRows, bigProbes, batch)
	}
}

// since rebuild waits while another instance holds the lease, and runs
// once it is released.
func TestRebuildNowWaitsForTheLease(t *testing.T) {
	r := newChangesRun(t, 5000)
	ctx := context.Background()
	if _, ok, err := r.pg.Acquire(ctx, "serve", time.Minute); !ok || err != nil {
		t.Fatalf("acquire as serve: %v %v", ok, err)
	}
	f := NewFeed(r.cat, r.cfg, r.d, NewReader(r.cat, r.cfg), quietLog())
	f.WriteChanges(r.pg, "rebuild-test")
	done := make(chan error, 1)
	var res rebuild.Result
	go func() {
		var err error
		res, err = f.RebuildNow(ctx)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the rebuild ran while another instance held the lease: %v", err)
	case <-time.After(time.Second):
	}
	if err := r.pg.Release(ctx, "serve"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the rebuild did not run after the release")
	}
	// Nothing was ever fed: the on-demand rebuild fills the table, and the
	// first start of the feed still runs its first setup, which then
	// writes nothing.
	if res.Reason != changes.RebuildOnDemand || res.Written == 0 {
		t.Errorf("rebuild %+v", res)
	}
	if _, ok, _ := r.pg.Acquire(ctx, "next", time.Minute); !ok {
		t.Error("the lease was not released")
	}
	r.pg.Release(ctx, "next")
	r.start()
	if first := r.feed.lastRebuild(); !first.FirstSetup || first.Written != 0 {
		t.Errorf("first setup after the on-demand rebuild: %+v", first)
	}
	r.checkEqualsSource()
}

// While a rebuild runs, the feed reports it and its start is the oldest
// unapplied change; the written count only grows.
func TestFeedRebuildProgress(t *testing.T) {
	f := &Feed{progress: newProgress()}
	if running, at, n := f.Rebuild(); running || !at.IsZero() || n != 0 {
		t.Fatalf("a new feed: %v %v %d", running, at, n)
	}
	start := time.Now().Add(-time.Minute)
	f.progress.rebuildStarted(start)
	f.progress.rebuildWrote(5)
	f.progress.rebuildWrote(7)
	if running, at, n := f.Rebuild(); !running || !at.Equal(start) || n != 12 {
		t.Fatalf("running: %v %v %d", running, at, n)
	}
	if at, ok := f.OldestUnapplied(); !ok || !at.Equal(start) {
		t.Fatalf("oldest unapplied while rebuilding: %v %v", at, ok)
	}
	f.progress.rebuildEnded(rebuild.Result{Reason: "r"})
	if running, _, n := f.Rebuild(); running || n != 12 {
		t.Fatalf("ended: %v %d", running, n)
	}
	if _, ok := f.OldestUnapplied(); ok {
		t.Fatal("nothing unapplied after the rebuild")
	}
	if f.lastRebuild().Reason != "r" {
		t.Fatal("the last rebuild is not recorded")
	}
}

func TestRebuildReason(t *testing.T) {
	for _, c := range []struct {
		mark *rebuildMark
		want string
	}{
		{nil, ""},
		{&rebuildMark{Reason: "lost"}, "lost"},
		{&rebuildMark{Reason: changes.RebuildNeverFed}, changes.RebuildNeverFed},
		{&rebuildMark{Reason: changes.RebuildConfigChanged, Tables: []string{"employees"}}, changes.RebuildConfigChanged},
	} {
		if got := rebuildReason(c.mark); got != c.want {
			t.Errorf("rebuildReason(%v) = %q, want %q", c.mark, got, c.want)
		}
	}
}

// since rebuild stopped while it still waits for the lease writes nothing
// and says so.
func TestRebuildNowInterruptedWaitingForTheLease(t *testing.T) {
	r := newChangesRun(t, 5000)
	bg := context.Background()
	if _, ok, err := r.pg.Acquire(bg, "serve", time.Minute); !ok || err != nil {
		t.Fatalf("acquire as serve: %v %v", ok, err)
	}
	f := NewFeed(r.cat, r.cfg, r.d, NewReader(r.cat, r.cfg), quietLog())
	f.WriteChanges(r.pg, "rebuild-test")
	ctx, cancel := context.WithCancel(bg)
	done := make(chan error, 1)
	go func() { _, err := f.RebuildNow(ctx); done <- err }()
	time.Sleep(500 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, rebuild.ErrInterruptedWaitingForLease) || err.Error() != "interrupted while waiting for the lease; nothing was written" {
			t.Fatalf("RebuildNow = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the rebuild did not stop")
	}
	var n int
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table <> '~since'`).Scan(&n)
	if n != 0 {
		t.Errorf("%d entries written by a rebuild that never held the lease", n)
	}
}

// A table that left the configuration keeps its entries ("keep", the
// default) or has them marked deleted, children first ("delete").
func TestRebuildRemovedTable(t *testing.T) {
	for _, mode := range []string{"keep", "delete", ""} {
		t.Run("removedTables "+mode, func(t *testing.T) {
			section := `"batchRows": 5000`
			if mode != "" {
				section += `, "removedTables": "` + mode + `"`
			}
			r := newChangesRunWith(t, section)
			base := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { %s },`, r.slot, section), 1)
			r.start()
			r.settle()
			var live int
			r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'training_records' AND NOT deleted`).Scan(&live)
			if live == 0 {
				t.Fatal("the fixture has no training_records entries")
			}
			_, before := r.liveEntries()
			without := strings.Replace(base, `"training_records": { "scopeFk": { "employee_id": "employees" },
                          "conflictResolution": { "strategy": "latest", "timestamp": "taken_at" } },
`, "", 1)
			if without == base {
				t.Fatal("the table was not removed from the configuration")
			}
			r.restartWith(without)
			res := r.feed.lastRebuild()
			if res.Reason != changes.RebuildConfigChanged || len(res.Tables) != 0 {
				t.Fatalf("rebuild %+v, want a config-changed rebuild of the removed table alone", res)
			}
			var left, gone int
			r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'training_records' AND NOT deleted`).Scan(&left)
			r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'training_records' AND deleted`).Scan(&gone)
			_, after := r.liveEntries()
			for k, p := range before {
				if !strings.HasPrefix(k, "training_records/") && after[k] != p {
					t.Errorf("%s moved from %d to %d", k, p, after[k])
				}
			}
			if mode == "delete" {
				if left != 0 || gone != live || res.Deleted != int64(live) {
					t.Errorf("delete: %d live, %d deleted, rebuild %+v, want all %d marked deleted", left, gone, res, live)
				}
			} else if left != live || res.Deleted != 0 || res.Written != 0 {
				t.Errorf("keep: %d live of %d, rebuild %+v, want them left alone", left, live, res)
			}
			if _, why, _ := r.feedState(); why != "" {
				t.Errorf("the rebuild mark is still set: %q", why)
			}
			if h := r.storedHashes(); h["training_records"] != "" || len(h) != 3 {
				t.Errorf("stored hashes %v: the removed table must be gone", h)
			}
			// Nothing is left to do at the next start.
			r.restartWith(without)
			if again := r.feed.lastRebuild(); again.Reason != "" {
				t.Errorf("a rebuild ran again: %+v", again)
			}
			r.checkInvariants()
		})
	}
}

// Changing a parent's scope settings rebuilds its scopeFk children too
// (training_records takes its scope from employees), and no other table.
func TestRebuildParentScopeChangeCoversChildren(t *testing.T) {
	r := newChangesRun(t, 5000)
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { "batchRows": 5000 },`, r.slot), 1)
	r.start()
	r.settle()
	changed := strings.Replace(src, `"scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"]`, `"scopes": { "tenant_id": true }, "exclude": ["password_hash"]`, 1)
	if changed == src {
		t.Fatal("the scope settings were not changed")
	}
	r.restartWith(changed)
	res := r.feed.lastRebuild()
	if res.Reason != changes.RebuildConfigChanged || !slices.Equal(res.Tables, []string{"employees", "training_records"}) {
		t.Errorf("rebuild %+v, want employees and its scopeFk child training_records", res)
	}
	r.checkEqualsSource()
}

func TestMergeTables(t *testing.T) {
	if got := mergeTables([]string{"b"}, []string{"a", "b"}, false); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("union = %v", got)
	}
	if got := mergeTables([]string{"b"}, nil, true); got != nil {
		t.Errorf("all = %v, want nil", got)
	}
}

// A table removed while changes.removedTables was keep leaves no trace in
// the stored hashes; switching the setting to delete must still mark its
// entries deleted at the next start, because the entries are asked, not
// only the hashes.
func TestRemovedTableKeptThenDeleted(t *testing.T) {
	r := newChangesRunWith(t, `"batchRows": 5000`)
	base := func(removed string) string {
		return strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { "batchRows": 5000%s },`, r.slot, removed), 1)
	}
	without := func(src string) string {
		out := strings.Replace(src, `"training_records": { "scopeFk": { "employee_id": "employees" },
                          "conflictResolution": { "strategy": "latest", "timestamp": "taken_at" } },
`, "", 1)
		if out == src {
			t.Fatal("the table was not removed from the configuration")
		}
		return out
	}
	r.start()
	r.settle()
	var live int
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'training_records' AND NOT deleted`).Scan(&live)
	if live == 0 {
		t.Fatal("the fixture has no training_records entries")
	}
	// Removed under keep: the entries stay, and the hashes forget the table.
	r.restartWith(without(base("")))
	var left int
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'training_records' AND NOT deleted`).Scan(&left)
	if left != live {
		t.Fatalf("keep: %d live entries of %d", left, live)
	}
	if h := r.storedHashes(); h["training_records"] != "" {
		t.Fatalf("stored hashes %v still know the removed table", h)
	}
	// Now the setting becomes delete, with nothing else changed.
	r.restartWith(without(base(`, "removedTables": "delete"`)))
	res := r.feed.lastRebuild()
	if res.Reason != changes.RebuildConfigChanged || res.Deleted != int64(live) {
		t.Fatalf("rebuild %+v, want a config-changed rebuild that marks all %d entries deleted", res, live)
	}
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'training_records' AND NOT deleted`).Scan(&left)
	if left != 0 {
		t.Errorf("%d live entries of the removed table remain", left)
	}
	// And it is done once.
	r.restartWith(without(base(`, "removedTables": "delete"`)))
	if again := r.feed.lastRebuild(); again.Reason != "" {
		t.Errorf("a rebuild ran again: %+v", again)
	}
	r.checkInvariants()
}

// A table added to the configuration is rebuilt at the next start: its
// rows get entries at new positions, past every cursor a device holds.
func TestAddedTableIsRebuiltAtNewPositions(t *testing.T) {
	r := newChangesRunWith(t, `"batchRows": 5000`)
	full := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { "batchRows": 5000 },`, r.slot), 1)
	less := strings.Replace(full, `,
    "assets": { "scopes": { "team._id": true }, "conflictResolution": "client" }`, "", 1)
	if less == full {
		t.Fatal("the table was not removed from the configuration")
	}
	r.restartWith(less)
	r.settle()
	var n int
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'assets'`).Scan(&n)
	if n != 0 {
		t.Fatalf("%d entries of a table that was never configured", n)
	}
	var sourceRows int
	r.su.QueryRow(`SELECT count(*) FROM assets`).Scan(&sourceRows)
	if sourceRows == 0 {
		t.Fatal("the fixture has no assets")
	}
	var applied int64
	r.su.QueryRow(`SELECT (data->>'n')::bigint FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'applied_through'`).Scan(&applied)

	r.restartWith(full)
	res := r.feed.lastRebuild()
	if res.Reason != changes.RebuildConfigChanged || !slices.Equal(res.Tables, []string{"assets"}) {
		t.Fatalf("rebuild %+v, want a config-changed rebuild of assets alone", res)
	}
	var live int
	var lowest int64
	r.su.QueryRow(`SELECT count(*), coalesce(min(position), 0) FROM since.since_changes WHERE source_table = 'assets' AND NOT deleted`).Scan(&live, &lowest)
	if live != sourceRows || lowest <= applied {
		t.Errorf("assets: %d live entries of %d rows, lowest position %d, applied_through was %d: every row needs an entry past the old cursors", live, sourceRows, lowest, applied)
	}
}

// A table removed from the configuration and configured again is
// rescanned: a device whose cursor predates the removal receives the rows
// that changed while the table was not configured, the ones inserted and
// the deletes, whatever changes.removedTables says.
func TestRemovedTableConfiguredAgain(t *testing.T) {
	for _, mode := range []string{"keep", "delete"} {
		t.Run("removedTables "+mode, func(t *testing.T) {
			section := `"batchRows": 5000, "removedTables": "` + mode + `"`
			r := newChangesRunWith(t, section)
			full := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { %s },`, r.slot, section), 1)
			less := strings.Replace(full, `,
    "assets": { "scopes": { "team._id": true }, "conflictResolution": "client" }`, "", 1)
			if less == full {
				t.Fatal("the table was not removed from the configuration")
			}
			r.start()
			r.settle()

			set := scope.Set{"team._id": "t1"}
			ctx := context.Background()
			pull := func(cursor string) (string, map[string]engine.Change) {
				p := engine.NewPuller(r.cfg, r.cat.tables, NewReader(r.cat, r.cfg), r.pg, nil)
				got := map[string]engine.Change{}
				for {
					pg, err := p.Pull(ctx, set, cursor, 100)
					if err != nil {
						t.Fatal(err)
					}
					for _, c := range pg.Changes {
						if c.Table == "assets" {
							got[fmt.Sprint(c.Key["id"])] = c
						}
					}
					cursor = pg.Cursor
					if !pg.More {
						return cursor, got
					}
				}
			}
			cursor, first := pull("")
			if len(first) != 2 {
				t.Fatalf("the first sync delivered %d assets of team t1, want 2", len(first))
			}

			r.restartWith(less)
			r.settle()
			if _, ok := r.storedHashes()["assets"]; ok {
				t.Fatal("the stored hashes still know the removed table")
			}
			r.exec(`UPDATE assets SET name = 'Drill 2' WHERE id = u(1)`)
			r.exec(`INSERT INTO assets (id, team, name) VALUES (u(10), '{"_id":"t1"}', 'New')`)
			r.exec(`DELETE FROM assets WHERE id = u(2)`)
			r.settle()

			r.restartWith(full)
			if res := r.feed.lastRebuild(); !slices.Equal(res.Tables, []string{"assets"}) {
				t.Fatalf("rebuild %+v, want a rebuild of assets", res)
			}
			r.settle()

			_, got := pull(cursor)
			for _, id := range []string{uid(1), uid(10)} {
				c, ok := got[id]
				if !ok || c.Op != "upsert" {
					t.Errorf("asset %s: pulled %+v, want an upsert", id, c)
				} else if v := r.readerVersion("assets", id); c.Version != v {
					t.Errorf("asset %s: pulled version %q, the row's is %q", id, c.Version, v)
				}
			}
			if c, ok := got[uid(2)]; !ok || c.Op != "delete" {
				t.Errorf("asset %s: pulled %+v, want a delete", uid(2), c)
			}
			r.checkEqualsSource()
			r.checkInvariants()
		})
	}
}

// A table removed and configured again, with none of its rows changed in
// between, is sent in full to a device that was installed while it was not
// configured: the device's cursor is past the kept entries, so they need
// new positions (as for a table added for the first time).
func TestRemovedTableConfiguredAgainReachesNewDevice(t *testing.T) {
	for _, mode := range []string{"keep", "delete"} {
		t.Run("removedTables "+mode, func(t *testing.T) {
			section := `"batchRows": 5000, "removedTables": "` + mode + `"`
			r := newChangesRunWith(t, section)
			// gadgets repeats the scope rule of shift_types, so removing it
			// leaves the scope fingerprint of a device's cursor as it was.
			less := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { %s },`, r.slot, section), 1)
			full := strings.Replace(less, `"shift_types": { "scopes": { "tenant_id": true }, "writable": false },`, `"shift_types": { "scopes": { "tenant_id": true }, "writable": false },
    "gadgets": { "scopes": { "tenant_id": true }, "conflictResolution": "client" },`, 1)
			if less == full {
				t.Fatal("the table was not removed from the configuration")
			}
			r.start()
			r.settle()
			r.restartWith(full) // gadgets is synced, with entries
			r.settle()

			set := scope.Set{"tenant_id": "42", "site_id": "7"}
			ctx := context.Background()
			pull := func(cursor string) (string, map[string]engine.Change) {
				p := engine.NewPuller(r.cfg, r.cat.tables, NewReader(r.cat, r.cfg), r.pg, nil)
				got := map[string]engine.Change{}
				for {
					pg, err := p.Pull(ctx, set, cursor, 100)
					if err != nil {
						t.Fatal(err)
					}
					for _, c := range pg.Changes {
						if c.Table == "gadgets" {
							got[fmt.Sprint(c.Key["id"])] = c
						}
					}
					cursor = pg.Cursor
					if !pg.More {
						return cursor, got
					}
				}
			}
			r.restartWith(less)
			r.settle()
			c2, none := pull("")
			if len(none) != 0 {
				t.Fatalf("a device received %d gadgets while the table was not configured", len(none))
			}

			r.restartWith(full)
			if res := r.feed.lastRebuild(); !slices.Equal(res.Tables, []string{"gadgets"}) {
				t.Fatalf("rebuild %+v, want a rebuild of gadgets", res)
			}
			r.settle()
			_, got := pull(c2)
			rows, err := r.su.Query(`SELECT id::text FROM gadgets WHERE tenant_id = 42`)
			if err != nil {
				t.Fatal(err)
			}
			want := 0
			for rows.Next() {
				var id string
				rows.Scan(&id)
				want++
				if c, ok := got[id]; !ok || c.Op != "upsert" {
					t.Errorf("gadget %s: pulled %+v, want an upsert", id, c)
				}
			}
			rows.Close()
			if want == 0 {
				t.Fatal("the fixture has no training records for tenant 42")
			}
			// The next start finds nothing to do, and writes no new position.
			_, before := r.liveEntries()
			r.restartWith(full)
			if again := r.feed.lastRebuild(); again.Reason != "" {
				t.Errorf("a rebuild ran again: %+v", again)
			}
			if _, after := r.liveEntries(); !maps.Equal(before, after) {
				t.Error("entries moved at a start with an unchanged configuration")
			}
			r.checkEqualsSource()
			r.checkInvariants()
		})
	}
}

// With removedTables delete, a process killed part way through marking a
// removed table's entries deleted leaves the rest of them live at their
// old positions. A device installed in that window has a cursor past
// them, so when the table is configured again its rows must be rewritten
// at new positions: the stored hash of the table must not survive the
// start of the removal.
func TestRemovedTableKilledMidDeleteConfiguredAgain(t *testing.T) {
	r := newChangesRunWith(t, `"batchRows": 5, "removedTables": "delete"`)
	less := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { "batchRows": 5, "removedTables": "delete" },`, r.slot), 1)
	full := strings.Replace(less, `"shift_types": { "scopes": { "tenant_id": true }, "writable": false },`, `"shift_types": { "scopes": { "tenant_id": true }, "writable": false },
    "gadgets": { "scopes": { "tenant_id": true }, "conflictResolution": "client" },`, 1)
	if less == full {
		t.Fatal("the table was not added to the configuration")
	}
	r.start()
	r.settle()
	for i := 100; i < 130; i++ {
		r.exec(`INSERT INTO gadgets (id, tenant_id, qty) VALUES (u($1), 42, $1)`, i)
	}
	r.restartWith(full) // gadgets is synced, with entries
	r.settle()
	var live int
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'gadgets' AND NOT deleted`).Scan(&live)
	if live < 20 {
		t.Fatalf("%d live gadgets entries, want many", live)
	}

	// The process is killed after the first batch of the removal.
	r.stop()
	cfg := testConfig(t, less)
	cat, err := Open(context.Background(), r.d, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	r.cfg, r.cat = cfg, cat
	r.pg = cat.ChangeStore(cfg.Changes.Lease())
	r.store = &faultStore{Store: r.pg}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.done = make(chan error, 1)
	r.store.killAfter(1, cancel)
	r.begin(ctx)
	r.waitFor("the kill", func() bool { return ctx.Err() != nil })
	r.stop()
	var left, gone int
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'gadgets' AND NOT deleted`).Scan(&left)
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'gadgets' AND deleted`).Scan(&gone)
	if gone == 0 || left == 0 {
		t.Fatalf("the kill left %d live and %d deleted gadgets entries, want a removal part way", left, gone)
	}
	t.Logf("killed with %d of %d entries marked deleted", gone, live)

	// A device is installed in the window: the table is not configured,
	// so it receives none of it, and its cursor is past the live entries.
	set := scope.Set{"tenant_id": "42", "site_id": "7"}
	pull := func(cursor string) (string, map[string]engine.Change) {
		p := engine.NewPuller(r.cfg, r.cat.tables, NewReader(r.cat, r.cfg), r.pg, nil)
		got := map[string]engine.Change{}
		for {
			pg, err := p.Pull(context.Background(), set, cursor, 100)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range pg.Changes {
				if c.Table == "gadgets" {
					got[fmt.Sprint(c.Key["id"])] = c
				}
			}
			cursor = pg.Cursor
			if !pg.More {
				return cursor, got
			}
		}
	}
	c2, none := pull("")
	if len(none) != 0 {
		t.Fatalf("a device received %d gadgets while the table was not configured", len(none))
	}

	// Restarted with the table configured again.
	r.restartWith(full)
	r.settle()
	_, got := pull(c2)
	rows, err := r.su.Query(`SELECT id::text FROM gadgets WHERE tenant_id = 42`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	want := 0
	for rows.Next() {
		var id string
		rows.Scan(&id)
		want++
		if c, ok := got[id]; !ok || c.Op != "upsert" {
			t.Errorf("gadget %s: pulled %+v, want an upsert", id, c)
		}
	}
	if want < 20 {
		t.Fatalf("%d gadgets of tenant 42, want many", want)
	}
	r.checkEqualsSource()
	r.checkInvariants()
}
