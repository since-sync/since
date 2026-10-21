package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/journal"
)

// Unit tests of the since_changes side, without a database.

func TestFullXID(t *testing.T) {
	for _, c := range []struct {
		xid  uint32
		xmax uint64
		want uint64
	}{
		{100, 200, 100},                              // epoch 0
		{100, 5<<32 | 200, 5<<32 | 100},              // same epoch
		{4294967200, 5<<32 | 50, 4<<32 | 4294967200}, // before the wrap: previous epoch
		{50, 5<<32 | 50, 4<<32 | 50},                 // at xmax's low half: previous epoch
		{4294967295, 4294967295, 4294967295},         // epoch 0 never goes negative
		{7, 1 << 32, 7},                              // xmax at an epoch start
	} {
		if got := fullXID(c.xid, c.xmax); got != c.want {
			t.Errorf("fullXID(%d, %d) = %d, want %d", c.xid, c.xmax, got, c.want)
		}
	}
}

func TestPollVisible(t *testing.T) {
	ctx := context.Background()
	calls := 0
	ok, err := pollVisible(ctx, func(context.Context) (bool, error) { calls++; return calls == 3, nil }, time.Millisecond, time.Second)
	if !ok || err != nil || calls != 3 {
		t.Errorf("visible on the third ask: ok=%v err=%v calls=%d", ok, err, calls)
	}
	began := time.Now()
	ok, err = pollVisible(ctx, func(context.Context) (bool, error) { return false, nil }, 5*time.Millisecond, 50*time.Millisecond)
	if ok || err != nil || time.Since(began) < 50*time.Millisecond || time.Since(began) > time.Second {
		t.Errorf("never visible: ok=%v err=%v after %v; want not ok, no error, after the limit", ok, err, time.Since(began))
	}
	boom := errors.New("boom")
	if _, err := pollVisible(ctx, func(context.Context) (bool, error) { return false, boom }, time.Millisecond, time.Second); !errors.Is(err, boom) {
		t.Errorf("error = %v", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := pollVisible(cctx, func(context.Context) (bool, error) { return false, nil }, time.Millisecond, time.Second); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
}

// leaseStore is a changes.Store that counts renewals and hands out write
// transactions that count extensions. Methods the tests do not reach
// panic through the nil embedded interfaces.
type leaseStore struct {
	changes.Store
	mu       sync.Mutex
	renews   int
	extends  int
	renewOK  bool
	acquired int
	free     bool
}

func (s *leaseStore) Acquire(context.Context, string, time.Duration) (changes.Lease, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acquired++
	return changes.Lease{Owner: "me", Generation: 1}, s.free, nil
}

func (s *leaseStore) Renew(context.Context, string, time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renews++
	return s.renewOK, nil
}

func (s *leaseStore) count() (renews, extends int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.renews, s.extends
}

func (s *leaseStore) Begin(context.Context, string) (changes.WriteTx, error) {
	return &countingTx{s: s}, nil
}

type countingTx struct {
	changes.WriteTx
	s *leaseStore
}

func (t *countingTx) Extend(context.Context) error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	t.s.extends++
	return nil
}
func (t *countingTx) NextPositions(context.Context, int) (int64, int64, error) { return 1, 1, nil }
func (t *countingTx) Commit(context.Context) error                             { return nil }
func (t *countingTx) Rollback(context.Context) error                           { return nil }

// quietLog discards the feed's log unless SINCE_TEST_LOG is set.
func quietLog() *slog.Logger {
	if os.Getenv("SINCE_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// The renewal never runs while a write transaction is open (Renew would
// queue behind its lock on the lease row); it resumes once it ends.
func TestLeaseRenewalSkippedWhileWriteTransactionOpen(t *testing.T) {
	st := &leaseStore{renewOK: true}
	side := &changeSide{store: st, owner: "me", lease: time.Hour, renew: 5 * time.Millisecond, txLimit: time.Hour, log: quietLog()}
	ctx, stop := context.WithCancelCause(context.Background())
	defer stop(nil)
	tx, err := side.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go side.keep(ctx, stop)
	time.Sleep(60 * time.Millisecond)
	if r, _ := st.count(); r != 0 {
		t.Fatalf("%d renewals while a write transaction was open", r)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx.Rollback(ctx) // after Commit: harmless, and must not count twice
	if side.open.Load() != 0 {
		t.Fatalf("open = %d after commit", side.open.Load())
	}
	deadline := time.Now().Add(5 * time.Second)
	for r, _ := st.count(); r == 0; r, _ = st.count() {
		if time.Now().After(deadline) {
			t.Fatal("no renewal after the transaction ended")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A renewal that finds the lease gone ends the session with ErrLeaseLost.
func TestLeaseLostEndsSession(t *testing.T) {
	st := &leaseStore{renewOK: false}
	side := &changeSide{store: st, owner: "me", lease: time.Hour, renew: 5 * time.Millisecond, txLimit: time.Hour, log: quietLog()}
	ctx, stop := context.WithCancelCause(context.Background())
	go side.keep(ctx, stop)
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("session not ended")
	}
	if !errors.Is(context.Cause(ctx), changes.ErrLeaseLost) {
		t.Errorf("cause = %v", context.Cause(ctx))
	}
}

// A write transaction that runs for half a lease extends the lease by
// itself before its next statement.
func TestWriteTransactionExtendsAtHalfLease(t *testing.T) {
	st := &leaseStore{}
	side := &changeSide{store: st, owner: "me", lease: 40 * time.Millisecond, renew: time.Hour, txLimit: time.Hour, log: quietLog()}
	ctx := context.Background()
	tx, err := side.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	tx.NextPositions(ctx, 1)
	if _, e := st.count(); e != 0 {
		t.Fatalf("extended %d times on a fresh transaction", e)
	}
	time.Sleep(25 * time.Millisecond)
	tx.NextPositions(ctx, 1)
	tx.NextPositions(ctx, 1)
	if _, e := st.count(); e != 1 {
		t.Errorf("extended %d times after half a lease, want 1", e)
	}
}

// A standby waits for the lease without failing, and takes it when free.
func TestAcquireWaitsForTheLease(t *testing.T) {
	st := &leaseStore{}
	side := &changeSide{store: st, owner: "me", lease: time.Hour, renew: 5 * time.Millisecond, txLimit: time.Hour, log: quietLog()}
	go func() {
		time.Sleep(30 * time.Millisecond)
		st.mu.Lock()
		st.free = true
		st.mu.Unlock()
	}()
	if _, err := side.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st.acquired < 2 {
		t.Errorf("acquired on attempt %d; it should have waited", st.acquired)
	}
}

// Integration: the feed writes since_changes in a database of its own,
// built from the e2e fixture, so the lease and the counter are this
// test's alone.

// changesDatabase creates a database with the fixture schema and rows,
// the since schema and since_pub, dropped on cleanup.
func changesDatabase(t *testing.T) (*config.Database, *sql.DB) {
	t.Helper()
	base := testDB(t)
	maint := *base
	maint.Name = "postgres"
	admin := superDB(t, &maint)
	name := fmt.Sprintf("since_feed_%d", rand.Int63())
	if _, err := admin.Exec("CREATE DATABASE " + pq.QuoteIdentifier(name)); err != nil {
		t.Fatal(err)
	}
	d := *base
	d.Name = name
	su := superDB(t, &d)
	t.Cleanup(func() {
		su.Close()
		// The test's slots live in this database and keep it from being
		// dropped; a walsender still attached is ended first.
		admin.Exec(`SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE database = $1 AND active`, name)
		time.Sleep(100 * time.Millisecond)
		admin.Exec(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = $1`, name)
		if _, err := admin.Exec("DROP DATABASE IF EXISTS " + pq.QuoteIdentifier(name) + " WITH (FORCE)"); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	for _, file := range []string{"testdata/schema.sql", "testdata/seed.sql"} {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var keep []string
		for _, line := range strings.Split(string(b), "\n") {
			// Roles are cluster-wide and already exist.
			if !strings.HasPrefix(line, "CREATE ROLE ") {
				keep = append(keep, line)
			}
		}
		if _, err := su.Exec(strings.Join(keep, "\n")); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
	}
	// The applier needs only the key of a delete: one table on the
	// default identity proves it.
	if _, err := su.Exec(`ALTER TABLE training_records REPLICA IDENTITY DEFAULT`); err != nil {
		t.Fatal(err)
	}
	return &d, su
}

// faultStore wraps the Postgres store: it records every applied_through
// move and can fail chosen commits, which roll back as a crash would.
type faultStore struct {
	changes.Store
	mu sync.Mutex
	// commits counts commits that wrote entries or applied_through.
	commits int
	// failAt fails the commit with this number (counted from arming).
	failAt int
	// failFinal fails the next commit that moves applied_through.
	failFinal bool
	failed    int
	// applied lists every applied_through value committed, in order.
	applied []int64
	// batches counts commits per source transaction that moved
	// applied_through: entry commits since the last applied_through.
	sinceFinal, lastBatches int
}

var errInjected = errors.New("injected commit failure")

func (s *faultStore) Begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	tx, err := s.Store.Begin(ctx, owner)
	if err != nil {
		return nil, err
	}
	return &faultTx{WriteTx: tx, s: s}, nil
}

func (s *faultStore) arm(at int, final bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commits, s.failAt, s.failFinal = 0, at, final
}

func (s *faultStore) appliedMoves() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.applied...)
}

type faultTx struct {
	changes.WriteTx
	s       *faultStore
	wrote   bool
	applied int64
}

func (t *faultTx) Upsert(ctx context.Context, e []changes.Entry) error {
	t.wrote = true
	return t.WriteTx.Upsert(ctx, e)
}

func (t *faultTx) MarkDeleted(ctx context.Context, table, doc, scope string, pos, txn int64, at time.Time) error {
	t.wrote = true
	return t.WriteTx.MarkDeleted(ctx, table, doc, scope, pos, txn, at)
}

func (t *faultTx) MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (int, int64, int64, error) {
	t.wrote = true
	return t.WriteTx.MarkTableDeleted(ctx, table, txn, at, limit)
}

func (t *faultTx) SetAppliedThrough(ctx context.Context, pos int64) error {
	t.applied = pos
	return t.WriteTx.SetAppliedThrough(ctx, pos)
}

func (t *faultTx) Commit(ctx context.Context) error {
	s := t.s
	s.mu.Lock()
	if t.wrote || t.applied > 0 {
		s.commits++
		if (s.failAt > 0 && s.commits == s.failAt) || (s.failFinal && t.applied > 0) {
			s.failAt, s.failFinal = 0, false
			s.failed++
			s.mu.Unlock()
			t.WriteTx.Rollback(ctx)
			return errInjected
		}
	}
	s.mu.Unlock()
	if err := t.WriteTx.Commit(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.wrote {
		s.sinceFinal++
	}
	if t.applied > 0 {
		s.applied = append(s.applied, t.applied)
		s.lastBatches, s.sinceFinal = s.sinceFinal, 0
	}
	return nil
}

// changesRun is one feed writing since_changes against changesDatabase.
type changesRun struct {
	t      *testing.T
	d      *config.Database
	su     *sql.DB
	cfg    *config.Config
	cat    *Catalog
	pg     *Store
	store  *faultStore
	jstore *journal.SQLite
	slot   string
	cancel context.CancelFunc
	done   chan error
	feed   *Feed
}

func newChangesRun(t *testing.T, batchRows int) *changesRun {
	t.Helper()
	d, su := changesDatabase(t)
	slot := fmt.Sprintf("since_test_%d", rand.Int63())
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { "batchRows": %d },`, slot, batchRows), 1)
	cfg := testConfig(t, src)
	cat, err := Open(context.Background(), d, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	pg := cat.ChangeStore(cfg.Changes.Lease())
	r := &changesRun{t: t, d: d, su: su, cfg: cfg, cat: cat, pg: pg, store: &faultStore{Store: pg}, jstore: openStore(t), slot: slot}
	return r
}

func (r *changesRun) start() {
	r.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.done = make(chan error, 1)
	f := NewFeed(r.cat, r.cfg, r.d, NewReader(r.cat, r.cfg), r.jstore, quietLog())
	f.StatusInterval = 200 * time.Millisecond
	f.MinBackoff = 10 * time.Millisecond
	f.MaxBackoff = 50 * time.Millisecond
	f.WriteChanges(r.store, "feed-test")
	r.feed = f
	go func() { r.done <- f.Run(ctx) }()
	r.t.Cleanup(r.stop)
	r.waitStreaming()
}

// waitStreaming waits until the feed streams from its slot: the slot is
// active, so every change committed from now on reaches it.
func (r *changesRun) waitStreaming() {
	r.t.Helper()
	r.waitFor("streaming", func() bool {
		// A slot is active while it is being created too, before its
		// consistent point; the walsender's state says replication runs.
		var state string
		r.su.QueryRow(`SELECT r.state FROM pg_stat_replication r JOIN pg_replication_slots s ON s.active_pid = r.pid WHERE s.slot_name = $1`, r.slot).Scan(&state)
		_, _, ok := r.feedState()
		return (state == "streaming" || state == "catchup") && ok
	})
}

func (r *changesRun) stop() {
	if r.cancel == nil {
		return
	}
	r.cancel()
	select {
	case err := <-r.done:
		if err != nil {
			r.t.Errorf("feed returned %v", err)
		}
	case <-time.After(15 * time.Second):
		r.t.Error("feed did not stop")
	}
	r.cancel = nil
}

func (r *changesRun) waitFor(what string, cond func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	r.dump()
	r.t.Fatalf("%s: not reached in time", what)
}

// dump logs the state a failed wait leaves behind.
func (r *changesRun) dump() {
	rows, err := r.su.Query(`SELECT source_table, doc_id, scope, coalesce(position, 0), deleted, coalesce(data::text, '') FROM since.since_changes ORDER BY position NULLS FIRST`)
	if err != nil {
		r.t.Log(err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var a, b, c, f string
		var p int64
		var d bool
		rows.Scan(&a, &b, &c, &p, &d, &f)
		r.t.Logf("%s %s %q %d %v %s", a, b, c, p, d, f)
	}
	var slots string
	r.su.QueryRow(`SELECT string_agg(slot_name || ' ' || active::text || ' ' || coalesce(confirmed_flush_lsn::text, ''), '; ') FROM pg_replication_slots WHERE database = current_database()`).Scan(&slots)
	r.t.Log("slots:", slots)
}

func (r *changesRun) exec(q string, args ...any) {
	r.t.Helper()
	if _, err := r.su.Exec(q, args...); err != nil {
		r.t.Fatalf("%s: %v", q, err)
	}
}

// feedState reads DocFeedPosition and the rebuild mark as stored.
func (r *changesRun) feedState() (lsn, rebuild string, ok bool) {
	var l sql.NullString
	if err := r.su.QueryRow(`SELECT data->>'lsn' FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'feed_position'`).Scan(&l); err != nil {
		return "", "", false
	}
	var rb sql.NullString
	r.su.QueryRow(`SELECT data->>'reason' FROM since.since_changes WHERE source_table = '~since' AND doc_id = $1`, changes.DocRebuild).Scan(&rb)
	return l.String, rb.String, true
}

// settle waits until the source's current WAL position is applied: a
// marker row's entry appears.
func (r *changesRun) settle() {
	r.t.Helper()
	id := rand.Int63()
	r.exec(`INSERT INTO shift_types VALUES (u($1), 42, 'marker')`, id)
	r.waitFor("the marker", func() bool { _, ok := r.entry("shift_types", uid(id)); return ok })
	r.exec(`DELETE FROM shift_types WHERE id = u($1)`, id)
	r.waitFor("the marker delete", func() bool { _, ok := r.entry("shift_types", uid(id)); return !ok })
}

type liveEntry struct {
	scope, version, parent string
	position, txn, edits   int64
}

// entry returns the live entry of a document.
func (r *changesRun) entry(table, doc string) (liveEntry, bool) {
	var e liveEntry
	var v, p sql.NullString
	err := r.su.QueryRow(`SELECT scope, version, parent, position, txn, edits FROM since.since_changes WHERE source_table = $1 AND doc_id = $2 AND NOT deleted`,
		table, doc).Scan(&e.scope, &v, &p, &e.position, &e.txn, &e.edits)
	if err != nil {
		return liveEntry{}, false
	}
	e.version, e.parent = v.String, p.String
	return e, true
}

// deletedIn reports whether the document has a deleted row under scope.
func (r *changesRun) deletedIn(table, doc, scope string) bool {
	var n int
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = $1 AND doc_id = $2 AND scope = $3 AND deleted`, table, doc, scope).Scan(&n)
	return n == 1
}

func (r *changesRun) counters() (position, applied int64) {
	r.t.Helper()
	ctx := context.Background()
	p, err := r.pg.Position(ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	a, err := r.pg.AppliedThrough(ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	return p, a
}

// readerVersion is the version pull would send for a row.
func (r *changesRun) readerVersion(table, key string) string {
	r.t.Helper()
	rows, err := NewReader(r.cat, r.cfg).Fetch(context.Background(), table, []string{key})
	if err != nil || len(rows) != 1 {
		r.t.Fatalf("fetch %s/%s: %v %d", table, key, err, len(rows))
	}
	return rows[0].Version
}

// checkInvariants: every entry has its own position, none beyond the
// counter, and applied_through equals the counter once the feed is idle
// and has only ever moved forward.
func (r *changesRun) checkInvariants() {
	r.t.Helper()
	var dup, beyond int
	if err := r.su.QueryRow(`SELECT count(*) - count(DISTINCT position) FROM since.since_changes WHERE source_table <> '~since'`).Scan(&dup); err != nil {
		r.t.Fatal(err)
	}
	pos, applied := r.counters()
	if err := r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table <> '~since' AND position > $1`, pos).Scan(&beyond); err != nil {
		r.t.Fatal(err)
	}
	if dup != 0 || beyond != 0 {
		r.t.Errorf("%d entries share a position, %d lie beyond the counter %d", dup, beyond, pos)
	}
	if applied != pos {
		r.t.Errorf("applied_through %d, counter %d: an idle feed has applied everything", applied, pos)
	}
	moves := r.store.appliedMoves()
	for i := 1; i < len(moves); i++ {
		if moves[i] < moves[i-1] {
			r.t.Errorf("applied_through went back: %v", moves)
			break
		}
	}
}

const empScope7, empScope8 = "site_id:7,tenant_id:42", "site_id:8,tenant_id:42"

func TestFeedChangesRules(t *testing.T) {
	r := newChangesRun(t, 5000)
	r.start()
	if _, why, _ := r.feedState(); !strings.Contains(why, "never been fed") {
		t.Errorf("a first start marks since_changes for a rebuild; rebuild = %q", why)
	}
	var hash string
	r.su.QueryRow(`SELECT data->>'hash' FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'config_hash'`).Scan(&hash)
	if hash != r.cfg.Hash(r.cat.tables) {
		t.Errorf("config hash = %q", hash)
	}

	// A child inserted before its parent in one transaction: the parent
	// is written first and the child takes its scope.
	tx, err := r.su.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`SET LOCAL session_replication_role = replica`,
		`INSERT INTO training_records (id, employee_id, course, score) VALUES (u(100), u(100), 'Rigging', 80)`,
		`INSERT INTO employees (id, tenant_id, site_id, first_name, password_hash) VALUES (u(100), 42, 7, 'Eve', 'secret')`,
	} {
		if _, err := tx.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	r.waitFor("the new employee", func() bool { _, ok := r.entry("training_records", uid(100)); return ok })
	emp, _ := r.entry("employees", uid(100))
	rec, _ := r.entry("training_records", uid(100))
	if emp.scope != empScope7 || emp.version != r.readerVersion("employees", uid(100)) || emp.edits != 1 {
		t.Errorf("employee entry = %+v", emp)
	}
	if rec.scope != empScope7 || rec.parent != uid(100) || rec.version != r.readerVersion("training_records", uid(100)) {
		t.Errorf("child entry = %+v", rec)
	}
	if !(emp.position < rec.position) || emp.txn != rec.txn || emp.txn != emp.position {
		t.Errorf("parent at %d, child at %d, txn %d/%d: the parent goes first and both share the txn", emp.position, rec.position, emp.txn, rec.txn)
	}

	// An excluded column changes nothing.
	r.exec(`UPDATE employees SET password_hash = 'other' WHERE id = u(100)`)
	r.settle()
	if again, _ := r.entry("employees", uid(100)); again.position != emp.position {
		t.Errorf("an excluded column moved the entry: %+v", again)
	}

	// A scope move: the old scope's row is deleted, the live row moves,
	// and the child follows its parent.
	r.exec(`UPDATE employees SET site_id = 8 WHERE id = u(100)`)
	r.waitFor("the move", func() bool { e, _ := r.entry("employees", uid(100)); return e.scope == empScope8 })
	if !r.deletedIn("employees", uid(100), empScope7) || !r.deletedIn("training_records", uid(100), empScope7) {
		t.Error("the old scope's rows are not marked deleted")
	}
	if c, _ := r.entry("training_records", uid(100)); c.scope != empScope8 {
		t.Errorf("child after the parent's move = %+v", c)
	}

	// A delete on REPLICA IDENTITY DEFAULT carries only the key, which is
	// enough; the deleted row keeps its scope.
	r.exec(`DELETE FROM training_records WHERE id = u(100)`)
	r.waitFor("the child delete", func() bool { _, ok := r.entry("training_records", uid(100)); return !ok })
	if !r.deletedIn("training_records", uid(100), empScope8) {
		t.Error("the deleted child keeps its scope")
	}
	// A primary key change on the default identity.
	r.exec(`INSERT INTO training_records (id, employee_id, course) VALUES (u(101), u(100), 'Hoist')`)
	r.waitFor("the second child", func() bool { _, ok := r.entry("training_records", uid(101)); return ok })
	r.exec(`UPDATE training_records SET id = u(102) WHERE id = u(101)`)
	r.waitFor("the new key", func() bool { _, ok := r.entry("training_records", uid(102)); return ok })
	if _, ok := r.entry("training_records", uid(101)); ok || !r.deletedIn("training_records", uid(101), empScope8) {
		t.Error("the old key is not deleted")
	}

	// TRUNCATE marks every row of the table deleted. The seeded rows
	// were never fed (that is the rebuild's job), so the test adds two.
	r.exec(`INSERT INTO shift_types VALUES (u(200), 42, 'Early'), (u(201), 43, 'Late')`)
	r.waitFor("the shift types", func() bool { _, ok := r.entry("shift_types", uid(201)); return ok })
	r.exec(`TRUNCATE shift_types`)
	r.waitFor("the truncate", func() bool {
		var n int
		r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'shift_types' AND NOT deleted`).Scan(&n)
		return n == 0
	})
	if !r.deletedIn("shift_types", uid(200), "tenant_id:42") || !r.deletedIn("shift_types", uid(201), "tenant_id:43") {
		t.Error("truncated rows are not marked deleted under their scopes")
	}

	r.settle()
	r.checkInvariants()
}

// A source transaction larger than a batch: applied in several commits,
// with applied_through moving once, at the end. Failed commits (mid
// batch, and the final one) replay the transaction without duplicating
// what committed.
func TestFeedChangesBatchesAndCrashes(t *testing.T) {
	const rows, batch = 20000, 1000
	r := newChangesRun(t, batch)
	r.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) SELECT u(100000 + g), 42, 7, 'bulk' FROM generate_series(1, $1) g`, rows)
	r.start()
	r.exec(`UPDATE employees SET title = 'seed' WHERE first_name = 'bulk'`)
	r.waitFor("the seed update", func() bool { e, ok := r.entry("employees", uid(100000+rows)); return ok && e.edits == 1 })
	r.settle()
	r.checkInvariants()

	// check: every bulk row was written exactly once by the last update,
	// at contiguous positions after before.
	check := func(label string, before int64) {
		t.Helper()
		var n int
		var lo, hi sql.NullInt64
		if err := r.su.QueryRow(`SELECT count(*), min(position), max(position) FROM since.since_changes
			WHERE source_table = 'employees' AND position > $2
			  AND doc_id IN (SELECT u(100000 + g)::text FROM generate_series(1, $1) g)`, rows, before).Scan(&n, &lo, &hi); err != nil {
			t.Fatal(err)
		}
		if n != rows || hi.Int64-lo.Int64+1 != rows {
			t.Errorf("%s: %d rows written at %d..%d; want %d, live, at contiguous positions", label, n, lo.Int64, hi.Int64, rows)
		}
		r.checkInvariants()
	}
	update := func(label, title string) {
		t.Helper()
		before, _ := r.counters()
		r.exec(`UPDATE employees SET title = $1 WHERE first_name = 'bulk'`, title)
		r.waitFor(label, func() bool {
			_, applied := r.counters()
			return applied >= before+rows
		})
		r.settle()
		check(label, before)
	}

	// One transaction, several batches, applied_through moved once.
	moves := len(r.store.appliedMoves())
	update("plain", "one")
	r.store.mu.Lock()
	batches, failed := r.store.lastBatches, r.store.failed
	r.store.mu.Unlock()
	// settle added two marker transactions after the update.
	if got := len(r.store.appliedMoves()) - moves; got != 3 {
		t.Errorf("applied_through moved %d times for the update and two markers, want 3", got)
	}
	_ = batches

	// A crash in the middle: the third commit fails, the session ends,
	// the next one replays the transaction.
	r.store.arm(3, false)
	update("mid-batch crash", "two")
	// A crash before confirming: the commit that moves applied_through
	// fails after every batch committed.
	r.store.arm(0, true)
	update("final commit crash", "three")
	r.store.mu.Lock()
	if r.store.failed-failed != 2 {
		t.Errorf("%d injected failures happened, want 2", r.store.failed-failed)
	}
	r.store.mu.Unlock()
}

// The batch count of one large transaction, measured without markers.
func TestFeedChangesBatchCount(t *testing.T) {
	const rows, batch = 5000, 1000
	r := newChangesRun(t, batch)
	r.start()
	r.settle()
	before, _ := r.counters()
	r.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) SELECT u(300000 + g), 42, 8, 'many' FROM generate_series(1, $1) g`, rows)
	r.waitFor("the insert", func() bool { _, applied := r.counters(); return applied >= before+rows })
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	if r.store.lastBatches < rows/batch {
		t.Errorf("%d commits carried %d rows in batches of %d", r.store.lastBatches, rows, batch)
	}
}

// A slot lost under the feed: since_changes resumes from the new slot,
// marked as needing a rebuild, with no epoch of its own to rotate.
func TestFeedChangesSlotLostMarksRebuild(t *testing.T) {
	r := newChangesRun(t, 5000)
	r.start()
	// Clear the first start's mark, as a rebuild would.
	r.exec(`DELETE FROM since.since_changes WHERE source_table = '~since' AND doc_id = $1`, changes.DocRebuild)
	r.settle()
	r.stop()
	r.exec(`SELECT pg_drop_replication_slot($1)`, r.slot)
	r.exec(`INSERT INTO shift_types VALUES (u(400), 42, 'Lost')`)
	r.start()
	_, why, _ := r.feedState()
	if !strings.Contains(why, "slot is past") {
		t.Errorf("rebuild = %q, want the lost-slot reason", why)
	}
	r.settle()
	if _, why2, _ := r.feedState(); why2 != why {
		t.Errorf("the rebuild mark must stay until the rebuild clears it: %q", why2)
	}
	r.checkInvariants()
}

// A standby does not stream while another instance holds the lease, and
// takes over when it is released.
func TestFeedChangesWaitsForTheLease(t *testing.T) {
	r := newChangesRun(t, 5000)
	if _, ok, err := r.pg.Acquire(context.Background(), "other", time.Minute); !ok || err != nil {
		t.Fatalf("acquire as other: %v %v", ok, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.done = cancel, make(chan error, 1)
	f := NewFeed(r.cat, r.cfg, r.d, NewReader(r.cat, r.cfg), r.jstore, quietLog())
	f.WriteChanges(r.store, "feed-test")
	go func() { r.done <- f.Run(ctx) }()
	t.Cleanup(r.stop)
	time.Sleep(time.Second)
	if _, _, ok := r.feedState(); ok {
		t.Fatal("the standby wrote since_changes while another instance held the lease")
	}
	if err := r.pg.Release(context.Background(), "other"); err != nil {
		t.Fatal(err)
	}
	r.waitStreaming()
}

// The visibility wait returns at once for a committed transaction and
// gives up after the transaction limit for one still running.
func TestFeedChangesVisibilityWait(t *testing.T) {
	r := newChangesRun(t, 5000)
	side := &changeSide{txLimit: 300 * time.Millisecond, log: quietLog()}
	ctx := context.Background()
	var done uint32
	if err := r.su.QueryRow(`SELECT (pg_current_xact_id()::text::bigint % 4294967296)::bigint`).Scan(&done); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	if err := side.waitVisible(ctx, r.cat.db, done); err != nil || time.Since(began) > 200*time.Millisecond {
		t.Errorf("committed: %v after %v", err, time.Since(began))
	}
	tx, err := r.su.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var open uint32
	if err := tx.QueryRow(`SELECT (pg_current_xact_id()::text::bigint % 4294967296)::bigint`).Scan(&open); err != nil {
		t.Fatal(err)
	}
	began = time.Now()
	if err := side.waitVisible(ctx, r.cat.db, open); err != nil || time.Since(began) < 300*time.Millisecond {
		t.Errorf("running: %v after %v; want no error after the limit", err, time.Since(began))
	}
	if !side.waitLogged {
		t.Error("the give-up was not logged")
	}
}
