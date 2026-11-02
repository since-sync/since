package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/observe"
)

// Unit tests of the since_changes side, without a database.

func TestFullXID(t *testing.T) {
	for _, c := range []struct {
		xid  uint32
		xmax uint64
		want uint64
	}{
		{100, 200, 100},                              // high half 0
		{100, 5<<32 | 200, 5<<32 | 100},              // same high half
		{4294967200, 5<<32 | 50, 4<<32 | 4294967200}, // before the wrap: previous high half
		{50, 5<<32 | 50, 4<<32 | 50},                 // at xmax's low half: previous high half
		{4294967295, 4294967295, 4294967295},         // high half 0 never goes negative
		{7, 1 << 32, 7},                              // xmax at the start of a high half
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

func (s *leaseStore) Release(context.Context, string) error { return nil }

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
	side := &changeSide{store: st, owner: "me", lease: time.Hour, renew: 5 * time.Millisecond, txLimit: time.Hour, log: quietLog(), held: true}
	ctx, stop := context.WithCancelCause(context.Background())
	defer stop(nil)
	tx, err := side.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go side.keep(ctx)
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

// A renewal that finds the lease gone ends the session with ErrLeaseLost
// and marks the lease as not held, so the next session acquires it again;
// the renewal itself lives on with the process.
func TestLeaseLostEndsSession(t *testing.T) {
	st := &leaseStore{renewOK: false}
	side := &changeSide{store: st, owner: "me", lease: time.Hour, renew: 5 * time.Millisecond, txLimit: time.Hour, log: quietLog(), held: true}
	process, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx, stop := context.WithCancelCause(process)
	side.attach(stop)
	go side.keep(process)
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("session not ended")
	}
	if !errors.Is(context.Cause(ctx), changes.ErrLeaseLost) {
		t.Errorf("cause = %v", context.Cause(ctx))
	}
	if side.holding() {
		t.Error("the lease is still marked held")
	}
	// Not held: no more renewals until it is acquired again.
	time.Sleep(20 * time.Millisecond)
	r, _ := st.count()
	time.Sleep(50 * time.Millisecond)
	if r2, _ := st.count(); r2 != r {
		t.Errorf("%d renewals of a lease not held", r2-r)
	}
}

// nodeStore is a store over a lease row that a failover can move to
// another node: Begin checks owner and expiry against the row the current
// node holds, as the Postgres fence does.
type nodeStore struct {
	changes.Store
	mu       sync.Mutex
	node     *leaseRow
	acquires int
}

type leaseRow struct {
	owner      string
	expires    time.Time
	generation int64
}

func (s *nodeStore) Acquire(_ context.Context, owner string, ttl time.Duration) (changes.Lease, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.node
	if row.owner != owner && row.expires.After(time.Now()) {
		return changes.Lease{}, false, nil
	}
	s.acquires++
	row.owner, row.expires = owner, time.Now().Add(ttl)
	row.generation++
	return changes.Lease{Owner: owner, Generation: row.generation, Expires: row.expires}, true, nil
}

func (s *nodeStore) Renew(_ context.Context, owner string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.node.owner != owner || !s.node.expires.After(time.Now()) {
		return false, nil
	}
	s.node.expires = time.Now().Add(ttl)
	return true, nil
}

func (s *nodeStore) Release(context.Context, string) error { return nil }

func (s *nodeStore) Begin(_ context.Context, owner string) (changes.WriteTx, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.node.owner != owner || !s.node.expires.After(time.Now()) {
		return nil, changes.ErrLeaseLost
	}
	return &countingTx{s: &leaseStore{}}, nil
}

// failover moves the store to another node holding a copy of the lease
// row, as replication left it.
func (s *nodeStore) failover() *leaseRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := *s.node
	s.node = &copied
	return s.node
}

// The lease is acquired once per process: a session that reconnects, to
// the same node or to another node after a failover (owner unchanged,
// expiry valid), keeps it, and the fence still holds there. Only a lease
// found lost is acquired again, as a new generation.
func TestLeaseHeldAcrossReconnects(t *testing.T) {
	st := &nodeStore{node: &leaseRow{}}
	side := &changeSide{store: st, owner: "me", lease: time.Minute, renew: time.Hour, txLimit: time.Hour, log: quietLog()}
	ctx := context.Background()
	begin := func() error {
		tx, err := side.Begin(ctx)
		if err == nil {
			tx.Rollback(ctx)
		}
		return err
	}
	if err := side.hold(ctx); err != nil {
		t.Fatal(err)
	}
	if err := begin(); err != nil {
		t.Fatalf("first session: %v", err)
	}
	// Three reconnects, the last after a failover to another node.
	for i := range 3 {
		if i == 2 {
			st.failover()
		}
		if err := side.hold(ctx); err != nil {
			t.Fatal(err)
		}
		if err := begin(); err != nil {
			t.Fatalf("reconnect %d: %v", i+1, err)
		}
	}
	if st.acquires != 1 || st.node.generation != 1 {
		t.Fatalf("%d acquisitions, generation %d, after reconnects; want 1 and 1", st.acquires, st.node.generation)
	}
	// Another instance takes the lease on the new node: the fence refuses
	// this one, which acquires again once the lease is free.
	st.mu.Lock()
	st.node.owner, st.node.expires = "other", time.Now().Add(-time.Second)
	st.mu.Unlock()
	if err := begin(); !errors.Is(err, changes.ErrLeaseLost) {
		t.Fatalf("Begin under another owner = %v, want ErrLeaseLost", err)
	}
	side.lost()
	if err := side.hold(ctx); err != nil {
		t.Fatal(err)
	}
	if err := begin(); err != nil {
		t.Fatalf("after acquiring again: %v", err)
	}
	if st.acquires != 2 || st.node.generation != 2 {
		t.Fatalf("%d acquisitions, generation %d; want 2 and 2", st.acquires, st.node.generation)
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

// The rebuild-needed event is reported once per start, however many
// sessions find the mark, and says what happens and what to do.
func TestRebuildNeededOncePerStart(t *testing.T) {
	obs := observe.New(quietLog(), nil)
	f := &Feed{cfg: &config.Config{}, log: quietLog(), Observe: obs}
	f.rebuildNeeded("the slot was lost", "0/1", true)
	f.rebuildNeeded("the slot was lost", "0/1", true)
	if n := obs.Metrics().Value("since_critical_events_total", "kind", string(observe.RebuildNeeded)); n != 1 {
		t.Errorf("%v rebuild-needed events, want 1", n)
	}
	// A first-ever start is expected: logged, never a critical event.
	obs = observe.New(quietLog(), nil)
	f = &Feed{cfg: &config.Config{}, log: quietLog(), Observe: obs}
	f.rebuildNeeded(neverFedReason, "0/1", false)
	if n := obs.Metrics().Value("since_critical_events_total", "kind", string(observe.RebuildNeeded)); n != 0 {
		t.Errorf("%v critical events for a first start, want 0", n)
	}
	for _, want := range []string{"next start", "keep their cursors", "since rebuild"} {
		if !strings.Contains(RebuildNeededMessage, want) {
			t.Errorf("the message lacks %q", want)
		}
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
	// plans lists when each plan's read transaction began, finals when
	// each commit that moved applied_through ended.
	plans, finals []time.Time
	// stopAfter calls onStop once, right after the Nth commit that wrote
	// entries (counted from killAfter): a process killed between two
	// batches.
	stopAfter, stopped int
	onStop             func()
}

// killAfter arms the store to call stop after the nth commit that writes
// entries.
func (s *faultStore) killAfter(n int, stop func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopAfter, s.stopped, s.onStop = n, 0, stop
}

func (s *faultStore) BeginRead(ctx context.Context) (changes.ReadTx, error) {
	s.mu.Lock()
	s.plans = append(s.plans, time.Now())
	s.mu.Unlock()
	return s.Store.BeginRead(ctx)
}

// timings returns the plan starts and final commits recorded so far.
func (s *faultStore) timings() (plans, finals []time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.plans...), append([]time.Time(nil), s.finals...)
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
		if s.stopAfter > 0 {
			if s.stopped++; s.stopped == s.stopAfter {
				s.onStop()
			}
		}
	}
	if t.applied > 0 {
		s.applied = append(s.applied, t.applied)
		s.finals = append(s.finals, time.Now())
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
	slot   string
	cancel context.CancelFunc
	done   chan error
	feed   *Feed
	// log is the feed's log; nil discards it.
	log *slog.Logger
}

func newChangesRun(t *testing.T, batchRows int) *changesRun {
	t.Helper()
	return newChangesRunWith(t, fmt.Sprintf(`"batchRows": %d`, batchRows))
}

// newChangesRunWith is newChangesRun with the given members of the
// changes section.
func newChangesRunWith(t *testing.T, changesSection string) *changesRun {
	t.Helper()
	d, su := changesDatabase(t)
	slot := fmt.Sprintf("since_test_%d", rand.Int63())
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { %s },`, slot, changesSection), 1)
	cfg := testConfig(t, src)
	cat, err := Open(context.Background(), d, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	pg := cat.ChangeStore(cfg.Changes.Lease())
	r := &changesRun{t: t, d: d, su: su, cfg: cfg, cat: cat, pg: pg, store: &faultStore{Store: pg}, slot: slot}
	return r
}

func (r *changesRun) start() {
	r.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.done = make(chan error, 1)
	r.begin(ctx)
	r.waitStreaming()
}

// begin starts the feed without waiting for it to stream.
func (r *changesRun) begin(ctx context.Context) {
	log := r.log
	if log == nil {
		log = quietLog()
	}
	f := NewFeed(r.cat, r.cfg, r.d, NewReader(r.cat, r.cfg), log)
	f.StatusInterval = 200 * time.Millisecond
	f.MinBackoff = 10 * time.Millisecond
	f.MaxBackoff = 50 * time.Millisecond
	f.WriteChanges(r.store, "feed-test")
	r.feed = f
	go func() { r.done <- f.Run(ctx) }()
	r.t.Cleanup(r.stop)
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
	// A first start is a first setup: the rebuild fills since_changes
	// with the rows already in the tables before the feed streams, clears
	// its mark and records where it ended.
	if res := r.feed.lastRebuild(); res.Reason != changes.RebuildNeverFed || !res.FirstSetup || res.Written == 0 {
		t.Errorf("first start rebuild %+v", res)
	}
	if _, why, _ := r.feedState(); why != "" {
		t.Errorf("the rebuild mark is still set after the first setup: %q", why)
	}
	if e, ok := r.entry("employees", uid(1)); !ok || e.scope != empScope7 || e.version != r.readerVersion("employees", uid(1)) {
		t.Errorf("a seeded row after the first setup: %+v %v", e, ok)
	}
	var setupEnd int64
	r.su.QueryRow(`SELECT (data->>'n')::bigint FROM since.since_changes WHERE source_table = '~since' AND doc_id = $1`, changes.DocSetupEnd).Scan(&setupEnd)
	if pos, _ := r.counters(); setupEnd == 0 || setupEnd != pos {
		t.Errorf("setup end %d, counter %d", setupEnd, pos)
	}
	if hashes := r.storedHashes(); !maps.Equal(hashes, r.cfg.Hash(r.cat.tables)) {
		t.Errorf("config hashes = %v", hashes)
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

	// TRUNCATE marks every row of the table deleted, the seeded rows the
	// first setup wrote and two more.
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

	// Idle again: a keepalive finds nothing in flight, and the feed is
	// caught up with nothing unapplied.
	r.waitFor("caught up", r.feed.CaughtUp)
	if at, ok := r.feed.OldestUnapplied(); ok {
		t.Errorf("caught up with a transaction unapplied since %v", at)
	}
	if commit, applied := r.feed.LastApplied(); commit.IsZero() || applied.Before(commit) {
		t.Errorf("last applied commit %v at %v", commit, applied)
	}
}

// The feed's progress: behind from a BEGIN until its transaction is
// applied, caught up at a keepalive that finds nothing in flight, and no
// longer known to be caught up once the session ends.
func TestFeedProgress(t *testing.T) {
	f := &Feed{progress: newProgress()}
	if f.CaughtUp() || f.LastKeepalive().IsZero() {
		t.Fatal("a new feed is not caught up, and its keepalive clock starts at once")
	}
	f.progress.keepalive(true)
	if !f.CaughtUp() {
		t.Fatal("an idle keepalive did not make the feed caught up")
	}
	at := time.Now().Add(-time.Minute)
	f.progress.began(at)
	if got, ok := f.OldestUnapplied(); f.CaughtUp() || !ok || !got.Equal(at) {
		t.Fatalf("after BEGIN: caught up %v, oldest %v %v", f.CaughtUp(), got, ok)
	}
	// A keepalive inside the transaction changes nothing.
	f.progress.keepalive(false)
	if f.CaughtUp() {
		t.Fatal("caught up inside a transaction")
	}
	f.progress.applied()
	if _, ok := f.OldestUnapplied(); ok || f.CaughtUp() {
		t.Fatal("applied: nothing unapplied, caught up only at the next keepalive")
	}
	if commit, _ := f.LastApplied(); !commit.Equal(at) {
		t.Fatalf("last applied commit %v", commit)
	}
	f.progress.keepalive(true)
	f.progress.down()
	if f.CaughtUp() {
		t.Fatal("still caught up after the session ended")
	}
	f.progress.rebuildFrom = at
	if got, ok := f.OldestUnapplied(); !ok || !got.Equal(at) {
		t.Fatalf("a running rebuild is the oldest unapplied: %v %v", got, ok)
	}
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
// with every cursor still valid, after a rebuild that recovers what
// the lost slot never delivered.
func TestFeedChangesSlotLostRebuilds(t *testing.T) {
	r := newChangesRun(t, 5000)
	r.start()
	r.settle()
	r.stop()
	r.exec(`SELECT pg_drop_replication_slot($1)`, r.slot)
	r.exec(`INSERT INTO shift_types VALUES (u(400), 42, 'Lost')`)
	r.start()
	if res := r.feed.lastRebuild(); !strings.Contains(res.Reason, "replication slot ahead of recorded feed position") || res.FirstSetup {
		t.Errorf("rebuild %+v, want the lost-slot reason", res)
	}
	if _, why, _ := r.feedState(); why != "" {
		t.Errorf("the rebuild mark is still set: %q", why)
	}
	if _, ok := r.entry("shift_types", uid(400)); !ok {
		t.Error("the row written while the slot was gone has no entry")
	}
	r.settle()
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
	f := NewFeed(r.cat, r.cfg, r.d, NewReader(r.cat, r.cfg), quietLog())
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

// bulkRow is one entry of the large-transaction test, positions relative
// to the counter before the transaction.
type bulkRow struct {
	deleted         bool
	position, txn   int64
	version, parent string
}

// bulkRows reads the entries of the bulk employees and their training
// records written after base, by table, document and whether deleted (a
// move writes one of each), so a move and the move back compare.
func (r *changesRun) bulkRows(base int64) map[string]bulkRow {
	r.t.Helper()
	rows, err := r.su.Query(`SELECT source_table, doc_id, scope, deleted, position - $1, txn - $1, coalesce(version, ''), coalesce(parent, '')
		FROM since.since_changes WHERE source_table IN ('employees', 'training_records') AND position > $1`, base)
	if err != nil {
		r.t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]bulkRow{}
	for rows.Next() {
		var table, doc, scope string
		var b bulkRow
		if err := rows.Scan(&table, &doc, &scope, &b.deleted, &b.position, &b.txn, &b.version, &b.parent); err != nil {
			r.t.Fatal(err)
		}
		out[fmt.Sprintf("%s/%s/deleted:%v", table, doc, b.deleted)] = b
	}
	if err := rows.Err(); err != nil {
		r.t.Fatal(err)
	}
	return out
}

// A source transaction of 100,000 rows under a 3 s lease and batches of
// 5,000: its plan runs outside the fence, so it applies however long
// planning takes. 5,000 of the rows are parents that move scope, each
// with a scopeFk child that follows; the rest change in place. A crash
// after half the batches is followed by a replay that leaves the rows and
// positions a clean run leaves, and the replay, which reads the children
// of every changed parent (in batches), takes no longer than the clean
// run.
//
// Only 5,000 parents move because the old journal's feed, which runs
// beside since_changes until step 8, reads each moving parent's children
// with a query of its own.
func TestFeedChangesLargeTransactionShortLease(t *testing.T) {
	if testing.Short() {
		t.Skip("writes over 300,000 entries")
	}
	const rows, parents = 100000, 5000
	r := newChangesRunWith(t, `"batchRows": 5000, "leaseSeconds": 3`)
	r.start()
	wait := func(label string, target int64) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Minute)
		for {
			if _, applied := r.counters(); applied >= target {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: not applied in time", label)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// The rows and the children arrive in one transaction: the first
	// 5,000 employees ('bulkp') have a training record each.
	base, _ := r.counters()
	tx, err := r.su.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		fmt.Sprintf(`INSERT INTO employees (id, tenant_id, site_id, first_name) SELECT u(500000 + g), 42, 7, CASE WHEN g <= %d THEN 'bulkp' ELSE 'bulk' END FROM generate_series(1, %d) g`, parents, rows),
		fmt.Sprintf(`INSERT INTO training_records (id, employee_id, course) SELECT u(500000 + g), u(500000 + g), 'bulk' FROM generate_series(1, %d) g`, parents),
	} {
		if _, err := tx.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	wait("the insert", base+rows+parents)
	seeded := r.bulkRows(base)

	// change sets every bulk employee's title and moves the parents to
	// site, one row at a time in key order, so two changes touch the rows
	// in the same order and plan the same writes. The children follow
	// their parents.
	change := func(title string, site int) int64 {
		t.Helper()
		before, _ := r.counters()
		r.exec(fmt.Sprintf(`DO $$
			DECLARE k uuid;
			BEGIN
				FOR k IN SELECT id FROM employees WHERE first_name IN ('bulk', 'bulkp') ORDER BY id LOOP
					UPDATE employees SET title = %s, site_id = CASE WHEN first_name = 'bulkp' THEN %d ELSE site_id END WHERE id = k;
				END LOOP;
			END $$`, title, site))
		return before
	}
	// Each change: a moving parent's old row marked and its new row
	// written, the same for its child, and one row for the others.
	const writes = 4*parents + (rows - parents)
	duration := func(plansBefore int) time.Duration {
		t.Helper()
		plans, finals := r.store.timings()
		if len(plans) <= plansBefore || len(finals) == 0 {
			t.Fatalf("no plan or final commit recorded")
		}
		return finals[len(finals)-1].Sub(plans[len(plans)-1])
	}

	// A clean run.
	plans, _ := r.store.timings()
	b1 := change("'moved'", 8)
	wait("the clean change", b1+writes)
	clean := duration(len(plans))
	first := r.bulkRows(b1)

	// The mirror change back to the seeded rows, with the commit after
	// half the batches failing.
	plans, _ = r.store.timings()
	r.store.arm(writes/5000/2+1, false)
	b2 := change("NULL", 7)
	wait("the replayed change", b2+writes)
	replay := duration(len(plans))
	r.store.mu.Lock()
	failed := r.store.failed
	r.store.mu.Unlock()
	if failed != 1 {
		t.Fatalf("%d injected failures, want 1", failed)
	}
	second := r.bulkRows(b2)
	if p, a := r.counters(); p != b2+writes || a != p {
		t.Errorf("counter %d, applied_through %d; want both %d", p, a, b2+writes)
	}

	// The replay leaves what the clean run left: every row at the same
	// relative position, deleted or live alike, in the same transaction;
	// the live rows have their seeded versions back.
	if len(first) != rows+3*parents {
		t.Fatalf("the clean run left %d rows, want %d", len(first), rows+3*parents)
	}
	diff := 0
	for k, want := range first {
		got, ok := second[k]
		if ok && !got.deleted {
			if s := seeded[k]; got.version != s.version {
				t.Errorf("%s: version %q after the change back, seeded %q", k, got.version, s.version)
			}
		}
		got.version, want.version = "", ""
		if !ok || got != want {
			if diff++; diff <= 5 {
				t.Errorf("%s: replayed %+v (present %v), clean run %+v", k, got, ok, want)
			}
		}
	}
	if diff > 0 || len(second) != len(first) {
		t.Fatalf("%d rows differ; %d rows after the replay, %d after the clean run", diff, len(second), len(first))
	}
	t.Logf("clean run %v, replay %v", clean.Round(time.Millisecond), replay.Round(time.Millisecond))
	if replay > clean {
		t.Errorf("the replay took %v, longer than the clean run's %v", replay, clean)
	}
	r.checkInvariants()
}

// storedHashes reads the per-table hashes the change table keeps.
func (r *changesRun) storedHashes() map[string]string {
	r.t.Helper()
	var data []byte
	if err := r.su.QueryRow(`SELECT data FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'config_hash'`).Scan(&data); err != nil {
		r.t.Fatalf("config_hash: %v", err)
	}
	hashes, err := changes.DecodeConfigHash(data)
	if err != nil {
		r.t.Fatal(err)
	}
	return hashes
}

// planRecorder keeps the plans auto_explain sends to the client as
// notices: every statement the applier runs, as the server planned it.
type planRecorder struct {
	mu    sync.Mutex
	plans []string
}

func (r *planRecorder) notice(e *pq.Error) {
	if strings.Contains(e.Message, "Query Text:") {
		r.mu.Lock()
		r.plans = append(r.plans, e.Message)
		r.mu.Unlock()
	}
}

func (r *planRecorder) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.plans
	r.plans = nil
	return p
}

// applierPlanConfig is the configuration of the plan tests: two scoped
// tables with a scopeFk child each.
func applierPlanConfig() *config.Config {
	both := map[string]bool{"tenant_id": true, "site_id": true}
	return &config.Config{Tables: map[string]config.Table{
		"employees":        {Scopes: both},
		"training_records": {ScopeFk: map[string]string{"employee_id": "employees"}},
		"kits":             {Scopes: map[string]bool{"tenant_id": true}},
		"kit_parts":        {ScopeFk: map[string]string{"kit_id": "kits"}},
	}}
}

// fillChanges writes n entries the way a busy since_changes holds them:
// half employees over 200 sites, half training records under them, one
// in ten deleted, positions 1..n; and a small kits table with parts. The
// counters stand at n.
func fillChanges(t *testing.T, su *sql.DB, n int) {
	t.Helper()
	half := n / 2
	for _, q := range []string{
		fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, deleted)
		  SELECT 'employees', 'e' || g, 'site_id:' || (g %% 200) || ',tenant_id:42', 'h:0', 1, g, g, g %% 10 = 0
		  FROM generate_series(1, %d) g`, half),
		fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, parent, deleted)
		  SELECT 'training_records', 't' || g, 'site_id:' || (g %% 200) || ',tenant_id:42', 'h:0', 1, %d + g, %d + g, 'e' || g, g %% 10 = 0
		  FROM generate_series(1, %d) g`, half, half, n-half-60),
		fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, deleted)
		  SELECT 'kits', 'k' || g, 'tenant_id:42', 'h:0', 1, %d + g, %d + g, false FROM generate_series(1, 10) g`, n-60, n-60),
		fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, parent, deleted)
		  SELECT 'kit_parts', 'p' || g, 'tenant_id:42', 'h:0', 1, %d + g, %d + g, 'k' || (g %% 10 + 1), false FROM generate_series(1, 50) g`, n-50, n-50),
		fmt.Sprintf(`UPDATE since.since_changes SET data = '{"n": %d}' WHERE source_table = '~since' AND doc_id IN ('position', 'applied_through')`, n),
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// applierWork is one round of the applier's work against the filled
// table, each query kind at least once: moves (Children), children under
// parents outside the transaction (Lookup of the parents), deletes, new
// rows, then a truncate of a parent table (ScopedChildren and
// MarkTableDeleted). from is the first employee number it touches.
func applierWork(t *testing.T, a *apply.Applier, src apply.Source, from int, feed *int) {
	t.Helper()
	ctx := context.Background()
	var list []apply.Change
	for i := from; i < from+50; i++ {
		e := fmt.Sprintf("e%d", i)
		list = append(list,
			apply.Change{Table: "employees", Op: apply.Update, OldKey: e, Key: e, Values: map[string]any{"id": e, "tenant_id": int64(42), "site_id": int64(900 + i%3)}},
			apply.Change{Table: "training_records", Op: apply.Insert, Key: fmt.Sprintf("n%d", i), Values: map[string]any{"id": fmt.Sprintf("n%d", i), "employee_id": fmt.Sprintf("e%d", i+1000)}},
			apply.Change{Table: "employees", Op: apply.Delete, OldKey: fmt.Sprintf("e%d", i+2000)},
			apply.Change{Table: "employees", Op: apply.Insert, Key: fmt.Sprintf("x%d", i), Values: map[string]any{"id": fmt.Sprintf("x%d", i), "tenant_id": int64(42), "site_id": int64(7)}},
		)
	}
	for _, txn := range []apply.Txn{{Changes: list}, {Changes: []apply.Change{{Table: "kits", Op: apply.Truncate}}}} {
		*feed++
		txn.CommitAt, txn.FeedPosition = at, fmt.Sprintf("0/%X", *feed)
		if _, _, err := a.Apply(ctx, src, txn); err != nil {
			t.Fatal(err)
		}
	}
}

// checkPlans fails on any plan that reads since_changes without an index,
// and returns one line per statement kind: its first words and the scans
// its plan uses.
func checkPlans(t *testing.T, what string, plans []string) []string {
	t.Helper()
	seen := map[string]string{}
	var order []string
	for _, p := range plans {
		_, plan, _ := strings.Cut(p, "Query Text:")
		text := strings.Join(strings.Fields(plan), " ")
		if !strings.Contains(p, "since_changes") {
			continue
		}
		if strings.Contains(plan, "Seq Scan on since_changes") {
			t.Errorf("%s: a statement reads since_changes in full:\n%s", what, p)
		}
		var scans []string
		for _, line := range strings.Split(plan, "\n") {
			line = strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(line), "->"))
			if strings.Contains(line, "Scan") {
				if i := strings.Index(line, "  ("); i > 0 {
					line = line[:i]
				}
				scans = append(scans, strings.TrimSpace(line))
			}
		}
		// The statement's head and its WHERE clause name it.
		key := text[:min(len(text), 40)]
		if i := strings.Index(text, " WHERE "); i > 0 {
			key += " ..." + text[i:min(len(text), i+90)]
		}
		if _, ok := seen[key]; !ok {
			order = append(order, key)
		}
		seen[key] = strings.Join(slices.Compact(scans), "; ")
	}
	out := make([]string, 0, len(order))
	for _, k := range order {
		out = append(out, k+" => "+seen[k])
	}
	return out
}

// The applier's per-batch queries (Lookup, Children, ScopedChildren,
// CheckPlan, the bookkeeping and planning reads, the writes) each read
// since_changes on an index, at 100k and 1M entries, with fresh
// statistics and right after a churn burst the statistics have not seen
// (autovacuum off, no ANALYZE: the worst case of autovacuum lagging).
func TestApplierPlansUseIndexes(t *testing.T) {
	for _, n := range []int{100_000, 1_000_000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			d, su := storeDatabase(t, true)
			if _, err := su.Exec(`ALTER TABLE since.since_changes SET (autovacuum_enabled = false)`); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			fillChanges(t, su, n)
			if _, err := su.Exec(`ANALYZE since.since_changes`); err != nil {
				t.Fatal(err)
			}
			t.Logf("%d entries written and analyzed in %v", n, time.Since(start).Round(time.Millisecond))
			for _, q := range []string{
				`ALTER DATABASE ` + pq.QuoteIdentifier(d.Name) + ` SET session_preload_libraries = 'auto_explain'`,
				`ALTER DATABASE ` + pq.QuoteIdentifier(d.Name) + ` SET auto_explain.log_min_duration = 0`,
				`ALTER DATABASE ` + pq.QuoteIdentifier(d.Name) + ` SET auto_explain.log_level = 'notice'`,
			} {
				if _, err := su.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			rec := &planRecorder{}
			conn, err := pq.NewConnector(DSN(d))
			if err != nil {
				t.Fatal(err)
			}
			db := sql.OpenDB(pq.ConnectorWithNoticeHandler(conn, rec.notice))
			t.Cleanup(func() { db.Close() })
			s := NewStore(db, time.Minute)
			mustAcquire(t, s, "w", time.Minute)
			a := apply.New(applierPlanConfig(), nil, apply.Options{BatchRows: 100})
			src := ownerSource{s, "w"}
			feed := 0
			rec.take()
			applierWork(t, a, src, 100, &feed)
			for _, l := range checkPlans(t, "fresh statistics", rec.take()) {
				t.Logf("fresh: %s", l)
			}

			// A churn burst the statistics never saw: a fifth of the table
			// again, in new scopes and under new parents, and a tenth of the
			// existing rows moved to new positions.
			burst := n / 5
			for _, q := range []string{
				fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, deleted)
				  SELECT 'employees', 'b' || g, 'site_id:' || (5000 + g %% 50) || ',tenant_id:42', 'h:1', 1, %d + g, %d + g, false FROM generate_series(1, %d) g`, n, n, burst/2),
				fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, parent, deleted)
				  SELECT 'training_records', 'bt' || g, 'site_id:' || (5000 + g %% 50) || ',tenant_id:42', 'h:1', 1, %d + g, %d + g, 'b' || g, false FROM generate_series(1, %d) g`, n+burst/2, n+burst/2, burst/2),
				fmt.Sprintf(`UPDATE since.since_changes SET position = position + %d WHERE source_table = 'employees' AND doc_id LIKE 'e%%' AND position %% 10 = 3`, n+burst),
				fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, parent, deleted)
				  SELECT 'kit_parts', 'bp' || g, 'tenant_id:42', 'h:1', 1, %d + g, %d + g, 'k1', false FROM generate_series(1, 20) g`, 2*n+2*burst, 2*n+2*burst),
				fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, deleted)
				  VALUES ('kits', 'k1', 'tenant_id:42', 'h:1', 1, %d, %d, false) ON CONFLICT (source_table, doc_id, scope) DO UPDATE SET deleted = false, position = EXCLUDED.position`, 2*n+2*burst+21, 2*n+2*burst+21),
				fmt.Sprintf(`UPDATE since.since_changes SET data = '{"n": %d}' WHERE source_table = '~since' AND doc_id IN ('position', 'applied_through')`, 2*n+2*burst+21),
			} {
				if _, err := su.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			rec.take()
			var moves []apply.Change
			for i := 1; i <= 50; i++ {
				b := fmt.Sprintf("b%d", i)
				moves = append(moves,
					apply.Change{Table: "employees", Op: apply.Update, OldKey: b, Key: b, Values: map[string]any{"id": b, "tenant_id": int64(42), "site_id": int64(7)}},
					apply.Change{Table: "training_records", Op: apply.Insert, Key: "bn" + b, Values: map[string]any{"id": "bn" + b, "employee_id": fmt.Sprintf("b%d", i+100)}})
			}
			feed++
			if _, _, err := a.Apply(context.Background(), src, apply.Txn{Changes: moves, CommitAt: at, FeedPosition: fmt.Sprintf("0/%X", feed)}); err != nil {
				t.Fatal(err)
			}
			applierWork(t, a, src, 3000, &feed)
			for _, l := range checkPlans(t, "stale statistics", rec.take()) {
				t.Logf("stale: %s", l)
			}
		})
	}
}

// catchUpBudget bounds how long the feed takes to apply the backlog of a
// 40 s churn burst (about 7,300 positions) against 100k entries, with
// autovacuum kept off since_changes. Measured on a loaded two-core
// machine: 29.6 s to 34.1 s over three runs, and 33.1 s with an ANALYZE
// just before, so stale statistics cost nothing here; the time is the
// per-transaction cost of the feed, not its plans. 60 s is 1.5 times the
// burst itself: a feed slower than that could not keep up with this churn.
const catchUpBudget = 60 * time.Second

// The feed catches up after a 40 s churn burst it could not write (the
// lease row held, as a long write transaction would), with 100k entries
// in since_changes and no ANALYZE since they were written.
func TestCatchUpAfterChurnBurst(t *testing.T) {
	dbc, su := changesDatabase(t)
	for _, q := range crewSchema {
		if _, err := su.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	e := newE2EOn(t, dbc, su, crewCfg)
	fill := time.Now()
	for _, q := range []string{
		`ALTER TABLE since.since_changes SET (autovacuum_enabled = false)`,
		`INSERT INTO employees (id, tenant_id, site_id, first_name) SELECT u(5000000 + g), 42, 7 + g % 2, 'p' FROM generate_series(1, 50000) g`,
		`INSERT INTO training_records (id, employee_id, course) SELECT u(6000000 + g), u(5000000 + g), 'c' FROM generate_series(1, 50000) g`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	e.settleWithin(180 * time.Second)
	t.Logf("100k rows fed in %v", time.Since(fill).Round(time.Millisecond))
	var n int
	su.QueryRow(`SELECT count(*) FROM since.since_changes`).Scan(&n)
	if n < 100_000 {
		t.Fatalf("%d entries, want 100k", n)
	}
	thaw := freezeFeed(t, su)
	defer thaw()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { defer close(done); churn(t, su, 21, stop) }()
	time.Sleep(40 * time.Second)
	close(stop)
	<-done
	applied := func() (v int64) {
		su.QueryRow(`SELECT (data->>'n')::bigint FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'applied_through'`).Scan(&v)
		return v
	}
	before := applied()
	thaw()
	start := time.Now()
	e.settleWithin(2 * catchUpBudget)
	took := time.Since(start)
	t.Logf("caught up on a 40 s burst (%d positions) over %d entries in %v (budget %v)", applied()-before, n, took.Round(time.Millisecond), catchUpBudget)
	if took > catchUpBudget {
		t.Errorf("catch-up took %v, over the %v budget", took, catchUpBudget)
	}
}
