package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/since-sync/since/internal/config"
)

// feedRun owns one feed goroutine against a unique slot, in a database of
// its own, writing since_changes. The slot is dropped when the test ends.
type feedRun struct {
	t      *testing.T
	cat    *Catalog
	cfg    *config.Config
	dbc    *config.Database
	reader *Reader
	pg     *Store
	su     *sql.DB
	slot   string
	cancel context.CancelFunc
	done   chan error
}

func newFeedRun(t *testing.T) *feedRun {
	t.Helper()
	slot := fmt.Sprintf("since_test_%d", rand.Int63())
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q },`, slot), 1)
	cfg := testConfig(t, src)
	dbc, su := changesDatabase(t)
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	f := &feedRun{t: t, cat: cat, cfg: cfg, dbc: dbc, reader: NewReader(cat, cfg), pg: cat.ChangeStore(cfg.Changes.Lease()), su: su, slot: slot}
	t.Cleanup(func() {
		f.stop()
		for i := 0; i < 20; i++ {
			if _, err := cat.db.Exec(`SELECT pg_drop_replication_slot($1)`, slot); err == nil || strings.Contains(err.Error(), "does not exist") {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Errorf("slot %s was not dropped", slot)
	})
	return f
}

func (f *feedRun) start() {
	f.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	f.done = make(chan error, 1)
	feed := NewFeed(f.cat, f.cfg, f.dbc, f.reader, nil)
	feed.StatusInterval = time.Second
	feed.WriteChanges(f.pg, "feed-run")
	go func() { f.done <- feed.Run(ctx) }()
	f.t.Cleanup(func() { f.stop() })
	f.waitFirstSetup()
}

// waitFirstSetup waits until the first setup has filled since_changes, so
// what a test writes next is a change the feed streams.
func (f *feedRun) waitFirstSetup() {
	f.t.Helper()
	f.waitFor(func() bool {
		var n int
		f.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'setup_end'`).Scan(&n)
		return n == 1
	})
}

func (f *feedRun) stop() {
	if f.cancel == nil {
		return
	}
	f.cancel()
	select {
	case err := <-f.done:
		if err != nil {
			f.t.Errorf("feed returned %v", err)
		}
	case <-time.After(10 * time.Second):
		f.t.Error("feed did not stop")
	}
	f.cancel = nil
}

func (f *feedRun) waitFor(cond func() bool) {
	f.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	f.t.Fatal("condition not met in time")
}

// waitEntry waits until since_changes holds a live entry for the document.
func (f *feedRun) waitEntry(table, doc string) {
	f.t.Helper()
	f.waitFor(func() bool { return f.hasEntry(table, doc) })
}

func (f *feedRun) hasEntry(table, doc string) bool {
	var n int
	f.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = $1 AND doc_id = $2 AND NOT deleted`, table, doc).Scan(&n)
	return n > 0
}

func (f *feedRun) exec(q string, args ...any) {
	f.t.Helper()
	if _, err := f.cat.db.Exec(q, args...); err != nil {
		f.t.Fatalf("%s: %v", q, err)
	}
}

// nextBackoff is a pure function, so this test needs no database: it does
// not call testDB and so never skips for SINCE_TEST_PG.
func TestNextBackoff(t *testing.T) {
	const min, max = time.Second, 30 * time.Second
	cases := []struct {
		name     string
		streamed bool
		starting bool
		current  time.Duration
		min, max time.Duration
		want     time.Duration
	}{
		{name: "streamed resets to min", streamed: true, current: 16 * time.Second, min: min, max: max, want: min},
		{name: "streamed resets to min even already there", streamed: true, current: min, min: min, max: max, want: min},
		{name: "not streamed doubles", streamed: false, current: 2 * time.Second, min: min, max: max, want: 4 * time.Second},
		{name: "not streamed doubles from min", streamed: false, current: min, min: min, max: max, want: 2 * time.Second},
		{name: "not streamed clamps at max", streamed: false, current: 20 * time.Second, min: min, max: max, want: max},
		{name: "not streamed already at max stays at max", streamed: false, current: max, min: min, max: max, want: max},
		{name: "min equals max stays, not streamed", streamed: false, current: 5 * time.Second, min: 5 * time.Second, max: 5 * time.Second, want: 5 * time.Second},
		{name: "starting up stays at min", starting: true, current: min, min: min, max: max, want: min},
		{name: "starting up does not grow a delay already grown", starting: true, current: 8 * time.Second, min: min, max: max, want: min},
		{name: "min equals max stays, streamed", streamed: true, current: 5 * time.Second, min: 5 * time.Second, max: 5 * time.Second, want: 5 * time.Second},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := nextBackoff(c.streamed, c.starting, c.current, c.min, c.max); got != c.want {
				t.Errorf("nextBackoff(%v, %v, %v, %v) = %v, want %v", c.streamed, c.current, c.min, c.max, got, c.want)
			}
		})
	}
}

// fakeDialRun runs Feed.Run against a dial that fails with the errors
// given, one per attempt, and returns the backoffs the feed waited. After
// the errors are used up the context is cancelled.
func fakeDialRun(t *testing.T, errs []error) []time.Duration {
	t.Helper()
	cfg := &config.Config{Feed: config.Feed{Slot: "s", Publication: "p", MaxBackoffSeconds: 30}}
	f := NewFeed(nil, cfg, &config.Database{}, nil, quietLog())
	// A store that grants the lease at once; the dial fails before any
	// session reaches it.
	f.side = &changeSide{store: &leaseStore{free: true, renewOK: true}, owner: "me", lease: time.Minute, renew: time.Hour, txLimit: time.Hour, log: quietLog()}
	f.DownAlert = time.Hour
	f.StatusInterval = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	attempt := 0
	f.dial = func(context.Context, string) (*pgconn.PgConn, error) {
		if attempt >= len(errs) {
			cancel()
			return nil, errors.New("done")
		}
		err := errs[attempt]
		attempt++
		return nil, err
	}
	var waits []time.Duration
	f.after = func(d time.Duration) <-chan time.Time {
		waits = append(waits, d)
		c := make(chan time.Time, 1)
		c <- time.Now()
		return c
	}
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop")
	}
	return waits
}

func TestRunBackoffWhileTheServerStartsUp(t *testing.T) {
	starting := &pgconn.PgError{Code: "57P03", Message: "the database system is starting up"}
	refused := &pgconn.PgError{Code: "28P01", Message: "password authentication failed"}
	denied := &pgconn.PgError{Code: "42501", Message: "permission denied"}
	const min = time.Second
	// Startup and recovery: every retry at MinBackoff.
	got := fakeDialRun(t, []error{starting, starting, starting, starting})
	for i, w := range got {
		if w != min {
			t.Errorf("startup wait %d = %v, want %v (all: %v)", i, w, min, got)
		}
	}
	if len(got) < 4 {
		t.Errorf("only %d waits: %v", len(got), got)
	}
	// Authentication and permission errors keep growing, up to the cap.
	got = fakeDialRun(t, []error{refused, denied, refused, denied, refused, denied, refused})
	want := []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second}
	if len(got) < len(want) {
		t.Fatalf("waits %v, want %v", got, want)
	}
	for i, w := range want {
		if got[i] != w {
			t.Errorf("wait %d = %v, want %v (all: %v)", i, got[i], w, got)
		}
	}
	// Starting up in the middle of a run of refusals does not grow the
	// delay, and does not forget how far it had grown either.
	got = fakeDialRun(t, []error{refused, refused, starting, refused})
	want = []time.Duration{2 * time.Second, 4 * time.Second, min, 2 * time.Second}
	for i, w := range want {
		if i >= len(got) || got[i] != w {
			t.Errorf("mixed: waits %v, want prefix %v", got, want)
			break
		}
	}
}

func TestMaxBackoffFollowsConfig(t *testing.T) {
	cfg := &config.Config{Feed: config.Feed{MaxBackoffSeconds: 7}}
	if got := maxBackoff(cfg); got != 7*time.Second {
		t.Errorf("maxBackoff = %v", got)
	}
	if got := maxBackoff(&config.Config{}); got != 30*time.Second {
		t.Errorf("default maxBackoff = %v", got)
	}
}

// whileApplying sends a status every interval while slow work runs, and
// none once it has returned; a failed status is reported after the work.
func TestWhileApplyingSendsStatus(t *testing.T) {
	var mu sync.Mutex
	sent, done := 0, false
	status := func() error {
		mu.Lock()
		defer mu.Unlock()
		if done {
			t.Error("a status went out after the work returned")
		}
		sent++
		return nil
	}
	err := whileApplying(20*time.Millisecond, status, func() error {
		time.Sleep(150 * time.Millisecond)
		return nil
	})
	mu.Lock()
	done = true
	n := sent
	mu.Unlock()
	if err != nil || n < 3 {
		t.Fatalf("whileApplying: %v, %d statuses during 150ms at a 20ms interval", err, n)
	}
	time.Sleep(60 * time.Millisecond)

	gone := errors.New("connection gone")
	err = whileApplying(10*time.Millisecond, func() error { return gone }, func() error {
		time.Sleep(50 * time.Millisecond)
		return nil
	})
	if !errors.Is(err, gone) {
		t.Errorf("a failed status: %v", err)
	}
	failed := errors.New("apply failed")
	if err := whileApplying(10*time.Millisecond, func() error { return gone }, func() error {
		time.Sleep(30 * time.Millisecond)
		return failed
	}); !errors.Is(err, failed) {
		t.Errorf("the work's own error comes first: %v", err)
	}
}

// A source transaction whose apply runs longer than wal_sender_timeout
// keeps its walsender: the feed sends a status every StatusInterval while
// it applies, and the status never reports the transaction in progress as
// flushed, so the slot's confirmed position stays before it until
// since_changes has committed it.
func TestFeedSendsStatusDuringSlowApply(t *testing.T) {
	f := newFeedRun(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	feed := NewFeed(f.cat, f.cfg, f.dbc, f.reader, quietLog())
	feed.StatusInterval = 300 * time.Millisecond
	feed.dial = func(ctx context.Context, dsn string) (*pgconn.PgConn, error) {
		cfg, err := pgconn.ParseConfig(dsn)
		if err != nil {
			return nil, err
		}
		// Postgres ends a walsender that hears nothing for this long.
		cfg.RuntimeParams["wal_sender_timeout"] = "2s"
		return pgconn.ConnectConfig(ctx, cfg)
	}
	feed.WriteChanges(f.pg, "feed-status")
	done := make(chan error, 1)
	go func() { done <- feed.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("feed returned %v", err)
		}
	}()
	f.waitFirstSetup()
	defer f.exec(`DELETE FROM assets WHERE id IN (u(960), u(961))`)
	f.exec(`INSERT INTO assets (id, team, name) VALUES (u(960), '{"_id":"t1"}', 'before')`)
	f.waitEntry("assets", uid(960))

	walsender := func() (pid int, confirmed pglogrepl.LSN, replied time.Time) {
		var lsn sql.NullString
		var at sql.NullTime
		f.su.QueryRow(`SELECT coalesce(s.active_pid, 0), s.confirmed_flush_lsn::text, r.reply_time
			FROM pg_replication_slots s LEFT JOIN pg_stat_replication r ON r.pid = s.active_pid
			WHERE s.slot_name = $1`, f.slot).Scan(&pid, &lsn, &at)
		confirmed, _ = pglogrepl.ParseLSN(lsn.String)
		return pid, confirmed, at.Time
	}
	pid, _, _ := walsender()
	if pid == 0 {
		t.Fatal("no walsender serves the slot")
	}

	// Hold since_changes so the next transaction's apply waits, for
	// longer than wal_sender_timeout.
	lock, err := f.su.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.Exec(`LOCK TABLE since.since_changes IN EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	var beforeText string
	f.su.QueryRow(`SELECT pg_current_wal_lsn()::text`).Scan(&beforeText)
	before, _ := pglogrepl.ParseLSN(beforeText)
	f.exec(`INSERT INTO assets (id, team, name) VALUES (u(961), '{"_id":"t1"}', 'slow')`)
	lockedAt := time.Now()

	var replied time.Time
	for time.Since(lockedAt) < 5*time.Second {
		p, confirmed, at := walsender()
		if p != pid {
			t.Fatalf("the walsender changed from %d to %d while the apply waited", pid, p)
		}
		if confirmed > before {
			t.Fatalf("the slot was confirmed at %s, past %s, before the transaction was applied", confirmed, before)
		}
		if at.After(lockedAt) {
			replied = at
		}
		time.Sleep(100 * time.Millisecond)
	}
	if replied.IsZero() || f.hasEntry("assets", uid(961)) {
		t.Fatalf("while the apply waited: last reply %v, applied %v", replied, f.hasEntry("assets", uid(961)))
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	f.waitEntry("assets", uid(961))
	f.waitFor(func() bool {
		p, confirmed, _ := walsender()
		if p != pid {
			t.Fatalf("the walsender changed from %d to %d after the apply", pid, p)
		}
		return confirmed > before
	})
}
