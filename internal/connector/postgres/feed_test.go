package postgres

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/scope"
)

// feedRun owns one feed goroutine against a unique slot that is dropped
// when the test ends.
type feedRun struct {
	t      *testing.T
	cat    *Catalog
	cfg    *config.Config
	dbc    *config.Database
	reader *Reader
	slot   string
	cancel context.CancelFunc
	done   chan error
}

func newFeedRun(t *testing.T) *feedRun {
	t.Helper()
	slot := fmt.Sprintf("since_test_%d", rand.Int63())
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q },`, slot), 1)
	cfg := testConfig(t, src)
	dbc := testDB(t)
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	f := &feedRun{t: t, cat: cat, cfg: cfg, dbc: dbc, reader: NewReader(cat, cfg), slot: slot}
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

func (f *feedRun) start(store journal.Store) {
	f.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	f.done = make(chan error, 1)
	feed := NewFeed(f.cat, f.cfg, f.dbc, f.reader, store, nil)
	feed.StatusInterval = time.Second
	go func() { f.done <- feed.Run(ctx) }()
	// Stop this run before its journal store closes: start() always runs
	// after the test's openStore(t), so this cleanup, being registered
	// later, fires before the store's Close in t's LIFO cleanup order.
	// Without it a change still in flight when the test ends can hit the
	// store after it is closed.
	f.t.Cleanup(func() { f.stop() })
	// Live when the start position is persisted.
	f.waitFor(func() bool { _, ok, _ := store.Position(ctx, connectorName); return ok })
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
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	f.t.Fatal("condition not met in time")
}

func (f *feedRun) waitHead(store journal.Store, n uint64) {
	f.t.Helper()
	f.waitFor(func() bool { h, _ := store.Head(context.Background()); return h >= n })
}

func (f *feedRun) exec(q string, args ...any) {
	f.t.Helper()
	if _, err := f.cat.db.Exec(q, args...); err != nil {
		f.t.Fatalf("%s: %v", q, err)
	}
}

func openStore(t *testing.T) *journal.SQLite {
	t.Helper()
	s, err := journal.OpenSQLite(filepath.Join(t.TempDir(), "j.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestFeedDeliversChanges(t *testing.T) {
	f := newFeedRun(t)
	store := openStore(t)
	f.start(store)
	ctx := context.Background()
	defer f.exec(`DELETE FROM assets WHERE id = u(900)`)

	f.exec(`INSERT INTO assets (id, team, name) VALUES (u(900), '{"_id":"t1"}', 'Pump')`)
	f.waitHead(store, 1)
	rows, _ := f.reader.Fetch(ctx, "assets", []string{uid(900)})
	entries, _ := store.Since(ctx, "assets", uid(900), 0)
	if len(entries) != 1 || entries[0].Op != journal.Insert || entries[0].Scopes[0] != "team._id:t1" || entries[0].Version != rows[0].Version {
		t.Fatalf("insert entry = %+v (reader version %s)", entries, rows[0].Version)
	}

	f.exec(`UPDATE assets SET name = 'Pump 2' WHERE id = u(900)`)
	f.exec(`UPDATE employees SET title = title WHERE id = u(1)`)
	f.exec(`DELETE FROM assets WHERE id = u(900)`)
	f.waitHead(store, 4)
	entries, _ = store.Since(ctx, "assets", uid(900), 0)
	ops := []string{}
	for _, e := range entries {
		ops = append(ops, string(e.Op))
	}
	if strings.Join(ops, ",") != "insert,update,delete" || entries[2].Version != "" {
		t.Errorf("asset entries = %+v", entries)
	}
	emp, _ := store.Since(ctx, "employees", uid(1), 0)
	if len(emp) != 1 || strings.Join(emp[0].Scopes, ",") != "site_id:7,tenant_id:42" {
		t.Errorf("employee entry = %+v", emp)
	}
	pos, ok, _ := store.Position(ctx, connectorName)
	if !ok || !strings.Contains(pos.Pos, "/") || pos.Seq != 4 {
		t.Errorf("position = %+v", pos)
	}
}

func TestFeedScopeMove(t *testing.T) {
	f := newFeedRun(t)
	store := openStore(t)
	f.start(store)
	ctx := context.Background()
	f.exec(`UPDATE employees SET site_id = 8 WHERE id = u(1)`)
	defer f.exec(`UPDATE employees SET site_id = 7 WHERE id = u(1)`)
	f.waitHead(store, 2)
	entries, _ := store.Since(ctx, "employees", uid(1), 0)
	if len(entries) != 2 || entries[0].Op != journal.Delete || strings.Join(entries[0].Scopes, ",") != "site_id:7,tenant_id:42" ||
		entries[1].Op != journal.Update || strings.Join(entries[1].Scopes, ",") != "site_id:8,tenant_id:42" {
		t.Errorf("scope move = %+v", entries)
	}
}

func TestFeedResumesAfterRestart(t *testing.T) {
	f := newFeedRun(t)
	store := openStore(t)
	ctx := context.Background()
	defer f.exec(`DELETE FROM assets WHERE id IN (u(901), u(902))`)

	f.start(store)
	f.exec(`INSERT INTO assets (id, team, name) VALUES (u(901), '{"_id":"t1"}', 'A')`)
	f.waitHead(store, 1)
	epoch, _ := store.Epoch(ctx)
	f.stop()

	f.exec(`INSERT INTO assets (id, team, name) VALUES (u(902), '{"_id":"t1"}', 'B')`)
	f.exec(`UPDATE assets SET name = 'A2' WHERE id = u(901)`)
	f.start(store)
	f.waitHead(store, 3)
	time.Sleep(500 * time.Millisecond) // give a duplicate time to show up
	if h, _ := store.Head(ctx); h != 3 {
		t.Errorf("head = %d, want exactly 3 (no replay)", h)
	}
	a, _ := store.Since(ctx, "assets", uid(901), 0)
	b, _ := store.Since(ctx, "assets", uid(902), 0)
	if len(a) != 2 || a[0].Op != journal.Insert || a[1].Op != journal.Update || len(b) != 1 {
		t.Errorf("after restart: 901=%+v 902=%+v", a, b)
	}
	if e, _ := store.Epoch(ctx); e != epoch {
		t.Error("an exact resume must not rotate the epoch")
	}
}

func TestFeedFreshJournalRotatesEpoch(t *testing.T) {
	f := newFeedRun(t)
	first := openStore(t)
	f.start(first)
	f.stop()

	second := openStore(t)
	before, _ := second.Epoch(context.Background())
	f.start(second)
	after, _ := second.Epoch(context.Background())
	if before == after {
		t.Error("a new journal on an existing slot must rotate the epoch")
	}
}

func TestFeedDroppedSlotRotatesEpoch(t *testing.T) {
	f := newFeedRun(t)
	store := openStore(t)
	ctx := context.Background()
	f.start(store)
	f.stop()
	f.waitFor(func() bool { _, err := f.cat.db.Exec(`SELECT pg_drop_replication_slot($1)`, f.slot); return err == nil })
	before, _ := store.Epoch(ctx)
	f.start(store)
	// store.Position is already true from the first run against this same
	// store, so it cannot signal the second run's progress; wait for the
	// epoch itself to change instead. A fatal timeout here is as strong a
	// failure signal as the immediate check it replaces.
	f.waitFor(func() bool { after, _ := store.Epoch(ctx); return after != before })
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

// A device that bootstraps while the feed's slot is still being created
// (it waits for a transaction open elsewhere) reads rows whose changes
// the slot may never report: its cursor must answer 409 once the slot
// exists, so it bootstraps again.
func TestFeedCursorIssuedWhileSlotIsCreatedIsRefused(t *testing.T) {
	f := newFeedRun(t)
	store := openStore(t)
	ctx := context.Background()
	long, err := f.cat.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer long.Rollback()
	if _, err := long.Exec(`SELECT pg_current_xact_id()`); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	f.cancel = cancel
	f.done = make(chan error, 1)
	feed := NewFeed(f.cat, f.cfg, f.dbc, f.reader, store, nil)
	feed.StatusInterval = time.Second
	go func() { f.done <- feed.Run(runCtx) }()
	t.Cleanup(func() { f.stop() })
	// The slot's creation is waiting on the open transaction.
	f.waitFor(func() bool {
		var n int
		f.cat.db.QueryRow(`SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1`, f.slot).Scan(&n)
		return n == 1
	})

	puller := engine.NewPuller(f.cfg, f.cat.tables, f.reader, store)
	set, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	page, err := puller.Pull(ctx, set, "", 2000)
	if err != nil {
		t.Fatal(err)
	}
	cursor := page.Cursor
	for page.More {
		if page, err = puller.Pull(ctx, set, cursor, 2000); err != nil {
			t.Fatal(err)
		}
		cursor = page.Cursor
	}
	if err := long.Commit(); err != nil {
		t.Fatal(err)
	}
	f.waitFor(func() bool { _, ok, _ := store.Position(ctx, connectorName); return ok })
	if _, err := puller.Pull(ctx, set, cursor, 2000); !errors.Is(err, journal.ErrCursorTooOld) {
		t.Errorf("cursor issued before the slot existed: %v, want cursor-too-old", err)
	}
}

// fakeDialRun runs Feed.Run against a dial that fails with the errors
// given, one per attempt, and returns the backoffs the feed waited. After
// the errors are used up the context is cancelled.
func fakeDialRun(t *testing.T, errs []error) []time.Duration {
	t.Helper()
	cfg := &config.Config{Feed: config.Feed{Slot: "s", Publication: "p", MaxBackoffSeconds: 30}}
	f := NewFeed(nil, cfg, &config.Database{}, nil, nil, quietLog())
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
