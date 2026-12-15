package sqlserver

// Lost history that leaves Change Tracking's current version where it was
// (design 4.7, 4.8 and 13.3): a TRUNCATE, or Change Tracking turned off and
// on, on a quiet database, while Since is stopped or while it runs. The
// feed records each table's minimum valid version with its position and
// compares at start and on every poll, idle or not. These tests need
// SINCE_TEST_MSSQL and skip without it.

import (
	"bytes"
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// syncBuffer is a log sink a running feed and the test share.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

// String is what was logged, without the purge lines.
func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keep []string
	for _, l := range strings.Split(s.b.String(), "\n") {
		if !strings.Contains(l, "purge") {
			keep = append(keep, l)
		}
	}
	return strings.Join(keep, "\n")
}

func (s *syncBuffer) count(sub string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Count(s.b.String(), sub)
}

// quiet starts a feed as a first start does, polls by hand until the
// position is recorded as V:V with nothing left to read, and stops it,
// releasing the lease: Since idle, then stopped.
func (x *feedFixture) quiet() {
	x.t.Helper()
	x.begin()
	for i := 0; i < 5 && (x.f.pos.from != x.f.pos.version || x.f.recorded != x.f.pos); i++ {
		x.poll()
	}
	if x.f.pos.from != x.f.pos.version || x.f.recorded != x.f.pos {
		x.t.Fatalf("not quiet: position %v, recorded %v", x.f.pos, x.f.recorded)
	}
	x.f.side.Release()
}

// restart is a new process: a fresh feed on the same database, run until
// ok holds, then stopped. It returns what the new feed logged.
func (x *feedFixture) restart(ok func() bool) *syncBuffer {
	x.t.Helper()
	logs := &syncBuffer{}
	x.f = NewFeed(x.feed, x.cfg, x.cat, slog.New(slog.NewTextHandler(logs, nil)))
	x.f.WriteChanges(x.store, "w")
	x.f.PollInterval = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- x.f.Run(ctx) }()
	deadline := time.Now().Add(20 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			cancel()
			<-done
			x.t.Fatalf("timed out; the feed logged:\n%s", logs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	// A few more polls, so a missed move would have been seen by now.
	time.Sleep(200 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		x.t.Fatalf("feed: %v", err)
	}
	return logs
}

// live reports which of keys have a live entry in table, as "k=true".
func (x *feedFixture) liveOf(table string, keys ...string) string {
	x.t.Helper()
	var out []string
	for _, k := range keys {
		_, ok := x.entry(table, k)
		out = append(out, k+"="+strconv.FormatBool(ok))
	}
	return strings.Join(out, ",")
}

func gone(x *feedFixture, table, key string) func() bool {
	return func() bool { _, ok := x.entry(table, key); return !ok }
}

// A TRUNCATE while Since is stopped, on a quiet database: Change Tracking
// sets the table's minimum valid version to the current version, which
// equals the recorded position. The start sees the move against the
// version recorded with the position and rebuilds that table only.
func TestTruncateWhileStopped(t *testing.T) {
	x := newFeedFixture(t)
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'old', N'x', NULL)", "INSERT INTO dbo.sites VALUES (1, 1, N's')")
	x.quiet()
	site, _ := x.entry("sites", "1")
	exec(t, x.admin, "TRUNCATE TABLE dbo.notes")
	logs := x.restart(gone(x, "notes", "old"))
	if again, _ := x.entry("sites", "1"); again.Position != site.Position {
		t.Error("a table that lost nothing was rewritten")
	}
	if n := logs.count("history was lost"); n != 1 {
		t.Errorf("%d rebuild events, want 1:\n%s", n, logs.String())
	}
}

// A TRUNCATE and a reload of some of the same keys while Since is stopped:
// devices end with exactly the reloaded rows.
func TestTruncateAndReloadWhileStopped(t *testing.T) {
	x := newFeedFixture(t)
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'a', N'1', NULL), (N'b', N'1', NULL), (N'c', N'1', NULL)")
	x.quiet()
	exec(t, x.admin, "TRUNCATE TABLE dbo.notes", "INSERT INTO dbo.notes VALUES (N'a', N'2', NULL), (N'b', N'2', NULL)")
	x.restart(gone(x, "notes", "c"))
	if got := x.liveOf("notes", "a", "b", "c"); got != "a=true,b=true,c=false" {
		t.Errorf("live notes: %s, want exactly a and b", got)
	}
}

// Change Tracking turned off and on for a table while Since is stopped,
// with a row deleted in between that Change Tracking never saw.
func TestTrackingOffAndOnWhileStopped(t *testing.T) {
	x := newFeedFixture(t)
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'a', N'1', NULL), (N'b', N'1', NULL)")
	x.quiet()
	exec(t, x.admin, "ALTER TABLE dbo.notes DISABLE CHANGE_TRACKING",
		"DELETE FROM dbo.notes WHERE id = N'b'",
		"ALTER TABLE dbo.notes ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)")
	x.restart(gone(x, "notes", "b"))
	if got := x.liveOf("notes", "a", "b"); got != "a=true,b=false" {
		t.Errorf("live notes: %s, want exactly a", got)
	}
}

// A TRUNCATE while Since runs on a quiet database: no tracked write
// follows, so the current version never moves, but the next poll checks
// the minimum valid versions anyway and rebuilds the table.
func TestTruncateWhileRunningOnAQuietDatabase(t *testing.T) {
	x := newFeedFixture(t)
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'old', N'x', NULL)")
	x.begin()
	for i := 0; i < 3; i++ {
		x.poll()
	}
	exec(t, x.admin, "TRUNCATE TABLE dbo.notes")
	x.poll()
	if _, ok := x.entry("notes", "old"); ok {
		t.Fatal("a row truncated while the feed ran survived the next poll")
	}
	// The move is seen once.
	before := x.counter()
	x.poll()
	x.poll()
	if x.counter() != before {
		t.Error("idle polls after the rebuild wrote again")
	}
}

// A first start with nothing recorded rebuilds once, as the design says,
// and a restart of a quiet database rebuilds nothing; neither does a
// restart from a position recorded in the first format, without the
// tables' minimum valid versions.
func TestStartWithoutStoredMinimumValidVersions(t *testing.T) {
	x := newFeedFixture(t)
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'a', N'1', NULL)", "INSERT INTO dbo.sites VALUES (1, 1, N's')")
	logs := x.restart(func() bool { _, ok := x.entry("notes", "a"); return ok })
	if n := logs.count("needs a rebuild"); n != 1 {
		t.Errorf("first start: %d rebuild events, want 1:\n%s", n, logs.String())
	}
	counter := x.counter()
	logs = x.restart(func() bool { return true })
	if n := logs.count("history was lost"); n != 0 || x.counter() != counter {
		t.Errorf("restart of a quiet database: %d rebuild events, counter %d to %d:\n%s", n, counter, x.counter(), logs.String())
	}
	// The first format: {"version", "from"} only.
	ctx := context.Background()
	if err := x.f.side.Hold(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err := x.store.Begin(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	data, _, err := tx.Get(ctx, changes.DocFeedPosition)
	if err != nil || !strings.Contains(string(data), "minValid") {
		t.Fatalf("the recorded position %s has no minValid (%v)", data, err)
	}
	if err := tx.SetFeedPosition(ctx, FeedPosition(x.f.pos.version, x.f.pos.from)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	x.f.side.Release()
	logs = x.restart(func() bool { return true })
	if n := logs.count("history was lost"); n != 0 || x.counter() != counter {
		t.Errorf("restart from a first-format position: %d rebuild events, counter %d to %d:\n%s", n, counter, x.counter(), logs.String())
	}
}

// hotSource commits an update of a row right after every read of the
// current version, before the poll's snapshot starts: the row then always
// carries a version above @to.
type hotSource struct {
	ctSource
	after func()
}

func (h hotSource) current(ctx context.Context) (int64, time.Time, bool, error) {
	v, at, ok, err := h.ctSource.current(ctx)
	h.after()
	return v, at, ok, err
}

// A row updated between every poll's @to and its snapshot is postponed
// poll after poll; after HotRowPolls polls in a row it is delivered in its
// newest state, with a warning, so its staleness is bounded.
func TestHotRowIsDeliveredAfterRepeatedPostponement(t *testing.T) {
	x := newFeedFixture(t)
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'hot', N'0', NULL)")
	x.begin()
	first, _ := x.entry("notes", "hot")
	logs := &syncBuffer{}
	x.f.log = slog.New(slog.NewTextHandler(logs, nil))
	n := 0
	x.f.src = hotSource{x.f.src, func() {
		n++
		exec(t, x.admin, "UPDATE dbo.notes SET body = N'"+strconv.Itoa(n)+"' WHERE id = N'hot'")
	}}
	// The first poll finds the position as the start left it and is idle;
	// the update after its @to is what the next polls keep postponing.
	x.poll()
	for i := 0; i < HotRowPolls-1; i++ {
		x.poll()
		if e, _ := x.entry("notes", "hot"); e.Position != first.Position {
			t.Fatalf("poll %d delivered the hot row, before %d postponements", i+1, HotRowPolls)
		}
	}
	x.poll()
	if e, _ := x.entry("notes", "hot"); e.Position == first.Position {
		t.Fatalf("the hot row was still postponed after %d polls in a row", HotRowPolls)
	}
	if logs.count("level=WARN") != 1 || logs.count("postponed") != 1 {
		t.Errorf("want one warning:\n%s", logs.String())
	}
}
