package sqlserver

// The feed rules against a real SQL Server (design 11.1, feed layer). They
// need SINCE_TEST_MSSQL and skip without it.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// feedFixture is a database with three synced tables (sites with their own
// scope, rooms scoped through sites, notes unscoped with a string key) and
// one tracked table that is not synced, since_changes set up, a store holding the
// lease and a feed on it.
type feedFixture struct {
	t           *testing.T
	name, raw   string
	admin, feed *sql.DB
	store       *Store
	f           *Feed
	cfg         *config.Config
	cat         map[string]config.TableInfo
}

func newFeedFixture(t *testing.T) *feedFixture {
	t.Helper()
	name, admin := tempDB(t)
	exec(t, admin,
		"CREATE TABLE dbo.sites (id int NOT NULL PRIMARY KEY, site_id int NOT NULL, name nvarchar(100) NULL)",
		"CREATE TABLE dbo.rooms (id int NOT NULL PRIMARY KEY, site_id int NULL, label nvarchar(50) NULL)",
		"CREATE TABLE dbo.notes (id nvarchar(50) COLLATE Latin1_General_BIN2 NOT NULL PRIMARY KEY, body nvarchar(max) NULL, amount decimal(9,2) NULL)",
		"CREATE TABLE dbo.other (id int NOT NULL PRIMARY KEY)",
		"ALTER TABLE dbo.other ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)")
	runScript(t, admin, changes.SQLServerSetupScript(changes.SQLServerSetup{Tables: []string{"sites", "rooms", "notes"}}))
	cfg := &config.Config{
		Tables: map[string]config.Table{
			"sites": {Scopes: map[string]bool{"site_id": true}},
			"rooms": {ScopeFk: map[string]string{"site_id": "sites"}},
			"notes": {Unscoped: true},
		},
		Changes: config.Changes{BatchRows: 5000, ProbeRows: 1000, LeaseSeconds: 30, LeaseRenewSeconds: 10, TransactionSeconds: 60},
	}
	col := func(typ string) config.Column { return config.Column{Type: typ} }
	cat := map[string]config.TableInfo{
		"sites": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{"id": col("int"), "site_id": col("int"), "name": col("nvarchar(100)")}},
		"rooms": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{"id": col("int"), "site_id": col("int"), "label": col("nvarchar(50)")}},
		"notes": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{"id": col("nvarchar(50)"), "body": col("nvarchar(max)"), "amount": col("decimal(9,2)")}},
	}
	raw := testURL(t)
	x := &feedFixture{t: t, name: name, raw: raw, admin: admin, cfg: cfg, cat: cat,
		store: openStore(t, raw, name, cfg.Changes.Lease()), feed: openDB(t, dsn(t, raw, name, FeedAppName(name)))}
	x.f = NewFeed(x.feed, cfg, cat, quietLog())
	x.f.WriteChanges(x.store, "w")
	x.f.PollInterval = 10 * time.Millisecond
	return x
}

// begin does what a session does before its first poll: the lease, the
// start decisions and the first rebuild. The test then polls by hand.
func (x *feedFixture) begin() {
	x.t.Helper()
	ctx := context.Background()
	f := x.f
	if err := f.side.Hold(ctx); err != nil {
		x.t.Fatal(err)
	}
	start, reason, err := f.starter.Start(ctx, nil, f.cfg.Hash(f.tables), f.streamStart)
	if err != nil {
		x.t.Fatal(err)
	}
	pos, err := parsePosition(start)
	if err != nil {
		x.t.Fatal(err)
	}
	f.pos, f.recorded = pos, pos
	if reason != "" {
		if _, err := f.runRebuild(ctx, reason); err != nil {
			x.t.Fatal(err)
		}
	}
}

func (x *feedFixture) poll() {
	x.t.Helper()
	if err := x.f.poll(context.Background()); err != nil {
		x.t.Fatalf("poll: %v", err)
	}
}

// run runs the feed until the test ends.
func (x *feedFixture) run() {
	x.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- x.f.Run(ctx) }()
	x.t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			x.t.Errorf("feed: %v", err)
		}
	})
}

func (x *feedFixture) entry(table, key string) (changes.Entry, bool) {
	x.t.Helper()
	ctx := context.Background()
	rtx, err := x.store.BeginRead(ctx)
	if err != nil {
		x.t.Fatal(err)
	}
	defer rtx.Rollback(ctx)
	got, err := rtx.Lookup(ctx, table, []string{key})
	if err != nil {
		x.t.Fatal(err)
	}
	e, ok := got[key]
	return e, ok
}

func (x *feedFixture) counter() int64 {
	x.t.Helper()
	n, err := x.store.Position(context.Background())
	if err != nil {
		x.t.Fatal(err)
	}
	return n
}

func (x *feedFixture) waitEntry(table, key string, ok func(changes.Entry, bool) bool) changes.Entry {
	x.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		e, found := x.entry(table, key)
		if ok(e, found) {
			return e
		}
		if time.Now().After(deadline) {
			x.t.Fatalf("timed out waiting for %s %s (last %+v %v)", table, key, e, found)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func live(e changes.Entry, ok bool) bool { return ok }

// The basics with the feed running: a parent and a child in one
// transaction, a scope move, a delete; rows already there before the first
// start are loaded by the first rebuild.
func TestFeedMSSQLBasics(t *testing.T) {
	x := newFeedFixture(t)
	exec(t, x.admin, "INSERT INTO dbo.sites VALUES (1, 1, N'one')")
	x.run()
	x.waitEntry("sites", "1", live)
	exec(t, x.admin, "BEGIN TRAN; INSERT INTO dbo.rooms VALUES (10, 2, N'r'); INSERT INTO dbo.sites VALUES (2, 2, N'two'); COMMIT")
	room := x.waitEntry("rooms", "10", func(e changes.Entry, ok bool) bool { return ok && e.Scope == "site_id:2" })
	if site, _ := x.entry("sites", "2"); site.Position >= room.Position || site.Txn != room.Txn {
		t.Fatalf("parent at %d (txn %d), child at %d (txn %d): parents first, one txn per poll", site.Position, site.Txn, room.Position, room.Txn)
	}
	if time.Since(room.ChangedAt) > time.Minute || room.ChangedAt.After(time.Now().Add(time.Minute)) {
		t.Errorf("changed_at %v is not the poll's time", room.ChangedAt)
	}
	exec(t, x.admin, "UPDATE dbo.rooms SET site_id = 1 WHERE id = 10")
	x.waitEntry("rooms", "10", func(e changes.Entry, ok bool) bool { return ok && e.Scope == "site_id:1" })
	exec(t, x.admin, "DELETE FROM dbo.rooms WHERE id = 10")
	x.waitEntry("rooms", "10", func(e changes.Entry, ok bool) bool { return !ok })
}

// Net changes between two polls (design 11.1): a row changed twice is one
// entry in its newer state, insert then delete leaves nothing, delete then
// insert again is an upsert, and the next poll's overlap writes nothing.
// Writes to a table that is not synced, and Since's own writes, are never
// in the feed.
func TestFeedMSSQLBetweenPolls(t *testing.T) {
	x := newFeedFixture(t)
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'a', N'first', 1.50), (N'b', N'keep', NULL)")
	x.begin()
	before, _ := x.entry("notes", "a")

	exec(t, x.admin,
		"UPDATE dbo.notes SET body = N'second' WHERE id = N'a'",
		"UPDATE dbo.notes SET body = N'third' WHERE id = N'a'",
		"INSERT INTO dbo.notes VALUES (N'gone', N'x', NULL)",
		"DELETE FROM dbo.notes WHERE id = N'gone'",
		"BEGIN TRAN; DELETE FROM dbo.notes WHERE id = N'b'; INSERT INTO dbo.notes VALUES (N'b', N'again', 2.00); COMMIT")
	counter := x.counter()
	x.poll()
	a, _ := x.entry("notes", "a")
	want := version.Of(version.Row{"id": "a", "body": "third", "amount": json.Number("1.50")})
	if a.Version == nil || *a.Version != want || a.Position == before.Position {
		t.Fatalf("note a: %+v, want version %s", a, want)
	}
	if _, ok := x.entry("notes", "gone"); ok {
		t.Fatal("a row inserted and deleted between polls has an entry")
	}
	b, ok := x.entry("notes", "b")
	wantB := version.Of(version.Row{"id": "b", "body": "again", "amount": json.Number("2.00")})
	if !ok || b.Version == nil || *b.Version != wantB {
		t.Fatalf("note b after delete and insert in one poll: %+v %v", b, ok)
	}
	if got := x.counter(); got != counter+2 {
		t.Fatalf("the poll handed out %d positions, want 2 (a and b)", got-counter)
	}
	exec(t, x.admin, "INSERT INTO dbo.other VALUES (1)")
	x.poll()
	x.poll()
	if got := x.counter(); got != counter+2 {
		t.Fatalf("the overlap or an unsynced write handed out %d positions", got-counter-2)
	}
}

// A 20,000-row transaction is one poll, applied in batches, with
// applied_through at the counter at the end (design 4.3).
func TestFeedMSSQLLargeTransaction(t *testing.T) {
	x := newFeedFixture(t)
	x.begin()
	exec(t, x.admin, `WITH n AS (SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a CROSS JOIN sys.all_objects b)
		INSERT INTO dbo.notes (id, body) SELECT CONCAT(N'k', i), N'v' FROM n`)
	x.poll()
	if got := x.counter(); got != 20000 {
		t.Fatalf("counter %d after a 20,000-row poll", got)
	}
	applied, err := x.store.AppliedThrough(context.Background())
	if err != nil || applied != 20000 {
		t.Fatalf("applied_through %d %v", applied, err)
	}
	e, _ := x.entry("notes", "k1")
	last, _ := x.entry("notes", "k20000")
	if e.Txn != last.Txn {
		t.Fatalf("one poll, two txn values: %d and %d", e.Txn, last.Txn)
	}
}

// A TRUNCATE raises the table's minimum valid version: that table, and
// only it with its scopeFk children, is rebuilt (design 4.7 and 4.8).
func TestFeedMSSQLTruncate(t *testing.T) {
	x := newFeedFixture(t)
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'old', N'x', NULL)", "INSERT INTO dbo.sites VALUES (1, 1, N's')")
	x.begin()
	site, _ := x.entry("sites", "1")
	exec(t, x.admin, "TRUNCATE TABLE dbo.notes", "INSERT INTO dbo.notes VALUES (N'new', N'y', NULL)")
	x.poll()
	if _, ok := x.entry("notes", "old"); ok {
		t.Fatal("a truncated row survived")
	}
	if _, ok := x.entry("notes", "new"); !ok {
		t.Fatal("the row inserted after the TRUNCATE is missing")
	}
	if again, _ := x.entry("sites", "1"); again.Position != site.Position {
		t.Fatal("a table that lost nothing was rewritten")
	}
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'later', N'z', NULL)")
	x.poll()
	x.poll()
	if _, ok := x.entry("notes", "later"); !ok {
		t.Fatal("the polls after the rebuild missed a row")
	}
}

// Change Tracking turned off on a table ends the session; turned on again,
// the table is rebuilt (design 4.7).
func TestFeedMSSQLTrackingOffAndOn(t *testing.T) {
	x := newFeedFixture(t)
	x.begin()
	exec(t, x.admin, "ALTER TABLE dbo.notes DISABLE CHANGE_TRACKING", "INSERT INTO dbo.other VALUES (7)")
	if err := x.f.poll(context.Background()); !errors.Is(err, errTableUntracked) {
		t.Fatalf("poll with Change Tracking off on a table: %v", err)
	}
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'while-off', NULL, NULL)",
		"ALTER TABLE dbo.notes ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)",
		"INSERT INTO dbo.other VALUES (8)")
	x.poll()
	if _, ok := x.entry("notes", "while-off"); !ok {
		t.Fatal("a row written while tracking was off is missing after it came back")
	}
}

// A poll that outlasts its snapshot reads the rest in fresh snapshots and
// still applies every row (design 4.4).
func TestFeedMSSQLSplitPoll(t *testing.T) {
	x := newFeedFixture(t)
	x.f.cfg.Changes.BatchRows = 7
	x.begin()
	x.f.PollSnapshot = time.Nanosecond
	exec(t, x.admin, `WITH n AS (SELECT TOP (50) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects)
		INSERT INTO dbo.notes (id) SELECT CONCAT(N'k', i) FROM n`)
	x.poll()
	if got := x.counter(); got != 50 {
		t.Fatalf("counter %d after a split poll of 50 rows", got)
	}
	if !x.f.splitWarned {
		t.Error("no poll-split event")
	}
}

// Many writers against a 10 ms poll: once they stop and the feed catches
// up, every entry matches its row (no change missed: the overlap of 4.2).
func TestFeedMSSQLManyWriters(t *testing.T) {
	x := newFeedFixture(t)
	x.feed.SetMaxOpenConns(8)
	x.run()
	const writers, each = 8, 125
	var wg sync.WaitGroup
	var failed atomic.Bool
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				id := fmt.Sprintf("w%d-%d", w, i%20)
				_, err := x.admin.Exec("MERGE dbo.notes AS t USING (SELECT @id AS id) AS s ON t.id = s.id "+
					"WHEN MATCHED THEN UPDATE SET body = @b WHEN NOT MATCHED THEN INSERT (id, body) VALUES (@id, @b);",
					sql.Named("id", id), sql.Named("b", fmt.Sprint(i)))
				if err != nil {
					failed.Store(true)
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if failed.Load() {
		return
	}
	for w := range writers {
		for k := range 20 {
			id := fmt.Sprintf("w%d-%d", w, k)
			var body string
			if err := x.admin.QueryRow("SELECT body FROM dbo.notes WHERE id = @id", sql.Named("id", id)).Scan(&body); err != nil {
				t.Fatal(err)
			}
			want := version.Of(version.Row{"id": id, "body": body, "amount": nil})
			x.waitEntry("notes", id, func(e changes.Entry, ok bool) bool { return ok && e.Version != nil && *e.Version == want })
		}
	}
}

// RESTORE DATABASE ... WITH REPLACE under a running feed: the version goes
// back, which the poll or the counter guard reports as a restore (design
// 4.8 and 9.2).
func TestFeedMSSQLRestore(t *testing.T) {
	x := newFeedFixture(t)
	x.begin()
	exec(t, x.admin, "INSERT INTO dbo.notes VALUES (N'a', NULL, NULL)")
	x.poll()
	dir := os.Getenv("SINCE_TEST_MSSQL_BACKUP_DIR")
	if dir == "" {
		dir = "/var/opt/mssql/data"
	}
	file := path.Join(dir, x.name+".bak")
	master := openDB(t, dsn(t, x.raw, "master", "since-test"))
	q := "N'" + file + "'"
	exec(t, master, "BACKUP DATABASE "+quoteIdent(x.name)+" TO DISK = "+q+" WITH INIT, COPY_ONLY")
	for i := range 10 {
		exec(t, x.admin, fmt.Sprintf("INSERT INTO dbo.notes VALUES (N'b%d', NULL, NULL)", i))
	}
	x.poll()
	exec(t, master,
		"ALTER DATABASE "+quoteIdent(x.name)+" SET SINGLE_USER WITH ROLLBACK IMMEDIATE",
		"RESTORE DATABASE "+quoteIdent(x.name)+" FROM DISK = "+q+" WITH REPLACE",
		"ALTER DATABASE "+quoteIdent(x.name)+" SET MULTI_USER")
	var err error
	for range 5 {
		if err = x.f.poll(context.Background()); errors.Is(err, changes.ErrRestored) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("no restore detected after the version went back: %v", err)
}
