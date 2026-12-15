package sqlserver

// `since purge` and `since rebuild` on SQL Server: the connector offers
// what the two commands look for, and both run under the writer lease
// against a real server. These tests need SINCE_TEST_MSSQL and skip
// without it.

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/observe"
	"github.com/since-sync/since/internal/version"
)

// What cmd/since asks of a connector (changeStorer, changeRebuilder,
// changePurger, stateDescriber, configChanger) and of its feed.
var (
	_ interface {
		ChangeStore(leaseTTL time.Duration) changes.Store
		RebuildChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (rebuild.Result, error)
		PurgeChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (changes.PurgeResult, error)
		ChangesState(ctx context.Context) (string, error)
		ConfigChanges(ctx context.Context) ([]string, error)
	} = (*Connector)(nil)
	_ interface {
		WriteChanges(store changes.Store, owner string)
		Rebuild() (running bool, startedAt time.Time, written int64)
		Run(ctx context.Context) error
	} = (*Feed)(nil)
	_ observe.FeedProgress = (*Feed)(nil)
)

// serving runs a feed on the fixture as serve does, as owner, until stop
// is called; stop waits for it to release the lease.
func (x *connFixture) serving(store changes.Store, owner string) (stop func()) {
	x.t.Helper()
	fr, err := x.c.Feed(nil, quietLog())
	if err != nil {
		x.t.Fatal(err)
	}
	f := fr.(*Feed)
	f.PollInterval = 20 * time.Millisecond
	f.WriteChanges(store, owner)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				x.t.Errorf("feed: %v", err)
			}
		})
	}
	x.t.Cleanup(stop)
	return stop
}

// liveEntries is every live entry of table in since_changes: key text to
// version.
func (x *connFixture) liveEntries(table string) map[string]string {
	x.t.Helper()
	rows, err := x.admin.Query("SELECT CAST(doc_id AS varchar(1000)), version FROM since.since_changes WHERE source_table = CAST(@t AS varbinary(128)) AND deleted = 0",
		sql.Named("t", []byte(table)))
	if err != nil {
		x.t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			x.t.Fatal(err)
		}
		out[k] = v
	}
	return out
}

// scanned is every row of table now, read as a rebuild reads it: key text
// to version.
func (x *connFixture) scanned(table string) map[string]string {
	x.t.Helper()
	m, err := x.c.meta(table)
	if err != nil {
		x.t.Fatal(err)
	}
	src := &sqlSource{db: x.admin, metas: map[string]*tableMeta{table: m}}
	rows, err := src.scan(context.Background(), table, nil, 1<<30)
	if err != nil {
		x.t.Fatal(err)
	}
	out := map[string]string{}
	for _, r := range rows {
		out[r.Key] = version.Of(version.Row(r.Values))
	}
	return out
}

// sameAsScan reports how since_changes differs from a fresh scan.
func (x *connFixture) sameAsScan(tables ...string) string {
	x.t.Helper()
	var diffs []string
	for _, t := range tables {
		live, rows := x.liveEntries(t), x.scanned(t)
		for k, v := range rows {
			if live[k] != v {
				diffs = append(diffs, fmt.Sprintf("%s %s: entry %q, row %q", t, k, live[k], v))
			}
		}
		for k := range live {
			if _, ok := rows[k]; !ok {
				diffs = append(diffs, fmt.Sprintf("%s %s: a live entry without a row", t, k))
			}
		}
	}
	if len(diffs) > 10 {
		diffs = append(diffs[:10], fmt.Sprintf("and %d more", len(diffs)-10))
	}
	return strings.Join(diffs, "\n")
}

func uuidN(prefix byte, i int) string {
	return fmt.Sprintf("%c%07x-d9cb-469f-a165-70867728950e", prefix, i)
}

// `since purge` with a short retention removes the deleted entries older
// than it and nothing else, and moves the purge horizon. A device away
// past the horizon gets 409 purged and resyncs to exactly the database's
// rows.
func TestPurgeCommand(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	ctx := context.Background()
	exec(t, x.admin, fmt.Sprintf("INSERT INTO dbo.sites (id, tenant_id, name) VALUES ('%s', 42, N'a'), ('%s', 42, N'b'), ('%s', 42, N'c'), ('%s', 43, N'other'), ('%s', 42, N'stays')", idA, idB, idC, idD, uuidN('e', 1)))
	store := x.c.ChangeStore(x.cfg.Changes.Lease())
	e := x.serveAPI(store)
	stop := x.serving(store, "serve")
	tok := e.token("tenant_id:42")
	waitUntil(t, func() bool { code, _ := e.do("GET", "/sync/pull", tok, nil); return code == 200 })
	_, away := e.waitChange(tok, "", func(c map[string]any) bool { return keyOf(c) == idC })

	exec(t, x.admin, fmt.Sprintf("DELETE FROM dbo.sites WHERE id IN ('%s', '%s')", idA, idB))
	e.waitChange(tok, away, func(c map[string]any) bool { return c["op"] == "delete" && keyOf(c) == idB })
	stop()
	// Those deletes are old; one more delete is recent and stays.
	exec(t, x.admin, "UPDATE since.since_changes SET changed_at = DATEADD(day, -30, changed_at) WHERE deleted = 1")
	stop = x.serving(store, "serve")
	exec(t, x.admin, fmt.Sprintf("DELETE FROM dbo.sites WHERE id = '%s'", idC))
	e.waitChange(tok, away, func(c map[string]any) bool { return c["op"] == "delete" && keyOf(c) == idC })
	stop()
	liveBefore := len(x.liveEntries("sites"))

	x.cfg.Changes.RetentionDays = 7
	res, err := x.c.PurgeChanges(ctx, store, "purge-command", quietLog())
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 2 || res.Horizon == 0 {
		t.Fatalf("purge = %+v, want the 2 old deleted entries", res)
	}
	if h, err := store.PurgeHorizon(ctx); err != nil || h != res.Horizon {
		t.Fatalf("purge horizon %d %v, result %d", h, err, res.Horizon)
	}
	var deleted int
	x.admin.QueryRow("SELECT COUNT(*) FROM since.since_changes WHERE deleted = 1 AND source_table = CAST('sites' AS varbinary(128))").Scan(&deleted)
	if deleted != 1 || len(x.liveEntries("sites")) != liveBefore {
		t.Errorf("after the purge: %d deleted entries (want the recent one), %d live (want %d)", deleted, len(x.liveEntries("sites")), liveBefore)
	}

	// The device away past the horizon.
	if code, body := e.do("GET", "/sync/pull?cursor="+url.QueryEscape(away), tok, nil); code != 409 || body["reason"] != changes.ReasonPurged {
		t.Fatalf("pull from before the horizon: %d %v, want 409 purged", code, body)
	}
	all, _ := e.pull(tok, "")
	got := map[string]bool{}
	for _, c := range all {
		if c["op"] == "upsert" {
			got[c["table"].(string)+"/"+keyOf(c)] = true
		}
	}
	var want int
	x.admin.QueryRow("SELECT COUNT(*) FROM dbo.sites WHERE tenant_id = 42").Scan(&want)
	if len(got) != want || want == 0 || !got["sites/"+uuidN('e', 1)] {
		t.Errorf("resync: %v, want exactly the %d rows of tenant 42", got, want)
	}
	exec(t, x.admin, fmt.Sprintf("INSERT INTO dbo.sites (id, tenant_id, name) VALUES ('%s', 42, N'back')", idA))
	stop = x.serving(store, "serve")
	e.waitChange(tok, "", func(c map[string]any) bool { return keyOf(c) == idA && c["op"] == "upsert" })
	stop()
}

// `since rebuild` of every table, and of one table when a partial rebuild
// is marked, leaves since_changes equal to a fresh scan, with application
// writes running all through it: none is lost once serve resumes.
func TestRebuildCommand(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	ctx := context.Background()
	var vals []string
	for i := 0; i < 400; i++ {
		vals = append(vals, fmt.Sprintf("('%s', 42, N'n%d')", uuidN('a', i), i))
	}
	exec(t, x.admin, "INSERT INTO dbo.sites (id, tenant_id, name) VALUES "+strings.Join(vals, ", "))
	exec(t, x.admin, fmt.Sprintf("INSERT INTO dbo.rooms (id, site_id, label) VALUES ('%s', '%s', 'r0')", uuidN('b', 0), uuidN('a', 0)))
	store := x.c.ChangeStore(x.cfg.Changes.Lease())
	stop := x.serving(store, "serve")
	waitUntil(t, func() bool { return len(x.liveEntries("sites")) == 400 && !x.rebuildMarked() })
	stop()
	x.cfg.Changes.BatchRows = 7

	// Drift the rebuild must repair: a lost entry, a stale one, one for a
	// row that is gone.
	exec(t, x.admin,
		"DELETE FROM since.since_changes WHERE doc_id = CAST('"+uuidN('a', 1)+"' AS varbinary(1000))",
		"UPDATE since.since_changes SET version = 'h:00000000000000000000000000000000' WHERE doc_id = CAST('"+uuidN('a', 2)+"' AS varbinary(1000))")

	run := func(what string, prefix byte) {
		t.Helper()
		writes := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-writes:
					return
				default:
				}
				exec(t, x.admin,
					fmt.Sprintf("UPDATE dbo.sites SET name = N'%s %d' WHERE id = '%s'", what, i, uuidN('a', 10+i%300)),
					fmt.Sprintf("INSERT INTO dbo.sites (id, tenant_id, name) VALUES ('%s', 42, N'new')", uuidN(prefix, i)))
				if i%5 == 0 {
					exec(t, x.admin, fmt.Sprintf("DELETE FROM dbo.sites WHERE id = '%s'", uuidN('a', 100+i)))
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
		res, err := x.c.RebuildChanges(ctx, store, "rebuild-command", quietLog())
		close(writes)
		wg.Wait()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if what == "all" && res.Reason != changes.RebuildOnDemand || what == "rooms" && (len(res.Tables) != 1 || res.Tables[0] != "rooms") {
			t.Errorf("%s: rebuild %+v", what, res)
		}
		// serve resumes from the rebuild's position and catches up.
		stop := x.serving(store, "serve")
		waitUntil(t, func() bool { return x.sameAsScan("sites", "rooms") == "" })
		stop()
		if d := x.sameAsScan("sites", "rooms"); d != "" {
			t.Fatalf("%s: since_changes differs from a fresh scan:\n%s", what, d)
		}
	}
	run("all", 'c')

	// One table: a partial rebuild marked for rooms only.
	exec(t, x.admin, "DELETE FROM since.since_changes WHERE source_table = CAST('rooms' AS varbinary(128))")
	f, err := x.c.feedFor(store, "marker", quietLog())
	if err != nil {
		t.Fatal(err)
	}
	if err := f.side.Hold(ctx); err != nil {
		t.Fatal(err)
	}
	cur, _, _, err := f.src.current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.side.MarkRebuildAt(ctx, FeedPosition(cur, cur), "a test of one table", []string{"rooms"}); err != nil {
		t.Fatal(err)
	}
	f.side.Release()
	run("rooms", 'd')
	if len(x.liveEntries("rooms")) != 1 {
		t.Errorf("rooms entries %v", x.liveEntries("rooms"))
	}
}

// rebuildMarked reports a pending rebuild mark in since_changes.
func (x *connFixture) rebuildMarked() bool {
	x.t.Helper()
	var n int
	if err := x.admin.QueryRow("SELECT COUNT(*) FROM " + qualifiedTable + " WHERE " + bkOf(changes.DocRebuild)).Scan(&n); err != nil {
		x.t.Fatal(err)
	}
	return n > 0
}

func waitUntil(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
