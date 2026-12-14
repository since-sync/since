package sqlserver

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// setUpStore is a set-up test database and a store on it holding the lease.
func setUpStore(t *testing.T, ttl time.Duration) (*Store, *mssqlDatabase) {
	t.Helper()
	db := mssqlHarness{}.Database(t, 0).(*mssqlDatabase)
	s := openStore(t, db.raw, db.name, ttl)
	if _, ok, err := s.Acquire(context.Background(), "w", ttl); err != nil || !ok {
		t.Fatalf("acquire: %v %v", ok, err)
	}
	return s, db
}

func strp(s string) *string { return &s }

// write applies fn in one fenced transaction and commits.
func write(t *testing.T, s *Store, fn func(tx changes.WriteTx)) {
	t.Helper()
	ctx := context.Background()
	tx, err := s.Begin(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	fn(tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// The entry operations against a real server: what the applier writes,
// pull reads back, in byte order.
func TestStoreEntries(t *testing.T) {
	ctx := context.Background()
	s, _ := setUpStore(t, 30*time.Second)
	at := time.Date(2026, 12, 13, 10, 0, 0, 123456000, time.UTC)
	// Tricky strings for byte order (design 2.2): case, accents, a
	// character below and one above U+FFFF, a NUL, an empty key.
	docs := []string{"b", "B", "a", "é", "", "\U00010000", "a\u0001b", ""}
	write(t, s, func(tx changes.WriteTx) {
		first, last, err := tx.NextPositions(ctx, len(docs)+2)
		if err != nil || first != 1 || last != int64(len(docs))+2 {
			t.Fatalf("positions %d..%d %v", first, last, err)
		}
		var entries []changes.Entry
		for i, d := range docs {
			entries = append(entries, changes.Entry{SourceTable: "orders", DocID: d, Scope: "site:1", Version: strp("h:00000000000000000000000000000001"),
				Edits: 1, Position: int64(i + 1), Txn: 1, ChangedAt: at})
		}
		entries = append(entries,
			changes.Entry{SourceTable: "lines", DocID: "l1", Scope: "site:1", Version: strp("h:00000000000000000000000000000002"), Position: 9, Txn: 1, ChangedAt: at, Parent: strp("a")},
			changes.Entry{SourceTable: "lines", DocID: "l2", Scope: "site:2", Version: strp("h:00000000000000000000000000000003"), Position: 10, Txn: 1, ChangedAt: at, Parent: strp("b")})
		if err := tx.Upsert(ctx, entries); err != nil {
			t.Fatal(err)
		}
		if err := tx.SetAppliedThrough(ctx, last); err != nil {
			t.Fatal(err)
		}
	})

	rt, err := s.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Rollback(ctx)
	got, err := rt.Lookup(ctx, "orders", []string{"a", "é", "missing"})
	if err != nil || len(got) != 2 || got["é"].Position != 4 || !got["a"].ChangedAt.Equal(at) || *got["a"].Version != "h:00000000000000000000000000000001" {
		t.Fatalf("Lookup = %+v %v", got, err)
	}
	var keys []string
	for after := (*string)(nil); ; {
		page, err := rt.LiveKeys(ctx, "orders", after, 3)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, page...)
		if len(page) < 3 {
			break
		}
		after = &page[len(page)-1]
	}
	want := slices.Clone(docs)
	slices.Sort(want) // Go compares strings byte by byte
	if !slices.Equal(keys, want) {
		t.Errorf("LiveKeys order %q, want byte order %q", keys, want)
	}
	children, err := rt.Children(ctx, "lines", []string{"a", "b"})
	if err != nil || len(children) != 2 || *children[0].Parent != "a" || children[1].Scope != "site:2" {
		t.Errorf("Children = %+v %v", children, err)
	}
	tables, err := rt.LiveTables(ctx, []string{"orders"})
	if err != nil || len(tables) != 1 || tables[0].Table != "lines" || tables[0].Live != 2 || tables[0].Parented != 2 {
		t.Errorf("LiveTables = %+v %v", tables, err)
	}
	page, err := rt.(changes.PageSource).Page(ctx, []string{"site:1", "site:2", ""}, changes.Position{Pos: 2, Scope: "site:1", DocID: "B"}, 10, 4, false)
	if err != nil || len(page) != 4 || page[0].Position != 3 || page[3].Position != 6 {
		t.Errorf("Page = %+v %v", page, err)
	}
	if ok, err := rt.(changes.PageSource).HasChanges(ctx, []string{"site:2"}, changes.Position{Pos: 9}, 10); err != nil || !ok {
		t.Errorf("HasChanges = %v %v", ok, err)
	}
	if ok, err := rt.(changes.PageSource).HasChanges(ctx, []string{"site:2"}, changes.Through(10), 10); err != nil || ok {
		t.Errorf("HasChanges after the end = %v %v", ok, err)
	}
	if n, err := rt.(changes.EntryCounter).CountLive(ctx, []string{"site:1"}, 10, 100, 2*time.Second); err != nil || n != int64(len(docs))+1 {
		t.Errorf("CountLive = %d %v", n, err)
	}
	if n, err := rt.(changes.EntryCounter).CountLive(ctx, []string{"site:1"}, 10, 3, 2*time.Second); err != nil || n != 4 {
		t.Errorf("CountLive capped = %d %v, want 4 (limit+1)", n, err)
	}
	if list, err := rt.(changes.RangeReader).EntriesAfter(ctx, 8, 10, 10); err != nil || len(list) != 2 {
		t.Errorf("EntriesAfter = %+v %v", list, err)
	}
	rt.Rollback(ctx)

	// A move: the old-scope row marked deleted and the new live row in one
	// run, then a delete.
	write(t, s, func(tx changes.WriteTx) {
		first, _, err := tx.NextPositions(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Upsert(ctx, []changes.Entry{
			{SourceTable: "orders", DocID: "a", Scope: "site:1", Position: first, Txn: first, ChangedAt: at, Deleted: true, Edits: 2},
			{SourceTable: "orders", DocID: "a", Scope: "site:2", Position: first + 1, Txn: first, ChangedAt: at, Edits: 2, Version: strp("h:00000000000000000000000000000009")},
		}); err != nil {
			t.Fatal(err)
		}
		if err := tx.MarkDeleted(ctx, "orders", "b", "site:1", first+2, first, at); err != nil {
			t.Fatal(err)
		}
		if err := tx.SetAppliedThrough(ctx, first+2); err != nil {
			t.Fatal(err)
		}
	})
	rt, err = s.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if e, ok, err := rt.EntryAny(ctx, "orders", "a"); err != nil || !ok || e.Scope != "site:2" || e.Deleted {
		t.Errorf("EntryAny(a) = %+v %v %v", e, ok, err)
	}
	if e, ok, err := rt.EntryAny(ctx, "orders", "b"); err != nil || !ok || !e.Deleted || e.Edits != 2 || e.Position != 13 {
		t.Errorf("EntryAny(b) = %+v %v %v", e, ok, err)
	}
	rt.Rollback(ctx)

	// A TRUNCATE: every live row of the table at a position of its own.
	var marked int
	for {
		var n int
		write(t, s, func(tx changes.WriteTx) {
			var err error
			n, _, _, err = tx.MarkTableDeleted(ctx, "orders", 0, at, 3)
			if err != nil {
				t.Fatal(err)
			}
		})
		marked += n
		if n < 3 {
			break
		}
	}
	if marked != len(docs)-1 {
		t.Errorf("MarkTableDeleted marked %d", marked)
	}
	if pos, err := s.Position(ctx); err != nil || pos != 13+int64(marked) {
		t.Errorf("position = %d %v (no gap)", pos, err)
	}
}

// Purge removes deleted entries past retention, a whole position at a
// time, and moves the horizon with them; generation rows go as a prefix.
func TestStorePurge(t *testing.T) {
	ctx := context.Background()
	s, db := setUpStore(t, 30*time.Second)
	old := time.Now().Add(-48 * time.Hour).UTC()
	write(t, s, func(tx changes.WriteTx) {
		if _, _, err := tx.NextPositions(ctx, 4); err != nil {
			t.Fatal(err)
		}
		if err := tx.Upsert(ctx, []changes.Entry{
			{SourceTable: "t", DocID: "1", Scope: "*", Position: 1, Txn: 1, ChangedAt: old, Deleted: true},
			{SourceTable: "t", DocID: "2", Scope: "*", Position: 2, Txn: 2, ChangedAt: old, Deleted: true},
			{SourceTable: "t", DocID: "3", Scope: "*", Position: 2, Txn: 2, ChangedAt: old, Deleted: true},
			{SourceTable: "t", DocID: "4", Scope: "*", Position: 3, Txn: 3, ChangedAt: old},
			{SourceTable: "t", DocID: "5", Scope: "*", Position: 4, Txn: 4, ChangedAt: time.Now().UTC(), Deleted: true},
		}); err != nil {
			t.Fatal(err)
		}
	})
	o := changes.PurgeOptions{Retention: 24 * time.Hour, BatchRows: 2, TxLimit: 10 * time.Second}
	res, err := s.PurgeBatch(ctx, "w", o)
	if err != nil || res.Rows != 3 || res.Horizon != 2 {
		t.Fatalf("first batch = %+v %v (a position is never split)", res, err)
	}
	if res, err := s.PurgeBatch(ctx, "w", o); err != nil || res.Rows != 0 || res.Horizon != 2 {
		t.Errorf("second batch = %+v %v", res, err)
	}
	if h, err := s.PurgeHorizon(ctx); err != nil || h != 2 {
		t.Errorf("horizon = %d %v", h, err)
	}

	// Generations 1 (1..4), 2 (from 5, empty) and 3 (from 5): with the
	// horizon at 5 the first two lie wholly below it; the newest stays.
	if err := s.Release(ctx, "w"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, ok, err := s.Acquire(ctx, "w", 30*time.Second); err != nil || !ok {
			t.Fatal(err)
		}
	}
	if err := db.SetDoc(changes.DocPurgeHorizon, `{"n": 5}`); err != nil {
		t.Fatal(err)
	}
	if n, err := s.PurgeGenerations(ctx, "w", 10*time.Second); err != nil || n != 2 {
		t.Errorf("PurgeGenerations = %d %v", n, err)
	}
	if gens, err := s.Generations(ctx); err != nil || len(gens) != 1 || gens[0].Number != 3 {
		t.Errorf("generations = %+v %v", gens, err)
	}
	if state, err := s.ChangesState(ctx); err != nil || !strings.Contains(state, "1 generation(s)") {
		t.Errorf("ChangesState = %q %v", state, err)
	}
}

func TestStoreKeyColumns(t *testing.T) {
	ctx := context.Background()
	s, db := setUpStore(t, 30*time.Second)
	exec(t, db.admin, "CREATE TABLE dbo.lines (order_id int NOT NULL, line_no smallint NOT NULL, qty int, CONSTRAINT pk_lines PRIMARY KEY (order_id, line_no))")
	if cols, ok, err := s.KeyColumns(ctx, "lines"); err != nil || !ok || !slices.Equal(cols, []string{"order_id", "line_no"}) {
		t.Errorf("KeyColumns = %v %v %v", cols, ok, err)
	}
	if _, ok, err := s.KeyColumns(ctx, "nope"); err != nil || ok {
		t.Errorf("KeyColumns of a missing table = %v %v", ok, err)
	}
}

// The optional takeover of design 3.5, with the rights (the test login is
// an administrator): a writer asleep inside its transaction past the lease
// has its session ended, the standby acquires, the writer cannot commit.
func TestKillIdleWriter(t *testing.T) {
	ctx := context.Background()
	const ttl = time.Second
	db := mssqlHarness{}.Database(t, 0).(*mssqlDatabase)
	a, b := openStore(t, db.raw, db.name, ttl), openStore(t, db.raw, db.name, ttl)
	b.KillIdle = true
	if _, ok, err := a.Acquire(ctx, "a", ttl); err != nil || !ok {
		t.Fatal(err)
	}
	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.NextPositions(ctx, 2); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * ttl)
	for {
		l, ok, err := b.Acquire(ctx, "b", ttl)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			if l.Generation != 2 {
				t.Errorf("b's generation = %d", l.Generation)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the hung writer's session was never ended")
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err := tx.Commit(ctx); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("the hung writer's commit = %v, want ErrLeaseLost", err)
	}
	if pos, err := b.Position(ctx); err != nil || pos != 0 {
		t.Errorf("position = %d %v", pos, err)
	}
}

// Without the flag a standby never ends a session: it is told no while the
// writer's transaction holds the row.
func TestNoKillWithoutTheFlag(t *testing.T) {
	ctx := context.Background()
	const ttl = time.Second
	db := mssqlHarness{}.Database(t, 0).(*mssqlDatabase)
	a, b := openStore(t, db.raw, db.name, ttl), openStore(t, db.raw, db.name, ttl)
	if _, ok, err := a.Acquire(ctx, "a", ttl); err != nil || !ok {
		t.Fatal(err)
	}
	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	time.Sleep(ttl + ttl/2)
	for range 3 {
		if _, ok, err := b.Acquire(ctx, "b", ttl); err != nil || ok {
			t.Fatalf("b's acquire = %v %v, want false", ok, err)
		}
	}
	if err := tx.Extend(ctx); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("Extend after the lease lapsed = %v", err)
	}
}
