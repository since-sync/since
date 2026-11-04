package apply

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/changestest"
	"github.com/since-sync/since/internal/config"
)

// The test schema: sites carry their own scope, employees reach scope
// through sites (scopeFk), notes reference employees through a declared
// foreign key, nodes form a hierarchy, statuses are unscoped.
func testConfig() *config.Config {
	return &config.Config{Tables: map[string]config.Table{
		"sites":     {Scopes: map[string]bool{"tenant_id": true, "site_id": true}},
		"employees": {ScopeFk: map[string]string{"site_id": "sites"}, Exclude: []string{"secret"}},
		"notes":     {Scopes: map[string]bool{"tenant_id": true}},
		"nodes":     {Scopes: map[string]bool{"tenant_id": true}},
		"statuses":  {Unscoped: true},
	}}
}

func testCatalog() map[string]config.TableInfo {
	return map[string]config.TableInfo{
		"sites":     {PrimaryKey: []string{"id"}},
		"employees": {PrimaryKey: []string{"id"}},
		"notes": {PrimaryKey: []string{"id"}, ForeignKeys: []config.ForeignKey{
			{Columns: []string{"employee_id"}, TargetTable: "employees", TargetColumns: []string{"id"}}}},
		"nodes": {PrimaryKey: []string{"id"}, ForeignKeys: []config.ForeignKey{
			{Columns: []string{"parent_id"}, TargetTable: "nodes", TargetColumns: []string{"id"}}}},
		"statuses": {PrimaryKey: []string{"id"}},
	}
}

var commitAt = time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)

func newApplier(opts Options) *Applier { return New(testConfig(), testCatalog(), opts) }

// apply runs one transaction and fails the test on an error.
func apply(t *testing.T, a *Applier, db *changestest.DB, list ...Change) (int64, int64) {
	t.Helper()
	first, last, err := a.Apply(context.Background(), db, Txn{Changes: list, CommitAt: commitAt, FeedPosition: "0/1"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	return first, last
}

func site(id string, tenant, siteN int64, name string) Change {
	return Change{Table: "sites", Op: Insert, Key: id, Values: map[string]any{"id": id, "tenant_id": tenant, "site_id": siteN, "name": name}}
}

func emp(id, siteID, name string) Change {
	vals := map[string]any{"id": id, "name": name, "site_id": nil}
	if siteID != "" {
		vals["site_id"] = siteID
	}
	return Change{Table: "employees", Op: Insert, Key: id, Values: vals}
}

func node(id, parent string) Change {
	vals := map[string]any{"id": id, "tenant_id": int64(1), "parent_id": nil}
	if parent != "" {
		vals["parent_id"] = parent
	}
	return Change{Table: "nodes", Op: Insert, Key: id, Values: vals}
}

func update(c Change) Change { c.Op = Update; return c }

func del(table, key string) Change { return Change{Table: table, Op: Delete, OldKey: key} }

func mustLive(t *testing.T, db *changestest.DB, table, doc string) changes.Entry {
	t.Helper()
	e, ok := db.Live(table, doc)
	if !ok {
		t.Fatalf("%s/%s: no live entry", table, doc)
	}
	return e
}

func row(t *testing.T, db *changestest.DB, table, doc, scope string) changes.Entry {
	t.Helper()
	e, ok := db.Rows[changestest.Key{Table: table, Doc: doc, Scope: scope}]
	if !ok {
		t.Fatalf("%s/%s at %q: no row", table, doc, scope)
	}
	return e
}

const scopeA = "site_id:7,tenant_id:42"
const scopeB = "site_id:8,tenant_id:42"

func TestInsertScopes(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	first, last := apply(t, a, db,
		site("s1", 42, 7, "north"),
		emp("e1", "s1", "ann"),
		Change{Table: "statuses", Op: Insert, Key: "open", Values: map[string]any{"id": "open"}},
		Change{Table: "sites", Op: Insert, Key: "s2", Values: map[string]any{"id": "s2", "tenant_id": int64(42), "site_id": nil}},
		emp("e2", "", "parentless"),
		Change{Table: "ignored", Op: Insert, Key: "x", Values: map[string]any{"id": "x"}},
	)
	if first != 1 || last != 5 {
		t.Fatalf("positions %d..%d, want 1..5", first, last)
	}
	s1 := mustLive(t, db, "sites", "s1")
	if s1.Scope != scopeA || s1.Version == nil || s1.Edits != 1 || s1.Txn != 1 || !s1.ChangedAt.Equal(commitAt) {
		t.Fatalf("s1 = %+v", s1)
	}
	e1 := mustLive(t, db, "employees", "e1")
	if e1.Scope != scopeA || e1.Parent == nil || *e1.Parent != "s1" || e1.Txn != 1 {
		t.Fatalf("e1 = %+v", e1)
	}
	if e1.Position < s1.Position {
		t.Fatalf("child at %d before its parent at %d", e1.Position, s1.Position)
	}
	if got := mustLive(t, db, "statuses", "open").Scope; got != changes.ScopeEveryone {
		t.Fatalf("unscoped scope %q", got)
	}
	if got := mustLive(t, db, "sites", "s2").Scope; got != changes.ScopeNone {
		t.Fatalf("NULL scope column gave %q", got)
	}
	if e2 := mustLive(t, db, "employees", "e2"); e2.Scope != changes.ScopeNone || e2.Parent != nil {
		t.Fatalf("e2 = %+v", e2)
	}
	if db.Applied != 5 || db.Feed != "0/1" {
		t.Fatalf("applied_through %d, feed %q", db.Applied, db.Feed)
	}
}

func TestExcludedColumnsDoNotChangeVersion(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, site("s1", 42, 7, "n"), emp("e1", "s1", "ann"))
	before := mustLive(t, db, "employees", "e1")
	c := update(emp("e1", "s1", "ann"))
	c.Values["secret"] = "changed"
	if first, _ := apply(t, a, db, c); first != 0 {
		t.Fatalf("an excluded column wrote an entry")
	}
	if after := mustLive(t, db, "employees", "e1"); after != before {
		t.Fatalf("entry changed: %+v", after)
	}
}

func TestNoOp(t *testing.T) {
	db := changestest.New()
	waits := 0
	a := newApplier(Options{WaitVisible: func(context.Context, Txn) error { waits++; return nil }})
	apply(t, a, db, site("s1", 42, 7, "north"), emp("e1", "s1", "ann"))
	before := db.All()
	first, last, err := a.Apply(context.Background(), db, Txn{Changes: []Change{update(site("s1", 42, 7, "north")), update(emp("e1", "s1", "ann"))}, CommitAt: commitAt.Add(time.Hour), FeedPosition: "0/2"})
	if err != nil || first != 0 || last != 0 {
		t.Fatalf("no-op Apply = %d, %d, %v", first, last, err)
	}
	after := db.All()
	if fmt.Sprint(before) != fmt.Sprint(after) {
		t.Fatalf("a no-op changed entries:\n%v\n%v", before, after)
	}
	if db.Applied != 2 || db.Counter != 2 || db.Feed != "0/2" {
		t.Fatalf("applied %d counter %d feed %q", db.Applied, db.Counter, db.Feed)
	}
	if waits != 1 {
		t.Fatalf("WaitVisible ran %d times, want once (not for the no-op)", waits)
	}
}

func TestVersionChange(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, site("s1", 42, 7, "north"))
	v1 := *mustLive(t, db, "sites", "s1").Version
	first, last := apply(t, a, db, update(site("s1", 42, 7, "south")))
	if first != 2 || last != 2 {
		t.Fatalf("positions %d..%d", first, last)
	}
	e := mustLive(t, db, "sites", "s1")
	if *e.Version == v1 || e.Edits != 2 || e.Position != 2 || e.Scope != scopeA {
		t.Fatalf("after update %+v", e)
	}
	if len(db.Rows) != 1 {
		t.Fatalf("an update in place left %d rows", len(db.Rows))
	}
}

func TestMoveWritesExitRow(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, site("s1", 42, 7, "north"))
	apply(t, a, db, update(site("s1", 42, 8, "north")))
	old := row(t, db, "sites", "s1", scopeA)
	live := mustLive(t, db, "sites", "s1")
	if !old.Deleted || old.Position != 2 || old.Txn != 2 {
		t.Fatalf("exit row %+v", old)
	}
	if live.Scope != scopeB || live.Position != 3 || live.Txn != 2 || live.Edits != 2 {
		t.Fatalf("live row %+v", live)
	}
	// Back to the first scope: the deleted row there comes back to life.
	apply(t, a, db, update(site("s1", 42, 7, "north")))
	back := mustLive(t, db, "sites", "s1")
	if back.Scope != scopeA || back.Position != 5 {
		t.Fatalf("came back as %+v", back)
	}
	if e := row(t, db, "sites", "s1", scopeB); !e.Deleted || e.Position != 4 {
		t.Fatalf("second exit row %+v", e)
	}
}

func TestParentMoveRescopesChildren(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	_, before := apply(t, a, db, site("s1", 42, 7, "north"), emp("e1", "s1", "ann"), emp("e2", "s1", "bob"))
	apply(t, a, db, update(site("s1", 42, 8, "north")))
	sOld := row(t, db, "sites", "s1", scopeA)
	sNew := mustLive(t, db, "sites", "s1")
	for _, id := range []string{"e1", "e2"} {
		exit := row(t, db, "employees", id, scopeA)
		live := mustLive(t, db, "employees", id)
		if !exit.Deleted || live.Scope != scopeB || *live.Parent != "s1" {
			t.Fatalf("%s: exit %+v live %+v", id, exit, live)
		}
		// Exits: children before parents. Upserts: parents before children.
		if exit.Position > sOld.Position {
			t.Fatalf("%s exit at %d after the parent's exit at %d", id, exit.Position, sOld.Position)
		}
		if live.Position < sNew.Position {
			t.Fatalf("%s live at %d before the parent's live row at %d", id, live.Position, sNew.Position)
		}
		if live.Version == nil || *live.Version != *row(t, db, "employees", id, scopeA).Version {
			t.Fatalf("%s: a rescope changed the version", id)
		}
		if live.Txn != before+1 || exit.Txn != before+1 {
			t.Fatalf("%s: txn %d and %d, want the transaction's first position %d", id, exit.Txn, live.Txn, before+1)
		}
	}
	if db.Applied != db.Counter {
		t.Fatalf("applied_through %d, counter %d", db.Applied, db.Counter)
	}
}

func TestChildBeforeParentInOneTransaction(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, emp("e1", "s9", "ann"), site("s9", 42, 7, "late"))
	e := mustLive(t, db, "employees", "e1")
	s := mustLive(t, db, "sites", "s9")
	if e.Scope != scopeA {
		t.Fatalf("child scope %q: it must take the parent's from the same transaction", e.Scope)
	}
	if s.Position >= e.Position {
		t.Fatalf("parent at %d, child at %d", s.Position, e.Position)
	}
}

func TestChildMovesToAnotherParent(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, site("s1", 42, 7, "a"), site("s2", 42, 8, "b"), emp("e1", "s1", "ann"))
	apply(t, a, db, update(emp("e1", "s2", "ann")))
	if exit := row(t, db, "employees", "e1", scopeA); !exit.Deleted {
		t.Fatalf("no exit row: %+v", exit)
	}
	live := mustLive(t, db, "employees", "e1")
	if live.Scope != scopeB || *live.Parent != "s2" {
		t.Fatalf("live %+v", live)
	}
	// A parent change within the same scope rewrites the row: the parent
	// is part of the entry.
	apply(t, a, db, site("s3", 42, 8, "c"))
	before := mustLive(t, db, "employees", "e1").Position
	apply(t, a, db, update(emp("e1", "s3", "ann")))
	after := mustLive(t, db, "employees", "e1")
	if after.Position == before || *after.Parent != "s3" || after.Scope != scopeB {
		t.Fatalf("parent change: %+v", after)
	}
}

func TestDeleteRescopesChildren(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, site("s1", 42, 7, "north"), emp("e1", "s1", "ann"))
	apply(t, a, db, del("sites", "s1"))
	s := row(t, db, "sites", "s1", scopeA)
	if !s.Deleted || s.Scope != scopeA {
		t.Fatalf("deleted parent %+v", s)
	}
	exit := row(t, db, "employees", "e1", scopeA)
	live := mustLive(t, db, "employees", "e1")
	if !exit.Deleted || live.Scope != changes.ScopeNone || *live.Parent != "s1" {
		t.Fatalf("child exit %+v live %+v", exit, live)
	}
	if exit.Position > s.Position {
		t.Fatalf("child exit at %d after the parent's delete at %d", exit.Position, s.Position)
	}

	// Undelete: the parent comes back and takes its children with it.
	apply(t, a, db, site("s1", 42, 7, "north"))
	back := mustLive(t, db, "sites", "s1")
	child := mustLive(t, db, "employees", "e1")
	if back.Scope != scopeA || child.Scope != scopeA || child.Position < back.Position {
		t.Fatalf("after undelete parent %+v child %+v", back, child)
	}
}

func TestDeleteChildAndParentTogether(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, site("s1", 42, 7, "north"), emp("e1", "s1", "ann"),
		Change{Table: "notes", Op: Insert, Key: "n1", Values: map[string]any{"id": "n1", "tenant_id": int64(42), "employee_id": "e1"}})
	apply(t, a, db, del("sites", "s1"), del("employees", "e1"), del("notes", "n1"))
	n := row(t, db, "notes", "n1", "tenant_id:42")
	e := row(t, db, "employees", "e1", scopeA)
	s := row(t, db, "sites", "s1", scopeA)
	if !(n.Deleted && e.Deleted && s.Deleted) {
		t.Fatalf("not all deleted: %+v %+v %+v", n, e, s)
	}
	if !(n.Position < e.Position && e.Position < s.Position) {
		t.Fatalf("delete order notes %d, employees %d, sites %d: want children first", n.Position, e.Position, s.Position)
	}
	if _, ok := db.Live("employees", "e1"); ok {
		t.Fatalf("a deleted child was rescoped instead")
	}
}

func TestTruncate(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{BatchRows: 2})
	apply(t, a, db, site("s1", 42, 7, "a"), site("s2", 42, 8, "b"), site("s3", 42, 7, "c"),
		emp("e1", "s1", "ann"), emp("e2", "s2", "bob"), emp("e3", "", "cy"))
	before := db.Counter
	commits := db.Commits
	first, last := apply(t, a, db, Change{Table: "sites", Op: Truncate})
	if first != before+1 {
		t.Fatalf("first %d, want %d", first, before+1)
	}
	for _, id := range []string{"s1", "s2", "s3"} {
		if _, ok := db.Live("sites", id); ok {
			t.Fatalf("site %s still live", id)
		}
	}
	for _, id := range []string{"e1", "e2", "e3"} {
		e := mustLive(t, db, "employees", id)
		if e.Scope != changes.ScopeNone {
			t.Fatalf("%s at %q after its parent table was truncated", id, e.Scope)
		}
	}
	// Children leave their scope before their parents are deleted.
	for _, id := range []string{"e1", "e2"} {
		exit := row(t, db, "employees", id, map[string]string{"e1": scopeA, "e2": scopeB}[id])
		if !exit.Deleted || exit.Position >= row(t, db, "sites", "s1", scopeA).Position {
			t.Fatalf("%s exit %+v", id, exit)
		}
		if exit.Txn != first {
			t.Fatalf("%s txn %d, want %d", id, exit.Txn, first)
		}
	}
	if last != db.Counter || db.Applied != last {
		t.Fatalf("last %d counter %d applied %d", last, db.Counter, db.Applied)
	}
	if db.Commits-commits < 3 {
		t.Fatalf("%d commits for a truncate in batches of 2", db.Commits-commits)
	}
	for i, at := range db.AppliedAt[len(db.AppliedAt)-(db.Commits-commits) : len(db.AppliedAt)-1] {
		if at != before {
			t.Fatalf("applied_through moved to %d in batch %d, before the last batch", at, i)
		}
	}
}

func TestTruncateThenInsert(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, site("s1", 42, 7, "a"), site("s2", 42, 8, "b"), emp("e1", "s1", "ann"))
	apply(t, a, db,
		update(site("s2", 42, 8, "dropped by the truncate")),
		Change{Table: "sites", Op: Truncate},
		site("s1", 42, 8, "again"),
	)
	if _, ok := db.Live("sites", "s2"); ok {
		t.Fatalf("s2 survived the truncate")
	}
	s1 := mustLive(t, db, "sites", "s1")
	if s1.Scope != scopeB || s1.Edits != 1 {
		t.Fatalf("s1 after truncate and insert %+v", s1)
	}
	e1 := mustLive(t, db, "employees", "e1")
	if e1.Scope != scopeB || e1.Position < s1.Position {
		t.Fatalf("e1 must follow its re-inserted parent: %+v (parent at %d)", e1, s1.Position)
	}
}

func TestPrimaryKeyChange(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, site("s1", 42, 7, "a"), emp("e1", "s1", "ann"))
	c := update(site("s1-new", 42, 7, "a"))
	c.OldKey = "s1"
	apply(t, a, db, c)
	if _, ok := db.Live("sites", "s1"); ok {
		t.Fatalf("old key still live")
	}
	if old := row(t, db, "sites", "s1", scopeA); !old.Deleted {
		t.Fatalf("old key row %+v", old)
	}
	if n := mustLive(t, db, "sites", "s1-new"); n.Scope != scopeA {
		t.Fatalf("new key %+v", n)
	}
	// The child still names the old key: it has no live parent now.
	if e := mustLive(t, db, "employees", "e1"); e.Scope != changes.ScopeNone {
		t.Fatalf("child of the old key at %q", e.Scope)
	}
}

func TestUnknownVersion(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	apply(t, a, db, site("s1", 42, 7, "a"))
	c := update(site("s1", 42, 7, "a"))
	delete(c.Values, "name")
	c.Unknown = true
	first, _ := apply(t, a, db, c)
	e := mustLive(t, db, "sites", "s1")
	if first == 0 || e.Version != nil || e.Scope != scopeA {
		t.Fatalf("unknown version: first %d entry %+v", first, e)
	}
	// Unknown is always a write, even when nothing else changed.
	if again, _ := apply(t, a, db, c); again == 0 {
		t.Fatalf("an unknown version wrote nothing")
	}
	// A full image in the same transaction fills the omitted value in.
	full := update(site("s1", 42, 7, "b"))
	apply(t, a, db, full, c)
	if e := mustLive(t, db, "sites", "s1"); e.Version == nil {
		t.Fatalf("the omitted value was in the transaction's earlier image; version should be known")
	}
	// A scope column omitted as unchanged keeps the scope.
	noScope := update(site("s1", 42, 7, "a"))
	delete(noScope.Values, "site_id")
	noScope.Unknown = true
	apply(t, a, db, noScope)
	if e := mustLive(t, db, "sites", "s1"); e.Scope != scopeA {
		t.Fatalf("scope %q after an omitted scope column", e.Scope)
	}
}

func TestSelfReferencingOrder(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	// Grandchild first, root last, in source order.
	apply(t, a, db, node("c", "b"), node("b", "a"), node("x", "outside"), node("a", ""))
	pa := mustLive(t, db, "nodes", "a").Position
	pb := mustLive(t, db, "nodes", "b").Position
	pc := mustLive(t, db, "nodes", "c").Position
	if !(pa < pb && pb < pc) {
		t.Fatalf("positions a %d, b %d, c %d: want root first", pa, pb, pc)
	}
	// A cycle inside one transaction does not hang.
	apply(t, a, db, node("p", "q"), node("q", "p"))
}

func TestBatchesAndPositions(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{BatchRows: 3})
	var list []Change
	for i := range 10 {
		list = append(list, site(fmt.Sprintf("s%02d", i), 42, int64(i), "x"))
	}
	first, last := apply(t, a, db, list...)
	if first != 1 || last != 10 {
		t.Fatalf("positions %d..%d", first, last)
	}
	seen := map[int64]bool{}
	for _, e := range db.All() {
		if e.Txn != 1 {
			t.Fatalf("%s txn %d, want 1", e.DocID, e.Txn)
		}
		seen[e.Position] = true
	}
	for p := int64(1); p <= 10; p++ {
		if !seen[p] {
			t.Fatalf("position %d missing", p)
		}
	}
	if len(db.Writes) != 4 {
		t.Fatalf("%d write transactions, want 4", len(db.Writes))
	}
	for i, w := range db.Writes {
		if w > 3 {
			t.Fatalf("batch %d wrote %d rows", i, w)
		}
	}
	for i, at := range db.AppliedAt[:3] {
		if at != 0 {
			t.Fatalf("applied_through %d after batch %d", at, i)
		}
	}
	if db.Applied != 10 {
		t.Fatalf("applied_through %d", db.Applied)
	}
}

func TestReplayAfterFailedBatch(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{BatchRows: 2})
	apply(t, a, db, site("s1", 42, 7, "a"), emp("e1", "s1", "x"), emp("e2", "s1", "y"))
	applied := db.Applied
	txn := Txn{CommitAt: commitAt, FeedPosition: "0/9", Changes: []Change{
		update(site("s1", 42, 8, "a")), emp("e3", "s1", "z"), site("s2", 42, 9, "b"), emp("e4", "s2", "w"),
	}}
	db.FailCommit = db.Commits + 2
	if _, _, err := a.Apply(context.Background(), db, txn); !errors.Is(err, changestest.ErrCommit) {
		t.Fatalf("Apply = %v, want the commit failure", err)
	}
	if db.Applied != applied || db.Feed == "0/9" {
		t.Fatalf("a failed Apply moved applied_through to %d or the feed to %q", db.Applied, db.Feed)
	}
	if _, last, err := a.Apply(context.Background(), db, txn); err != nil || last != db.Counter {
		t.Fatalf("replay = %d, %v (counter %d)", last, err, db.Counter)
	}
	if db.Applied != db.Counter || db.Feed != "0/9" {
		t.Fatalf("applied %d counter %d feed %q", db.Applied, db.Counter, db.Feed)
	}
	for _, id := range []string{"e1", "e2", "e3"} {
		if e := mustLive(t, db, "employees", id); e.Scope != scopeB {
			t.Fatalf("%s at %q", id, e.Scope)
		}
	}
	if e := mustLive(t, db, "employees", "e4"); e.Scope != "site_id:9,tenant_id:42" {
		t.Fatalf("e4 at %q", e.Scope)
	}
	positions := map[int64]string{}
	for k, e := range db.Rows {
		if prev, dup := positions[e.Position]; dup {
			t.Fatalf("position %d held by %s and %v", e.Position, prev, k)
		}
		positions[e.Position] = fmt.Sprint(k)
	}
	// A third run changes nothing.
	if first, _, err := a.Apply(context.Background(), db, txn); err != nil || first != 0 {
		t.Fatalf("third run = %d, %v", first, err)
	}
}

func TestWaitVisibleError(t *testing.T) {
	db := changestest.New()
	boom := errors.New("not visible")
	a := newApplier(Options{WaitVisible: func(context.Context, Txn) error { return boom }})
	if _, _, err := a.Apply(context.Background(), db, Txn{Changes: []Change{site("s1", 42, 7, "a")}}); !errors.Is(err, boom) {
		t.Fatalf("Apply = %v", err)
	}
	if db.Counter != 0 || len(db.Rows) != 0 {
		t.Fatalf("wrote before the visibility wait")
	}
}

func TestExtendOnLongBatch(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{ExtendEvery: time.Nanosecond})
	apply(t, a, db, site("s1", 42, 7, "a"), site("s2", 42, 8, "b"))
	if db.Extends == 0 {
		t.Fatalf("Extend never called")
	}
}

func TestDeleteOfUnknownDocument(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{})
	if first, _ := apply(t, a, db, del("sites", "never")); first != 0 {
		t.Fatalf("a delete without an entry wrote one")
	}
	// Insert and delete in one transaction: nothing to tell anyone.
	if first, _ := apply(t, a, db, site("s1", 42, 7, "a"), del("sites", "s1")); first != 0 {
		t.Fatalf("insert then delete wrote an entry")
	}
}

// TestReplayAfterEveryBatch fails the commit of each batch in turn, then
// applies the same transaction again: the result is the clean run's, with
// no position used twice and applied_through only at the end.
func TestReplayAfterEveryBatch(t *testing.T) {
	setup := []Change{site("s1", 42, 7, "a"), site("s2", 42, 8, "b"), emp("e1", "s1", "x"), emp("e2", "s1", "y"), emp("e3", "s2", "z"),
		node("r", ""), node("k", "r")}
	txn := Txn{CommitAt: commitAt, FeedPosition: "0/9", Changes: []Change{
		update(site("s1", 42, 9, "a")), del("sites", "s2"), emp("e4", "s1", "w"), update(emp("e2", "s3", "y")),
		site("s3", 42, 10, "c"), node("k2", "k"), {Table: "statuses", Op: Truncate},
	}}
	live := func(db *changestest.DB) string {
		var out []string
		for _, e := range db.All() {
			if !e.Deleted {
				out = append(out, e.SourceTable+"/"+e.DocID+"@"+e.Scope)
			}
		}
		return fmt.Sprint(out)
	}
	clean := changestest.New()
	a := newApplier(Options{BatchRows: 2})
	apply(t, a, clean, setup...)
	if _, _, err := a.Apply(context.Background(), clean, txn); err != nil {
		t.Fatal(err)
	}
	want := live(clean)
	for k := 1; ; k++ {
		db := changestest.New()
		apply(t, a, db, setup...)
		start := db.Applied
		db.FailCommit = db.Commits + k
		_, _, err := a.Apply(context.Background(), db, txn)
		if err == nil {
			if k < 4 {
				t.Fatalf("only %d batches: the test needs more", k-1)
			}
			break // k is past the last batch
		}
		if db.Applied != start {
			t.Fatalf("batch %d: applied_through moved on a failed Apply", k)
		}
		if _, _, err := a.Apply(context.Background(), db, txn); err != nil {
			t.Fatalf("batch %d: replay: %v", k, err)
		}
		if got := live(db); got != want {
			t.Fatalf("batch %d failed, replay left\n%s\nwant\n%s", k, got, want)
		}
		if db.Applied != db.Counter {
			t.Fatalf("batch %d: applied %d counter %d", k, db.Applied, db.Counter)
		}
		seen := map[int64]bool{}
		for _, e := range db.All() {
			if seen[e.Position] {
				t.Fatalf("batch %d: position %d twice", k, e.Position)
			}
			seen[e.Position] = true
			// Every entry of the transaction, whichever attempt wrote it,
			// names the transaction's first position.
			if e.Position > start && e.Txn != start+1 {
				t.Fatalf("batch %d: %s/%s at %d has txn %d, want %d", k, e.SourceTable, e.DocID, e.Position, e.Txn, start+1)
			}
		}
	}
}

// TestReplayWithNothingLeftToWrite: the attempt that failed committed every
// entry write and only its last step failed. The replay writes nothing,
// yet applied_through must cover the positions the first attempt used.
func TestReplayWithNothingLeftToWrite(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{BatchRows: 2})
	apply(t, a, db, site("s1", 42, 7, "a"), site("s2", 42, 8, "b"), site("s3", 42, 9, "c"))
	txn := Txn{CommitAt: commitAt, FeedPosition: "0/7", Changes: []Change{{Table: "sites", Op: Truncate}}}
	// Truncate batches commit on their own; fail the final transaction.
	db.FailCommit = db.Commits + 3
	if _, _, err := a.Apply(context.Background(), db, txn); !errors.Is(err, changestest.ErrCommit) {
		t.Fatalf("Apply = %v", err)
	}
	if db.Applied != 3 || db.Counter != 6 {
		t.Fatalf("applied %d counter %d after the failure", db.Applied, db.Counter)
	}
	if _, _, err := a.Apply(context.Background(), db, txn); err != nil {
		t.Fatal(err)
	}
	if db.Applied != 6 || db.Counter != 6 || db.Feed != "0/7" {
		t.Fatalf("applied %d counter %d feed %q after the replay", db.Applied, db.Counter, db.Feed)
	}
}

// The plan is read in one read transaction, whatever its size, and no
// write transaction is opened to read.
func TestPlanReadsInOneReadTransaction(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{BatchRows: 2})
	var list []Change
	for i := range 9 {
		list = append(list, site(fmt.Sprintf("s%d", i), 42, int64(i), "a"), emp(fmt.Sprintf("e%d", i), fmt.Sprintf("s%d", i), "x"))
	}
	apply(t, a, db, list...)
	if db.Reads != 1 {
		t.Fatalf("%d read transactions for one plan, want 1", db.Reads)
	}
	// Every write transaction wrote: none was opened only to read.
	if db.Begins != len(db.Writes) {
		t.Fatalf("%d write transactions opened, %d committed writes", db.Begins, len(db.Writes))
	}
}

// A plan read under one counter and written after the counter moved is
// refused by the write transaction's check, and planned again.
func TestStalePlanIsPlannedAgain(t *testing.T) {
	db := changestest.New()
	a := newApplier(Options{BatchRows: 2})
	apply(t, a, db, site("s1", 42, 7, "a"), emp("e1", "s1", "x"))
	// Another writer commits a transaction between the plan and the
	// first write: the counter and applied_through move by one.
	db.BeforeWrite = func(db *changestest.DB) {
		db.BeforeWrite = nil
		db.Mu.Lock()
		defer db.Mu.Unlock()
		db.Counter++
		db.Applied = db.Counter
		db.Rows[changestest.Key{Table: "statuses", Doc: "other", Scope: changes.ScopeEveryone}] = changes.Entry{SourceTable: "statuses", DocID: "other",
			Scope: changes.ScopeEveryone, Position: db.Counter, Txn: db.Counter, Edits: 1}
	}
	reads := db.Reads
	first, last := apply(t, a, db, update(site("s1", 42, 8, "a")))
	if db.Stale != 1 || db.Reads-reads != 2 {
		t.Fatalf("%d stale refusals and %d plans, want 1 and 2", db.Stale, db.Reads-reads)
	}
	// The second plan starts after the other writer's position.
	if first != 4 || last != 7 || db.Applied != 7 || db.Counter != 7 {
		t.Fatalf("positions %d..%d, applied %d, counter %d; want 4..7 applied through 7", first, last, db.Applied, db.Counter)
	}
	if e := mustLive(t, db, "employees", "e1"); e.Scope != scopeB {
		t.Fatalf("e1 at %q after the re-plan", e.Scope)
	}

	// A plan that is stale every time is an error after maxPlans tries.
	var moves int
	var mover func(db *changestest.DB)
	mover = func(db *changestest.DB) {
		moves++
		db.Mu.Lock()
		db.Counter++
		db.Applied = db.Counter
		db.Mu.Unlock()
		db.BeforeWrite = mover
	}
	db.BeforeWrite = mover
	if _, _, err := a.Apply(context.Background(), db, Txn{Changes: []Change{update(site("s1", 42, 9, "a"))}, CommitAt: commitAt}); !errors.Is(err, changes.ErrStalePlan) {
		t.Fatalf("Apply = %v, want ErrStalePlan", err)
	}
	if moves != maxPlans {
		t.Fatalf("%d plans, want %d", moves, maxPlans)
	}
}

// A replay reads the children of every changed parent, in one query per
// child table for a batch of parents: never one query per parent.
func TestReplayReadsChildrenInBatches(t *testing.T) {
	const parents = 60
	db := changestest.New()
	a := newApplier(Options{BatchRows: 100})
	var setup, moves []Change
	for i := range parents {
		s := fmt.Sprintf("s%d", i)
		setup = append(setup, site(s, 42, 7, "a"), emp("e"+s, s, "x"))
		moves = append(moves, update(site(s, 42, 8, "a")))
	}
	apply(t, a, db, setup...)
	txn := Txn{CommitAt: commitAt, FeedPosition: "0/9", Changes: moves}
	// Batches of 100 writes: 60 parents and 60 children, each moving,
	// make 240 writes; the second batch's commit fails.
	db.FailCommit = db.Commits + 2
	if _, _, err := a.Apply(context.Background(), db, txn); !errors.Is(err, changestest.ErrCommit) {
		t.Fatalf("Apply = %v", err)
	}
	queries := db.Queries
	if _, _, err := a.Apply(context.Background(), db, txn); err != nil {
		t.Fatal(err)
	}
	// Two bookkeeping reads, one lookup of the sites, one read of their
	// children and one read of the positions the failed attempt used.
	if got := db.Queries - queries; got > 5 {
		t.Fatalf("the replay made %d queries for %d parents", got, parents)
	}
	for i := range parents {
		if e := mustLive(t, db, "employees", fmt.Sprintf("es%d", i)); e.Scope != scopeB {
			t.Fatalf("es%d at %q after the replay", i, e.Scope)
		}
	}
	if db.Applied != db.Counter {
		t.Fatalf("applied %d counter %d", db.Applied, db.Counter)
	}
}

// TestReplayOfAShorterTransaction: a feed that merges source transactions
// (MongoDB) may, after an interrupted attempt, hand the applier a shorter
// merge first: the replay holds only the transactions before the one whose
// parent moved. The children that attempt moved half way (old-scope row
// committed, live row not) must still end live under the parent.
func TestReplayOfAShorterTransaction(t *testing.T) {
	setup := []Change{site("s1", 42, 7, "a"), emp("e1", "s1", "x"), emp("e2", "s1", "y"), emp("e3", "s1", "z")}
	first := []Change{site("s9", 43, 1, "other")}
	move := []Change{update(site("s1", 42, 8, "a"))}
	for k := 1; ; k++ {
		db := changestest.New()
		a := newApplier(Options{BatchRows: 2})
		apply(t, a, db, setup...)
		db.FailCommit = db.Commits + k
		merged := Txn{CommitAt: commitAt, FeedPosition: "0/9", Changes: append(append([]Change{}, first...), move...)}
		if _, _, err := a.Apply(context.Background(), db, merged); err == nil {
			if k < 3 {
				t.Fatalf("only %d batches: the test needs more", k-1)
			}
			break
		}
		// The replay merges less: the first source transaction alone, then the move.
		if _, _, err := a.Apply(context.Background(), db, Txn{CommitAt: commitAt, FeedPosition: "0/8", Changes: first}); err != nil {
			t.Fatalf("batch %d: replay of the first: %v", k, err)
		}
		if _, _, err := a.Apply(context.Background(), db, Txn{CommitAt: commitAt, FeedPosition: "0/9", Changes: move}); err != nil {
			t.Fatalf("batch %d: replay of the move: %v", k, err)
		}
		for _, id := range []string{"e1", "e2", "e3"} {
			e, ok := db.Live("employees", id)
			if !ok || e.Scope != scopeB {
				t.Fatalf("batch %d failed: %s live=%v at %q, want %q", k, id, ok, e.Scope, scopeB)
			}
		}
		if db.Applied != db.Counter {
			t.Fatalf("batch %d: applied %d counter %d", k, db.Applied, db.Counter)
		}
	}
}

// TestReplayOfAnInterruptedTruncate: the replay of a TRUNCATE of a scopeFk
// child table cut short between batches finds the children the attempt
// already deleted. They are gone with the table and must stay gone: the
// stranded children pass is not for them.
func TestReplayOfAnInterruptedTruncate(t *testing.T) {
	setup := []Change{site("s1", 42, 7, "a"), emp("e1", "s1", "x"), emp("e2", "s1", "y"), emp("e3", "s1", "z"), emp("e4", "s1", "w")}
	truncate := Txn{CommitAt: commitAt, FeedPosition: "0/9", Changes: []Change{{Table: "employees", Op: Truncate}}}
	for k := 1; ; k++ {
		db := changestest.New()
		a := newApplier(Options{BatchRows: 2})
		apply(t, a, db, setup...)
		db.FailCommit = db.Commits + k
		if _, _, err := a.Apply(context.Background(), db, truncate); err == nil {
			if k < 3 {
				t.Fatalf("only %d batches: the test needs more", k-1)
			}
			break
		}
		if _, _, err := a.Apply(context.Background(), db, truncate); err != nil {
			t.Fatalf("batch %d: replay: %v", k, err)
		}
		for _, id := range []string{"e1", "e2", "e3", "e4"} {
			if e, ok := db.Live("employees", id); ok {
				t.Fatalf("batch %d failed: %s live at %q after its table was truncated", k, id, e.Scope)
			}
		}
		if db.Applied != db.Counter {
			t.Fatalf("batch %d: applied %d counter %d", k, db.Applied, db.Counter)
		}
	}
}
