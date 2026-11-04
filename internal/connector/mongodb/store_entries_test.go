package mongodb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/changes/local"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
	"github.com/since-sync/since/internal/engine"
)

var (
	_ local.Origin           = (*Store)(nil)
	_ engine.KeyColumnSource = (*Store)(nil)
	_ changes.EntryCounter   = (*readTx)(nil)
	_ changes.RangeReader    = (*readTx)(nil)
	_ changes.Purger         = (*Store)(nil)
	_ interface {
		ChangesState(context.Context) (string, error)
	} = (*Connector)(nil)
)

// entryStore is a set-up database with the lease held by "w", and the
// database's name.
func entryStore(t *testing.T) (*Store, string) {
	t.Helper()
	admin := mongotest.Client(t, "")
	name := setUpDatabase(t, admin, true)
	s := openStore(t, name, time.Minute)
	mustAcquire(t, s, "w", time.Minute)
	return s, name
}

func mustAcquire(t *testing.T, s *Store, owner string, ttl time.Duration) changes.Lease {
	t.Helper()
	lease, ok, err := s.Acquire(context.Background(), owner, ttl)
	if err != nil || !ok {
		t.Fatalf("%s: acquire = %v %v", owner, ok, err)
	}
	return lease
}

func strp(s string) *string { return &s }

// inTx runs fn in one write transaction and commits it.
func inTx(t *testing.T, s *Store, fn func(changes.WriteTx) error) {
	t.Helper()
	ctx := context.Background()
	tx, err := s.Begin(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := fn(tx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// at has whole milliseconds, which is what a BSON date holds.
var at = time.Date(2026, 10, 21, 12, 0, 0, 123000000, time.UTC)

func docs(list []changes.Entry) string {
	out := make([]string, len(list))
	for i, e := range list {
		out[i] = e.SourceTable + "/" + e.DocID
	}
	return fmt.Sprint(out)
}

func TestStoreUpsertLookupMarkDeleted(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	inTx(t, s, func(tx changes.WriteTx) error {
		first, _, err := tx.NextPositions(ctx, 3)
		if err != nil {
			return err
		}
		return tx.Upsert(ctx, []changes.Entry{
			{SourceTable: "sites", DocID: "s1", Scope: "tenant_id:1", Version: strp("h:aa"), Edits: 1, Position: first, Txn: first, ChangedAt: at},
			{SourceTable: "employees", DocID: "e1", Scope: "tenant_id:1", Version: nil, Edits: 1, Position: first + 1, Txn: first, ChangedAt: at, Parent: strp("s1")},
			{SourceTable: "employees", DocID: "e2", Scope: "tenant_id:1", Version: strp("h:bb"), Edits: 1, Position: first + 2, Txn: first, ChangedAt: at, Parent: strp("s1")},
		})
	})
	inTx(t, s, func(tx changes.WriteTx) error {
		got, err := tx.Lookup(ctx, "employees", []string{"e1", "e2", "missing"})
		if err != nil {
			return err
		}
		if len(got) != 2 {
			return fmt.Errorf("lookup found %d", len(got))
		}
		e1 := got["e1"]
		if e1.Version != nil || e1.Parent == nil || *e1.Parent != "s1" || e1.Position != 2 || e1.Txn != 1 || !e1.ChangedAt.Equal(at) || e1.Edits != 1 {
			return fmt.Errorf("e1 = %+v", e1)
		}
		if e2 := got["e2"]; e2.Version == nil || *e2.Version != "h:bb" {
			return fmt.Errorf("e2 = %+v", e2)
		}
		pos, _, err := tx.NextPositions(ctx, 1)
		if err != nil {
			return err
		}
		if err := tx.MarkDeleted(ctx, "employees", "e2", "tenant_id:1", pos, pos, at); err != nil {
			return err
		}
		if err := tx.MarkDeleted(ctx, "employees", "e2", "tenant_id:1", pos, pos, at); err != nil {
			return err
		}
		got, err = tx.Lookup(ctx, "employees", []string{"e2"})
		if err != nil || len(got) != 0 {
			return fmt.Errorf("deleted entry still looked up: %v %v", got, err)
		}
		e, ok, err := tx.EntryAny(ctx, "employees", "e2")
		if err != nil || !ok || !e.Deleted || e.Edits != 2 || e.Position != 4 {
			return fmt.Errorf("EntryAny of the deleted entry = %+v %v %v", e, ok, err)
		}
		if _, ok, err := tx.EntryAny(ctx, "employees", "never"); err != nil || ok {
			return fmt.Errorf("EntryAny of nothing = %v %v", ok, err)
		}
		return nil
	})
	inTx(t, s, func(tx changes.WriteTx) error {
		if _, err := tx.Lookup(ctx, changes.Bookkeeping, []string{"lease"}); err == nil {
			return errors.New("Lookup read bookkeeping documents")
		}
		// A refused argument leaves the transaction open.
		if _, _, err := tx.NextPositions(ctx, 1); err != nil {
			return fmt.Errorf("after a refused Lookup: %v", err)
		}
		if err := tx.Upsert(ctx, []changes.Entry{{SourceTable: changes.Bookkeeping, DocID: "x", Position: 1}}); err == nil {
			return errors.New("an upsert of a bookkeeping document was accepted")
		}
		return nil
	})
}

// The partial unique index path: the old scope's entry is marked deleted,
// then the live entry written under the new scope, in one transaction; a
// second live entry without that is refused and aborts the transaction.
func TestStoreMoveInOneTransaction(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	inTx(t, s, func(tx changes.WriteTx) error {
		p, _, err := tx.NextPositions(ctx, 1)
		if err != nil {
			return err
		}
		return tx.Upsert(ctx, []changes.Entry{{SourceTable: "sites", DocID: "s1", Scope: "a", Version: strp("h:1"), Edits: 1, Position: p, Txn: p, ChangedAt: at}})
	})
	inTx(t, s, func(tx changes.WriteTx) error {
		first, _, err := tx.NextPositions(ctx, 4)
		if err != nil {
			return err
		}
		if err := tx.MarkDeleted(ctx, "sites", "s1", "a", first, first, at); err != nil {
			return err
		}
		if err := tx.Upsert(ctx, []changes.Entry{{SourceTable: "sites", DocID: "s1", Scope: "b", Version: strp("h:1"), Edits: 2, Position: first + 1, Txn: first, ChangedAt: at}}); err != nil {
			return err
		}
		if err := tx.MarkDeleted(ctx, "sites", "s1", "b", first+2, first, at); err != nil {
			return err
		}
		return tx.Upsert(ctx, []changes.Entry{
			{SourceTable: "sites", DocID: "s1", Scope: "a", Version: strp("h:2"), Edits: 3, Position: first + 3, Txn: first, ChangedAt: at},
			{SourceTable: "sites", DocID: "s1", Scope: "a", Version: strp("h:3"), Edits: 4, Position: first + 3, Txn: first, ChangedAt: at},
		})
	})
	inTx(t, s, func(tx changes.WriteTx) error {
		got, err := tx.Lookup(ctx, "sites", []string{"s1"})
		if err != nil {
			return err
		}
		if e := got["s1"]; e.Scope != "a" || *e.Version != "h:3" || e.Edits != 4 || e.Position != 5 {
			return fmt.Errorf("after the moves %+v", e)
		}
		return nil
	})

	tx, err := s.Begin(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	p, _, err := tx.NextPositions(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	err = tx.Upsert(ctx, []changes.Entry{{SourceTable: "sites", DocID: "s1", Scope: "c", Position: p, Txn: p, ChangedAt: at}})
	if err == nil {
		t.Fatal("a second live entry for one document was accepted")
	}
	if strings.Contains(err.Error(), "s1") {
		t.Errorf("the duplicate key error quotes the key: %v", err)
	}
	if err := tx.Commit(ctx); err == nil {
		t.Fatal("commit after a failed statement succeeded")
	}
	if pos, err := s.Position(ctx); err != nil || pos != 5 {
		t.Errorf("position = %d %v, want 5 (the refused transaction reserved nothing)", pos, err)
	}
}

func TestStoreChildren(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	e := func(table, doc, scope, parent string, pos int64, deleted bool) changes.Entry {
		return changes.Entry{SourceTable: table, DocID: doc, Scope: scope, Edits: 1, Position: pos, Txn: 1, ChangedAt: at, Parent: strp(parent), Deleted: deleted}
	}
	inTx(t, s, func(tx changes.WriteTx) error {
		if _, _, err := tx.NextPositions(ctx, 6); err != nil {
			return err
		}
		if err := tx.Upsert(ctx, []changes.Entry{
			e("employees", "e1", "a", "s1", 1, false),
			e("employees", "e2", "a", "s1", 2, true),
			e("visits", "v1", "a", "s1", 3, false),
			e("employees", "e3", "a", "s2", 4, false),
			e("employees", "e4", "", "s1", 5, false),
		}); err != nil {
			return err
		}
		return tx.SetAppliedThrough(ctx, 5)
	})
	inTx(t, s, func(tx changes.WriteTx) error {
		list, err := tx.Children(ctx, "employees", []string{"s1"})
		if err != nil {
			return err
		}
		if got := docs(list); got != "[employees/e1 employees/e4]" {
			return fmt.Errorf("children %s", got)
		}
		if list, err = tx.Children(ctx, "visits", []string{"s1"}); err != nil || docs(list) != "[visits/v1]" {
			return fmt.Errorf("visits of s1 %s %v", docs(list), err)
		}
		if list, err = tx.Children(ctx, "employees", []string{"s1", "s2", "none"}); err != nil || docs(list) != "[employees/e1 employees/e3 employees/e4]" {
			return fmt.Errorf("children of s1 and s2 %s %v", docs(list), err)
		}
		scoped, err := tx.ScopedChildren(ctx, "employees", 10)
		if err != nil {
			return err
		}
		if got := docs(scoped); got != "[employees/e1 employees/e3]" {
			return fmt.Errorf("scoped children %s", got)
		}
		if scoped, err = tx.ScopedChildren(ctx, "employees", 1); err != nil || len(scoped) != 1 {
			return fmt.Errorf("limit: %d %v", len(scoped), err)
		}
		return nil
	})
	// A move cut short: e1's old entry marked deleted above
	// applied_through, its new live entry never written.
	inTx(t, s, func(tx changes.WriteTx) error {
		p, _, err := tx.NextPositions(ctx, 1)
		if err != nil {
			return err
		}
		return tx.MarkDeleted(ctx, "employees", "e1", "a", p, p, at)
	})
	inTx(t, s, func(tx changes.WriteTx) error {
		list, err := tx.Children(ctx, "employees", []string{"s1"})
		if err != nil {
			return err
		}
		if got := docs(list); got != "[employees/e1 employees/e4]" || !list[0].Deleted || list[0].Position != 7 {
			return fmt.Errorf("children with a stranded move %s %+v", got, list)
		}
		return nil
	})

	// A read transaction answers the same from one snapshot: what commits
	// after its first read is not in it.
	rtx, err := s.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rtx.Rollback(ctx)
	list, err := rtx.Children(ctx, "employees", []string{"s1", "s2"})
	if err != nil || docs(list) != "[employees/e1 employees/e3 employees/e4]" || !list[0].Deleted {
		t.Fatalf("read transaction children %s %v", docs(list), err)
	}
	// Once e1 has a live entry under another parent, the stranded entry is
	// no longer returned; the snapshot still sees it.
	inTx(t, s, func(tx changes.WriteTx) error {
		p, _, err := tx.NextPositions(ctx, 1)
		if err != nil {
			return err
		}
		if err := tx.Upsert(ctx, []changes.Entry{e("employees", "e1", "b", "s9", p, false), e("employees", "e5", "a", "s1", p, false)}); err != nil {
			return err
		}
		if list, err := tx.Children(ctx, "employees", []string{"s1"}); err != nil || docs(list) != "[employees/e4 employees/e5]" {
			return fmt.Errorf("children after e1 moved %s %v", docs(list), err)
		}
		return nil
	})
	if got, err := rtx.Lookup(ctx, "employees", []string{"e3", "e5"}); err != nil || len(got) != 1 {
		t.Fatalf("the snapshot sees %v %v; want e3 only", got, err)
	}
	if data, ok, err := rtx.Get(ctx, changes.DocPosition); err != nil || !ok || string(data) != `{"n": 7}` {
		t.Fatalf("the snapshot's counter %s %v %v; want 7", data, ok, err)
	}
	if gens, err := s.Generations(changes.WithReadTx(ctx, rtx)); err != nil || len(gens) != 1 {
		t.Fatalf("generations in the snapshot %v %v", gens, err)
	}
	if _, err := rtx.Lookup(ctx, changes.Bookkeeping, []string{"lease"}); err == nil {
		t.Fatal("a read transaction looked up bookkeeping documents as entries")
	}
}

// CheckPlan passes when the counter and applied_through are what the plan
// read, and otherwise refuses with ErrStalePlan and rolls back.
func TestStoreCheckPlan(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	inTx(t, s, func(tx changes.WriteTx) error {
		if _, _, err := tx.NextPositions(ctx, 3); err != nil {
			return err
		}
		return tx.SetAppliedThrough(ctx, 2)
	})
	inTx(t, s, func(tx changes.WriteTx) error { return tx.CheckPlan(ctx, 3, 2) })
	for _, c := range [][2]int64{{2, 2}, {3, 3}, {4, 2}} {
		tx, err := s.Begin(ctx, "w")
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.CheckPlan(ctx, c[0], c[1]); !errors.Is(err, changes.ErrStalePlan) {
			t.Fatalf("CheckPlan(%d, %d) = %v, want ErrStalePlan", c[0], c[1], err)
		}
		if _, _, err := tx.NextPositions(ctx, 1); err == nil {
			t.Fatal("the transaction is still open after a stale plan")
		}
		tx.Rollback(ctx)
	}
}

func TestStoreMarkTableDeleted(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	inTx(t, s, func(tx changes.WriteTx) error {
		if _, _, err := tx.NextPositions(ctx, 5); err != nil {
			return err
		}
		var list []changes.Entry
		for i := range 5 {
			list = append(list, changes.Entry{SourceTable: "t", DocID: fmt.Sprintf("d%d", i), Scope: "*", Edits: 1, Position: int64(i + 1), Txn: 1, ChangedAt: at})
		}
		list = append(list, changes.Entry{SourceTable: "other", DocID: "x", Scope: "*", Edits: 1, Position: 5, Txn: 1, ChangedAt: at, Parent: strp("p")})
		return tx.Upsert(ctx, list)
	})
	inTx(t, s, func(tx changes.WriteTx) error {
		lt, err := tx.LiveTables(ctx, nil)
		if err != nil || fmt.Sprint(lt) != "[{other 1 1} {t 5 0}]" {
			return fmt.Errorf("live tables %v %v", lt, err)
		}
		if lt, err = tx.LiveTables(ctx, []string{"t"}); err != nil || fmt.Sprint(lt) != "[{other 1 1}]" {
			return fmt.Errorf("live tables except t %v %v", lt, err)
		}
		keys, err := tx.LiveKeys(ctx, "t", nil, 3)
		if err != nil || fmt.Sprint(keys) != "[d0 d1 d2]" {
			return fmt.Errorf("live keys %v %v", keys, err)
		}
		if keys, err = tx.LiveKeys(ctx, "t", strp("d2"), 3); err != nil || fmt.Sprint(keys) != "[d3 d4]" {
			return fmt.Errorf("live keys after d2 %v %v", keys, err)
		}
		return nil
	})
	var txn int64
	var marked int
	for {
		var n int
		inTx(t, s, func(tx changes.WriteTx) error {
			var first, last int64
			var err error
			n, first, last, err = tx.MarkTableDeleted(ctx, "t", txn, at, 2)
			if err != nil {
				return err
			}
			if n == 0 {
				return nil
			}
			if txn == 0 {
				txn = first
			}
			if last-first+1 != int64(n) {
				return fmt.Errorf("%d entries at %d..%d", n, first, last)
			}
			return nil
		})
		marked += n
		if n < 2 {
			break
		}
	}
	if marked != 5 || txn != 6 {
		t.Fatalf("marked %d, txn %d", marked, txn)
	}
	if pos, err := s.Position(ctx); err != nil || pos != 10 {
		t.Fatalf("counter %d %v: the reservation must match the entries marked", pos, err)
	}
	inTx(t, s, func(tx changes.WriteTx) error {
		got, err := tx.Lookup(ctx, "t", []string{"d0", "d4"})
		if err != nil || len(got) != 0 {
			return fmt.Errorf("still live: %v %v", got, err)
		}
		if got, err = tx.Lookup(ctx, "other", []string{"x"}); err != nil || len(got) != 1 {
			return fmt.Errorf("another table was touched: %v %v", got, err)
		}
		return nil
	})
	// The local journal's stream: every entry by position, deleted too.
	list, err := s.EntriesAfter(ctx, 4, 10, 100)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range list {
		got = append(got, fmt.Sprintf("%d:%s/%s", e.Position, e.SourceTable, e.DocID))
	}
	if fmt.Sprint(got) != "[5:other/x 6:t/d0 7:t/d1 8:t/d2 9:t/d3 10:t/d4]" {
		t.Errorf("entries after 4 = %v", got)
	}
	if list, err := s.EntriesAfter(ctx, 4, 10, 2); err != nil || len(list) != 2 || list[1].Position != 6 {
		t.Errorf("entries after 4, two = %v %v", list, err)
	}
}

// Page selection merges the keys by (position, scope, doc_id), bytes, with
// the doc_id tiebreak only for the cursor's own key.
func TestStorePage(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	e := func(doc, scope string, pos int64, deleted bool) changes.Entry {
		return changes.Entry{SourceTable: "t", DocID: doc, Scope: scope, Edits: 1, Position: pos, Txn: pos, ChangedAt: at, Deleted: deleted}
	}
	inTx(t, s, func(tx changes.WriteTx) error {
		if _, _, err := tx.NextPositions(ctx, 4); err != nil {
			return err
		}
		if err := tx.Upsert(ctx, []changes.Entry{
			e("a1", "k:1", 1, false), e("b1", "k:2", 1, false), e("a2", "k:1", 2, false), e("a3", "k:1", 2, true),
			e("Z", "k:1", 2, false), e("x", "", 3, false), e("b2", "k:2", 4, false), e("o", "k:3", 1, false),
		}); err != nil {
			return err
		}
		return tx.SetAppliedThrough(ctx, 4)
	})
	keys := []string{"k:2", "k:1", "", "k:1"}
	name := func(list []changes.Entry) string {
		var out []string
		for _, e := range list {
			out = append(out, fmt.Sprintf("%d/%s/%s", e.Position, e.Scope, e.DocID))
		}
		return fmt.Sprint(out)
	}
	rtx, err := s.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rtx.Rollback(ctx)
	for _, src := range []changes.PageSource{s, rtx.(*readTx)} {
		for _, c := range []struct {
			after       changes.Position
			upTo        int64
			limit       int
			skipDeleted bool
			want        string
		}{
			{changes.Position{}, 4, 10, false, "[1/k:1/a1 1/k:2/b1 2/k:1/Z 2/k:1/a2 2/k:1/a3 4/k:2/b2]"},
			{changes.Position{}, 4, 10, true, "[1/k:1/a1 1/k:2/b1 2/k:1/Z 2/k:1/a2 4/k:2/b2]"},
			{changes.Position{}, 2, 3, false, "[1/k:1/a1 1/k:2/b1 2/k:1/Z]"},
			{changes.Position{Pos: 2, Scope: "k:1", DocID: "Z"}, 4, 10, false, "[2/k:1/a2 2/k:1/a3 4/k:2/b2]"},
			{changes.Position{Pos: 1, Scope: "k:1", DocID: "a1"}, 4, 2, false, "[1/k:2/b1 2/k:1/Z]"},
			{changes.Through(2), 4, 10, false, "[4/k:2/b2]"},
			{changes.Through(4), 4, 10, false, "[]"},
		} {
			list, err := src.Page(ctx, keys, c.after, c.upTo, c.limit, c.skipDeleted)
			if err != nil || name(list) != c.want {
				t.Errorf("%T Page(%+v, %d, %d, %v) = %s %v, want %s", src, c.after, c.upTo, c.limit, c.skipDeleted, name(list), err, c.want)
			}
			has, err := src.HasChanges(ctx, keys, c.after, c.upTo)
			if err != nil || has != (c.want != "[]") {
				t.Errorf("%T HasChanges(%+v, %d) = %v %v", src, c.after, c.upTo, has, err)
			}
		}
	}
	counter := rtx.(changes.EntryCounter)
	if n, err := counter.CountLive(ctx, keys, 4, 100, time.Second); err != nil || n != 5 {
		t.Errorf("CountLive = %d %v, want 5", n, err)
	}
	if n, err := counter.CountLive(ctx, keys, 4, 2, time.Second); err != nil || n != 3 {
		t.Errorf("CountLive capped = %d %v, want 3 (limit + 1)", n, err)
	}
	if n, err := counter.CountLive(ctx, []string{""}, 4, 2, time.Second); err != nil || n != 0 {
		t.Errorf("CountLive of no key = %d %v", n, err)
	}
}

// ownerSource is the applier's Source over a store, as owner.
type ownerSource struct {
	*Store
	owner string
}

func (o ownerSource) Begin(ctx context.Context) (changes.WriteTx, error) {
	return o.Store.Begin(ctx, o.owner)
}

// The applier against MongoDB: a parent move with its children in one
// batch (the partial unique index path through the applier), then the
// same in batches of two, with the resume token recorded.
func TestStoreWithApplier(t *testing.T) {
	const token2 = "8265F0C2A2000000012B022C0100296E5A1004"
	for _, batch := range []int{0, 2} {
		t.Run(fmt.Sprint("batch", batch), func(t *testing.T) {
			s, _ := entryStore(t)
			ctx := context.Background()
			cfg := &config.Config{Tables: map[string]config.Table{
				"sites":     {Scopes: map[string]bool{"tenant_id": true}},
				"employees": {ScopeFk: map[string]string{"site_id": "sites"}},
			}}
			a := apply.New(cfg, nil, apply.Options{BatchRows: batch})
			begin := ownerSource{s, "w"}
			site := func(tenant int64) apply.Change {
				return apply.Change{Table: "sites", Op: apply.Update, Key: "s1", Values: map[string]any{"id": "s1", "tenant_id": tenant}}
			}
			emp := func(id string) apply.Change {
				return apply.Change{Table: "employees", Op: apply.Insert, Key: id, Values: map[string]any{"id": id, "site_id": "s1"}}
			}
			if _, _, err := a.Apply(ctx, begin, apply.Txn{Changes: []apply.Change{site(1), emp("e1"), emp("e2"), emp("e3")}, CommitAt: at, FeedPosition: testToken}); err != nil {
				t.Fatal(err)
			}
			first, last, err := a.Apply(ctx, begin, apply.Txn{Changes: []apply.Change{site(2)}, CommitAt: at, FeedPosition: token2})
			if err != nil {
				t.Fatal(err)
			}
			if first != 5 || last != 12 {
				t.Fatalf("positions %d..%d, want 5..12 (four exits, four live entries)", first, last)
			}
			if ap, _ := s.AppliedThrough(ctx); ap != 12 {
				t.Fatalf("applied_through %d", ap)
			}
			inTx(t, s, func(tx changes.WriteTx) error {
				got, err := tx.Lookup(ctx, "employees", []string{"e1", "e2", "e3"})
				if err != nil {
					return err
				}
				for id, e := range got {
					if e.Scope != "tenant_id:2" || e.Txn != 5 || e.Position < 9 {
						return fmt.Errorf("%s = %+v", id, e)
					}
				}
				data, _, err := tx.Get(ctx, changes.DocFeedPosition)
				if err != nil || string(data) != `{"token": "`+token2+`", "at": {"t": 1710277282, "i": 1}}` {
					return fmt.Errorf("feed position %s %v", data, err)
				}
				if len(got) != 3 {
					return fmt.Errorf("%d live children", len(got))
				}
				return nil
			})
		})
	}
}

// failingSource fails the commit of its n-th write transaction (counting
// from 1), as a WriteConflict or a killed process would.
type failingSource struct {
	ownerSource
	commits, n *int
}

var errReplayCommit = errors.New("injected commit failure")

func (f failingSource) Begin(ctx context.Context) (changes.WriteTx, error) {
	tx, err := f.ownerSource.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return failingTx{tx, f}, nil
}

type failingTx struct {
	changes.WriteTx
	f failingSource
}

func (t failingTx) Commit(ctx context.Context) error {
	*t.f.commits++
	if *t.f.commits == *t.f.n {
		t.WriteTx.Rollback(ctx)
		return errReplayCommit
	}
	return t.WriteTx.Commit(ctx)
}

// The feed merges source transactions, so the replay of an interrupted
// attempt may be a shorter merge: here the attempt merged an unrelated
// insert with a parent move whose children it moved half way, and the
// replay applies the insert alone, then the move. The children must end
// live under the parent's new scope.
func TestStoreReplayOfAShorterMerge(t *testing.T) {
	cfg := &config.Config{Tables: map[string]config.Table{
		"sites":     {Scopes: map[string]bool{"tenant_id": true}},
		"employees": {ScopeFk: map[string]string{"site_id": "sites"}},
	}}
	site := func(id string, op apply.Op, tenant int64) apply.Change {
		return apply.Change{Table: "sites", Op: op, Key: id, Values: map[string]any{"id": id, "tenant_id": tenant}}
	}
	emp := func(id string) apply.Change {
		return apply.Change{Table: "employees", Op: apply.Insert, Key: id, Values: map[string]any{"id": id, "site_id": "s1"}}
	}
	other := []apply.Change{site("s9", apply.Insert, 9)}
	move := []apply.Change{site("s1", apply.Update, 2)}
	ctx := context.Background()
	for k := 1; ; k++ {
		s, _ := entryStore(t)
		a := apply.New(cfg, nil, apply.Options{BatchRows: 2})
		src := ownerSource{s, "w"}
		if _, _, err := a.Apply(ctx, src, apply.Txn{Changes: []apply.Change{site("s1", apply.Insert, 1), emp("e1"), emp("e2"), emp("e3")}, CommitAt: at, FeedPosition: testToken}); err != nil {
			t.Fatal(err)
		}
		commits, n := 0, k
		merged := apply.Txn{Changes: append(append([]apply.Change{}, other...), move...), CommitAt: at, FeedPosition: testToken}
		if _, _, err := a.Apply(ctx, failingSource{src, &commits, &n}, merged); err == nil {
			if k < 3 {
				t.Fatalf("only %d write transactions: the test needs more", k-1)
			}
			break
		} else if !errors.Is(err, errReplayCommit) {
			t.Fatal(err)
		}
		for _, list := range [][]apply.Change{other, move} {
			if _, _, err := a.Apply(ctx, src, apply.Txn{Changes: list, CommitAt: at, FeedPosition: testToken}); err != nil {
				t.Fatalf("commit %d failed: replay: %v", k, err)
			}
		}
		inTx(t, s, func(tx changes.WriteTx) error {
			got, err := tx.Lookup(ctx, "employees", []string{"e1", "e2", "e3"})
			if err != nil {
				return err
			}
			for _, id := range []string{"e1", "e2", "e3"} {
				if e, ok := got[id]; !ok || e.Scope != "tenant_id:2" {
					return fmt.Errorf("commit %d failed: %s live=%v at %q, want tenant_id:2", k, id, ok, e.Scope)
				}
			}
			return nil
		})
	}
}

// A feed position that is not a resume token is refused.
func TestStoreFeedPositionIsAToken(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	tx, err := s.Begin(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, bad := range []string{"0/16B3748", "", "82", "8365F0C2A100000002", "zz65F0C2A100000002"} {
		if err := tx.SetFeedPosition(ctx, bad); err == nil {
			t.Errorf("SetFeedPosition(%q) was accepted", bad)
		}
	}
	if err := tx.SetFeedPosition(ctx, testToken); err != nil {
		t.Fatal(err)
	}
}

// The identity is the replica set name and the identity document's id;
// ChangesState reports it with the generations, counter and horizon.
func TestStoreIdentityAndState(t *testing.T) {
	admin := mongotest.Client(t, "")
	ctx := context.Background()
	name := setUpDatabase(t, admin, true)
	cfg := &config.Config{Changes: config.Changes{LeaseSeconds: 15}}
	conn := &Connector{Catalog: &Catalog{db: name, conn: &catalogConn{client: admin, uri: mongotest.URI(t), cfg: cfg}}}
	t.Cleanup(conn.conn.close)
	store := conn.ChangeStore(time.Minute)
	var hello struct {
		SetName string `bson:"setName"`
	}
	if err := admin.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Data struct {
			ID string `bson:"id"`
		} `bson:"data"`
	}
	if err := admin.Database(name).Collection(changes.Table).FindOne(ctx, bkDoc(changes.DocIdentity)).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	id, err := store.Identity(ctx)
	if err != nil || id != hello.SetName+"/"+doc.Data.ID {
		t.Fatalf("identity %q %v, want %s/%s", id, err, hello.SetName, doc.Data.ID)
	}
	lease, ok, err := store.Acquire(ctx, "w", time.Minute)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	state, err := conn.ChangesState(ctx)
	want := fmt.Sprintf("identity %s, 1 generation(s) recorded (newest 1, id %s, starting at position 1), position counter 0, purge horizon 0", id, lease.GenerationID)
	if err != nil || state != want {
		t.Errorf("state = %q %v, want %q", state, err, want)
	}
	if cols, ok, err := store.(*Store).KeyColumns(ctx, "gone"); err != nil || !ok || fmt.Sprint(cols) != "[_id]" {
		t.Errorf("key columns %v %v %v", cols, ok, err)
	}

	// Identity changes nothing it reads: a set-up database without the
	// identity document is not set up.
	if _, err := admin.Database(name).Collection(changes.Table).DeleteOne(ctx, bkDoc(changes.DocIdentity)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Identity(ctx); !errors.Is(err, changes.ErrNotSetUp) {
		t.Errorf("identity without its document = %v", err)
	}
	if state, err := conn.ChangesState(ctx); err != nil || state != "" {
		t.Errorf("state without the identity document = %q %v", state, err)
	}
	empty := &Connector{Catalog: &Catalog{db: setUpDatabase(t, admin, false), conn: conn.conn}}
	if state, err := empty.ChangesState(ctx); err != nil || state != "" {
		t.Errorf("state of a database never set up = %q %v", state, err)
	}
}
