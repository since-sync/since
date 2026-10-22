package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/config"
)

// entryStore is a set-up database with the lease held by "w".
func entryStore(t *testing.T) *Store {
	t.Helper()
	d, _ := storeDatabase(t, true)
	s := openChangeStore(t, d, time.Minute)
	mustAcquire(t, s, "w", time.Minute)
	return s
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

var at = time.Date(2026, 10, 21, 12, 0, 0, 123456000, time.UTC)

func TestStoreUpsertLookupMarkDeleted(t *testing.T) {
	s := entryStore(t)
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
		// A row that is not there, or not live, is left alone.
		if err := tx.MarkDeleted(ctx, "employees", "e2", "tenant_id:1", pos, pos, at); err != nil {
			return err
		}
		got, err = tx.Lookup(ctx, "employees", []string{"e2"})
		if err != nil || len(got) != 0 {
			return fmt.Errorf("deleted row still looked up: %v %v", got, err)
		}
		return nil
	})
	// Bookkeeping rows are not entries.
	inTx(t, s, func(tx changes.WriteTx) error {
		got, err := tx.Lookup(ctx, "employees", []string{"e2"})
		if err != nil || len(got) != 0 {
			return fmt.Errorf("lookup after commit: %v %v", got, err)
		}
		if err := tx.Upsert(ctx, []changes.Entry{{SourceTable: changes.Bookkeeping, DocID: "x", Position: 1}}); err == nil {
			return errors.New("an upsert of a bookkeeping row was accepted")
		}
		return nil
	})
}

// TestStoreMoveInOneTransaction is the partial unique index path: the old
// scope's row is marked deleted, then the live row written under the new
// scope, in one transaction; and a second live row without that is refused.
func TestStoreMoveInOneTransaction(t *testing.T) {
	s := entryStore(t)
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
		// And back, in the same transaction: the deleted row under "a"
		// comes back to life, and the same key twice in one Upsert call
		// goes in order.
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
		t.Fatal("a second live row for one document was accepted")
	}
	if err := tx.Commit(ctx); err == nil {
		t.Fatal("commit after a failed statement succeeded")
	}
}

func TestStoreChildren(t *testing.T) {
	s := entryStore(t)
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
			e("employees", "e2", "a", "s1", 2, true), // deleted, served below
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
		if list, err = tx.Children(ctx, "employees", []string{"s2"}); err != nil || docs(list) != "[employees/e3]" {
			return fmt.Errorf("children of s2 %s %v", docs(list), err)
		}
		// Many parents in one query.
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
	// A move cut short: e1's old row marked deleted above applied_through,
	// its new live row never written. Children returns it, deleted.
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
	// A read transaction answers the same, outside the fence, from one
	// snapshot: what commits after it began is not in it.
	rtx, err := s.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rtx.Rollback(ctx)
	list, err := rtx.Children(ctx, "employees", []string{"s1", "s2"})
	if err != nil || docs(list) != "[employees/e1 employees/e3 employees/e4]" || !list[0].Deleted {
		t.Fatalf("read transaction children %s %v", docs(list), err)
	}
	inTx(t, s, func(tx changes.WriteTx) error {
		p, _, err := tx.NextPositions(ctx, 1)
		if err != nil {
			return err
		}
		return tx.Upsert(ctx, []changes.Entry{e("employees", "e5", "a", "s1", p, false)})
	})
	if got, err := rtx.Lookup(ctx, "employees", []string{"e3", "e5"}); err != nil || len(got) != 1 {
		t.Fatalf("the snapshot sees %v %v; want e3 only", got, err)
	}
	if data, ok, err := rtx.Get(ctx, changes.DocPosition); err != nil || !ok || string(data) != `{"n": 7}` {
		t.Fatalf("the snapshot's counter %s %v %v; want 7", data, ok, err)
	}
	if _, err := rtx.Lookup(ctx, changes.Bookkeeping, []string{"lease"}); err == nil {
		t.Fatal("a read transaction looked up bookkeeping rows as entries")
	}
}

// CheckPlan passes when the counter and applied_through are what the plan
// read, and otherwise refuses with ErrStalePlan and rolls back.
func TestStoreCheckPlan(t *testing.T) {
	s := entryStore(t)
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

func docs(list []changes.Entry) string {
	out := make([]string, len(list))
	for i, e := range list {
		out[i] = e.SourceTable + "/" + e.DocID
	}
	return fmt.Sprint(out)
}

func TestStoreMarkTableDeleted(t *testing.T) {
	s := entryStore(t)
	ctx := context.Background()
	inTx(t, s, func(tx changes.WriteTx) error {
		if _, _, err := tx.NextPositions(ctx, 5); err != nil {
			return err
		}
		var list []changes.Entry
		for i := range 5 {
			list = append(list, changes.Entry{SourceTable: "t", DocID: fmt.Sprintf("d%d", i), Scope: "*", Edits: 1, Position: int64(i + 1), Txn: 1, ChangedAt: at})
		}
		list = append(list, changes.Entry{SourceTable: "other", DocID: "x", Scope: "*", Edits: 1, Position: 5, Txn: 1, ChangedAt: at})
		return tx.Upsert(ctx, list)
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
				return fmt.Errorf("%d rows at %d..%d", n, first, last)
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
		t.Fatalf("counter %d %v: the reservation must match the rows marked", pos, err)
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
}

// ownerSource is the applier's Source over a store, as owner.
type ownerSource struct {
	*Store
	owner string
}

func (o ownerSource) Begin(ctx context.Context) (changes.WriteTx, error) {
	return o.Store.Begin(ctx, o.owner)
}

// TestStoreWithApplier runs the applier against Postgres: a parent move
// with its children in one batch (the partial unique index path through
// the applier), then the same in batches of two.
func TestStoreWithApplier(t *testing.T) {
	for _, batch := range []int{0, 2} {
		t.Run(fmt.Sprint("batch", batch), func(t *testing.T) {
			s := entryStore(t)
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
			if _, _, err := a.Apply(ctx, begin, apply.Txn{Changes: []apply.Change{site(1), emp("e1"), emp("e2"), emp("e3")}, CommitAt: at, FeedPosition: "0/10"}); err != nil {
				t.Fatal(err)
			}
			first, last, err := a.Apply(ctx, begin, apply.Txn{Changes: []apply.Change{site(2)}, CommitAt: at, FeedPosition: "0/20"})
			if err != nil {
				t.Fatal(err)
			}
			if first != 5 || last != 12 {
				t.Fatalf("positions %d..%d, want 5..12 (four exits, four live rows)", first, last)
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
				if err != nil || string(data) != `{"lsn": "0/20"}` {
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
