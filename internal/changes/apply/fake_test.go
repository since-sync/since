package apply

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// pk is the primary key of since_changes.
type pk struct{ table, doc, scope string }

// fakeDB is an in-memory since_changes with the rules the Postgres store
// enforces: the primary key, one live row per document at statement end,
// a position counter that moves only inside a transaction, and
// applied_through that never moves back.
type fakeDB struct {
	mu      sync.Mutex
	rows    map[pk]changes.Entry
	counter int64
	applied int64
	feed    string

	// failCommit fails the write transaction commit with this number
	// (counting from 1, only transactions that wrote), once.
	failCommit int
	commits    int
	// appliedAt records applied_through after each commit that wrote.
	appliedAt []int64
	// writes records the entry writes of each committed transaction.
	writes  []int
	extends int
	begins  int
	// reads counts read transactions; queries counts the reads made in
	// them (Get, Lookup, Children).
	reads, queries int
	// beforeWrite, when set, runs at the start of every write
	// transaction, before its plan check: a test moves the table there
	// as another writer would.
	beforeWrite func(db *fakeDB)
	// stale counts write transactions refused for a stale plan.
	stale int
}

func newFakeDB() *fakeDB { return &fakeDB{rows: map[pk]changes.Entry{}} }

// Begin opens a write transaction on a copy of the committed state.
func (db *fakeDB) Begin(context.Context) (changes.WriteTx, error) {
	if db.beforeWrite != nil {
		db.beforeWrite(db)
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.begins++
	rows := make(map[pk]changes.Entry, len(db.rows))
	for k, v := range db.rows {
		rows[k] = v
	}
	return &fakeTx{db: db, rows: rows, counter: db.counter, applied: db.applied, feed: db.feed}, nil
}

// BeginRead opens a read transaction: a snapshot of the committed state.
// Its writes fail.
func (db *fakeDB) BeginRead(ctx context.Context) (changes.ReadTx, error) {
	db.mu.Lock()
	db.reads++
	db.mu.Unlock()
	tx, _ := db.snapshot()
	return &fakeRead{tx}, nil
}

// snapshot copies the committed state into a transaction.
func (db *fakeDB) snapshot() (*fakeTx, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	rows := make(map[pk]changes.Entry, len(db.rows))
	for k, v := range db.rows {
		rows[k] = v
	}
	return &fakeTx{db: db, rows: rows, counter: db.counter, applied: db.applied, feed: db.feed}, nil
}

// fakeRead is a read transaction: the reads of a fakeTx and nothing else.
type fakeRead struct{ tx *fakeTx }

func (r *fakeRead) count() {
	r.tx.db.mu.Lock()
	r.tx.db.queries++
	r.tx.db.mu.Unlock()
}

func (r *fakeRead) Get(ctx context.Context, doc string) (json.RawMessage, bool, error) {
	r.count()
	return r.tx.Get(ctx, doc)
}

func (r *fakeRead) Lookup(ctx context.Context, table string, ids []string) (map[string]changes.Entry, error) {
	r.count()
	return r.tx.Lookup(ctx, table, ids)
}

func (r *fakeRead) Children(ctx context.Context, table string, parents []string) ([]changes.Entry, error) {
	r.count()
	return r.tx.Children(ctx, table, parents)
}

func (r *fakeRead) Rollback(ctx context.Context) error { return r.tx.Rollback(ctx) }

// live returns the live entry of a document, if any.
func (db *fakeDB) live(table, doc string) (changes.Entry, bool) {
	for k, e := range db.rows {
		if k.table == table && k.doc == doc && !e.Deleted {
			return e, true
		}
	}
	return changes.Entry{}, false
}

// all returns every row, by position.
func (db *fakeDB) all() []changes.Entry {
	out := make([]changes.Entry, 0, len(db.rows))
	for _, e := range db.rows {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Position < out[j].Position })
	return out
}

var errFakeCommit = errors.New("fake: commit failed")

type fakeTx struct {
	db      *fakeDB
	rows    map[pk]changes.Entry
	counter int64
	applied int64
	feed    string
	writes  int
	done    bool
}

func (tx *fakeTx) check() error {
	if tx.done {
		return errors.New("fake: transaction ended")
	}
	return nil
}

func (tx *fakeTx) NextPositions(_ context.Context, n int) (int64, int64, error) {
	if err := tx.check(); err != nil {
		return 0, 0, err
	}
	if n < 1 {
		return 0, 0, fmt.Errorf("fake: NextPositions(%d)", n)
	}
	first := tx.counter + 1
	tx.counter += int64(n)
	return first, tx.counter, nil
}

func (tx *fakeTx) Extend(context.Context) error {
	tx.db.mu.Lock()
	tx.db.extends++
	tx.db.mu.Unlock()
	return tx.check()
}

func (tx *fakeTx) SetAppliedThrough(_ context.Context, pos int64) error {
	if err := tx.check(); err != nil {
		return err
	}
	if pos < tx.applied || pos > tx.counter {
		return fmt.Errorf("fake: applied_through %d (current %d, counter %d)", pos, tx.applied, tx.counter)
	}
	tx.applied = pos
	return nil
}

func (tx *fakeTx) SetFeedPosition(_ context.Context, p string) error {
	tx.feed = p
	return tx.check()
}

func (tx *fakeTx) Get(_ context.Context, doc string) (json.RawMessage, bool, error) {
	if err := tx.check(); err != nil {
		return nil, false, err
	}
	switch doc {
	case changes.DocPosition:
		return json.RawMessage(fmt.Sprintf(`{"n": %d}`, tx.counter)), true, nil
	case changes.DocAppliedThrough:
		return json.RawMessage(fmt.Sprintf(`{"n": %d}`, tx.applied)), true, nil
	}
	return nil, false, nil
}

func (tx *fakeTx) Set(context.Context, string, json.RawMessage) error { return tx.check() }

func (tx *fakeTx) CheckPlan(_ context.Context, position, applied int64) error {
	if err := tx.check(); err != nil {
		return err
	}
	if tx.counter != position || tx.applied != applied {
		tx.done = true
		tx.db.mu.Lock()
		tx.db.stale++
		tx.db.mu.Unlock()
		return fmt.Errorf("%w: plan %d/%d, table %d/%d", changes.ErrStalePlan, position, applied, tx.counter, tx.applied)
	}
	return nil
}

func (tx *fakeTx) Commit(context.Context) error {
	if err := tx.check(); err != nil {
		return err
	}
	tx.done = true
	db := tx.db
	db.mu.Lock()
	defer db.mu.Unlock()
	wrote := tx.writes > 0 || tx.applied != db.applied || tx.counter != db.counter
	if wrote {
		db.commits++
		if db.commits == db.failCommit {
			return errFakeCommit
		}
	}
	db.rows, db.counter, db.applied, db.feed = tx.rows, tx.counter, tx.applied, tx.feed
	if wrote {
		db.appliedAt = append(db.appliedAt, tx.applied)
		db.writes = append(db.writes, tx.writes)
	}
	return nil
}

func (tx *fakeTx) Rollback(context.Context) error {
	tx.done = true
	return nil
}

func (tx *fakeTx) Lookup(_ context.Context, table string, ids []string) (map[string]changes.Entry, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	out := map[string]changes.Entry{}
	for k, e := range tx.rows {
		if k.table == table && want[k.doc] && !e.Deleted {
			out[k.doc] = e
		}
	}
	return out, nil
}

func (tx *fakeTx) Children(_ context.Context, table string, parents []string) ([]changes.Entry, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	// Per document: its live entry, else its newest deleted one when that
	// lies above applied_through (a move cut short).
	newest := map[[2]string]changes.Entry{}
	for k, e := range tx.rows {
		if k.table != table || e.Parent == nil || !slices.Contains(parents, *e.Parent) {
			continue
		}
		id := [2]string{k.table, k.doc}
		cur, seen := newest[id]
		switch {
		case !seen, !e.Deleted, cur.Deleted && e.Position > cur.Position:
			if seen && !cur.Deleted {
				continue
			}
			newest[id] = e
		}
	}
	var out []changes.Entry
	for id, e := range newest {
		if e.Deleted {
			if e.Position <= tx.applied {
				continue
			}
			if _, live := tx.liveOf(id[0], id[1]); live {
				continue
			}
		}
		out = append(out, e)
	}
	sortEntries(out)
	return out, nil
}

func (tx *fakeTx) liveOf(table, doc string) (changes.Entry, bool) {
	for k, e := range tx.rows {
		if k.table == table && k.doc == doc && !e.Deleted {
			return e, true
		}
	}
	return changes.Entry{}, false
}

func (tx *fakeTx) ScopedChildren(_ context.Context, table string, limit int) ([]changes.Entry, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	var out []changes.Entry
	for k, e := range tx.rows {
		if k.table == table && !e.Deleted && e.Parent != nil && e.Scope != "" {
			out = append(out, e)
		}
	}
	sortEntries(out)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func sortEntries(list []changes.Entry) {
	sort.Slice(list, func(i, j int) bool {
		if list[i].SourceTable != list[j].SourceTable {
			return list[i].SourceTable < list[j].SourceTable
		}
		return list[i].DocID < list[j].DocID
	})
}

// unique is the partial unique index: one live row per document.
func (tx *fakeTx) unique() error {
	seen := map[[2]string]bool{}
	for k, e := range tx.rows {
		if e.Deleted {
			continue
		}
		id := [2]string{k.table, k.doc}
		if seen[id] {
			return fmt.Errorf("fake: two live rows for %s/%s", k.table, k.doc)
		}
		seen[id] = true
	}
	return nil
}

func (tx *fakeTx) Upsert(_ context.Context, entries []changes.Entry) error {
	if err := tx.check(); err != nil {
		return err
	}
	for _, e := range entries {
		if e.Position < 1 || e.Position > tx.counter {
			return fmt.Errorf("fake: upsert at unreserved position %d", e.Position)
		}
		tx.rows[pk{e.SourceTable, e.DocID, e.Scope}] = e
		tx.writes++
	}
	return tx.unique()
}

func (tx *fakeTx) MarkDeleted(_ context.Context, table, doc, scope string, pos, txn int64, at time.Time) error {
	if err := tx.check(); err != nil {
		return err
	}
	if pos < 1 || pos > tx.counter {
		return fmt.Errorf("fake: mark at unreserved position %d", pos)
	}
	k := pk{table, doc, scope}
	e, ok := tx.rows[k]
	if !ok || e.Deleted {
		return nil
	}
	e.Deleted, e.Position, e.Txn, e.ChangedAt, e.Edits = true, pos, txn, at, e.Edits+1
	tx.rows[k] = e
	tx.writes++
	return nil
}

func (tx *fakeTx) MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (int, int64, int64, error) {
	if err := tx.check(); err != nil {
		return 0, 0, 0, err
	}
	var keys []pk
	for k, e := range tx.rows {
		if k.table == table && !e.Deleted {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].doc < keys[j].doc })
	if len(keys) > limit {
		keys = keys[:limit]
	}
	if len(keys) == 0 {
		return 0, 0, 0, nil
	}
	first, last, _ := tx.NextPositions(ctx, len(keys))
	if txn <= 0 {
		txn = first
	}
	for i, k := range keys {
		e := tx.rows[k]
		e.Deleted, e.Position, e.Txn, e.ChangedAt, e.Edits = true, first+int64(i), txn, at, e.Edits+1
		tx.rows[k] = e
		tx.writes++
	}
	return len(keys), first, last, nil
}
