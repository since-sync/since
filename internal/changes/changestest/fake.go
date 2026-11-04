// Package changestest is an in-memory since_changes for the tests of code
// written against the changes store: the applier and the rebuild. It
// enforces the rules the Postgres store enforces (the primary key, one
// live row per document at statement end, a position counter that moves
// only inside a transaction, applied_through that never moves back) and
// counts what those tests check.
package changestest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// Key is the primary key of since_changes.
type Key struct{ Table, Doc, Scope string }

// DB is the committed state and the counters. Tests read and set its
// fields directly; Mu guards them while transactions run on other
// goroutines.
type DB struct {
	Mu sync.Mutex
	// Rows are the entries.
	Rows map[Key]changes.Entry
	// Counter is the position counter, Applied applied_through, Feed the
	// recorded feed position.
	Counter, Applied int64
	Feed             string
	// Docs holds the bookkeeping rows written with Set, by doc id.
	Docs map[string]json.RawMessage

	// FailCommit fails the write transaction commit with this number
	// (counting from 1, only transactions that wrote), once.
	FailCommit int
	// Commits counts the commits of transactions that wrote.
	Commits int
	// AppliedAt records applied_through after each commit that wrote.
	AppliedAt []int64
	// Writes records the entry writes of each committed transaction.
	Writes []int
	// Extends counts Extend calls, Begins write transactions.
	Extends, Begins int
	// Reads counts read transactions; Queries counts the reads made in
	// them (Get, Lookup, Children, LiveKeys).
	Reads, Queries int
	// BeforeWrite, when set, runs at the start of every write
	// transaction, before its plan check: a test moves the table there
	// as another writer would.
	BeforeWrite func(db *DB)
	// Stale counts write transactions refused for a stale plan.
	Stale int
	// FailBegin, when set, is returned by the write transaction Begin
	// with this number (counting from 1), once.
	FailBegin    int
	FailBeginErr error
}

// ErrCommit is the error of a commit FailCommit fails.
var ErrCommit = errors.New("fake: commit failed")

// New returns an empty since_changes.
func New() *DB {
	return &DB{Rows: map[Key]changes.Entry{}, Docs: map[string]json.RawMessage{}}
}

// Begin opens a write transaction on a copy of the committed state.
func (db *DB) Begin(context.Context) (changes.WriteTx, error) {
	if db.BeforeWrite != nil {
		db.BeforeWrite(db)
	}
	db.Mu.Lock()
	db.Begins++
	if db.FailBegin > 0 && db.Begins == db.FailBegin {
		db.FailBegin = 0
		err := db.FailBeginErr
		if err == nil {
			err = errors.New("fake: begin failed")
		}
		db.Mu.Unlock()
		return nil, err
	}
	db.Mu.Unlock()
	return db.snapshot(), nil
}

// BeginRead opens a read transaction: a snapshot of the committed state.
// It has no write methods.
func (db *DB) BeginRead(context.Context) (changes.ReadTx, error) {
	db.Mu.Lock()
	db.Reads++
	db.Mu.Unlock()
	return &readTx{db.snapshot()}, nil
}

// snapshot copies the committed state into a transaction.
func (db *DB) snapshot() *tx {
	db.Mu.Lock()
	defer db.Mu.Unlock()
	return &tx{db: db, rows: maps.Clone(db.Rows), docs: maps.Clone(db.Docs), counter: db.Counter, applied: db.Applied, feed: db.Feed}
}

// Live returns the live entry of a document, if any.
func (db *DB) Live(table, doc string) (changes.Entry, bool) {
	db.Mu.Lock()
	defer db.Mu.Unlock()
	return liveOf(db.Rows, table, doc)
}

// All returns every row, by position.
func (db *DB) All() []changes.Entry {
	db.Mu.Lock()
	defer db.Mu.Unlock()
	out := make([]changes.Entry, 0, len(db.Rows))
	for _, e := range db.Rows {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Position < out[j].Position })
	return out
}

// Doc returns a bookkeeping row written with Set.
func (db *DB) Doc(id string) (json.RawMessage, bool) {
	db.Mu.Lock()
	defer db.Mu.Unlock()
	d, ok := db.Docs[id]
	return d, ok
}

// readTx is a read transaction: the reads of a tx and nothing else.
type readTx struct{ tx *tx }

func (r *readTx) count() {
	r.tx.db.Mu.Lock()
	r.tx.db.Queries++
	r.tx.db.Mu.Unlock()
}

func (r *readTx) Get(ctx context.Context, doc string) (json.RawMessage, bool, error) {
	r.count()
	return r.tx.Get(ctx, doc)
}

func (r *readTx) Lookup(ctx context.Context, table string, ids []string) (map[string]changes.Entry, error) {
	r.count()
	return r.tx.Lookup(ctx, table, ids)
}

func (r *readTx) EntryAny(ctx context.Context, table, id string) (changes.Entry, bool, error) {
	r.count()
	return r.tx.EntryAny(ctx, table, id)
}

func (r *readTx) Children(ctx context.Context, table string, parents []string) ([]changes.Entry, error) {
	r.count()
	return r.tx.Children(ctx, table, parents)
}

func (r *readTx) LiveKeys(ctx context.Context, table string, after *string, limit int) ([]string, error) {
	r.count()
	return r.tx.LiveKeys(ctx, table, after, limit)
}

func (r *readTx) LiveTables(ctx context.Context, except []string) ([]changes.LiveTable, error) {
	r.count()
	return r.tx.LiveTables(ctx, except)
}

func (r *readTx) EntriesAfter(ctx context.Context, after, upTo int64, limit int) ([]changes.Entry, error) {
	r.count()
	return r.tx.EntriesAfter(ctx, after, upTo, limit)
}

func (r *readTx) Rollback(ctx context.Context) error { return r.tx.Rollback(ctx) }

// tx is a write transaction on a copy of the committed state; Commit
// installs the copy.
type tx struct {
	db      *DB
	rows    map[Key]changes.Entry
	docs    map[string]json.RawMessage
	counter int64
	applied int64
	feed    string
	writes  int
	done    bool
}

func (tx *tx) check() error {
	if tx.done {
		return errors.New("fake: transaction ended")
	}
	return nil
}

func (tx *tx) NextPositions(_ context.Context, n int) (int64, int64, error) {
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

func (tx *tx) Extend(context.Context) error {
	tx.db.Mu.Lock()
	tx.db.Extends++
	tx.db.Mu.Unlock()
	return tx.check()
}

func (tx *tx) SetAppliedThrough(_ context.Context, pos int64) error {
	if err := tx.check(); err != nil {
		return err
	}
	if pos < tx.applied || pos > tx.counter {
		return fmt.Errorf("fake: applied_through %d (current %d, counter %d)", pos, tx.applied, tx.counter)
	}
	tx.applied = pos
	return nil
}

func (tx *tx) SetFeedPosition(_ context.Context, p string) error {
	tx.feed = p
	return tx.check()
}

func (tx *tx) Get(_ context.Context, doc string) (json.RawMessage, bool, error) {
	if err := tx.check(); err != nil {
		return nil, false, err
	}
	switch doc {
	case changes.DocPosition:
		return json.RawMessage(fmt.Sprintf(`{"n": %d}`, tx.counter)), true, nil
	case changes.DocAppliedThrough:
		return json.RawMessage(fmt.Sprintf(`{"n": %d}`, tx.applied)), true, nil
	case changes.DocFeedPosition:
		// As the Postgres store writes it for SetFeedPosition.
		if tx.feed != "" {
			data, err := json.Marshal(map[string]string{"lsn": tx.feed})
			return data, true, err
		}
	}
	d, ok := tx.docs[doc]
	return d, ok, nil
}

// managed is the rows the store keeps itself, as the Postgres store has
// them.
func managed(doc string) bool {
	switch doc {
	case changes.DocLease, changes.DocPosition, changes.DocAppliedThrough, changes.DocPurgeHorizon:
		return true
	}
	return false
}

func (tx *tx) Set(_ context.Context, doc string, data json.RawMessage) error {
	if err := tx.check(); err != nil {
		return err
	}
	if managed(doc) {
		return fmt.Errorf("fake: %s cannot be set", doc)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return fmt.Errorf("fake: %s: data must be a JSON object", doc)
	}
	tx.docs[doc] = slices.Clone(data)
	return nil
}

func (tx *tx) Remove(_ context.Context, doc string) error {
	if err := tx.check(); err != nil {
		return err
	}
	if managed(doc) {
		return fmt.Errorf("fake: %s cannot be removed", doc)
	}
	delete(tx.docs, doc)
	return nil
}

func (tx *tx) CheckPlan(_ context.Context, position, applied int64) error {
	if err := tx.check(); err != nil {
		return err
	}
	if tx.counter != position || tx.applied != applied {
		tx.done = true
		tx.db.Mu.Lock()
		tx.db.Stale++
		tx.db.Mu.Unlock()
		return fmt.Errorf("%w: plan %d/%d, table %d/%d", changes.ErrStalePlan, position, applied, tx.counter, tx.applied)
	}
	return nil
}

func (tx *tx) Commit(context.Context) error {
	if err := tx.check(); err != nil {
		return err
	}
	tx.done = true
	db := tx.db
	db.Mu.Lock()
	defer db.Mu.Unlock()
	wrote := tx.writes > 0 || tx.applied != db.Applied || tx.counter != db.Counter
	if wrote {
		db.Commits++
		if db.Commits == db.FailCommit {
			return ErrCommit
		}
	}
	db.Rows, db.Docs, db.Counter, db.Applied, db.Feed = tx.rows, tx.docs, tx.counter, tx.applied, tx.feed
	if wrote {
		db.AppliedAt = append(db.AppliedAt, tx.applied)
		db.Writes = append(db.Writes, tx.writes)
	}
	return nil
}

func (tx *tx) Rollback(context.Context) error {
	tx.done = true
	return nil
}

func (tx *tx) Lookup(_ context.Context, table string, ids []string) (map[string]changes.Entry, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	out := map[string]changes.Entry{}
	for k, e := range tx.rows {
		if k.Table == table && want[k.Doc] && !e.Deleted {
			out[k.Doc] = e
		}
	}
	return out, nil
}

func (tx *tx) EntryAny(_ context.Context, table, id string) (changes.Entry, bool, error) {
	if err := tx.check(); err != nil {
		return changes.Entry{}, false, err
	}
	var best changes.Entry
	found := false
	for k, e := range tx.rows {
		if k.Table != table || k.Doc != id {
			continue
		}
		switch {
		case !found, !e.Deleted && best.Deleted, e.Deleted == best.Deleted && e.Position > best.Position:
			best, found = e, true
		}
	}
	return best, found, nil
}

func (tx *tx) LiveKeys(_ context.Context, table string, after *string, limit int) ([]string, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	if limit < 1 {
		return nil, fmt.Errorf("fake: LiveKeys limit %d", limit)
	}
	var out []string
	for k, e := range tx.rows {
		if k.Table == table && !e.Deleted && (after == nil || k.Doc > *after) {
			out = append(out, k.Doc)
		}
	}
	slices.Sort(out)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// EntriesAfter is changes.RangeReader: the entries in (after, upTo], by
// position.
func (tx *tx) EntriesAfter(_ context.Context, after, upTo int64, limit int) ([]changes.Entry, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	var out []changes.Entry
	for _, e := range tx.rows {
		if e.Position > after && e.Position <= upTo {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Position < out[j].Position })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (tx *tx) LiveTables(_ context.Context, except []string) ([]changes.LiveTable, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	byTable := map[string]*changes.LiveTable{}
	for k, e := range tx.rows {
		if e.Deleted || slices.Contains(except, k.Table) {
			continue
		}
		lt := byTable[k.Table]
		if lt == nil {
			lt = &changes.LiveTable{Table: k.Table}
			byTable[k.Table] = lt
		}
		lt.Live++
		if e.Parent != nil {
			lt.Parented++
		}
	}
	out := make([]changes.LiveTable, 0, len(byTable))
	for _, lt := range byTable {
		out = append(out, *lt)
	}
	slices.SortFunc(out, func(a, b changes.LiveTable) int { return strings.Compare(a.Table, b.Table) })
	return out, nil
}

func (tx *tx) Children(_ context.Context, table string, parents []string) ([]changes.Entry, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	// Per document: its live entry, else its newest deleted one when that
	// lies above applied_through (a move cut short).
	newest := map[[2]string]changes.Entry{}
	for k, e := range tx.rows {
		if k.Table != table || e.Parent == nil || !slices.Contains(parents, *e.Parent) {
			continue
		}
		id := [2]string{k.Table, k.Doc}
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
			if _, live := liveOf(tx.rows, id[0], id[1]); live {
				continue
			}
		}
		out = append(out, e)
	}
	sortEntries(out)
	return out, nil
}

func liveOf(rows map[Key]changes.Entry, table, doc string) (changes.Entry, bool) {
	for k, e := range rows {
		if k.Table == table && k.Doc == doc && !e.Deleted {
			return e, true
		}
	}
	return changes.Entry{}, false
}

func (tx *tx) ScopedChildren(_ context.Context, table string, limit int) ([]changes.Entry, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	var out []changes.Entry
	for k, e := range tx.rows {
		if k.Table == table && !e.Deleted && e.Parent != nil && e.Scope != "" {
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
func (tx *tx) unique() error {
	seen := map[[2]string]bool{}
	for k, e := range tx.rows {
		if e.Deleted {
			continue
		}
		id := [2]string{k.Table, k.Doc}
		if seen[id] {
			return fmt.Errorf("fake: two live rows for %s/%s", k.Table, k.Doc)
		}
		seen[id] = true
	}
	return nil
}

func (tx *tx) Upsert(_ context.Context, entries []changes.Entry) error {
	if err := tx.check(); err != nil {
		return err
	}
	for _, e := range entries {
		if e.Position < 1 || e.Position > tx.counter {
			return fmt.Errorf("fake: upsert at unreserved position %d", e.Position)
		}
		tx.rows[Key{e.SourceTable, e.DocID, e.Scope}] = e
		tx.writes++
	}
	return tx.unique()
}

func (tx *tx) MarkDeleted(_ context.Context, table, doc, scope string, pos, txn int64, at time.Time) error {
	if err := tx.check(); err != nil {
		return err
	}
	if pos < 1 || pos > tx.counter {
		return fmt.Errorf("fake: mark at unreserved position %d", pos)
	}
	k := Key{table, doc, scope}
	e, ok := tx.rows[k]
	if !ok || e.Deleted {
		return nil
	}
	e.Deleted, e.Position, e.Txn, e.ChangedAt, e.Edits = true, pos, txn, at, e.Edits+1
	tx.rows[k] = e
	tx.writes++
	return nil
}

func (tx *tx) MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (int, int64, int64, error) {
	if err := tx.check(); err != nil {
		return 0, 0, 0, err
	}
	var keys []Key
	for k, e := range tx.rows {
		if k.Table == table && !e.Deleted {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Doc < keys[j].Doc })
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
