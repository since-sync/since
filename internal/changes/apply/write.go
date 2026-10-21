package apply

import (
	"context"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// reader hands out short read transactions for the plan, opening a new one
// after max documents or after every, so no read transaction outlives
// the limits a write transaction has.
type reader struct {
	begin  WriteTxFactory
	max    int
	every  time.Duration
	tx     changes.WriteTx
	opened time.Time
	used   int
}

// get returns a transaction for reading n more documents.
func (r *reader) get(ctx context.Context, n int) (changes.WriteTx, error) {
	if r.tx != nil && (r.used+n > r.max || (r.every > 0 && time.Since(r.opened) >= r.every)) {
		r.close(ctx)
	}
	if r.tx == nil {
		tx, err := r.begin(ctx)
		if err != nil {
			return nil, err
		}
		r.tx, r.opened, r.used = tx, time.Now(), 0
	}
	r.used += n
	return r.tx, nil
}

// drop forgets a transaction a failed read has ended.
func (r *reader) drop() { r.close(context.Background()) }

// close ends the read transaction. It wrote nothing, so it rolls back.
func (r *reader) close(ctx context.Context) {
	if r.tx != nil {
		r.tx.Rollback(context.WithoutCancel(ctx))
		r.tx = nil
	}
}

// writer writes the planned operations in batches, assigning positions in
// order.
type writer struct {
	a     *Applier
	begin WriteTxFactory
	at    time.Time

	tx       changes.WriteTx
	extended time.Time
	pending  []op

	// txn is the first position of the source transaction; first and
	// last bound what Apply assigned.
	txn, first, last int64
	// through is the least applied_through moves to at the end (the
	// counter when the plan began); served is applied_through then.
	through, served int64
}

// run writes ops, then moves applied_through and records the feed
// position in the last transaction.
func (w *writer) run(ctx context.Context, ops []op, feedPosition string) error {
	for _, o := range ops {
		if o.kind == opTruncate || o.kind == opOrphan {
			if err := w.commit(ctx); err != nil {
				return err
			}
			if err := w.bulk(ctx, o); err != nil {
				return err
			}
			continue
		}
		w.pending = append(w.pending, o)
		if len(w.pending) >= w.a.opts.BatchRows {
			if err := w.commit(ctx); err != nil {
				return err
			}
		}
	}
	through := max(w.last, w.through)
	if len(w.pending) == 0 && w.last == 0 && through <= w.served && feedPosition == "" {
		return nil
	}
	if err := w.open(ctx); err != nil {
		return err
	}
	if err := w.write(ctx); err != nil {
		return err
	}
	if through = max(w.last, w.through); through > w.served {
		if err := w.tx.SetAppliedThrough(ctx, through); err != nil {
			return err
		}
	}
	if feedPosition != "" {
		if err := w.tx.SetFeedPosition(ctx, feedPosition); err != nil {
			return err
		}
	}
	return w.end(ctx)
}

// open starts a write transaction unless one is open.
func (w *writer) open(ctx context.Context) error {
	if w.tx != nil {
		return nil
	}
	tx, err := w.begin(ctx)
	if err != nil {
		return err
	}
	w.tx, w.extended = tx, time.Now()
	return nil
}

// extend calls Extend when the transaction has run for ExtendEvery since
// it began or was last extended.
func (w *writer) extend(ctx context.Context) error {
	every := w.a.opts.ExtendEvery
	if every <= 0 || time.Since(w.extended) < every {
		return nil
	}
	if err := w.tx.Extend(ctx); err != nil {
		return err
	}
	w.extended = time.Now()
	return nil
}

// end commits the open transaction.
func (w *writer) end(ctx context.Context) error {
	tx := w.tx
	w.tx = nil
	return tx.Commit(ctx)
}

// rollback abandons an open transaction after a failure.
func (w *writer) rollback(ctx context.Context) {
	if w.tx != nil {
		w.tx.Rollback(context.WithoutCancel(ctx))
		w.tx = nil
	}
}

// commit writes the pending operations, if any, and commits them.
func (w *writer) commit(ctx context.Context) error {
	if len(w.pending) == 0 {
		return nil
	}
	if err := w.open(ctx); err != nil {
		return err
	}
	if err := w.write(ctx); err != nil {
		return err
	}
	return w.end(ctx)
}

// reserve takes n positions in the open transaction.
func (w *writer) reserve(ctx context.Context, n int) (int64, error) {
	first, last, err := w.tx.NextPositions(ctx, n)
	if err != nil {
		return 0, err
	}
	w.took(first, last)
	return first, nil
}

// took records positions first..last as assigned.
func (w *writer) took(first, last int64) {
	if w.txn == 0 {
		w.txn = first
	}
	if w.first == 0 {
		w.first = first
	}
	w.last = last
}

// write assigns positions to the pending operations and writes them in
// order, one Upsert per run of consecutive upserts.
func (w *writer) write(ctx context.Context) error {
	if len(w.pending) == 0 {
		return nil
	}
	pos, err := w.reserve(ctx, len(w.pending))
	if err != nil {
		return err
	}
	var run []changes.Entry
	flush := func() error {
		if len(run) == 0 {
			return nil
		}
		if err := w.extend(ctx); err != nil {
			return err
		}
		err := w.tx.Upsert(ctx, run)
		run = run[:0]
		return err
	}
	for _, o := range w.pending {
		switch o.kind {
		case opUpsert:
			e := o.entry
			e.Position, e.Txn = pos, w.txn
			run = append(run, e)
		case opMark:
			if err := flush(); err != nil {
				return err
			}
			if err := w.extend(ctx); err != nil {
				return err
			}
			e := o.entry
			if err := w.tx.MarkDeleted(ctx, e.SourceTable, e.DocID, e.Scope, pos, w.txn, w.at); err != nil {
				return err
			}
		}
		pos++
	}
	w.pending = w.pending[:0]
	return flush()
}

// bulk runs a TRUNCATE's operation on a whole table, one batch per
// transaction.
func (w *writer) bulk(ctx context.Context, o op) error {
	limit := w.a.opts.BatchRows
	if o.kind == opOrphan {
		// Two writes per child: the old-scope row and the live one.
		limit = max(limit/2, 1)
	}
	for {
		if err := w.open(ctx); err != nil {
			return err
		}
		var n int
		var err error
		if o.kind == opTruncate {
			n, err = w.truncate(ctx, o.table, limit)
		} else {
			n, err = w.orphan(ctx, o.table, limit)
		}
		if err != nil {
			return err
		}
		if n == 0 {
			w.rollback(ctx)
			return nil
		}
		if err := w.end(ctx); err != nil {
			return err
		}
		if n < limit {
			return nil
		}
	}
}

// truncate marks up to limit live rows of table deleted.
func (w *writer) truncate(ctx context.Context, table string, limit int) (int, error) {
	n, first, last, err := w.tx.MarkTableDeleted(ctx, table, w.txn, w.at, limit)
	if err != nil || n == 0 {
		return n, err
	}
	w.took(first, last)
	return n, nil
}

// orphan moves up to limit live children of table to no scope: each old
// row is marked deleted, then the live row is written under no scope.
func (w *writer) orphan(ctx context.Context, table string, limit int) (int, error) {
	list, err := w.tx.ScopedChildren(ctx, table, limit)
	if err != nil || len(list) == 0 {
		return 0, err
	}
	pos, err := w.reserve(ctx, 2*len(list))
	if err != nil {
		return 0, err
	}
	moved := make([]changes.Entry, len(list))
	for i, e := range list {
		if err := w.tx.MarkDeleted(ctx, e.SourceTable, e.DocID, e.Scope, pos, w.txn, w.at); err != nil {
			return 0, err
		}
		pos++
		moved[i] = changes.Entry{SourceTable: e.SourceTable, DocID: e.DocID, Scope: changes.ScopeNone, Version: e.Version,
			Edits: e.Edits + 1, Txn: w.txn, ChangedAt: w.at, Parent: e.Parent}
	}
	for i := range moved {
		moved[i].Position = pos
		pos++
	}
	if err := w.extend(ctx); err != nil {
		return 0, err
	}
	return len(list), w.tx.Upsert(ctx, moved)
}
