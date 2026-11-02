// Package apply turns one decoded source transaction into writes on
// since_changes, the same way for every database: the feeder decodes its
// change stream into Change values and hands each source transaction to an
// Applier. See docs/design/since-changes.md, section 5.
//
// Apply works in two passes. The plan pass reads the entries the
// transaction touches (and the scopeFk children of parents that move) in
// one read transaction, a single snapshot outside the lease fence, and
// works out, per document, the entry as it stood before the transaction and
// the entry it must have after it. The write pass turns each difference
// into at most two writes (the old-scope row marked deleted, the live row
// written) and writes them in an order that keeps every prefix applicable
// under foreign keys: deletes and scope exits first, children before
// parents; then upserts, parents before children, and within a
// self-referencing table by depth. Positions are reserved per batch and
// assigned in that order.
//
// Because every write is planned against what since_changes holds, a
// transaction that failed half way is simply applied again: the batches
// that committed compare equal and write nothing. Every write transaction
// first checks that the position counter and applied_through are what the
// plan read (as moved by this attempt's own commits); if not, the plan is
// stale and the transaction is planned again.
package apply

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

// Op is the kind of a source change.
type Op int

// The source change kinds.
const (
	Insert Op = iota + 1
	Update
	Delete
	Truncate
)

func (o Op) String() string {
	switch o {
	case Insert:
		return "insert"
	case Update:
		return "update"
	case Delete:
		return "delete"
	case Truncate:
		return "truncate"
	}
	return fmt.Sprintf("op(%d)", int(o))
}

// Change is one decoded row change of a source transaction.
type Change struct {
	// Table is the configured table name. Changes on tables the
	// configuration does not list are ignored.
	Table string
	Op    Op
	// OldKey is the document's key before an Update or a Delete
	// (connector.JoinKey of the key columns' text). It is "" when the
	// stream did not carry the old key; an Update then keeps its key.
	OldKey string
	// Key is the document's key after an Insert or an Update.
	Key string
	// Values holds the synced columns of an Insert or an Update, decoded
	// to the Go values the canonical encoder takes. Nil for a Delete.
	Values map[string]any
	// Unknown is true when Values lacks an unchanged large value the
	// stream omitted (Postgres TOAST): the version cannot be computed.
	Unknown bool
}

// Txn is one source transaction, in its commit order.
type Txn struct {
	Changes []Change
	// CommitAt is the source commit time; every entry written gets it.
	CommitAt time.Time
	// XID identifies the source transaction for the visibility wait. The
	// applier does not read it. It is empty for a synthetic transaction
	// (a rebuild batch, read from committed rows), and the feeder's
	// WaitVisible then waits for nothing.
	XID string
	// FeedPosition, when not empty, is recorded with SetFeedPosition in
	// the same transaction that moves applied_through.
	FeedPosition string
	// Rewrite makes every live document of the transaction get a new
	// position even when its entry already matches, so devices receive
	// it again. A rebuild sets it for a table configured again after it
	// left the configuration. Entries an earlier attempt at the same
	// transaction wrote (beyond applied_through) are not written twice.
	Rewrite bool
}

// Source opens the transactions Apply runs in: one read transaction per
// plan (the store's BeginRead), then a fenced write transaction per batch
// (the store's Begin with the feeder's owner).
type Source interface {
	BeginRead(ctx context.Context) (changes.ReadTx, error)
	Begin(ctx context.Context) (changes.WriteTx, error)
}

// Options tunes an Applier. The zero value works.
type Options struct {
	// BatchRows is the number of entry writes per write transaction, and
	// of documents (or parents) read per query. Default DefaultBatchRows.
	BatchRows int
	// ExtendEvery is how long a transaction may run before the applier
	// calls Extend on it; leaseSeconds/2 in production. Zero never calls
	// it.
	ExtendEvery time.Duration
	// WaitVisible is called once per transaction that writes anything,
	// before its first write: applied_through moves only after it
	// returns. The Postgres feeder waits there until the source
	// transaction is visible to other sessions (synchronous replication
	// can deliver a commit before that). An error ends Apply with nothing
	// written.
	WaitVisible func(ctx context.Context, t Txn) error
	// KeyText renders a scopeFk column's value as the parent's key text,
	// the same way the feeder renders key columns into Change.Key.
	// Default: the text form of the canonical decoded values.
	KeyText func(v any) string
	// Log receives warnings. Default slog.Default().
	Log *slog.Logger
}

// DefaultBatchRows is the default number of entry writes per transaction.
const DefaultBatchRows = 5000

// maxPlans bounds how often one Apply plans a source transaction whose
// plan went stale. A stale plan needs since_changes to move under the
// single writer, which only an earlier attempt's late commit or a lease
// handover does; a third in a row is an error for the feed to retry.
const maxPlans = 3

// Applier applies source transactions to since_changes. It holds no state
// between transactions and is safe for concurrent use, though one feeder
// applies one transaction at a time.
type Applier struct {
	cfg   *config.Config
	opts  Options
	ranks map[string]int
	// children lists, per scoped table, the tables that reach scope
	// through it (scopeFk), sorted.
	children map[string][]string
	// selfFk is, per table with a foreign key to its own primary key, the
	// referencing columns, for ordering a hierarchy inside a transaction.
	selfFk map[string][]string
}

// New returns an applier for cfg. tables is the catalog (for the declared
// foreign keys that order writes); it may be nil, and then only scopeFk
// orders tables.
func New(cfg *config.Config, tables map[string]config.TableInfo, opts Options) *Applier {
	if opts.BatchRows <= 0 {
		opts.BatchRows = DefaultBatchRows
	}
	if opts.KeyText == nil {
		opts.KeyText = keyText
	}
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	a := &Applier{
		cfg:      cfg,
		opts:     opts,
		ranks:    cfg.FKRanks(tables),
		children: map[string][]string{},
		selfFk:   map[string][]string{},
	}
	for _, name := range cfg.TableNames() {
		if _, parent, ok := cfg.Tables[name].Fk(); ok {
			a.children[parent] = append(a.children[parent], name)
		}
		info := tables[name]
		for _, fk := range info.ForeignKeys {
			if fk.TargetTable == name && slices.Equal(fk.TargetColumns, info.PrimaryKey) && len(fk.Columns) > 0 {
				a.selfFk[name] = fk.Columns
				break
			}
		}
	}
	return a
}

// keyText is the default KeyText: the text the Postgres reader gives key
// columns, which is the text form of the canonical decoded values.
func keyText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return string(x)
	case []byte:
		return string(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprint(v)
}

// Apply writes the entries of one source transaction. It returns the first
// and last positions it assigned (both 0 when nothing changed). The last
// write transaction also moves applied_through to last and records
// t.FeedPosition, so either all of the transaction is served or none of
// it; a transaction that changes nothing still records its feed position.
//
// On an error nothing after the failed batch is written and
// applied_through has not moved; applying the same transaction again
// finishes the job without duplicating what committed. A plan found stale
// by a write transaction's check is made again, up to maxPlans times.
func (a *Applier) Apply(ctx context.Context, src Source, t Txn) (first, last int64, err error) {
	return a.apply(ctx, src, t, false)
}

// ApplyRemoved is Apply for the deletes of a table that left the
// configuration: its entries are still in since_changes, but the table is
// no longer known to the applier, which would skip its changes. Only the
// Delete changes of such tables are applied (by OldKey), in the order the
// caller gives them. Changes of configured tables are applied as usual.
func (a *Applier) ApplyRemoved(ctx context.Context, src Source, t Txn) (first, last int64, err error) {
	return a.apply(ctx, src, t, true)
}

func (a *Applier) apply(ctx context.Context, src Source, t Txn, removed bool) (first, last int64, err error) {
	for attempt := 1; ; attempt++ {
		f, l, err := a.applyOnce(ctx, src, t, removed)
		if first == 0 {
			first = f
		}
		last = max(last, l)
		if err == nil {
			return first, last, nil
		}
		if !errors.Is(err, changes.ErrStalePlan) || attempt >= maxPlans {
			return 0, 0, err
		}
		a.opts.Log.Warn("since_changes moved after a plan read it; planning the source transaction again", "attempt", attempt, "err", err)
	}
}

// applyOnce plans the transaction in one read transaction and writes the
// plan. It returns the positions it assigned, also on a stale plan, whose
// committed batches the next plan finds.
func (a *Applier) applyOnce(ctx context.Context, src Source, t Txn, removed bool) (first, last int64, err error) {
	p := &planner{a: a, at: t.CommitAt, docs: map[ref]*doc{}, truncated: map[string]int{}, removed: removed, rewrite: t.Rewrite}
	if err := p.collapse(t.Changes); err != nil {
		return 0, 0, err
	}
	rtx, err := src.BeginRead(ctx)
	if err != nil {
		return 0, 0, err
	}
	p.read = rtx
	err = p.plan(ctx)
	rtx.Rollback(context.WithoutCancel(ctx))
	if err != nil {
		return 0, 0, err
	}
	ops := p.ops()

	if len(ops) > 0 && a.opts.WaitVisible != nil {
		if err := a.opts.WaitVisible(ctx, t); err != nil {
			return 0, 0, err
		}
	}
	// Positions an interrupted attempt at this transaction handed out are
	// part of it: the single writer reserves nothing else past
	// applied_through. Finishing the transaction serves them too, even
	// when this attempt has nothing left to write.
	// The source transaction's first position is the one after
	// applied_through, also on a replay: what an interrupted attempt
	// handed out beyond it belongs to this transaction, so every entry of
	// it carries the same txn however many attempts wrote it.
	w := &writer{a: a, src: src, at: t.CommitAt, through: p.position, served: p.applied, counter: p.position, txn: p.applied + 1}
	defer w.rollback(ctx)
	err = w.run(ctx, ops, t.FeedPosition)
	return w.first, w.last, err
}

// ref names one document.
type ref struct{ table, doc string }

// state is a document's entry as far as the plan cares.
type state struct {
	live    bool
	scope   string
	version *string
	parent  *string
}

// doc is one document the transaction touches, directly or as a scopeFk
// child of a parent that moved.
type doc struct {
	ref
	// orig is the live entry before the transaction, after the effects
	// of a TRUNCATE in it (nil when none).
	orig *changes.Entry
	// final is the entry the transaction leaves.
	final state
	// own is the document's last change in the transaction; nil for a
	// child that is only rescoped.
	own *Change
	// unknown is true when the final version could not be computed.
	unknown bool
	// seq orders documents of the same rank and depth: the index of the
	// last change, or the parent's for a rescoped child.
	seq int
	// depth is the document's depth in a self-referencing hierarchy
	// inside this transaction.
	depth int
}
