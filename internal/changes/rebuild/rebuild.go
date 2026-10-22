// Package rebuild makes since_changes equal to the source tables again,
// writing only what differs, so devices keep their cursors and receive
// only the rows that changed. It runs on a first setup (since_changes was
// never fed), after the change feed lost its position (the replication
// slot was dropped or invalidated), after the synced-column or scope
// configuration changed, and when an operator asks for it. See
// docs/design/since-changes.md, section 6.
//
// It is neutral about the database. A connector reads the source through
// a Scanner, and every write goes through the applier as a synthetic
// source transaction, one per batch of rows: the applier already compares
// each row with its entry by key lookup, writes nothing for a row that has
// not changed, moves a row whose scope changed (with its exit row) and
// rescopes the scopeFk children of a parent that appears or moves. So a
// rebuild is a scan feeding the applier, nothing more.
//
// The order:
//  1. Scan every synced table in short batches by primary key, parents
//     before children (config.FKRanks), so a child's parent entry exists
//     when the child is compared. A child whose parent was never fed got
//     scope "" from the feed; its parent's insert here rescopes it.
//  2. Then the deletes: page each table's live entries by key and ask the
//     source which keys still exist; the missing ones are applied as
//     deletes, children before parents.
//  3. Clear the rebuild mark, store the configuration hash, and on a first
//     setup record DocSetupEnd, in one short write transaction.
//
// Progress (phase, table, last key) is kept in the rebuild mark every few
// batches, so a long rebuild that is interrupted resumes where it stopped.
// It counts only for the reason and configuration hash it was recorded
// under: anything else starts again from the beginning. Starting again is
// always safe, because only differences are written.
package rebuild

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/config"
)

// Row is one source row as a scan reads it.
type Row struct {
	// Key is the row's key text, rendered as the feed renders keys
	// (connector.JoinKey of the key columns' text).
	Key string
	// Values are the synced columns, decoded with the one canonical
	// decoder, so the version computed from them is the feed's.
	Values map[string]any
	// Unknown is true when a value could not be read; the entry's version
	// is then stored as unknown.
	Unknown bool
}

// Scanner reads the source tables. Every call is a short statement of its
// own (no transaction spans calls), so a scan never holds a snapshot open
// for long.
type Scanner interface {
	// ScanTable returns up to limit rows of table in primary key order,
	// starting after the key after points at (nil for the first page).
	// last is the key of the last row returned; more is true when rows
	// may remain.
	ScanTable(ctx context.Context, table string, after *string, limit int) (rows []Row, last string, more bool, err error)

	// Exists reports which of keys exist in table. A key that cannot
	// belong to the table (it does not fit the key column's type) does
	// not exist.
	Exists(ctx context.Context, table string, keys []string) (map[string]bool, error)
}

// Options tunes a Rebuilder. The zero value works.
type Options struct {
	// BatchRows is the number of rows per scan batch, and so per
	// synthetic source transaction. Default apply.DefaultBatchRows.
	BatchRows int
	// ProgressEvery is the number of batches between progress records
	// (and progress log lines). Default 10.
	ProgressEvery int
	// Log receives the start, progress and end lines. Default
	// slog.Default().
	Log *slog.Logger
	// Now is the clock that stamps each batch (the entries' changed_at is
	// the scan time). Default time.Now.
	Now func() time.Time
	// Written, when set, is called after each batch with the number of
	// entry writes it made.
	Written func(n int64)
}

// DefaultProgressEvery is the default number of batches between progress
// records.
const DefaultProgressEvery = 10

// Phases of a rebuild, as its progress records them.
const (
	phaseScan    = "scan"
	phaseDeletes = "deletes"
)

// Mark is the data of the rebuild mark (changes.DocRebuild).
type Mark struct {
	// Reason says why since_changes needs the rebuild.
	Reason string `json:"reason"`
	// From is the feed position the mark was set at, when the feeder set
	// it; empty otherwise.
	From string `json:"from"`
	// Progress is where a running rebuild got to; nil before it starts.
	Progress *Progress `json:"progress,omitempty"`
}

// Progress is the point a rebuild has reached.
type Progress struct {
	// Reason and Hash are the mark's reason and the configuration hash
	// the progress was made under. Progress under another reason or hash
	// does not count.
	Reason string `json:"reason"`
	Hash   string `json:"hash"`
	// Phase is "scan" or "deletes"; Table the table in progress; Key the
	// last key done in it (nil for none).
	Phase string  `json:"phase"`
	Table string  `json:"table"`
	Key   *string `json:"key,omitempty"`
}

// Result is what a rebuild did.
type Result struct {
	// Reason is the mark's reason.
	Reason string
	// FirstSetup is true when it was the first setup (never fed), which
	// records DocSetupEnd.
	FirstSetup bool
	// Resumed is true when it continued from recorded progress.
	Resumed bool
	// Scanned counts source rows compared; Checked live entries checked
	// for deletes; Written entry writes (positions assigned); Deleted the
	// entries whose source row was gone.
	Scanned, Checked, Written, Deleted int64
	// Took is how long it ran.
	Took time.Duration
}

// Rebuilder runs rebuilds for one configuration.
type Rebuilder struct {
	applier *apply.Applier
	scanner Scanner
	opts    Options
	// order lists the synced tables parents first: the scan order. The
	// deletes run in the reverse order.
	order []string
}

// New returns a rebuilder that reads through sc and writes through a,
// the applier the feed uses. tables is the catalog, for the foreign keys
// that order the tables (nil orders by scopeFk alone).
func New(cfg *config.Config, tables map[string]config.TableInfo, a *apply.Applier, sc Scanner, opts Options) *Rebuilder {
	if opts.BatchRows <= 0 {
		opts.BatchRows = apply.DefaultBatchRows
	}
	if opts.ProgressEvery <= 0 {
		opts.ProgressEvery = DefaultProgressEvery
	}
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	ranks := cfg.FKRanks(tables)
	order := cfg.TableNames()
	slices.SortStableFunc(order, func(a, b string) int { return ranks[a] - ranks[b] })
	return &Rebuilder{applier: a, scanner: sc, opts: opts, order: order}
}

// Order is the scan order of the tables, parents first.
func (r *Rebuilder) Order() []string { return slices.Clone(r.order) }

// ReadMark reads the rebuild mark. It returns nil when there is none.
func ReadMark(ctx context.Context, src apply.Source) (*Mark, error) {
	rtx, err := src.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer rtx.Rollback(context.WithoutCancel(ctx))
	data, ok, err := rtx.Get(ctx, changes.DocRebuild)
	if err != nil || !ok {
		return nil, err
	}
	var m Mark
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("rebuild: the rebuild mark %s: %w", data, err)
	}
	return &m, nil
}

// Run rebuilds since_changes. The rebuild mark decides the reason: when
// there is none, Run sets one with reason (changes.RebuildOnDemand when
// reason is empty) before it starts, so an interrupted run is finished by
// the next one. hash is the configuration hash the entries are written
// under; it is stored when the rebuild ends.
//
// src is the applier's source, holding the writer lease: every write is
// fenced. On an error the progress recorded so far stands and the mark
// stays; running again resumes.
func (r *Rebuilder) Run(ctx context.Context, src apply.Source, reason, hash string) (Result, error) {
	began := time.Now()
	mark, err := ReadMark(ctx, src)
	if err != nil {
		return Result{}, err
	}
	if mark == nil {
		if reason == "" {
			reason = changes.RebuildOnDemand
		}
		mark = &Mark{Reason: reason}
		if err := r.record(ctx, src, mark); err != nil {
			return Result{}, err
		}
	}
	run := &runner{r: r, src: src, mark: mark, hash: hash}
	run.res = Result{Reason: mark.Reason, FirstSetup: mark.Reason == changes.RebuildNeverFed}
	at := mark.Progress
	if at != nil && (at.Reason != mark.Reason || at.Hash != hash || !slices.Contains(r.order, at.Table)) {
		at = nil
	}
	run.res.Resumed = at != nil
	attrs := []any{"reason", mark.Reason, "tables", r.order}
	if at != nil {
		attrs = append(attrs, "resumed at", describe(at))
	}
	r.opts.Log.Info("since_changes rebuild started", attrs...)

	if at == nil || at.Phase == phaseScan {
		for _, table := range r.from(r.order, at, phaseScan) {
			if err := run.scan(ctx, table, startKey(at, phaseScan, table)); err != nil {
				return run.res, run.failed(err)
			}
		}
		at = nil
	}
	deletes := slices.Clone(r.order)
	slices.Reverse(deletes)
	for _, table := range r.from(deletes, at, phaseDeletes) {
		if err := run.deletes(ctx, table, startKey(at, phaseDeletes, table)); err != nil {
			return run.res, run.failed(err)
		}
	}
	if err := run.finish(ctx); err != nil {
		return run.res, run.failed(err)
	}
	run.res.Took = time.Since(began)
	r.opts.Log.Info("since_changes rebuild finished", "reason", mark.Reason, "rows compared", run.res.Scanned,
		"entries checked for deletes", run.res.Checked, "written", run.res.Written, "deleted", run.res.Deleted,
		"took", run.res.Took.Round(time.Millisecond), "first setup", run.res.FirstSetup)
	return run.res, nil
}

// from returns the tables of list from the table at names onwards, when
// at is in phase; all of them otherwise.
func (r *Rebuilder) from(list []string, at *Progress, phase string) []string {
	if at == nil || at.Phase != phase {
		return list
	}
	if i := slices.Index(list, at.Table); i >= 0 {
		return list[i:]
	}
	return list
}

// startKey is where table resumes in phase: the recorded key when the
// progress is in that table, else the beginning.
func startKey(at *Progress, phase, table string) *string {
	if at == nil || at.Phase != phase || at.Table != table || at.Key == nil {
		return nil
	}
	k := *at.Key
	return &k
}

func describe(p *Progress) string {
	s := p.Phase + " " + p.Table
	if p.Key != nil {
		s += " after " + *p.Key
	}
	return s
}

// record writes the mark in a short write transaction of its own.
func (r *Rebuilder) record(ctx context.Context, src apply.Source, m *Mark) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tx, err := src.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if err := tx.Set(ctx, changes.DocRebuild, data); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// runner is one run of a rebuild.
type runner struct {
	r    *Rebuilder
	src  apply.Source
	mark *Mark
	hash string
	res  Result
}

// failed logs where a run stopped and passes err on.
func (run *runner) failed(err error) error {
	at := "the start"
	if p := run.mark.Progress; p != nil && p.Reason == run.mark.Reason && p.Hash == run.hash {
		at = describe(p)
	}
	if !errors.Is(err, context.Canceled) {
		run.r.opts.Log.Warn("since_changes rebuild stopped; it resumes from its last recorded progress", "reason", run.mark.Reason,
			"recorded progress", at, "rows compared", run.res.Scanned, "written", run.res.Written, "err", err)
	}
	return fmt.Errorf("rebuild: %w", err)
}

// apply applies one synthetic source transaction and counts its writes.
func (run *runner) apply(ctx context.Context, txn apply.Txn) error {
	first, last, err := run.r.applier.Apply(ctx, run.src, txn)
	if err != nil {
		return err
	}
	if first > 0 {
		n := last - first + 1
		run.res.Written += n
		if run.r.opts.Written != nil {
			run.r.opts.Written(n)
		}
	}
	return nil
}

// checkpoint records the progress after a batch, every ProgressEvery
// batches, and logs it.
func (run *runner) checkpoint(ctx context.Context, batches int, phase, table, key string, attrs ...any) error {
	if batches%run.r.opts.ProgressEvery != 0 {
		return nil
	}
	k := key
	run.mark.Progress = &Progress{Reason: run.mark.Reason, Hash: run.hash, Phase: phase, Table: table, Key: &k}
	if err := run.r.record(ctx, run.src, run.mark); err != nil {
		return err
	}
	run.r.opts.Log.Info("since_changes rebuild progress", append([]any{"phase", phase, "table", table, "batches", batches}, attrs...)...)
	return nil
}

// scan compares every row of table, after the key after points at, with
// its entry, writing the differences.
func (run *runner) scan(ctx context.Context, table string, after *string) error {
	var rows, written int64
	batches := 0
	before := run.res.Written
	for {
		at := run.r.opts.Now()
		page, last, more, err := run.r.scanner.ScanTable(ctx, table, after, run.r.opts.BatchRows)
		if err != nil {
			return fmt.Errorf("scan %s: %w", table, err)
		}
		if len(page) > 0 {
			txn := apply.Txn{CommitAt: at, Changes: make([]apply.Change, len(page))}
			for i, row := range page {
				txn.Changes[i] = apply.Change{Table: table, Op: apply.Update, Key: row.Key, Values: row.Values, Unknown: row.Unknown}
			}
			if err := run.apply(ctx, txn); err != nil {
				return fmt.Errorf("apply %s: %w", table, err)
			}
			rows += int64(len(page))
			run.res.Scanned += int64(len(page))
			written = run.res.Written - before
			key := last
			after = &key
			batches++
			if err := run.checkpoint(ctx, batches, phaseScan, table, key, "rows compared", rows, "written", written); err != nil {
				return err
			}
		}
		if !more || len(page) == 0 {
			break
		}
	}
	run.r.opts.Log.Info("since_changes rebuild scanned a table", "table", table, "rows compared", rows, "written", written)
	return nil
}

// deletes marks deleted every live entry of table, after the doc id
// after points at, whose source row no longer exists.
func (run *runner) deletes(ctx context.Context, table string, after *string) error {
	var checked, deleted int64
	batches := 0
	for {
		keys, err := run.liveKeys(ctx, table, after)
		if err != nil {
			return fmt.Errorf("read the entries of %s: %w", table, err)
		}
		if len(keys) == 0 {
			break
		}
		found, err := run.r.scanner.Exists(ctx, table, keys)
		if err != nil {
			return fmt.Errorf("check the rows of %s: %w", table, err)
		}
		txn := apply.Txn{CommitAt: run.r.opts.Now()}
		for _, k := range keys {
			if !found[k] {
				txn.Changes = append(txn.Changes, apply.Change{Table: table, Op: apply.Delete, OldKey: k})
			}
		}
		if len(txn.Changes) > 0 {
			if err := run.apply(ctx, txn); err != nil {
				return fmt.Errorf("apply the deletes of %s: %w", table, err)
			}
		}
		checked += int64(len(keys))
		deleted += int64(len(txn.Changes))
		run.res.Checked += int64(len(keys))
		run.res.Deleted += int64(len(txn.Changes))
		key := keys[len(keys)-1]
		after = &key
		batches++
		if err := run.checkpoint(ctx, batches, phaseDeletes, table, key, "entries checked", checked, "deleted", deleted); err != nil {
			return err
		}
		if len(keys) < run.r.opts.BatchRows {
			break
		}
	}
	if deleted > 0 {
		run.r.opts.Log.Info("since_changes rebuild marked entries deleted", "table", table, "entries checked", checked, "deleted", deleted)
	}
	return nil
}

// liveKeys reads one page of table's live entry keys in a read
// transaction of its own.
func (run *runner) liveKeys(ctx context.Context, table string, after *string) ([]string, error) {
	rtx, err := run.src.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer rtx.Rollback(context.WithoutCancel(ctx))
	return rtx.LiveKeys(ctx, table, after, run.r.opts.BatchRows)
}

// errMarkChanged is returned when the mark was replaced while the rebuild
// ran (the feeder found a new gap): the new reason needs its own run.
var errMarkChanged = errors.New("the rebuild mark changed while the rebuild ran; it runs again for the new reason")

// finish ends the rebuild in one short write transaction: the mark goes,
// the configuration hash is stored, and a first setup records the
// position it ended at.
func (run *runner) finish(ctx context.Context) error {
	tx, err := run.src.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	data, ok, err := tx.Get(ctx, changes.DocRebuild)
	if err != nil {
		return err
	}
	var now Mark
	if ok {
		if err := json.Unmarshal(data, &now); err != nil {
			return fmt.Errorf("the rebuild mark %s: %w", data, err)
		}
	}
	if !ok || now.Reason != run.mark.Reason {
		return errMarkChanged
	}
	if run.res.FirstSetup {
		pos, err := counter(ctx, tx, changes.DocPosition)
		if err != nil {
			return err
		}
		if err := setJSON(ctx, tx, changes.DocSetupEnd, map[string]int64{"n": pos}); err != nil {
			return err
		}
	}
	if run.hash != "" {
		if err := setJSON(ctx, tx, changes.DocConfigHash, map[string]string{"hash": run.hash}); err != nil {
			return err
		}
	}
	if err := tx.Remove(ctx, changes.DocRebuild); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// counter reads an {"n": int} bookkeeping row.
func counter(ctx context.Context, tx changes.WriteTx, doc string) (int64, error) {
	data, ok, err := tx.Get(ctx, doc)
	if err != nil || !ok {
		return 0, err
	}
	var v struct {
		N int64 `json:"n"`
	}
	if err := json.Unmarshal(data, &v); err != nil {
		return 0, fmt.Errorf("bookkeeping row %s: %w", doc, err)
	}
	return v.N, nil
}

func setJSON(ctx context.Context, tx changes.WriteTx, doc string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return tx.Set(ctx, doc, data)
}
