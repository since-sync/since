// Package feedcore is the database-neutral core of a change feed: the
// since_changes side every connector's feed shares. It holds the writer
// lease once per process and renews it for its life, hands out the read
// and write transactions the applier runs in, decides at the start of a
// session where since_changes resumes and what must be rebuilt first,
// runs housekeeping, and keeps the progress the gauges read
// (docs/design/since-changes.md, sections 5 and 7). A connector supplies
// the stream: where it can start (StreamStart), how its position is
// recorded, and the transactions it decodes. The feeder never consults a
// local journal while applying (section 8a).
package feedcore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/observe"
)

// SetupError marks a since_changes that is not set up (and, for a
// connector, slot and publication problems): fatal on the first
// connection, retried afterwards.
type SetupError struct{ Err error }

func (e *SetupError) Error() string { return e.Err.Error() }
func (e *SetupError) Unwrap() error { return e.Err }

// FeedReader is a store whose plan reads for the feed wait for a
// connection as long as it takes. Its BeginRead bounds that wait, which is
// for pulls: a device simply repeats.
type FeedReader interface {
	BeginFeedRead(ctx context.Context) (changes.ReadTx, error)
}

// SideOptions are what a Side is built from.
type SideOptions struct {
	// Store keeps since_changes; Owner is the instance id the lease is
	// held as.
	Store changes.Store
	Owner string
	// Lease is the lease length; Renew how often it is renewed outside a
	// write transaction; TxLimit the longest a Since transaction may run.
	Lease, Renew, TxLimit time.Duration
	Log                   *slog.Logger
	// Redact makes an error fit for the log (the connector's redaction of
	// database errors). Nil logs errors as they are.
	Redact func(error) error
}

// Side holds what a feed needs to write since_changes: the store, the
// instance id it holds the lease as, and the timing from the config.
type Side struct {
	store changes.Store
	owner string
	// lease is the lease length; renew how often it is renewed outside a
	// write transaction; txLimit the longest a Since transaction may run.
	lease, renew, txLimit time.Duration
	log                   *slog.Logger
	redact                func(error) error

	// open counts the write transactions in progress. The renewal skips
	// while it is above zero: Renew would queue behind the transaction's
	// lock on the lease row, and the transaction extends the lease itself.
	open atomic.Int32
	// slowLogged keeps the duration warning to one per session.
	slowLogged bool

	// mu guards held and session. held is true from an acquisition until
	// the lease is found lost; session ends the feed session in progress.
	mu      sync.Mutex
	held    bool
	session context.CancelCauseFunc
	// lastPurge is when a purge pass last began in this process, so a
	// session that reconnects does not purge again before the interval.
	lastPurge time.Time

	// cause is why the next acquisition happens, when the caller knows (one
	// of the Cause constants); gen and genID are the generation this
	// process acquired last, which the next one replaces (0 and "" before
	// the first). All guarded by mu.
	cause string
	gen   int64
	genID string
	// lost is true from the moment the lease is found gone until the next
	// acquisition: the cause of that one is lease_expired, unless a more
	// specific cause was named.
	lost bool
}

// The causes of a new generation or of a rebuild, as logged in the `cause`
// attribute. The values are stable: alerting and the join of a 409
// `restored` to the bump that caused it depend on them.
const (
	// CauseRestoreDetected: the position counter went back under a
	// running writer, or the feed found its own since_changes dropped and
	// there again.
	CauseRestoreDetected = "restore_detected"
	// CauseCollectionDropped and CauseCollectionRenamed: a synced
	// collection was dropped or renamed (MongoDB); the rebuild keeps the
	// generation.
	CauseCollectionDropped = "collection_dropped"
	CauseCollectionRenamed = "collection_renamed"
	// CauseTokenLost: the recorded stream position no longer resumes (a
	// resume token that left the oplog, a replication slot that is gone
	// or ahead).
	CauseTokenLost = "token_lost"
	// CauseOperatorRebuild: `since rebuild`.
	CauseOperatorRebuild = "operator_rebuild"
	// CauseOperatorPurge: `since purge`.
	CauseOperatorPurge = "operator_purge"
	// CauseFirstAcquire: the very first lease of this since_changes
	// (generation 1): the first start.
	CauseFirstAcquire = "first_acquire"
	// CauseRestart: a process with no generation of its own took the lease
	// at once, because the last holder had released it or let it lapse
	// before this process asked (a restart of serve, or a command).
	CauseRestart = "restart"
	// CauseTakeover: a process with no generation of its own had to wait for
	// another instance's lease to be released or to lapse, and then took it.
	CauseTakeover = "takeover"
	// CauseLeaseExpired: the lease this process held ran out or was taken
	// by another instance (a renewal, a fenced write or a purge found it
	// gone, or a stopped process woke to find it gone); the lease is taken
	// again.
	CauseLeaseExpired = "lease_expired"
)

// NextCause says why the next acquisition of the lease happens; the
// "writer lease acquired" line carries it as `cause`. It is used up by that
// acquisition.
func (c *Side) NextCause(cause string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cause = cause
}

// NewSide returns a Side that does not hold the lease yet.
func NewSide(o SideOptions) *Side {
	log := o.Log
	if log == nil {
		log = slog.Default()
	}
	return &Side{store: o.Store, owner: o.Owner, lease: o.Lease, renew: o.Renew, txLimit: o.TxLimit, log: log, redact: o.Redact}
}

// Store is the store the side writes through.
func (c *Side) Store() changes.Store { return c.store }

// Owner is the instance id the lease is held as.
func (c *Side) Owner() string { return c.owner }

// Lease is the lease length.
func (c *Side) Lease() time.Duration { return c.lease }

// TxLimit is the longest a Since transaction may run.
func (c *Side) TxLimit() time.Duration { return c.txLimit }

// Log is the side's log.
func (c *Side) Log() *slog.Logger { return c.log }

// Redact makes err fit for the log, as the connector redacts it.
func (c *Side) Redact(err error) error {
	if c.redact == nil || err == nil {
		return err
	}
	return c.redact(err)
}

// LastPurged is when a purge pass last began; zero when none has.
func (c *Side) LastPurged() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastPurge
}

// Purged records that a purge pass begins at t.
func (c *Side) Purged(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastPurge = t
}

// Hold makes sure this process holds the lease, acquiring it only when it
// does not: a session that reconnects (to the same database, or to
// another node of it after a failover) keeps the lease it held, so the
// generations mean what design section 7 says, a change of writer. The
// fence needs nothing more: every write transaction checks owner and
// expiry against the lease row the database holds.
func (c *Side) Hold(ctx context.Context) error {
	c.mu.Lock()
	held := c.held
	c.mu.Unlock()
	if held {
		// A process that was stopped (a paused container, a suspended
		// machine) wakes up believing it still holds the lease, and its
		// renewal ticker has not run yet. Ask the database before
		// reconnecting: Renew succeeds only for a lease of ours that is
		// still live, and extends it. Nothing is written on a belief; the
		// write transactions check the lease too.
		rctx, cancel := context.WithTimeout(ctx, max(c.lease, time.Second))
		ok, err := c.store.Renew(rctx, c.owner, c.lease)
		cancel()
		if err != nil {
			return fmt.Errorf("check the writer lease: %w", err)
		}
		if ok {
			return nil
		}
		c.log.Warn("the writer lease ran out or was taken while this process was not running; acquiring it again", "owner", c.owner)
		c.Lost()
	}
	if _, err := c.Acquire(ctx); err != nil {
		return err
	}
	c.mu.Lock()
	c.held = true
	c.mu.Unlock()
	return nil
}

// Lost records that the lease is no longer held (a renewal or a fenced
// write found it gone, or the counter went back): the next session
// acquires it again, which starts a new generation.
func (c *Side) Lost() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held = false
	c.lost = true
}

// Holding reports whether the lease is held.
func (c *Side) Holding() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.held
}

// Attach names the session the renewal ends when it finds the lease lost;
// nil detaches it.
func (c *Side) Attach(stop context.CancelCauseFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.session = stop
}

// Acquire waits until owner holds the lease. Another live holder is not
// an error: a standby instance waits here, retrying every renewal period,
// and says so once. A since_changes that is not set up is a *SetupError.
func (c *Side) Acquire(ctx context.Context) (changes.Lease, error) {
	logged := false
	for {
		lease, ok, err := c.store.Acquire(ctx, c.owner, c.lease)
		if err != nil {
			if errors.Is(err, changes.ErrNotSetUp) {
				return changes.Lease{}, &SetupError{err}
			}
			return changes.Lease{}, fmt.Errorf("acquire the writer lease: %w", err)
		}
		if ok {
			c.mu.Lock()
			prevGen, prevID := c.gen, c.genID
			memory := c.gen != 0
			c.mu.Unlock()
			if !memory && lease.Generation > 1 {
				// A process that holds no earlier generation of its own
				// (a start of serve, or a command) says which generation it
				// takes over from, read from the recorded generations.
				prevGen = lease.Generation - 1
				if gens, gerr := c.store.Generations(ctx); gerr == nil {
					for _, g := range gens {
						if g.Number < lease.Generation && g.Number >= prevGen {
							prevGen, prevID = g.Number, g.ID
						}
					}
				}
			}
			c.mu.Lock()
			attrs := []any{"owner", lease.Owner, "generation", lease.Generation, "generation id", lease.GenerationID,
				"previous generation", prevGen, "previous generation id", prevID}
			cause := c.cause
			switch {
			case cause != "":
			case c.lost:
				cause = CauseLeaseExpired
			case memory:
			case lease.Generation <= 1:
				cause = CauseFirstAcquire
			case logged:
				cause = CauseTakeover
			default:
				cause = CauseRestart
			}
			if cause != "" {
				attrs = append(attrs, "cause", cause)
			}
			c.cause, c.gen, c.genID, c.lost = "", lease.Generation, lease.GenerationID, false
			c.mu.Unlock()
			c.log.Info("writer lease acquired", attrs...)
			return lease, nil
		}
		if !logged {
			c.log.Info("waiting for the writer lease, which another instance (such as a running serve) holds; it is taken when that instance stops or its lease lapses, with no overall timeout",
				"owner", c.owner, "lease", c.lease.String(), "recheck every", c.renew.String())
			logged = true
		}
		select {
		case <-ctx.Done():
			return changes.Lease{}, ctx.Err()
		case <-time.After(c.renew):
		}
	}
}

// Keep renews the lease every renewal period until ctx ends (the life of
// the process), while it is held and no write transaction is open; reads,
// the plan's included, never pause it. Each renewal runs on the store's
// own lease connection with a timeout of one renewal period, so a slow
// one never overlaps the next. A renewal that finds the lease gone ends
// the session in progress with changes.ErrLeaseLost as the cause, and
// the next session acquires again. A renewal that fails for another
// reason is only logged: if the failure lasts, the lease runs out and the
// next write is fenced.
func (c *Side) Keep(ctx context.Context) {
	t := time.NewTicker(c.renew)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if c.open.Load() > 0 || !c.Holding() {
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, c.renew)
		ok, err := c.store.Renew(rctx, c.owner, c.lease)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				c.log.Warn("writer lease renewal failed", "err", c.Redact(err))
			}
			continue
		}
		if !ok {
			c.log.Error("the writer lease was lost; the feed stops writing and acquires it again", "owner", c.owner)
			c.mu.Lock()
			c.held = false
			c.lost = true
			stop := c.session
			c.mu.Unlock()
			if stop != nil {
				stop(changes.ErrLeaseLost)
			}
		}
	}
}

// Release gives the lease up when the process stops feeding, so another
// instance can take over without waiting for it to expire. Best effort: a
// lease not released expires by itself.
func (c *Side) Release() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.store.Release(ctx, c.owner); err != nil {
		c.log.Warn("writer lease release failed; it expires by itself", "owner", c.owner, "err", c.Redact(err))
		return
	}
	c.mu.Lock()
	was := c.held
	c.held = false
	c.mu.Unlock()
	if was {
		c.log.Info("writer lease released", "owner", c.owner)
	}
}

// busy counts a write transaction the side did not open itself (a purge
// step) as open, so the renewal skips while it runs. The returned function
// ends it.
func (c *Side) busy() (done func()) {
	c.open.Add(1)
	return func() { c.open.Add(-1) }
}

// BeginRead opens the applier's plan transaction: a read outside the
// fence, which the renewal does not wait for. The feed waits for a
// connection as long as it takes (FeedReader): the bound on BeginRead's
// wait is for pulls, which a device simply repeats.
func (c *Side) BeginRead(ctx context.Context) (changes.ReadTx, error) {
	if s, ok := c.store.(FeedReader); ok {
		return s.BeginFeedRead(ctx)
	}
	return c.store.BeginRead(ctx)
}

// Begin opens a fenced write transaction, wrapped so the renewal knows it
// is open and so it extends the lease by itself once it has run for half
// the lease. With BeginRead it is the applier's Source.
func (c *Side) Begin(ctx context.Context) (changes.WriteTx, error) {
	c.open.Add(1)
	tx, err := c.store.Begin(ctx, c.owner)
	if err != nil {
		c.open.Add(-1)
		return nil, err
	}
	now := time.Now()
	return &sideTx{WriteTx: tx, side: c, began: now, extended: now}, nil
}

// sideTx is a write transaction as Side hands it out.
type sideTx struct {
	changes.WriteTx
	side            *Side
	began, extended time.Time
	ended           bool
}

// touch runs before every statement: once the transaction has gone half
// a lease without extending, it extends first. A long batch therefore
// never outlives its lease, whoever drives it.
func (t *sideTx) touch(ctx context.Context) error {
	if time.Since(t.extended) < t.side.lease/2 {
		return nil
	}
	return t.Extend(ctx)
}

// end marks the transaction finished, once.
func (t *sideTx) end() {
	if t.ended {
		return
	}
	t.ended = true
	t.side.open.Add(-1)
	if d := time.Since(t.began); d > t.side.txLimit && !t.side.slowLogged {
		t.side.slowLogged = true
		t.side.log.Warn("a since_changes write transaction ran longer than changes.transactionSeconds; lower changes.batchRows", "took", observe.Seconds(d), "limit", observe.Seconds(t.side.txLimit))
	}
}

func (t *sideTx) Extend(ctx context.Context) error {
	if err := t.WriteTx.Extend(ctx); err != nil {
		return err
	}
	t.extended = time.Now()
	return nil
}

func (t *sideTx) NextPositions(ctx context.Context, n int) (int64, int64, error) {
	if err := t.touch(ctx); err != nil {
		return 0, 0, err
	}
	return t.WriteTx.NextPositions(ctx, n)
}

func (t *sideTx) SetAppliedThrough(ctx context.Context, pos int64) error {
	if err := t.touch(ctx); err != nil {
		return err
	}
	return t.WriteTx.SetAppliedThrough(ctx, pos)
}

func (t *sideTx) SetFeedPosition(ctx context.Context, position string) error {
	if err := t.touch(ctx); err != nil {
		return err
	}
	return t.WriteTx.SetFeedPosition(ctx, position)
}

func (t *sideTx) Get(ctx context.Context, docID string) (json.RawMessage, bool, error) {
	if err := t.touch(ctx); err != nil {
		return nil, false, err
	}
	return t.WriteTx.Get(ctx, docID)
}

func (t *sideTx) Set(ctx context.Context, docID string, data json.RawMessage) error {
	if err := t.touch(ctx); err != nil {
		return err
	}
	return t.WriteTx.Set(ctx, docID, data)
}

func (t *sideTx) Lookup(ctx context.Context, table string, docIDs []string) (map[string]changes.Entry, error) {
	if err := t.touch(ctx); err != nil {
		return nil, err
	}
	return t.WriteTx.Lookup(ctx, table, docIDs)
}

func (t *sideTx) EntryAny(ctx context.Context, table, docID string) (changes.Entry, bool, error) {
	if err := t.touch(ctx); err != nil {
		return changes.Entry{}, false, err
	}
	return t.WriteTx.EntryAny(ctx, table, docID)
}

func (t *sideTx) Children(ctx context.Context, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if err := t.touch(ctx); err != nil {
		return nil, err
	}
	return t.WriteTx.Children(ctx, childTable, parentKeys)
}

func (t *sideTx) CheckPlan(ctx context.Context, position, applied int64) error {
	if err := t.touch(ctx); err != nil {
		return err
	}
	return t.WriteTx.CheckPlan(ctx, position, applied)
}

func (t *sideTx) ScopedChildren(ctx context.Context, childTable string, limit int) ([]changes.Entry, error) {
	if err := t.touch(ctx); err != nil {
		return nil, err
	}
	return t.WriteTx.ScopedChildren(ctx, childTable, limit)
}

func (t *sideTx) Upsert(ctx context.Context, entries []changes.Entry) error {
	if err := t.touch(ctx); err != nil {
		return err
	}
	return t.WriteTx.Upsert(ctx, entries)
}

func (t *sideTx) MarkDeleted(ctx context.Context, table, docID, scope string, position, txn int64, at time.Time) error {
	if err := t.touch(ctx); err != nil {
		return err
	}
	return t.WriteTx.MarkDeleted(ctx, table, docID, scope, position, txn, at)
}

func (t *sideTx) MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (int, int64, int64, error) {
	if err := t.touch(ctx); err != nil {
		return 0, 0, 0, err
	}
	return t.WriteTx.MarkTableDeleted(ctx, table, txn, at, limit)
}

func (t *sideTx) Commit(ctx context.Context) error {
	defer t.end()
	return t.WriteTx.Commit(ctx)
}

func (t *sideTx) Rollback(ctx context.Context) error {
	defer t.end()
	return t.WriteTx.Rollback(ctx)
}

// SetFeedPosition records the feed position in a short write transaction
// of its own: a keepalive's advance, or the restart point after the
// stream's position was lost. A non-empty rebuild also marks
// since_changes as needing a rebuild from this position, in the same
// transaction.
func (c *Side) SetFeedPosition(ctx context.Context, pos, rebuild string) error {
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := tx.SetFeedPosition(ctx, pos); err != nil {
		return err
	}
	if rebuild != "" {
		data, err := json.Marshal(Mark{Reason: rebuild, From: pos})
		if err != nil {
			return err
		}
		if err := tx.Set(ctx, changes.DocRebuild, data); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// MarkRebuildAt records pos as the feed position and marks a rebuild with
// reason from pos for tables (none: every table), replacing any mark, in
// one short write transaction: the stream resumes after pos once the
// rebuild has run. A MongoDB feed calls it for a dropped or renamed
// collection, whose event is pos.
func (c *Side) MarkRebuildAt(ctx context.Context, pos, reason string, tables []string) error {
	data, err := json.Marshal(Mark{Reason: reason, From: pos, Tables: tables})
	if err != nil {
		return err
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := tx.SetFeedPosition(ctx, pos); err != nil {
		return err
	}
	if err := tx.Set(ctx, changes.DocRebuild, data); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// configHash reads the per-table configuration hashes stored in
// DocConfigHash. found is false when none is stored; the old single-hash
// form is found with no table hashes, which makes every table count as
// changed.
func (c *Side) configHash(ctx context.Context) (hashes map[string]string, found bool, err error) {
	tx, err := c.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx)
	data, found, err := tx.Get(ctx, changes.DocConfigHash)
	if err != nil || !found {
		return nil, false, err
	}
	hashes, err = changes.DecodeConfigHash(data)
	return hashes, err == nil, err
}

// markRebuild sets the rebuild mark with reason, from the feed position
// from, for tables (empty: all), replacing any mark and its progress.
func (c *Side) markRebuild(ctx context.Context, reason, from string, tables []string) error {
	data, err := json.Marshal(Mark{Reason: reason, From: from, Tables: tables})
	if err != nil {
		return err
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := tx.Set(ctx, changes.DocRebuild, data); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// storeConfigHash records the configuration's per-table hashes in
// DocConfigHash. The feed stores them at the start of a session only when
// none are stored; otherwise the rebuild stores them when it ends, so
// stored hashes always describe the entries.
func (c *Side) storeConfigHash(ctx context.Context, hashes map[string]string) error {
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	data, err := changes.EncodeConfigHash(hashes)
	if err != nil {
		return err
	}
	if err := tx.Set(ctx, changes.DocConfigHash, data); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// CatchUpApplied moves applied_through to the position counter when it
// lags. It is called after a source transaction applied with nothing to
// write. Every position up to the counter then belongs to a transaction
// applied in full: this feeder is the only writer, and it has just
// finished the transaction that may have committed batches without its
// final write (a crash between the two leaves exactly that, and the
// replay finds nothing left to write).
func (c *Side) CatchUpApplied(ctx context.Context) error {
	pos, err := c.store.Position(ctx)
	if err != nil {
		return err
	}
	applied, err := c.store.AppliedThrough(ctx)
	if err != nil || applied >= pos {
		return err
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := tx.SetAppliedThrough(ctx, pos); err != nil {
		return err
	}
	c.log.Info("applied_through caught up with positions a replayed transaction committed earlier", "from", applied, "to", pos)
	return tx.Commit(ctx)
}
