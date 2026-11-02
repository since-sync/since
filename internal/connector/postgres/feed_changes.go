package postgres

// This file is the since_changes side of the feed: the writer lease, held
// once per process and renewed for its life, the read and write
// transactions the applier runs in, the wait for a source transaction to
// become visible, where the feed resumes from as since_changes records it,
// and how far behind the source the feed is (docs/design/since-changes.md,
// sections 5 and 7). The feeder never consults a local journal while
// applying (section 8a).

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/observe"
)

// changeSide holds what a feed needs to write since_changes: the store,
// the instance id it holds the lease as, and the timing from the config.
type changeSide struct {
	store changes.Store
	owner string
	// lease is the lease length; renew how often it is renewed outside a
	// write transaction; txLimit the longest a Since transaction may run
	// (also the bound on the visibility wait).
	lease, renew, txLimit time.Duration
	log                   *slog.Logger

	// open counts the write transactions in progress. The renewal skips
	// while it is above zero: Renew would queue behind the transaction's
	// lock on the lease row, and the transaction extends the lease itself.
	open atomic.Int32
	// waitLogged and slowLogged keep the visibility and duration warnings
	// to one each per session.
	waitLogged, slowLogged bool

	// mu guards held and session. held is true from an acquisition until
	// the lease is found lost; session ends the feed session in progress.
	mu      sync.Mutex
	held    bool
	session context.CancelCauseFunc
	// lastPurge is when a purge pass last began in this process, so a
	// session that reconnects does not purge again before the interval.
	lastPurge time.Time
}

// lastPurged is when a purge pass last began; zero when none has.
func (c *changeSide) lastPurged() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastPurge
}

// purged records that a purge pass begins at t.
func (c *changeSide) purged(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastPurge = t
}

// hold makes sure this process holds the lease, acquiring it only when it
// does not: a session that reconnects (to the same database, or to
// another node of it after a failover) keeps the lease it held, so the
// generations mean what design section 7 says, a change of writer. The
// fence needs nothing more: every write transaction checks owner and
// expiry against the lease row the database holds.
func (c *changeSide) hold(ctx context.Context) error {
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
		c.lost()
	}
	if _, err := c.acquire(ctx); err != nil {
		return err
	}
	c.mu.Lock()
	c.held = true
	c.mu.Unlock()
	return nil
}

// lost records that the lease is no longer held (a renewal or a fenced
// write found it gone, or the counter went back): the next session
// acquires it again, which starts a new generation.
func (c *changeSide) lost() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held = false
}

// holding reports whether the lease is held.
func (c *changeSide) holding() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.held
}

// attach names the session the renewal ends when it finds the lease lost;
// nil detaches it.
func (c *changeSide) attach(stop context.CancelCauseFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.session = stop
}

// acquire waits until owner holds the lease. Another live holder is not
// an error: a standby instance waits here, retrying every renewal period,
// and says so once.
func (c *changeSide) acquire(ctx context.Context) (changes.Lease, error) {
	logged := false
	for {
		lease, ok, err := c.store.Acquire(ctx, c.owner, c.lease)
		if err != nil {
			if errors.Is(err, changes.ErrNotSetUp) {
				return changes.Lease{}, &setupError{err}
			}
			return changes.Lease{}, fmt.Errorf("acquire the writer lease: %w", err)
		}
		if ok {
			c.log.Info("writer lease acquired", "owner", lease.Owner, "generation", lease.Generation, "generation id", lease.GenerationID)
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

// keep renews the lease every renewal period until ctx ends (the life of
// the process), while it is held and no write transaction is open; reads,
// the plan's included, never pause it. Each renewal runs on the store's
// own lease connection with a timeout of one renewal period, so a slow
// one never overlaps the next. A renewal that finds the lease gone ends
// the session in progress with changes.ErrLeaseLost as the cause, and
// the next session acquires again. A renewal that fails for another
// reason is only logged: if the failure lasts, the lease runs out and the
// next write is fenced.
func (c *changeSide) keep(ctx context.Context) {
	t := time.NewTicker(c.renew)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if c.open.Load() > 0 || !c.holding() {
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, c.renew)
		ok, err := c.store.Renew(rctx, c.owner, c.lease)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				c.log.Warn("writer lease renewal failed", "err", redact(err))
			}
			continue
		}
		if !ok {
			c.log.Error("the writer lease was lost; the feed stops writing and acquires it again", "owner", c.owner)
			c.mu.Lock()
			c.held = false
			stop := c.session
			c.mu.Unlock()
			if stop != nil {
				stop(changes.ErrLeaseLost)
			}
		}
	}
}

// release gives the lease up when the process stops feeding, so another
// instance can take over without waiting for it to expire. Best effort: a
// lease not released expires by itself.
func (c *changeSide) release() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.store.Release(ctx, c.owner); err != nil {
		c.log.Warn("writer lease release failed; it expires by itself", "owner", c.owner, "err", redact(err))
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

// BeginRead opens the applier's plan transaction: a read on the pool,
// outside the fence, which the renewal does not wait for. The feed waits
// for a pool connection as long as it takes: the bound on BeginRead's wait
// is for pulls, which a device simply repeats.
func (c *changeSide) BeginRead(ctx context.Context) (changes.ReadTx, error) {
	if s, ok := c.store.(*Store); ok {
		return s.beginRead(ctx, 0)
	}
	return c.store.BeginRead(ctx)
}

// Begin opens a fenced write transaction, wrapped so the renewal knows it
// is open and so it extends the lease by itself once it has run for half
// the lease. With BeginRead it is the applier's Source.
func (c *changeSide) Begin(ctx context.Context) (changes.WriteTx, error) {
	c.open.Add(1)
	tx, err := c.store.Begin(ctx, c.owner)
	if err != nil {
		c.open.Add(-1)
		return nil, err
	}
	now := time.Now()
	return &sideTx{WriteTx: tx, side: c, began: now, extended: now}, nil
}

// sideTx is a write transaction as changeSide hands it out.
type sideTx struct {
	changes.WriteTx
	side            *changeSide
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

// rebuildMark is the data of changes.DocRebuild.
type rebuildMark struct {
	Reason string `json:"reason"`
	From   string `json:"from"`
	// Tables are the tables to rebuild; empty means all.
	Tables []string `json:"tables,omitempty"`
}

// feedPosition reads DocFeedPosition and any rebuild mark. ok is false
// when the feed has never written since_changes.
func (c *changeSide) feedPosition(ctx context.Context) (lsn pglogrepl.LSN, ok bool, mark *rebuildMark, err error) {
	tx, err := c.Begin(ctx)
	if err != nil {
		return 0, false, nil, err
	}
	defer tx.Rollback(ctx)
	if data, found, err := tx.Get(ctx, changes.DocRebuild); err != nil {
		return 0, false, nil, err
	} else if found {
		mark = &rebuildMark{}
		if err := json.Unmarshal(data, mark); err != nil {
			return 0, false, nil, fmt.Errorf("since_changes rebuild mark %s: %w", data, err)
		}
	}
	data, found, err := tx.Get(ctx, changes.DocFeedPosition)
	if err != nil || !found {
		return 0, false, mark, err
	}
	var st struct {
		LSN string `json:"lsn"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return 0, false, nil, fmt.Errorf("since_changes feed position %s: %w", data, err)
	}
	lsn, err = pglogrepl.ParseLSN(st.LSN)
	if err != nil {
		return 0, false, nil, fmt.Errorf("since_changes feed position %q: %w", st.LSN, err)
	}
	return lsn, true, mark, nil
}

// setFeedPosition records the feed position in a short write transaction
// of its own: a keepalive's advance, or the restart point after the slot
// was lost. A non-empty rebuild also marks since_changes as needing a
// rebuild from this position, in the same transaction.
func (c *changeSide) setFeedPosition(ctx context.Context, lsn pglogrepl.LSN, rebuild string) error {
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := tx.SetFeedPosition(ctx, lsn.String()); err != nil {
		return err
	}
	if rebuild != "" {
		data, err := json.Marshal(rebuildMark{Reason: rebuild, From: lsn.String()})
		if err != nil {
			return err
		}
		if err := tx.Set(ctx, changes.DocRebuild, data); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// visiblePoll is how often the visibility wait asks again.
const visiblePoll = 50 * time.Millisecond

// fullXID widens a 32-bit transaction id from the stream into the 64-bit
// xid8 pg_visible_in_snapshot takes, using the high half of xmax, the next
// transaction id of a current snapshot. The transaction is older than
// xmax, so a 32-bit id at or above xmax's low half belongs to the
// previous high half.
func fullXID(xid uint32, xmax uint64) uint64 {
	high := xmax >> 32
	if uint64(xid) >= xmax&0xffffffff && high > 0 {
		high--
	}
	return high<<32 | uint64(xid)
}

// waitVisible waits until the source transaction xid is visible to new
// snapshots on the read pool, so a pull that starts after applied_through
// moves can read the rows it covers. Logical decoding may deliver a
// commit before a synchronous standby has confirmed it, and until then
// other sessions do not see it. The wait is bounded by the transaction
// limit; past it the feed proceeds and says so once per session.
func (c *changeSide) waitVisible(ctx context.Context, db *sql.DB, xid uint32) error {
	var xmaxText string
	if err := db.QueryRowContext(ctx, `SELECT pg_snapshot_xmax(pg_current_snapshot())::text`).Scan(&xmaxText); err != nil {
		return fmt.Errorf("visibility wait: %w", redact(err))
	}
	xmax, err := strconv.ParseUint(xmaxText, 10, 64)
	if err != nil {
		return fmt.Errorf("visibility wait: xmax %q: %w", xmaxText, err)
	}
	full := strconv.FormatUint(fullXID(xid, xmax), 10)
	visible := func(ctx context.Context) (bool, error) {
		var ok bool
		err := db.QueryRowContext(ctx, `SELECT pg_visible_in_snapshot($1::text::xid8, pg_current_snapshot())`, full).Scan(&ok)
		return ok, redact(err)
	}
	waited, err := pollVisible(ctx, visible, visiblePoll, c.txLimit)
	if err != nil {
		return fmt.Errorf("visibility wait: %w", err)
	}
	if !waited && !c.waitLogged {
		c.waitLogged = true
		c.log.Warn("a committed source transaction stayed invisible past changes.transactionSeconds; a synchronous standby is holding commits. The feed goes on.", "xid", xid, "waited", observe.Seconds(c.txLimit))
	}
	return nil
}

// pollVisible asks visible every interval until it answers true (ok) or
// limit has passed (not ok, nil error). It is the loop of the visibility
// wait, apart from the database so it is tested without one.
func pollVisible(ctx context.Context, visible func(context.Context) (bool, error), every, limit time.Duration) (ok bool, err error) {
	deadline := time.Now().Add(limit)
	for {
		v, err := visible(ctx)
		if err != nil {
			return false, err
		}
		if v {
			return true, nil
		}
		if !time.Now().Before(deadline) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(every):
		}
	}
}

// configHash reads the per-table configuration hashes stored in
// DocConfigHash. found is false when none is stored; the old single-hash
// form is found with no table hashes, which makes every table count as
// changed.
func (c *changeSide) configHash(ctx context.Context) (hashes map[string]string, found bool, err error) {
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
func (c *changeSide) markRebuild(ctx context.Context, reason, from string, tables []string) error {
	data, err := json.Marshal(rebuildMark{Reason: reason, From: from, Tables: tables})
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
func (c *changeSide) storeConfigHash(ctx context.Context, hashes map[string]string) error {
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

// catchUpApplied moves applied_through to the position counter when it
// lags. It is called after a source transaction applied with nothing to
// write. Every position up to the counter then belongs to a transaction
// applied in full: this feeder is the only writer, and it has just
// finished the transaction that may have committed batches without its
// final write (a crash between the two leaves exactly that, and the
// replay finds nothing left to write).
func (c *changeSide) catchUpApplied(ctx context.Context) error {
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

// progress is how far the feed is behind the source, for the gauges. The
// feed loop writes it and scrapes read it, so it is locked. Everything is
// measured against the primary's WAL end as its keepalives report it.
type progress struct {
	mu sync.Mutex
	// caughtUp: at the last keepalive no transaction was in flight and
	// every one decoded before it was applied.
	caughtUp bool
	// keepaliveAt is when the last keepalive arrived; the start of the
	// feed until one has.
	keepaliveAt time.Time
	// pending is the commit time of the transaction decoded and not yet
	// applied, zero when there is none. pgoutput sends a transaction at
	// its commit, so there is at most one, and its BEGIN carries the
	// commit time.
	pending time.Time
	// appliedCommit and appliedAt are the commit time of the last applied
	// transaction and when it was applied.
	appliedCommit, appliedAt time.Time
	// rebuildFrom is when the running rebuild started, zero when none
	// runs.
	rebuildFrom time.Time
	// rebuildWritten counts the entries the rebuilds of this process
	// wrote.
	rebuildWritten int64
	// lastRebuild is what the last rebuild of this process did.
	lastRebuild rebuild.Result
}

// rebuildStarted records that a rebuild started at.
func (p *progress) rebuildStarted(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rebuildFrom = at
}

// rebuildEnded records that the running rebuild ended, finished or not,
// and what it did.
func (p *progress) rebuildEnded(res rebuild.Result) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rebuildFrom = time.Time{}
	p.lastRebuild = res
}

// rebuildWrote adds the entries a rebuild batch wrote.
func (p *progress) rebuildWrote(n int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rebuildWritten += n
}

func newProgress() *progress { return &progress{keepaliveAt: time.Now()} }

// began records a decoded BEGIN: the feed is behind until it is applied.
func (p *progress) began(commitAt time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.caughtUp = false
	p.pending = commitAt
}

// applied records that the pending transaction is applied.
func (p *progress) applied() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.pending.IsZero() {
		p.appliedCommit, p.appliedAt = p.pending, time.Now()
	}
	p.pending = time.Time{}
}

// keepalive records a keepalive; idle is true when nothing was in flight.
func (p *progress) keepalive(idle bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keepaliveAt = time.Now()
	p.caughtUp = idle && p.pending.IsZero()
}

// down records that the feed stopped streaming: it is no longer known to
// be caught up, and what was pending stays pending.
func (p *progress) down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.caughtUp = false
}

// CaughtUp reports whether the feed was caught up at the last keepalive
// from the primary: nothing in flight, everything decoded applied, and
// the slot confirmed up to the keepalive's WAL end, short only of WAL that
// carries nothing for the feed (Since's own feed-position write, other
// databases' traffic), which is confirmed within one status interval.
func (f *Feed) CaughtUp() bool {
	f.progress.mu.Lock()
	defer f.progress.mu.Unlock()
	return f.progress.caughtUp
}

// OldestUnapplied is the commit time of the oldest source transaction the
// feed has decoded and not yet applied, or the start of the rebuild while
// one runs. ok is false when there is none.
func (f *Feed) OldestUnapplied() (at time.Time, ok bool) {
	f.progress.mu.Lock()
	defer f.progress.mu.Unlock()
	if !f.progress.rebuildFrom.IsZero() {
		return f.progress.rebuildFrom, true
	}
	return f.progress.pending, !f.progress.pending.IsZero()
}

// LastKeepalive is when the last keepalive from the primary arrived (the
// start of the feed until one has).
func (f *Feed) LastKeepalive() time.Time {
	f.progress.mu.Lock()
	defer f.progress.mu.Unlock()
	return f.progress.keepaliveAt
}

// LastApplied is the commit time of the last applied source transaction
// and when it was applied (both zero before one is).
func (f *Feed) LastApplied() (commitAt, appliedAt time.Time) {
	f.progress.mu.Lock()
	defer f.progress.mu.Unlock()
	return f.progress.appliedCommit, f.progress.appliedAt
}
