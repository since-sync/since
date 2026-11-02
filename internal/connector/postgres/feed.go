package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/observe"
)

// Feed consumes logical replication into since_changes. It owns one
// replication slot, writes each transaction through the applier together
// with the LSN reached, and acknowledges that LSN to Postgres only after
// since_changes has committed it, so a restart resumes exactly.
type Feed struct {
	cat    *Catalog
	cfg    *config.Config
	db     *config.Database
	reader *Reader
	log    *slog.Logger
	// MinBackoff and MaxBackoff bound the reconnect delay. Defaults 1s and
	// feed.maxBackoffSeconds (30s).
	MinBackoff, MaxBackoff time.Duration
	// dial opens the replication connection (pgconn.Connect), and after
	// waits out a backoff (time.After); tests replace them.
	dial  func(ctx context.Context, dsn string) (*pgconn.PgConn, error)
	after func(d time.Duration) <-chan time.Time
	// StatusInterval is how often a standby status is sent unprompted.
	// Default 10s.
	StatusInterval time.Duration
	// Observe receives feed state and events that affect every device.
	// Optional.
	Observe *observe.Observer
	// DownAlert is how long the feed must be disconnected before it is
	// reported as down. Default 2 minutes; short blips are normal.
	DownAlert time.Duration
	// progressed is when the feed last applied a transaction or advanced
	// its position; Run uses it to tell a recovery from a failure loop.
	progressed time.Time

	// side and applier write since_changes, set by WriteChanges. The feed
	// cannot run without them.
	side    *changeSide
	applier *apply.Applier
	// progress is how far behind the source the feed is, for the gauges.
	progress *progress
	// ownEnd is the server's WAL insert position read right after the feed
	// last recorded its position on a keepalive: WAL up to it past that
	// position is the feed's own write (or precedes it) and carries
	// nothing the feed must apply, so it does not call for another write.
	ownEnd pglogrepl.LSN
	// rebuildLogged keeps the rebuild-needed event to one per start.
	rebuildLogged bool
}

// WriteChanges gives the feed the store it writes since_changes through:
// Run takes the writer lease as owner (this instance's id) once and holds
// it across reconnects, every source transaction goes through the
// applier, and a position is acknowledged to Postgres only after
// since_changes has committed it.
func (f *Feed) WriteChanges(store changes.Store, owner string) {
	c := f.cfg.Changes
	f.side = &changeSide{store: store, owner: owner, lease: c.Lease(), renew: c.LeaseRenew(), txLimit: c.Transaction(), log: f.log}
	f.applier = apply.New(f.cfg, f.cat.tables, apply.Options{
		BatchRows:   c.BatchRows,
		ExtendEvery: c.Lease() / 2,
		WaitVisible: f.waitVisible,
		KeyText:     asText,
		Log:         f.log,
	})
}

// waitVisible is the applier's visibility hook: it waits until the
// source transaction can be seen by the sessions pulls run in.
func (f *Feed) waitVisible(ctx context.Context, t apply.Txn) error {
	if t.XID == "" {
		// A synthetic transaction (a rebuild batch): what it writes was
		// read from committed rows, so there is nothing to wait for.
		return nil
	}
	xid, err := strconv.ParseUint(t.XID, 10, 32)
	if err != nil {
		return fmt.Errorf("visibility wait: transaction id %q: %w", t.XID, err)
	}
	return f.side.waitVisible(ctx, f.cat.db, uint32(xid))
}

// NewFeed builds a Feed over an open catalog and reader.
func NewFeed(cat *Catalog, cfg *config.Config, db *config.Database, reader *Reader, log *slog.Logger) *Feed {
	if log == nil {
		log = slog.Default()
	}
	return &Feed{cat: cat, cfg: cfg, db: db, reader: reader, log: log, progress: newProgress(),
		MinBackoff: time.Second, MaxBackoff: maxBackoff(cfg), StatusInterval: 10 * time.Second, DownAlert: 2 * time.Minute}
}

// maxBackoff is the longest reconnect delay feed.maxBackoffSeconds allows.
func maxBackoff(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.Feed.MaxBackoffSeconds > 0 {
		return time.Duration(cfg.Feed.MaxBackoffSeconds) * time.Second
	}
	return time.Duration(config.DefaultMaxBackoffSeconds) * time.Second
}

// critical reports an event that affects every device through the
// observer when there is one, and to the feed's log otherwise.
func critical(o *observe.Observer, log *slog.Logger, kind observe.Kind, msg string, attrs ...any) {
	if o != nil {
		o.Critical(kind, msg, attrs...)
		return
	}
	log.Error(msg, attrs...)
}

// fatalError wraps a condition the feed must not retry: a slot or publication problem on the first connection.
type fatalError struct{ err error }

func (e *fatalError) Error() string { return e.err.Error() }
func (e *fatalError) Unwrap() error { return e.err }

// setupError marks slot and publication problems; fatal on the first
// connection, retried afterwards.
type setupError struct{ err error }

func (e *setupError) Error() string { return e.err.Error() }
func (e *setupError) Unwrap() error { return e.err }

// Run streams until ctx ends. It returns nil on cancellation, and an error
// only for conditions that cannot be retried. Connection loss reconnects
// with backoff; the HTTP server keeps serving from since_changes meanwhile.
//
// Run holds the writer lease for the life of the process: it acquires it
// before the first session (a standby waits there), renews it on its own
// connection throughout, keeps it across reconnects, and releases it on
// exit. Only a lost lease (or a counter that went back) makes the next
// session acquire it again, which starts a new generation.
func (f *Feed) Run(ctx context.Context) error {
	if f.side == nil {
		return &fatalError{errors.New("the feed has no since_changes store to write; call WriteChanges first")}
	}
	first := true
	backoff := f.MinBackoff
	var downSince time.Time
	alerted := false
	go f.watchSlot(ctx, 30*time.Second)
	if f.cat != nil {
		if err := checkPrimary(ctx, f.cat.db); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return &fatalError{err}
		}
	}
	go f.side.keep(ctx)
	defer f.side.release()
	for {
		began := time.Now()
		err := f.side.hold(ctx)
		streamed := false
		if err == nil {
			streamed, err = f.session(ctx)
		}
		f.Observe.FeedState(false)
		f.progress.down()
		if ctx.Err() != nil {
			return nil
		}
		f.Observe.ChangesSessionFailed()
		if errors.Is(err, changes.ErrLeaseLost) || errors.Is(err, changes.ErrRestored) {
			f.side.lost()
		}
		// Only a session that moved the feed forward (applied a
		// transaction or advanced its position) ends an outage. One that
		// starts streaming and then fails on the same transaction every
		// time, a revoked grant say, is still down: the alert must fire
		// and the backoff must grow.
		progressed := f.progressed.After(began)
		if progressed || downSince.IsZero() {
			downSince, alerted = time.Now(), false
		}
		if !alerted && time.Since(downSince) >= f.DownAlert {
			f.Observe.Critical(observe.FeedDown, "the change feed has been disconnected for "+time.Since(downSince).Round(time.Second).String(),
				"slot", f.cfg.Feed.Slot, "last error", fmt.Sprint(redact(err)))
			alerted = true
		}
		var fatal *fatalError
		var setup *setupError
		if errors.As(err, &fatal) || (first && errors.As(err, &setup)) {
			return err
		}
		// A session that started replication ran far enough to matter, so
		// the outage it is reconnecting from is a fresh one: start the next
		// reconnect at MinBackoff instead of carrying forward a delay grown
		// during an earlier, unrelated run of failures. A session that did
		// not (it failed while connecting or setting up) does not reset the
		// delay, however long it took to fail. A server that is starting up
		// or in recovery is retried at MinBackoff without growing: it will
		// accept connections as soon as it is ready.
		backoff = nextBackoff(streamed, serverStarting(err), backoff, f.MinBackoff, f.MaxBackoff)
		f.log.Error("feed disconnected; reconnecting", "err", redact(err), "in", observe.Seconds(backoff))
		select {
		case <-ctx.Done():
			return nil
		case <-f.wait(backoff):
		}
		first = false
	}
}

// wait is the timer of a backoff.
func (f *Feed) wait(d time.Duration) <-chan time.Time {
	if f.after != nil {
		return f.after(d)
	}
	return time.After(d)
}

// serverStarting reports whether err says the server is starting up or in
// recovery (SQLSTATE 57P03, cannot_connect_now): a state that ends by
// itself, unlike a refused password or a missing permission.
func serverStarting(err error) bool {
	var db *dbError
	if errors.As(err, &db) {
		return db.code == "57P03"
	}
	var pge *pgconn.PgError
	return errors.As(err, &pge) && pge.Code == "57P03"
}

// nextBackoff is the reconnect backoff policy: reset to min after a
// session that streamed, stay at min while the server is starting up,
// otherwise double the current delay, capped at max (authentication and
// permission errors included). It takes no state beyond its arguments, so
// it is tested without a database.
func nextBackoff(streamed, starting bool, current, min, max time.Duration) time.Duration {
	if streamed || starting {
		return min
	}
	d := current * 2
	if d > max {
		d = max
	}
	return d
}

// session connects once and streams until it fails or ctx ends. streamed
// is true once replication has started and the start position is
// persisted; the caller uses it to decide whether a failure resets the
// reconnect backoff.
func (f *Feed) session(ctx context.Context) (streamed bool, err error) {
	// Run holds the lease before a session starts: a standby waits there,
	// before it opens a replication connection, and never decodes what it
	// may not write. A renewal that finds the lease lost ends this session.
	sctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	f.side.attach(stop)
	defer f.side.attach(nil)
	defer func() {
		if cause := context.Cause(sctx); errors.Is(cause, changes.ErrLeaseLost) {
			err = cause
		}
	}()
	ctx = sctx

	dial := f.dial
	if dial == nil {
		dial = pgconn.Connect
	}
	conn, err := dial(ctx, replicationDSN(f.db))
	if err != nil {
		return false, redact(err)
	}
	// startReplication may replace the connection when it takes a busy
	// slot over; whichever is current is closed.
	defer func() { conn.Close(context.Background()) }()
	// pgoutput prints every value under this walsender's session
	// settings, which DSN sets in options; a feed that hashed text printed
	// any other way would give rows versions the readers never compute.
	if err := checkConnSession(ctx, conn); err != nil {
		return false, &setupError{err}
	}

	// fPos is how far since_changes holds the stream: the stream resumes
	// from there, and a position is acknowledged once since_changes holds
	// it.
	slotStart, err := f.slotPosition(ctx, conn)
	if err != nil {
		return false, err
	}
	fPos, reason, err := f.changesStart(ctx, slotStart)
	if err != nil {
		return false, sideErr(err)
	}
	// The slot exists, so every change committed after its start is
	// replayed once streaming begins; the rebuild runs first, under the
	// lease, and the overlap writes nothing for rows it left equal.
	if reason != "" {
		if _, err := f.runRebuild(ctx, reason); err != nil {
			return false, sideErr(fmt.Errorf("since_changes rebuild: %w", err))
		}
	}
	start := fPos

	slot, pub := f.cfg.Feed.Slot, f.cfg.Feed.Publication
	conn, err = f.startReplication(ctx, conn, slot, start, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", "publication_names " + pq.QuoteLiteral(pub)},
	})
	if err != nil {
		if slotInUse(err) {
			// Retried by Run with its backoff: the holder goes away, or
			// is taken over (startReplication) once the lease is held.
			return false, fmt.Errorf("start replication on slot %q: it is held by another session: %w", slot, redact(err))
		}
		return false, &setupError{fmt.Errorf("start replication on slot %q: %w", slot, redact(err))}
	}
	// Replication has started: this session reached streaming, whatever
	// happens to it from here on.
	streamed = true
	f.log.Info("feed streaming", "slot", slot, "publication", pub, "from", start.String())
	f.Observe.FeedState(true)
	// Housekeeping runs for as long as this session holds the lease.
	defer f.startHousekeeping(ctx)()

	m := newDecoder(f.cfg, f.cat.schema, f.cat.tables, f.reader.liveColumns, f.Observe, f.log)
	acked := start
	ack := func(reply bool) error {
		return pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
			WALWritePosition: acked, WALFlushPosition: acked, WALApplyPosition: acked, ReplyRequested: reply})
	}
	// advanced moves acked to what since_changes holds.
	advanced := func() bool {
		if a := fPos; a > acked {
			acked = a
			f.progressed = time.Now()
			return true
		}
		return false
	}
	nextStatus := time.Now().Add(f.StatusInterval)
	// keptAt is when a keepalive last moved since_changes' feed position.
	// That write makes WAL of its own, which the next keepalive reports,
	// so it is rate limited to once per status interval.
	var keptAt time.Time
	for {
		if !time.Now().Before(nextStatus) {
			if err := ack(false); err != nil {
				return streamed, err
			}
			nextStatus = time.Now().Add(f.StatusInterval)
		}
		rctx, cancel := context.WithDeadline(ctx, nextStatus)
		raw, err := conn.ReceiveMessage(rctx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) && ctx.Err() == nil {
				continue
			}
			return streamed, err
		}
		switch msg := raw.(type) {
		case *pgproto3.ErrorResponse:
			return streamed, fmt.Errorf("replication error %s: %s", msg.Code, msg.Message)
		case *pgproto3.CopyData:
			if len(msg.Data) == 0 {
				continue
			}
			switch msg.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				pk, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
				if err != nil {
					return streamed, err
				}
				pos, act := m.keepalive(pk.ServerWALEnd)
				if act == actAdvance && pos > acked {
					// Nothing is in flight: everything up to the WAL end is
					// applied, so since_changes records the WAL end (unless
					// all that lies past its position is its own last
					// write) and the slot is confirmed there at once, so it
					// retains no WAL for nothing.
					if pos > fPos && pos > f.ownEnd && time.Since(keptAt) >= f.StatusInterval {
						if err := f.side.setFeedPosition(ctx, pos, ""); err != nil {
							return streamed, sideErr(err)
						}
						fPos, keptAt = pos, time.Now()
						f.ownEnd = walInsertPosition(ctx, f.cat.db)
					}
					if advanced() && !pk.ReplyRequested {
						if err := ack(false); err != nil {
							return streamed, err
						}
					}
				}
				f.progress.keepalive(act == actAdvance)
				if pk.ReplyRequested {
					if err := ack(false); err != nil {
						return streamed, err
					}
				}
			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
				if err != nil {
					return streamed, err
				}
				lm, err := pglogrepl.Parse(xld.WALData)
				if err != nil {
					return streamed, fmt.Errorf("pgoutput: %w", err)
				}
				if b, ok := lm.(*pglogrepl.BeginMessage); ok {
					f.progress.began(b.CommitTime)
				}
				txn, pos, act := m.handle(lm)
				if act != actCommit {
					continue
				}
				// Applying a large transaction can take minutes, and the loop
				// reads nothing meanwhile; without a status Postgres ends the
				// walsender after wal_sender_timeout. A status goes out every
				// interval while it runs, reporting acked, which stays where
				// it is until the transaction is committed: the one in
				// progress is never reported flushed.
				held := acked
				err = whileApplying(f.StatusInterval, func() error {
					return pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
						WALWritePosition: held, WALFlushPosition: held, WALApplyPosition: held})
				}, func() error { return f.commit(ctx, txn, pos, &fPos) })
				if err != nil {
					return streamed, err
				}
				nextStatus = time.Now().Add(f.StatusInterval)
				f.progress.applied()
				advanced()
				if err := ack(false); err != nil {
					return streamed, err
				}
			}
		}
	}
}

// whileApplying runs work on the calling goroutine and, while it runs,
// calls status every interval from a goroutine of its own. The session
// loop neither receives nor sends on the replication connection while
// work runs, so status is its only user then, and it has stopped before
// whileApplying returns: the connection is never used from two goroutines
// at once. Postgres counts any status toward wal_sender_timeout, so the
// keepalives it asks a reply to meanwhile need no answer of their own;
// they wait in the stream and are answered once the loop reads again.
//
// A status that fails ends the sending (the connection is gone) and is
// returned once work has finished, unless work itself failed.
func whileApplying(interval time.Duration, status func() error, work func() error) error {
	if interval <= 0 {
		return work()
	}
	stop := make(chan struct{})
	sent := make(chan error, 1)
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				sent <- nil
				return
			case <-t.C:
				if err := status(); err != nil {
					sent <- err
					return
				}
			}
		}
	}()
	err := work()
	close(stop)
	serr := <-sent
	if err != nil {
		return err
	}
	return serr
}

// commit writes one committed source transaction to since_changes through
// the applier. A transaction at or before since_changes' position is a
// replay after a restart and is skipped.
func (f *Feed) commit(ctx context.Context, txn apply.Txn, pos pglogrepl.LSN, fPos *pglogrepl.LSN) error {
	if pos <= *fPos {
		return nil
	}
	txn.FeedPosition = pos.String()
	began := time.Now()
	first, _, err := f.applier.Apply(ctx, f.side, txn)
	if err != nil {
		if took := time.Since(began); took >= f.side.lease && ctx.Err() == nil {
			// The replay plans and writes the same transaction again
			// and takes as long: say which one, so an operator can
			// tell a feed stuck on it from a passing failure.
			f.log.Error("a source transaction failed to apply after running longer than the writer lease; if it fails the same way again the feed is stuck on it",
				"lsn", pos.String(), "rows", len(txn.Changes), "elapsed", observe.Seconds(took), "lease", observe.Seconds(f.side.lease), "err", redact(err))
		}
		return sideErr(fmt.Errorf("since_changes: %w", err))
	}
	if first == 0 {
		// Nothing to write: possibly the replay of a transaction
		// whose batches all committed before its final write failed.
		// Their positions still wait for applied_through.
		if err := f.side.catchUpApplied(ctx); err != nil {
			return sideErr(fmt.Errorf("since_changes: %w", err))
		}
	}
	*fPos = pos
	return nil
}

// sideErr classifies a since_changes failure for Run: a missing table is
// a setup problem (fatal on the first connection), anything else ends the
// session and is retried, including a lost lease, which the next session
// acquires again.
func sideErr(err error) error {
	if errors.Is(err, changes.ErrNotSetUp) {
		return &setupError{err}
	}
	return err
}

// changesStart decides where since_changes resumes, and whether it must
// be rebuilt before streaming. It resumes at its own recorded feed
// position, unless the slot is past it (the slot was lost and created
// again, or something else acknowledged beyond it) or there is none (the
// feed never wrote since_changes). Then changes are missing from it: it
// resumes at the slot, marked as needing a rebuild. Cursors stay valid,
// and the rebuild writes only what differs.
//
// A configuration hash that differs from the stored one marks a rebuild
// too (config-changed), unless one is marked already: that rebuild
// compares every row under the new configuration anyway, and progress it
// made under the old one does not count. reason is the rebuild to run,
// "" for none.
func (f *Feed) changesStart(ctx context.Context, slot pglogrepl.LSN) (start pglogrepl.LSN, reason string, err error) {
	hashes := f.cfg.Hash(f.cat.tables)
	stored, haveStored, err := f.side.configHash(ctx)
	if err != nil {
		return 0, "", err
	}
	lsn, ok, mark, err := f.side.feedPosition(ctx)
	if err != nil {
		return 0, "", err
	}
	start = lsn
	var why string
	switch {
	case ok && lsn >= slot:
		if mark != nil {
			f.rebuildNeeded(mark.Reason, mark.From, mark.Reason != neverFedReason && !strings.HasPrefix(mark.Reason, slotAheadReason))
		}
	case !ok:
		why = neverFedReason
	default:
		why = fmt.Sprintf("%s (slot %s, recorded feed position %s)", slotAheadReason, slot, lsn)
	}
	if why != "" {
		if err := f.side.setFeedPosition(ctx, slot, why); err != nil {
			return 0, "", err
		}
		f.rebuildNeeded(why, slot.String(), ok && !strings.HasPrefix(why, slotAheadReason))
		mark, start = &rebuildMark{Reason: why, From: slot.String()}, slot
	}
	// With changes.removedTables set to delete, live entries of a table
	// that is no longer configured are marked deleted by a rebuild, however
	// the table came to be unconfigured: the hashes only know of tables
	// removed since they were stored (a table removed while the setting was
	// keep has none), so the entries themselves are asked.
	gone, err := f.liveUnconfigured(ctx)
	if err != nil {
		return 0, "", err
	}
	var changed, removed []string
	if !haveStored {
		// Nothing stored yet: the first start, or entries written before
		// the hashes were kept. Nothing to compare with.
		if err := f.side.storeConfigHash(ctx, hashes); err != nil {
			return 0, "", err
		}
		if len(gone) == 0 {
			return start, rebuildReason(mark), nil
		}
	} else {
		// A stored old-form hash has no table hashes: every table changed.
		changed, removed = config.ChangedTables(stored, hashes)
	}
	removed = mergeTables(removed, gone, false)
	if len(changed) == 0 && len(removed) == 0 {
		return start, rebuildReason(mark), nil
	}
	allTables := haveStored && stored == nil
	var tables []string
	if !allTables {
		tables = append(slices.Clone(changed), removed...)
	}
	switch {
	case mark == nil:
		f.log.Warn("the synced-column or scope configuration changed since since_changes was last written; rebuilding the tables it touched before the feed resumes",
			"tables", tablesText(tables), "added or changed tables", changed, "removed tables", removed, "removed tables with live entries", gone)
		if err := f.side.markRebuild(ctx, changes.RebuildConfigChanged, start.String(), tables); err != nil {
			return 0, "", err
		}
		mark = &rebuildMark{Reason: changes.RebuildConfigChanged, From: start.String(), Tables: tables}
	case len(mark.Tables) == 0:
		f.log.Info("the synced-column or scope configuration changed too; the pending rebuild covers it", "tables", tablesText(tables))
	default:
		// The pending rebuild is partial: it grows to cover these tables
		// too, and progress made before does not count.
		union := mergeTables(mark.Tables, tables, allTables)
		if !slices.Equal(union, mark.Tables) {
			f.log.Info("the configuration changed again; the pending rebuild now covers more tables", "tables", tablesText(union))
			if err := f.side.markRebuild(ctx, mark.Reason, mark.From, union); err != nil {
				return 0, "", err
			}
			mark = &rebuildMark{Reason: mark.Reason, From: mark.From, Tables: union}
		}
	}
	return start, rebuildReason(mark), nil
}

// liveUnconfigured lists, sorted, the tables that are not configured and
// still have live entries, when changes.removedTables is delete (a rebuild
// is the only thing that marks them deleted). With keep it is empty.
func (f *Feed) liveUnconfigured(ctx context.Context) ([]string, error) {
	if f.cfg.Changes.RemovedTables != config.RemovedTablesDelete {
		return nil, nil
	}
	rtx, err := f.side.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer rtx.Rollback(context.WithoutCancel(ctx))
	live, err := rtx.LiveTables(ctx, f.cfg.TableNames())
	if err != nil {
		return nil, err
	}
	var out []string
	for _, t := range live {
		if t.Live > 0 {
			out = append(out, t.Table)
		}
	}
	slices.Sort(out)
	return out, nil
}

// tablesText names tables for a log line; no tables means all of them.
func tablesText(tables []string) any {
	if len(tables) == 0 {
		return "all"
	}
	return tables
}

// mergeTables is the sorted union of two table lists; all (or an empty
// add that means all) gives nil, which stands for every table.
func mergeTables(have, add []string, all bool) []string {
	if all {
		return nil
	}
	out := slices.Clone(have)
	for _, t := range add {
		if !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	slices.Sort(out)
	return out
}

// RebuildNeededMessage is what the rebuild-needed event says: what will
// happen and what the operator does about it.
const RebuildNeededMessage = "since_changes needs a rebuild: it is rebuilt now, before the feed resumes, and devices keep their cursors. " +
	"Nothing needs doing; if it is interrupted, the next start (or `since rebuild`) finishes it"

// slotAheadReason starts the rebuild mark of a start whose replication
// slot is ahead of the feed position since_changes recorded. Nothing can
// tell a restore from a lost tail without scanning, and a lost tail is
// not expected unless the database was restored or edited by hand, so
// the event is a warning either way; the rebuild checks every row.
const slotAheadReason = "replication slot ahead of recorded feed position, possibly a restore; starting a new generation and rebuilding from tables"

// neverFedReason is the rebuild mark of a first-ever start.
const neverFedReason = changes.RebuildNeverFed

// rebuildNeeded reports, once per start, that the rebuild mark is set.
// Sessions (reconnects) find the same mark and say nothing more. A lost
// position is critical (devices are missing changes until the rebuild);
// a first-ever start is expected and only logged.
func (f *Feed) rebuildNeeded(why, from string, lost bool) {
	if f.rebuildLogged {
		return
	}
	f.rebuildLogged = true
	attrs := []any{"event", string(observe.RebuildNeeded), "why", why, "from", from, "slot", f.cfg.Feed.Slot}
	if !lost {
		f.log.Warn(RebuildNeededMessage, attrs...)
		return
	}
	critical(f.Observe, f.log, observe.RebuildNeeded, RebuildNeededMessage, attrs[2:]...)
}

// checkPrimary refuses a database in recovery: the plan's reads, the
// visibility wait and the writes all run on the catalog's pool, and they
// must see what the writer committed, on the primary.
func checkPrimary(ctx context.Context, db *sql.DB) error {
	var standby bool
	if err := db.QueryRowContext(ctx, `SELECT pg_is_in_recovery()`).Scan(&standby); err != nil {
		return fmt.Errorf("check that the database is the primary: %w", redact(err))
	}
	if standby {
		return errors.New("the database is a standby (pg_is_in_recovery() is true); since_changes is planned and written on the primary, so point the connection at the primary")
	}
	return nil
}

// walInsertPosition is the server's current WAL insert position, or 0
// when it cannot be read (then the next keepalive simply writes again).
func walInsertPosition(ctx context.Context, db *sql.DB) pglogrepl.LSN {
	var text string
	if err := db.QueryRowContext(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&text); err != nil {
		return 0
	}
	lsn, err := pglogrepl.ParseLSN(text)
	if err != nil {
		return 0
	}
	return lsn
}

// slotPosition makes sure the replication slot is usable and returns where
// it starts: its confirmed position, or the consistent point of the slot it
// created. A slot that was dropped or invalidated is created again; the
// changes it missed are since_changes' to find out (changesStart compares
// this position with its own and marks a rebuild), and no cursor is
// affected.
func (f *Feed) slotPosition(ctx context.Context, conn *pgconn.PgConn) (pglogrepl.LSN, error) {
	slot := f.cfg.Feed.Slot
	slotLSN, haveSlot, lost, err := slotState(ctx, conn, slot)
	if err != nil {
		return 0, err
	}
	if lost {
		// Postgres invalidated the slot (it held more WAL than
		// max_slot_wal_keep_size allows): it can never stream again. Drop
		// it and start over as if it had been dropped.
		if err := pglogrepl.DropReplicationSlot(ctx, conn, slot, pglogrepl.DropReplicationSlotOptions{}); err != nil {
			return 0, &setupError{fmt.Errorf("drop invalidated replication slot %q: %w", slot, redact(err))}
		}
		f.log.Warn("dropped invalidated replication slot", "slot", slot)
		haveSlot = false
	}
	if haveSlot {
		return slotLSN, nil
	}
	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{Mode: pglogrepl.LogicalReplication})
	if err != nil {
		return 0, &setupError{fmt.Errorf("create replication slot %q: %w", slot, redact(err))}
	}
	lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint)
	if err != nil {
		return 0, err
	}
	f.log.Info("created replication slot", "slot", slot, "at", res.ConsistentPoint)
	return lsn, nil
}

// slotState reads the slot's confirmed flush LSN over the replication
// connection, which accepts simple queries, and whether Postgres has
// invalidated it (wal_status lost).
func slotState(ctx context.Context, conn *pgconn.PgConn, slot string) (lsn pglogrepl.LSN, have, lost bool, err error) {
	results, err := conn.Exec(ctx, "SELECT confirmed_flush_lsn, wal_status FROM pg_replication_slots WHERE slot_name = "+pq.QuoteLiteral(slot)).ReadAll()
	if err != nil {
		return 0, false, false, redact(err)
	}
	if len(results) == 0 || len(results[0].Rows) == 0 {
		return 0, false, false, nil
	}
	row := results[0].Rows[0]
	if string(row[1]) == "lost" {
		return 0, true, true, nil
	}
	lsn, err = pglogrepl.ParseLSN(string(row[0]))
	if err != nil {
		return 0, false, false, err
	}
	return lsn, true, false, nil
}

// watchSlot reports, every interval until ctx ends, how much WAL the slot
// holds back on the database server. A feed that is down or slow makes
// Postgres keep WAL for it; left alone that fills the database's disk or,
// with max_slot_wal_keep_size set, gets the slot invalidated.
func (f *Feed) watchSlot(ctx context.Context, every time.Duration) {
	if f.cat == nil {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	warned := ""
	for {
		var retained sql.NullInt64
		var status sql.NullString
		err := f.cat.db.QueryRowContext(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, wal_status
		    FROM pg_replication_slots WHERE slot_name = $1`, f.cfg.Feed.Slot).Scan(&retained, &status)
		if err == nil {
			f.Observe.SlotRetained(float64(retained.Int64))
			if s := status.String; (s == "unreserved" || s == "lost") && s != warned {
				warned = s
				critical(f.Observe, f.log, observe.SlotAtRisk, "the replication slot is "+s+": it holds more WAL than max_slot_wal_keep_size allows", "slot", f.cfg.Feed.Slot, "retained bytes", retained.Int64)
			} else if s != "unreserved" && s != "lost" {
				warned = ""
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
