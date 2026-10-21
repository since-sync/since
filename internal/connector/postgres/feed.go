package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/observe"
)

// connectorName keys the feed's position in the journal.
const connectorName = "postgres"

// Feed consumes logical replication into the journal. It owns one
// replication slot, appends each transaction's entries together with the
// LSN reached, and acknowledges that LSN to Postgres only after the
// journal has committed it, so a restart resumes exactly.
type Feed struct {
	cat    *Catalog
	cfg    *config.Config
	db     *config.Database
	reader *Reader
	store  journal.Store
	log    *slog.Logger
	// MinBackoff and MaxBackoff bound the reconnect delay. Defaults 1s, 30s.
	MinBackoff, MaxBackoff time.Duration
	// StatusInterval is how often a standby status is sent unprompted.
	// Default 10s.
	StatusInterval time.Duration
	// Observe receives feed state and events that affect every device.
	// Optional.
	Observe *observe.Observer
	// DownAlert is how long the feed must be disconnected before it is
	// reported as down. Default 2 minutes; short blips are normal.
	DownAlert time.Duration
	// progressed is when the feed last journaled a transaction or advanced
	// its position; Run uses it to tell a recovery from a failure loop.
	progressed time.Time
}

// NewFeed builds a Feed over an open catalog and reader.
func NewFeed(cat *Catalog, cfg *config.Config, db *config.Database, reader *Reader, store journal.Store, log *slog.Logger) *Feed {
	if log == nil {
		log = slog.Default()
	}
	return &Feed{cat: cat, cfg: cfg, db: db, reader: reader, store: store, log: log,
		MinBackoff: time.Second, MaxBackoff: 30 * time.Second, StatusInterval: 10 * time.Second, DownAlert: 2 * time.Minute}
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

// fatalError wraps a condition the feed must not retry: a journal write
// failure, or a slot or publication problem on the first connection.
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
// with backoff; the HTTP server keeps serving from the journal meanwhile.
func (f *Feed) Run(ctx context.Context) error {
	first := true
	backoff := f.MinBackoff
	var downSince time.Time
	alerted := false
	go f.watchSlot(ctx, 30*time.Second)
	for {
		began := time.Now()
		_, err := f.session(ctx)
		f.Observe.FeedState(false)
		if ctx.Err() != nil {
			return nil
		}
		// Only a session that moved the feed forward (journaled a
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
		// A session that made progress ran long enough to matter, so the
		// outage it is reconnecting from is a fresh one: start the next
		// reconnect at MinBackoff instead of carrying forward a delay grown
		// during an earlier, unrelated run of failures. A session that made
		// none (it failed while connecting, or on its first transaction)
		// does not reset the delay, however long it took to fail.
		backoff = nextBackoff(progressed, backoff, f.MinBackoff, f.MaxBackoff)
		f.log.Error("feed disconnected; reconnecting", "err", redact(err), "in", backoff)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		first = false
	}
}

// nextBackoff is the reconnect backoff policy: reset to min after a
// session that streamed, otherwise double the current delay, capped at
// max. It takes no state beyond its arguments, so it is tested without a
// database.
func nextBackoff(streamed bool, current, min, max time.Duration) time.Duration {
	if streamed {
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
	conn, err := pgconn.Connect(ctx, DSN(f.db)+"&replication=database")
	if err != nil {
		return false, redact(err)
	}
	defer conn.Close(context.Background())
	// pgoutput prints every value under this walsender's session
	// settings, which DSN sets in options; a feed that hashed text printed
	// any other way would give rows versions the readers never compute.
	if err := checkConnSession(ctx, conn); err != nil {
		return false, &setupError{err}
	}

	start, err := f.startPosition(ctx, conn)
	if err != nil {
		return false, err
	}
	slot, pub := f.cfg.Feed.Slot, f.cfg.Feed.Publication
	err = pglogrepl.StartReplication(ctx, conn, slot, start, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", "publication_names " + pq.QuoteLiteral(pub)},
	})
	if err != nil {
		return false, &setupError{fmt.Errorf("start replication on slot %q: %w", slot, redact(err))}
	}
	// Persist the start so a fresh journal records where it began and so
	// callers can tell the feed is live.
	if _, err := f.store.Append(ctx, nil, journal.Position{Connector: connectorName, Pos: start.String()}); err != nil {
		return false, &fatalError{fmt.Errorf("journal: %w", err)}
	}
	// Replication has started and the start position is durable: this
	// session reached streaming, whatever happens to it from here on.
	streamed = true
	f.log.Info("feed streaming", "slot", slot, "publication", pub, "from", start.String())
	f.Observe.FeedState(true)

	m := newMapper(f.cfg, f.cat.schema, f.cat.tables, f.reader, f.log)
	m.History = f.store
	m.Obs = f.Observe
	acked := start
	ack := func(reply bool) error {
		return pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
			WALWritePosition: acked, WALFlushPosition: acked, WALApplyPosition: acked, ReplyRequested: reply})
	}
	nextStatus := time.Now().Add(f.StatusInterval)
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
				if pos, act := m.keepalive(pk.ServerWALEnd); act == actAdvance && pos > acked {
					if _, err := f.store.Append(ctx, nil, journal.Position{Connector: connectorName, Pos: pos.String()}); err != nil {
						return streamed, &fatalError{fmt.Errorf("journal: %w", err)}
					}
					acked = pos
					f.progressed = time.Now()
				}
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
				entries, pos, act, err := m.handle(ctx, lm)
				if err != nil {
					return streamed, err
				}
				switch act {
				case actCommit:
					if _, err := f.store.Append(ctx, entries, journal.Position{Connector: connectorName, Pos: pos.String()}); err != nil {
						return streamed, &fatalError{fmt.Errorf("journal: %w", err)}
					}
					f.Observe.FeedEntries(len(entries))
					acked = pos
					f.progressed = time.Now()
					if err := ack(false); err != nil {
						return streamed, err
					}
				case actRotate:
					epoch, err := f.store.RotateEpoch(ctx)
					if err != nil {
						return streamed, &fatalError{fmt.Errorf("journal: %w", err)}
					}
					f.log.Warn("journal epoch rotated after truncate", "epoch", epoch)
					f.Observe.Critical(observe.EpochRotated, "a configured table was truncated; journal epoch rotated", "epoch", epoch)

				}
			}
		}
	}
}

// startPosition decides where to start from the persisted position and
// the slot's state, creating the slot and rotating the epoch as the spec's
// four cases require.
func (f *Feed) startPosition(ctx context.Context, conn *pgconn.PgConn) (pglogrepl.LSN, error) {
	slot := f.cfg.Feed.Slot
	pos, havePos, err := f.store.Position(ctx, connectorName)
	if err != nil {
		return 0, &fatalError{err}
	}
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
	create := func() (pglogrepl.LSN, error) {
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
	rotate := func(why string) error {
		epoch, err := f.store.RotateEpoch(ctx)
		if err != nil {
			return &fatalError{err}
		}
		critical(f.Observe, f.log, observe.EpochRotated, "feed cannot resume exactly; journal epoch rotated, every client will bootstrap", "why", why, "epoch", epoch)
		return nil
	}
	// A slot decodes only what commits after its consistent point, and
	// creating one waits for every transaction open at that moment. A
	// device that bootstraps meanwhile reads rows the slot will never
	// report changes to, so the epoch turns after the slot exists, never
	// before: every cursor issued while it was being created answers 409
	// and that device bootstraps again.
	switch {
	case !haveSlot && !havePos:
		lsn, err := create()
		if err != nil {
			return 0, err
		}
		if _, err := f.store.RotateEpoch(ctx); err != nil {
			return 0, &fatalError{err}
		}
		return lsn, nil
	case haveSlot && havePos:
		start, err := pglogrepl.ParseLSN(pos.Pos)
		if err != nil {
			return 0, &fatalError{fmt.Errorf("persisted position %q: %w", pos.Pos, err)}
		}
		if start < slotLSN {
			if err := rotate("the slot advanced past the journal's position"); err != nil {
				return 0, err
			}
			return slotLSN, nil
		}
		return start, nil
	case haveSlot && !havePos:
		if err := rotate("the journal is new but the slot already exists"); err != nil {
			return 0, err
		}
		return slotLSN, nil
	default: // !haveSlot && havePos
		why := "the replication slot was dropped; changes since " + pos.Pos + " are lost"
		if lost {
			why = "the replication slot was invalidated by max_slot_wal_keep_size; changes since " + pos.Pos + " are lost"
		}
		lsn, err := create()
		if err != nil {
			return 0, err
		}
		if err := rotate(why); err != nil {
			return 0, err
		}
		return lsn, nil
	}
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
