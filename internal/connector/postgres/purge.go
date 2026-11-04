package postgres

// Housekeeping on the Postgres side (docs/design/since-changes.md, section
// 11): the purge of deleted entries and of old generation rows, each step
// one short transaction under the writer lease. The loop the lease holder
// runs between feed transactions is the feed core's (feedcore.Side).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/feedcore"
)

var _ changes.Purger = (*Store)(nil)

// purgeLockWait bounds how long a purge statement waits for a row lock. A
// purge touches only entries nobody writes (deleted ones past retention),
// so a wait means something unusual; it ends the batch instead of
// queueing behind it.
const purgeLockWait = time.Second

// retentionDaysCap keeps the cutoff inside the range of a timestamp: a
// retention of more days is read as this many (about 2700 years). The
// retention has no maximum of its own.
const retentionDaysCap = 1_000_000

// purgeTx begins the fenced transaction of one purge step, with the
// statement and lock timeouts set for it. It is the same fence as the
// feed's: a holder whose lease lapsed gets ErrLeaseLost.
func (s *Store) purgeTx(ctx context.Context, owner string, limit time.Duration) (*writeTx, error) {
	tx, err := s.Begin(ctx, owner)
	if err != nil {
		return nil, err
	}
	w := tx.(*writeTx)
	ms := max(limit.Milliseconds(), 1)
	if _, err := w.tx.ExecContext(ctx, `SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', $2, true)`,
		strconv.FormatInt(ms, 10), strconv.FormatInt(purgeLockWait.Milliseconds(), 10)); err != nil {
		return nil, w.fail(ctx, err)
	}
	return w, nil
}

// queryCanceled reports whether err is a statement cut off by the
// statement timeout.
func queryCanceled(err error) bool {
	var pe *pq.Error
	return errors.As(err, &pe) && pe.Code == "57014"
}

// PurgeBatch implements changes.Purger.
//
// The batch is the lowest positions first: it reads the horizon, then
// finds the o.BatchRows lowest-positioned deleted entries past it whose
// change is older than the retention, deletes every such entry up to the
// highest of those positions (so a position is never split), and writes
// the new horizon. Scanning starts after the horizon, so the live rows
// below it are not read again by every pass. An entry is only ever
// deleted together with the move of the horizon past it, in one
// transaction, so no cursor that can be vouched for misses a deletion.
func (s *Store) PurgeBatch(ctx context.Context, owner string, o changes.PurgeOptions) (changes.PurgeBatchResult, error) {
	if o.BatchRows < 1 {
		return changes.PurgeBatchResult{}, fmt.Errorf("changes: purge batch of %d rows", o.BatchRows)
	}
	w, err := s.purgeTx(ctx, owner, o.TxLimit)
	if err != nil {
		return changes.PurgeBatchResult{}, err
	}
	defer w.Rollback(ctx)

	var horizon sql.NullInt64
	if err := w.tx.QueryRowContext(ctx, `SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk("$1")+` FOR UPDATE`, changes.DocPurgeHorizon).Scan(&horizon); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return changes.PurgeBatchResult{}, w.abort(errNotSetUp)
		}
		return changes.PurgeBatchResult{}, w.fail(ctx, err)
	}
	if !horizon.Valid {
		return changes.PurgeBatchResult{}, w.abort(errors.New("changes: the purge horizon row has no n"))
	}

	days := int64(retentionDaysCap)
	var cutoffArg any
	if secs := int64(o.Retention / time.Second); secs/86400 < days {
		cutoffArg = secs
	} else {
		cutoffArg = days * 86400
	}
	const entry = `source_table <> ` + `'` + changes.Bookkeeping + `'` + ` AND deleted AND changed_at < clock_timestamp() - $2::bigint * interval '1 second'`
	var rows, top int64
	err = w.tx.QueryRowContext(ctx, `WITH c AS (
			SELECT position FROM `+qualifiedTable+`
			 WHERE `+entry+` AND position > $1
			 ORDER BY position LIMIT $3),
		d AS (
			DELETE FROM `+qualifiedTable+`
			 WHERE `+entry+` AND position > $1 AND position <= (SELECT max(position) FROM c)
			RETURNING 1)
		SELECT (SELECT count(*) FROM d), coalesce((SELECT max(position) FROM c), 0)`,
		horizon.Int64, cutoffArg, o.BatchRows).Scan(&rows, &top)
	if err != nil {
		if queryCanceled(err) && ctx.Err() == nil {
			w.fail(ctx, err)
			return changes.PurgeBatchResult{}, changes.ErrBatchTooSlow
		}
		return changes.PurgeBatchResult{}, w.fail(ctx, err)
	}
	newHorizon := horizon.Int64
	if rows > 0 && top > newHorizon {
		newHorizon = top
		if _, err := w.tx.ExecContext(ctx, `UPDATE `+qualifiedTable+` SET data = jsonb_set(data, '{n}', to_jsonb($2::bigint)) WHERE `+bk("$1"),
			changes.DocPurgeHorizon, newHorizon); err != nil {
			return changes.PurgeBatchResult{}, w.fail(ctx, err)
		}
	}
	if err := w.Commit(ctx); err != nil {
		return changes.PurgeBatchResult{}, err
	}
	return changes.PurgeBatchResult{Rows: rows, Horizon: newHorizon}, nil
}

// PurgeGenerations implements changes.Purger. A generation's range runs
// to the lowest start of every later generation, minus one (as Vouch
// reads it); the rows removed are the oldest ones, as a prefix, whose
// whole range is below the horizon. The newest is never removed.
func (s *Store) PurgeGenerations(ctx context.Context, owner string, limit time.Duration) (int, error) {
	w, err := s.purgeTx(ctx, owner, limit)
	if err != nil {
		return 0, err
	}
	defer w.Rollback(ctx)
	var horizon sql.NullInt64
	if err := w.tx.QueryRowContext(ctx, `SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk("$1"), changes.DocPurgeHorizon).Scan(&horizon); err != nil || !horizon.Valid {
		if err == nil || errors.Is(err, sql.ErrNoRows) {
			return 0, w.abort(errNotSetUp)
		}
		return 0, w.fail(ctx, err)
	}
	rows, err := w.tx.QueryContext(ctx, `SELECT doc_id, (data->>'start')::bigint FROM `+qualifiedTable+`
		WHERE `+generationRows+` ORDER BY doc_id COLLATE "C"`)
	if err != nil {
		return 0, w.fail(ctx, err)
	}
	var (
		docs   []string
		starts []sql.NullInt64
	)
	for rows.Next() {
		var doc string
		var start sql.NullInt64
		if err := rows.Scan(&doc, &start); err != nil {
			rows.Close()
			return 0, w.fail(ctx, err)
		}
		docs, starts = append(docs, doc), append(starts, start)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, w.fail(ctx, err)
	}
	rows.Close()
	// Generation i ends before the lowest start among the later ones (as
	// Vouch reads it), so it goes when that is at or below the horizon
	// plus one, i.e. its last position is below the horizon; and only as
	// part of a prefix. The newest has no later one and stays.
	var drop []string
	for i := range docs {
		later, ok := int64(0), false
		for _, st := range starts[i+1:] {
			if st.Valid && (!ok || st.Int64 < later) {
				later, ok = st.Int64, true
			}
		}
		if !ok || later-1 >= horizon.Int64 {
			break
		}
		drop = append(drop, docs[i])
	}
	if len(drop) == 0 {
		return 0, nil
	}
	if _, err := w.tx.ExecContext(ctx, `DELETE FROM `+qualifiedTable+` WHERE `+generationRows+` AND doc_id = ANY($1)`, pq.Array(drop)); err != nil {
		return 0, w.fail(ctx, err)
	}
	if err := w.Commit(ctx); err != nil {
		return 0, err
	}
	return len(drop), nil
}

// startHousekeeping runs the feed core's purge loop for the life of a
// feed session (feedcore.Side.Housekeeping). The returned function stops
// the loop and waits for the batch in progress.
func (f *Feed) startHousekeeping(ctx context.Context) (stop func()) {
	if f.side == nil {
		return func() {}
	}
	return f.side.Housekeeping(ctx, f.cfg.Changes, f.Observe)
}

// PurgeNow is `since purge`: it takes the writer lease (waiting, with a
// message, while another instance such as a running serve holds it), runs
// one purge pass and releases the lease. WriteChanges must have been
// called.
func (f *Feed) PurgeNow(ctx context.Context) (changes.PurgeResult, error) {
	if f.side == nil {
		return changes.PurgeResult{}, errors.New("purge: the feed does not write since_changes")
	}
	if err := checkPrimary(ctx, f.cat.db); err != nil {
		return changes.PurgeResult{}, err
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	f.side.NextCause(feedcore.CauseOperatorPurge)
	if err := f.side.Hold(ctx); err != nil {
		return changes.PurgeResult{}, err
	}
	defer f.side.Release()
	kctx, stopKeep := context.WithCancel(ctx)
	defer stopKeep()
	f.side.Attach(stop)
	defer f.side.Attach(nil)
	go f.side.Keep(kctx)
	res, err := f.side.Purge(ctx, f.cfg.Changes, f.Observe)
	if cause := context.Cause(ctx); errors.Is(cause, changes.ErrLeaseLost) {
		err = cause
	}
	return res, err
}

// PurgeChanges runs `since purge` on this connector's database: the store
// keeps since_changes, owner names this process in the lease.
func (c *Connector) PurgeChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (changes.PurgeResult, error) {
	f := NewFeed(c.Catalog, c.cfg, c.db, c.Reader, log)
	f.WriteChanges(store, owner)
	return f.PurgeNow(ctx)
}

// ChangesState describes since_changes for check-config: the identity of
// the database cluster (what cursors are checked against), how many
// generations are recorded, the position counter and the purge horizon.
// A database where since_changes is not set up has nothing to say.
func (c *Connector) ChangesState(ctx context.Context) (string, error) {
	store := c.ChangeStore(c.cfg.Changes.Lease())
	identity, err := store.Identity(ctx)
	if err != nil {
		return "", err
	}
	gens, err := store.Generations(ctx)
	if errors.Is(err, changes.ErrNotSetUp) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	pos, err := store.Position(ctx)
	if err != nil {
		return "", err
	}
	horizon, err := store.PurgeHorizon(ctx)
	if err != nil {
		return "", err
	}
	newest := "none yet"
	if n := len(gens); n > 0 {
		newest = fmt.Sprintf("newest %d, id %s, starting at position %d", gens[n-1].Number, gens[n-1].ID, gens[n-1].Start)
	}
	return fmt.Sprintf("cluster identity %s, %d generation(s) recorded (%s), position counter %d, purge horizon %d",
		identity, len(gens), newest, pos, horizon), nil
}
