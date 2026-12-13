package sqlserver

// Housekeeping on the SQL Server side (design 9.1): the purge of deleted
// entries and of old generation rows, each step one short transaction
// under the writer lease; the primary key columns pull asks for; the
// changes state line of check-config; and the optional takeover from a
// writer that hangs inside a transaction (design 3.5).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/local"
)

var (
	_ changes.Purger = (*Store)(nil)
	_ local.Origin   = (*Store)(nil)
)

// purgeLockWait bounds how long a purge statement waits for a row lock. A
// purge touches only entries nobody writes (deleted ones past retention),
// so a wait means something unusual; it ends the batch instead.
const purgeLockWait = 1000

// maxRetentionSeconds keeps the cutoff inside DATEADD's int argument
// (about 68 years); a longer retention is read as this.
const maxRetentionSeconds = 1<<31 - 1

// purgeTx begins the fenced transaction of one purge step under a deadline
// of limit; the same fence as the feed's.
func (s *Store) purgeTx(ctx context.Context, owner string, limit time.Duration) (*writeTx, context.Context, context.CancelFunc, error) {
	tx, err := s.Begin(ctx, owner)
	if err != nil {
		return nil, nil, nil, err
	}
	w := tx.(*writeTx)
	if _, err := w.tx.ExecContext(ctx, "SET LOCK_TIMEOUT "+strconv.Itoa(purgeLockWait)+";"); err != nil {
		return nil, nil, nil, w.fail(ctx, err)
	}
	pctx, cancel := context.WithTimeout(ctx, max(limit, time.Millisecond))
	return w, pctx, cancel, nil
}

// PurgeBatch implements changes.Purger (design 9.1). The batch is the
// lowest positions first: it reads the horizon, finds the o.BatchRows
// lowest-positioned deleted entries past it whose change is older than the
// retention, deletes every such entry up to the highest of those positions
// (so a position is never split), and writes the new horizon, in one
// transaction. A batch the deadline cuts off is ErrBatchTooSlow and the
// pass halves the batch.
func (s *Store) PurgeBatch(ctx context.Context, owner string, o changes.PurgeOptions) (changes.PurgeBatchResult, error) {
	if o.BatchRows < 1 {
		return changes.PurgeBatchResult{}, fmt.Errorf("changes: purge batch of %d rows", o.BatchRows)
	}
	w, pctx, cancel, err := s.purgeTx(ctx, owner, o.TxLimit)
	if err != nil {
		return changes.PurgeBatchResult{}, err
	}
	defer cancel()
	defer w.Rollback(ctx)

	horizon, err := counter(pctx, w.tx, changes.DocPurgeHorizon)
	if err != nil {
		return changes.PurgeBatchResult{}, w.purgeFail(ctx, err)
	}
	secs := min(int64(o.Retention/time.Second), maxRetentionSeconds)
	entry := notBookkeeping + " AND deleted = 1 AND changed_at < DATEADD(second, -@secs, SYSUTCDATETIME()) AND position > @h"
	var rows, top int64
	err = w.tx.QueryRowContext(pctx, "DECLARE @top bigint = (SELECT MAX(position) FROM (SELECT TOP (@n) position FROM "+qualifiedTable+
		" WHERE "+entry+" ORDER BY position) AS c);\n"+
		"DELETE FROM "+qualifiedTable+" WHERE "+entry+" AND position <= @top;\n"+
		"SELECT CAST(@@ROWCOUNT AS bigint), ISNULL(@top, 0);",
		sql.Named("h", horizon), sql.Named("secs", secs), sql.Named("n", int64(o.BatchRows))).Scan(&rows, &top)
	if err != nil {
		return changes.PurgeBatchResult{}, w.purgeFail(ctx, err)
	}
	newHorizon := horizon
	if rows > 0 && top > newHorizon {
		newHorizon = top
		if _, err := w.tx.ExecContext(pctx, "UPDATE "+qualifiedTable+" SET data = JSON_MODIFY(data, '$.n', @n) WHERE "+bkOf(changes.DocPurgeHorizon),
			sql.Named("n", newHorizon)); err != nil {
			return changes.PurgeBatchResult{}, w.purgeFail(ctx, err)
		}
	}
	if err := w.Commit(pctx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return changes.PurgeBatchResult{}, changes.ErrBatchTooSlow
		}
		return changes.PurgeBatchResult{}, err
	}
	return changes.PurgeBatchResult{Rows: rows, Horizon: newHorizon}, nil
}

// purgeFail ends a purge step after a failed statement: a deadline that
// cut the batch off (and not the caller's own) is ErrBatchTooSlow.
func (w *writeTx) purgeFail(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		w.abort(nil)
		return changes.ErrBatchTooSlow
	}
	if errors.Is(err, changes.ErrNotSetUp) {
		return w.abort(err)
	}
	return w.fail(ctx, err)
}

// PurgeGenerations implements changes.Purger. A generation's range runs to
// the lowest start of every later generation, minus one (as Vouch reads
// it); the rows removed are the oldest ones, as a prefix, whose whole range
// is below the horizon. The newest is never removed.
func (s *Store) PurgeGenerations(ctx context.Context, owner string, limit time.Duration) (int, error) {
	w, pctx, cancel, err := s.purgeTx(ctx, owner, limit)
	if err != nil {
		return 0, err
	}
	defer cancel()
	defer w.Rollback(ctx)
	horizon, err := counter(pctx, w.tx, changes.DocPurgeHorizon)
	if err != nil {
		return 0, w.purgeFail(ctx, err)
	}
	rows, err := w.tx.QueryContext(pctx, "SELECT doc_id, TRY_CAST(JSON_VALUE(data, '$.start') AS bigint) FROM "+qualifiedTable+
		" WHERE "+generationRows+" ORDER BY doc_id")
	if err != nil {
		return 0, w.purgeFail(ctx, err)
	}
	var (
		docs   []string
		starts []sql.NullInt64
	)
	for rows.Next() {
		var doc []byte
		var start sql.NullInt64
		if err := rows.Scan(&doc, &start); err != nil {
			rows.Close()
			return 0, w.purgeFail(ctx, err)
		}
		docs, starts = append(docs, string(doc)), append(starts, start)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, w.purgeFail(ctx, err)
	}
	var drop []string
	for i := range docs {
		later, ok := int64(0), false
		for _, st := range starts[i+1:] {
			if st.Valid && (!ok || st.Int64 < later) {
				later, ok = st.Int64, true
			}
		}
		if !ok || later-1 >= horizon {
			break
		}
		drop = append(drop, docs[i])
	}
	if len(drop) == 0 {
		return 0, nil
	}
	if _, err := w.tx.ExecContext(pctx, "DELETE FROM "+qualifiedTable+" WHERE "+generationRows+" AND doc_id IN "+inList("@docs", 128),
		sql.Named("docs", hexList(drop))); err != nil {
		return 0, w.purgeFail(ctx, err)
	}
	if err := w.Commit(pctx); err != nil {
		return 0, err
	}
	return len(drop), nil
}

// KeyColumns returns the primary key columns of a table of the synced
// schema, in key order, whether or not it is configured
// (engine.KeyColumnSource). ok is false when the table, or its primary
// key, does not exist.
func (s *Store) KeyColumns(ctx context.Context, table string) ([]string, bool, error) {
	if s.schema == "" {
		return nil, false, nil
	}
	name := "[" + strings.ReplaceAll(s.schema, "]", "]]") + "].[" + strings.ReplaceAll(table, "]", "]]") + "]"
	var cols []string
	err := s.snap(ctx, func(q querier) error {
		rows, err := q.QueryContext(ctx, `SELECT c.name
			FROM sys.indexes AS i
			JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
			JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
			WHERE i.is_primary_key = 1 AND i.object_id = OBJECT_ID(@name) AND ic.key_ordinal > 0
			ORDER BY ic.key_ordinal`, sql.Named("name", name))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var c string
			if err := rows.Scan(&c); err != nil {
				return err
			}
			cols = append(cols, c)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, false, err
	}
	return cols, len(cols) > 0, nil
}

// ChangesState describes since_changes for check-config: the identity
// (what cursors are checked against), how many generations are recorded,
// the position counter and the purge horizon. A database where
// since_changes is not set up has nothing to say.
func (s *Store) ChangesState(ctx context.Context) (string, error) {
	identity, err := s.Identity(ctx)
	if errors.Is(err, changes.ErrNotSetUp) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	gens, err := s.Generations(ctx)
	if errors.Is(err, changes.ErrNotSetUp) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	pos, err := s.Position(ctx)
	if err != nil {
		return "", err
	}
	horizon, err := s.PurgeHorizon(ctx)
	if err != nil {
		return "", err
	}
	newest := "none yet"
	if n := len(gens); n > 0 {
		newest = fmt.Sprintf("newest %d, id %s, starting at position %d", gens[n-1].Number, gens[n-1].ID, gens[n-1].Start)
	}
	return fmt.Sprintf("identity %s, %d generation(s) recorded (%s), position counter %d, purge horizon %d",
		identity, len(gens), newest, pos, horizon), nil
}

// endIdleWriter is the optional takeover of design 3.5, asked by Acquire
// after the lease row's lock timed out. When the lease has expired, it
// looks in sys.dm_exec_sessions for a session of this database's feed
// (FeedAppName) with an open transaction that has been sleeping for longer
// than the lease, and ends it with KILL; never any other session. A writer
// that is alive makes a statement at least every half lease (Extend), so
// one asleep for a whole lease has let its lease lapse and can no longer
// commit: ending it only rolls back what was lost anyway. It reports
// whether a session was ended. Without VIEW SERVER STATE and ALTER ANY
// CONNECTION it says so once, with the KILL line for the DBA.
func (s *Store) endIdleWriter(ctx context.Context, ttl time.Duration) bool {
	if !s.KillIdle {
		return false
	}
	var expired int
	// The row is locked by the hung writer: read its committed value
	// without waiting. A dirty read is harmless here, since the hung
	// transaction only ever extends the expiry it read.
	if err := s.lease.QueryRowContext(ctx, "SELECT CASE WHEN "+expiresAt+" <= SYSUTCDATETIME() THEN 1 ELSE 0 END FROM "+qualifiedTable+
		" WITH (NOLOCK) WHERE "+bkOf(changes.DocLease)).Scan(&expired); err != nil || expired != 1 {
		return false
	}
	var canSee int
	if err := s.lease.QueryRowContext(ctx, "SELECT ISNULL(HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER STATE'), 0)").Scan(&canSee); err != nil || canSee != 1 {
		s.cannotKill(0, "the login lacks the optional VIEW SERVER STATE, so the session cannot be found")
		return false
	}
	rows, err := s.lease.QueryContext(ctx, `SELECT session_id FROM sys.dm_exec_sessions
		WHERE program_name = N'`+appFeed+` ' + DB_NAME() AND session_id <> @@SPID AND open_transaction_count > 0
		  AND status = 'sleeping' AND last_request_end_time < DATEADD(millisecond, -@ttl, GETDATE())`, sql.Named("ttl", ms(ttl)))
	if err != nil {
		s.cannotKill(0, err.Error())
		return false
	}
	var ids []int
	for rows.Next() {
		var id int
		if rows.Scan(&id) == nil {
			ids = append(ids, id)
		}
	}
	rows.Close()
	ended := 0
	for _, id := range ids {
		// KILL takes no parameter; the id is an integer the server gave.
		if _, err := s.lease.ExecContext(ctx, "KILL "+strconv.Itoa(id)+";"); err != nil {
			s.cannotKill(id, "the login lacks the optional ALTER ANY CONNECTION")
			continue
		}
		ended++
	}
	if ended == 0 {
		return false
	}
	s.log().Warn("ended the session of a writer asleep inside a transaction for longer than the lease, so the lease can be taken over",
		"event", "writer-session-ended", "sessions", ended, "lease", ttl.String())
	return true
}

// cannotKill raises, once, the critical event of a hung writer this
// instance cannot end: the session id (0 when it cannot be seen) and the
// line for the DBA.
func (s *Store) cannotKill(id int, why string) {
	s.mu.Lock()
	logged := s.killLogged
	s.killLogged = true
	s.mu.Unlock()
	if logged {
		return
	}
	line := "SELECT session_id FROM sys.dm_exec_sessions WHERE program_name LIKE N'" + appFeed + " %' AND open_transaction_count > 0; then KILL <session_id>;"
	if id > 0 {
		line = "KILL " + strconv.Itoa(id) + ";"
	}
	s.log().Error("a write transaction of an earlier writer has held the lease row for longer than the lease; this instance cannot end it ("+why+"); a DBA can",
		"event", "writer-hung", "session", id, "run", line)
}
