package postgres

// This file implements changes.Store on the since.since_changes table: the
// writer lease, the generations, the position counter and the other
// bookkeeping rows (docs/design/since-changes.md, sections 4, 5 and 7).
//
// The store runs on the catalog's database/sql pool (lib/pq), not on the
// pgconn push connections. Fencing only needs three things from the
// driver, and database/sql gives all three: every statement of a WriteTx
// runs in one server transaction on one connection (sql.Tx pins it and
// never retries a statement elsewhere, unlike statements outside a
// transaction), statements run in the order they are issued, and a lost
// connection surfaces as an error rather than a silent reconnect. The
// fence itself lives in SQL and the time in the database, so nothing
// depends on the client's clock or on driver state.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
)

var _ changes.Store = (*Store)(nil)

// Store is the Postgres changes.Store.
type Store struct {
	db *sql.DB
	// ttl is how far Begin and Commit extend the lease. Acquire and
	// Renew take their own ttl from the caller.
	ttl time.Duration
}

// NewStore returns a store on db. leaseTTL is how long a write
// transaction's lease check extends the lease for; it is normally the
// configured lease length, the same value given to Acquire and Renew.
func NewStore(db *sql.DB, leaseTTL time.Duration) *Store {
	return &Store{db: db, ttl: leaseTTL}
}

// ChangeStore returns a store on the catalog's connection pool.
func (c *Catalog) ChangeStore(leaseTTL time.Duration) *Store {
	return NewStore(c.db, leaseTTL)
}

// acquireLockWait bounds how long Acquire waits for the lease row's lock.
// The lock is held by a running write transaction, whose owner by
// definition still holds the lease when it took the lock; waiting out the
// whole transaction would only stall a standby, which tries again later.
const acquireLockWait = time.Second

// qualifiedTable is the change table, quoted.
var qualifiedTable = pq.QuoteIdentifier(changes.Schema) + "." + pq.QuoteIdentifier(changes.Table)

// bk is the WHERE clause of one bookkeeping row; the doc id is the
// parameter named by the format argument. It names the whole primary key
// so every lookup is a single index probe.
func bk(param string) string {
	return "source_table = " + pq.QuoteLiteral(changes.Bookkeeping) + " AND scope = '' AND doc_id = " + param
}

// rfc3339 renders a timestamptz expression as an RFC 3339 string in UTC,
// the form the bookkeeping rows document, whatever the session's TimeZone.
func rfc3339(expr string) string {
	return `to_char((` + expr + `) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`
}

// Lease conditions. clock_timestamp(), not now(): now() is frozen at the
// start of the transaction, so a commit-time check written with it would
// pass however long the transaction had run.
const (
	leaseLive = `data->>'owner' = $1 AND (data->>'expires')::timestamptz > clock_timestamp()`
	leaseFree = `(data->>'owner' IS NULL OR data->>'owner' = $1 OR data->>'expires' IS NULL OR (data->>'expires')::timestamptz <= clock_timestamp())`
)

// ttlExpr is clock_timestamp() plus a duration given in microseconds as
// the parameter named.
func ttlExpr(param string) string {
	return `clock_timestamp() + ` + param + `::bigint * interval '1 microsecond'`
}

// extendLease is the fence: it extends owner's live lease by the ttl in $2
// and affects no row when owner does not hold one.
var extendLease = `UPDATE ` + qualifiedTable + ` SET data = jsonb_set(data, '{expires}', to_jsonb(` + rfc3339(ttlExpr("$2")) + `))` +
	` WHERE ` + bk(pq.QuoteLiteral(changes.DocLease)) + ` AND ` + leaseLive

func micros(d time.Duration) int64 { return d.Microseconds() }

// notSetUp reports whether err means the since schema or table is missing.
func notSetUp(err error) bool {
	var pe *pq.Error
	if errors.As(err, &pe) {
		switch pe.Code {
		case "42P01", "3F000": // undefined_table, invalid_schema_name
			return true
		}
	}
	return false
}

// storeErr turns a missing schema or table into changes.ErrNotSetUp and
// removes quoted values from other database errors.
func storeErr(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if notSetUp(err) {
		return changes.ErrNotSetUp
	}
	return redact(err)
}

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// exists reports whether a bookkeeping row is there. It is asked only
// after a statement matched no row, to tell "not set up" from "not
// allowed".
func exists(ctx context.Context, q querier, doc string) (bool, error) {
	var ok bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM `+qualifiedTable+` WHERE `+bk("$1")+`)`, doc).Scan(&ok)
	return ok, storeErr(err)
}

// counter reads the {"n": int} value of a bookkeeping row.
func counter(ctx context.Context, q querier, doc string) (int64, error) {
	var n sql.NullInt64
	err := q.QueryRowContext(ctx, `SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk("$1"), doc).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, changes.ErrNotSetUp
	}
	if err != nil {
		return 0, storeErr(err)
	}
	if !n.Valid {
		return 0, fmt.Errorf("changes: bookkeeping row %s has no n", doc)
	}
	return n.Int64, nil
}

// Acquire implements changes.Store.
func (s *Store) Acquire(ctx context.Context, owner string, ttl time.Duration) (changes.Lease, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	defer tx.Rollback()

	// A write transaction holds the lease row's lock until it ends. Its
	// owner held the lease when it took the lock, so a busy lock is a
	// held lease: answer "not now" instead of queueing behind it.
	if _, err := tx.ExecContext(ctx, `SELECT set_config('lock_timeout', $1, true)`, strconv.FormatInt(acquireLockWait.Milliseconds(), 10)); err != nil {
		return changes.Lease{}, false, storeErr(err)
	}

	// The next generation number comes from the lease row and from the
	// generation rows both, so a lease row reset by hand to {} can never
	// reuse a number. The lease row's own value is re-read after a lock
	// wait, which covers a concurrent acquisition the subquery's snapshot
	// missed.
	var (
		lease   = changes.Lease{Owner: owner}
		expires time.Time
	)
	err = tx.QueryRowContext(ctx, `UPDATE `+qualifiedTable+` SET data = jsonb_build_object(
		'owner', $1::text,
		'expires', `+rfc3339(ttlExpr("$2"))+`,
		'generation', greatest(coalesce((data->>'generation')::bigint, 0),
			(SELECT coalesce(max(right(doc_id, 20)::bigint), 0) FROM `+qualifiedTable+`
			  WHERE source_table = `+pq.QuoteLiteral(changes.Bookkeeping)+` AND scope = '' AND doc_id ~ '^generation:[0-9]{20}$')) + 1)
	 WHERE `+bk(pq.QuoteLiteral(changes.DocLease))+` AND `+leaseFree+`
	 RETURNING (data->>'generation')::bigint, (data->>'expires')::timestamptz`,
		owner, micros(ttl)).Scan(&lease.Generation, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		ok, err := exists(ctx, tx, changes.DocLease)
		if err != nil {
			return changes.Lease{}, false, err
		}
		if !ok {
			return changes.Lease{}, false, changes.ErrNotSetUp
		}
		return changes.Lease{}, false, nil
	}
	if err != nil {
		var pe *pq.Error
		if errors.As(err, &pe) && pe.Code == "55P03" { // lock_not_available
			return changes.Lease{}, false, nil
		}
		return changes.Lease{}, false, storeErr(err)
	}
	lease.Expires = expires

	// Every position mover takes the lease row's lock first, and this
	// transaction holds it, so the counter cannot move until it commits:
	// the new generation starts exactly after the last position handed
	// out.
	var pos sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk("$1")+` FOR UPDATE`, changes.DocPosition).Scan(&pos)
	if errors.Is(err, sql.ErrNoRows) {
		return changes.Lease{}, false, changes.ErrNotSetUp
	}
	if err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	if !pos.Valid {
		return changes.Lease{}, false, errors.New("changes: the position row has no n")
	}

	if _, err := tx.ExecContext(ctx, `INSERT INTO `+qualifiedTable+` (source_table, doc_id, scope, data)
		VALUES ($1, $2, '', jsonb_build_object('start', $3::bigint, 'owner', $4::text, 'at', `+rfc3339("clock_timestamp()")+`))`,
		changes.Bookkeeping, changes.GenerationDoc(lease.Generation), pos.Int64+1, owner); err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	if err := tx.Commit(); err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	return lease, true, nil
}

// Renew implements changes.Store. It waits for owner's own running write
// transaction, if any, rather than failing: that transaction extends the
// lease itself when it commits.
func (s *Store) Renew(ctx context.Context, owner string, ttl time.Duration) (bool, error) {
	res, err := s.db.ExecContext(ctx, extendLease, owner, micros(ttl))
	if err != nil {
		return false, storeErr(err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return true, nil
	}
	if ok, err := exists(ctx, s.db, changes.DocLease); err != nil || !ok {
		return false, notSetUpUnless(ok, err)
	}
	return false, nil
}

// Release implements changes.Store. The row keeps the last owner and the
// generation, for whoever looks at it; an expiry of now frees it.
func (s *Store) Release(ctx context.Context, owner string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE `+qualifiedTable+` SET data = jsonb_set(data, '{expires}', to_jsonb(`+rfc3339("clock_timestamp()")+`))
		WHERE `+bk(pq.QuoteLiteral(changes.DocLease))+` AND `+leaseLive, owner)
	if err != nil {
		return storeErr(err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return nil
	}
	ok, err := exists(ctx, s.db, changes.DocLease)
	return notSetUpUnless(ok, err)
}

// notSetUpUnless is the error for a lookup of a row that must exist.
func notSetUpUnless(ok bool, err error) error {
	if err != nil {
		return err
	}
	if !ok {
		return changes.ErrNotSetUp
	}
	return nil
}

// Begin implements changes.Store.
func (s *Store) Begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	// database/sql rolls a transaction back when the context given to
	// BeginTx ends. Begin's context governs Begin only; each later method
	// brings its own.
	tx, err := s.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return nil, storeErr(err)
	}
	// The fence, as the first statement: from here until the transaction
	// ends this transaction holds the lease row's lock, so no one can
	// acquire the lease and no other writer can pass its own fence.
	res, err := tx.ExecContext(ctx, extendLease, owner, micros(s.ttl))
	if err != nil {
		tx.Rollback()
		return nil, storeErr(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		ok, err := exists(ctx, tx, changes.DocLease)
		tx.Rollback()
		if err := notSetUpUnless(ok, err); err != nil {
			return nil, err
		}
		return nil, changes.ErrLeaseLost
	}
	// While this transaction holds the lock, a standby cannot take over
	// even after the lease lapses. A writer that stalls between
	// statements for longer than the lease has lost it anyway (Commit
	// would fail), so the server ends its session then and frees the
	// lock, rather than when TCP keepalives notice a dead client.
	if _, err := tx.ExecContext(ctx, `SELECT set_config('idle_in_transaction_session_timeout', $1, true)`, strconv.FormatInt(max(s.ttl.Milliseconds(), 1), 10)); err != nil {
		tx.Rollback()
		return nil, storeErr(err)
	}
	return &writeTx{s: s, tx: tx, owner: owner}, nil
}

// writeTx is the Postgres changes.WriteTx.
type writeTx struct {
	s     *Store
	tx    *sql.Tx
	owner string
	done  bool
}

var errTxDone = errors.New("changes: the write transaction has ended")

// fail ends the transaction after a statement failed (Postgres has
// aborted it anyway) and says what the failure means. A lost connection
// is the usual cause once a writer has been cut off; whether that also
// lost the lease is asked of the database on a fresh connection, so the
// caller learns ErrLeaseLost when another owner may now be writing.
func (w *writeTx) fail(ctx context.Context, err error) error {
	w.tx.Rollback()
	w.done = true
	if notSetUp(err) {
		return changes.ErrNotSetUp
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var held bool
	if qerr := w.s.db.QueryRowContext(cctx, `SELECT EXISTS (SELECT 1 FROM `+qualifiedTable+` WHERE `+bk(pq.QuoteLiteral(changes.DocLease))+` AND `+leaseLive+`)`, w.owner).Scan(&held); qerr == nil && !held {
		return fmt.Errorf("%w (the transaction did not commit: %v)", changes.ErrLeaseLost, redact(err))
	}
	return fmt.Errorf("changes: the write transaction did not commit: %w", redact(err))
}

// NextPositions implements changes.WriteTx.
func (w *writeTx) NextPositions(ctx context.Context, n int) (first, last int64, err error) {
	if w.done {
		return 0, 0, errTxDone
	}
	if n < 1 {
		return 0, 0, fmt.Errorf("changes: cannot reserve %d positions", n)
	}
	err = w.tx.QueryRowContext(ctx, `UPDATE `+qualifiedTable+` SET data = jsonb_set(data, '{n}', to_jsonb((data->>'n')::bigint + $2::bigint))
		WHERE `+bk("$1")+` RETURNING (data->>'n')::bigint`, changes.DocPosition, n).Scan(&last)
	if errors.Is(err, sql.ErrNoRows) {
		w.tx.Rollback()
		w.done = true
		return 0, 0, changes.ErrNotSetUp
	}
	if err != nil {
		return 0, 0, w.fail(ctx, err)
	}
	return last - int64(n) + 1, last, nil
}

// SetAppliedThrough implements changes.WriteTx.
func (w *writeTx) SetAppliedThrough(ctx context.Context, pos int64) error {
	if w.done {
		return errTxDone
	}
	var cur sql.NullInt64
	err := w.tx.QueryRowContext(ctx, `SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk("$1")+` FOR UPDATE`, changes.DocAppliedThrough).Scan(&cur)
	if errors.Is(err, sql.ErrNoRows) {
		w.tx.Rollback()
		w.done = true
		return changes.ErrNotSetUp
	}
	if err != nil {
		return w.fail(ctx, err)
	}
	if cur.Valid && pos < cur.Int64 {
		return fmt.Errorf("changes: applied_through cannot move back from %d to %d", cur.Int64, pos)
	}
	if _, err := w.tx.ExecContext(ctx, `UPDATE `+qualifiedTable+` SET data = jsonb_set(data, '{n}', to_jsonb($2::bigint)) WHERE `+bk("$1"),
		changes.DocAppliedThrough, pos); err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// SetFeedPosition implements changes.WriteTx.
func (w *writeTx) SetFeedPosition(ctx context.Context, position string) error {
	data, err := json.Marshal(map[string]string{"lsn": position})
	if err != nil {
		return err
	}
	return w.upsert(ctx, changes.DocFeedPosition, data)
}

// Get implements changes.WriteTx.
func (w *writeTx) Get(ctx context.Context, docID string) (json.RawMessage, bool, error) {
	if w.done {
		return nil, false, errTxDone
	}
	var data []byte
	err := w.tx.QueryRowContext(ctx, `SELECT data FROM `+qualifiedTable+` WHERE `+bk("$1"), docID).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, w.fail(ctx, err)
	}
	return json.RawMessage(data), true, nil
}

// managed reports whether the store keeps a bookkeeping row itself.
// Writing one through Set would bypass the rule that guards it: the
// lease and generations are the fence, the position counter only moves
// by reservation, and applied_through never moves back.
func managed(docID string) bool {
	switch docID {
	case changes.DocLease, changes.DocPosition, changes.DocAppliedThrough:
		return true
	}
	// Any generation-like id, well formed or not, so a malformed one can
	// never sit next to the real ones.
	return strings.HasPrefix(docID, "generation:")
}

// Set implements changes.WriteTx.
func (w *writeTx) Set(ctx context.Context, docID string, data json.RawMessage) error {
	if managed(docID) {
		return fmt.Errorf("changes: bookkeeping row %s is kept by the store and cannot be set directly", docID)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return fmt.Errorf("changes: bookkeeping row %s: data must be a JSON object", docID)
	}
	return w.upsert(ctx, docID, data)
}

func (w *writeTx) upsert(ctx context.Context, docID string, data []byte) error {
	if w.done {
		return errTxDone
	}
	_, err := w.tx.ExecContext(ctx, `INSERT INTO `+qualifiedTable+` (source_table, doc_id, scope, data) VALUES ($1, $2, '', $3::jsonb)
		ON CONFLICT (source_table, doc_id, scope) DO UPDATE SET data = EXCLUDED.data`,
		changes.Bookkeeping, docID, string(data))
	if err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// Commit implements changes.WriteTx. The lease is checked against the
// database clock once more, just before COMMIT: a writer that stalled
// past its lease cannot commit what it wrote, even though no one else
// could take the lease while this transaction held the lock.
func (w *writeTx) Commit(ctx context.Context) error {
	if w.done {
		return errTxDone
	}
	res, err := w.tx.ExecContext(ctx, extendLease, w.owner, micros(w.s.ttl))
	if err != nil {
		return w.fail(ctx, err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		w.tx.Rollback()
		w.done = true
		return changes.ErrLeaseLost
	}
	w.done = true
	if err := w.tx.Commit(); err != nil {
		return redact(err)
	}
	return nil
}

// Rollback implements changes.WriteTx.
func (w *writeTx) Rollback(context.Context) error {
	if w.done {
		return nil
	}
	w.done = true
	if err := w.tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return redact(err)
	}
	return nil
}

// AppliedThrough implements changes.Store.
func (s *Store) AppliedThrough(ctx context.Context) (int64, error) {
	return counter(ctx, s.db, changes.DocAppliedThrough)
}

// Position implements changes.Store.
func (s *Store) Position(ctx context.Context) (int64, error) {
	return counter(ctx, s.db, changes.DocPosition)
}

// PurgeHorizon implements changes.Store.
func (s *Store) PurgeHorizon(ctx context.Context) (int64, error) {
	return counter(ctx, s.db, changes.DocPurgeHorizon)
}

// Generations implements changes.Store. The lease row is read alongside
// as the check that setup ran: a database without it has no generations
// to speak of.
func (s *Store) Generations(ctx context.Context) ([]changes.Generation, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT doc_id, (data->>'start')::bigint, coalesce(data->>'owner', ''), (data->>'at')::timestamptz
		FROM `+qualifiedTable+`
		WHERE source_table = $1 AND scope = '' AND (doc_id ~ '^generation:[0-9]{20}$' OR doc_id = $2)
		ORDER BY doc_id COLLATE "C"`, changes.Bookkeeping, changes.DocLease)
	if err != nil {
		return nil, storeErr(err)
	}
	defer rows.Close()
	var (
		out    []changes.Generation
		seeded bool
	)
	for rows.Next() {
		var (
			doc   string
			start sql.NullInt64
			owner string
			at    sql.NullTime
		)
		if err := rows.Scan(&doc, &start, &owner, &at); err != nil {
			return nil, storeErr(err)
		}
		if doc == changes.DocLease {
			seeded = true
			continue
		}
		n, ok := changes.ParseGenerationDoc(doc)
		if !ok {
			continue
		}
		out = append(out, changes.Generation{Number: n, Start: start.Int64, Owner: owner, At: at.Time})
	}
	if err := rows.Err(); err != nil {
		return nil, storeErr(err)
	}
	if !seeded {
		return nil, changes.ErrNotSetUp
	}
	return out, nil
}

// Vouch implements changes.Store. Everything it compares is read in one
// statement, so one snapshot: a generation starting between two reads
// cannot make a good cursor look restored.
func (s *Store) Vouch(ctx context.Context, gen, pos int64) (string, error) {
	var horizon, counter, start, next sql.NullInt64
	doc := changes.GenerationDoc(max(gen, 0))
	row := func(where string) string {
		return `SELECT (data->>'n')::bigint FROM ` + qualifiedTable + ` WHERE ` + where
	}
	err := s.db.QueryRowContext(ctx, `SELECT
		(`+row(bk(pq.QuoteLiteral(changes.DocPurgeHorizon)))+`),
		(`+row(bk(pq.QuoteLiteral(changes.DocPosition)))+`),
		(SELECT (data->>'start')::bigint FROM `+qualifiedTable+` WHERE `+bk("$1")+`),
		(SELECT (data->>'start')::bigint FROM `+qualifiedTable+`
		  WHERE source_table = `+pq.QuoteLiteral(changes.Bookkeeping)+` AND scope = ''
		    AND doc_id ~ '^generation:[0-9]{20}$' AND doc_id COLLATE "C" > $1
		  ORDER BY doc_id COLLATE "C" LIMIT 1)`, doc).Scan(&horizon, &counter, &start, &next)
	if err != nil {
		return "", storeErr(err)
	}
	if !horizon.Valid || !counter.Valid {
		return "", changes.ErrNotSetUp
	}
	if pos < horizon.Int64 {
		return changes.ReasonPurged, nil
	}
	if gen < 1 || !start.Valid {
		return changes.ReasonRestored, nil
	}
	// The newest generation runs up to the counter; an older one up to
	// the next one's start. A counter set back by a restore leaves
	// cursors from the lost stretch beyond either bound.
	end := counter.Int64
	if next.Valid {
		end = min(end, next.Int64-1)
	}
	if pos > end {
		return changes.ReasonRestored, nil
	}
	return "", nil
}
