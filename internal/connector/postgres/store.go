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
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
)

var _ changes.Store = (*Store)(nil)

// Store is the Postgres changes.Store.
type Store struct {
	// db is the catalog's pool, on the primary: the write and read
	// transactions run on it, and so do the pulls.
	db *sql.DB
	// lease runs Acquire, Renew and Release. The catalog gives it a
	// connection of its own, so a renewal never queues behind a pool
	// that pulls and plans have filled; otherwise it is db.
	lease *sql.DB
	// ttl is how far Begin, Extend and Commit extend the lease. Acquire
	// and Renew take their own ttl from the caller.
	ttl time.Duration

	// mu guards high: the highest position this store has seen committed,
	// or the counter at its last Acquire. A counter found below it means
	// the database went back under a running writer (changes.ErrRestored).
	// It lives in memory only; a fresh process relies on the generation
	// ids alone.
	mu   sync.Mutex
	high int64
	// mine is the generation this store last acquired and the end it
	// last wrote to that generation's row, guarded by mu; ok is false
	// until an Acquire. Renew writes the end as a compare-and-set against
	// it, which is how a running writer notices that since_changes went
	// back under it even when nothing is written (see Renew).
	mine ownGeneration
	// renewMu serializes Acquire and Renew, so the compare-and-set always
	// compares with the end the last of them wrote.
	renewMu sync.Mutex

	// schema is the synced tables' schema, where KeyColumns looks; empty
	// for a store made with NewStore, which then knows no key columns.
	schema string
}

// ownGeneration is the generation a store acquired, as it last wrote it.
type ownGeneration struct {
	number int64
	id     string
	end    int64
	ok     bool
}

// own returns the generation this store acquired.
func (s *Store) own() ownGeneration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mine
}

// setOwn records the generation this store acquired, or the end it wrote.
func (s *Store) setOwn(g ownGeneration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mine = g
}

// highest returns the counter regression guard's value.
func (s *Store) highest() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.high
}

// raise records that positions up to pos were committed.
func (s *Store) raise(pos int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.high = max(s.high, pos)
}

// reset sets the guard to the counter a new generation starts after; an
// acquisition is how a writer accepts a counter that went back.
func (s *Store) reset(pos int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.high = pos
}

// NewStore returns a store on db. leaseTTL is how long a write
// transaction's lease check extends the lease for; it is normally the
// configured lease length, the same value given to Acquire and Renew.
func NewStore(db *sql.DB, leaseTTL time.Duration) *Store {
	return &Store{db: db, lease: db, ttl: leaseTTL}
}

// ChangeStore returns a store on the catalog's connection pool, with a
// connection of its own for the lease operations. It is closed with the
// catalog.
func (c *Catalog) ChangeStore(leaseTTL time.Duration) *Store {
	s := NewStore(c.db, leaseTTL)
	s.schema = c.schema
	if db, err := sql.Open("postgres", c.dsn); err == nil {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		s.lease = db
		c.extra = append(c.extra, db)
	}
	return s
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

// newGenerationID returns a random 64-bit generation id in hex.
func newGenerationID() (string, error) {
	var b [changes.GenerationIDLength / 2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("changes: generation id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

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
	s.renewMu.Lock()
	defer s.renewMu.Unlock()
	// The id is random, not derived from anything in the database, so a
	// database restored to an earlier point can never hand it out again
	// even when it hands out the same generation number.
	id, err := newGenerationID()
	if err != nil {
		return changes.Lease{}, false, err
	}
	tx, err := s.lease.BeginTx(ctx, nil)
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
		lease   = changes.Lease{Owner: owner, GenerationID: id}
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
		VALUES ($1, $2, '', jsonb_build_object('start', $3::bigint, 'end', $3::bigint - 1, 'owner', $4::text, 'at', `+rfc3339("clock_timestamp()")+`, 'id', $5::text))`,
		changes.Bookkeeping, changes.GenerationDoc(lease.Generation), pos.Int64+1, owner, id); err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	if err := tx.Commit(); err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	s.reset(pos.Int64)
	s.setOwn(ownGeneration{number: lease.Generation, id: id, end: pos.Int64, ok: true})
	return lease, true, nil
}

// Renew implements changes.Store. It waits for owner's own running write
// transaction, if any, rather than failing: that transaction extends the
// lease itself (Extend, Commit). The feeder therefore skips Renew while it
// holds a write transaction.
//
// After an Acquire on this store, the renewal also records the position
// counter as the generation's end so far (changes.Generation.End), and
// that write is a compare-and-set: it matches the generation's row only
// when the row still holds the id this store acquired and the end it
// last wrote. A database that went back under the running writer (a
// restore from a dump or a disk snapshot while the server keeps running)
// shows here even when nothing is written: the row is missing, holds
// another id or an older end, the lease row names another generation, or
// the counter is below the last end written or the highest position
// committed. Renew then writes nothing and returns changes.ErrRestored;
// the caller stops writing and acquires again, which starts a new
// generation after the counter as it now stands, so the restored
// generation's range ends at the restore point and Vouch answers
// restored for cursors past it.
func (s *Store) Renew(ctx context.Context, owner string, ttl time.Duration) (bool, error) {
	s.renewMu.Lock()
	defer s.renewMu.Unlock()
	mine := s.own()
	if !mine.ok {
		return s.renewUnowned(ctx, owner, ttl)
	}
	tx, err := s.lease.BeginTx(ctx, nil)
	if err != nil {
		return false, storeErr(err)
	}
	defer tx.Rollback()
	// The lease row's lock, taken here, is what every position mover
	// takes first: from now until the commit the counter cannot move, and
	// each later statement (READ COMMITTED) sees every commit before it.
	var gen sql.NullInt64
	err = tx.QueryRowContext(ctx, extendLease+` RETURNING (data->>'generation')::bigint`, owner, micros(ttl)).Scan(&gen)
	if errors.Is(err, sql.ErrNoRows) {
		ok, err := exists(ctx, tx, changes.DocLease)
		return false, notSetUpUnless(ok, err)
	}
	if err != nil {
		return false, storeErr(err)
	}
	doc := changes.GenerationDoc(mine.number)
	var (
		n, end sql.NullInt64
		id     sql.NullString
	)
	err = tx.QueryRowContext(ctx, `SELECT (SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk(pq.QuoteLiteral(changes.DocPosition))+`),
		(SELECT data->>'id' FROM `+qualifiedTable+` WHERE `+bk("$1")+`),
		(SELECT (data->>'end')::bigint FROM `+qualifiedTable+` WHERE `+bk("$1")+`)`, doc).Scan(&n, &id, &end)
	if err != nil {
		return false, storeErr(err)
	}
	if !n.Valid {
		return false, changes.ErrNotSetUp
	}
	floor := max(mine.end, s.highest())
	switch {
	case !gen.Valid || gen.Int64 != mine.number:
		return false, wentBack("the lease row records generation %d, this process holds generation %d", gen.Int64, mine.number)
	case !id.Valid || id.String != mine.id:
		return false, wentBack("the row of generation %d (id %s) is missing or holds another id", mine.number, mine.id)
	case !end.Valid || end.Int64 != mine.end:
		return false, wentBack("generation %d records end %d, this process last wrote %d", mine.number, end.Int64, mine.end)
	case n.Int64 < floor:
		return false, wentBack("the position counter is %d, below %d, which this process wrote or committed", n.Int64, floor)
	}
	if n.Int64 != mine.end {
		res, err := tx.ExecContext(ctx, `UPDATE `+qualifiedTable+` SET data = jsonb_set(data, '{end}', to_jsonb($2::bigint))
			WHERE `+bk("$1")+` AND data->>'id' = $3 AND (data->>'end')::bigint = $4`, doc, n.Int64, mine.id, mine.end)
		if err != nil {
			return false, storeErr(err)
		}
		if k, _ := res.RowsAffected(); k != 1 {
			return false, wentBack("generation %d no longer records end %d", mine.number, mine.end)
		}
	}
	if err := tx.Commit(); err != nil {
		return false, storeErr(err)
	}
	mine.end = n.Int64
	s.setOwn(mine)
	return true, nil
}

// wentBack is the error Renew returns when since_changes went back under
// the running writer.
func wentBack(format string, args ...any) error {
	return fmt.Errorf("%w (%s)", changes.ErrRestored, fmt.Sprintf(format, args...))
}

// renewUnowned is Renew for a store that has not acquired a generation
// itself (an owner renewing a lease another store of the same process
// acquired): it extends the lease and records the counter as the lease
// row's generation's end so far, with nothing to compare against.
func (s *Store) renewUnowned(ctx context.Context, owner string, ttl time.Duration) (bool, error) {
	// One statement, so one transaction: the lease is extended and, only
	// when it was, the current generation's row records the position
	// counter as it stands. The row is written only when the counter
	// moved.
	var renewed int
	err := s.lease.QueryRowContext(ctx, `WITH l AS (
			`+extendLease+` RETURNING (data->>'generation')::bigint AS gen),
		u AS (
			UPDATE `+qualifiedTable+` g SET data = jsonb_set(g.data, '{end}', to_jsonb((
				SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk(pq.QuoteLiteral(changes.DocPosition))+`)))
			 FROM l
			 WHERE g.source_table = `+pq.QuoteLiteral(changes.Bookkeeping)+` AND g.scope = '' AND g.doc_id = `+pq.QuoteLiteral(changes.GenerationPrefix)+` || lpad(l.gen::text, `+strconv.Itoa(changes.GenerationDigits)+`, '0')
			   AND (g.data->>'end')::bigint IS DISTINCT FROM (
				SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk(pq.QuoteLiteral(changes.DocPosition))+`))
		SELECT count(*) FROM l`, owner, micros(ttl)).Scan(&renewed)
	if err != nil {
		return false, storeErr(err)
	}
	if renewed == 1 {
		return true, nil
	}
	if ok, err := exists(ctx, s.lease, changes.DocLease); err != nil || !ok {
		return false, notSetUpUnless(ok, err)
	}
	return false, nil
}

// Release implements changes.Store. The row keeps the last owner and the
// generation, for whoever looks at it; an expiry of now frees it.
func (s *Store) Release(ctx context.Context, owner string) error {
	res, err := s.lease.ExecContext(ctx, `UPDATE `+qualifiedTable+` SET data = jsonb_set(data, '{expires}', to_jsonb(`+rfc3339("clock_timestamp()")+`))
		WHERE `+bk(pq.QuoteLiteral(changes.DocLease))+` AND `+leaseLive, owner)
	if err != nil {
		return storeErr(err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return nil
	}
	ok, err := exists(ctx, s.lease, changes.DocLease)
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
	// The counter regression guard. Read under the fence, so no other
	// writer can move the counter until this transaction ends.
	pos, err := counter(ctx, tx, changes.DocPosition)
	if err != nil {
		tx.Rollback()
		return nil, err
	}
	if pos < s.highest() {
		tx.Rollback()
		return nil, changes.ErrRestored
	}
	return &writeTx{s: s, tx: tx, owner: owner}, nil
}

// BeginRead implements changes.Store. The snapshot is taken on the pool,
// which is on the primary (the feeder checks pg_is_in_recovery() on it at
// start): a plan read on a standby could miss what the writer committed.
// It takes no lock on the lease row, so the renewal runs meanwhile.
func (s *Store) BeginRead(ctx context.Context) (changes.ReadTx, error) {
	tx, err := s.db.BeginTx(context.WithoutCancel(ctx), &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, storeErr(err)
	}
	return &readTx{tx: tx, db: s.db}, nil
}

// readTx is the Postgres changes.ReadTx.
type readTx struct {
	tx *sql.Tx
	// db is the pool the transaction came from: a Reader on the same pool
	// reads its rows in this snapshot (snapshotTx).
	db   *sql.DB
	done bool
}

// fail ends the read transaction after a failed statement.
func (r *readTx) fail(err error) error {
	r.tx.Rollback()
	r.done = true
	return storeErr(err)
}

// Get implements changes.Reader.
func (r *readTx) Get(ctx context.Context, docID string) (json.RawMessage, bool, error) {
	if r.done {
		return nil, false, errTxDone
	}
	data, ok, err := getRow(ctx, r.tx, docID)
	if err != nil {
		return nil, false, r.fail(err)
	}
	return data, ok, nil
}

// Lookup implements changes.Reader.
func (r *readTx) Lookup(ctx context.Context, table string, docIDs []string) (map[string]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	if err := lookupAllowed(table); err != nil {
		return nil, err
	}
	out, err := lookupEntries(ctx, r.tx, table, docIDs)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// EntryAny implements changes.Reader.
func (r *readTx) EntryAny(ctx context.Context, table, docID string) (changes.Entry, bool, error) {
	if r.done {
		return changes.Entry{}, false, errTxDone
	}
	if err := lookupAllowed(table); err != nil {
		return changes.Entry{}, false, err
	}
	e, ok, err := entryAny(ctx, r.tx, table, docID)
	if err != nil {
		return changes.Entry{}, false, r.fail(err)
	}
	return e, ok, nil
}

// Children implements changes.Reader.
func (r *readTx) Children(ctx context.Context, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	if err := childrenAllowed(childTable); err != nil {
		return nil, err
	}
	out, err := childEntries(ctx, r.tx, childTable, parentKeys)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// LiveKeys implements changes.Reader.
func (r *readTx) LiveKeys(ctx context.Context, table string, after *string, limit int) ([]string, error) {
	if r.done {
		return nil, errTxDone
	}
	if err := liveKeysAllowed(table, limit); err != nil {
		return nil, err
	}
	out, err := liveKeys(ctx, r.tx, table, after, limit)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// Rollback implements changes.ReadTx.
func (r *readTx) Rollback(context.Context) error {
	if r.done {
		return nil
	}
	r.done = true
	if err := r.tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return redact(err)
	}
	return nil
}

// writeTx is the Postgres changes.WriteTx.
type writeTx struct {
	s     *Store
	tx    *sql.Tx
	owner string
	done  bool
	// last is the last position this transaction reserved; Commit raises
	// the store's guard to it.
	last int64
}

// abort rolls the transaction back after a check refused it.
func (w *writeTx) abort(err error) error {
	w.tx.Rollback()
	w.done = true
	return err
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
		return 0, 0, w.abort(changes.ErrNotSetUp)
	}
	if err != nil {
		return 0, 0, w.fail(ctx, err)
	}
	first = last - int64(n) + 1
	// The counter was read again, after Begin's check: a restore can
	// land between the two.
	if first-1 < w.s.highest() {
		return 0, 0, w.abort(changes.ErrRestored)
	}
	w.last = last
	return first, last, nil
}

// Extend implements changes.WriteTx. The lease row is already locked by
// this transaction, so the statement never waits; it only re-reads the
// lease against the database clock.
func (w *writeTx) Extend(ctx context.Context) error {
	if w.done {
		return errTxDone
	}
	res, err := w.tx.ExecContext(ctx, extendLease, w.owner, micros(w.s.ttl))
	if err != nil {
		return w.fail(ctx, err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return w.abort(changes.ErrLeaseLost)
	}
	return nil
}

// CheckPlan implements changes.WriteTx. Both rows are read in one
// statement. Only a holder of the lease moves either, and this
// transaction holds the lease row's lock, so they cannot move between
// this check and the commit.
func (w *writeTx) CheckPlan(ctx context.Context, position, appliedThrough int64) error {
	if w.done {
		return errTxDone
	}
	row := func(param string) string {
		return `(SELECT (data->>'n')::bigint FROM ` + qualifiedTable + ` WHERE ` + bk(param) + `)`
	}
	var pos, applied sql.NullInt64
	if err := w.tx.QueryRowContext(ctx, `SELECT `+row("$1")+`, `+row("$2"), changes.DocPosition, changes.DocAppliedThrough).Scan(&pos, &applied); err != nil {
		return w.fail(ctx, err)
	}
	if !pos.Valid || !applied.Valid {
		return w.abort(changes.ErrNotSetUp)
	}
	if pos.Int64 != position || applied.Int64 != appliedThrough {
		return w.abort(fmt.Errorf("%w: the plan read position %d and applied_through %d, the table now holds %d and %d",
			changes.ErrStalePlan, position, appliedThrough, pos.Int64, applied.Int64))
	}
	return nil
}

// SetAppliedThrough implements changes.WriteTx.
func (w *writeTx) SetAppliedThrough(ctx context.Context, pos int64) error {
	if w.done {
		return errTxDone
	}
	// The counter is read in the same statement; it includes this
	// transaction's own reservations.
	var cur, top sql.NullInt64
	err := w.tx.QueryRowContext(ctx, `SELECT (data->>'n')::bigint,
		(SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk("$2")+`)
		FROM `+qualifiedTable+` WHERE `+bk("$1")+` FOR UPDATE`, changes.DocAppliedThrough, changes.DocPosition).Scan(&cur, &top)
	if errors.Is(err, sql.ErrNoRows) {
		return w.abort(changes.ErrNotSetUp)
	}
	if err != nil {
		return w.fail(ctx, err)
	}
	if !top.Valid {
		return w.abort(changes.ErrNotSetUp)
	}
	if cur.Valid && pos < cur.Int64 {
		return fmt.Errorf("changes: applied_through cannot move back from %d to %d", cur.Int64, pos)
	}
	if pos > top.Int64 {
		return fmt.Errorf("changes: applied_through cannot move to %d, past the last position handed out (%d)", pos, top.Int64)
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

// Get implements changes.Reader.
func (w *writeTx) Get(ctx context.Context, docID string) (json.RawMessage, bool, error) {
	if w.done {
		return nil, false, errTxDone
	}
	data, ok, err := getRow(ctx, w.tx, docID)
	if err != nil {
		return nil, false, w.fail(ctx, err)
	}
	return data, ok, nil
}

// getRow reads a bookkeeping row's data.
func getRow(ctx context.Context, q txQuerier, docID string) (json.RawMessage, bool, error) {
	var data []byte
	err := q.QueryRowContext(ctx, `SELECT data FROM `+qualifiedTable+` WHERE `+bk("$1"), docID).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return json.RawMessage(data), true, nil
}

// txQuerier is what the shared reads need of a transaction.
type txQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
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

// Remove implements changes.WriteTx.
func (w *writeTx) Remove(ctx context.Context, docID string) error {
	if managed(docID) || slices.Contains(changes.SeedDocs, docID) {
		return fmt.Errorf("changes: bookkeeping row %s is kept by the store and cannot be removed", docID)
	}
	if w.done {
		return errTxDone
	}
	if _, err := w.tx.ExecContext(ctx, `DELETE FROM `+qualifiedTable+` WHERE `+bk("$1"), docID); err != nil {
		return w.fail(ctx, err)
	}
	return nil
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
		return w.abort(changes.ErrLeaseLost)
	}
	w.done = true
	if err := w.tx.Commit(); err != nil {
		return redact(err)
	}
	w.s.raise(w.last)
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
	rows, err := s.db.QueryContext(ctx, `SELECT doc_id, (data->>'start')::bigint, coalesce(data->>'owner', ''), (data->>'at')::timestamptz, coalesce(data->>'id', ''), coalesce((data->>'end')::bigint, 0)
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
			id    string
			end   int64
		)
		if err := rows.Scan(&doc, &start, &owner, &at, &id, &end); err != nil {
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
		out = append(out, changes.Generation{Number: n, ID: id, Start: start.Int64, Owner: owner, At: at.Time, End: end})
	}
	if err := rows.Err(); err != nil {
		return nil, storeErr(err)
	}
	if !seeded {
		return nil, changes.ErrNotSetUp
	}
	return out, nil
}

// Identity implements changes.Store. pg_control_system() is open to every
// role, so the role Since connects as needs no grant for it.
func (s *Store) Identity(ctx context.Context) (string, error) {
	var id string
	if err := s.db.QueryRowContext(ctx, systemIdentifier).Scan(&id); err != nil {
		return "", storeErr(err)
	}
	return id, nil
}

const systemIdentifier = `SELECT system_identifier::text FROM pg_control_system()`

// generationRows is the condition for generation rows.
var generationRows = `source_table = ` + pq.QuoteLiteral(changes.Bookkeeping) + ` AND scope = '' AND doc_id ~ '^generation:[0-9]{20}$'`

// Vouch implements changes.Store. Everything it compares is read in one
// statement, so one snapshot: a generation starting between two reads
// cannot make a good cursor look restored.
//
// A generation's range ends before the lowest start of every later
// generation, not only the next one. In a consistent history the two are
// the same; after the counter was set back by hand under recorded
// generations, the lower bound keeps an older generation from claiming
// positions a newer one handed out again.
func (s *Store) Vouch(ctx context.Context, identity, genID string, pos int64) (string, error) {
	var (
		horizon, counter, start, later sql.NullInt64
		cluster                        string
	)
	row := func(doc string) string {
		return `(SELECT (data->>'n')::bigint FROM ` + qualifiedTable + ` WHERE ` + bk(pq.QuoteLiteral(doc)) + `)`
	}
	err := s.db.QueryRowContext(ctx, `WITH g AS (
			SELECT doc_id, (data->>'start')::bigint AS start FROM `+qualifiedTable+`
			 WHERE `+generationRows+` AND data->>'id' = $1
			 ORDER BY doc_id COLLATE "C" DESC LIMIT 1)
		SELECT `+row(changes.DocPurgeHorizon)+`, `+row(changes.DocPosition)+`, (`+systemIdentifier+`),
			(SELECT start FROM g),
			(SELECT min((data->>'start')::bigint) FROM `+qualifiedTable+`
			  WHERE `+generationRows+` AND doc_id COLLATE "C" > (SELECT doc_id FROM g))`,
		genID).Scan(&horizon, &counter, &cluster, &start, &later)
	if err != nil {
		return "", storeErr(err)
	}
	if !horizon.Valid || !counter.Valid {
		return "", changes.ErrNotSetUp
	}
	// Restored is decided first: against another history, the purge
	// horizon says nothing about the cursor's position.
	if identity != cluster || !start.Valid {
		return changes.ReasonRestored, nil
	}
	// The newest generation runs up to the live counter; an older one up
	// to the next one's start. A counter set back by a restore leaves
	// cursors from the lost stretch beyond either bound.
	end := counter.Int64
	if later.Valid {
		end = min(end, later.Int64-1)
	}
	if pos > end {
		return changes.ReasonRestored, nil
	}
	if pos < horizon.Int64 {
		return changes.ReasonPurged, nil
	}
	return "", nil
}

// entryColumns are the columns of an entry, in the order scanEntry reads.
const entryColumns = `source_table, doc_id, scope, version, coalesce(edits, 0), coalesce(position, 0), coalesce(txn, 0), changed_at, parent, deleted`

// notBookkeeping is the condition every entry read adds: entries only,
// never Since's own bookkeeping rows.
var notBookkeeping = `source_table <> ` + pq.QuoteLiteral(changes.Bookkeeping)

// scanEntries reads rows selected with entryColumns.
func scanEntries(rows *sql.Rows) ([]changes.Entry, error) {
	defer rows.Close()
	var out []changes.Entry
	for rows.Next() {
		var (
			e       changes.Entry
			version sql.NullString
			parent  sql.NullString
			at      sql.NullTime
		)
		if err := rows.Scan(&e.SourceTable, &e.DocID, &e.Scope, &version, &e.Edits, &e.Position, &e.Txn, &at, &parent, &e.Deleted); err != nil {
			return nil, err
		}
		if version.Valid {
			e.Version = &version.String
		}
		if parent.Valid {
			e.Parent = &parent.String
		}
		e.ChangedAt = at.Time
		out = append(out, e)
	}
	return out, rows.Err()
}

// queryEntries runs a select of entryColumns.
func queryEntries(ctx context.Context, q txQuerier, query string, args ...any) ([]changes.Entry, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return scanEntries(rows)
}

// queryEntries runs a select of entryColumns in the transaction.
func (w *writeTx) queryEntries(ctx context.Context, query string, args ...any) ([]changes.Entry, error) {
	if w.done {
		return nil, errTxDone
	}
	out, err := queryEntries(ctx, w.tx, query, args...)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

func lookupAllowed(table string) error {
	if table == changes.Bookkeeping {
		return errors.New("changes: Lookup reads entries, not bookkeeping rows")
	}
	return nil
}

func childrenAllowed(table string) error {
	if table == changes.Bookkeeping {
		return errors.New("changes: Children reads entries, not bookkeeping rows")
	}
	return nil
}

// lookupEntries reads live entries by doc id. The partial unique index on
// live rows answers it.
func lookupEntries(ctx context.Context, q txQuerier, table string, docIDs []string) (map[string]changes.Entry, error) {
	out := make(map[string]changes.Entry, len(docIDs))
	if len(docIDs) == 0 {
		return out, nil
	}
	list, err := queryEntries(ctx, q, `SELECT `+entryColumns+` FROM `+qualifiedTable+`
		WHERE source_table = $1 AND doc_id = ANY($2::text[]) AND NOT deleted`, table, pq.Array(docIDs))
	if err != nil {
		return nil, err
	}
	for _, e := range list {
		out[e.DocID] = e
	}
	return out, nil
}

// entryAnyQuery selects, per document, its live entry when there is one,
// else its newest deleted entry: the primary key (source_table, doc_id,
// scope) answers it. $1 is the table, $2 the doc ids as a text array.
var entryAnyQuery = `SELECT DISTINCT ON (doc_id) ` + entryColumns + entryAnyFrom

// entryAnyFrom is entryAnyQuery after its select list.
var entryAnyFrom = ` FROM ` + qualifiedTable + `
		WHERE source_table = $1 AND doc_id = ANY($2::text[])
		ORDER BY doc_id, deleted, position DESC`

// entryAny reads one document's entry whatever its deleted flag.
func entryAny(ctx context.Context, q txQuerier, table, docID string) (changes.Entry, bool, error) {
	list, err := queryEntries(ctx, q, entryAnyQuery, table, pq.Array([]string{docID}))
	if err != nil || len(list) == 0 {
		return changes.Entry{}, false, err
	}
	return list[0], true, nil
}

// childEntries reads the children of many parents in one query, on the
// (source_table, parent) index. Per document it returns the live row, else
// the newest deleted row when that lies above applied_through and the
// document has no live row at all (a move an interrupted attempt left half
// done).
func childEntries(ctx context.Context, q txQuerier, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if len(parentKeys) == 0 {
		return nil, nil
	}
	return queryEntries(ctx, q, `SELECT DISTINCT ON (source_table, doc_id) `+entryColumns+` FROM `+qualifiedTable+` AS c
		WHERE source_table = $1 AND parent = ANY($2::text[])
		  AND (NOT deleted OR (position > (SELECT (data->>'n')::bigint FROM `+qualifiedTable+` WHERE `+bk("$3")+`)
		       AND NOT EXISTS (SELECT 1 FROM `+qualifiedTable+` AS l WHERE l.source_table = c.source_table AND l.doc_id = c.doc_id AND NOT l.deleted)))
		ORDER BY source_table, doc_id, deleted, position DESC`, childTable, pq.Array(parentKeys), changes.DocAppliedThrough)
}

// Lookup implements changes.Reader.
func (w *writeTx) Lookup(ctx context.Context, table string, docIDs []string) (map[string]changes.Entry, error) {
	if w.done {
		return nil, errTxDone
	}
	if err := lookupAllowed(table); err != nil {
		return nil, err
	}
	out, err := lookupEntries(ctx, w.tx, table, docIDs)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// EntryAny implements changes.Reader.
func (w *writeTx) EntryAny(ctx context.Context, table, docID string) (changes.Entry, bool, error) {
	if w.done {
		return changes.Entry{}, false, errTxDone
	}
	if err := lookupAllowed(table); err != nil {
		return changes.Entry{}, false, err
	}
	e, ok, err := entryAny(ctx, w.tx, table, docID)
	if err != nil {
		return changes.Entry{}, false, w.fail(ctx, err)
	}
	return e, ok, nil
}

// Children implements changes.Reader.
func (w *writeTx) Children(ctx context.Context, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if w.done {
		return nil, errTxDone
	}
	if err := childrenAllowed(childTable); err != nil {
		return nil, err
	}
	out, err := childEntries(ctx, w.tx, childTable, parentKeys)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// LiveKeys implements changes.Reader.
func (w *writeTx) LiveKeys(ctx context.Context, table string, after *string, limit int) ([]string, error) {
	if w.done {
		return nil, errTxDone
	}
	if err := liveKeysAllowed(table, limit); err != nil {
		return nil, err
	}
	out, err := liveKeys(ctx, w.tx, table, after, limit)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// LiveTables implements changes.Reader.
func (w *writeTx) LiveTables(ctx context.Context, except []string) ([]changes.LiveTable, error) {
	if w.done {
		return nil, errTxDone
	}
	out, err := liveTables(ctx, w.tx, except)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// LiveTables implements changes.Reader.
func (r *readTx) LiveTables(ctx context.Context, except []string) ([]changes.LiveTable, error) {
	if r.done {
		return nil, errTxDone
	}
	out, err := liveTables(ctx, r.tx, except)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// liveTables counts the live entries of the tables outside except, never
// those of the bookkeeping rows.
func liveTables(ctx context.Context, q txQuerier, except []string) ([]changes.LiveTable, error) {
	skip := append(slices.Clone(except), changes.Bookkeeping)
	rows, err := q.QueryContext(ctx, `SELECT source_table, count(*), count(parent) FROM `+qualifiedTable+
		` WHERE NOT deleted AND source_table <> ALL($1::text[]) GROUP BY source_table ORDER BY source_table`, pq.Array(skip))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []changes.LiveTable
	for rows.Next() {
		var lt changes.LiveTable
		if err := rows.Scan(&lt.Table, &lt.Live, &lt.Parented); err != nil {
			return nil, err
		}
		out = append(out, lt)
	}
	return out, rows.Err()
}

func liveKeysAllowed(table string, limit int) error {
	if table == changes.Bookkeeping {
		return errors.New("changes: LiveKeys reads entries, not bookkeeping rows")
	}
	if limit < 1 {
		return fmt.Errorf("changes: LiveKeys limit %d", limit)
	}
	return nil
}

// liveKeys pages the live entries of a table by doc id, on the partial
// unique index of live rows. The order is the doc_id column's, which only
// has to be stable from one page to the next.
func liveKeys(ctx context.Context, q txQuerier, table string, after *string, limit int) ([]string, error) {
	query := `SELECT doc_id FROM ` + qualifiedTable + ` WHERE source_table = $1 AND NOT deleted`
	args := []any{table}
	if after != nil {
		query += ` AND doc_id > $2`
		args = append(args, *after)
	}
	query += fmt.Sprintf(` ORDER BY doc_id LIMIT %d`, limit)
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]string, 0, limit)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// ScopedChildren implements changes.WriteTx.
func (w *writeTx) ScopedChildren(ctx context.Context, childTable string, limit int) ([]changes.Entry, error) {
	if limit < 1 {
		return nil, fmt.Errorf("changes: ScopedChildren limit %d", limit)
	}
	if childTable == changes.Bookkeeping {
		return nil, errors.New("changes: ScopedChildren reads entries, not bookkeeping rows")
	}
	return w.queryEntries(ctx, `SELECT `+entryColumns+` FROM `+qualifiedTable+`
		WHERE source_table = $1 AND parent IS NOT NULL AND scope <> '' AND NOT deleted
		ORDER BY doc_id LIMIT $2`, childTable, limit)
}

// entryRow is an entry as the JSON Upsert sends; jsonb_to_recordset turns
// it back into typed columns, so a batch of any size is one parameter.
type entryRow struct {
	SourceTable string  `json:"source_table"`
	DocID       string  `json:"doc_id"`
	Scope       string  `json:"scope"`
	Version     *string `json:"version"`
	Edits       int64   `json:"edits"`
	Position    int64   `json:"position"`
	Txn         int64   `json:"txn"`
	ChangedAt   *string `json:"changed_at"`
	Parent      *string `json:"parent"`
	Deleted     bool    `json:"deleted"`
	Ord         int     `json:"ord"`
}

// Upsert implements changes.WriteTx. One INSERT cannot touch the same row
// twice, so entries are sent in runs without a repeated primary key; the
// runs go in order, which keeps the caller's order where it matters.
func (w *writeTx) Upsert(ctx context.Context, entries []changes.Entry) error {
	for len(entries) > 0 {
		n := distinctRun(entries)
		if err := w.upsertRun(ctx, entries[:n]); err != nil {
			return err
		}
		entries = entries[n:]
	}
	return nil
}

// distinctRun is the length of the longest prefix of entries with no
// primary key twice.
func distinctRun(entries []changes.Entry) int {
	type pk struct{ table, doc, scope string }
	seen := make(map[pk]bool, len(entries))
	for i, e := range entries {
		k := pk{e.SourceTable, e.DocID, e.Scope}
		if seen[k] {
			return i
		}
		seen[k] = true
	}
	return len(entries)
}

func (w *writeTx) upsertRun(ctx context.Context, entries []changes.Entry) error {
	if w.done {
		return errTxDone
	}
	rows := make([]entryRow, len(entries))
	for i, e := range entries {
		if e.SourceTable == changes.Bookkeeping || e.SourceTable == "" {
			return fmt.Errorf("changes: Upsert of an entry with source_table %q", e.SourceTable)
		}
		r := entryRow{SourceTable: e.SourceTable, DocID: e.DocID, Scope: e.Scope, Version: e.Version, Edits: e.Edits,
			Position: e.Position, Txn: e.Txn, Parent: e.Parent, Deleted: e.Deleted, Ord: i}
		if !e.ChangedAt.IsZero() {
			at := e.ChangedAt.UTC().Format(time.RFC3339Nano)
			r.ChangedAt = &at
		}
		rows[i] = r
	}
	data, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	// ORDER BY ord keeps the caller's order for the index writes, so two
	// writers can never lock the same rows in opposite orders.
	_, err = w.tx.ExecContext(ctx, `INSERT INTO `+qualifiedTable+` (source_table, doc_id, scope, version, edits, position, txn, changed_at, parent, deleted)
		SELECT source_table, doc_id, scope, version, edits, position, txn, changed_at, parent, deleted
		  FROM jsonb_to_recordset($1::jsonb) AS x(source_table text, doc_id text, scope text, version text, edits integer,
		       position bigint, txn bigint, changed_at timestamptz, parent text, deleted boolean, ord integer)
		 ORDER BY ord
		ON CONFLICT (source_table, doc_id, scope) DO UPDATE SET
		  version = EXCLUDED.version, edits = EXCLUDED.edits, position = EXCLUDED.position, txn = EXCLUDED.txn,
		  changed_at = EXCLUDED.changed_at, parent = EXCLUDED.parent, deleted = EXCLUDED.deleted`, string(data))
	if err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// MarkDeleted implements changes.WriteTx.
func (w *writeTx) MarkDeleted(ctx context.Context, table, docID, scope string, position, txn int64, at time.Time) error {
	if w.done {
		return errTxDone
	}
	if table == changes.Bookkeeping {
		return errors.New("changes: MarkDeleted of a bookkeeping row")
	}
	_, err := w.tx.ExecContext(ctx, `UPDATE `+qualifiedTable+` SET deleted = true, position = $4, txn = $5, changed_at = $6, edits = coalesce(edits, 0) + 1
		WHERE source_table = $1 AND doc_id = $2 AND scope = $3 AND NOT deleted`, table, docID, scope, position, txn, at)
	if err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// MarkTableDeleted implements changes.WriteTx. The rows are picked and
// locked first, so the reservation is exactly as large as the rows marked
// and the counter keeps no gap.
func (w *writeTx) MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (n int, first, last int64, err error) {
	if w.done {
		return 0, 0, 0, errTxDone
	}
	if limit < 1 {
		return 0, 0, 0, fmt.Errorf("changes: MarkTableDeleted limit %d", limit)
	}
	if table == changes.Bookkeeping {
		return 0, 0, 0, errors.New("changes: MarkTableDeleted of the bookkeeping rows")
	}
	rows, err := w.tx.QueryContext(ctx, `SELECT doc_id, scope FROM `+qualifiedTable+`
		WHERE source_table = $1 AND NOT deleted ORDER BY doc_id LIMIT $2 FOR UPDATE`, table, limit)
	if err != nil {
		return 0, 0, 0, w.fail(ctx, err)
	}
	var docs, scopes []string
	for rows.Next() {
		var d, s string
		if err := rows.Scan(&d, &s); err != nil {
			rows.Close()
			return 0, 0, 0, w.fail(ctx, err)
		}
		docs, scopes = append(docs, d), append(scopes, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, 0, 0, w.fail(ctx, err)
	}
	if len(docs) == 0 {
		return 0, 0, 0, nil
	}
	first, last, err = w.NextPositions(ctx, len(docs))
	if err != nil {
		return 0, 0, 0, err
	}
	if txn <= 0 {
		txn = first
	}
	_, err = w.tx.ExecContext(ctx, `UPDATE `+qualifiedTable+` AS c SET deleted = true, position = $2 + p.i - 1, txn = $3, changed_at = $4, edits = coalesce(c.edits, 0) + 1
		FROM unnest($5::text[], $6::text[]) WITH ORDINALITY AS p(doc_id, scope, i)
		WHERE c.source_table = $1 AND c.doc_id = p.doc_id AND c.scope = p.scope`,
		table, first, txn, at, pq.Array(docs), pq.Array(scopes))
	if err != nil {
		return 0, 0, 0, w.fail(ctx, err)
	}
	return len(docs), first, last, nil
}

// The read side of pull: Page and HasChanges (changes.PageSource), on the
// pool for the Store and inside the snapshot for a readTx.

var (
	_ changes.PageSource = (*Store)(nil)
	_ changes.PageSource = (*readTx)(nil)
)

// Page implements changes.PageSource on the pool.
func (s *Store) Page(ctx context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	out, err := pageEntries(ctx, s.db, scopes, after, upTo, limit, skipDeleted)
	return out, storeErr(err)
}

// HasChanges implements changes.PageSource on the pool.
func (s *Store) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	ok, err := hasChanges(ctx, s.db, scopes, after, upTo)
	return ok, storeErr(err)
}

// Page implements changes.PageSource in the read transaction's snapshot.
func (r *readTx) Page(ctx context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	out, err := pageEntries(ctx, r.tx, scopes, after, upTo, limit, skipDeleted)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// HasChanges implements changes.PageSource in the read transaction's
// snapshot.
func (r *readTx) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	if r.done {
		return false, errTxDone
	}
	ok, err := hasChanges(ctx, r.tx, scopes, after, upTo)
	if err != nil {
		return false, r.fail(err)
	}
	return ok, nil
}

// pageKeys drops ScopeNone (no device holds it, and it is the scope of the
// bookkeeping rows) and repeats, and sorts what is left.
func pageKeys(scopes []string) []string {
	keys := make([]string, 0, len(scopes))
	for _, k := range scopes {
		if k != changes.ScopeNone {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// afterCondition is the condition "after `after`" for the entries of one
// scope key, in terms of the parameters named. The scope key is the same
// for every row of the branch, so its comparison with after.Scope is made
// here; what is left keeps position as the leading condition, which the
// (scope, position) index answers. Doc ids compare byte by byte, as
// changes.ComparePositions does, whatever the database's collation.
//
// doc names the parameter holding after.DocID; it is called only for the
// branch whose key equals after.Scope, so the parameter is bound only when
// a branch uses it (Postgres refuses a parameter it cannot type).
func afterCondition(key string, after changes.Position, pos string, doc func() string) string {
	switch c := strings.Compare(key, after.Scope); {
	case c > 0:
		return `position >= ` + pos
	case c < 0:
		return `position > ` + pos
	}
	return `position >= ` + pos + ` AND (position > ` + pos + ` OR doc_id COLLATE "C" > ` + doc() + `)`
}

// docParam returns a function binding after.DocID as the next parameter
// of args, once.
func docParam(args *[]any, doc string) func() string {
	name := ""
	return func() string {
		if name == "" {
			*args = append(*args, doc)
			name = fmt.Sprintf("$%d", len(*args))
		}
		return name
	}
}

// pageColumns are the raw columns each branch of the page query selects.
const pageColumns = `source_table, doc_id, scope, version, edits, position, txn, changed_at, parent, deleted`

// pageEntries is one query: a branch per scope key, each reading its key's
// next entries in position order on the (scope, position) index and
// stopping at limit, merged and cut to limit by (position, scope, doc_id).
// A single condition over all the keys would let the planner walk the
// position index across every scope in the table; a branch per key never
// reads another key's entries.
func pageEntries(ctx context.Context, q txQuerier, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	keys := pageKeys(scopes)
	if len(keys) == 0 || limit < 1 || upTo <= after.Pos && after.Scope == changes.ScopeAfterAll {
		return nil, nil
	}
	args := []any{after.Pos, upTo, limit}
	doc := docParam(&args, after.DocID)
	live := ""
	if skipDeleted {
		live = ` AND NOT deleted`
	}
	branches := make([]string, len(keys))
	for i, k := range keys {
		args = append(args, k)
		key := fmt.Sprintf("$%d", len(args))
		branches[i] = fmt.Sprintf(`(SELECT %s FROM %s WHERE scope = %s AND %s AND position <= $2%s ORDER BY position, doc_id COLLATE "C" LIMIT $3)`,
			pageColumns, qualifiedTable, key, afterCondition(k, after, "$1", doc), live)
	}
	query := `SELECT ` + entryColumns + ` FROM (` + strings.Join(branches, ` UNION ALL `) + `) AS x
		ORDER BY position, scope COLLATE "C", doc_id COLLATE "C" LIMIT $3`
	return queryEntries(ctx, q, query, args...)
}

// hasChanges asks, per scope key, whether one entry lies after `after` and
// up to upTo: an index probe each, in one statement.
func hasChanges(ctx context.Context, q txQuerier, scopes []string, after changes.Position, upTo int64) (bool, error) {
	keys := pageKeys(scopes)
	if len(keys) == 0 || upTo < after.Pos {
		return false, nil
	}
	args := []any{after.Pos, upTo}
	doc := docParam(&args, after.DocID)
	probes := make([]string, len(keys))
	for i, k := range keys {
		args = append(args, k)
		key := fmt.Sprintf("$%d", len(args))
		probes[i] = fmt.Sprintf(`EXISTS (SELECT 1 FROM %s WHERE scope = %s AND %s AND position <= $2)`,
			qualifiedTable, key, afterCondition(k, after, "$1", doc))
	}
	var ok bool
	err := q.QueryRowContext(ctx, `SELECT `+strings.Join(probes, ` OR `), args...).Scan(&ok)
	return ok, err
}

// snapshotTx returns the transaction of the read transaction in ctx when
// it runs on db: the pull's rows are then read in the snapshot its entries
// were read in. nil otherwise.
func snapshotTx(ctx context.Context, db *sql.DB) *readTx {
	rt, ok := changes.ReadTxFrom(ctx).(*readTx)
	if !ok || rt.done || rt.db != db {
		return nil
	}
	return rt
}

// guarded runs a query in the snapshot under a savepoint and hands its
// rows to read. A failed statement aborts a Postgres transaction; the
// savepoint confines the failure to this statement, so a key that cannot
// match its column's type (which the caller retries key by key) does not
// end the pull's transaction.
func (r *readTx) guarded(ctx context.Context, q string, args []any, read func(*sql.Rows) error) error {
	if _, err := r.tx.ExecContext(ctx, `SAVEPOINT since_read`); err != nil {
		return r.fail(err)
	}
	rows, err := r.tx.QueryContext(ctx, q, args...)
	if err == nil {
		err = read(rows)
		rows.Close()
	}
	if err != nil {
		if _, rerr := r.tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT since_read`); rerr != nil {
			r.fail(rerr)
		}
		return err
	}
	if _, err := r.tx.ExecContext(ctx, `RELEASE SAVEPOINT since_read`); err != nil {
		return r.fail(err)
	}
	return nil
}

// EntriesAfter returns at most limit entries with a position in (after,
// upTo], in position order, of every scope and deleted ones too: the
// stream a local copy of since_changes tails. It reads the position index.
func (s *Store) EntriesAfter(ctx context.Context, after, upTo int64, limit int) ([]changes.Entry, error) {
	if limit < 1 || upTo <= after {
		return nil, nil
	}
	out, err := queryEntries(ctx, s.db, `SELECT `+entryColumns+` FROM `+qualifiedTable+`
		WHERE position > $1 AND position <= $2 AND `+notBookkeeping+`
		ORDER BY position, scope COLLATE "C", doc_id COLLATE "C" LIMIT $3`, after, upTo, limit)
	return out, storeErr(err)
}

// KeyColumns returns the primary key columns of a table of the synced
// schema, in key order, whether or not it is configured: pull names the
// key of each delete of a table removed from the configuration with them
// (engine.KeyColumnSource). ok is false when the table, or its primary
// key, does not exist.
func (s *Store) KeyColumns(ctx context.Context, table string) ([]string, bool, error) {
	if s.schema == "" {
		return nil, false, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT a.attname
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
		WHERE i.indisprimary AND n.nspname = $1 AND c.relname = $2
		ORDER BY k.ord`, s.schema, table)
	if err != nil {
		return nil, false, storeErr(err)
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, false, storeErr(err)
		}
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		return nil, false, storeErr(err)
	}
	return cols, len(cols) > 0, nil
}
