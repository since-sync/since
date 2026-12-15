// Package sqlserver is the SQL Server connector (docs/design/sqlserver.md).
// This file implements changes.Store on since.since_changes: the writer
// lease with its generations, the fence every write transaction passes,
// the position counter and its regression guard, and the bookkeeping rows
// (design sections 2 and 3).
//
// The store runs on database/sql with github.com/microsoft/go-mssqldb.
// Fencing needs three things from the driver, and database/sql gives all
// three: every statement of a write transaction runs in one server
// transaction on one connection (sql.Tx pins it), statements run in the
// order they are issued, and a lost connection surfaces as an error rather
// than a silent reconnect. The fence itself lives in T-SQL and the time in
// the database (SYSUTCDATETIME()), so nothing depends on the client's
// clock.
//
// Pooled connections keep the session settings of their last user, so
// every use of a connection sets them again first (sessionSettings), in a
// batch of its own: a SET inside a parameterized statement runs in
// sp_executesql and is undone when that statement ends.
package sqlserver

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector"
)

var _ changes.Store = (*Store)(nil)

// Store is the SQL Server changes.Store.
type Store struct {
	// db is the pool on the primary: the write and read transactions run
	// on it, and so do the pulls. lease runs Acquire, Renew and Release on
	// a connection of its own, so a renewal never queues behind pulls; it
	// may be db.
	db, lease *sql.DB
	// ttl is how far Begin, Extend and Commit extend the lease. Acquire
	// and Renew take their own ttl from the caller.
	ttl time.Duration
	// schema is the synced tables' schema, where KeyColumns looks; empty
	// knows no key columns.
	schema string

	// KillIdle lets Acquire end the session of a writer that hangs inside
	// a transaction holding the lease row (design 3.5). Off by default: it
	// needs the optional VIEW SERVER STATE and ALTER ANY CONNECTION, and
	// without them the standby names the session and the KILL line once.
	KillIdle bool
	// Log receives what an operator should know about takeovers; nil is
	// slog.Default().
	Log *slog.Logger
	// AcquireWait bounds how long BeginRead waits for a pool connection
	// before it answers connector.ErrBusy; zero is readAcquireWait.
	AcquireWait time.Duration

	mu sync.Mutex
	// high is the highest position this store has seen committed, or the
	// counter at its last Acquire: a counter found below it means the
	// database went back under a running writer (changes.ErrRestored).
	high int64
	// gens is the generation each owner acquired through this store; the
	// fence compares it as well as the owner, so a transaction begun under
	// an older generation can never commit.
	gens map[string]int64
	// killLogged is set once the standby has said it cannot end a hung
	// writer's session.
	killLogged bool
}

// NewStore returns a store on db, with lease (nil: db) for the lease
// operations. leaseTTL is how long a write transaction's fence extends the
// lease for; it is normally the configured lease length, the same value
// given to Acquire and Renew. schema is the synced tables' schema (empty:
// KeyColumns knows none).
func NewStore(db, lease *sql.DB, leaseTTL time.Duration, schema string) *Store {
	if lease == nil {
		lease = db
	}
	return &Store{db: db, lease: lease, ttl: leaseTTL, schema: schema, gens: map[string]int64{}}
}

func (s *Store) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

func (s *Store) highest() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.high
}

func (s *Store) raise(pos int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.high = max(s.high, pos)
}

// accept records an acquisition: the guard starts at the counter the new
// generation starts after, and the fence compares the generation.
func (s *Store) accept(owner string, gen, pos int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.high = pos
	s.gens[owner] = gen
}

func (s *Store) generation(owner string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gens[owner]
}

// appFeed is the start of the app name of the connections the feed and its
// store run on; FeedAppName completes it with the database. A standby ends
// a hung writer's session only when it carries exactly this name (design
// 3.5), so it never touches another deployment's writer.
const appFeed = "since-feed"

// FeedAppName is the app name of the feed's connections to database db.
func FeedAppName(db string) string { return appFeed + " " + db }

// qualifiedTable is the change table.
const qualifiedTable = "since.since_changes"

// lit is the varbinary literal of the UTF-8 bytes of s: how since_changes
// holds its text columns (design 2.2).
func lit(s string) string { return "0x" + strings.ToUpper(hex.EncodeToString([]byte(s))) }

// vb is s as a varbinary parameter. The slice is never nil, so an empty
// string is an empty value, not NULL.
func vb(s string) []byte {
	b := make([]byte, len(s))
	copy(b, s)
	return b
}

// bookkeepingLit is the source_table of the bookkeeping rows.
var bookkeepingLit = lit(changes.Bookkeeping)

// bk is the WHERE clause of one bookkeeping row; doc is a varbinary
// expression. It names the whole since_changes_pk key, so every lookup is
// one index probe.
func bk(doc string) string {
	return "source_table = " + bookkeepingLit + " AND scope = 0x AND doc_id = " + doc
}

// bkOf is bk of a fixed doc id.
func bkOf(doc string) string { return bk(lit(doc)) }

// generationRows is the condition of the generation rows: a range on
// doc_id (the prefix, then the next byte) and the exact shape.
var generationRows = "source_table = " + bookkeepingLit + " AND scope = 0x" +
	" AND doc_id >= " + lit(changes.GenerationPrefix) +
	" AND doc_id < " + lit(strings.TrimSuffix(changes.GenerationPrefix, ":")+";") +
	" AND DATALENGTH(doc_id) = " + strconv.Itoa(len(changes.GenerationPrefix)+changes.GenerationDigits) +
	" AND SUBSTRING(CAST(doc_id AS varchar(64)), " + strconv.Itoa(len(changes.GenerationPrefix)+1) + ", " +
	strconv.Itoa(changes.GenerationDigits) + ") NOT LIKE '%[^0-9]%'"

// generationNumber is a generation row's number, from its doc id. TRY_CAST,
// because the server may compute it before it filters out other rows.
var generationNumber = "TRY_CAST(SUBSTRING(CAST(doc_id AS varchar(64)), " + strconv.Itoa(len(changes.GenerationPrefix)+1) + ", " +
	strconv.Itoa(changes.GenerationDigits) + ") AS bigint)"

// counterOf reads the {"n"} of a bookkeeping row as a scalar subquery.
func counterOf(doc string) string {
	return "(SELECT TRY_CAST(JSON_VALUE(data, '$.n') AS bigint) FROM " + qualifiedTable + " WHERE " + bkOf(doc) + ")"
}

// Times in the bookkeeping rows are RFC 3339 UTC with an explicit Z
// (design 12.1): CONVERT style 127 writes a datetime2 without one, and the
// shared bookkeeping JSON is parsed as RFC 3339, which needs a zone.
const nowZ = "CONVERT(varchar(30), CAST(SYSUTCDATETIME() AS datetime2(6)), 127) + 'Z'"

// expiresIn is now plus the milliseconds in param, as a bookkeeping time.
func expiresIn(param string) string {
	return "CONVERT(varchar(30), CAST(DATEADD(millisecond, " + param + ", SYSUTCDATETIME()) AS datetime2(6)), 127) + 'Z'"
}

// expiresAt reads the lease's expiry; a missing or malformed one is NULL.
const expiresAt = "TRY_CONVERT(datetime2, JSON_VALUE(data, '$.expires'), 127)"

// ownerIs compares the lease's owner exactly, whatever the database's
// collation says about case.
func ownerIs(param string) string {
	return "JSON_VALUE(data, '$.owner') COLLATE Latin1_General_BIN2 = " + param
}

// leaseLive is the condition of owner's live lease, of generation @gen
// when it is not 0 (a store that has not acquired fences on the owner
// alone).
var leaseLive = ownerIs("@owner") +
	" AND (@gen = 0 OR TRY_CAST(JSON_VALUE(data, '$.generation') AS bigint) = @gen)" +
	" AND " + expiresAt + " > SYSUTCDATETIME()"

// leaseFree is the condition of a lease anyone may take: no owner, owner's
// own, or expired.
var leaseFree = "(JSON_VALUE(data, '$.owner') IS NULL OR " + ownerIs("@owner") +
	" OR " + expiresAt + " IS NULL OR " + expiresAt + " <= SYSUTCDATETIME())"

// extendLease is the fence (design 3.2): it extends owner's live lease by
// @ttl milliseconds and affects no row when owner does not hold one. Its
// exclusive lock on the lease row is held until the transaction ends.
//
// HOLDLOCK keeps the lock on the row's key in since_changes_pk as well.
// Every statement on the lease row finds it through that index: it locks
// the index key first, then the row. Without the hint the writer holds
// only the row, so a standby's Acquire (or an operator's UPDATE) takes the
// index key and queues on the row, and the writer's next Extend then
// queues on the index key behind it: the standby's lock timeout breaks
// the wait, a second later, after the lease may have run out, or the
// server picks a deadlock victim. Holding both, the writer makes everyone
// else wait at the first lock while holding none.
var extendLease = "UPDATE " + qualifiedTable + " WITH (HOLDLOCK) SET data = JSON_MODIFY(data, '$.expires', " + expiresIn("@ttl") + ")" +
	" WHERE " + bkOf(changes.DocLease) + " AND " + leaseLive

// ms is a duration in whole milliseconds, at least 1, within an int.
func ms(d time.Duration) int64 { return min(max(d.Milliseconds(), 1), 1<<31-1) }

// sessionSettings is the batch every use of a connection begins with
// (design 2.3 and 12.1): the ANSI options filtered indexes need, the lock
// wait, XACT_ABORT, the deadlock priority and row counts. lockWait is in
// milliseconds (-1 waits for ever).
func sessionSettings(lockWait int64, xactAbort bool) string {
	abort := "OFF"
	if xactAbort {
		abort = "ON"
	}
	return "SET ANSI_NULLS ON; SET ANSI_PADDING ON; SET ANSI_WARNINGS ON; SET ARITHABORT ON; " +
		"SET CONCAT_NULL_YIELDS_NULL ON; SET QUOTED_IDENTIFIER ON; SET NUMERIC_ROUNDABORT OFF; " +
		"SET NOCOUNT OFF; SET DEADLOCK_PRIORITY NORMAL; " +
		"SET LOCK_TIMEOUT " + strconv.FormatInt(lockWait, 10) + "; SET XACT_ABORT " + abort + ";"
}

// readLockWait bounds the lock waits of reads: a snapshot read takes no row
// locks, only schema stability, which only DDL holds.
const readLockWait = 5000

// beginTx begins a transaction at iso on db and sets the session first.
// The transaction outlives ctx (database/sql rolls back a transaction when
// the context it began under ends); each statement brings its own.
// Write transactions run with XACT_ABORT ON, so any error rolls the whole
// transaction back on the server, as Postgres aborts one.
func beginTx(ctx context.Context, db *sql.DB, iso sql.IsolationLevel, lockWait int64, xactAbort bool) (*sql.Tx, error) {
	tx, err := db.BeginTx(context.WithoutCancel(ctx), &sql.TxOptions{Isolation: iso})
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, sessionSettings(lockWait, xactAbort)); err != nil {
		tx.Rollback()
		return nil, err
	}
	return tx, nil
}

// newGenerationID returns a random 64-bit generation id in hex.
func newGenerationID() (string, error) {
	var b [changes.GenerationIDLength / 2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("changes: generation id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// errNotSetUp is changes.ErrNotSetUp with the SQL Server instruction.
var errNotSetUp = changes.NotSetUp("run `since setup` and apply the T-SQL it prints with sqlcmd, as a database owner")

// errNoSnapshot is a database without snapshot isolation, which setup turns
// on: it matches changes.ErrNotSetUp and names the line.
var errNoSnapshot = changes.NotSetUp("snapshot isolation is off: run `ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON;` " +
	"as a database owner, or apply the output of `since setup` again")

// notSetUp reports whether err means the since schema or table is missing.
func notSetUp(err error) bool { return errorNumber(err) == errInvalidObject }

// storeErr turns a missing table into changes.ErrNotSetUp, a database
// without snapshot isolation into its setup error, a snapshot a DDL
// statement invalidated into changes.ErrSnapshotTooOld (pull answers it as
// a waiting page, design 6.1), and redacts the rest.
func storeErr(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, changes.ErrNotSetUp) || errors.Is(err, connector.ErrBusy) {
		return err
	}
	switch errorNumber(err) {
	case errInvalidObject:
		return errNotSetUp
	case errSnapshotNotAllowd:
		return errNoSnapshot
	case errSnapshotDDL:
		return fmt.Errorf("%w (%v)", changes.ErrSnapshotTooOld, classify(err))
	}
	return fmt.Errorf("changes: since_changes: %w", classify(err))
}

// querier is what the shared reads need of a transaction.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// exists reports whether a bookkeeping row is there. It is asked only
// after a statement matched no row, to tell "not set up" from "not
// allowed".
func exists(ctx context.Context, q querier, doc string) (bool, error) {
	var n int
	err := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+qualifiedTable+" WHERE "+bk("@doc"), sql.Named("doc", vb(doc))).Scan(&n)
	return n > 0, storeErr(err)
}

func notSetUpUnless(ok bool, err error) error {
	if err != nil {
		return err
	}
	if !ok {
		return errNotSetUp
	}
	return nil
}

// counter reads the {"n": int} of a bookkeeping row on q.
func counter(ctx context.Context, q querier, doc string) (int64, error) {
	var n sql.NullInt64
	err := q.QueryRowContext(ctx, "SELECT TRY_CAST(JSON_VALUE(data, '$.n') AS bigint) FROM "+qualifiedTable+" WHERE "+bk("@doc"),
		sql.Named("doc", vb(doc))).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, errNotSetUp
	}
	if err != nil {
		return 0, storeErr(err)
	}
	if !n.Valid {
		return 0, fmt.Errorf("changes: bookkeeping row %s has no n", doc)
	}
	return n.Int64, nil
}

// parseTime reads a bookkeeping time (RFC 3339 with a zone).
func parseTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

// acquireLockWait bounds how long Acquire waits for the lease row's lock
// (design 3.3). The lock is held by a running write transaction, whose
// owner by definition still holds the lease; waiting out the whole
// transaction would only stall a standby, which tries again later.
const acquireLockWait = 1000

// Acquire implements changes.Store (design 3.3). It is one transaction
// under SET LOCK_TIMEOUT 1000: the free-or-mine update of the lease with
// the next generation number, the read of the counter and the insert of
// the generation row. Error 1222 (lock timeout) means a write transaction
// holds the row, so its owner holds the lease: the answer is no, unless
// KillIdle is set and that writer has hung, in which case its session is
// ended and the acquisition tried once more.
func (s *Store) Acquire(ctx context.Context, owner string, ttl time.Duration) (changes.Lease, bool, error) {
	id, err := newGenerationID()
	if err != nil {
		return changes.Lease{}, false, err
	}
	for attempt := 0; ; attempt++ {
		lease, ok, err := s.acquire(ctx, owner, ttl, id)
		if errorNumber(err) != errLockTimeout {
			return lease, ok, err
		}
		if attempt > 0 || !s.endIdleWriter(ctx, ttl) {
			return changes.Lease{}, false, nil
		}
	}
}

func (s *Store) acquire(ctx context.Context, owner string, ttl time.Duration, id string) (changes.Lease, bool, error) {
	tx, err := beginTx(ctx, s.lease, sql.LevelReadCommitted, acquireLockWait, true)
	if err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	defer tx.Rollback()

	// The next generation number comes from the lease row and from the
	// generation rows both, so a lease row reset by hand to {} can never
	// reuse a number. The lease row's own value is read by the UPDATE
	// after any lock wait, which covers a concurrent acquisition the first
	// read missed.
	var (
		lease   = changes.Lease{Owner: owner, GenerationID: id}
		expires string
	)
	err = tx.QueryRowContext(ctx, "DECLARE @g bigint = (SELECT ISNULL(MAX("+generationNumber+"), 0) FROM "+qualifiedTable+" WHERE "+generationRows+");\n"+
		"UPDATE "+qualifiedTable+" SET\n"+
		"  data = JSON_MODIFY(JSON_MODIFY(JSON_MODIFY(N'{}', '$.owner', @owner), '$.expires', "+expiresIn("@ttl")+"), '$.generation',\n"+
		"    (CASE WHEN ISNULL(TRY_CAST(JSON_VALUE(data, '$.generation') AS bigint), 0) > @g THEN ISNULL(TRY_CAST(JSON_VALUE(data, '$.generation') AS bigint), 0) ELSE @g END) + 1)\n"+
		"OUTPUT CAST(JSON_VALUE(inserted.data, '$.generation') AS bigint), JSON_VALUE(inserted.data, '$.expires')\n"+
		"WHERE "+bkOf(changes.DocLease)+" AND "+leaseFree+";",
		sql.Named("owner", owner), sql.Named("ttl", ms(ttl))).Scan(&lease.Generation, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		ok, err := exists(ctx, tx, changes.DocLease)
		if err != nil {
			return changes.Lease{}, false, err
		}
		if !ok {
			return changes.Lease{}, false, errNotSetUp
		}
		return changes.Lease{}, false, nil
	}
	if err != nil {
		if errorNumber(err) == errLockTimeout {
			return changes.Lease{}, false, err
		}
		return changes.Lease{}, false, storeErr(err)
	}
	lease.Expires = parseTime(expires)

	// Every position mover passes the fence first, and this transaction
	// holds the lease row's lock, so the counter cannot move until it
	// commits: the new generation starts right after the last position
	// handed out.
	var pos sql.NullInt64
	err = tx.QueryRowContext(ctx, "SELECT TRY_CAST(JSON_VALUE(data, '$.n') AS bigint) FROM "+qualifiedTable+" WITH (UPDLOCK, ROWLOCK) WHERE "+bkOf(changes.DocPosition)).Scan(&pos)
	if errors.Is(err, sql.ErrNoRows) {
		return changes.Lease{}, false, errNotSetUp
	}
	if err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	if !pos.Valid {
		return changes.Lease{}, false, errors.New("changes: the position row has no n")
	}

	data, err := json.Marshal(struct {
		Start int64  `json:"start"`
		End   int64  `json:"end"`
		Owner string `json:"owner"`
		ID    string `json:"id"`
	}{pos.Int64 + 1, pos.Int64, owner, id})
	if err != nil {
		return changes.Lease{}, false, err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+qualifiedTable+" (source_table, doc_id, scope, data) VALUES ("+bookkeepingLit+", @doc, 0x, JSON_MODIFY(@data, '$.at', "+nowZ+"))",
		sql.Named("doc", vb(changes.GenerationDoc(lease.Generation))), sql.Named("data", string(data))); err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	if err := tx.Commit(); err != nil {
		return changes.Lease{}, false, storeErr(err)
	}
	s.accept(owner, lease.Generation, pos.Int64)
	return lease, true, nil
}

// renewLockWait bounds how long Renew waits for the lease row: a write
// transaction of the owner's own may hold it (the feed core skips Renew
// then), or a standby's Acquire for at most a second.
func renewLockWait(ttl time.Duration) int64 { return min(max(ttl.Milliseconds()/2, 1000), 30000) }

// Renew implements changes.Store: one transaction extends the lease and,
// only when it was, records the position counter as the current
// generation's end when it moved ("end so far", changes.Generation.End).
func (s *Store) Renew(ctx context.Context, owner string, ttl time.Duration) (bool, error) {
	tx, err := beginTx(ctx, s.lease, sql.LevelReadCommitted, renewLockWait(ttl), true)
	if err != nil {
		return false, storeErr(err)
	}
	defer tx.Rollback()
	var renewed int
	err = tx.QueryRowContext(ctx, "DECLARE @g bigint, @n int, @pos bigint;\n"+
		"UPDATE "+qualifiedTable+" SET @g = TRY_CAST(JSON_VALUE(data, '$.generation') AS bigint), data = JSON_MODIFY(data, '$.expires', "+expiresIn("@ttl")+")\n"+
		" WHERE "+bkOf(changes.DocLease)+" AND "+leaseLive+";\n"+
		"SET @n = @@ROWCOUNT;\n"+
		"IF @n = 1 AND @g IS NOT NULL\n"+
		"BEGIN\n"+
		"  SET @pos = "+counterOf(changes.DocPosition)+";\n"+
		"  UPDATE "+qualifiedTable+" SET data = JSON_MODIFY(data, '$.end', @pos)\n"+
		"   WHERE "+bk("CAST('"+changes.GenerationPrefix+"' + RIGHT(REPLICATE('0', "+strconv.Itoa(changes.GenerationDigits)+") + CAST(@g AS varchar(20)), "+strconv.Itoa(changes.GenerationDigits)+") AS varbinary(128))")+"\n"+
		"     AND @pos IS NOT NULL AND ISNULL(TRY_CAST(JSON_VALUE(data, '$.end') AS bigint), -1) <> @pos;\n"+
		"END\n"+
		"SELECT @n;",
		sql.Named("owner", owner), sql.Named("gen", s.generation(owner)), sql.Named("ttl", ms(ttl))).Scan(&renewed)
	if err != nil {
		return false, storeErr(err)
	}
	if renewed == 1 {
		if err := tx.Commit(); err != nil {
			return false, storeErr(err)
		}
		return true, nil
	}
	ok, err := exists(ctx, tx, changes.DocLease)
	if err := notSetUpUnless(ok, err); err != nil {
		return false, err
	}
	return false, nil
}

// Release implements changes.Store. The row keeps the last owner and the
// generation, for whoever looks at it; an expiry of now frees it.
func (s *Store) Release(ctx context.Context, owner string) error {
	tx, err := beginTx(ctx, s.lease, sql.LevelReadCommitted, renewLockWait(s.ttl), true)
	if err != nil {
		return storeErr(err)
	}
	defer tx.Rollback()
	// The expiry written is a millisecond in the past: now cut to six
	// digits can round up past the clock, and a Renew right after the
	// release would then still find the lease live.
	res, err := tx.ExecContext(ctx, "UPDATE "+qualifiedTable+" SET data = JSON_MODIFY(data, '$.expires', "+expiresIn("-1")+") WHERE "+bkOf(changes.DocLease)+" AND "+leaseLive,
		sql.Named("owner", owner), sql.Named("gen", s.generation(owner)))
	if err != nil {
		return storeErr(err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return storeErr(tx.Commit())
	}
	ok, err := exists(ctx, tx, changes.DocLease)
	return notSetUpUnless(ok, err)
}

// writeLockWait is how long a write transaction's statements wait for a
// lock: a fence that waits longer than the lease is pointless.
func (s *Store) writeLockWait() int64 { return ms(s.ttl) }

// Begin implements changes.Store (design 3.2). The fence is the first
// statement: from there until the transaction ends it holds the lease
// row's exclusive lock, so no one can acquire the lease and no other
// writer can pass its own fence.
func (s *Store) Begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	tx, err := beginTx(ctx, s.db, sql.LevelReadCommitted, s.writeLockWait(), true)
	if err != nil {
		return nil, storeErr(err)
	}
	gen := s.generation(owner)
	res, err := tx.ExecContext(ctx, extendLease, sql.Named("owner", owner), sql.Named("gen", gen), sql.Named("ttl", ms(s.ttl)))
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
	// The counter regression guard (design 2.5), read under the fence. A
	// plain read: its shared lock ends with the statement, so an operator
	// (or a restore) is never blocked by an open write transaction.
	var (
		pos  sql.NullInt64
		spid int
	)
	err = tx.QueryRowContext(ctx, "SELECT TRY_CAST(JSON_VALUE(data, '$.n') AS bigint), @@SPID FROM "+qualifiedTable+" WHERE "+bkOf(changes.DocPosition)).Scan(&pos, &spid)
	if errors.Is(err, sql.ErrNoRows) {
		tx.Rollback()
		return nil, errNotSetUp
	}
	if err != nil {
		tx.Rollback()
		return nil, storeErr(err)
	}
	if !pos.Valid {
		tx.Rollback()
		return nil, errors.New("changes: the position row has no n")
	}
	if pos.Int64 < s.highest() {
		tx.Rollback()
		return nil, changes.ErrRestored
	}
	return &writeTx{s: s, tx: tx, owner: owner, gen: gen, spid: spid}, nil
}

// writeTx is the SQL Server changes.WriteTx.
type writeTx struct {
	s     *Store
	tx    *sql.Tx
	owner string
	gen   int64
	// spid is the server session the transaction runs on (for the test
	// harness, which ends it as an operator would).
	spid int
	done bool
	// last is the last position this transaction reserved; Commit raises
	// the store's guard to it.
	last int64
}

var errTxDone = errors.New("changes: the write transaction has ended")

// abort rolls the transaction back after a check refused it.
func (w *writeTx) abort(err error) error {
	w.tx.Rollback()
	w.done = true
	return err
}

// fail ends the transaction after a statement failed (XACT_ABORT has
// rolled it back on the server anyway) and says what the failure means. A
// lost connection is the usual cause once a writer has been cut off;
// whether that also lost the lease is asked of the database on a fresh
// connection, so the caller learns ErrLeaseLost when another owner may now
// be writing.
func (w *writeTx) fail(ctx context.Context, err error) error {
	w.tx.Rollback()
	w.done = true
	if notSetUp(err) {
		return errNotSetUp
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if held, qerr := w.s.leaseHeld(cctx, w.owner, w.gen); qerr == nil && !held {
		return fmt.Errorf("%w (the transaction did not commit: %v)", changes.ErrLeaseLost, classify(err))
	}
	return fmt.Errorf("changes: the write transaction did not commit: %w", classify(err))
}

// leaseHeld reads, on a fresh transaction, whether owner holds a live
// lease.
func (s *Store) leaseHeld(ctx context.Context, owner string, gen int64) (bool, error) {
	var n int
	err := s.snap(ctx, func(q querier) error {
		return q.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+qualifiedTable+" WHERE "+bkOf(changes.DocLease)+" AND "+leaseLive,
			sql.Named("owner", owner), sql.Named("gen", gen)).Scan(&n)
	})
	return n > 0, err
}

// fence runs the fence statement again on the transaction: Extend and
// Commit. The row is already locked by this transaction, so it never waits;
// it only re-reads the lease against the database clock.
func (w *writeTx) fence(ctx context.Context) error {
	res, err := w.tx.ExecContext(ctx, extendLease, sql.Named("owner", w.owner), sql.Named("gen", w.gen), sql.Named("ttl", ms(w.s.ttl)))
	if err != nil {
		return w.fail(ctx, err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return w.abort(changes.ErrLeaseLost)
	}
	return nil
}

// NextPositions implements changes.WriteTx (design 2.4): one UPDATE ...
// OUTPUT moves the counter inside the fenced transaction.
func (w *writeTx) NextPositions(ctx context.Context, n int) (first, last int64, err error) {
	if w.done {
		return 0, 0, errTxDone
	}
	if n < 1 {
		return 0, 0, fmt.Errorf("changes: cannot reserve %d positions", n)
	}
	err = w.tx.QueryRowContext(ctx, "UPDATE "+qualifiedTable+" SET data = JSON_MODIFY(data, '$.n', CAST(JSON_VALUE(data, '$.n') AS bigint) + @n)"+
		" OUTPUT CAST(JSON_VALUE(inserted.data, '$.n') AS bigint) WHERE "+bkOf(changes.DocPosition), sql.Named("n", int64(n))).Scan(&last)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, w.abort(errNotSetUp)
	}
	if err != nil {
		return 0, 0, w.fail(ctx, err)
	}
	first = last - int64(n) + 1
	// The counter was read again, after Begin's check: a restore can land
	// between the two.
	if first-1 < w.s.highest() {
		return 0, 0, w.abort(changes.ErrRestored)
	}
	w.last = last
	return first, last, nil
}

// Extend implements changes.WriteTx.
func (w *writeTx) Extend(ctx context.Context) error {
	if w.done {
		return errTxDone
	}
	return w.fence(ctx)
}

// CheckPlan implements changes.WriteTx. Both rows are read in one
// statement. Only a holder of the lease moves either, and this
// transaction holds the lease row's lock, so they cannot move between this
// check and the commit.
func (w *writeTx) CheckPlan(ctx context.Context, position, appliedThrough int64) error {
	if w.done {
		return errTxDone
	}
	var pos, applied sql.NullInt64
	if err := w.tx.QueryRowContext(ctx, "SELECT "+counterOf(changes.DocPosition)+", "+counterOf(changes.DocAppliedThrough)).Scan(&pos, &applied); err != nil {
		return w.fail(ctx, err)
	}
	if !pos.Valid || !applied.Valid {
		return w.abort(errNotSetUp)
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
	err := w.tx.QueryRowContext(ctx, "SELECT TRY_CAST(JSON_VALUE(data, '$.n') AS bigint), "+counterOf(changes.DocPosition)+
		" FROM "+qualifiedTable+" WITH (UPDLOCK, ROWLOCK) WHERE "+bkOf(changes.DocAppliedThrough)).Scan(&cur, &top)
	if errors.Is(err, sql.ErrNoRows) {
		return w.abort(errNotSetUp)
	}
	if err != nil {
		return w.fail(ctx, err)
	}
	if !top.Valid {
		return w.abort(errNotSetUp)
	}
	if cur.Valid && pos < cur.Int64 {
		return fmt.Errorf("changes: applied_through cannot move back from %d to %d", cur.Int64, pos)
	}
	if pos > top.Int64 {
		return fmt.Errorf("changes: applied_through cannot move to %d, past the last position handed out (%d)", pos, top.Int64)
	}
	if _, err := w.tx.ExecContext(ctx, "UPDATE "+qualifiedTable+" SET data = JSON_MODIFY(data, '$.n', @pos) WHERE "+bkOf(changes.DocAppliedThrough),
		sql.Named("pos", pos)); err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// FeedPosition is a feed position as the SQL Server feed records it
// (WriteTx.SetFeedPosition): the Change Tracking version the last applied
// poll ended at and the version it started from (design 2.2 and 4.2),
// written "version:from".
func FeedPosition(version, from int64) string {
	return strconv.FormatInt(version, 10) + ":" + strconv.FormatInt(from, 10)
}

// feedPositionText is FeedPosition followed, when minValid is not empty,
// by "|" and the minimum valid version the feed last saw of each table,
// as a JSON object (design 4.8): a start compares them with the tables'
// minimum valid versions now, which is how a TRUNCATE while Since was
// stopped is seen.
func feedPositionText(version, from int64, minValid map[string]int64) string {
	pos := FeedPosition(version, from)
	if len(minValid) == 0 {
		return pos
	}
	b, err := json.Marshal(minValid)
	if err != nil {
		// Strings and integers only: Marshal cannot fail.
		panic(err)
	}
	return pos + "|" + string(b)
}

// parseFeedPositionText is the inverse of feedPositionText. minValid is
// nil for a position without the tables' versions, as the first format
// wrote it.
func parseFeedPositionText(s string) (version, from int64, minValid map[string]int64, err error) {
	head, tail, hasTail := strings.Cut(s, "|")
	a, b, ok := strings.Cut(head, ":")
	if ok {
		version, err = strconv.ParseInt(a, 10, 64)
		if err == nil {
			from, err = strconv.ParseInt(b, 10, 64)
		}
	}
	if !ok || err != nil || version < 0 || from < 0 || from > version {
		return 0, 0, nil, fmt.Errorf("changes: feed position %q is not version:from", s)
	}
	if hasTail {
		if err := json.Unmarshal([]byte(tail), &minValid); err != nil {
			return 0, 0, nil, fmt.Errorf("changes: feed position %q: the tables' minimum valid versions: %w", s, err)
		}
	}
	return version, from, minValid, nil
}

// ParseFeedPosition is the inverse of FeedPosition; it also reads the
// text of feedPositionText and leaves the tables' versions out.
func ParseFeedPosition(s string) (version, from int64, err error) {
	version, from, _, err = parseFeedPositionText(s)
	return version, from, err
}

// SetFeedPosition implements changes.WriteTx. position is FeedPosition's
// or feedPositionText's text; the row holds {"version": int, "from": int},
// with "minValid": {table: int} when the text has the tables' versions.
func (w *writeTx) SetFeedPosition(ctx context.Context, position string) error {
	data, err := feedPositionDoc(position)
	if err != nil {
		return err
	}
	return w.upsert(ctx, changes.DocFeedPosition, data)
}

// feedPositionDoc is the feed_position row of a position text.
func feedPositionDoc(position string) ([]byte, error) {
	version, from, minValid, err := parseFeedPositionText(position)
	if err != nil {
		return nil, err
	}
	doc := map[string]any{"version": version, "from": from}
	if len(minValid) > 0 {
		doc["minValid"] = minValid
	}
	return json.Marshal(doc)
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
func getRow(ctx context.Context, q querier, docID string) (json.RawMessage, bool, error) {
	var data sql.NullString
	err := q.QueryRowContext(ctx, "SELECT data FROM "+qualifiedTable+" WHERE "+bk("@doc"), sql.Named("doc", vb(docID))).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return json.RawMessage(data.String), true, nil
}

// managed reports whether the store keeps a bookkeeping row itself.
// Writing one through Set would bypass the rule that guards it: the lease
// and generations are the fence, the position counter only moves by
// reservation, applied_through never moves back, and the identity is
// drawn once by setup.
func managed(docID string) bool {
	switch docID {
	case changes.DocLease, changes.DocPosition, changes.DocAppliedThrough, changes.DocIdentity:
		return true
	}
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
	if managed(docID) || docID == changes.DocPurgeHorizon {
		return fmt.Errorf("changes: bookkeeping row %s is kept by the store and cannot be removed", docID)
	}
	if w.done {
		return errTxDone
	}
	if _, err := w.tx.ExecContext(ctx, "DELETE FROM "+qualifiedTable+" WHERE "+bk("@doc"), sql.Named("doc", vb(docID))); err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// upsert writes a bookkeeping row: only the lease holder writes them, and
// this transaction holds the lease row's lock, so the update-then-insert
// cannot race another writer.
func (w *writeTx) upsert(ctx context.Context, docID string, data []byte) error {
	if w.done {
		return errTxDone
	}
	_, err := w.tx.ExecContext(ctx, "UPDATE "+qualifiedTable+" SET data = @data WHERE "+bk("@doc")+";\n"+
		"IF @@ROWCOUNT = 0 INSERT INTO "+qualifiedTable+" (source_table, doc_id, scope, data) VALUES ("+bookkeepingLit+", @doc, 0x, @data);",
		sql.Named("doc", vb(docID)), sql.Named("data", string(data)))
	if err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// Commit implements changes.WriteTx. The lease is checked against the
// database clock once more, just before COMMIT: a writer that stalled past
// its lease cannot commit what it wrote, even though no one else could
// take the lease while this transaction held the lock. A lost connection
// during COMMIT is an unknown outcome: the error says so, and the guard is
// raised only on a known commit (design 3.2).
func (w *writeTx) Commit(ctx context.Context) error {
	if w.done {
		return errTxDone
	}
	if err := w.fence(ctx); err != nil {
		return err
	}
	w.done = true
	if err := w.tx.Commit(); err != nil {
		return fmt.Errorf("changes: the outcome of the commit is unknown: %w", classify(err))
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
		return classify(err)
	}
	return nil
}

// snap runs fn in the read transaction ctx carries when it is on this
// store's pool, and otherwise in a short SNAPSHOT transaction of its own:
// a store read never waits behind the writer's row locks (it reads the
// last committed state) and the statements of one read agree.
func (s *Store) snap(ctx context.Context, fn func(q querier) error) error {
	if rt := snapshotTx(ctx, s.db); rt != nil {
		if err := fn(rt.tx); err != nil {
			return rt.fail(err)
		}
		return nil
	}
	tx, err := beginTx(ctx, s.db, sql.LevelSnapshot, readLockWait, false)
	if err != nil {
		return storeErr(err)
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return storeErr(err)
	}
	return storeErr(tx.Commit())
}

// counterRead reads a counter in a snapshot.
func (s *Store) counterRead(ctx context.Context, doc string) (int64, error) {
	var n int64
	err := s.snap(ctx, func(q querier) error {
		var err error
		n, err = counter(ctx, q, doc)
		return err
	})
	return n, err
}

// AppliedThrough implements changes.Store.
func (s *Store) AppliedThrough(ctx context.Context) (int64, error) {
	return s.counterRead(ctx, changes.DocAppliedThrough)
}

// Position implements changes.Store.
func (s *Store) Position(ctx context.Context) (int64, error) {
	return s.counterRead(ctx, changes.DocPosition)
}

// PurgeHorizon implements changes.Store.
func (s *Store) PurgeHorizon(ctx context.Context) (int64, error) {
	return s.counterRead(ctx, changes.DocPurgeHorizon)
}

// Generations implements changes.Store. The lease row is read alongside as
// the check that setup ran.
func (s *Store) Generations(ctx context.Context) ([]changes.Generation, error) {
	var out []changes.Generation
	err := s.snap(ctx, func(q querier) error {
		var err error
		out, err = readGenerations(ctx, q)
		return err
	})
	return out, err
}

// readGenerations reads the generation rows on q, oldest first.
func readGenerations(ctx context.Context, q querier) ([]changes.Generation, error) {
	rows, err := q.QueryContext(ctx, "SELECT doc_id, TRY_CAST(JSON_VALUE(data, '$.start') AS bigint), ISNULL(JSON_VALUE(data, '$.owner'), N''),"+
		" ISNULL(JSON_VALUE(data, '$.at'), N''), ISNULL(JSON_VALUE(data, '$.id'), N''), ISNULL(TRY_CAST(JSON_VALUE(data, '$.end') AS bigint), 0)"+
		" FROM "+qualifiedTable+" WHERE ("+generationRows+") OR ("+bkOf(changes.DocLease)+") ORDER BY doc_id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var (
		out    []changes.Generation
		seeded bool
	)
	for rows.Next() {
		var (
			doc           []byte
			start         sql.NullInt64
			owner, at, id string
			end           int64
		)
		if err := rows.Scan(&doc, &start, &owner, &at, &id, &end); err != nil {
			return nil, err
		}
		if string(doc) == changes.DocLease {
			seeded = true
			continue
		}
		n, ok := changes.ParseGenerationDoc(string(doc))
		if !ok {
			continue
		}
		out = append(out, changes.Generation{Number: n, ID: id, Start: start.Int64, Owner: owner, At: parseTime(at), End: end})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !seeded {
		return nil, errNotSetUp
	}
	return out, nil
}

// identityQuery reads the identity row's random id (design 3.4).
var identityQuery = "SELECT JSON_VALUE(data, '$.id') FROM " + qualifiedTable + " WHERE " + bkOf(changes.DocIdentity)

// Identity implements changes.Store: the random id setup drew into the
// identity row. No server name is used, so a failover in an availability
// group keeps it.
func (s *Store) Identity(ctx context.Context) (string, error) {
	var id sql.NullString
	err := s.snap(ctx, func(q querier) error {
		err := q.QueryRowContext(ctx, identityQuery).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return errNotSetUp
		}
		return err
	})
	if err != nil {
		return "", err
	}
	if !id.Valid || id.String == "" {
		return "", errNotSetUp
	}
	return id.String, nil
}

// Vouch implements changes.Store: it reads changes.VouchFacts in one
// snapshot, so a generation starting between two reads cannot make a good
// cursor look restored, and answers by its rule.
//
// A generation's range ends before the lowest start of every later
// generation, not only the next one: after the counter was set back by
// hand under recorded generations, the lower bound keeps an older
// generation from claiming positions a newer one handed out again.
func (s *Store) Vouch(ctx context.Context, identity, genID string, pos int64) (string, error) {
	var (
		horizon, top, start, later, oldest sql.NullInt64
		cluster                            sql.NullString
	)
	err := s.snap(ctx, func(q querier) error {
		return q.QueryRowContext(ctx, "WITH g AS (\n"+
			"  SELECT TOP (1) doc_id, TRY_CAST(JSON_VALUE(data, '$.start') AS bigint) AS start FROM "+qualifiedTable+"\n"+
			"   WHERE "+generationRows+" AND JSON_VALUE(data, '$.id') COLLATE Latin1_General_BIN2 = @id\n"+
			"   ORDER BY doc_id DESC)\n"+
			"SELECT "+counterOf(changes.DocPurgeHorizon)+", "+counterOf(changes.DocPosition)+", ("+identityQuery+"),\n"+
			"  (SELECT start FROM g),\n"+
			"  (SELECT MIN(TRY_CAST(JSON_VALUE(data, '$.start') AS bigint)) FROM "+qualifiedTable+"\n"+
			"    WHERE "+generationRows+" AND doc_id > (SELECT doc_id FROM g)),\n"+
			"  (SELECT MIN(TRY_CAST(JSON_VALUE(data, '$.start') AS bigint)) FROM "+qualifiedTable+" WHERE "+generationRows+")",
			sql.Named("id", genID)).Scan(&horizon, &top, &cluster, &start, &later, &oldest)
	})
	if err != nil {
		return "", err
	}
	if !horizon.Valid || !top.Valid || !cluster.Valid {
		return "", errNotSetUp
	}
	f := changes.VouchFacts{
		Identity: cluster.String, Horizon: horizon.Int64, Counter: top.Int64,
		Known: start.Valid, Later: later.Int64, HasLater: later.Valid,
		Oldest: oldest.Int64, HasOldest: oldest.Valid,
	}
	return f.Reason(identity, pos), nil
}

// readAcquireWait is how long BeginRead waits for a pool connection by
// default (design 6.1).
const readAcquireWait = 5 * time.Second

// BeginRead implements changes.Store: one SNAPSHOT transaction on the
// pool (design 6.1). It takes no lock on the lease row, so the renewal runs
// meanwhile, and no row locks at all, so pulls never wait for the feed or
// pushes. It waits at most AcquireWait for a pool connection and then
// answers connector.ErrBusy. Everything a pull reads after this runs on
// this one connection.
func (s *Store) BeginRead(ctx context.Context) (changes.ReadTx, error) {
	wait := s.AcquireWait
	if wait <= 0 {
		wait = readAcquireWait
	}
	actx, cancel := context.WithTimeout(ctx, wait)
	conn, err := s.db.Conn(actx)
	timedOut := actx.Err() != nil && ctx.Err() == nil
	cancel()
	if err != nil {
		if timedOut {
			return nil, connector.ErrBusy
		}
		return nil, storeErr(err)
	}
	tx, err := conn.BeginTx(context.WithoutCancel(ctx), &sql.TxOptions{Isolation: sql.LevelSnapshot})
	if err != nil {
		conn.Close()
		return nil, storeErr(err)
	}
	if _, err := tx.ExecContext(ctx, sessionSettings(readLockWait, false)); err != nil {
		tx.Rollback()
		conn.Close()
		return nil, storeErr(err)
	}
	return &readTx{tx: tx, conn: conn, db: s.db}, nil
}

// readTx is the SQL Server changes.ReadTx.
type readTx struct {
	tx *sql.Tx
	// conn is the pool connection the transaction runs on, returned to the
	// pool when the transaction ends.
	conn *sql.Conn
	// db is the pool the transaction came from: a Reader on the same pool
	// reads its rows in this snapshot (snapshotTx).
	db   *sql.DB
	done bool
}

// Tx is the snapshot transaction itself, for the connector's reads of
// source rows in the same snapshot (Fetch, design 6.1).
func (r *readTx) Tx() *sql.Tx { return r.tx }

// fail ends the read transaction after a failed statement.
func (r *readTx) fail(err error) error {
	r.tx.Rollback()
	r.release()
	return storeErr(err)
}

func (r *readTx) release() {
	r.done = true
	if r.conn != nil {
		r.conn.Close()
		r.conn = nil
	}
}

// Rollback implements changes.ReadTx.
func (r *readTx) Rollback(context.Context) error {
	if r.done {
		return nil
	}
	err := r.tx.Rollback()
	r.release()
	if err != nil && !errors.Is(err, sql.ErrTxDone) {
		return classify(err)
	}
	return nil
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

// snapshotTx returns the read transaction in ctx when it runs on db: the
// pull's rows are then read in the snapshot its entries were read in. nil
// otherwise.
func snapshotTx(ctx context.Context, db *sql.DB) *readTx {
	rt, ok := changes.ReadTxFrom(ctx).(*readTx)
	if !ok || rt.done || rt.db != db {
		return nil
	}
	return rt
}
