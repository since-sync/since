// Package changes defines Since's change table, its bookkeeping rows and the
// store contract the feeder and pull are written against. It is neutral
// about the database: the Postgres implementation lives with the Postgres
// connector, and SetupSQL is the one place the Postgres DDL is written.
//
// The table holds one live row per synced document, and a few bookkeeping
// rows (source_table = Bookkeeping) that share it so a feed write can move
// the feed position and the changes in one transaction. See
// docs/design/since-changes.md, sections 4, 5 and 7.
package changes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Names of the objects Since owns in the source database.
const (
	// Schema is the schema Since owns. It is fixed: the synced tables'
	// schema is configurable, this one is not.
	Schema = "since"
	// Table is the change table inside Schema.
	Table = "since_changes"
	// Bookkeeping is the source_table value of Since's own rows. The
	// leading tilde keeps it apart from any table name a person would
	// choose, and the feed never reads Since's own table.
	Bookkeeping = "~since"
)

// Document ids of the bookkeeping rows. Each row has source_table =
// Bookkeeping and scope = ”. Setup seeds Lease, Position, AppliedThrough
// and PurgeHorizon; the others appear when first written.
//
// The value lives in the row's data column as JSON:
//   - DocLease: {"owner": string, "expires": RFC 3339 timestamp, "generation": int}.
//     Setup seeds it as {}, which no one owns.
//   - DocPosition: {"n": int}, the last position handed out. Setup seeds n = 0.
//     The first position ever assigned is 1.
//   - DocAppliedThrough: {"n": int}, the last position pulls may serve.
//     Everything at or below it is a complete source transaction.
//   - DocPurgeHorizon: {"n": int}, deleted entries at or below it may have
//     been purged. A cursor below it cannot be vouched for.
//   - DocFeedPosition: {"lsn": string}, the feed position last confirmed.
//   - DocConfigHash: {"tables": {table: hash}}, the synced-column and scope
//     configuration, per table (config.Hash). The old form, {"hash": string},
//     reads as every table changed.
//   - DocSetupEnd: {"n": int}, the end position of the first setup scan.
//   - DocRebuild: {"reason": string, "from": string, "tables": [string],
//     "progress": object}, tables being the tables to rebuild (empty: all),
//     present while since_changes no longer matches the source (the slot
//     was lost, the table was never fed, the configuration changed, or an
//     operator asked for a rebuild); the rebuild removes it when it ends.
//     A row of its own, because every applied transaction rewrites
//     DocFeedPosition. progress is where a running rebuild got to (see
//     package rebuild); it counts only for the reason and configuration
//     hash it was recorded under, so a new reason starts the scan again.
//   - GenerationDoc(n): {"start": int, "end": int, "owner": string, "at":
//     RFC 3339 timestamp, "id": 16 hex digits}. The id is random and is what
//     cursors carry; the number only orders the generations, and a restore
//     can make it repeat. end is the position counter as the holder last
//     recorded it (at acquisition, then on every renewal): "end so far",
//     which a restore to a point inside the generation leaves short.
//
// Purging (housekeeping, design section 11) never touches the other
// Bookkeeping rows. It may purge generation rows older than retention,
// but only the oldest ones, as a prefix: a generation whose whole range
// (up to the next generation's start minus one) lies below the purge
// horizon. The newest generation is always kept. Vouch reads a
// generation's range from the start of every later generation, so a gap
// in the middle would widen the range before it and vouch for cursors it
// should refuse. A cursor of a purged generation lies below the purge
// horizon and below the oldest generation still recorded, which is how
// Vouch tells it from a restore and answers it purged (VouchFacts).
// With the lease held once per process (not per reconnect), a generation
// row means a change of writer, so the rows grow slowly anyway.
const (
	DocLease          = "lease"
	DocPosition       = "position"
	DocAppliedThrough = "applied_through"
	DocFeedPosition   = "feed_position"
	DocPurgeHorizon   = "purge_horizon"
	DocConfigHash     = "config_hash"
	DocSetupEnd       = "setup_end"
	DocRebuild        = "rebuild"

	generationPrefix = "generation:"
	generationDigits = 20
)

// Reasons a rebuild is marked with (the reason of DocRebuild), apart from
// a lost replication slot, whose reason names the positions in question.
const (
	// RebuildNeverFed: since_changes has never been fed. Its rebuild is the
	// first setup, and records DocSetupEnd when it ends.
	RebuildNeverFed = "since_changes has never been fed; rows already in the synced tables are not in it"
	// RebuildConfigChanged: the synced-column or scope configuration
	// differs from the one since_changes was written under (DocConfigHash).
	RebuildConfigChanged = "config-changed"
	// RebuildOnDemand: an operator ran `since rebuild`.
	RebuildOnDemand = "on-demand"
)

// Parts of a generation row's doc id, for the stores that match it in SQL.
const (
	GenerationPrefix = generationPrefix
	GenerationDigits = generationDigits
)

// GenerationDoc returns the doc id of generation n. The number is zero
// padded to 20 digits (more than an int64 holds) so text order is numeric
// order and one range scan lists the generations in sequence.
func GenerationDoc(n int64) string {
	return generationPrefix + fmt.Sprintf("%0*d", generationDigits, n)
}

// ParseGenerationDoc is the inverse of GenerationDoc. ok is false for any
// other doc id.
func ParseGenerationDoc(doc string) (n int64, ok bool) {
	rest, found := strings.CutPrefix(doc, generationPrefix)
	if !found || len(rest) != generationDigits {
		return 0, false
	}
	n, err := strconv.ParseInt(rest, 10, 64)
	return n, err == nil && n >= 0
}

// Reasons Vouch gives for a cursor Since cannot vouch for. They are the
// `detail` of the 409 answer. The other two reasons of the wire spec,
// scope and malformed, are found before the store is asked.
const (
	// ReasonPurged: the cursor's position is below the purge horizon, or
	// its generation row was purged (VouchFacts.Reason).
	ReasonPurged = "purged"
	// ReasonRestored: the cursor's position lies beyond its generation's
	// recorded range, or its generation is unknown and the purge does not
	// explain it, which means the database went back to an earlier point.
	ReasonRestored = "restored"
)

// GenerationIDLength is the length of a generation id: a random 64-bit
// number in lower-case hex.
const GenerationIDLength = 16

var (
	// ErrLeaseLost is returned when a write is fenced: the owner no longer
	// holds a live lease, so another instance may be writing. The caller
	// must stop feeding, not retry the write. A WriteTx that returns it
	// has already rolled back.
	ErrLeaseLost = errors.New("changes: the writer lease is no longer held")
	// ErrNotSetUp is returned when the since schema, the table or its
	// bookkeeping rows are missing. The fix is to run `since setup` and
	// apply its output.
	ErrNotSetUp = errors.New("changes: the since_changes table is not set up; run `since setup` and apply its output as a database administrator")
	// ErrRestored is returned when the position counter in the database is
	// lower than the highest position this process has seen committed: the
	// database went back to an earlier point under a running writer. The
	// caller must stop writing and Acquire again, which starts a new
	// generation after the counter as it now stands. A WriteTx that
	// returns it has already rolled back. It is the second line of
	// defence; the generation id in every cursor is the first.
	ErrRestored = errors.New("changes: the position counter went back; the database was restored, acquire the lease again")
	// ErrSnapshotTooOld is a read of a ReadTx whose snapshot the database
	// no longer holds: the read ran past the history window a snapshot
	// can be read in (MongoDB's minSnapshotHistoryWindowInSeconds). Nothing
	// was read; pull answers it as a waiting page and the device asks
	// again. Postgres never returns it.
	ErrSnapshotTooOld = errors.New("changes: the read snapshot is older than the database keeps")
	// ErrStalePlan is returned by WriteTx.CheckPlan when the position
	// counter or applied_through no longer equal what a plan read: another
	// writer moved them, or an earlier attempt committed part of the same
	// source transaction after the plan's snapshot. The caller plans
	// again. A WriteTx that returns it has already rolled back.
	ErrStalePlan = errors.New("changes: since_changes moved after the plan read it; plan again")
)

// notSetUp is ErrNotSetUp with the instruction of one database.
type notSetUp struct{ msg string }

func (e *notSetUp) Error() string { return e.msg }

// Is makes the error match ErrNotSetUp.
func (e *notSetUp) Is(target error) bool { return target == ErrNotSetUp }

// NotSetUp returns an error that matches ErrNotSetUp (errors.Is) and says
// what to run for one database: how = "run `since setup | psql` as a
// database administrator". Each connector keeps one.
func NotSetUp(how string) error {
	return &notSetUp{msg: "changes: the since_changes table is not set up; " + how}
}

// Lease is the writer lease as the holder sees it after acquiring it.
type Lease struct {
	// Owner is the instance id that holds the lease.
	Owner string
	// Generation is the number of the generation this acquisition started
	// (section 7). It orders generations and nothing else.
	Generation int64
	// GenerationID is that generation's random id, the one cursors carry.
	GenerationID string
	// Expires is when the lease lapses unless renewed, by the database's
	// clock.
	Expires time.Time
}

// Generation is one recorded lease acquisition. Its positions run from
// Start up to the next generation's Start minus one; the newest
// generation runs up to the current position counter.
type Generation struct {
	// Number orders the generations, starting at 1 and increasing by one
	// on every acquisition. A database restored to an earlier point hands
	// out the lost numbers again, so it never identifies a generation to a
	// cursor; ID does.
	Number int64
	// ID is the generation's random 64-bit id in hex
	// (GenerationIDLength digits). Cursors carry it.
	ID string
	// Start is the first position this generation may assign: the
	// position counter at acquisition plus one.
	Start int64
	// Owner is the instance that acquired the lease.
	Owner string
	// At is the acquisition time, by the database's clock.
	At time.Time
	// End is the position counter the holder last recorded in the
	// generation's row: Start-1 at acquisition, raised on every renewal.
	// It is "end so far", never a bound to refuse a cursor by (positions
	// are handed out between two renewals); 0 for a row written without
	// one.
	End int64
}

// Store is the change table as the feeder and pull use it. All methods are
// safe for concurrent use; every method returns ErrNotSetUp when the
// table or its bookkeeping rows are missing.
//
// Time is the database's, never the caller's: lease expiry is compared
// with the database clock, so instances with skewed clocks cannot both
// believe they hold the lease.
type Store interface {
	// Acquire takes the writer lease for owner for ttl when it is free,
	// expired or already owner's. Every successful Acquire records a new
	// generation starting at the current position counter plus one, even
	// when owner already held the lease (a restarted instance reusing its
	// id); a holder that only wants more time calls Renew. ok is false,
	// with a nil error, when another owner holds a live lease.
	Acquire(ctx context.Context, owner string, ttl time.Duration) (lease Lease, ok bool, err error)

	// Renew extends owner's live lease to now plus ttl. ok is false, with
	// a nil error, when owner does not hold a live lease (it expired,
	// someone else took it, or it was released); the caller must stop
	// writing.
	Renew(ctx context.Context, owner string, ttl time.Duration) (ok bool, err error)

	// Release gives up owner's lease at once so another instance can
	// acquire without waiting for expiry. It does nothing, and returns no
	// error, when owner does not hold the lease.
	Release(ctx context.Context, owner string) error

	// BeginRead starts a read transaction: one REPEATABLE READ, read-only
	// snapshot on the primary, with no fence and no lease check. The
	// applier plans a source transaction in it, so planning never holds
	// the lease row's lock and never pauses the renewal; the fenced write
	// transactions that follow check, with WriteTx.CheckPlan, that what
	// the plan read still stands.
	BeginRead(ctx context.Context) (ReadTx, error)

	// Begin starts a write transaction for owner. The lease is checked
	// (and extended) as the transaction's first statement: if owner does
	// not hold a live lease, Begin returns ErrLeaseLost and no
	// transaction is open. Every later write in the transaction happens
	// under that fence, and Commit fails with ErrLeaseLost if the lease
	// was lost meanwhile. Begin returns ErrRestored, with no transaction
	// open, when the position counter is below the highest position this
	// store has seen committed.
	//
	// A write transaction holds the lease row's lock for its whole life,
	// so it never runs longer than the configured transactionSeconds, and
	// its caller calls WriteTx.Extend at least once per leaseSeconds/2.
	// Renew would wait for that lock, so the feeder does not call Renew
	// while it holds a write transaction; Extend takes its place.
	Begin(ctx context.Context, owner string) (WriteTx, error)

	// Identity is the identity of the database cluster (the Postgres
	// system identifier). A cursor carries it and Vouch compares it: a
	// cursor from another cluster is restored. It does not change on a
	// failover to a physical standby or on a physical restore, which is
	// why the generation id exists too.
	Identity(ctx context.Context) (string, error)

	// AppliedThrough is the last position pulls may serve (0 when
	// nothing has been applied).
	AppliedThrough(ctx context.Context) (int64, error)

	// Position is the last position handed out (0 when none).
	Position(ctx context.Context) (int64, error)

	// Generations lists every recorded generation, oldest first.
	Generations(ctx context.Context) ([]Generation, error)

	// PurgeHorizon is the highest position housekeeping has purged
	// through (0 when nothing was purged).
	PurgeHorizon(ctx context.Context) (int64, error)

	// Vouch says whether a cursor made of the cluster identity, the
	// generation id genID and position pos can be trusted. It returns
	// ReasonRestored when identity is not this cluster's, or when pos lies
	// beyond that generation's recorded range: the start of the next
	// generation minus one, or the position counter for the newest one (a
	// cursor past the live counter is restored too). Otherwise it returns
	// ReasonPurged when pos is below the purge horizon, and "" when the
	// cursor can be trusted. When no generation has the id genID, it
	// returns ReasonPurged when the purge explains that (pos below the
	// horizon and below the oldest recorded generation's start) and
	// ReasonRestored otherwise. Every store reads VouchFacts in one
	// snapshot and answers by VouchFacts.Reason. A device that has never pulled has no cursor; the caller
	// treats it as a first pull and does not ask here.
	Vouch(ctx context.Context, identity, genID string, pos int64) (reason string, err error)
}

// Reader is what a plan reads: bookkeeping rows and entries. Both
// ReadTx and WriteTx provide it; the applier plans on a ReadTx.
type Reader interface {
	// Get returns the data of a bookkeeping row. ok is false when the row
	// does not exist.
	Get(ctx context.Context, docID string) (data json.RawMessage, ok bool, err error)

	// Lookup returns the live entries (deleted = false) of the given
	// documents of table, keyed by doc id. A document without a live
	// entry is absent from the map.
	Lookup(ctx context.Context, table string, docIDs []string) (map[string]Entry, error)

	// EntryAny returns the entry of one document of table whatever its
	// deleted flag: the live entry when there is one, else the newest
	// deleted one. ok is false when the document has no entry at all
	// (never recorded, or purged). Push asks it of a row the database no
	// longer has: any entry proves the row existed, so a device's create
	// is not brought back.
	EntryAny(ctx context.Context, table, docID string) (entry Entry, ok bool, err error)

	// Children returns the live entries of childTable whose Parent is one
	// of parentKeys: the scopeFk children of a batch of parent rows, in
	// one query. The store knows nothing of the configuration, so the
	// caller names the child table (one whose scopeFk targets the
	// parents' table) and groups the result by Parent.
	//
	// It also returns, with Deleted set, each such child that has no live
	// entry and whose newest entry is deleted at a position above
	// applied_through: a move that an interrupted attempt at the current
	// source transaction left half done (its old-scope row committed, its
	// new live row did not). The applier gives it its live row back.
	Children(ctx context.Context, childTable string, parentKeys []string) ([]Entry, error)

	// LiveKeys returns the doc ids of at most limit live entries of table,
	// those after the doc id after points at (nil for the first page), in
	// the database's own order of the doc_id column. It pages through a
	// table's entries and nothing more: the order is never compared with
	// the source's key order. The rebuild uses it to find entries whose
	// row no longer exists.
	LiveKeys(ctx context.Context, table string, after *string, limit int) ([]string, error)

	// LiveTables counts the live entries of every table except those named
	// in except (the configured ones), sorted by table name; tables
	// without live entries are absent. The rebuild uses it to find tables
	// that left the configuration while their entries stayed.
	LiveTables(ctx context.Context, except []string) ([]LiveTable, error)
}

// Position is a place in the change stream: the position and the
// tiebreak (scope key, doc_id of the last entry sent at it). Scope and
// DocID compare byte by byte (ComparePositions); Through(p) is the place
// after every entry at p.
type Position struct {
	Pos   int64
	Scope string
	DocID string
}

// PageSource answers "which entries, in which order" for a set of scope
// keys. upTo is applied_through at the time of the call; entries past it
// are never returned.
type PageSource interface {
	// Entries after `after`, within scopes, up to upTo, ordered by
	// (position, scope, doc_id), at most limit. Deleted entries are
	// included unless skipDeleted.
	Page(ctx context.Context, scopes []string, after Position, upTo int64, limit int, skipDeleted bool) ([]Entry, error)
	// HasChanges reports whether any entry within scopes lies after
	// `after` and up to upTo.
	HasChanges(ctx context.Context, scopes []string, after Position, upTo int64) (bool, error)
}

// LiveTable is the live entries of one table that is no longer
// configured.
type LiveTable struct {
	Table string
	// Live is the number of live entries.
	Live int64
	// Parented is how many of them have a Parent (they were scopeFk
	// children), which tells a child table from a parent one when the
	// configuration that said so is gone.
	Parented int64
}

// ConfigHashes is the data of DocConfigHash: the hash of each configured
// table (config.Hash).
type ConfigHashes struct {
	Tables map[string]string `json:"tables"`
}

// DecodeConfigHash reads the data of DocConfigHash. The old single-hash
// form decodes to no table hashes, which makes every table count as
// changed.
func DecodeConfigHash(data []byte) (map[string]string, error) {
	var stored struct {
		ConfigHashes
		Hash string `json:"hash"`
	}
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, fmt.Errorf("since_changes config hash %s: %w", data, err)
	}
	return stored.Tables, nil
}

// EncodeConfigHash is the data of DocConfigHash for hashes.
func EncodeConfigHash(hashes map[string]string) (json.RawMessage, error) {
	return json.Marshal(ConfigHashes{Tables: hashes})
}

// ReadTx is one read transaction (Store.BeginRead): a single snapshot,
// so everything a plan reads agrees with itself. It is not safe for
// concurrent use. Rollback ends it and is harmless when repeated.
type ReadTx interface {
	Reader
	Rollback(ctx context.Context) error
}

// RangeReader is what a ReadTx may also answer: at most limit entries
// with a position in (after, upTo], ordered by position, of every scope
// and deleted ones too, in the transaction's own snapshot. The applier
// asks it on a replay for the positions an interrupted attempt handed out
// (between applied_through and the counter).
type RangeReader interface {
	EntriesAfter(ctx context.Context, after, upTo int64, limit int) ([]Entry, error)
}

// EntryCounter is what a ReadTx may also answer: how many live entries lie
// within scopes up to upTo, counted at most to limit+1, in the
// transaction's own snapshot and on its own connection, under a statement
// timeout. It is read-only; a failure (the timeout included) leaves the
// transaction usable. Pull's first-sync estimate asks for it.
type EntryCounter interface {
	CountLive(ctx context.Context, scopes []string, upTo int64, limit int, timeout time.Duration) (int64, error)
}

type readTxKey struct{}

// WithReadTx returns ctx carrying tx. A connector that reads source rows
// on the same database as the store reads them in tx's snapshot under
// such a context, so a pull sees its entries and its rows as of one
// moment. A connector on another database ignores it.
func WithReadTx(ctx context.Context, tx ReadTx) context.Context {
	return context.WithValue(ctx, readTxKey{}, tx)
}

// ReadTxFrom returns the read transaction WithReadTx put in ctx, or nil.
func ReadTxFrom(ctx context.Context) ReadTx {
	tx, _ := ctx.Value(readTxKey{}).(ReadTx)
	return tx
}

// WriteTx is one fenced write transaction on the change table. It is not
// safe for concurrent use. Exactly one of Commit and Rollback ends it;
// Rollback after Commit (or after a failed method) is harmless, so
// `defer tx.Rollback(ctx)` is the idiom.
//
// A method that returns ErrLeaseLost has rolled the transaction back.
type WriteTx interface {
	// NextPositions reserves n consecutive positions (n >= 1) and returns
	// the first and last. The counter moves inside this transaction, so
	// positions are contiguous across commits and a rolled-back
	// transaction leaves no gap.
	// It returns ErrRestored, and rolls back, when the counter it finds
	// is below the highest position this store has seen committed.
	NextPositions(ctx context.Context, n int) (first, last int64, err error)

	// Extend checks owner's lease again and extends it by the store's
	// lease length, on this transaction's own connection. It returns
	// ErrLeaseLost, and rolls back, when the lease lapsed or passed to
	// another owner. A transaction that runs longer than the lease calls
	// it at least once per leaseSeconds/2; while the transaction runs,
	// no one else can acquire. Like any statement, it also restarts the
	// server's idle_in_transaction_session_timeout, which the store sets
	// to the lease length.
	Extend(ctx context.Context) error

	// SetAppliedThrough moves applied_through to pos. It never moves
	// backwards, and never past the position counter: either is an error.
	SetAppliedThrough(ctx context.Context, pos int64) error

	// SetFeedPosition records the feed position (a Postgres LSN as text)
	// in the same transaction as the changes it covers.
	SetFeedPosition(ctx context.Context, position string) error

	// CheckPlan compares the position counter and applied_through with
	// what a plan read (compare-and-set on the bookkeeping rows, before
	// anything is written). On a mismatch it rolls back and returns
	// ErrStalePlan. The applier calls it as the first statement of every
	// write transaction after the fence, with the counter as its own
	// earlier commits left it.
	CheckPlan(ctx context.Context, position, appliedThrough int64) error

	// Set creates or replaces the data of a bookkeeping row. data must be
	// a JSON object.
	Set(ctx context.Context, docID string, data json.RawMessage) error

	// Remove deletes a bookkeeping row Set wrote (the rebuild mark when the
	// rebuild ends). It does nothing when the row does not exist. The rows
	// the store keeps itself and the seeded rows cannot be removed.
	Remove(ctx context.Context, docID string) error

	// Commit makes the transaction's writes visible, after checking the
	// lease once more. It returns ErrLeaseLost if the lease lapsed or
	// passed to another owner since Begin.
	Commit(ctx context.Context) error

	// Rollback abandons the transaction.
	Rollback(ctx context.Context) error

	// The reads of a plan, inside this transaction: they see its own
	// uncommitted writes. The applier plans on a ReadTx instead.
	Reader

	// The change operations below read and write entries (rows of a synced
	// table, never Bookkeeping rows).

	// ScopedChildren returns at most limit live entries of childTable that
	// have a Parent and a scope other than "". After a TRUNCATE of the
	// parent table every one of them must move to scope "", and the
	// caller pages through them by calling it again after rescoping each
	// page (rescoped rows no longer match).
	ScopedChildren(ctx context.Context, childTable string, limit int) ([]Entry, error)

	// Upsert inserts each entry, or replaces the row with the same
	// (SourceTable, DocID, Scope), in slice order. Every field is written
	// as given: the caller sets Position, Txn, Edits and Deleted. A live
	// entry must not collide with a live row of the same document under
	// another scope (the partial unique index): the caller marks that
	// row deleted first, in the same transaction.
	Upsert(ctx context.Context, entries []Entry) error

	// MarkDeleted marks the live row (table, docID, scope) deleted at
	// position, in source transaction txn, at commit time at, and adds
	// one to its Edits. It is the delete of a document and the old-scope
	// row of a move. It does nothing when no such live row exists.
	MarkDeleted(ctx context.Context, table, docID, scope string, position, txn int64, at time.Time) error

	// MarkTableDeleted marks at most limit live rows of table deleted (a
	// TRUNCATE), each at a new position, and reserves those positions
	// itself so the counter has no gap: n rows marked at first..last, in
	// doc id order (first and last are 0 when n is 0). txn is the position of
	// the first change of the source transaction; 0 means this call makes
	// the first change, and txn becomes first. The caller repeats it,
	// committing between calls, until n < limit.
	MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (n int, first, last int64, err error)
}

// Scope keys of the entries that do not come from scope columns.
const (
	// ScopeEveryone is the scope of an unscoped table's documents
	// ("scopes": false): every token reads it.
	ScopeEveryone = "*"
	// ScopeNone is the scope of a document no device may read: a scope
	// column is NULL, or a scopeFk child has no live parent.
	ScopeNone = ""
)

// ScopeKey is the canonical scope key of a document: its "column:value"
// scope entries, sorted, joined with commas (site_id:7,tenant_id:42). Pull
// builds the keys a token can read with the same function. A value's
// '%', ':' and ',' are percent-escaped, so a value holding a comma or a
// colon cannot read as another scope.
func ScopeKey(entries []string) string {
	sorted := make([]string, len(entries))
	for i, e := range entries {
		col, val, ok := strings.Cut(e, ":")
		if !ok {
			sorted[i] = e
			continue
		}
		sorted[i] = col + ":" + scopeEscaper.Replace(val)
	}
	slices.Sort(sorted)
	return strings.Join(sorted, ",")
}

var scopeEscaper = strings.NewReplacer("%", "%25", ":", "%3A", ",", "%2C")

// Entry is one row of since_changes as the applier reads and writes it.
// Bookkeeping rows are not entries.
type Entry struct {
	SourceTable string
	DocID       string
	// Scope is the canonical scope key: "*" for an unscoped table, ""
	// for a document in no scope (a scopeFk child without a live parent).
	Scope string
	// Version is nil when unknown (an unchanged TOAST value was omitted
	// from the feed).
	Version *string
	// Edits counts the changes of the document; server-internal.
	Edits int64
	// Position is the entry's cursor position.
	Position int64
	// Txn is the position of the first change of the same source
	// transaction.
	Txn int64
	// ChangedAt is the source transaction's commit time.
	ChangedAt time.Time
	// Parent is the scopeFk parent's key, for a child; nil otherwise.
	Parent  *string
	Deleted bool
}

// quoteIdent quotes a Postgres identifier.
func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// quoteLiteral quotes a Postgres string literal.
func quoteLiteral(s string) string { return `'` + strings.ReplaceAll(s, `'`, `''`) + `'` }

// SeedDocs lists the doc_ids of the bookkeeping rows SetupSQL seeds, in the
// order it prints them. Check-config verifies each is present.
var SeedDocs = []string{DocLease, DocPosition, DocAppliedThrough, DocPurgeHorizon}

// Names of the indexes SetupSQL creates. Check-config looks for them by
// these names.
const (
	IndexLive          = "since_changes_live_idx"
	IndexScopePosition = "since_changes_scope_position_idx"
	IndexPosition      = "since_changes_position_idx"
	IndexParent        = "since_changes_parent_idx"
)

// SetupSQL returns the SQL that prepares a Postgres database for Since:
// the since schema and change table, its indexes, autovacuum settings, the
// role's grants, the bookkeeping rows, and the publication over the
// listed tables. It is meant to be read and applied by a database
// administrator; Since never applies it. Applying it again changes nothing
// that is already in place.
//
// The script only adds. The schema block is one transaction and the
// publication block a second one, so a publication that needs the
// administrator's attention (see below) leaves the schema block committed
// and a rerun finishes the job. The publication block creates the
// publication when it does not exist and otherwise adds the configured
// tables that are missing from it, one guarded ALTER PUBLICATION ... ADD
// TABLE each. It never sets the table list, never drops anything and never
// changes the "publish" option of a publication that exists (check-config
// warns about one that lacks truncate). A publication that exists FOR ALL
// TABLES is refused with the exact steps to replace it, because it
// publishes since.since_changes too, which the feed must never read.
//
// The seeded bookkeeping rows (source_table Bookkeeping) are state that
// cannot be rebuilt: the position counter, the applied-through mark, the
// purge horizon and the generation rows. Purging (retention) never touches
// rows of source_table Bookkeeping, except the oldest generation rows as
// the rule above DocLease describes: the restore check in Vouch needs
// every generation row it keeps to bound each generation's range.
//
// schema is the schema of the synced tables, role the login Since
// connects as (empty skips the grants), tables the synced table names
// (sorted and de-duplicated here, so the output depends only on the set),
// and publication the publication name. The output has no timestamp: the
// same inputs give the same bytes.
func SetupSQL(schema, role string, tables []string, publication string) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }

	qt := Schema + "." + Table
	w("-- Generated by `since setup`. Review it, then apply it as a database\n")
	w("-- administrator. Running it again is safe: it only adds what is missing\n")
	w("-- and never drops, alters or re-creates anything already there. Since\n")
	w("-- itself updates the rows of this table constantly once it runs; the\n")
	w("-- script does not. Apply it with `psql -v ON_ERROR_STOP=1`.\n")
	w("-- It runs as two transactions: the schema first, then the publication.\n\n")
	w("BEGIN;\n\n")

	w("-- The schema and table Since owns. Nothing is added to your tables.\n")
	w("CREATE SCHEMA IF NOT EXISTS %s;\n\n", Schema)
	w("CREATE TABLE IF NOT EXISTS %s (\n", qt)
	w("  source_table text      NOT NULL,   -- '%s' for Since's own bookkeeping rows\n", Bookkeeping)
	w("  doc_id     text        NOT NULL,   -- canonical key text; its sort order is never relied on\n")
	w("  scope      text        NOT NULL,   -- canonical scope key; '*' for scopes:false tables; '' when in no scope\n")
	w("  version    text,                   -- h:<32 hex>; NULL when unknown\n")
	w("  edits      integer,                -- how many times it changed; server-internal\n")
	w("  position   bigint,                 -- the cursor\n")
	w("  txn        bigint,                 -- position of the first change of the same source transaction\n")
	w("  changed_at timestamptz,            -- source commit time\n")
	w("  parent     text,                   -- scopeFk parent key, for children\n")
	w("  deleted    boolean     NOT NULL DEFAULT false,\n")
	w("  data       jsonb,                  -- bookkeeping values on '%s' rows\n", Bookkeeping)
	w("  PRIMARY KEY (source_table, doc_id, scope)\n")
	w(");\n\n")

	w("CREATE UNIQUE INDEX IF NOT EXISTS %s ON %s (source_table, doc_id) WHERE NOT deleted;\n", IndexLive, qt)
	w("CREATE INDEX IF NOT EXISTS %s ON %s (scope, position);\n", IndexScopePosition, qt)
	w("CREATE INDEX IF NOT EXISTS %s ON %s (position);\n", IndexPosition, qt)
	w("CREATE INDEX IF NOT EXISTS %s ON %s (source_table, parent) WHERE parent IS NOT NULL;\n\n", IndexParent, qt)

	w("-- Every change updates an indexed column, so rows are rewritten often:\n")
	w("-- vacuum early and without throttling.\n")
	w("ALTER TABLE %s SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_analyze_scale_factor = 0.02, autovacuum_vacuum_cost_delay = 0);\n\n", qt)

	if role != "" {
		w("-- What the role Since connects as may do with it.\n")
		w("GRANT USAGE ON SCHEMA %s TO %s;\n", Schema, quoteIdent(role))
		w("GRANT SELECT, INSERT, UPDATE, DELETE ON %s TO %s;\n\n", qt, quoteIdent(role))
	} else {
		w("-- No role was given, so no grants are printed. Run `since setup -role NAME`\n")
		w("-- for the role Since connects as.\n\n")
	}

	w("-- Bookkeeping rows, inserted only if missing: a re-run never resets\n")
	w("-- the live counters of a running Since.\n")
	w("INSERT INTO %s (source_table, doc_id, scope, data) VALUES\n", qt)
	seedData := map[string]string{DocLease: `{}`, DocPosition: `{"n": 0}`, DocAppliedThrough: `{"n": 0}`, DocPurgeHorizon: `{"n": 0}`}
	var seeds []struct{ doc, data string }
	for _, doc := range SeedDocs {
		seeds = append(seeds, struct{ doc, data string }{doc, seedData[doc]})
	}
	for i, s := range seeds {
		end := ","
		if i == len(seeds)-1 {
			end = ""
		}
		w("  (%s, %s, '', %s::jsonb)%s\n", quoteLiteral(Bookkeeping), quoteLiteral(s.doc), quoteLiteral(s.data), end)
	}
	w("ON CONFLICT DO NOTHING;\n\n")

	w("COMMIT;\n\n")

	list := publicationTables(schema, tables)
	pub := quoteIdent(publication)
	if len(list) == 0 {
		w("-- No tables are configured, so no publication is printed.\n")
		return b.String()
	}

	w("-- The change feed reads this publication. It lists the synced tables\n")
	w("-- explicitly and never since.%s. A publication that exists is only\n", Table)
	w("-- added to: missing tables are added, nothing is removed or changed. One\n")
	w("-- created FOR ALL TABLES is refused below, because it would publish\n")
	w("-- since.%s; follow the steps in the message. ADD TABLE takes a brief\n", Table)
	w("-- ShareUpdateExclusive lock on each table (it blocks DDL and VACUUM on\n")
	w("-- that table for a moment, never the application's writes).\n")
	w("BEGIN;\n\n")
	w("DO $since$\n")
	w("BEGIN\n")
	w("  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = %s) THEN\n", quoteLiteral(publication))
	w("    CREATE PUBLICATION %s FOR TABLE %s WITH (publish = 'insert, update, delete, truncate');\n", pub, strings.Join(list, ", "))
	w("  ELSIF (SELECT puballtables FROM pg_publication WHERE pubname = %s) THEN\n", quoteLiteral(publication))
	w("    RAISE EXCEPTION %s;\n", quoteLiteral(allTablesMessage(pub)))
	w("  ELSE\n")
	for _, t := range list {
		w("    BEGIN\n")
		w("      ALTER PUBLICATION %s ADD TABLE %s;\n", pub, t)
		w("    EXCEPTION WHEN duplicate_object THEN NULL;\n")
		w("    END;\n")
	}
	w("  END IF;\n")
	w("END\n")
	w("$since$;\n\n")
	w("COMMIT;\n")
	return b.String()
}

// allTablesMessage is the error a FOR ALL TABLES publication raises: the
// three steps the administrator takes. pub is already quoted. The percent
// sign is doubled because RAISE reads it as a placeholder.
func allTablesMessage(pub string) string {
	msg := fmt.Sprintf("publication %s is FOR ALL TABLES, which this script never drops or narrows. "+
		"Do this: (1) stop Since; (2) run DROP PUBLICATION %s; (3) run this script again.", pub, pub)
	return strings.ReplaceAll(msg, "%", "%%")
}

// publicationTables qualifies, quotes, sorts and de-duplicates the table
// names.
func publicationTables(schema string, tables []string) []string {
	names := slices.Clone(tables)
	slices.Sort(names)
	names = slices.Compact(names)
	out := make([]string, len(names))
	for i, t := range names {
		out[i] = quoteIdent(schema) + "." + quoteIdent(t)
	}
	return out
}
