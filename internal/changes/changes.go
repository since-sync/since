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
//   - DocConfigHash: {"hash": string}, the synced-column and scope configuration.
//   - DocSetupEnd: {"n": int}, the end position of the first setup scan.
//   - GenerationDoc(n): {"start": int, "owner": string, "at": RFC 3339 timestamp}.
const (
	DocLease          = "lease"
	DocPosition       = "position"
	DocAppliedThrough = "applied_through"
	DocFeedPosition   = "feed_position"
	DocPurgeHorizon   = "purge_horizon"
	DocConfigHash     = "config_hash"
	DocSetupEnd       = "setup_end"

	generationPrefix = "generation:"
	generationDigits = 20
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
	// ReasonPurged: the cursor's position is below the purge horizon.
	ReasonPurged = "purged"
	// ReasonRestored: the cursor's generation is unknown, or its position
	// lies beyond its generation's recorded range, which means the
	// database went back to an earlier point.
	ReasonRestored = "restored"
)

var (
	// ErrLeaseLost is returned when a write is fenced: the owner no longer
	// holds a live lease, so another instance may be writing. The caller
	// must stop feeding, not retry the write. A WriteTx that returns it
	// has already rolled back.
	ErrLeaseLost = errors.New("changes: the writer lease is no longer held")
	// ErrNotSetUp is returned when the since schema, the table or its
	// bookkeeping rows are missing. The fix is to run `since setup` and
	// apply its output.
	ErrNotSetUp = errors.New("changes: the since_changes table is not set up; run `since setup | psql` as a database administrator")
)

// Lease is the writer lease as the holder sees it after acquiring it.
type Lease struct {
	// Owner is the instance id that holds the lease.
	Owner string
	// Generation is the generation this acquisition started (section 7).
	Generation int64
	// Expires is when the lease lapses unless renewed, by the database's
	// clock.
	Expires time.Time
}

// Generation is one recorded lease acquisition. Its positions run from
// Start up to the next generation's Start minus one; the newest
// generation runs up to the current position counter.
type Generation struct {
	// Number identifies the generation, starting at 1 and increasing by
	// one on every acquisition.
	Number int64
	// Start is the first position this generation may assign: the
	// position counter at acquisition plus one.
	Start int64
	// Owner is the instance that acquired the lease.
	Owner string
	// At is the acquisition time, by the database's clock.
	At time.Time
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

	// Begin starts a write transaction for owner. The lease is checked
	// (and extended) as the transaction's first statement: if owner does
	// not hold a live lease, Begin returns ErrLeaseLost and no
	// transaction is open. Every later write in the transaction happens
	// under that fence, and Commit fails with ErrLeaseLost if the lease
	// was lost meanwhile.
	Begin(ctx context.Context, owner string) (WriteTx, error)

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

	// Vouch says whether a cursor made of generation gen and position pos
	// can be trusted. It returns "" when it can, ReasonPurged when pos is
	// below the purge horizon, and ReasonRestored when gen is unknown or
	// pos lies beyond gen's recorded range (the counter, for the newest
	// generation). A cursor at position 0 with generation 0 (a device
	// that has never pulled) is the caller's to treat as a first pull and
	// is not passed here.
	Vouch(ctx context.Context, gen, pos int64) (reason string, err error)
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
	NextPositions(ctx context.Context, n int) (first, last int64, err error)

	// SetAppliedThrough moves applied_through to pos. It never moves
	// backwards: a pos below the current value is an error.
	SetAppliedThrough(ctx context.Context, pos int64) error

	// SetFeedPosition records the feed position (a Postgres LSN as text)
	// in the same transaction as the changes it covers.
	SetFeedPosition(ctx context.Context, position string) error

	// Get returns the data of a bookkeeping row. ok is false when the row
	// does not exist.
	Get(ctx context.Context, docID string) (data json.RawMessage, ok bool, err error)

	// Set creates or replaces the data of a bookkeeping row. data must be
	// a JSON object.
	Set(ctx context.Context, docID string, data json.RawMessage) error

	// Commit makes the transaction's writes visible, after checking the
	// lease once more. It returns ErrLeaseLost if the lease lapsed or
	// passed to another owner since Begin.
	Commit(ctx context.Context) error

	// Rollback abandons the transaction.
	Rollback(ctx context.Context) error
}

// quoteIdent quotes a Postgres identifier.
func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// quoteLiteral quotes a Postgres string literal.
func quoteLiteral(s string) string { return `'` + strings.ReplaceAll(s, `'`, `''`) + `'` }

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
// administrator; Since never applies it. Applying it again changes nothing.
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
	w("-- administrator. Running it again changes nothing. Apply it with\n")
	w("-- `psql -v ON_ERROR_STOP=1`; it runs as one transaction.\n\n")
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

	w("-- Bookkeeping rows. Existing rows are never touched.\n")
	w("INSERT INTO %s (source_table, doc_id, scope, data) VALUES\n", qt)
	seeds := []struct{ doc, data string }{
		{DocLease, `{}`}, {DocPosition, `{"n": 0}`}, {DocAppliedThrough, `{"n": 0}`}, {DocPurgeHorizon, `{"n": 0}`},
	}
	for i, s := range seeds {
		end := ","
		if i == len(seeds)-1 {
			end = ""
		}
		w("  (%s, %s, '', %s::jsonb)%s\n", quoteLiteral(Bookkeeping), quoteLiteral(s.doc), quoteLiteral(s.data), end)
	}
	w("ON CONFLICT DO NOTHING;\n\n")

	list := publicationTables(schema, tables)
	pub := quoteIdent(publication)
	if len(list) == 0 {
		w("-- No tables are configured, so no publication is printed.\n\n")
	} else {
		joined := strings.Join(list, ", ")
		w("-- The change feed reads this publication. It lists the synced tables\n")
		w("-- explicitly and never since.%s. A publication of this name created\n", Table)
		w("-- FOR ALL TABLES cannot be altered into this form: drop it first\n")
		w("-- (DROP PUBLICATION %s;) and apply this again.\n", pub)
		w("DO $since$\n")
		w("BEGIN\n")
		w("  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = %s) THEN\n", quoteLiteral(publication))
		w("    CREATE PUBLICATION %s FOR TABLE %s;\n", pub, joined)
		w("  END IF;\n")
		w("END\n")
		w("$since$;\n")
		w("ALTER PUBLICATION %s SET TABLE %s;\n", pub, joined)
		w("ALTER PUBLICATION %s SET (publish = 'insert, update, delete, truncate');\n\n", pub)
	}

	w("COMMIT;\n")
	return b.String()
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
