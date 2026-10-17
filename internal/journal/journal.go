// Package journal is the server's record of what changed.
//
// Each entry holds sequence, table, row id, operation, scopes, and a hash of
// the row at capture time. It holds no application data. The journal is a
// buffer, not a store: it is bounded by retention and can be rebuilt from
// the source database at any time.
//
// Two reads matter. Pull asks for entries after a cursor that a scope set
// covers, coalesced to the latest entry per row. Push asks whether a row
// has entries after the client's cursor. Both are served from indexes; the
// journal never scans by row content because there is none.
package journal

import (
	"context"
	"errors"
	"strings"
	"time"
)

// Op is the kind of change an entry records.
type Op string

const (
	Insert Op = "insert"
	Update Op = "update"
	Delete Op = "delete"
)

// Entry is one recorded change.
type Entry struct {
	// Seq is the journal's own monotonic sequence. It is assigned on
	// append and is the unit cursors count in.
	Seq uint64
	// Table is the source table or collection.
	Table string
	// Key is the row's primary key as a canonical string. Composite keys
	// are joined with "\x1f" in declared order.
	Key string
	Op  Op
	// Scopes are the stamped "dimension:value" entries, sorted. An entry
	// with no scopes is never delivered.
	Scopes []string
	// Version is the row's version after the change, or "" for a delete.
	Version string
	// At is when the change was captured, for retention. Not a change
	// timestamp from the source.
	At time.Time
}

// ScopeKey joins stamped scopes the way the store indexes them.
func ScopeKey(scopes []string) string { return strings.Join(scopes, "\x1f") }

// Change is what pull returns: the newest entry for a row within the
// requested window, so ten updates to one row are one Change.
type Change struct {
	Table   string
	Key     string
	Op      Op
	Version string
	// Seq is the newest sequence folded into this change; the pull cursor
	// advances past the highest Seq in the batch.
	Seq uint64
}

// Position is a connector's feed position (an LSN, a resume token),
// opaque to the journal and persisted atomically with the entries it
// follows, so a restart resumes the feed exactly where it left off.
type Position struct {
	Connector string
	Pos       string
	// Seq is the journal sequence the position corresponds to.
	Seq uint64
}

// ErrCursorTooOld is returned when a cursor predates the oldest entry the
// journal still holds; the client must bootstrap.
var ErrCursorTooOld = errors.New("cursor predates the journal's retention window")

// TooOld is ErrCursorTooOld with the reason a client cannot resume from
// its cursor, for the response and the logs.
func TooOld(reason string) error { return tooOld(reason) }

type tooOld string

func (e tooOld) Error() string        { return string(e) }
func (e tooOld) Is(target error) bool { return target == ErrCursorTooOld }

// Store is the journal's storage. Implementations must be safe for one
// writer (the feed) and many readers (pull, push) concurrently.
type Store interface {
	// Append records entries in order, assigns their Seq, and persists the
	// feed position reached after them in the same transaction. It returns
	// the last Seq assigned. An empty entries slice with a position just
	// advances the position (the feed saw only uninteresting changes).
	Append(ctx context.Context, entries []Entry, pos Position) (uint64, error)

	// Head returns the newest Seq, or 0 when the journal is empty.
	Head(ctx context.Context) (uint64, error)

	// Oldest returns the oldest Seq still held, or 0 when empty. A cursor
	// below Oldest-1 is too old.
	Oldest(ctx context.Context) (uint64, error)

	// After returns changes with Seq in (after, after+window] that the
	// given scope sets cover, coalesced to the newest per (table, key),
	// in Seq order, at most limit changes. A client's scope set covers an
	// entry when every stamped scope is in the set; callers pass every
	// scope key the set can satisfy (see ScopeKeys). next is the Seq the
	// cursor should advance to; more is true when entries remained. A row
	// with a later entry beyond next is left out: it is delivered at that
	// entry, by which point every row it refers to has been journaled.
	After(ctx context.Context, after uint64, scopeKeys []string, limit int) (changes []Change, next uint64, more bool, err error)

	// Since returns the entries for one row with Seq greater than after,
	// oldest first. Push uses it to tell a client what it missed.
	Since(ctx context.Context, table, key string, after uint64) ([]Entry, error)

	// Latest returns the newest entry for a row, if any entry is held.
	Latest(ctx context.Context, table, key string) (Entry, bool, error)

	// Position returns the persisted feed position for a connector.
	Position(ctx context.Context, connector string) (Position, bool, error)

	// Prune deletes entries captured before cutoff and returns how many.
	// It never deletes the newest entry, so Head is stable across prunes.
	Prune(ctx context.Context, cutoff time.Time) (int64, error)

	// WasDeleted reports whether the row's key was last journaled as a
	// delete, within the deleted-key retention, which outlives the
	// entries themselves. Push uses it so a create retried long after the
	// row was deleted cannot bring the row back.
	WasDeleted(ctx context.Context, table, key string) (bool, error)

	// PruneDeletedKeys forgets deleted keys recorded before cutoff.
	PruneDeletedKeys(ctx context.Context, cutoff time.Time) (int64, error)

	// Epoch returns the journal's epoch: a short random string fixed when
	// the store is created and changed only by RotateEpoch. Cursors carry
	// it, so a cursor from a different epoch is recognized as unusable.
	Epoch(ctx context.Context) (string, error)

	// RotateEpoch replaces the epoch and returns the new value. Every
	// cursor issued under the old epoch becomes too old; entries are kept.
	// The feed rotates when it cannot resume exactly where it left off.
	RotateEpoch(ctx context.Context) (string, error)

	Close() error
}
