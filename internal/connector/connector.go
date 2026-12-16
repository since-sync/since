// Package connector defines the internal API every database connector
// implements (Connector, in api.go): introspect the catalog (primary keys,
// scope columns, foreign keys, indexes), fetch rows by key, apply pushed
// writes inside a transaction, and follow the native change stream into
// since_changes.
//
// The engine and the server contain no database-specific logic, and
// connectors contain nothing else.
package connector

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// KeySep joins the parts of a composite primary key into one string.
const KeySep = "\x1f"

// JoinKey renders primary-key parts as the protocol key string.
func JoinKey(parts []string) string { return strings.Join(parts, KeySep) }

// SplitKey is the inverse of JoinKey.
func SplitKey(key string) []string { return strings.Split(key, KeySep) }

// Row is one row as delivered to clients: its synced columns, its key, and
// its version.
type Row struct {
	Table   string
	Key     string
	Values  version.Row
	Version string
	// Native is the row as the connector read it from the database, for
	// the connector's own use: a StoredWireDecoder reads the stored type
	// of a field from it. The engine never looks inside. Nil for a
	// connector that needs nothing more than Values.
	Native any
}

// Reader is the read side of a connector: everything pull needs.
type Reader interface {
	// Fetch returns the current rows for the given keys. Keys that no
	// longer exist are simply absent from the result.
	Fetch(ctx context.Context, table string, keys []string) ([]Row, error)
}

// ConstraintError is a write the database refused for a reason that is
// about the change itself: a unique, foreign key, check or not-null
// constraint, a value of the wrong type, or a trigger that raised an
// error or skipped the row. Retrying the same change cannot succeed.
//
// Detail is for the device that sent the change: the database's message,
// which may quote values from that change. LogDetail is for logs and
// operator reports and never contains row values.
type ConstraintError struct {
	Constraint string
	Detail     string
	LogDetail  string
	// Unique says the refusal is a duplicate key: a unique index or the
	// primary key already holds the value. For an insert that can mean
	// another transaction saved the same row a moment earlier, so the
	// engine decides such a push once more before it rejects the change.
	Unique bool
}

func (e *ConstraintError) Error() string { return "constraint " + e.Constraint + ": " + e.Detail }

// PermissionError is a write the database refused for lack of privilege,
// typically a column the role has no column-level grant to write. That is
// how an operator makes columns such as deleted_at or updated_by read-only
// to devices.
type PermissionError struct {
	Detail string
}

func (e *PermissionError) Error() string { return "permission: " + e.Detail }

// PolicyError is a write a row-level security policy refused: the row as
// written would not be visible to Since's role. It is a scope refusal.
type PolicyError struct {
	Detail string
}

func (e *PolicyError) Error() string { return "policy: " + e.Detail }

// ErrBusy is a read the connector turned away because every connection of
// its pool stayed in use for longer than it waits for one. Nothing was
// read; the device asks again after Retry-After.
var ErrBusy = errors.New("every read connection to the database is in use")

// SkippedError is a write the database accepted but did not perform: a
// BEFORE trigger returned NULL, or a policy hides the row from an update.
var SkippedError = &ConstraintError{
	Constraint: "skipped",
	Detail:     "the database skipped this write: a trigger returned NULL, or a row-level security policy hides the row",
	LogDetail:  "the database skipped this write: a trigger returned NULL, or a row-level security policy hides the row",
}

// WireDecoder is implemented by a connector whose column types need a
// pushed value converted before push compares it with the database's row:
// FromWire maps a value as the request body carries it (decoded with
// UseNumber) to the Go value the connector's own reads give for that
// value once stored, so both sides of the comparison come from one
// encoder and a row sent back untouched writes nothing. The value it
// returns is also what the connector is handed to write. Its error names
// the column's type and the forms it accepts; push prefixes the column.
// Without it, push compares and writes values as sent.
type WireDecoder interface {
	FromWire(v any, col config.Column) (any, error)
}

// StoredWireDecoder is a WireDecoder for a database whose stored values
// carry their own types (MongoDB): the type a pushed value is written as
// may depend on the value the row holds now (docs/design/mongodb.md 7.4).
// A connector that implements it is asked by push for every value it
// writes or compares.
//
// FromWireAs converts v, a value as the request body carries it, for the
// column named name. stored is the row as the push's transaction read it,
// or nil for a row that does not exist. write is what the connector is
// handed to write; read is the same value in the form the connector's own
// reads give (Row.Values), which push compares with the stored row and
// checks scope with. The error names the column's type and the forms it
// accepts; push prefixes the column.
type StoredWireDecoder interface {
	WireDecoder
	FromWireAs(v any, name string, col config.Column, stored *Row) (write, read any, err error)
}

// Writer is the write side of a connector: everything push needs.
type Writer interface {
	// Begin opens a transaction for one mutation.
	Begin(ctx context.Context) (Tx, error)
}

// Tx is one mutation's transaction. Get locks the row for the rest of the
// transaction so the compare-and-set and the write are atomic.
type Tx interface {
	// Get returns the current row, locked, or false when it does not exist.
	Get(ctx context.Context, table, key string) (Row, bool, error)
	// Share reads a row under a share lock, or false when it does not
	// exist: a row the change depends on but does not write, such as the
	// parent a scopeFk child takes its scope from. It cannot change until
	// the transaction ends.
	Share(ctx context.Context, table, key string) (Row, bool, error)
	// EntryAny reads the row's entry in since_changes inside this
	// transaction, as changes.Reader.EntryAny does: the live entry, else
	// the newest deleted one; false when there is none.
	EntryAny(ctx context.Context, table, key string) (changes.Entry, bool, error)
	// Insert writes a new row from the given column values and returns it
	// as stored (defaults applied), with its version.
	Insert(ctx context.Context, table string, values map[string]any) (Row, error)
	// Update sets the given columns on the row and returns it as stored.
	Update(ctx context.Context, table, key string, set map[string]any) (Row, error)
	Commit() error
	Rollback() error
}

// BatchWriter is a Writer that can apply a whole push in one transaction:
// one locked read per table and the writes sent together, each isolated so
// one failure does not undo the others. A connector that implements it is
// used for every push; one that does not gets a transaction per change.
type BatchWriter interface {
	BeginBatch(ctx context.Context) (Batch, error)
}

// Batch is one push's transaction.
type Batch interface {
	// Lock reads and locks the rows with the given keys and returns those
	// that exist, by key. Keys are locked in sorted order, so two pushes
	// touching the same rows cannot deadlock.
	Lock(ctx context.Context, table string, keys []string) (map[string]Row, error)
	// Share reads the rows with the given keys under a share lock and
	// returns those that exist, by key: rows a change depends on but does
	// not write, such as the parent a scopeFk child takes its scope from.
	// The rows cannot change until the transaction ends.
	Share(ctx context.Context, table string, keys []string) (map[string]Row, error)
	// Entries reads the entries in since_changes of the given keys of
	// table inside this transaction, by key, as changes.Reader.EntryAny
	// does for one: the live entry, else the newest deleted one. A key
	// without any entry is absent.
	Entries(ctx context.Context, table string, keys []string) (map[string]changes.Entry, error)
	// Apply executes the writes in order. Each runs in its own savepoint:
	// a write the database refuses is rolled back alone and reported in
	// its result, and the others stand. Results align with writes.
	Apply(ctx context.Context, writes []Write) ([]WriteResult, error)
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// Write is one row to insert or update.
type Write struct {
	Table string
	// Key is the row's key. For an insert, Values carries the key column
	// too.
	Key    string
	Insert bool
	// Values are the columns to write: every column of a new row, or the
	// changed columns of an existing one.
	Values map[string]any
}

// WriteResult is the row as stored after a write, or the error that
// refused it (a *ConstraintError when the database refused the data).
type WriteResult struct {
	Row Row
	Err error
}

// WriteAbortedError is what Batch.Apply returns from a database that has
// no savepoints, where a refused write aborts the whole transaction
// (MongoDB): Index is the write, among those Apply was given, that the
// database refused, and Err why (a *ConstraintError or *PermissionError).
// Nothing of the transaction stands. The engine records that change as
// rejected and runs the push again without it as a fresh transaction;
// after a second abort in one push it runs the rest one transaction per
// change (docs/design/mongodb.md 8.4). A connector with savepoints never
// returns it.
type WriteAbortedError struct {
	Index int
	Err   error
}

func (e *WriteAbortedError) Error() string {
	return fmt.Sprintf("write %d refused, transaction aborted: %v", e.Index, e.Err)
}

func (e *WriteAbortedError) Unwrap() error { return e.Err }
