// Package connector defines the contract every database connector implements:
// consume the native change feed into journal entries, introspect the catalog
// (primary keys, scope columns, foreign keys, indexes), run scoped snapshot
// and fetch-by-id queries, and apply pushed writes inside a transaction.
//
// The sync engine contains no database-specific logic; all of it lives in a
// connector.
package connector

import (
	"context"
	"strings"

	"github.com/since-sync/since/internal/version"
)

// KeySep joins the parts of a composite primary key into one string.
const KeySep = "\x1f"

// JoinKey renders primary-key parts as the journal and protocol key string.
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
}

// Reader is the read side of a connector: everything pull needs.
type Reader interface {
	// Snapshot returns up to limit rows of table within the scope filter,
	// ordered by primary key, starting after afterKey ("" for the first
	// page). more is true when rows remain. For a scopeFk table the filter
	// applies to the parent and the query joins through the foreign key.
	Snapshot(ctx context.Context, table string, scopeCols, scopeVals []string, afterKey string, limit int) (rows []Row, lastKey string, more bool, err error)

	// Fetch returns the current rows for the given keys. Keys that no
	// longer exist are simply absent from the result.
	Fetch(ctx context.Context, table string, keys []string) ([]Row, error)

	// ParentScope returns the scope column values of the row in table with
	// the given primary key, as strings, or false when it does not exist.
	// Used to stamp scopeFk children and to check scope on push.
	ParentScope(table, key string) (map[string]string, bool, error)
}

// ConstraintError is a write the database refused: unique, foreign key,
// check, or not-null. Detail is the database's message with values
// redacted where the connector can.
type ConstraintError struct {
	Constraint string
	Detail     string
}

func (e *ConstraintError) Error() string { return "constraint " + e.Constraint + ": " + e.Detail }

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
	// Insert writes a new row from the given column values and returns it
	// as stored (defaults applied), with its version.
	Insert(ctx context.Context, table string, values map[string]any) (Row, error)
	// Update sets the given columns on the row and returns it as stored.
	Update(ctx context.Context, table, key string, set map[string]any) (Row, error)
	// Delete removes the row.
	Delete(ctx context.Context, table, key string) error
	Commit() error
	Rollback() error
}
