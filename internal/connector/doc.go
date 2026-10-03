// Package connector defines the contract every database connector implements:
// consume the native change feed into journal entries, introspect the catalog
// (primary keys, scope columns, foreign keys, indexes), run scoped snapshot
// and fetch-by-id queries, and apply pushed writes inside a transaction.
//
// The sync engine contains no database-specific logic; all of it lives in a
// connector.
package connector
