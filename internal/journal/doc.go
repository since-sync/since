// Package journal is the server's record of what changed.
//
// Each entry holds sequence, table, row id, operation, scopes, and a hash of
// the row at capture time. It holds no application data. The journal is a
// buffer, not a store: it is bounded by retention and can be rebuilt from the
// source database at any time.
package journal
