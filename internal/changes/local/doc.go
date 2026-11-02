// Package local keeps an instance's own SQLite copy of since_changes and
// answers page selection and checks from it, so a check costs the
// customer's database nothing.
//
// The copy is derived data. It never decides anything the database has not
// already decided: cursors are vouched for against the database, the
// copy is used only when it has caught up with the applied_through the
// caller read, and any doubt (a missing or damaged file, another database
// identity, a restore, a gap) sends the reader back to the database
// source while the copy is rebuilt from position 0. The copy never causes
// a 409.
//
// Ordering. Pages are ordered by (position, scope, doc_id) compared as
// bytes, and the cursor's tiebreak is compared the same way. The database
// source must order and compare those two columns bytewise too (COLLATE
// "C" in Postgres), or a cursor made by one source could skip or repeat
// entries at one position when the other reads it.
//
// The tables are prefixed lj_ so the copy can share a file with another
// SQLite user without touching its tables.
package local
