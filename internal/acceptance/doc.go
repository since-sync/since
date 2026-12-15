// Package acceptance holds the acceptance matrix: one table-driven suite
// that starts the real server binary against a real database and drives it
// over HTTP with real instances of the Go client core, each with its own
// in-memory host. It runs unchanged for every database kind whose test
// variable is set (SINCE_TEST_PG, SINCE_TEST_MONGO, SINCE_TEST_MSSQL). The
// package has tests only.
package acceptance
