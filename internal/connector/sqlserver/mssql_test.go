package sqlserver

// Test helpers for the tests that need a SQL Server: they skip unless
// SINCE_TEST_MSSQL names one (a sqlserver:// URL of a login that may create
// databases, such as sqlserver://sa:<password>@localhost:1433), and each
// test gets a database of its own, dropped when it ends.

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/changes"
)

// testURL is the server SINCE_TEST_MSSQL names, or a skip.
func testURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("SINCE_TEST_MSSQL")
	if u == "" {
		t.Skip("SINCE_TEST_MSSQL is not set (a sqlserver:// URL of a login that may create databases); this test needs a SQL Server")
	}
	return u
}

// dsn is the server URL with the database and app name set.
func dsn(t *testing.T, raw, db, app string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("SINCE_TEST_MSSQL: %v", err)
	}
	q := u.Query()
	if db != "" {
		q.Set("database", db)
	}
	if app != "" {
		q.Set("app name", app)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// openDB opens a pool and closes it when t ends.
func openDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlserver", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// quoteIdent quotes a SQL Server identifier.
func quoteIdent(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }

// tempDB creates a database of its own for t with snapshot isolation and
// Change Tracking on, as the test helper of design 11.2 does, and drops it
// when t ends. It returns the database name and an admin pool on it.
func tempDB(t *testing.T) (string, *sql.DB) {
	t.Helper()
	raw := testURL(t)
	master := openDB(t, dsn(t, raw, "master", "since-test"))
	var b [6]byte
	rand.Read(b[:])
	name := "since_test_" + hex.EncodeToString(b[:])
	ctx := context.Background()
	if _, err := master.ExecContext(ctx, "CREATE DATABASE "+quoteIdent(name)); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		master.Exec("ALTER DATABASE " + quoteIdent(name) + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
		master.Exec("DROP DATABASE " + quoteIdent(name))
	})
	for _, stmt := range []string{
		"ALTER DATABASE " + quoteIdent(name) + " SET ALLOW_SNAPSHOT_ISOLATION ON",
		"ALTER DATABASE " + quoteIdent(name) + " SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON)",
	} {
		if _, err := master.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return name, openDB(t, dsn(t, raw, name, "since-test"))
}

// runScript applies a T-SQL script batch by batch, as sqlcmd does, on one
// connection so its SET options hold for every batch.
func runScript(t *testing.T, db *sql.DB, script string) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, batch := range changes.SplitBatches(script) {
		if _, err := conn.ExecContext(ctx, batch); err != nil {
			t.Fatalf("setup batch failed: %v\n%s", err, batch)
		}
	}
}

// exec runs statements on db, failing t on an error.
func exec(t *testing.T, db *sql.DB, stmts ...string) {
	t.Helper()
	for _, s := range stmts {
		if _, err := db.ExecContext(context.Background(), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}
