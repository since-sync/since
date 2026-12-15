package changes

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	_ "github.com/microsoft/go-mssqldb"
)

func goldenSQLServer() string {
	return SQLServerSetupScript(SQLServerSetup{
		Schema:   "dbo",
		Role:     "since_app",
		Tables:   []string{"employees", "shift_types", "Training Records"},
		Writable: []string{"employees", "Training Records"},
	})
}

// The SQL Server setup script is what a DBA reviews, so a change to it must
// be deliberate: the bytes are pinned by a golden file.
func TestSQLServerSetupScriptGolden(t *testing.T) {
	path := filepath.Join("testdata", "setup.golden.mssql.sql")
	got := goldenSQLServer()
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("setup script differs from %s (run go test ./internal/changes -update if intended):\n%s", path, got)
	}
}

func TestSQLServerSetupScriptIsStable(t *testing.T) {
	a := SQLServerSetupScript(SQLServerSetup{Role: "r", Tables: []string{"b", "a", "c"}, Writable: []string{"c", "a"}})
	b := SQLServerSetupScript(SQLServerSetup{Schema: "dbo", Role: "r", Tables: []string{"c", "a", "b", "a"}, Writable: []string{"a", "c", "c"}, RetentionDays: 2})
	if a != b {
		t.Error("the same sets in another order, with duplicates or with the defaults spelled out must give the same bytes")
	}
	if strings.ContainsAny(a, "\u2013\u2014") {
		t.Error("dash character in output")
	}
}

func TestSQLServerSetupScriptPieces(t *testing.T) {
	out := SQLServerSetupScript(SQLServerSetup{Schema: "ops]x", Role: "us'er]", Tables: []string{"orders", "sites"}, Writable: []string{"orders"}, RetentionDays: 7})
	for _, want := range []string{
		"ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON;",
		"ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 7 DAYS, AUTO_CLEANUP = ON);",
		"IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID(N'[ops]]x].[orders]'))",
		"ALTER TABLE [ops]]x].[orders] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF);",
		"ALTER TABLE [ops]]x].[sites] ENABLE CHANGE_TRACKING",
		"doc_id       varbinary(1000) NOT NULL",
		"scope        varbinary(500)  NOT NULL",
		"source_table varbinary(128)  NOT NULL",
		"CONSTRAINT since_changes_row PRIMARY KEY CLUSTERED (row_id)",
		"SET (LOCK_ESCALATION = DISABLE)",
		"CREATE UNIQUE NONCLUSTERED INDEX since_changes_pk ON [since].[since_changes] (source_table, doc_id, scope);",
		"CREATE UNIQUE NONCLUSTERED INDEX since_changes_live_idx ON [since].[since_changes] (source_table, doc_id) WHERE deleted = 0;",
		"CREATE NONCLUSTERED INDEX since_changes_scope_position_idx ON [since].[since_changes] (scope, position, doc_id) INCLUDE (deleted);",
		"CREATE NONCLUSTERED INDEX since_changes_position_idx ON [since].[since_changes] (position, scope, doc_id);",
		"CREATE NONCLUSTERED INDEX since_changes_parent_idx ON [since].[since_changes] (source_table, parent) WHERE parent IS NOT NULL;",
		"0x7E73696E6365 /* '~since' */", "0x6C65617365 /* 'lease' */", "0x6964656E74697479 /* 'identity' */",
		"NEWID()",
		"GRANT SELECT, VIEW CHANGE TRACKING, VIEW DEFINITION ON OBJECT::[ops]]x].[orders] TO [since_sync];",
		"GRANT SELECT, VIEW CHANGE TRACKING, VIEW DEFINITION ON OBJECT::[ops]]x].[sites] TO [since_sync];",
		"GRANT INSERT, UPDATE ON OBJECT::[ops]]x].[orders] TO [since_sync];",
		"GRANT SELECT, INSERT, UPDATE, DELETE ON SCHEMA::[since] TO [since_sync];",
		"WHERE r.name = N'since_sync' AND m.name = N'us''er]')",
		"ALTER ROLE [since_sync] ADD MEMBER [us'er]]];",
		"SET QUOTED_IDENTIFIER ON;",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("script lacks %s:\n%s", want, out)
		}
	}
	if strings.Contains(out, "GRANT INSERT, UPDATE ON OBJECT::[ops]]x].[sites]") {
		t.Error("a read-only table was granted INSERT and UPDATE")
	}
	if strings.Contains(out, "DELETE ON OBJECT") || strings.Contains(out, "DROP ") {
		t.Error("the script grants DELETE on an application table or drops something")
	}
	none := SQLServerSetupScript(SQLServerSetup{Tables: []string{"orders"}})
	if strings.Contains(none, "CREATE ROLE") || strings.Contains(none, "GRANT ") || !strings.Contains(none, "No role was given") {
		t.Errorf("a script without a role prints one:\n%s", none)
	}
	if !strings.Contains(none, "CHANGE_RETENTION = 2 DAYS") || !strings.Contains(none, "OBJECT_ID(N'[dbo].[orders]')") {
		t.Errorf("the defaults are not dbo and two days:\n%s", none)
	}
	if empty := SQLServerSetupScript(SQLServerSetup{}); !strings.Contains(empty, "No tables are configured") {
		t.Errorf("a script without tables:\n%s", empty)
	}
}

// Every statement that changes something is guarded by a look at the
// catalog, except the GRANTs, which are idempotent by nature.
func TestSQLServerSetupScriptGuards(t *testing.T) {
	lines := strings.Split(goldenSQLServer(), "\n")
	for i, line := range lines {
		s := strings.TrimSpace(line)
		if !regexp.MustCompile(`^(ALTER DATABASE|ALTER TABLE \[dbo\]|EXEC\(N'CREATE|CREATE (UNIQUE )?NONCLUSTERED|INSERT INTO|ALTER ROLE)`).MatchString(s) {
			continue
		}
		prev := strings.TrimSpace(lines[i-1])
		if !strings.HasPrefix(prev, "IF ") && !strings.HasPrefix(prev, "WHERE ") {
			t.Errorf("line %d is not guarded: %s (after %s)", i+1, s, prev)
		}
	}
	batches := SplitBatches(goldenSQLServer())
	if len(batches) < 8 {
		t.Errorf("%d batches", len(batches))
	}
	for _, b := range batches {
		if regexp.MustCompile(`(?mi)^\s*GO\s*$`).MatchString(b) {
			t.Errorf("a batch still holds a GO line:\n%s", b)
		}
	}
}

func TestSplitBatches(t *testing.T) {
	got := SplitBatches("SELECT 1;\nGO\n\n  go  \nSELECT 2;\nSELECT 'GO';\nGO\n")
	if len(got) != 2 || got[0] != "SELECT 1;\n" || got[1] != "SELECT 2;\nSELECT 'GO';\n" {
		t.Errorf("SplitBatches = %q", got)
	}
}

// mssqlURL is the server SINCE_TEST_MSSQL names, or a skip.
func mssqlURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("SINCE_TEST_MSSQL")
	if u == "" {
		t.Skip("SINCE_TEST_MSSQL is not set (a sqlserver:// URL of a server where this login may create databases)")
	}
	return u
}

// withDatabase is the URL with the database parameter set.
func withDatabase(t *testing.T, raw, db string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("database", db)
	u.RawQuery = q.Encode()
	return u.String()
}

// The setup script applied twice to a throwaway database: the first run
// creates everything, the second changes nothing (the counter moved in
// between stays where it is, the identity keeps its id).
func TestSQLServerSetupScriptIdempotent(t *testing.T) {
	raw := mssqlURL(t)
	ctx := context.Background()
	admin, err := sql.Open("sqlserver", raw)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := fmt.Sprintf("since_setup_%d", time.Now().UnixNano())
	user := name + "_user"
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+sqlIdent(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec("ALTER DATABASE " + sqlIdent(name) + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
		admin.Exec("DROP DATABASE " + sqlIdent(name))
	})
	db, err := sql.Open("sqlserver", withDatabase(t, raw, name))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		"CREATE USER " + sqlIdent(user) + " WITHOUT LOGIN",
		"CREATE TABLE dbo.orders (id int NOT NULL PRIMARY KEY, total decimal(10,2) NULL)",
		"CREATE TABLE dbo.sites (id uniqueidentifier NOT NULL PRIMARY KEY)",
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	script := SQLServerSetupScript(SQLServerSetup{Role: user, Tables: []string{"orders", "sites"}, Writable: []string{"orders"}, RetentionDays: 3})
	apply := func() {
		t.Helper()
		for _, batch := range SplitBatches(script) {
			if _, err := db.ExecContext(ctx, batch); err != nil {
				t.Fatalf("batch failed: %v\n%s", err, batch)
			}
		}
	}
	bk := func(doc string) string {
		return fmt.Sprintf("source_table = CONVERT(varbinary(128), '%s') AND doc_id = CONVERT(varbinary(1000), '%s') AND scope = 0x", Bookkeeping, doc)
	}
	state := func() (id string, n int64) {
		t.Helper()
		if err := db.QueryRowContext(ctx, "SELECT JSON_VALUE(data, '$.id') FROM since.since_changes WHERE "+bk(DocIdentity)).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, "SELECT CAST(JSON_VALUE(data, '$.n') AS bigint) FROM since.since_changes WHERE "+bk(DocPosition)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return id, n
	}

	apply()
	id, n := state()
	if !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(id) || n != 0 {
		t.Fatalf("seeded identity %q, counter %d", id, n)
	}
	if _, err := db.ExecContext(ctx, "UPDATE since.since_changes SET data = JSON_MODIFY(data, '$.n', 5) WHERE "+bk(DocPosition)); err != nil {
		t.Fatal(err)
	}
	apply()
	if id2, n2 := state(); id2 != id || n2 != 5 {
		t.Errorf("after the second run: identity %q (was %q), counter %d (was 5)", id2, id, n2)
	}

	var snapshot, retention int
	if err := db.QueryRowContext(ctx, `SELECT d.snapshot_isolation_state, c.retention_period
		FROM sys.databases AS d JOIN sys.change_tracking_databases AS c ON c.database_id = d.database_id
		WHERE d.database_id = DB_ID()`).Scan(&snapshot, &retention); err != nil {
		t.Fatal(err)
	}
	if snapshot != 1 || retention != 3 {
		t.Errorf("snapshot isolation state %d, Change Tracking retention %d", snapshot, retention)
	}
	var tracked int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sys.change_tracking_tables WHERE object_id IN (OBJECT_ID('dbo.orders'), OBJECT_ID('dbo.sites'))`).Scan(&tracked); err != nil || tracked != 2 {
		t.Errorf("tracked tables %d %v", tracked, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID('since.since_changes')`).Scan(&tracked); err != nil || tracked != 0 {
		t.Errorf("since_changes is tracked: %d %v", tracked, err)
	}
	for _, idx := range SQLServerIndexes {
		var unique, filtered bool
		if err := db.QueryRowContext(ctx, `SELECT is_unique, has_filter FROM sys.indexes WHERE object_id = OBJECT_ID('since.since_changes') AND name = @p1`, idx.Name).Scan(&unique, &filtered); err != nil {
			t.Errorf("index %s: %v", idx.Name, err)
			continue
		}
		if unique != idx.Unique || filtered != (idx.Filter != "") {
			t.Errorf("index %s: unique %v filtered %v", idx.Name, unique, filtered)
		}
	}
	var docType string
	if err := db.QueryRowContext(ctx, `SELECT TYPE_NAME(system_type_id) FROM sys.columns WHERE object_id = OBJECT_ID('since.since_changes') AND name = 'doc_id'`).Scan(&docType); err != nil || docType != "varbinary" {
		t.Errorf("doc_id is %q %v", docType, err)
	}
	var member int
	if err := db.QueryRowContext(ctx, `SELECT IS_ROLEMEMBER('since_sync', @p1)`, user).Scan(&member); err != nil || member != 1 {
		t.Errorf("the user is not in since_sync: %d %v", member, err)
	}
	var perms int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sys.database_permissions AS p
		WHERE p.grantee_principal_id = DATABASE_PRINCIPAL_ID('since_sync') AND p.major_id = OBJECT_ID('dbo.sites')
		  AND p.permission_name IN ('INSERT', 'UPDATE', 'DELETE')`).Scan(&perms); err != nil || perms != 0 {
		t.Errorf("the read-only table has %d write grants %v", perms, err)
	}

	// The rights as the user holds them, asked the way check-config asks:
	// INSERT on the table (there is no column-level INSERT), UPDATE per
	// column, and the since schema's four rights.
	// One batch, so the impersonation and its REVERT stay in one scope.
	var ordersInsert, ordersUpdate, sitesInsert, sitesSelect, sinceRights int
	err = db.QueryRowContext(ctx, `EXECUTE AS USER = `+sqlString(user)+`;
		DECLARE @r TABLE (oi int, ou int, si int, ss int, sr int);
		INSERT INTO @r SELECT
		ISNULL(HAS_PERMS_BY_NAME('[dbo].[orders]', 'OBJECT', 'INSERT'), 0),
		ISNULL(HAS_PERMS_BY_NAME('[dbo].[orders]', 'OBJECT', 'UPDATE', 'total', 'COLUMN'), 0),
		ISNULL(HAS_PERMS_BY_NAME('[dbo].[sites]', 'OBJECT', 'INSERT'), 0),
		ISNULL(HAS_PERMS_BY_NAME('[dbo].[sites]', 'OBJECT', 'SELECT', 'id', 'COLUMN'), 0),
		ISNULL(HAS_PERMS_BY_NAME('[since].[since_changes]', 'OBJECT', 'SELECT'), 0) + ISNULL(HAS_PERMS_BY_NAME('[since].[since_changes]', 'OBJECT', 'INSERT'), 0)
		  + ISNULL(HAS_PERMS_BY_NAME('[since].[since_changes]', 'OBJECT', 'UPDATE'), 0) + ISNULL(HAS_PERMS_BY_NAME('[since].[since_changes]', 'OBJECT', 'DELETE'), 0);
		REVERT;
		SELECT oi, ou, si, ss, sr FROM @r;`).
		Scan(&ordersInsert, &ordersUpdate, &sitesInsert, &sitesSelect, &sinceRights)
	if err != nil {
		t.Fatal(err)
	}
	if ordersInsert != 1 || ordersUpdate != 1 || sitesInsert != 0 || sitesSelect != 1 || sinceRights != 4 {
		t.Errorf("as the user: orders insert %d update %d, sites insert %d select %d, since_changes rights %d of 4",
			ordersInsert, ordersUpdate, sitesInsert, sitesSelect, sinceRights)
	}
}

// A configured table without a primary key stops the script before anything
// changes, naming the table; and when the error is passed over (a tool that
// does not stop at the first error), the schema, the role and the grants
// are still in place because Change Tracking on the tables comes last.
func TestSQLServerSetupScriptTableWithoutKey(t *testing.T) {
	raw := mssqlURL(t)
	ctx := context.Background()
	admin, err := sql.Open("sqlserver", raw)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := fmt.Sprintf("since_setup_nokey_%d", time.Now().UnixNano())
	user := name + "_user"
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+sqlIdent(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec("ALTER DATABASE " + sqlIdent(name) + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
		admin.Exec("DROP DATABASE " + sqlIdent(name))
	})
	db, err := sql.Open("sqlserver", withDatabase(t, raw, name))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		"CREATE USER " + sqlIdent(user) + " WITHOUT LOGIN",
		"CREATE TABLE dbo.orders (id int NOT NULL PRIMARY KEY)",
		"CREATE TABLE dbo.audit_log (note varchar(20) NULL)",
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	script := SQLServerSetupScript(SQLServerSetup{Role: user, Tables: []string{"orders", "audit_log"}})
	batches := SplitBatches(script)

	// Stopping at the first error, as sqlcmd -b does.
	var stopped error
	for _, batch := range batches {
		if _, err := db.ExecContext(ctx, batch); err != nil {
			stopped = err
			break
		}
	}
	if stopped == nil || !strings.Contains(stopped.Error(), "[dbo].[audit_log] has no primary key") || !strings.Contains(stopped.Error(), "Nothing was changed") {
		t.Fatalf("want one clear error naming the table, got %v", stopped)
	}
	var cnt int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM sys.change_tracking_databases WHERE database_id = DB_ID()) + (SELECT COUNT(*) FROM sys.schemas WHERE name = 'since')`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("something changed before the error: %d %v", cnt, err)
	}

	// Passing the error over: the grants do not depend on the failing statement.
	for _, batch := range batches {
		db.ExecContext(ctx, batch)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sys.database_permissions WHERE grantee_principal_id = DATABASE_PRINCIPAL_ID('since_sync') AND permission_name = 'SELECT'`).Scan(&cnt); err != nil || cnt < 2 {
		t.Errorf("grants missing after a failed table: %d %v", cnt, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID('dbo.orders')`).Scan(&cnt); err != nil || cnt != 1 {
		t.Errorf("the table with a key is not tracked: %d %v", cnt, err)
	}
}
