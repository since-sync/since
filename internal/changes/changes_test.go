package changes

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lib/pq"
)

var update = flag.Bool("update", false, "rewrite the golden files")

func goldenSQL() string {
	return SetupSQL("public", "since_rw", []string{"employees", "sites", "Training Records"}, "since_pub")
}

// The setup SQL is what an administrator reviews, so a change to it must
// be deliberate: the bytes are pinned by a golden file.
func TestSetupSQLGolden(t *testing.T) {
	path := filepath.Join("testdata", "setup.golden.sql")
	got := goldenSQL()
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
		t.Errorf("setup SQL differs from %s (run go test ./internal/changes -update if intended):\n%s", path, got)
	}
}

func TestSetupSQLIsStable(t *testing.T) {
	a := SetupSQL("public", "r", []string{"b", "a", "c"}, "p")
	b := SetupSQL("public", "r", []string{"c", "a", "b", "a"}, "p")
	if a != b {
		t.Error("the same set of tables in another order or with a duplicate must give the same bytes")
	}
	if strings.ContainsRune(a, 0x2014) {
		t.Error("em-dash in output")
	}
}

func TestSetupSQLTablesQuotedAndSorted(t *testing.T) {
	out := SetupSQL("hr", "r", []string{"zeta", "Alpha", `we"ird`, "beta"}, "since_pub")
	want := `"hr"."Alpha", "hr"."beta", "hr"."we""ird", "hr"."zeta"`
	if n := strings.Count(out, "FOR TABLE "+want+" WITH"); n != 1 {
		t.Errorf("sorted quoted list appears %d times in CREATE PUBLICATION, want 1:\n%s", n, out)
	}
	// One guarded ADD per table, in the same order.
	last := -1
	for _, tbl := range []string{`"hr"."Alpha"`, `"hr"."beta"`, `"hr"."we""ird"`, `"hr"."zeta"`} {
		stmt := `ALTER PUBLICATION "since_pub" ADD TABLE ` + tbl + ";"
		if strings.Count(out, stmt) != 1 {
			t.Errorf("want exactly one %q", stmt)
		}
		if i := strings.Index(out, stmt); i < last {
			t.Errorf("%s is out of order", stmt)
		} else {
			last = i
		}
	}
	if strings.Contains(out, "CREATE PUBLICATION \"since_pub\" FOR ALL") {
		t.Error("the publication must list tables explicitly")
	}
}

func TestSetupSQLPieces(t *testing.T) {
	out := SetupSQL("public", "app user", []string{"t"}, "pub")
	for _, want := range []string{
		"CREATE SCHEMA IF NOT EXISTS since;",
		"CREATE TABLE IF NOT EXISTS since.since_changes (",
		"PRIMARY KEY (source_table, doc_id, scope)",
		"CREATE UNIQUE INDEX IF NOT EXISTS since_changes_live_idx ON since.since_changes (source_table, doc_id) WHERE NOT deleted;",
		"CREATE INDEX IF NOT EXISTS since_changes_scope_position_idx ON since.since_changes (scope, position);",
		"CREATE INDEX IF NOT EXISTS since_changes_position_idx ON since.since_changes (position);",
		"CREATE INDEX IF NOT EXISTS since_changes_parent_idx ON since.since_changes (source_table, parent) WHERE parent IS NOT NULL;",
		"autovacuum_vacuum_scale_factor = 0.01, autovacuum_analyze_scale_factor = 0.02, autovacuum_vacuum_cost_delay = 0",
		`GRANT USAGE ON SCHEMA since TO "app user";`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON since.since_changes TO "app user";`,
		"ON CONFLICT DO NOTHING;",
		`CREATE PUBLICATION "pub" FOR TABLE "public"."t" WITH (publish = 'insert, update, delete, truncate');`,
		`ALTER PUBLICATION "pub" ADD TABLE "public"."t";`,
		"EXCEPTION WHEN duplicate_object THEN NULL;",
		"puballtables",
		`(1) stop Since; (2) run DROP PUBLICATION "pub"; (3) run this script again.`,
		"It adds; it never removes",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("setup SQL is missing %q", want)
		}
	}
	for _, doc := range []string{DocLease, DocPosition, DocAppliedThrough, DocPurgeHorizon} {
		if !strings.Contains(out, "('~since', '"+doc+"', '',") {
			t.Errorf("bookkeeping row %s is not seeded", doc)
		}
	}
	// The script only adds: nothing may set the table list, drop, or
	// change the publish option of a publication that exists.
	for _, banned := range []string{"SET TABLE", "DROP TABLE", "SET (publish"} {
		if strings.Contains(out, banned) {
			t.Errorf("setup SQL must not contain %q", banned)
		}
	}
	if strings.Count(out, "BEGIN;") != 2 || strings.Count(out, "COMMIT;") != 2 {
		t.Errorf("want two transactions (schema, publication):\n%s", out)
	}
	if strings.Index(out, "COMMIT;") > strings.Index(out, "CREATE PUBLICATION") {
		t.Error("the schema block must commit before the publication block")
	}
	if strings.Contains(SetupSQL("public", "", []string{"t"}, "pub"), "GRANT") {
		t.Error("no role, no grants")
	}
	if strings.Contains(SetupSQL("public", "r", nil, "pub"), "PUBLICATION") && strings.Contains(SetupSQL("public", "r", nil, "pub"), "CREATE PUBLICATION") {
		t.Error("no tables, no publication")
	}
}

func TestGenerationDoc(t *testing.T) {
	if got := GenerationDoc(7); got != "generation:00000000000000000007" {
		t.Errorf("GenerationDoc(7) = %q", got)
	}
	if GenerationDoc(9) >= GenerationDoc(10) || GenerationDoc(99) >= GenerationDoc(100) {
		t.Error("text order must equal numeric order")
	}
	for _, n := range []int64{0, 1, 42, 1 << 40, 1<<63 - 1} {
		if got, ok := ParseGenerationDoc(GenerationDoc(n)); !ok || got != n {
			t.Errorf("round trip %d = %d %v", n, got, ok)
		}
	}
	for _, bad := range []string{"", "lease", "generation:7", "generation:0000000000000000000x", "generation:-0000000000000000007"} {
		if _, ok := ParseGenerationDoc(bad); ok {
			t.Errorf("ParseGenerationDoc(%q) should fail", bad)
		}
	}
}

// pgAdmin connects to the maintenance database as the test superuser.
func pgAdmin(t *testing.T, dbname string) *sql.DB {
	t.Helper()
	hp := os.Getenv("SINCE_TEST_PG")
	if hp == "" {
		t.Skip("SINCE_TEST_PG not set")
	}
	host, port, _ := strings.Cut(hp, ":")
	if port == "" {
		port = "5432"
	}
	db, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%s user=postgres password=postgres dbname=%s sslmode=disable", host, port, dbname))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	return db
}

// Applying the setup twice must leave the same objects and not disturb
// the bookkeeping rows, in a database of its own.
func TestSetupSQLIdempotentOnPostgres(t *testing.T) {
	admin := pgAdmin(t, "postgres")
	name := fmt.Sprintf("since_setup_%d", rand.Int63())
	if _, err := admin.Exec("CREATE DATABASE " + pq.QuoteIdentifier(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE IF EXISTS " + pq.QuoteIdentifier(name) + " WITH (FORCE)"); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	db := pgAdmin(t, name)
	for _, stmt := range []string{
		`CREATE TABLE employees (id int PRIMARY KEY)`, `CREATE TABLE sites (id int PRIMARY KEY)`,
		// since_rw is a cluster role that exists on the test server.
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	sqlText := SetupSQL("public", "since_rw", []string{"sites", "employees"}, "since_pub")

	if _, err := db.Exec(sqlText); err != nil {
		t.Fatalf("first apply: %v\n%s", err, sqlText)
	}
	// Move a counter, as a running Since would, to prove a second apply
	// leaves the bookkeeping alone.
	if _, err := db.Exec(`UPDATE since.since_changes SET data = '{"n": 41}' WHERE source_table = '~since' AND doc_id = 'position'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(sqlText); err != nil {
		t.Fatalf("second apply: %v", err)
	}

	var n int
	if err := db.QueryRow(`SELECT (data->>'n')::int FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'position'`).Scan(&n); err != nil || n != 41 {
		t.Errorf("position after second apply = %d %v, want 41", n, err)
	}
	var rows, indexes int
	db.QueryRow(`SELECT count(*) FROM since.since_changes`).Scan(&rows)
	db.QueryRow(`SELECT count(*) FROM pg_indexes WHERE schemaname = 'since' AND tablename = 'since_changes'`).Scan(&indexes)
	if rows != 4 || indexes != 5 {
		t.Errorf("rows = %d, indexes = %d; want 4 and 5 (the primary key plus four)", rows, indexes)
	}
	var tables string
	if err := db.QueryRow(`SELECT string_agg(tablename, ',' ORDER BY tablename) FROM pg_publication_tables WHERE pubname = 'since_pub'`).Scan(&tables); err != nil || tables != "employees,sites" {
		t.Errorf("publication tables = %q %v", tables, err)
	}
	var opts string
	db.QueryRow(`SELECT concat_ws(',', pubinsert, pubupdate, pubdelete, pubtruncate) FROM pg_publication WHERE pubname = 'since_pub'`).Scan(&opts)
	if opts != "t,t,t,t" {
		t.Errorf("publication publishes %q", opts)
	}
	var reloptions string
	db.QueryRow(`SELECT array_to_string(reloptions, ',') FROM pg_class WHERE oid = 'since.since_changes'::regclass`).Scan(&reloptions)
	if !strings.Contains(reloptions, "autovacuum_vacuum_scale_factor=0.01") {
		t.Errorf("autovacuum options = %q", reloptions)
	}
	var can bool
	db.QueryRow(`SELECT has_table_privilege('since_rw', 'since.since_changes', 'SELECT,INSERT,UPDATE,DELETE') AND has_schema_privilege('since_rw', 'since', 'USAGE')`).Scan(&can)
	if !can {
		t.Error("since_rw was not granted access")
	}

	// Adding: a table configured later is added to the publication.
	if _, err := db.Exec(`CREATE TABLE badges (id int PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(SetupSQL("public", "since_rw", []string{"employees", "badges"}, "since_pub")); err != nil {
		t.Fatalf("apply with an added table: %v", err)
	}
	db.QueryRow(`SELECT string_agg(tablename, ',' ORDER BY tablename) FROM pg_publication_tables WHERE pubname = 'since_pub'`).Scan(&tables)
	if tables != "badges,employees,sites" {
		t.Errorf("publication tables after adding = %q, want badges,employees,sites (nothing removed)", tables)
	}

	// Never changing: a publication someone made without truncate keeps
	// its publish option, and the script does not fail on it.
	if _, err := db.Exec(`ALTER PUBLICATION since_pub SET (publish = 'insert, update, delete')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(sqlText); err != nil {
		t.Fatalf("apply over a publication without truncate: %v", err)
	}
	db.QueryRow(`SELECT concat_ws(',', pubinsert, pubupdate, pubdelete, pubtruncate) FROM pg_publication WHERE pubname = 'since_pub'`).Scan(&opts)
	if opts != "t,t,t,f" {
		t.Errorf("publish option after rerun = %q, want it left at t,t,t,f", opts)
	}
}

// A publication created FOR ALL TABLES is refused with the three steps,
// and the schema block before it stays committed.
func TestSetupSQLRefusesAllTablesPublication(t *testing.T) {
	admin := pgAdmin(t, "postgres")
	name := fmt.Sprintf("since_setup_%d", rand.Int63())
	if _, err := admin.Exec("CREATE DATABASE " + pq.QuoteIdentifier(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE IF EXISTS " + pq.QuoteIdentifier(name) + " WITH (FORCE)"); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	db := pgAdmin(t, name)
	for _, stmt := range []string{`CREATE TABLE employees (id int PRIMARY KEY)`, `CREATE PUBLICATION "since 100%_pub" FOR ALL TABLES`} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	sqlText := SetupSQL("public", "since_rw", []string{"employees"}, "since 100%_pub")
	// One connection, as psql uses: the failed second transaction is left
	// open and aborted, and psql would end the session there.
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.ExecContext(context.Background(), sqlText)
	conn.ExecContext(context.Background(), "ROLLBACK")
	conn.Close()
	if err == nil {
		t.Fatal("a FOR ALL TABLES publication must be refused")
	}
	for _, want := range []string{"FOR ALL TABLES", "(1) stop Since;", `(2) run DROP PUBLICATION "since 100%_pub";`, "(3) run this script again."} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q is missing %q", err, want)
		}
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM since.since_changes`).Scan(&n); err != nil || n != 4 {
		t.Errorf("the schema block must stay committed: rows = %d %v", n, err)
	}
	var all bool
	db.QueryRow(`SELECT puballtables FROM pg_publication WHERE pubname = 'since 100%_pub'`).Scan(&all)
	if !all {
		t.Error("the publication must be left as it was")
	}

	// The documented steps work.
	if _, err := db.Exec(`DROP PUBLICATION "since 100%_pub"`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(sqlText); err != nil {
		t.Fatalf("rerun after the steps: %v", err)
	}
	var tables string
	db.QueryRow(`SELECT string_agg(tablename, ',') FROM pg_publication_tables WHERE pubname = 'since 100%_pub'`).Scan(&tables)
	if tables != "employees" {
		t.Errorf("publication tables = %q", tables)
	}
}

func TestScopeKeyEscapesValues(t *testing.T) {
	a := ScopeKey([]string{"site:a,b", "tenant:1"})
	b := ScopeKey([]string{"site:a", "b,tenant:1"})
	if a == b {
		t.Fatalf("two different scopes share a key: %q", a)
	}
	if got := ScopeKey([]string{"tenant_id:42", "site_id:7"}); got != "site_id:7,tenant_id:42" {
		t.Errorf("plain values: %q", got)
	}
	if got := ScopeKey([]string{"name:a:b%c"}); got != "name:a%3Ab%25c" {
		t.Errorf("escaped: %q", got)
	}
}
