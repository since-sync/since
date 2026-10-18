package changes

import (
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
	if n := strings.Count(out, want); n != 2 {
		t.Errorf("sorted quoted list appears %d times, want 2 (create and set):\n%s", n, out)
	}
	if strings.Contains(out, "FOR ALL TABLES;") || strings.Contains(out, "CREATE PUBLICATION \"since_pub\" FOR ALL") {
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
		`ALTER PUBLICATION "pub" SET TABLE "public"."t";`,
		`ALTER PUBLICATION "pub" SET (publish = 'insert, update, delete, truncate');`,
		"cannot be altered into this form",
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

	// A changed table list is applied as a change, not an error.
	if _, err := db.Exec(SetupSQL("public", "since_rw", []string{"employees"}, "since_pub")); err != nil {
		t.Fatalf("third apply with fewer tables: %v", err)
	}
	db.QueryRow(`SELECT string_agg(tablename, ',') FROM pg_publication_tables WHERE pubname = 'since_pub'`).Scan(&tables)
	if tables != "employees" {
		t.Errorf("publication tables after shrinking = %q", tables)
	}
}
