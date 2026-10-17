package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
)

// These tests need a live Postgres with the schema in testdata/schema.sql
// loaded. Point SINCE_TEST_PG at it as host:port, for example
// SINCE_TEST_PG=localhost:5432. They skip otherwise.

func testDB(t *testing.T) *config.Database {
	t.Helper()
	hp := os.Getenv("SINCE_TEST_PG")
	if hp == "" {
		t.Skip("SINCE_TEST_PG not set")
	}
	host, port, _ := strings.Cut(hp, ":")
	db := &config.Database{Type: config.Postgres, Host: host, Port: 5432, Name: "app", User: "since_rw", Password: "x", Schema: "public", TLS: false}
	if port != "" {
		var p int
		for _, c := range port {
			p = p*10 + int(c-'0')
		}
		db.Port = p
	}
	return db
}

func testConfig(t *testing.T, src string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(src), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

const good = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"],
                   "conflictResolution": "client" },
    "training_records": { "scopeFk": { "employee_id": "employees" },
                          "conflictResolution": "client" },
    "shift_types": { "scopes": { "tenant_id": true }, "writable": false },
    "assets": { "scopes": { "team._id": true } }
  }
}`

func TestCatalogAgainstPostgres(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, good)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	emp, ok := cat.Table("employees")
	if !ok {
		t.Fatal("employees not found")
	}
	if got := strings.Join(emp.PrimaryKey, ","); got != "id" {
		t.Errorf("employees pk = %q", got)
	}
	if emp.Columns["notes"].Kind != config.KindString || emp.Columns["pay_rate"].Kind != config.KindNumber ||
		emp.Columns["hired_on"].Kind != config.KindTime || emp.Columns["active"].Kind != config.KindBool {
		t.Errorf("employees kinds = %+v", emp.Columns)
	}
	tr, _ := cat.Table("training_records")
	if tr.Columns["id"].Type != "uuid" || len(tr.ForeignKeys) != 1 || tr.ForeignKeys[0].TargetTable != "employees" {
		t.Errorf("training_records = %+v", tr)
	}

	warnings, err := cfg.ValidateCatalog(cat, cat.IndexStatement)
	if err != nil {
		t.Fatalf("expected a clean validation, got: %v", err)
	}
	var fixes []string
	for _, w := range warnings {
		fixes = append(fixes, w.Fix)
	}
	joined := strings.Join(fixes, "\n")
	if !strings.Contains(joined, `ON "public"."training_records" ("employee_id")`) || !strings.Contains(joined, `ON "public"."shift_types" ("tenant_id")`) {
		t.Errorf("expected index warnings for training_records.employee_id and shift_types.tenant_id, got:\n%s", joined)
	}
	if strings.Contains(joined, `"employees"`) {
		t.Errorf("employees has a composite scope index and should not warn:\n%s", joined)
	}

	as, _ := cat.Table("assets")
	if as.Columns["team"].Kind != config.KindJSON {
		t.Errorf("assets.team kind = %v", as.Columns["team"].Kind)
	}
	found := false
	for _, idx := range as.Indexes {
		if len(idx) == 1 && idx[0] == "team._id" {
			found = true
		}
	}
	if !found {
		t.Errorf("expression index not recognized: %v", as.Indexes)
	}
	for _, w := range warnings {
		if w.Table == "assets" {
			t.Errorf("assets should not warn about indexes: %v", w)
		}
	}
}

func TestCatalogFailuresAgainstPostgres(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": {
    "sites": { "scopes": { "tenant_id": true } },
    "employees": { "scopes": { "tenant_id": true, "site_id": true, "notes._id": true }, "exclude": ["pasword_hash"],
                   "conflictResolution": { "strategy": "latest", "timestamp": "hired_onn" } },
    "training_records": { "scopeFk": { "employee_id": "sites" } },
    "audit_log": { "scopes": { "who": true } },
    "ghost": { "scopes": { "tenant_id": true } }
  }
}`)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	_, err = cfg.ValidateCatalog(cat, cat.IndexStatement)
	if err == nil {
		t.Fatal("expected problems")
	}
	for _, want := range []string{
		"tables.audit_log: table has no primary key",
		`tables.employees.exclude: column "pasword_hash" does not exist`,
		`tables.employees.conflictResolution.timestamp: column "hired_onn" does not exist`,
		"tables.ghost: table does not exist",
		`tables.training_records.scopeFk.employee_id: foreign key points at "employees", not "sites"`,
		`tables.employees.scopes.notes._id: column "notes" is text, not json or jsonb; a path needs a json column`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in:\n%v", want, err)
		}
	}
}

func TestChangeFeedRequiresReplicationRole(t *testing.T) {
	db := testDB(t)
	db.User = "since_ro"
	cfg := testConfig(t, good)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if err := cat.ChangeFeed(); err == nil || !strings.Contains(err.Error(), "ALTER ROLE") {
		t.Errorf("expected a replication-role error with the fix, got %v", err)
	}
	if cat.CanWrite("employees") {
		t.Error("since_ro should not be able to write employees")
	}
}

// On Amazon RDS and Aurora replication is granted by membership in
// rds_replication, not by the role attribute. A stand-in role of that name
// proves membership is accepted.
func TestChangeFeedAcceptsRDSReplicationRole(t *testing.T) {
	db := testDB(t)
	su := superDB(t, db)
	for _, q := range []string{
		`DO $$ BEGIN CREATE ROLE rds_replication; EXCEPTION WHEN duplicate_object THEN NULL; END $$`,
		`GRANT rds_replication TO since_ro`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { su.Exec(`REVOKE rds_replication FROM since_ro`) })

	db.User = "since_ro"
	cat, err := Open(context.Background(), db, testConfig(t, good))
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if err := cat.ChangeFeed(); err != nil && strings.Contains(err.Error(), "replication connection") {
		t.Errorf("a member of rds_replication should pass the replication check, got %v", err)
	}
}

func TestDSNEscapesPassword(t *testing.T) {
	d := &config.Database{Type: config.Postgres, Host: "h", Port: 5432, Name: "d", User: "u", Password: "p@ss w/rd#1", TLS: true}
	dsn := DSN(d)
	if strings.Contains(dsn, "p@ss w/rd#1") || !strings.Contains(dsn, "sslmode=require") {
		t.Errorf("dsn = %q", dsn)
	}
}

func TestKindOf(t *testing.T) {
	cases := map[[2]string]config.Kind{
		{"N", "integer"}: config.KindNumber, {"N", "numeric(10,2)"}: config.KindNumber,
		{"S", "text"}: config.KindString, {"D", "timestamp with time zone"}: config.KindTime,
		{"B", "boolean"}: config.KindBool, {"U", "uuid"}: config.KindUUID,
		{"U", "jsonb"}: config.KindJSON, {"U", "bytea"}: config.KindBinary,
	}
	for in, want := range cases {
		if got := kindOf(in[0], in[1]); got != want {
			t.Errorf("kindOf(%q, %q) = %q, want %q", in[0], in[1], got, want)
		}
	}
}

func TestChangeFeedChecksPublicationAndIdentity(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, good)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if err := cat.ChangeFeed(); err != nil {
		t.Fatalf("compose schema should pass: %v", err)
	}

	// A publication that does not exist names the CREATE statement.
	cat.Publication = "nope"
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), `CREATE PUBLICATION nope FOR TABLE "public"."assets", "public"."employees", "public"."shift_types", "public"."training_records"`) {
		t.Errorf("missing publication: %v", err)
	}
	cat.Publication = "since_pub"

	// A table without REPLICA IDENTITY FULL names the ALTER statement.
	if _, err := cat.db.Exec(`ALTER TABLE shift_types REPLICA IDENTITY DEFAULT`); err != nil {
		t.Fatal(err)
	}
	defer cat.db.Exec(`ALTER TABLE shift_types REPLICA IDENTITY FULL`)
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), `ALTER TABLE "public"."shift_types" REPLICA IDENTITY FULL;`) {
		t.Errorf("replica identity: %v", err)
	}
}

// superDB opens a superuser connection to the test database, for setup
// the since_rw role cannot do itself: since_rw lacks the database-level
// CREATE privilege CREATE PUBLICATION needs, and since_pub in the test
// schema is FOR ALL TABLES, which rejects ALTER PUBLICATION ... SET/ADD
// TABLE outright. The compose file sets the postgres superuser's
// password to "postgres".
func superDB(t *testing.T, base *config.Database) *sql.DB {
	t.Helper()
	su := *base
	su.User, su.Password = "postgres", "postgres"
	conn, err := sql.Open("postgres", DSN(&su))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.Ping(); err != nil {
		t.Fatal(err)
	}
	return conn
}

// tempPublication creates a publication with a unique name and body for
// one test, dropping it on cleanup. Tests use this instead of since_pub
// because since_pub is FOR ALL TABLES and so cannot carry a row filter or
// a restricted column list.
func tempPublication(t *testing.T, su *sql.DB, body string) string {
	t.Helper()
	name := fmt.Sprintf("since_test_pub_%d", rand.Int63())
	if _, err := su.Exec("CREATE PUBLICATION " + pq.QuoteIdentifier(name) + " " + body); err != nil {
		t.Fatalf("create publication: %v", err)
	}
	t.Cleanup(func() {
		if _, err := su.Exec("DROP PUBLICATION " + pq.QuoteIdentifier(name)); err != nil {
			t.Errorf("drop publication %s: %v", name, err)
		}
	})
	return name
}

// shiftTypesOnly configures just shift_types, so a test publication can
// cover exactly the table it needs to without tripping the "does not
// include" check on the rest of the good config's tables.
const shiftTypesOnly = `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "shift_types": { "scopes": { "tenant_id": true } } }
}`

func TestChangeFeedRequiresUpdateAndDelete(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, good)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	su := superDB(t, db)
	cat.Publication = tempPublication(t, su, "FOR ALL TABLES WITH (publish = 'insert')")
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), "must publish insert, update, delete and truncate") || !strings.Contains(err.Error(), "'insert, update, delete, truncate'") {
		t.Errorf("expected a publish-ops error, got %v", err)
	}
}

// TestChangeFeedRefusesAnotherDatabasesSlot: a slot of the configured name
// that belongs to another database is someone else's.
func TestChangeFeedRefusesAnotherDatabasesSlot(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, good)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	other := *db
	other.Name = "postgres"
	su := superDB(t, &other)
	slot := fmt.Sprintf("since_other_%d", time.Now().UnixNano())
	if _, err := su.Exec(`SELECT pg_create_logical_replication_slot($1, 'pgoutput')`, slot); err != nil {
		t.Fatal(err)
	}
	defer su.Exec(`SELECT pg_drop_replication_slot($1)`, slot)
	cat.Slot = slot
	if err := cat.ChangeFeed(); err == nil || !strings.Contains(err.Error(), `belongs to database "postgres"`) {
		t.Errorf("expected a slot-ownership error, got %v", err)
	}
}

// TestCanReadNamesTheMissingGrant: a role without SELECT is caught by
// check-config, with the statement that fixes it.
func TestCanReadNamesTheMissingGrant(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, good)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	su := superDB(t, db)
	if _, err := su.Exec(`REVOKE SELECT ON shift_types FROM since_rw`); err != nil {
		t.Fatal(err)
	}
	defer su.Exec(`GRANT SELECT ON shift_types TO since_rw`)
	if err := cat.CanRead("shift_types", []string{"id"}); err == nil || !strings.Contains(err.Error(), "GRANT SELECT (") {
		t.Errorf("CanRead = %v", err)
	}
	if err := cat.CanRead("employees", []string{"id"}); err != nil {
		t.Errorf("employees: %v", err)
	}
}

func TestChangeFeedRequiresTableInPublication(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, good)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	su := superDB(t, db)
	cat.Publication = tempPublication(t, su, `FOR TABLE employees, training_records, assets WITH (publish = 'insert, update, delete, truncate')`)
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), `does not include "public"."shift_types"`) || !strings.Contains(err.Error(), "ADD TABLE") {
		t.Errorf("expected a missing-table error naming shift_types and ADD TABLE, got %v", err)
	}
}

func TestChangeFeedRejectsRowFilter(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, shiftTypesOnly)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	su := superDB(t, db)
	cat.Publication = tempPublication(t, su, `FOR TABLE shift_types WHERE (tenant_id > 0) WITH (publish = 'insert, update, delete, truncate')`)
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), "filters rows") || !strings.Contains(err.Error(), "shift_types") || !strings.Contains(err.Error(), "WHERE") {
		t.Errorf("expected a row-filter error naming shift_types and a WHERE-clause fix, got %v", err)
	}
}

func TestChangeFeedRejectsPartialColumnList(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, shiftTypesOnly)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	su := superDB(t, db)
	cat.Publication = tempPublication(t, su, `FOR TABLE shift_types (id, tenant_id) WITH (publish = 'insert, update, delete, truncate')`)
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), "does not publish every column") || !strings.Contains(err.Error(), "name") {
		t.Errorf("expected a missing-column error naming the \"name\" column, got %v", err)
	}
}

func TestChangeFeedRejectsPartitionedTable(t *testing.T) {
	db := testDB(t)
	su := superDB(t, db)
	if _, err := su.Exec(`CREATE TABLE evts (id bigint NOT NULL, tenant_id integer NOT NULL, val text) PARTITION BY RANGE (id)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := su.Exec(`DROP TABLE IF EXISTS evts CASCADE`); err != nil {
			t.Errorf("drop table evts: %v", err)
		}
	})
	if _, err := su.Exec(`CREATE TABLE evts_p1 PARTITION OF evts FOR VALUES FROM (0) TO (1000000)`); err != nil {
		t.Fatal(err)
	}
	if _, err := su.Exec(`ALTER TABLE evts REPLICA IDENTITY FULL`); err != nil {
		t.Fatal(err)
	}
	pub := tempPublication(t, su, `FOR TABLE evts WITH (publish = 'insert, update, delete, truncate')`)

	cfg := testConfig(t, `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "evts": { "scopes": { "tenant_id": true } } }
}`)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	cat.Publication = pub
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), "partitioned") || !strings.Contains(err.Error(), "evts") {
		t.Errorf("expected a partitioned-table error naming evts, got %v", err)
	}
}

// gadgetsOnly configures just gadgets, which has a stored generated column
// ("twice") that Postgres never writes to the WAL or lists in
// pg_publication_tables before version 18. The catalog must leave it out
// of Columns, and ChangeFeed must not report it missing from since_pub.
const gadgetsOnly = `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "gadgets": { "scopes": { "tenant_id": true } } }
}`

func TestCatalogExcludesGeneratedColumn(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, gadgetsOnly)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	gad, ok := cat.Table("gadgets")
	if !ok {
		t.Fatal("gadgets not found")
	}
	if _, present := gad.Columns["twice"]; present {
		t.Error("a generated column must not appear in Columns: it is never synced")
	}
	if gad.Columns["qty"].Kind != config.KindNumber {
		t.Errorf("gadgets.qty kind = %v", gad.Columns["qty"].Kind)
	}

	if err := cat.ChangeFeed(); err != nil {
		t.Errorf("a generated column must not be reported missing from the publication: %v", err)
	}
}

// Excluding a generated column is always redundant (it is never synced
// regardless), but the message should say so plainly instead of claiming
// the column does not exist.
func TestExcludeGeneratedColumnGetsAClearerMessage(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "gadgets": { "scopes": { "tenant_id": true }, "exclude": ["twice"] } }
}`)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	_, err = cfg.ValidateCatalog(cat, cat.IndexStatement)
	if err == nil || !strings.Contains(err.Error(), `tables.gadgets.exclude: column "twice" is generated and never synced; remove it from exclude`) {
		t.Errorf("expected a clearer generated-column message, got %v", err)
	}
}

func TestRedactPostgresURL(t *testing.T) {
	err := errors.New("dial tcp: postgres://since_rw:correct-horse-battery@localhost:54329/app?sslmode=disable: connection refused")
	got := redact(err).Error()
	if strings.Contains(got, "correct-horse-battery") {
		t.Errorf("password leaked in redacted error: %s", got)
	}
	if !strings.Contains(got, "<redacted>") || !strings.Contains(got, "since_rw") {
		t.Errorf("redaction should keep the user and mark the password, got %s", got)
	}
}

// uid spells the fixed test UUIDs the schema's u(n) function produces:
// uid(1) is "00000000-0000-0000-0000-000000000001".
func uid(n int64) string {
	h := fmt.Sprintf("%032x", n)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// tenants has an integer key. Configuring it for writes must fail catalog
// validation with the requirement stated, not surface later as a push
// problem.
func TestIntegerKeyTableIsRefused(t *testing.T) {
	cfg := testConfig(t, `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": { "tenants": { "scopes": { "id": true } } }
}`)
	cat, err := Open(context.Background(), testDB(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	_, err = cfg.ValidateCatalog(cat, cat.IndexStatement)
	if err == nil || !strings.Contains(err.Error(), `tables.tenants: primary key "id" is integer; Since requires a single-column UUID primary key`) {
		t.Errorf("an integer key must be refused: %v", err)
	}
}
