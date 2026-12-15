package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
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

// The session settings travel in options, after any of the operator's own
// so a repeated -c cannot undo them, and extra_float_digits also as a
// startup parameter, since lib/pq otherwise sends its own value of 2.
func TestDSNPinsSessionSettings(t *testing.T) {
	d := &config.Database{Type: config.Postgres, Host: "h", Port: 5432, Name: "d", User: "u", Password: "p",
		Params: map[string]string{"options": "-c statement_timeout=5000", "extra_float_digits": "0"}}
	u, err := url.Parse(DSN(d))
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	if got, want := q.Get("options"), "-c statement_timeout=5000 "+pgtext.Options(); got != want {
		t.Errorf("options = %q, want %q", got, want)
	}
	if got := q.Get("extra_float_digits"); got != "3" {
		t.Errorf("extra_float_digits = %q, want 3", got)
	}
	d.Params = nil
	if got := must(url.Parse(DSN(d))).Query().Get("options"); got != pgtext.Options() {
		t.Errorf("options = %q", got)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// A startup parameter outranks options, so a connection parameter naming
// TimeZone wins over the pinned UTC. Open must refuse such a session,
// naming the setting, rather than hash text printed under another zone.
func TestOpenRefusesSessionWithoutPinnedSettings(t *testing.T) {
	db := testDB(t)
	db.Params = map[string]string{"TimeZone": "Asia/Kolkata"}
	_, err := Open(context.Background(), db, testConfig(t, good))
	if err == nil || !strings.Contains(err.Error(), "TimeZone") || !strings.Contains(err.Error(), "Asia/Kolkata") {
		t.Fatalf("Open = %v, want a refusal naming TimeZone", err)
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

	// A publication that does not exist points at `since setup`, which
	// creates it over the configured tables.
	cat.Publication = "nope"
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), `publication "nope" does not exist`) || !strings.Contains(err.Error(), "`since setup -config <file> -role since_rw |") {
		t.Errorf("missing publication: %v", err)
	}
	cat.Publication = "since_pub"

	// The default replica identity is enough: the old key is all the feed
	// reads, so the check asks nothing about it.
	if _, err := cat.db.Exec(`ALTER TABLE shift_types REPLICA IDENTITY DEFAULT`); err != nil {
		t.Fatal(err)
	}
	if err := cat.ChangeFeed(); err != nil {
		t.Errorf("a table on the default replica identity: %v", err)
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
	cat.Publication = tempPublication(t, su, "FOR TABLE employees, training_records, assets, shift_types WITH (publish = 'insert')")
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), "must publish insert, update, delete and truncate") || !strings.Contains(err.Error(), "'insert, update, delete, truncate'") {
		t.Errorf("expected a publish-ops error, got %v", err)
	}
}

// A FOR ALL TABLES publication would publish since.since_changes and so
// feed Since its own writes: it is refused, with the three steps.
func TestChangeFeedRefusesAllTablesPublication(t *testing.T) {
	db := testDB(t)
	cat, err := Open(context.Background(), db, testConfig(t, good))
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	su := superDB(t, db)
	cat.Publication = tempPublication(t, su, `FOR ALL TABLES WITH (publish = 'insert, update, delete, truncate')`)
	err = cat.ChangeFeed()
	if err == nil {
		t.Fatal("a FOR ALL TABLES publication must be an error")
	}
	pub := pq.QuoteIdentifier(cat.Publication)
	for _, want := range []string{"FOR ALL TABLES", `"since"."since_changes"`, "(1) stop Since;", "(2) run DROP PUBLICATION " + pub + ";", "(3) run `since setup`", "slot is not affected"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error lacks %q: %v", want, err)
		}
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

// inPublication returns a statement that adds tables to since_pub and
// tolerates their already being there, for tests that create a table of
// their own and need the feed to see it. Dropping the table at the end of
// the test takes it out of the publication again.
func inPublication(tables ...string) string {
	return fmt.Sprintf(`DO $$ BEGIN ALTER PUBLICATION since_pub ADD TABLE %s; EXCEPTION WHEN duplicate_object THEN NULL; END $$`, strings.Join(tables, ", "))
}

// fixtureTables are the public tables testdata/schema.sql lists in since_pub.
var fixtureTables = []string{"assets", "audit_log", "employees", "gadgets", "shift_types", "sites", "tenants", "training_records", "work_orders"}

// TestFixtureHasSetupSQL keeps the fixture honest: the since schema, the
// grants and since_pub in testdata/schema.sql are what `since setup` prints
// for the fixture tables and the test role, byte for byte.
func TestFixtureHasSetupSQL(t *testing.T) {
	b, err := os.ReadFile("testdata/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	want := changes.SetupSQL("public", "since_rw", fixtureTables, "since_pub")
	if !strings.Contains(string(b), want) {
		t.Errorf("testdata/schema.sql does not contain the output of changes.SetupSQL for the fixture; regenerate that block:\n%s", want)
	}
}

// throwawayDB creates an empty database of its own, so a test can drop
// pieces of the since schema without disturbing the shared one in app. The
// database is dropped when the test ends.
func throwawayDB(t *testing.T) (*config.Database, *sql.DB) {
	t.Helper()
	base := testDB(t)
	admin := *base
	admin.Name = "postgres"
	adm := superDB(t, &admin)
	name := fmt.Sprintf("since_catalog_%d", rand.Int63())
	if _, err := adm.Exec("CREATE DATABASE " + pq.QuoteIdentifier(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := adm.Exec("DROP DATABASE " + pq.QuoteIdentifier(name) + " WITH (FORCE)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
	})
	db := *base
	db.Name = name
	return &db, superDB(t, &db)
}

func openThrowaway(t *testing.T, db *config.Database) *Catalog {
	t.Helper()
	cat, err := Open(context.Background(), db, testConfig(t, shiftTypesOnly))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	return cat
}

func wantProblem(t *testing.T, err error, parts ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected a problem mentioning %q, got none", parts)
	}
	for _, p := range parts {
		if !strings.Contains(err.Error(), p) {
			t.Errorf("problem %q does not mention %q", err, p)
		}
	}
}

func TestSinceTableAgainstFixture(t *testing.T) {
	db := testDB(t)
	cat, err := Open(context.Background(), db, testConfig(t, good))
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if err := cat.SinceTable(); err != nil {
		t.Errorf("the fixture has the table setup creates: %v", err)
	}
}

// Everything missing is a blocking problem that names `since setup`, and
// applying its output clears them all.
func TestSinceTableMissingPieces(t *testing.T) {
	db, su := throwawayDB(t)
	cat := openThrowaway(t, db)
	apply := func() {
		t.Helper()
		if _, err := su.Exec(changes.SetupSQL("public", "since_rw", nil, "since_pub")); err != nil {
			t.Fatal(err)
		}
	}

	wantProblem(t, cat.SinceTable(), `schema "since" does not exist`, "since setup")

	if _, err := su.Exec(`CREATE SCHEMA since`); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, cat.SinceTable(), `"since"."since_changes"`, "does not exist", "since setup")
	if _, err := su.Exec(`DROP SCHEMA since`); err != nil {
		t.Fatal(err)
	}

	apply()
	if err := cat.SinceTable(); err != nil {
		t.Fatalf("after setup: %v", err)
	}

	// A missing index is named, whichever one.
	for _, idx := range []string{changes.IndexLive, changes.IndexScopePosition, changes.IndexPosition, changes.IndexParent} {
		if _, err := su.Exec(`DROP INDEX since.` + idx); err != nil {
			t.Fatal(err)
		}
		wantProblem(t, cat.SinceTable(), idx, "is missing", "since setup")
		apply()
	}

	// A missing grant names the privilege and `since setup`.
	if _, err := su.Exec(`REVOKE INSERT, DELETE ON since.since_changes FROM since_rw`); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, cat.SinceTable(), "lacks INSERT, DELETE on", "since_rw", "since setup")
	apply()
	if _, err := su.Exec(`REVOKE USAGE ON SCHEMA since FROM since_rw`); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, cat.SinceTable(), "USAGE on schema", "since setup")
	apply()
	if err := cat.SinceTable(); err != nil {
		t.Fatalf("after setup again: %v", err)
	}

	// The table dropped under an existing schema.
	if _, err := su.Exec(`DROP TABLE since.since_changes`); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, cat.SinceTable(), "does not exist", "since setup")
}

// A table that exists but is not the one setup creates is reported for
// what differs.
func TestSinceTableWrongShape(t *testing.T) {
	db, su := throwawayDB(t)
	cat := openThrowaway(t, db)
	if _, err := su.Exec(changes.SetupSQL("public", "since_rw", nil, "since_pub")); err != nil {
		t.Fatal(err)
	}

	if _, err := su.Exec(`ALTER TABLE since.since_changes DROP COLUMN txn`); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, cat.SinceTable(), `column "txn" is missing`)
	if _, err := su.Exec(`ALTER TABLE since.since_changes ADD COLUMN txn text`); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, cat.SinceTable(), `column "txn" is text, not bigint`)
	if _, err := su.Exec(`ALTER TABLE since.since_changes DROP COLUMN txn, ADD COLUMN txn bigint`); err != nil {
		t.Fatal(err)
	}

	// The right name on the wrong columns, and the partial predicate.
	for _, q := range []string{
		`DROP INDEX since.` + changes.IndexScopePosition + `; CREATE INDEX ` + changes.IndexScopePosition + ` ON since.since_changes (position, scope)`,
		`DROP INDEX since.` + changes.IndexLive + `; CREATE UNIQUE INDEX ` + changes.IndexLive + ` ON since.since_changes (source_table, doc_id)`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	err := cat.SinceTable()
	wantProblem(t, err, changes.IndexScopePosition, changes.IndexLive, "is not the one `since setup` creates", "where NOT deleted")
	if strings.Contains(err.Error(), changes.IndexPosition) {
		t.Errorf("an intact index was reported: %v", err)
	}
}

// ValidateCatalog turns the table check into a blocking problem.
func TestValidateCatalogBlocksOnMissingSinceTable(t *testing.T) {
	db, _ := throwawayDB(t)
	cfg := testConfig(t, shiftTypesOnly)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	_, err = cfg.ValidateCatalog(cat, cat.IndexStatement)
	wantProblem(t, err, "changes:", `schema "since" does not exist`, "since setup")
}

// feedWarnings returns the warnings about the publication.
func feedWarnings(cat *Catalog) []config.Warning {
	var out []config.Warning
	for _, w := range cat.Warnings() {
		if w.Section == "feed.publication" {
			out = append(out, w)
		}
	}
	return out
}

func TestPublicationWarnings(t *testing.T) {
	db := testDB(t)
	cat, err := Open(context.Background(), db, testConfig(t, good))
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	su := superDB(t, db)
	const ops = ` WITH (publish = 'insert, update, delete, truncate')`

	// Exactly the configured tables: nothing to say.
	cat.Publication = tempPublication(t, su, `FOR TABLE employees, training_records, assets, shift_types`+ops)
	if w := feedWarnings(cat); len(w) != 0 {
		t.Errorf("an exact publication warned: %v", w)
	}

	// FOR ALL TABLES is an error in ChangeFeed (see
	// TestChangeFeedRefusesAllTablesPublication), so it adds no warning.
	cat.Publication = tempPublication(t, su, `FOR ALL TABLES`+ops)
	if w := feedWarnings(cat); len(w) != 0 {
		t.Errorf("FOR ALL TABLES warned as well as failing: %+v", w)
	}

	// A table that is published but not configured gets the DROP TABLE.
	cat.Publication = tempPublication(t, su, `FOR TABLE employees, training_records, assets, shift_types, sites, tenants`+ops)
	w := feedWarnings(cat)
	want := fmt.Sprintf(`ALTER PUBLICATION %s DROP TABLE "public"."sites", "public"."tenants";`, pq.QuoteIdentifier(cat.Publication))
	if len(w) != 1 || w[0].Fix != want {
		t.Errorf("extra tables: %+v, want fix %s", w, want)
	}

	// Since's own table is called out by name, apart from the others.
	cat.Publication = tempPublication(t, su, `FOR TABLE employees, training_records, assets, shift_types, since.since_changes`+ops)
	w = feedWarnings(cat)
	want = fmt.Sprintf(`ALTER PUBLICATION %s DROP TABLE "since"."since_changes";`, pq.QuoteIdentifier(cat.Publication))
	if len(w) != 1 || w[0].Fix != want || !strings.Contains(w[0].Message, `"since"."since_changes"`) {
		t.Errorf("since_changes in publication: %+v", w)
	}

	// A missing table stays an error, and names both `since setup` and
	// the ADD TABLE it would run.
	cat.Publication = tempPublication(t, su, `FOR TABLE employees, assets, shift_types`+ops)
	if err := cat.ChangeFeed(); err == nil || !strings.Contains(err.Error(), "ADD TABLE") || !strings.Contains(err.Error(), "since setup -config <file> -role since_rw") {
		t.Errorf("missing table: %v", err)
	}
	// A publication that does not exist is ChangeFeed's to report, not a warning.
	cat.Publication = "nope"
	if w := feedWarnings(cat); len(w) != 0 {
		t.Errorf("missing publication warned: %v", w)
	}
}

// crossScope builds a schema of its own with people who point at a mentor
// and notes (scoped through their person) that point at a person.
func crossScope(t *testing.T) (*config.Database, *config.Config, *sql.DB) {
	t.Helper()
	db := testDB(t)
	su := superDB(t, db)
	for _, q := range []string{
		`DROP SCHEMA IF EXISTS xscope CASCADE`,
		`CREATE SCHEMA xscope`,
		`CREATE TABLE xscope.people (id uuid PRIMARY KEY, tenant_id int NOT NULL, site_id int NOT NULL,
		   mentor_id uuid REFERENCES xscope.people (id))`,
		`CREATE TABLE xscope.notes (id uuid PRIMARY KEY, person_id uuid NOT NULL REFERENCES xscope.people (id),
		   about_id uuid REFERENCES xscope.people (id))`,
		`GRANT USAGE ON SCHEMA xscope TO since_rw`,
		`GRANT SELECT ON ALL TABLES IN SCHEMA xscope TO since_rw`,
		// p1 and p3 are at site 7, p2 at site 8, p4 in another tenant.
		`INSERT INTO xscope.people VALUES (u(1), 42, 7, NULL), (u(2), 42, 8, NULL), (u(3), 42, 7, NULL), (u(4), 43, 9, NULL)`,
		// p1 -> p2 crosses a site; p3 -> p1 stays; p4 -> p1 differs in both
		// scope columns and still counts once.
		`UPDATE xscope.people SET mentor_id = u(2) WHERE id = u(1)`,
		`UPDATE xscope.people SET mentor_id = u(1) WHERE id = u(3)`,
		`UPDATE xscope.people SET mentor_id = u(1) WHERE id = u(4)`,
		// A note of p1 about p2 crosses; a note of p1 about p3 does not;
		// a note about nobody has no reference to check.
		`INSERT INTO xscope.notes VALUES (u(10), u(1), u(2)), (u(11), u(1), u(3)), (u(12), u(1), NULL)`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { su.Exec(`DROP SCHEMA xscope CASCADE`) })
	d := *db
	d.Schema = "xscope"
	cfg := testConfig(t, `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "scopes": { "tenant_id": true, "site_id": true } },
  "tables": { "people": {}, "notes": { "scopeFk": { "person_id": "people" } } }
}`)
	return &d, cfg, su
}

func crossScopeWarnings(cat *Catalog) map[string]string {
	out := map[string]string{}
	for _, w := range cat.ScanWarnings() {
		if w.Table != "" {
			out[w.Table] += w.Message + "\n"
		}
	}
	return out
}

func TestCrossScopeReferencesAreCounted(t *testing.T) {
	db, cfg, _ := crossScope(t)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	got := crossScopeWarnings(cat)
	// Two people point at a mentor in another scope; each counts once even
	// though the tenant also differs for one of them.
	if want := "2 row(s) reference people rows in another scope through mentor_id; devices in people's scope will not receive them\n"; got["people"] != want {
		t.Errorf("people: %q, want %q", got["people"], want)
	}
	// Notes are scoped by their person: the note about p2 crosses, the
	// scopeFk column itself never does.
	if want := "1 row(s) reference people rows in another scope through about_id; devices in notes's scope will not receive them\n"; got["notes"] != want {
		t.Errorf("notes: %q, want %q", got["notes"], want)
	}

	// None of it blocks.
	if _, err := cfg.ValidateCatalog(cat, cat.IndexStatement); err != nil && strings.Contains(err.Error(), "another scope") {
		t.Errorf("a cross-scope reference blocked: %v", err)
	}
}

// Once the stray references are fixed the warning goes away.
func TestCrossScopeCleanWhenAligned(t *testing.T) {
	db, cfg, su := crossScope(t)
	for _, q := range []string{
		`UPDATE xscope.people SET site_id = 7 WHERE id = u(2)`,
		`UPDATE xscope.people SET tenant_id = 42, site_id = 7 WHERE id = u(4)`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if got := crossScopeWarnings(cat); len(got) != 0 {
		t.Errorf("aligned data warned: %v", got)
	}
}

// Tables with no scope in common, or none at all, have nothing to compare.
func TestCrossScopeSkipsUnscopedAndUnshared(t *testing.T) {
	db, _, _ := crossScope(t)
	cfg := testConfig(t, `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "people": { "scopes": { "tenant_id": true } }, "notes": { "scopes": false } }
}`)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	// people mentors share only tenant_id: p4 (tenant 43) points at p1
	// (tenant 42), the others agree. notes is unscoped and skipped.
	got := crossScopeWarnings(cat)
	if want := "1 row(s) reference people rows in another scope through mentor_id; devices in people's scope will not receive them\n"; got["people"] != want || got["notes"] != "" {
		t.Errorf("warnings: %v", got)
	}
}

// A count that cannot finish in time is reported, not waited for.
func TestCrossScopeCountTimesOut(t *testing.T) {
	db, cfg, su := crossScope(t)
	if _, err := su.Exec(`INSERT INTO xscope.people SELECT gen_random_uuid(), 42, g % 5, NULL FROM generate_series(1, 100000) g`); err != nil {
		t.Fatal(err)
	}
	if _, err := su.Exec(`UPDATE xscope.people SET mentor_id = u(1) WHERE mentor_id IS NULL`); err != nil {
		t.Fatal(err)
	}
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	old := crossScopeTimeout
	crossScopeTimeout = time.Millisecond
	defer func() { crossScopeTimeout = old }()
	if got := crossScopeWarnings(cat)["people"]; !strings.Contains(got, "could not count") || !strings.Contains(got, "did not finish") {
		t.Errorf("people: %q", got)
	}
}

// A publication without truncate is a warning with its fix, not an error:
// `since setup` leaves the options of an existing publication alone.
func TestPublicationWithoutTruncateWarns(t *testing.T) {
	db := testDB(t)
	cat, err := Open(context.Background(), db, testConfig(t, good))
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	su := superDB(t, db)

	cat.Publication = tempPublication(t, su, `FOR TABLE employees, training_records, assets, shift_types WITH (publish = 'insert, update, delete')`)
	if err := cat.ChangeFeed(); err != nil {
		t.Errorf("a missing truncate must not block: %v", err)
	}
	w := feedWarnings(cat)
	want := fmt.Sprintf(`ALTER PUBLICATION %s SET (publish = 'insert, update, delete, truncate');`, pq.QuoteIdentifier(cat.Publication))
	if len(w) != 1 || !strings.Contains(w[0].Message, "does not publish truncate") || w[0].Fix != want {
		t.Errorf("warnings = %+v, want one with fix %s", w, want)
	}

	// Insert, update and delete stay required.
	cat.Publication = tempPublication(t, su, `FOR TABLE employees, training_records, assets, shift_types WITH (publish = 'insert, update, truncate')`)
	if err := cat.ChangeFeed(); err == nil || !strings.Contains(err.Error(), "must publish insert, update, delete and truncate") {
		t.Errorf("a missing delete must block: %v", err)
	}
}

// The hint is the piped form and the file form. With a FOR ALL TABLES
// publication the steps that clear it come first, before setup is named.
func TestSetupHint(t *testing.T) {
	db := testDB(t)
	cat, err := Open(context.Background(), db, testConfig(t, good))
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	su := superDB(t, db)

	cat.Publication = "nope"
	err = cat.ChangeFeed()
	wantProblem(t, err, `publication "nope" does not exist`,
		"`since setup -config <file> -role since_rw | psql -v ON_ERROR_STOP=1 -U postgres -d "+db.Name+"`",
		"`since setup -config <file> -role since_rw > since-setup.sql`", "give it to your DBA")

	cat.Publication = tempPublication(t, su, `FOR ALL TABLES WITH (publish = 'insert, update, delete, truncate')`)
	hint := cat.setupHint()
	drop := "DROP PUBLICATION " + pq.QuoteIdentifier(cat.Publication) + ";"
	if i, j := strings.Index(hint, "FOR ALL TABLES"), strings.Index(hint, "since setup"); i < 0 || j < 0 || i > j || !strings.Contains(hint, drop) {
		t.Errorf("a FOR ALL TABLES publication must be reported before setup is pointed at: %s", hint)
	}
}

// Check-config verifies the four seed rows; a missing one names setup.
func TestSinceTableChecksSeedRows(t *testing.T) {
	db, su := throwawayDB(t)
	cat := openThrowaway(t, db)
	if _, err := su.Exec(changes.SetupSQL("public", "since_rw", nil, "since_pub")); err != nil {
		t.Fatal(err)
	}
	if err := cat.SinceTable(); err != nil {
		t.Fatalf("after setup: %v", err)
	}
	for _, doc := range changes.SeedDocs {
		if _, err := su.Exec(`DELETE FROM since.since_changes WHERE source_table = '~since' AND doc_id = $1`, doc); err != nil {
			t.Fatal(err)
		}
		err := cat.SinceTable()
		wantProblem(t, err, fmt.Sprintf("bookkeeping row %q is missing", doc), "since setup")
		for _, other := range changes.SeedDocs {
			if other != doc && strings.Contains(err.Error(), fmt.Sprintf("%q", other)) {
				t.Errorf("row %q reported as missing: %v", other, err)
			}
		}
		if _, err := su.Exec(changes.SetupSQL("public", "since_rw", nil, "since_pub")); err != nil {
			t.Fatal(err)
		}
		if err := cat.SinceTable(); err != nil {
			t.Fatalf("after setup again: %v", err)
		}
	}
}

// Serve skips the cross-scope scan; check-config runs it.
func TestCrossScopeScanOnlyInCheckConfig(t *testing.T) {
	db, cfg, _ := crossScope(t)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	hasScan := func(ws []config.Warning) bool {
		for _, w := range ws {
			if strings.Contains(w.Message, "another scope") || strings.Contains(w.Message, "could not count") {
				return true
			}
		}
		return false
	}
	if hasScan(cat.Warnings()) {
		t.Error("Warnings must not run the cross-scope scan")
	}
	quick, _ := cfg.ValidateCatalog(cat, cat.IndexStatement)
	if hasScan(quick) {
		t.Error("ValidateCatalog (serve) must not run the cross-scope scan")
	}
	full, _ := cfg.ValidateCatalogScan(cat, cat.IndexStatement)
	if !hasScan(full) {
		t.Error("ValidateCatalogScan (check-config) must run the cross-scope scan")
	}
}

// check-config reports a pending since_changes rebuild with its reason,
// what will happen and what to do; nothing when there is none.
func TestRebuildWarning(t *testing.T) {
	d, _ := storeDatabase(t, true)
	s := openChangeStore(t, d, time.Minute)
	c := &Catalog{db: s.db}
	ctx := context.Background()
	if w := c.rebuildWarnings(ctx); len(w) != 0 {
		t.Fatalf("no mark, warnings %v", w)
	}
	mustAcquire(t, s, "w", time.Minute)
	tx, err := s.Begin(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Set(ctx, changes.DocRebuild, []byte(`{"reason": "the slot was lost", "from": "0/1A"}`)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	w := c.rebuildWarnings(ctx)
	if len(w) != 1 || w[0].Section != "changes" {
		t.Fatalf("warnings %v", w)
	}
	for _, want := range []string{"the slot was lost", "0/1A", "next start", "keep their cursors", "since rebuild"} {
		if !strings.Contains(w[0].Message, want) {
			t.Errorf("warning %q lacks %q", w[0].Message, want)
		}
	}
}

// check-config says the next start rebuilds when the configuration's hash
// is not the stored one, with the planner's row estimate and no
// configuration values; nothing when they match or none is stored.
func TestHashWarning(t *testing.T) {
	d, su := storeDatabase(t, true)
	s := openChangeStore(t, d, time.Minute)
	if _, err := su.Exec(`CREATE TABLE public.items (id int PRIMARY KEY, secret_note text)`); err != nil {
		t.Fatal(err)
	}
	if _, err := su.Exec(`INSERT INTO public.items SELECT g, 'x' FROM generate_series(1, 500) g`); err != nil {
		t.Fatal(err)
	}
	if _, err := su.Exec(`ANALYZE public.items`); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Tables: map[string]config.Table{"items": {}}}
	tables := map[string]config.TableInfo{"items": {}}
	c := &Catalog{db: s.db, schema: "public", cfg: cfg, tables: tables}
	ctx := context.Background()

	if w := c.hashWarnings(ctx); len(w) != 0 {
		t.Fatalf("no stored hash, warnings %v", w)
	}
	store := func(hashes map[string]string) {
		t.Helper()
		mustAcquire(t, s, "w", time.Minute)
		tx, err := s.Begin(ctx, "w")
		if err != nil {
			t.Fatal(err)
		}
		data, err := changes.EncodeConfigHash(hashes)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Set(ctx, changes.DocConfigHash, data); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	store(cfg.Hash(tables))
	if w := c.hashWarnings(ctx); len(w) != 0 {
		t.Fatalf("same hash, warnings %v", w)
	}
	store(map[string]string{"items": "00000000000000000000000000000000"})
	w := c.hashWarnings(ctx)
	if len(w) != 1 || w[0].Section != "changes" {
		t.Fatalf("warnings %v", w)
	}
	for _, want := range []string{"the next serve start rebuilds those tables", "table(s) items", "500 rows will be compared", "estimate", "keep their cursors"} {
		if !strings.Contains(w[0].Message, want) {
			t.Errorf("warning %q lacks %q", w[0].Message, want)
		}
	}
	for _, secret := range []string{"000000000000", "secret_note"} {
		if strings.Contains(w[0].Message, secret) {
			t.Errorf("warning %q leaks %q", w[0].Message, secret)
		}
	}
	if got := (&Catalog{db: s.db, schema: "public", tables: tables}).hashWarnings(ctx); len(got) != 0 {
		t.Errorf("a catalog without a config reported %v", got)
	}
}

// check-config says what the first serve start does while since_changes
// is empty, and lists tables that are no longer configured with the
// behaviour changes.removedTables gives them.
func TestFirstSetupAndRemovedTableWarnings(t *testing.T) {
	d, su := storeDatabase(t, true)
	s := openChangeStore(t, d, time.Minute)
	if _, err := su.Exec(`CREATE TABLE public.items (id int PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := su.Exec(`INSERT INTO public.items SELECT g FROM generate_series(1, 500) g`); err != nil {
		t.Fatal(err)
	}
	if _, err := su.Exec(`ANALYZE public.items`); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Tables: map[string]config.Table{"items": {}}}
	cfg.Changes.RemovedTables = config.RemovedTablesKeep
	tables := map[string]config.TableInfo{"items": {}}
	c := &Catalog{db: s.db, schema: "public", cfg: cfg, tables: tables}
	ctx := context.Background()

	w := c.firstSetupWarnings(ctx)
	want := "the first serve start fills since_changes from the synced tables (about 500 rows, a statistics estimate); devices receive no changes until that fill finishes"
	if len(w) != 1 || w[0].Message != want {
		t.Fatalf("first setup warnings %v, want %q", w, want)
	}
	if got := c.removedWarnings(ctx); len(got) != 0 {
		t.Fatalf("removed table warnings on an empty table: %v", got)
	}

	mustAcquire(t, s, "w", time.Minute)
	tx, err := s.Begin(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	first, _, err := tx.NextPositions(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	var entries []changes.Entry
	for i := range 3 {
		entries = append(entries, changes.Entry{SourceTable: "gone", DocID: fmt.Sprint(i), Scope: "*", Edits: 1, Position: first + int64(i), Txn: first, ChangedAt: time.Now()})
	}
	if err := tx.Upsert(ctx, entries); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := c.firstSetupWarnings(ctx); len(got) != 0 {
		t.Errorf("first setup warning with entries present: %v", got)
	}

	w = c.removedWarnings(ctx)
	if len(w) != 1 || w[0].Section != "changes" {
		t.Fatalf("keep: warnings %v", w)
	}
	for _, want := range []string{"table gone is no longer configured", "its 3 entries stay in since_changes", `changes.removedTables is "keep"`} {
		if !strings.Contains(w[0].Message, want) {
			t.Errorf("keep: %q lacks %q", w[0].Message, want)
		}
	}
	cfg.Changes.RemovedTables = config.RemovedTablesDelete
	w = c.removedWarnings(ctx)
	if len(w) != 1 {
		t.Fatalf("delete: warnings %v", w)
	}
	for _, want := range []string{"table gone is no longer configured; its 3 entries will be marked deleted at the next rebuild", `changes.removedTables is "delete"`} {
		if !strings.Contains(w[0].Message, want) {
			t.Errorf("delete: %q lacks %q", w[0].Message, want)
		}
	}
}

// An unlimited max_slot_wal_keep_size is warned about, with the trade-off;
// a cap is not.
func TestSlotCapWarning(t *testing.T) {
	db := testDB(t)
	cat := openThrowaway(t, db)
	var v string
	if err := cat.db.QueryRow(`SELECT current_setting('max_slot_wal_keep_size', true)`).Scan(&v); err != nil {
		t.Fatal(err)
	}
	ws := cat.slotCapWarnings(context.Background())
	if v == "-1" {
		if len(ws) != 1 || !strings.Contains(ws[0].Message, "unlimited") || !strings.Contains(ws[0].Message, "rebuilds since_changes") {
			t.Fatalf("want one warning naming the trade-off, got %+v", ws)
		}
	} else if len(ws) != 0 {
		t.Fatalf("a cap of %q must not warn: %+v", v, ws)
	}
}
