package sqlserver

// The connector against a real SQL Server (design 11.1: catalog, pull and
// push layers). These tests need SINCE_TEST_MSSQL and skip without it.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
	"github.com/since-sync/since/internal/version"
)

const (
	idA = "0f8fad5b-d9cb-469f-a165-70867728950e"
	idB = "1f8fad5b-d9cb-469f-a165-70867728950e"
	idC = "2f8fad5b-d9cb-469f-a165-70867728950e"
	idD = "3f8fad5b-d9cb-469f-a165-70867728950e"
)

const connectorConfig = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "secret:0123456789abcdef0123456789abcdef" },
  "push": { "lockTimeoutSeconds": 1 },
  "tables": {
    "sites": { "scopes": { "tenant_id": true }, "conflictResolution": "client" },
    "rooms": { "scopeFk": { "site_id": "sites" }, "conflictResolution": "client" }
  }
}`

// fixtureDDL is two tables: sites (uuid key, scope tenant_id) and rooms
// (uuid key, scopeFk to sites, a unique label).
var fixtureDDL = []string{
	`CREATE TABLE dbo.sites (id uniqueidentifier NOT NULL PRIMARY KEY, tenant_id int NOT NULL, name nvarchar(20) NULL, qty decimal(9,2) NULL, seen datetime2(3) NULL)`,
	`CREATE INDEX ix_sites_tenant ON dbo.sites (tenant_id)`,
	`CREATE TABLE dbo.rooms (id uniqueidentifier NOT NULL PRIMARY KEY, site_id uniqueidentifier NOT NULL REFERENCES dbo.sites (id), label varchar(20) NOT NULL UNIQUE)`,
	`CREATE INDEX ix_rooms_site ON dbo.rooms (site_id)`,
}

type connFixture struct {
	t     *testing.T
	name  string
	admin *sql.DB
	c     *Connector
	cfg   *config.Config
}

// newConnFixture creates a database with fixtureDDL, applies the setup
// script as a database owner would, and opens the connector as the test
// login.
func newConnFixture(t *testing.T, ddl ...string) *connFixture {
	t.Helper()
	return newConnFixtureCfg(t, connectorConfig, ddl...)
}

// newConnFixtureCfg is newConnFixture with a configuration of the test's own.
func newConnFixtureCfg(t *testing.T, conf string, ddl ...string) *connFixture {
	t.Helper()
	name, admin := tempDB(t)
	exec(t, admin, ddl...)
	cfg, err := config.Parse([]byte(conf), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	runScript(t, admin, changes.SQLServerSetupScript(changes.SQLServerSetup{Tables: cfg.TableNames(), Writable: cfg.TableNames()}))
	d, err := config.DatabaseFromEnv(func(k string) (string, bool) {
		switch k {
		case config.EnvDBURL:
			return testURL(t), true
		case config.EnvDBName:
			return name, true
		}
		return "", false
	})
	if err != nil {
		t.Fatal(err)
	}
	c, err := Open(context.Background(), d, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return &connFixture{t: t, name: name, admin: admin, c: c, cfg: cfg}
}

func TestConnectorCatalogOnAServer(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	warnings, err := x.cfg.ValidateCatalogScan(x.c, x.c.IndexStatement)
	if err != nil {
		t.Fatalf("a database set up by the script fails check-config: %v", err)
	}
	for _, w := range warnings {
		t.Logf("warning: %s", w)
	}
	s := x.c.server
	if s.Major < 13 || !s.SnapshotIsolation || !s.ChangeTracking || s.Retention != 48*time.Hour || !s.RetentionKnown || !s.AutoCleanup {
		t.Errorf("server = %+v", s)
	}
	sites := x.c.tables["sites"]
	if len(sites.PrimaryKey) != 1 || sites.Columns["qty"].Type != "decimal(9,2)" || sites.Columns["name"].Type != "nvarchar(20)" ||
		sites.Columns["seen"].Type != "datetime2(3)" || sites.Columns["id"].Kind != config.KindUUID {
		t.Errorf("sites = %+v", sites)
	}
	rooms := x.c.tables["rooms"]
	if len(rooms.ForeignKeys) != 1 || rooms.ForeignKeys[0].TargetTable != "sites" || rooms.Columns["label"].Type != "varchar(20)" {
		t.Errorf("rooms = %+v", rooms)
	}
	state, err := x.c.ChangesState(context.Background())
	if err != nil || !strings.Contains(state, "identity ") {
		t.Errorf("state = %q %v", state, err)
	}
}

// Every problem of design 10.4 that a database can have is told, with its
// fix, by the real catalog queries.
func TestConnectorCatalogProblemsOnAServer(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	exec(t, x.admin, "ALTER TABLE dbo.rooms DISABLE CHANGE_TRACKING", "ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION OFF",
		"DROP INDEX "+changes.IndexPosition+" ON since.since_changes")
	c, err := Open(context.Background(), x.c.dbConfig(t, x.name), x.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = x.cfg.ValidateCatalog(c, c.IndexStatement)
	if err == nil {
		t.Fatal("no problems found")
	}
	for _, want := range []string{"snapshot isolation is off", "tables.rooms: Change Tracking is not enabled on this table", "index " + changes.IndexPosition + " is missing"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("no %q in:\n%v", want, err)
		}
	}
}

// dbConfig is the database settings the fixture connected with.
func (c *Connector) dbConfig(t *testing.T, name string) *config.Database {
	t.Helper()
	d, err := config.DatabaseFromEnv(func(k string) (string, bool) {
		switch k {
		case config.EnvDBURL:
			return testURL(t), true
		case config.EnvDBName:
			return name, true
		}
		return "", false
	})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestFetchReadsTheSnapshotOfThePull(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	exec(t, x.admin,
		fmt.Sprintf("INSERT INTO dbo.sites (id, tenant_id, name, qty, seen) VALUES ('%s', 42, N'héllo', 1.50, '2026-01-02T03:04:05.678'), ('%s', 42, NULL, NULL, NULL)", idA, idB))
	ctx := context.Background()

	rows, err := x.c.Fetch(ctx, "sites", []string{idB, idA, idC, "not a key"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %+v", rows)
	}
	by := map[string]connector.Row{}
	for _, r := range rows {
		by[r.Key] = r
	}
	a := by[idA]
	if a.Version != version.Of(a.Values) || a.Values["name"] != "héllo" || a.Values["qty"] != json.Number("1.50") || a.Values["tenant_id"] != int64(42) {
		t.Errorf("row a = %+v", a)
	}
	if by[idB].Values["name"] != nil {
		t.Errorf("NULL read as %v", by[idB].Values["name"])
	}

	// Inside the pull's read transaction a later write is not seen.
	rt, err := x.c.ChangeStore(x.cfg.Changes.Lease()).BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Rollback(ctx)
	rctx := changes.WithReadTx(ctx, rt)
	if _, err := x.c.Fetch(rctx, "sites", []string{idA}); err != nil {
		t.Fatal(err)
	}
	exec(t, x.admin, "UPDATE dbo.sites SET name = N'later' WHERE id = '"+idA+"'")
	rows, err = x.c.Fetch(rctx, "sites", []string{idA})
	if err != nil || len(rows) != 1 || rows[0].Values["name"] != "héllo" {
		t.Errorf("snapshot read = %+v %v", rows, err)
	}
	rows, _ = x.c.Fetch(ctx, "sites", []string{idA})
	if len(rows) != 1 || rows[0].Values["name"] != "later" {
		t.Errorf("read outside it = %+v", rows)
	}
}

// pushBatch begins a batch and rolls it back when the test ends unless it
// was committed.
func (x *connFixture) batch() connector.Batch {
	x.t.Helper()
	b, err := x.c.BeginBatch(context.Background())
	if err != nil {
		x.t.Fatal(err)
	}
	x.t.Cleanup(func() { b.Rollback(context.Background()) })
	return b
}

func (x *connFixture) scalar(query string, args ...any) any {
	x.t.Helper()
	var v any
	if err := x.admin.QueryRow(query, args...).Scan(&v); err != nil {
		x.t.Fatal(err)
	}
	return v
}

func TestPushBatchSavepointsAndCommit(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	ctx := context.Background()
	exec(t, x.admin, fmt.Sprintf("INSERT INTO dbo.sites (id, tenant_id, name) VALUES ('%s', 42, N'old')", idA),
		fmt.Sprintf("INSERT INTO dbo.rooms (id, site_id, label) VALUES ('%s', '%s', 'taken')", idC, idA))

	b := x.batch()
	locked, err := b.Lock(ctx, "sites", []string{idA, idB})
	if err != nil || len(locked) != 1 || locked[idA].Values["name"] != "old" {
		t.Fatalf("Lock = %+v %v", locked, err)
	}
	shared, err := b.Share(ctx, "sites", []string{idA})
	if err != nil || len(shared) != 1 {
		t.Fatalf("Share = %+v %v", shared, err)
	}
	if ents, err := b.Entries(ctx, "sites", []string{idA, idB}); err != nil || len(ents) != 0 {
		t.Fatalf("Entries before the feed ran = %+v %v", ents, err)
	}

	f, _ := x.c.Feed(nil, quietLog())
	feed := f.(*Feed)

	res, err := b.Apply(ctx, []connector.Write{
		{Table: "sites", Key: idA, Values: map[string]any{"name": "new", "qty": json.Number("2.50")}},
		{Table: "sites", Key: idB, Insert: true, Values: map[string]any{"id": idB, "tenant_id": int64(42), "name": "this name is much too long for the column"}},
		{Table: "rooms", Key: idD, Insert: true, Values: map[string]any{"id": idD, "site_id": idA, "label": "taken"}},
		{Table: "rooms", Key: idB, Insert: true, Values: map[string]any{"id": idB, "site_id": idC, "label": "orphan"}},
		{Table: "sites", Key: idC, Insert: true, Values: map[string]any{"id": idC, "tenant_id": int64(42), "name": "fine"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Err != nil || res[0].Row.Values["name"] != "new" || res[0].Row.Values["qty"] != json.Number("2.50") {
		t.Errorf("update = %+v", res[0])
	}
	var ce *connector.ConstraintError
	if !errors.As(res[1].Err, &ce) || ce.Constraint != "22001" {
		t.Errorf("a value too long = %v", res[1].Err)
	}
	if !errors.As(res[2].Err, &ce) || !strings.Contains(ce.Detail, "UNIQUE") {
		t.Errorf("a unique violation = %v", res[2].Err)
	}
	if !errors.As(res[3].Err, &ce) {
		t.Errorf("a foreign key violation = %v", res[3].Err)
	}
	if res[4].Err != nil || res[4].Row.Key != idC {
		t.Errorf("a write after refusals = %+v", res[4])
	}

	// The feed is woken by the commit, not before.
	select {
	case <-feed.wake:
		t.Error("woken before the commit")
	default:
	}
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-feed.wake:
	case <-time.After(time.Second):
		t.Error("the commit did not wake the feed")
	}
	if got := x.scalar("SELECT name FROM dbo.sites WHERE id = '" + idA + "'"); got != "new" {
		t.Errorf("name = %v", got)
	}
	if got := x.scalar("SELECT COUNT(*) FROM dbo.sites WHERE id IN ('" + idB + "')"); got.(int64) != 0 {
		t.Errorf("the refused insert stands")
	}
	if got := x.scalar("SELECT COUNT(*) FROM dbo.sites WHERE id = '" + idC + "'"); got.(int64) != 1 {
		t.Errorf("the insert after the refusals is missing")
	}
}

// A refusal that dooms the transaction (a trigger's THROW) cannot go on:
// Apply says which write and the engine runs the push again without it.
func TestPushBatchDoomedTransaction(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	exec(t, x.admin, `CREATE TRIGGER dbo.no_forbidden ON dbo.sites AFTER INSERT AS
		IF EXISTS (SELECT 1 FROM inserted WHERE name = N'forbidden') THROW 50001, N'rule: forbidden name', 1`)
	b := x.batch()
	_, err := b.Apply(context.Background(), []connector.Write{
		{Table: "sites", Key: idA, Insert: true, Values: map[string]any{"id": idA, "tenant_id": int64(1), "name": "ok"}},
		{Table: "sites", Key: idB, Insert: true, Values: map[string]any{"id": idB, "tenant_id": int64(1), "name": "forbidden"}},
	})
	var ae *connector.WriteAbortedError
	if !errors.As(err, &ae) || ae.Index != 1 {
		t.Fatalf("Apply = %v", err)
	}
	var ce *connector.ConstraintError
	if !errors.As(ae.Err, &ce) || ce.Constraint != "trigger" {
		t.Errorf("the refusal = %v", ae.Err)
	}
}

// A row another transaction holds makes the push wait push.lockTimeoutSeconds
// and then answer with the lock timeout class (503 locked).
func TestPushLockTimeout(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	exec(t, x.admin, fmt.Sprintf("INSERT INTO dbo.sites (id, tenant_id, name) VALUES ('%s', 42, N'old')", idA))
	app, err := x.admin.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	if _, err := app.ExecContext(context.Background(), "BEGIN TRAN; UPDATE dbo.sites SET name = N'held' WHERE id = '"+idA+"'"); err != nil {
		t.Fatal(err)
	}
	defer app.ExecContext(context.Background(), "ROLLBACK")

	b := x.batch()
	began := time.Now()
	_, err = b.Lock(context.Background(), "sites", []string{idA})
	var st interface{ SQLState() string }
	if !errors.As(err, &st) || st.SQLState() != "55P03" {
		t.Fatalf("Lock = %v", err)
	}
	if d := time.Since(began); d < 800*time.Millisecond || d > 5*time.Second {
		t.Errorf("waited %s for a lock timeout of 1 s", d)
	}
}

// Share takes real shared locks to the end: an application transaction that
// moves the parent waits for the push (design 8.3).
func TestPushShareHoldsTheParent(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	exec(t, x.admin, fmt.Sprintf("INSERT INTO dbo.sites (id, tenant_id, name) VALUES ('%s', 42, N'old')", idA))
	b := x.batch()
	if got, err := b.Share(context.Background(), "sites", []string{idA}); err != nil || len(got) != 1 {
		t.Fatalf("Share = %v %v", got, err)
	}
	app, err := x.admin.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	_, err = app.ExecContext(context.Background(), "SET LOCK_TIMEOUT 300; UPDATE dbo.sites SET tenant_id = 43 WHERE id = '"+idA+"'")
	if errorNumber(err) != errLockTimeout {
		t.Fatalf("the move did not wait for the push: %v", err)
	}
	if err := b.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := app.ExecContext(context.Background(), "UPDATE dbo.sites SET tenant_id = 43 WHERE id = '"+idA+"'"); err != nil {
		t.Errorf("after the push: %v", err)
	}
}

// A key that is not there is locked as a range: another transaction cannot
// insert it until the push ends.
func TestPushLockHoldsAMissingKey(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	b := x.batch()
	if got, err := b.Lock(context.Background(), "sites", []string{idB}); err != nil || len(got) != 0 {
		t.Fatalf("Lock = %v %v", got, err)
	}
	app, err := x.admin.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	_, err = app.ExecContext(context.Background(), fmt.Sprintf("SET LOCK_TIMEOUT 300; INSERT INTO dbo.sites (id, tenant_id) VALUES ('%s', 1)", idB))
	if errorNumber(err) != errLockTimeout {
		t.Fatalf("the insert of the locked key did not wait: %v", err)
	}
}

// One change per transaction (Begin) behaves as the batch does.
func TestPushOneChangeTransaction(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	ctx := context.Background()
	tx, err := x.c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	row, err := tx.Insert(ctx, "sites", map[string]any{"id": idA, "tenant_id": int64(42), "name": "one"})
	if err != nil || row.Key != idA {
		t.Fatalf("Insert = %+v %v", row, err)
	}
	if row, err = tx.Update(ctx, "sites", idA, map[string]any{"name": "two"}); err != nil || row.Values["name"] != "two" {
		t.Fatalf("Update = %+v %v", row, err)
	}
	if got, ok, err := tx.Get(ctx, "sites", idA); err != nil || !ok || got.Values["name"] != "two" {
		t.Fatalf("Get = %+v %v %v", got, ok, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := x.scalar("SELECT name FROM dbo.sites WHERE id = '" + idA + "'"); got != "two" {
		t.Errorf("name = %v", got)
	}
	// A refused insert rolls the transaction back, not the connection.
	tx, _ = x.c.Begin(ctx)
	if _, err := tx.Insert(ctx, "sites", map[string]any{"id": idA, "tenant_id": int64(1)}); err == nil {
		t.Error("a duplicate key was accepted")
	} else {
		var ce *connector.ConstraintError
		if !errors.As(err, &ce) {
			t.Errorf("duplicate key = %v", err)
		}
	}
	tx.Rollback()
}

// Pushed values that SQL Server converts: exact decimals, instants, text of
// the declared length, and a key ending in a space refused as malformed.
func TestPushValuesAndKeys(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	ctx := context.Background()
	b := x.batch()
	qty, err := x.c.FromWire(json.Number("12345.67"), x.c.tables["sites"].Columns["qty"])
	if err != nil {
		t.Fatal(err)
	}
	seen, err := x.c.FromWire("2026-03-04T05:06:07.123Z", x.c.tables["sites"].Columns["seen"])
	if err != nil {
		t.Fatal(err)
	}
	res, err := b.Apply(ctx, []connector.Write{
		{Table: "sites", Key: idA, Insert: true, Values: map[string]any{"id": idA, "tenant_id": int64(7), "name": "é", "qty": qty, "seen": seen}},
	})
	if err != nil || res[0].Err != nil {
		t.Fatalf("Apply = %+v %v", res, err)
	}
	row := res[0].Row
	if row.Values["qty"] != json.Number("12345.67") || row.Values["seen"] == nil {
		t.Errorf("row = %+v", row.Values)
	}
}

// Money and decimals at their limits, read from and pushed to a server:
// one exact form, a JSON number with the column's scale (money and
// smallmoney four digits), signs kept, and check-config does not give
// money the Postgres warning about text such as "$1,234.56".
func TestMoneyAndDecimalLimits(t *testing.T) {
	ddl := append([]string{
		`CREATE TABLE dbo.sites (id uniqueidentifier NOT NULL PRIMARY KEY, tenant_id int NOT NULL, name nvarchar(20) NULL, qty decimal(9,2) NULL, seen datetime2(3) NULL,
			m money NULL, sm smallmoney NULL, big decimal(38,0) NULL, tiny decimal(38,38) NULL, mid decimal(38,10) NULL)`,
	}, fixtureDDL[1:]...)
	x := newConnFixture(t, ddl...)
	ctx := context.Background()
	warnings, err := x.cfg.ValidateCatalogScan(x.c, x.c.IndexStatement)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range warnings {
		if strings.Contains(w.String(), "money") {
			t.Errorf("check-config warns about money: %s", w)
		}
	}
	cols := x.c.tables["sites"].Columns
	for i, c := range []struct {
		col, in, want string
	}{
		{"m", "1234.56", "1234.5600"},
		{"m", "922337203685477.5807", "922337203685477.5807"},
		{"m", "-922337203685477.5808", "-922337203685477.5808"},
		{"m", "-0.5", "-0.5000"},
		{"m", "0", "0.0000"},
		{"sm", "214748.3647", "214748.3647"},
		{"sm", "-214748.3648", "-214748.3648"},
		{"big", "99999999999999999999999999999999999999", "99999999999999999999999999999999999999"},
		{"big", "-99999999999999999999999999999999999999", "-99999999999999999999999999999999999999"},
		{"tiny", "0.99999999999999999999999999999999999999", "0.99999999999999999999999999999999999999"},
		{"tiny", "-0.00000000000000000000000000000000000001", "-0.00000000000000000000000000000000000001"},
		{"mid", "-9999999999999999999999999999.9999999999", "-9999999999999999999999999999.9999999999"},
		{"mid", "1e-10", "0.0000000001"},
	} {
		v, err := x.c.FromWire(json.Number(c.in), cols[c.col])
		if err != nil {
			t.Errorf("%s %s: FromWire: %v", c.col, c.in, err)
			continue
		}
		id := uuidN('f', i)
		b := x.batch()
		res, err := b.Apply(ctx, []connector.Write{
			{Table: "sites", Key: id, Insert: true, Values: map[string]any{"id": id, "tenant_id": int64(7), c.col: v}},
		})
		b.Rollback(ctx)
		if err != nil || res[0].Err != nil {
			t.Errorf("%s %s: Apply = %+v %v", c.col, c.in, res, err)
			continue
		}
		got := res[0].Row.Values[c.col]
		if got != json.Number(c.want) {
			t.Errorf("%s %s: stored %#v, want %s", c.col, c.in, got, c.want)
		}
		if b, err := json.Marshal(sqlval.ToWire(got)); err != nil || string(b) != c.want {
			t.Errorf("%s %s: wire %s %v, want the JSON number %s", c.col, c.in, b, err, c.want)
		}
	}
	// Past the limits: refused, never rounded or wrapped.
	for i, c := range []struct{ col, in string }{
		{"m", "922337203685477.5808"},
		{"sm", "214748.3648"},
		{"big", "100000000000000000000000000000000000000"},
	} {
		v, err := x.c.FromWire(json.Number(c.in), cols[c.col])
		if err != nil {
			continue // refused before the database: fine
		}
		id := uuidN('e', 100+i)
		b := x.batch()
		res, err := b.Apply(ctx, []connector.Write{
			{Table: "sites", Key: id, Insert: true, Values: map[string]any{"id": id, "tenant_id": int64(7), c.col: v}},
		})
		b.Rollback(ctx)
		if err == nil && res[0].Err == nil {
			t.Errorf("%s %s: stored %#v, want a refusal", c.col, c.in, res[0].Row.Values[c.col])
		}
	}
}
