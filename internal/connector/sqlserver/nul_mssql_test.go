package sqlserver

// Two rules of design 2.2 and 7.1 against a real SQL Server: U+0000 in a
// key is malformed, and a writable table may not have a key that SQL Server
// compares more loosely than since_changes does. They need SINCE_TEST_MSSQL
// and skip without it.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/connector"
)

// A pushed key with U+0000 is refused as malformed, with the same shape as
// a key over the length limit (design 2.2). Nothing reaches the database.
func TestPushKeyWithNulIsMalformed(t *testing.T) {
	x := newConnFixture(t, fixtureDDL...)
	ctx := context.Background()
	refused := func(key string) *connector.ConstraintError {
		t.Helper()
		res, err := x.batch().Apply(ctx, []connector.Write{
			{Table: "sites", Key: key, Insert: true, Values: map[string]any{"id": idA, "tenant_id": int64(7), "name": "x"}},
		})
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		var ce *connector.ConstraintError
		if !errors.As(res[0].Err, &ce) {
			t.Fatalf("key %q: result = %+v", key, res[0])
		}
		return ce
	}
	long := refused(strings.Repeat("k", 1001))
	for _, key := range []string{"a\x00b", "a\x00", "\x00"} {
		nul := refused(key)
		if nul.Constraint != "malformed" || nul.Constraint != long.Constraint || nul.LogDetail != "a key the table cannot hold" || nul.LogDetail != long.LogDetail {
			t.Errorf("key %q: %+v, over-long key: %+v", key, nul, long)
		}
		if !strings.Contains(nul.Detail, "U+0000") {
			t.Errorf("key %q: detail %q does not name U+0000", key, nul.Detail)
		}
	}
	if n := x.scalar("SELECT COUNT(*) FROM dbo.sites"); n.(int64) != 0 {
		t.Errorf("%v rows were written", n)
	}
}

// A source row whose nvarchar key holds NCHAR(0) raises the same critical
// event as a key over the limit, stops the poll before it applies anything,
// and leaves no entry in the store (design 2.2, section 1).
func TestFeedMSSQLKeyWithNul(t *testing.T) {
	x := newFeedFixture(t)
	var logs bytes.Buffer
	x.f.log = slog.New(slog.NewTextHandler(&logs, nil))
	x.begin()
	exec(t, x.admin,
		"INSERT INTO dbo.notes VALUES (N'fine', N'ok', NULL)",
		"INSERT INTO dbo.notes VALUES (N'a' + NCHAR(0) + N'b', N'bad', NULL)",
		"INSERT INTO dbo.notes VALUES (N'z' + NCHAR(0), N'bad', NULL)")
	var kt *keyTooLong
	if err := x.f.poll(context.Background()); !errors.As(err, &kt) || !strings.Contains(err.Error(), "U+0000") {
		t.Fatalf("poll: %v", err)
	}
	if !strings.Contains(logs.String(), "contains U+0000") || !strings.Contains(logs.String(), "table=notes") {
		t.Errorf("no event naming the table in the log:\n%s", logs.String())
	}
	for _, key := range []string{"a\x00b", "z\x00", "z", "fine"} {
		if e, ok := x.entry("notes", key); ok {
			t.Errorf("the store holds %q: %+v", key, e)
		}
	}
}

const codesConfig = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "secret:0123456789abcdef0123456789abcdef" },
  "tables": {
    "ci_codes": { "scopes": false, "conflictResolution": "client" },
    "cs_codes": { "scopes": false, "conflictResolution": "client" },
    "fixed_codes": { "scopes": false, "conflictResolution": "client" }
  }
}`

// check-config reads the key types from the real catalog: a writable
// table with a string or char key is refused whatever the collation, binary
// included, naming the column (only uniqueidentifier is writable, 7.1); the
// same tables read-only pass.
func TestCheckConfigStringKeysOnAServer(t *testing.T) {
	ddl := []string{
		"CREATE TABLE dbo.ci_codes (id nvarchar(20) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL PRIMARY KEY, tenant_id int NOT NULL, v int NULL)",
		"CREATE TABLE dbo.cs_codes (id nvarchar(20) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY, tenant_id int NOT NULL, v int NULL)",
		"CREATE TABLE dbo.fixed_codes (id char(10) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY, tenant_id int NOT NULL, v int NULL)",
		"CREATE INDEX ix_ci ON dbo.ci_codes (tenant_id)", "CREATE INDEX ix_cs ON dbo.cs_codes (tenant_id)", "CREATE INDEX ix_fixed ON dbo.fixed_codes (tenant_id)",
	}
	// Scoped tables: an unscoped table is read-only whatever it says.
	conf := strings.ReplaceAll(codesConfig, `"scopes": false`, `"scopes": { "tenant_id": true }`)
	x := newConnFixtureCfg(t, conf, ddl...)
	_, err := x.cfg.ValidateCatalog(x.c, x.c.IndexStatement)
	got := fmt.Sprint(err)
	for _, want := range []string{
		`tables.ci_codes: primary key "id" is nvarchar(20); Since requires a single-column UUID primary key`,
		`tables.cs_codes: primary key "id" is nvarchar(20); Since requires a single-column UUID primary key`,
		`tables.fixed_codes: primary key "id" is char(10); Since requires a single-column UUID primary key`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("writable: the refusal lacks %q:\n%s", want, got)
		}
	}
	for _, table := range []string{"ci_codes", "cs_codes", "fixed_codes"} {
		if probs := x.c.TableProblems(table, x.cfg.Tables[table], true); len(probs) != 0 {
			t.Errorf("%s: the connector adds its own key reasons: %q", table, probs)
		}
	}
	ro := newConnFixtureCfg(t, strings.ReplaceAll(conf, `"conflictResolution": "client"`, `"conflictResolution": "client", "writable": false`), ddl...)
	if _, err := ro.cfg.ValidateCatalog(ro.c, ro.c.IndexStatement); err != nil {
		t.Errorf("read-only: %v", err)
	}
}
