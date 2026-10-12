# Postgres Change Feed Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Finish pull-only sync on PostgreSQL: scopes expressed as a jsonb path, a journal epoch in cursors, and a logical-replication consumer that fills the journal continuously.

**Architecture:** Scope names may be `column.key` and every consumer renders or extracts them through two shared helpers. The journal gains an epoch that cursors carry, so a non-resumable feed or a replaced journal forces clients to bootstrap. The feed is a pure message-to-entry mapper (unit-tested with hand-built pgoutput messages) wrapped by a replication session that owns the slot, appends per commit, and acknowledges only what the journal has committed.

**Tech Stack:** Go 1.24, lib/pq (SQL), jackc/pglogrepl + jackc/pgx/v5 pgconn (replication only), mattn/go-sqlite3 (journal), docker compose Postgres 16 for integration tests, local Supabase Postgres 17 for acceptance.

**Spec:** `docs/superpowers/specs/2026-10-11-postgres-feed-design.md`

## Global Constraints

- Go `1.24` floor in `go.mod`; do not raise it.
- No em-dash character anywhere in code or docs: `make lint` fails on one. Use a comma, a colon, or a new sentence.
- Logs never include row data, connection strings, or passwords; errors from lib/pq and pgconn pass through `redact`.
- Integration tests skip when `SINCE_TEST_PG` is unset; run them with `make test-integration` (compose Postgres on `localhost:54329`, role `since_rw`, password `x`, database `app`, schema `public`).
- The test schema under `internal/connector/postgres/testdata/` is loaded only when the compose volume is created. After editing it run `make dev-down && make dev-up`.
- The SQL side of the Postgres connector stays on lib/pq; pgx is used by the feed only.
- Every public function and type gets a doc comment in the existing style: full sentences, say why.
- Commit after every task with the message given in the task.

## Review Focus

1. A path scope whose JSON value is a number (`{"_id": 42}`) must stamp as `team._id:42` and match a token carrying `team._id:42`. Test in Task 2.
2. An expression index on a column with uppercase letters, which Postgres renders quoted as `("Team" ->> '_id'::text)`, must still be recognized as `Team._id`. Test in Task 3.
3. A transaction that touched only unconfigured tables must still advance the persisted position, and an idle keepalive must advance it when no transaction is open, so the slot never pins WAL. Tests in Task 11.
4. A composite primary key must be joined in the catalog's declared order, not the relation message's column order. Test in Task 11.
5. A push carrying a cursor from another epoch must get 409 so the client bootstraps before writing. Test in Task 7.

---

### Task 1: Scope path parsing and layer-1 validation

**Files:**
- Create: `internal/config/scopepath.go`
- Create: `internal/config/scopepath_test.go`
- Modify: `internal/config/validate.go:118-125` (scope loop), `:152-166` (exclude loop), `:188-189` (conflict fields)
- Modify: `internal/config/schema.json:117-127` (scopes propertyNames)

**Interfaces:**
- Produces: `config.SplitScope(name string) (column, key string, isPath bool)`, `config.ScopeBase(name string) string`, `(Table) UsesScopeColumn(col string) bool`.

- [ ] **Step 1: Write the failing tests**

```go
// internal/config/scopepath_test.go
package config

import (
	"strings"
	"testing"
)

func TestSplitScope(t *testing.T) {
	for _, c := range []struct {
		in, col, key string
		path         bool
	}{
		{"tenant_id", "tenant_id", "", false},
		{"team._id", "team", "_id", true},
		{"team.", "team", "", true},
		{".x", "", "x", true},
	} {
		col, key, path := SplitScope(c.in)
		if col != c.col || key != c.key || path != c.path {
			t.Errorf("SplitScope(%q) = %q %q %v", c.in, col, key, path)
		}
	}
	if ScopeBase("team._id") != "team" || ScopeBase("site_id") != "site_id" {
		t.Error("ScopeBase")
	}
}

func TestUsesScopeColumn(t *testing.T) {
	tb := Table{Scopes: map[string]bool{"team._id": true, "site_id": true}}
	if !tb.UsesScopeColumn("team") || !tb.UsesScopeColumn("site_id") || tb.UsesScopeColumn("name") {
		t.Error("UsesScopeColumn")
	}
}

const pathBase = `{
  "auth": { "issuer": "https://a.example.com", "jwks": "https://a.example.com/jwks.json" },
  "tables": { "assets": %s }
}`

func TestScopePathValidation(t *testing.T) {
	for _, c := range []struct{ table, want string }{
		{`{ "scopes": { "team._id": true } }`, ""},
		{`{ "scopes": { "team.": true } }`, "tables.assets.scopes.team.: a path is column.key with both parts non-empty"},
		{`{ "scopes": { ".id": true } }`, "tables.assets.scopes..id: a path is column.key with both parts non-empty"},
		{`{ "scopes": { "team.meta.id": true } }`, "tables.assets.scopes.team.meta.id: a path reaches one level only (column.key)"},
		{`{ "scopes": { "team._id": true }, "exclude": ["team"] }`, `tables.assets.exclude: scope column "team" cannot be excluded`},
		{`{ "scopes": { "team._id": true }, "conflict": { "fields": { "team": "client-wins" } } }`, `tables.assets.conflict.fields.team: scope column "team" is never merged`},
	} {
		src := strings.Replace(pathBase, "%s", c.table, 1)
		_, err := Parse([]byte(src), Resolver{})
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: unexpected %v", c.table, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%s: want %q, got %v", c.table, c.want, err)
		}
	}
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./internal/config/ -run 'TestSplitScope|TestUsesScopeColumn|TestScopePathValidation' -v`
Expected: FAIL, "undefined: SplitScope".

- [ ] **Step 3: Add the helpers**

```go
// internal/config/scopepath.go
package config

import "strings"

// SplitScope splits a scope name into the column it lives in and, for the
// path form "column.key", the JSON key inside that column. isPath is false
// for a plain column name. A path reaches one top-level key of a json or
// jsonb column; deeper paths are rejected by validation.
func SplitScope(name string) (column, key string, isPath bool) {
	i := strings.IndexByte(name, '.')
	if i < 0 {
		return name, "", false
	}
	return name[:i], name[i+1:], true
}

// ScopeBase returns the column a scope name lives in: the name itself for a
// plain column, the part before the dot for a path.
func ScopeBase(name string) string {
	column, _, _ := SplitScope(name)
	return column
}

// UsesScopeColumn reports whether the column carries any of the table's
// declared scopes, directly or as the base of a path. Such a column cannot
// be excluded, merged, or changed by a client.
func (t Table) UsesScopeColumn(col string) bool {
	for name := range t.Scopes {
		if ScopeBase(name) == col {
			return true
		}
	}
	return false
}
```

- [ ] **Step 4: Validate paths in layer 1**

In `internal/config/validate.go`, replace the scope loop in `validateTable`:

```go
	for _, col := range t.ScopeColumns() {
		if col == "" {
			v.addf("%s.scopes: column name must not be empty", p)
		}
		if !t.Scopes[col] {
			v.addf("%s.scopes.%s: false is not allowed; remove the column instead", p, col)
		}
		if base, key, isPath := SplitScope(col); isPath {
			switch {
			case base == "" || key == "":
				v.addf("%s.scopes.%s: a path is column.key with both parts non-empty", p, col)
			case strings.Contains(key, "."):
				v.addf("%s.scopes.%s: a path reaches one level only (column.key)", p, col)
			}
		}
	}
```

In the exclude loop replace `case t.Scopes[ex]:` with `case t.UsesScopeColumn(ex):`. In `validateConflict` replace `case t.Scopes[col]:` with `case t.UsesScopeColumn(col):`.

- [ ] **Step 5: Constrain the schema**

In `internal/config/schema.json`, inside `scopes.propertyNames`, add a pattern next to `minLength`:

```json
          "propertyNames": {
            "minLength": 1,
            "pattern": "^[^.]+(\\.[^.]+)?$"
          },
```

- [ ] **Step 6: Run the config tests**

Run: `go test ./internal/config/`
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add internal/config/scopepath.go internal/config/scopepath_test.go internal/config/validate.go internal/config/schema.json
git commit -m "Config: scope names may be a jsonb path (column.key)"
```

---

### Task 2: Scope value extraction from decoded rows

**Files:**
- Create: `internal/scope/rowfrom.go`
- Create: `internal/scope/rowfrom_test.go`

**Interfaces:**
- Consumes: `config.SplitScope`.
- Produces: `scope.Value(values map[string]any, name string) (string, bool)`, `scope.RowFrom(t config.Table, values map[string]any) Row`.

- [ ] **Step 1: Write the failing test**

```go
// internal/scope/rowfrom_test.go
package scope

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/since-sync/since/internal/config"
)

func TestValue(t *testing.T) {
	obj := map[string]any{"_id": "t1", "n": float64(42), "q": json.Number("7"), "deep": map[string]any{"x": 1}, "b": true, "z": nil}
	vals := map[string]any{
		"team": obj, "site_id": int64(7), "name": "x", "raw": []byte("9"), "when": time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		"nil": nil, "str": "plain",
	}
	for _, c := range []struct {
		name, want string
		ok         bool
	}{
		{"team._id", "t1", true},
		{"team.n", "42", true},
		{"team.q", "7", true},
		{"team.deep", "", false},
		{"team.b", "", false},
		{"team.z", "", false},
		{"team.missing", "", false},
		{"str._id", "", false},
		{"nil._id", "", false},
		{"absent._id", "", false},
		{"site_id", "7", true},
		{"name", "x", true},
		{"raw", "9", true},
		{"when", "2026-01-02T03:04:05Z", true},
		{"nil", "", false},
		{"absent", "", false},
	} {
		got, ok := Value(vals, c.name)
		if got != c.want || ok != c.ok {
			t.Errorf("Value(%s) = %q %v, want %q %v", c.name, got, ok, c.want, c.ok)
		}
	}
}

func TestRowFromAndStamp(t *testing.T) {
	tb := config.Table{Scopes: map[string]bool{"team._id": true}}
	row := RowFrom(tb, map[string]any{"team": map[string]any{"_id": float64(42)}})
	stamped, ok := Stamp(tb, row)
	if !ok || len(stamped) != 1 || stamped[0] != "team._id:42" {
		t.Errorf("stamp = %v %v", stamped, ok)
	}
	set, _ := Parse([]string{"team._id:42"})
	if !Matches(tb, set, row) {
		t.Error("a numeric id must match the token's text form")
	}
	if _, ok := Stamp(tb, RowFrom(tb, map[string]any{"team": map[string]any{"name": "no id"}})); ok {
		t.Error("missing key must not stamp")
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/scope/ -run 'TestValue|TestRowFromAndStamp' -v`
Expected: FAIL, "undefined: Value".

- [ ] **Step 3: Implement**

```go
// internal/scope/rowfrom.go
package scope

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/since-sync/since/internal/config"
)

// RowFrom builds a Row from a row's decoded column values under the
// table's scope declaration. Dimensions whose value cannot be read are
// absent, which Stamp and Matches treat like a NULL scope column.
func RowFrom(t config.Table, values map[string]any) Row {
	out := Row{}
	for _, name := range t.ScopeColumns() {
		if v, ok := Value(values, name); ok {
			out[name] = v
		}
	}
	return out
}

// Value reads one scope dimension from decoded column values. A plain
// column contributes its text form. A path contributes the key's value when
// the column holds a JSON object and the key is a string or a number; an
// empty string, a missing key, a nested object, a boolean, or null yields
// false. Numbers render as their decimal text, so {"_id": 42} and a token
// carrying "team._id:42" agree.
func Value(values map[string]any, name string) (string, bool) {
	base, key, isPath := config.SplitScope(name)
	v, ok := values[base]
	if !ok || v == nil {
		return "", false
	}
	if !isPath {
		return text(v)
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return "", false
	}
	inner, ok := obj[key]
	if !ok {
		return "", false
	}
	switch x := inner.(type) {
	case string:
		return x, x != ""
	case json.Number:
		return string(x), true
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), true
	}
	return "", false
}

func text(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, x != ""
	case []byte:
		return string(x), len(x) > 0
	case json.Number:
		return string(x), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case int:
		return strconv.Itoa(x), true
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), true
	case bool:
		return strconv.FormatBool(x), true
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano), true
	case fmt.Stringer:
		return x.String(), true
	}
	return fmt.Sprint(v), true
}
```

- [ ] **Step 4: Run the scope tests**

Run: `go test ./internal/scope/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/scope/rowfrom.go internal/scope/rowfrom_test.go
git commit -m "Scope: read dimensions from decoded rows, including jsonb paths"
```

---

### Task 3: Layer-2 checks, expression indexes, and the test schema

**Files:**
- Modify: `internal/config/catalog.go:130-134` (scope existence), `:168-174` (index warning), `allExist`
- Modify: `internal/connector/postgres/catalog.go:218-236` (index query), `IndexStatement`
- Create: `internal/connector/postgres/expr.go`
- Create: `internal/connector/postgres/expr_test.go`
- Modify: `internal/connector/postgres/testdata/schema.sql`, `testdata/seed.sql`
- Modify: `internal/connector/postgres/catalog_test.go` (`good` config and a new assertion)

**Interfaces:**
- Produces: `scopeExpr(prefix, name string) string` (renders `"col"` or `"col"->>'key'`), `indexColumnName(def string) string`.

- [ ] **Step 1: Extend the test schema**

In `internal/connector/postgres/testdata/schema.sql`, before the `-- Roles and grants` comment, add:

```sql
CREATE TABLE public.assets (
    id integer NOT NULL,
    team jsonb,
    name text,
    weight double precision,
    tags jsonb,
    created timestamp with time zone,
    blob bytea,
    flag boolean DEFAULT false
);

ALTER TABLE ONLY public.assets
    ADD CONSTRAINT assets_pkey PRIMARY KEY (id);

CREATE INDEX assets_team_id ON public.assets USING btree ((team ->> '_id'));

-- The feed stamps deletes and detects scope moves from the old tuple.
ALTER TABLE public.audit_log REPLICA IDENTITY FULL;
ALTER TABLE public.employees REPLICA IDENTITY FULL;
ALTER TABLE public.shift_types REPLICA IDENTITY FULL;
ALTER TABLE public.sites REPLICA IDENTITY FULL;
ALTER TABLE public.tenants REPLICA IDENTITY FULL;
ALTER TABLE public.training_records REPLICA IDENTITY FULL;
ALTER TABLE public.assets REPLICA IDENTITY FULL;
```

Change the write grant line to:

```sql
GRANT INSERT, UPDATE, DELETE ON employees, training_records, assets TO since_rw;
```

Append to `testdata/seed.sql`:

```sql
INSERT INTO assets (id, team, name, weight, tags, created, blob, flag) VALUES
 (1,'{"_id":"t1","name":"Team One"}','Drill',12.5,'["a","b"]','2026-03-01T10:00:00Z','\xDEADBEEF',true),
 (2,'{"_id":"t1"}','Saw',NULL,NULL,NULL,NULL,false),
 (3,'{"_id":"t2","name":"Team Two"}','Lift',100,'{"k":1}','2026-03-02T11:30:00.123456Z','\x00',true),
 (4,NULL,'Orphan',1,NULL,NULL,NULL,false),
 (5,'{"name":"no id"}','Nameless',2,NULL,NULL,NULL,false)
ON CONFLICT DO NOTHING;
```

Then: `make dev-down && make dev-up`.

- [ ] **Step 2: Write the failing tests**

Add to `internal/connector/postgres/catalog_test.go`: in the `good` config add the table

```
    "assets": { "scopes": { "team._id": true } },
```

and append to `TestCatalogAgainstPostgres` after the `training_records` assertions:

```go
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
```

Add to `TestCatalogFailuresAgainstPostgres` config a table `"bad_path": ...` is not possible (the table must exist), so add to the `employees` entry a path on a non-json column: change its scopes to `{ "tenant_id": true, "site_id": true, "notes._id": true }`, and add to the expected strings:

```go
		`tables.employees.scopes.notes._id: column "notes" is text, not json or jsonb; a path needs a json column`,
```

Create `internal/connector/postgres/expr_test.go`:

```go
package postgres

import "testing"

func TestScopeExpr(t *testing.T) {
	if got := scopeExpr("t.", "site_id"); got != `t."site_id"` {
		t.Error(got)
	}
	if got := scopeExpr("", "team._id"); got != `"team"->>'_id'` {
		t.Error(got)
	}
	if got := scopeExpr("p.", "Team.it's"); got != `p."Team"->>'it''s'` {
		t.Error(got)
	}
}

func TestIndexColumnName(t *testing.T) {
	for in, want := range map[string]string{
		"(team ->> '_id'::text)":     "team._id",
		"((team ->> '_id'::text))":   "team._id",
		`("Team" ->> '_id'::text)`:   "Team._id",
		"(team ->> '_id')":           "team._id",
		"lower(name)":                "lower(name)",
		"site_id":                    "site_id",
	} {
		if got := indexColumnName(in); got != want {
			t.Errorf("indexColumnName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestIndexStatementPath(t *testing.T) {
	want := `CREATE INDEX CONCURRENTLY "assets_team__id_idx" ON "assets" (("team" ->> '_id'));`
	if got := IndexStatement("assets", []string{"team._id"}); got != want {
		t.Errorf("got %s", got)
	}
}
```

- [ ] **Step 3: Run the tests to verify they fail**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run 'TestScopeExpr|TestIndexColumnName|TestIndexStatementPath|TestCatalog' -v`
Expected: FAIL, "undefined: scopeExpr" (compile) first.

- [ ] **Step 4: Add expr.go**

```go
// internal/connector/postgres/expr.go
package postgres

import (
	"regexp"
	"strings"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
)

// scopeExpr renders a scope name as a SQL expression with the given
// qualifier prefix ("t." or ""): "col" for a plain column, "col"->>'key'
// for a path. It is the one place the connector turns a scope name into
// SQL, so snapshot, parent lookup and push agree.
func scopeExpr(prefix, name string) string {
	base, key, isPath := config.SplitScope(name)
	if !isPath {
		return prefix + pq.QuoteIdentifier(name)
	}
	return prefix + pq.QuoteIdentifier(base) + "->>" + pq.QuoteLiteral(key)
}

// indexExpr renders a scope name as it appears in CREATE INDEX: a bare
// column, or a parenthesized expression for a path.
func indexExpr(name string) string {
	base, key, isPath := config.SplitScope(name)
	if !isPath {
		return pq.QuoteIdentifier(name)
	}
	return "(" + pq.QuoteIdentifier(base) + " ->> " + pq.QuoteLiteral(key) + ")"
}

// pathIndex matches the expression pg_get_indexdef renders for a
// (col ->> 'key') index column, with or without the ::text cast and with
// any number of wrapping parentheses.
var pathIndex = regexp.MustCompile(`^\(*("[^"]+"|[A-Za-z_][A-Za-z0-9_]*) ->> '([^']+)'(?:::text)?\)*$`)

// indexColumnName turns one index column definition into the name the
// config uses: a plain column stays as is, a jsonb path expression becomes
// "col.key", and any other expression is returned verbatim so it never
// matches a configured scope.
func indexColumnName(def string) string {
	m := pathIndex.FindStringSubmatch(strings.TrimSpace(def))
	if m == nil {
		return def
	}
	return strings.Trim(m[1], `"`) + "." + m[2]
}
```

- [ ] **Step 5: Use the expression form in the catalog**

In `internal/connector/postgres/catalog.go`, replace the index query in `loadTable` with:

```go
	// Indexes, as ordered column lists. An expression position is rendered
	// by pg_get_indexdef and recognized when it is a jsonb path; any other
	// expression keeps its SQL text and matches nothing.
	rows, err = c.db.QueryContext(ctx, `
	    SELECT ARRAY(SELECT CASE WHEN k.attnum = 0 THEN pg_get_indexdef(i.indexrelid, k.ord::int, true)
	                             ELSE a.attname END
	                 FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ord)
	                 LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum ORDER BY k.ord)
	    FROM pg_index i WHERE i.indrelid = $1 AND i.indisvalid`, oid)
	if err != nil {
		return info, false, err
	}
	for rows.Next() {
		var cols []string
		if err := rows.Scan(pq.Array(&cols)); err != nil {
			rows.Close()
			return info, false, err
		}
		for j := range cols {
			cols[j] = indexColumnName(cols[j])
		}
		info.Indexes = append(info.Indexes, cols)
	}
	rows.Close()
```

Replace `IndexStatement` with:

```go
// IndexStatement renders CREATE INDEX in Postgres syntax, CONCURRENTLY so
// it can be pasted against a live database. A path scope becomes an
// expression column.
func IndexStatement(table string, cols []string) string {
	exprs := make([]string, len(cols))
	for i, col := range cols {
		exprs[i] = indexExpr(col)
	}
	name := table + "_" + strings.ReplaceAll(strings.Join(cols, "_"), ".", "_") + "_idx"
	return fmt.Sprintf("CREATE INDEX CONCURRENTLY %s ON %s (%s);", pq.QuoteIdentifier(name), pq.QuoteIdentifier(table), strings.Join(exprs, ", "))
}
```

- [ ] **Step 6: Check the base column and its type in layer 2**

In `internal/config/catalog.go` `ValidateCatalog`, replace the scope existence loop with:

```go
		for _, col := range t.ScopeColumns() {
			base, _, isPath := SplitScope(col)
			if !exists(base) {
				if isPath {
					v.addf("%s.scopes.%s: column %q does not exist", p, col, base)
				} else {
					v.addf("%s.scopes.%s: column does not exist", p, col)
				}
				continue
			}
			if isPath && known && info.Columns[base].Kind != KindJSON {
				v.addf("%s.scopes.%s: column %q is %s, not json or jsonb; a path needs a json column", p, col, base, info.Columns[base].Type)
			}
		}
```

Replace `allExist` with:

```go
func allExist(info TableInfo, cols []string) bool {
	for _, c := range cols {
		if _, ok := info.Columns[ScopeBase(c)]; !ok {
			return false
		}
	}
	return true
}
```

- [ ] **Step 7: Run the tests**

Run: `go test ./internal/config/ && SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run 'TestScopeExpr|TestIndexColumnName|TestIndexStatementPath|TestCatalog' -v`
Expected: PASS. If `TestCatalogAgainstPostgres` reports the expression index as not recognized, print `as.Indexes` and widen `pathIndex` to the exact text `pg_get_indexdef` produced; the three forms in `TestIndexColumnName` must keep passing.

- [ ] **Step 8: Commit**

```bash
git add internal/config/catalog.go internal/connector/postgres/expr.go internal/connector/postgres/expr_test.go internal/connector/postgres/catalog.go internal/connector/postgres/catalog_test.go internal/connector/postgres/testdata/
git commit -m "Catalog: validate path scopes against json columns and recognize expression indexes"
```

---

### Task 4: Reader filters on path scopes

**Files:**
- Modify: `internal/connector/postgres/read.go` (`Snapshot` scope predicates, `ParentScope` select list)
- Modify: `internal/connector/postgres/read_test.go`

**Interfaces:**
- Consumes: `scopeExpr`.
- Produces: no new names; `Snapshot` and `ParentScope` accept path names in `scopeCols`.

- [ ] **Step 1: Write the failing test**

Append to `internal/connector/postgres/read_test.go`:

```go
func TestSnapshotAndParentScopeByPath(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()
	rows, _, more, err := r.Snapshot(ctx, "assets", []string{"team._id"}, []string{"t1"}, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if keysOf(rows) != "1,2" || more {
		t.Fatalf("t1 assets = %s more=%v", keysOf(rows), more)
	}
	team, ok := rows[0].Values["team"].(map[string]any)
	if !ok || team["_id"] != "t1" {
		t.Errorf("team delivered whole and decoded, got %T %v", rows[0].Values["team"], rows[0].Values["team"])
	}
	ps, found, err := r.ParentScope("assets", "3")
	if err != nil || !found || ps["team._id"] != "t2" {
		t.Errorf("ParentScope(3) = %v %v %v", ps, found, err)
	}
	for _, k := range []string{"4", "5", "999"} {
		if _, found, err := r.ParentScope("assets", k); found || err != nil {
			t.Errorf("ParentScope(%s) should be absent: %v %v", k, found, err)
		}
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run TestSnapshotAndParentScopeByPath -v`
Expected: FAIL with a Postgres error about column `team._id` not existing.

- [ ] **Step 3: Render scopes through scopeExpr**

In `Snapshot`, replace the two `where = append(...)` lines:

```go
			where = append(where, fmt.Sprintf("%s = $%d", scopeExpr("p.", c), len(args)))
```
and
```go
			where = append(where, fmt.Sprintf("%s = $%d", scopeExpr("t.", c), len(args)))
```

In `ParentScope`, replace the query construction line:

```go
	exprs := make([]string, len(cols))
	for i, c := range cols {
		exprs[i] = scopeExpr("", c)
	}
	q := "SELECT " + strings.Join(exprs, ", ") + " FROM " + r.qualified(table) + " WHERE " + strings.Join(where, " AND ")
```

The scan loop is unchanged: a path expression returns text, and a missing key returns NULL, which the existing `dest[i] == nil` branch turns into "not deliverable".

- [ ] **Step 4: Run the reader tests**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run 'TestSnapshot|TestFetch|TestParentScope|TestVersion' -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/connector/postgres/read.go internal/connector/postgres/read_test.go
git commit -m "Postgres reader: filter snapshots and parent lookups on path scopes"
```

---

### Task 5: Push checks scope through paths

**Files:**
- Modify: `internal/engine/push.go:172-176` (update check), `insertScope`, `rowInScope`
- Modify: `internal/connector/postgres/push_test.go` (`pushCfg`, new test)

**Interfaces:**
- Consumes: `(Table) UsesScopeColumn`, `scope.RowFrom`.

- [ ] **Step 1: Write the failing test**

In `pushCfg` add the table:

```
    "assets": { "scopes": { "team._id": true } },
```

Append to `push_test.go`:

```go
func TestPushScopeByPath(t *testing.T) {
	h := newHarness(t)
	t1, _ := scope.Parse([]string{"team._id:t1"})
	t2, _ := scope.Parse([]string{"team._id:t2"})
	defer h.exec(`DELETE FROM assets WHERE id IN (300, 301)`)

	res := h.push(t1, engine.Mutation{Table: "assets", Op: "insert", Key: map[string]any{"id": 300},
		Set: map[string]any{"id": 300, "team": map[string]any{"_id": "t1", "name": "Team One"}, "name": "Pump"}})
	if res.Status != engine.Applied {
		t.Fatalf("insert in scope = %+v", res)
	}
	res = h.push(t1, engine.Mutation{Table: "assets", Op: "insert", Key: map[string]any{"id": 301},
		Set: map[string]any{"id": 301, "team": map[string]any{"_id": "t2"}, "name": "Pump"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("insert for another team = %+v", res)
	}
	res = h.push(t1, engine.Mutation{Table: "assets", Op: "insert", Key: map[string]any{"id": 301},
		Set: map[string]any{"id": 301, "team": map[string]any{"name": "no id"}, "name": "Pump"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("insert without the key = %+v", res)
	}
	_, base := h.row("assets", "300")
	res = h.push(t1, engine.Mutation{Table: "assets", Op: "update", Key: map[string]any{"id": 300}, Base: str(base),
		Set: map[string]any{"team": map[string]any{"_id": "t2"}}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("changing the scope column = %+v", res)
	}
	res = h.push(t2, engine.Mutation{Table: "assets", Op: "update", Key: map[string]any{"id": 300}, Base: str(base),
		Set: map[string]any{"name": "X"}, Prev: map[string]any{"name": "Pump"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope || res.Current != nil {
		t.Errorf("cross-team update = %+v", res)
	}
	res = h.push(t1, engine.Mutation{Table: "assets", Op: "update", Key: map[string]any{"id": 300}, Base: str(base),
		Set: map[string]any{"name": "Pump 2"}, Prev: map[string]any{"name": "Pump"}})
	if res.Status != engine.Applied {
		t.Errorf("in-scope update = %+v", res)
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run TestPushScopeByPath -v`
Expected: FAIL at "insert in scope" (the current `insertScope` looks for a column named `team._id`).

- [ ] **Step 3: Change the three checks**

In `one`, replace the update-branch scope loop:

```go
		for col := range m.Set {
			if t.UsesScopeColumn(col) {
				return reject(res, ReasonScope, fmt.Sprintf("scope column %q cannot be changed by a client", col))
			}
		}
```

Replace the tail of `insertScope` (after the scopeFk branch):

```go
	sr := scope.RowFrom(t, values)
	for _, col := range t.ScopeColumns() {
		v, ok := sr[col]
		if !ok {
			return fmt.Errorf("scope column %q is required on insert", col)
		}
		if v != set[col] {
			return fmt.Errorf("%s=%v is outside the token's scope", col, v)
		}
	}
	return nil
```

Replace the tail of `rowInScope`:

```go
	return scope.Matches(t, set, scope.RowFrom(t, map[string]any(row.Values))), nil
```

- [ ] **Step 4: Run the push tests**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run TestPush -v`
Expected: PASS, including the pre-existing `TestPushScopeEnforcement`.

- [ ] **Step 5: Commit**

```bash
git add internal/engine/push.go internal/connector/postgres/push_test.go
git commit -m "Push: scope checks read path scopes from the submitted and current rows"
```

---

### Task 6: Journal epoch

**Files:**
- Modify: `internal/journal/journal.go` (Store interface)
- Modify: `internal/journal/sqlite.go` (schema, open, two methods)
- Modify: `internal/journal/sqlite_test.go`

**Interfaces:**
- Produces: `Store.Epoch(ctx) (string, error)`, `Store.RotateEpoch(ctx) (string, error)`; epochs are 8 lowercase hex characters.

- [ ] **Step 1: Write the failing test**

Append to `internal/journal/sqlite_test.go`:

```go
func TestEpochIsStableAndRotates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	ctx := context.Background()
	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	e1, err := s.Epoch(ctx)
	if err != nil || len(e1) != 8 {
		t.Fatalf("epoch = %q %v", e1, err)
	}
	s.Close()
	s, _ = OpenSQLite(path)
	defer s.Close()
	if e2, _ := s.Epoch(ctx); e2 != e1 {
		t.Errorf("epoch changed across reopen: %s then %s", e1, e2)
	}
	s.Append(ctx, []Entry{e("employees", "1", Insert, site7, "h:a")}, Position{Connector: "pg", Pos: "0/1"})
	e3, err := s.RotateEpoch(ctx)
	if err != nil || e3 == e1 || len(e3) != 8 {
		t.Fatalf("rotate = %q %v", e3, err)
	}
	if got, _ := s.Epoch(ctx); got != e3 {
		t.Errorf("epoch after rotate = %s, want %s", got, e3)
	}
	if h, _ := s.Head(ctx); h != 1 {
		t.Errorf("rotation must keep entries; head = %d", h)
	}
	other, _ := OpenSQLite(filepath.Join(t.TempDir(), "other.db"))
	defer other.Close()
	if e4, _ := other.Epoch(ctx); e4 == e3 {
		t.Error("two journals should not share an epoch")
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/journal/ -run TestEpochIsStableAndRotates -v`
Expected: FAIL, "s.Epoch undefined".

- [ ] **Step 3: Add the interface methods**

In `internal/journal/journal.go`, add to `Store` before `Close`:

```go
	// Epoch returns the journal's epoch: a short random string fixed when
	// the store is created and changed only by RotateEpoch. Cursors carry
	// it, so a cursor from a different epoch is recognized as unusable.
	Epoch(ctx context.Context) (string, error)

	// RotateEpoch replaces the epoch and returns the new value. Every
	// cursor issued under the old epoch becomes too old; entries are kept.
	// The feed rotates when it cannot resume exactly where it left off.
	RotateEpoch(ctx context.Context) (string, error)
```

- [ ] **Step 4: Implement on SQLite**

In `sqlite.go` add to the `schema` constant:

```sql
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
```

In `OpenSQLite`, after the schema exec:

```go
	if _, err := db.Exec(`INSERT OR IGNORE INTO meta (key, value) VALUES ('epoch', ?)`, newEpoch()); err != nil {
		db.Close()
		return nil, fmt.Errorf("journal epoch: %w", err)
	}
```

Add the methods and helper:

```go
// Epoch implements Store.
func (s *SQLite) Epoch(ctx context.Context) (string, error) {
	var e string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = 'epoch'`).Scan(&e)
	return e, err
}

// RotateEpoch implements Store.
func (s *SQLite) RotateEpoch(ctx context.Context) (string, error) {
	e := newEpoch()
	_, err := s.db.ExecContext(ctx, `UPDATE meta SET value = ? WHERE key = 'epoch'`, e)
	return e, err
}

// newEpoch returns 8 random hex characters: unique enough that two
// journals, or two rotations, never collide in practice.
func newEpoch() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("journal: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}
```

Add imports `crypto/rand` and `encoding/hex`.

- [ ] **Step 5: Run the journal tests**

Run: `go test ./internal/journal/`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/journal/journal.go internal/journal/sqlite.go internal/journal/sqlite_test.go
git commit -m "Journal: epoch fixed at creation, rotatable, kept in a meta table"
```

---

### Task 7: Cursors carry the epoch

**Files:**
- Modify: `internal/engine/pull.go` (cursor codec, `Check`, `Pull`, `CheckCursor`; remove `SeqOf`)
- Modify: `internal/api/server.go:138-151` (push cursor handling)
- Modify: `internal/connector/postgres/e2e_test.go` (cursor assertions, a new test)
- Modify: `docs/protocol/pull.md` (Cursors table), `docs/protocol/push.md` (cursor rule)

**Interfaces:**
- Produces: `(*Puller) CheckCursor(ctx, cursor string) (seq uint64, err error)` replacing `SeqOf` and the old `CheckCursor`. Returns `ErrBadCursor` for a malformed cursor, `journal.ErrCursorTooOld` for a foreign epoch or a sequence below retention, `0, nil` for an empty or bootstrap cursor.
- Cursor shapes: `c:<epoch>:<n>` and `b:<epoch>:<P>:<i>:<k>`.

- [ ] **Step 1: Write the failing tests**

In `e2e_test.go`, `TestE2EBootstrapThenIncremental`: replace

```go
	if cursor != "c:0" {
```
with
```go
	if !strings.HasPrefix(cursor, "c:") || !strings.HasSuffix(cursor, ":0") {
```
and replace
```go
	if body["cursor"] != "c:3" || body["more"] != false {
```
with
```go
	if c, _ := body["cursor"].(string); !strings.HasSuffix(c, ":3") || body["more"] != false {
```

In `TestE2EPushRoundTrip` replace every `"cursor": "c:0"` with `"cursor": ""`. Add `"strings"` to the imports. Append:

```go
func TestE2ECursorFromAnotherEpochIs409(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	_, body := e.do("GET", "/v1/sync/pull?limit=100", tok, nil)
	cursor := body["cursor"].(string)
	if _, err := e.store.RotateEpoch(context.Background()); err != nil {
		t.Fatal(err)
	}
	if code, body := e.do("GET", "/v1/sync/check?cursor="+cursor, tok, nil); code != 409 || body["error"] != "cursor-too-old" {
		t.Errorf("check with old epoch: %d %v", code, body)
	}
	if code, _ := e.do("GET", "/v1/sync/pull?cursor="+cursor, tok, nil); code != 409 {
		t.Errorf("pull with old epoch: %d", code)
	}
	code, body := e.do("POST", "/v1/sync/push", tok, map[string]any{"cursor": cursor, "mutations": []any{}})
	if code != 409 || body["error"] != "cursor-too-old" {
		t.Errorf("push with old epoch: %d %v", code, body)
	}
	if code, _ := e.do("GET", "/v1/sync/pull?cursor=", tok, nil); code != 200 {
		t.Errorf("bootstrap after rotation: %d", code)
	}
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run 'TestE2E' -v`
Expected: `TestE2EBootstrapThenIncremental` fails on the `:0` suffix; the new test fails with 200 where 409 is expected.

- [ ] **Step 3: Rewrite the cursor codec**

In `internal/engine/pull.go` replace the codec section (everything from `// ---- cursor codec ----` to the end of the file) with:

```go
// ---- cursor codec ----

func encodeSteady(epoch string, seq uint64) string {
	return cursorSteady + epoch + ":" + strconv.FormatUint(seq, 10)
}

func parseSteady(c string) (epoch string, seq uint64, err error) {
	if !strings.HasPrefix(c, cursorSteady) {
		return "", 0, ErrBadCursor
	}
	epoch, n, ok := strings.Cut(c[len(cursorSteady):], ":")
	if !ok || epoch == "" {
		return "", 0, ErrBadCursor
	}
	seq, err = strconv.ParseUint(n, 10, 64)
	if err != nil {
		return "", 0, ErrBadCursor
	}
	return epoch, seq, nil
}

func encodeBootstrap(epoch string, pin uint64, idx int, lastKey string) string {
	return fmt.Sprintf("%s%s:%d:%d:%s", cursorBootstrap, epoch, pin, idx, base64.RawURLEncoding.EncodeToString([]byte(lastKey)))
}

func parseBootstrap(c string) (epoch string, pin uint64, idx int, lastKey string, err error) {
	parts := strings.SplitN(c[len(cursorBootstrap):], ":", 4)
	if len(parts) != 4 || parts[0] == "" {
		return "", 0, 0, "", ErrBadCursor
	}
	epoch = parts[0]
	if pin, err = strconv.ParseUint(parts[1], 10, 64); err != nil {
		return "", 0, 0, "", ErrBadCursor
	}
	if idx, err = strconv.Atoi(parts[2]); err != nil || idx < 0 {
		return "", 0, 0, "", ErrBadCursor
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[3])
	if err != nil {
		return "", 0, 0, "", ErrBadCursor
	}
	return epoch, pin, idx, string(b), nil
}

// epochOf extracts the epoch from either cursor shape.
func epochOf(c string) (string, error) {
	switch {
	case strings.HasPrefix(c, cursorSteady):
		e, _, err := parseSteady(c)
		return e, err
	case strings.HasPrefix(c, cursorBootstrap):
		e, _, _, _, err := parseBootstrap(c)
		return e, err
	}
	return "", ErrBadCursor
}

// checkEpoch rejects a cursor issued under another epoch: the journal was
// replaced or the feed could not resume exactly, and the client must
// bootstrap.
func (p *Puller) checkEpoch(ctx context.Context, cursor string) error {
	got, err := epochOf(cursor)
	if err != nil {
		return err
	}
	want, err := p.journal.Epoch(ctx)
	if err != nil {
		return err
	}
	if got != want {
		return journal.ErrCursorTooOld
	}
	return nil
}

// CheckCursor validates a cursor for push: it returns the journal position
// the client has reached, 0 for an empty or bootstrap cursor. A malformed
// cursor is ErrBadCursor; one from another epoch or below retention is
// journal.ErrCursorTooOld.
func (p *Puller) CheckCursor(ctx context.Context, cursor string) (uint64, error) {
	if cursor == "" {
		return 0, nil
	}
	if err := p.checkEpoch(ctx, cursor); err != nil {
		return 0, err
	}
	if strings.HasPrefix(cursor, cursorBootstrap) {
		return 0, nil
	}
	_, seq, err := parseSteady(cursor)
	if err != nil {
		return 0, err
	}
	oldest, err := p.journal.Oldest(ctx)
	if err != nil {
		return 0, err
	}
	if oldest > 0 && seq+1 < oldest {
		return 0, journal.ErrCursorTooOld
	}
	return seq, nil
}
```

- [ ] **Step 4: Thread the epoch through Check and Pull**

Replace `Check`:

```go
// Check reports whether the journal holds anything after the cursor for
// the scope set. An empty or bootstrap-in-progress cursor always has
// changes; a cursor from another epoch is too old.
func (p *Puller) Check(ctx context.Context, set scope.Set, cursor string) (bool, string, error) {
	if cursor == "" {
		return true, cursor, nil
	}
	if err := p.checkEpoch(ctx, cursor); err != nil {
		return false, "", err
	}
	if strings.HasPrefix(cursor, cursorBootstrap) {
		return true, cursor, nil
	}
	epoch, seq, err := parseSteady(cursor)
	if err != nil {
		return false, "", err
	}
	head, err := p.journal.Head(ctx)
	if err != nil {
		return false, "", err
	}
	if head <= seq {
		return false, encodeSteady(epoch, head), nil
	}
	changes, _, _, err := p.journal.After(ctx, seq, journal.ScopeKeysFor(p.cfg, set), 1)
	if err != nil {
		return false, "", err
	}
	return len(changes) > 0, encodeSteady(epoch, head), nil
}
```

Replace the body of `Pull`'s switch:

```go
	switch {
	case cursor == "":
		epoch, err := p.journal.Epoch(ctx)
		if err != nil {
			return nil, err
		}
		head, err := p.journal.Head(ctx)
		if err != nil {
			return nil, err
		}
		return p.bootstrap(ctx, set, epoch, head, 0, "", limit)
	case strings.HasPrefix(cursor, cursorBootstrap):
		if err := p.checkEpoch(ctx, cursor); err != nil {
			return nil, err
		}
		epoch, pin, idx, lastKey, err := parseBootstrap(cursor)
		if err != nil {
			return nil, err
		}
		return p.bootstrap(ctx, set, epoch, pin, idx, lastKey, limit)
	default:
		if err := p.checkEpoch(ctx, cursor); err != nil {
			return nil, err
		}
		epoch, seq, err := parseSteady(cursor)
		if err != nil {
			return nil, err
		}
		return p.incremental(ctx, set, epoch, seq, limit)
	}
```

Change `bootstrap`'s signature to `(ctx context.Context, set scope.Set, epoch string, pin uint64, idx int, lastKey string, limit int)` and its three cursor lines to `encodeBootstrap(epoch, pin, idx, last)`, `encodeBootstrap(epoch, pin, idx, "")`, and `res.Cursor = encodeSteady(epoch, pin)`. Change `incremental` to `(ctx, set, epoch string, seq uint64, limit int)` and its cursor line to `Cursor: encodeSteady(epoch, next)`.

Update the comment block at the top of the file to the new shapes:

```go
//	c:<epoch>:<seq>                      steady state
//	b:<epoch>:<P>:<table index>:<lastKey> bootstrap in progress
```

- [ ] **Step 5: Use CheckCursor in the API**

In `internal/api/server.go` `push`, replace the block from `// A client whose cursor fell off retention` through the `s.pusher.Push(...)` call with:

```go
	// A client whose cursor fell off retention, or whose cursor belongs to
	// another epoch, must bootstrap before pushing: it cannot know what it
	// missed.
	seq, err := s.puller.CheckCursor(r.Context(), req.Cursor)
	switch {
	case errors.Is(err, journal.ErrCursorTooOld):
		fail(w, http.StatusConflict, "cursor-too-old", "cursor predates the journal's retention window or epoch; bootstrap before pushing")
		return
	case err != nil:
		s.engineError(w, err)
		return
	}
	client := c.Subject
	if dev := r.Header.Get("X-Since-Client"); dev != "" {
		client += "/" + dev
	}
	results := s.pusher.Push(r.Context(), client, c.Scope, seq, req.Mutations)
```

- [ ] **Step 6: Build and run every test**

Run: `go build ./... && go vet ./... && SINCE_TEST_PG=localhost:54329 go test ./... -count=1`
Expected: PASS. `grep -rn "SeqOf" internal cmd` must print nothing.

- [ ] **Step 7: Update the protocol docs**

In `docs/protocol/pull.md`, replace the Cursors table rows with:

```
| `c:<e>:<n>` | Steady state: the client has everything up to journal position *n* of journal epoch *e*. |
| `b:<e>:<P>:<i>:<k>` | Bootstrap in progress under epoch *e*, pinned at journal position *P*, resuming table *i* after key *k*. |
```

After the table add the paragraph:

```
The epoch identifies the journal's lifetime. It changes when the journal file is replaced or when the server's change feed could not resume exactly where it left off, and every cursor issued before the change answers `409 cursor-too-old`. The client reacts the same way as to retention: pull with no cursor and bootstrap.
```

In the Errors table change the `cursor-too-old` row's "When" to: `The cursor predates the journal's retention window, or carries an epoch the journal no longer has. Pull with no cursor to bootstrap.`

In `docs/protocol/push.md`, find the sentence describing the 409 on a stale cursor and extend it with: "A cursor from another journal epoch is answered the same way; see pull.md for what an epoch is."

- [ ] **Step 8: Commit**

```bash
git add internal/engine/pull.go internal/api/server.go internal/connector/postgres/e2e_test.go docs/protocol/pull.md docs/protocol/push.md
git commit -m "Cursors carry the journal epoch; a foreign epoch is 409 cursor-too-old"
```

---

### Task 8: The `feed` config section

**Files:**
- Modify: `internal/config/config.go` (`Config`, new `Feed` type, defaults)
- Modify: `internal/config/load.go:157-160` (`rootKeys`, new `feedKeys`), `checkShape`
- Modify: `internal/config/validate.go` (validate identifiers)
- Modify: `internal/config/schema.json` (root property)
- Create: `internal/config/feed_test.go`
- Modify: `cmd/since/main.go` (`checkConfig` summary line)

**Interfaces:**
- Produces: `config.Feed{Publication, Slot string}`, `Config.Feed`, constants `DefaultPublication = "since_pub"`, `DefaultSlot = "since"`.

- [ ] **Step 1: Write the failing test**

```go
// internal/config/feed_test.go
package config

import (
	"strings"
	"testing"
)

const feedBase = `{
  "auth": { "issuer": "https://a.example.com", "jwks": "https://a.example.com/jwks.json" },
  "tables": { "employees": { "scopes": { "tenant_id": true } } }%s
}`

func TestFeedDefaultsAndValidation(t *testing.T) {
	cfg, err := Parse([]byte(strings.Replace(feedBase, "%s", "", 1)), Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Feed.Publication != "since_pub" || cfg.Feed.Slot != "since" {
		t.Errorf("defaults = %+v", cfg.Feed)
	}
	cfg, err = Parse([]byte(strings.Replace(feedBase, "%s", `, "feed": { "publication": "my_pub", "slot": "since_prod" }`, 1)), Resolver{})
	if err != nil || cfg.Feed.Publication != "my_pub" || cfg.Feed.Slot != "since_prod" {
		t.Errorf("explicit = %+v %v", cfg.Feed, err)
	}
	for _, c := range []struct{ feed, want string }{
		{`, "feed": { "slot": "Since-Prod" }`, `feed.slot: "Since-Prod" is not a Postgres identifier; use lowercase letters, digits and underscores`},
		{`, "feed": { "publication": "" }`, `feed.publication: "" is not a Postgres identifier`},
		{`, "feed": { "slit": "x" }`, `feed: unknown field "slit" (did you mean "slot"?)`},
	} {
		_, err := Parse([]byte(strings.Replace(feedBase, "%s", c.feed, 1)), Resolver{})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: want %q, got %v", c.feed, c.want, err)
		}
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/config/ -run TestFeedDefaultsAndValidation -v`
Expected: FAIL, "cfg.Feed undefined".

- [ ] **Step 3: Add the type, defaults, and shape keys**

In `config.go` add to `Config` after `Journal`:

```go
	// Feed names the change-feed objects on the source database.
	Feed Feed `json:"feed"`
```

Add the type and constants:

```go
// Feed names the change-feed objects the connector subscribes to. Both are
// Postgres identifiers; MongoDB ignores them.
type Feed struct {
	// Publication is the publication the feed reads. Default "since_pub".
	// It must include every configured table and publish insert, update
	// and delete.
	Publication string `json:"publication,omitempty"`
	// Slot is the logical replication slot Since owns. Default "since".
	// Since creates it on first start and resumes from it afterwards.
	Slot string `json:"slot,omitempty"`
}

// Defaults for the feed section.
const (
	DefaultPublication = "since_pub"
	DefaultSlot        = "since"
)
```

In `applyDefaults` add:

```go
	if c.Feed.Publication == "" {
		c.Feed.Publication = DefaultPublication
	}
	if c.Feed.Slot == "" {
		c.Feed.Slot = DefaultSlot
	}
```

Note: an explicit `""` is replaced by the default before validation, so the `feed.publication: ""` case in the test must instead be caught in `checkShape`. Add to `load.go`: append `"feed"` to `rootKeys`, add `feedKeys = []string{"publication", "slot"}`, and in `checkShape` after the journal block:

```go
	if f, ok := root["feed"].(map[string]any); ok {
		v.unknownFields("feed", f, feedKeys)
		for _, k := range feedKeys {
			if s, present := f[k].(string); present && s == "" {
				v.addf("feed.%s: %q is not a Postgres identifier; use lowercase letters, digits and underscores", k, s)
			}
		}
	}
```

In `validate.go` `Validate`, after the journal checks, add:

```go
	for _, f := range []struct{ name, val string }{{"publication", c.Feed.Publication}, {"slot", c.Feed.Slot}} {
		if !pgIdentifier.MatchString(f.val) {
			v.addf("feed.%s: %q is not a Postgres identifier; use lowercase letters, digits and underscores", f.name, f.val)
		}
	}
```

Add `"regexp"` to the file's imports.

with, at package level:

```go
// pgIdentifier is the unquoted-identifier form Since accepts for the slot
// and publication: what psql shows without quotes, 63 bytes at most.
var pgIdentifier = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)
```

In `schema.json` add the root property:

```json
    "feed": {
      "description": "Change-feed objects on the source database. Postgres only.",
      "type": "object",
      "additionalProperties": false,
      "properties": {
        "publication": { "type": "string", "pattern": "^[a-z_][a-z0-9_]{0,62}$", "description": "Publication to read. Default since_pub." },
        "slot": { "type": "string", "pattern": "^[a-z_][a-z0-9_]{0,62}$", "description": "Replication slot Since owns. Default since." }
      }
    },
```

- [ ] **Step 4: Print it in check-config**

In `cmd/since/main.go` `checkConfig`, after the journal line add:

```go
	fmt.Printf("  feed: publication %s, slot %s\n", cfg.Feed.Publication, cfg.Feed.Slot)
```

- [ ] **Step 5: Run the config tests and build**

Run: `go test ./internal/config/ && go build ./...`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/config/ cmd/since/main.go
git commit -m "Config: feed section names the publication and slot"
```

---

### Task 9: ChangeFeed checks replica identity and publication membership

**Files:**
- Modify: `internal/connector/postgres/catalog.go` (`Open`, `ChangeFeed`)
- Modify: `internal/connector/postgres/catalog_test.go`

**Interfaces:**
- Consumes: `cfg.Feed.Publication`.
- Produces: `ChangeFeed` errors naming the fix: `ALTER TABLE "t" REPLICA IDENTITY FULL;`, `ALTER PUBLICATION p ADD TABLE "t";`, `CREATE PUBLICATION p FOR TABLE ...;`.

- [ ] **Step 1: Write the failing tests**

Append to `catalog_test.go`:

```go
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
	if err == nil || !strings.Contains(err.Error(), `CREATE PUBLICATION nope FOR TABLE "assets", "employees", "shift_types", "training_records"`) {
		t.Errorf("missing publication: %v", err)
	}
	cat.Publication = "since_pub"

	// A table without REPLICA IDENTITY FULL names the ALTER statement.
	if _, err := cat.db.Exec(`ALTER TABLE shift_types REPLICA IDENTITY DEFAULT`); err != nil {
		t.Fatal(err)
	}
	defer cat.db.Exec(`ALTER TABLE shift_types REPLICA IDENTITY FULL`)
	err = cat.ChangeFeed()
	if err == nil || !strings.Contains(err.Error(), `ALTER TABLE "shift_types" REPLICA IDENTITY FULL;`) {
		t.Errorf("replica identity: %v", err)
	}
}
```

The compose role `since_rw` does not own the tables, so the ALTER above needs ownership. Add to the end of `testdata/schema.sql`:

```sql
ALTER TABLE shift_types OWNER TO since_rw;
```

and run `make dev-down && make dev-up` once more.

- [ ] **Step 2: Run the test to verify it fails**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run TestChangeFeedChecksPublicationAndIdentity -v`
Expected: FAIL at "missing publication" (the current code reports a different message) and at "replica identity".

- [ ] **Step 3: Set the publication from config**

In `Open`, after constructing `c`:

```go
	c.Publication = cfg.Feed.Publication
```

Update the `Publication` field comment: "Publication is the logical-replication publication the feed reads, from the config's feed section."

- [ ] **Step 4: Rewrite the publication and identity checks**

Replace everything in `ChangeFeed` from `var pubs []string` to the end of the function with:

```go
	names := make([]string, 0, len(c.tables))
	for name := range c.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = pq.QuoteIdentifier(n)
	}

	var pubInsert, pubUpdate, pubDelete bool
	err := c.db.QueryRow(`SELECT pubinsert, pubupdate, pubdelete FROM pg_publication WHERE pubname = $1`, c.Publication).
		Scan(&pubInsert, &pubUpdate, &pubDelete)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return fmt.Errorf("publication %q does not exist; run CREATE PUBLICATION %s FOR TABLE %s", c.Publication, c.Publication, strings.Join(quoted, ", "))
	case err != nil:
		return redact(err)
	case !pubInsert || !pubUpdate || !pubDelete:
		return fmt.Errorf("publication %q must publish insert, update and delete; run ALTER PUBLICATION %s SET (publish = 'insert, update, delete')", c.Publication, c.Publication)
	}

	var missing []string
	for _, name := range names {
		var in bool
		if err := c.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname = $1 AND schemaname = $2 AND tablename = $3)`,
			c.Publication, c.schema, name).Scan(&in); err != nil {
			return redact(err)
		}
		if !in {
			missing = append(missing, pq.QuoteIdentifier(name))
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("publication %q does not include %s; run ALTER PUBLICATION %s ADD TABLE %s", c.Publication, strings.Join(missing, ", "), c.Publication, strings.Join(missing, ", "))
	}

	var notFull []string
	for _, name := range names {
		var ident string
		if err := c.db.QueryRow(`SELECT c.relreplident FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2`,
			c.schema, name).Scan(&ident); err != nil {
			return redact(err)
		}
		if ident != "f" {
			notFull = append(notFull, fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL;", pq.QuoteIdentifier(name)))
		}
	}
	if len(notFull) > 0 {
		return fmt.Errorf("deletes and scope changes can only be stamped from the old row, which needs REPLICA IDENTITY FULL; run %s", strings.Join(notFull, " "))
	}
	return nil
```

Add `"sort"` to the imports. Remove the now-unused `pubs` logic.

- [ ] **Step 5: Run the catalog tests**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run 'TestCatalog|TestChangeFeed' -v`
Expected: PASS. `TestChangeFeedRequiresReplicationRole` still sees the ALTER ROLE error first because the role check precedes the publication check.

- [ ] **Step 6: Commit**

```bash
git add internal/connector/postgres/catalog.go internal/connector/postgres/catalog_test.go internal/connector/postgres/testdata/schema.sql
git commit -m "Postgres catalog: the feed needs REPLICA IDENTITY FULL and a publication that includes every table"
```

---

### Task 10: Replication dependencies and WAL text decoding

**Files:**
- Modify: `go.mod`, `go.sum`
- Create: `internal/connector/postgres/feed_decode.go`
- Create: `internal/connector/postgres/feed_decode_test.go`

**Interfaces:**
- Produces: `decodeText(text []byte, col config.Column) any`, `tupleValues(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData, info config.TableInfo) (values map[string]any, toasted bool)`.

- [ ] **Step 1: Add the modules**

Run:

```bash
go get github.com/jackc/pglogrepl@latest github.com/jackc/pgx/v5@latest
```

Do not run `go mod tidy` yet: with no import in the tree it would drop both modules again. Run it in Step 5, after `feed_decode.go` imports pglogrepl; `go.mod` then lists pglogrepl as a direct requirement and pgx as indirect until Task 12 imports pgconn.

- [ ] **Step 2: Write the failing tests**

```go
// internal/connector/postgres/feed_decode_test.go
package postgres

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// Postgres's text output format is exactly what pgoutput sends, so
// selecting every column as ::text reproduces the feed's input. The feed
// must hash it to the same version the reader computes.
func TestDecodeTextMatchesReader(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()
	for _, table := range []string{"assets", "employees", "training_records"} {
		info := r.tables[table]
		cols := r.Columns(table)
		sel := make([]string, len(cols))
		for i, c := range cols {
			sel[i] = pq.QuoteIdentifier(c) + "::text"
		}
		rows, err := r.db.Query("SELECT " + strings.Join(sel, ", ") + " FROM " + r.qualified(table) + " ORDER BY 1")
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			dest := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range dest {
				ptrs[i] = &dest[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			vals := map[string]any{}
			for i, c := range cols {
				if dest[i].Valid {
					vals[c] = decodeText([]byte(dest[i].String), info.Columns[c])
				} else {
					vals[c] = nil
				}
			}
			keyParts := make([]string, len(info.PrimaryKey))
			for i, pk := range info.PrimaryKey {
				keyParts[i] = asText(vals[pk])
			}
			key := strings.Join(keyParts, "\x1f")
			fetched, err := r.Fetch(ctx, table, []string{key})
			if err != nil || len(fetched) != 1 {
				t.Fatalf("%s %s: fetch %v %v", table, key, fetched, err)
			}
			if got := version.Of(vals); got != fetched[0].Version {
				t.Errorf("%s %s: feed %s, reader %s\nfeed=%v\nreader=%v", table, key, got, fetched[0].Version, vals, fetched[0].Values)
			}
			n++
		}
		if n == 0 {
			t.Errorf("%s: no rows", table)
		}
	}
}

func TestTupleValues(t *testing.T) {
	info := config.TableInfo{Columns: map[string]config.Column{
		"id": {Kind: config.KindNumber, Type: "integer"}, "name": {Kind: config.KindString, Type: "text"},
		"team": {Kind: config.KindJSON, Type: "jsonb"}, "flag": {Kind: config.KindBool, Type: "boolean"},
	}, PrimaryKey: []string{"id"}}
	rel := &pglogrepl.RelationMessage{Columns: []*pglogrepl.RelationMessageColumn{{Name: "id"}, {Name: "name"}, {Name: "team"}, {Name: "flag"}}}
	tuple := &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
		{DataType: 't', Data: []byte("7")}, {DataType: 'u'}, {DataType: 't', Data: []byte(`{"_id":"t1"}`)}, {DataType: 'n'},
	}}
	vals, toasted := tupleValues(rel, tuple, info)
	if !toasted {
		t.Error("an unchanged TOAST column must be reported")
	}
	if _, present := vals["name"]; present {
		t.Error("a TOASTed column has no value")
	}
	if vals["flag"] != nil || asText(vals["id"]) != "7" || vals["team"].(map[string]any)["_id"] != "t1" {
		t.Errorf("vals = %v", vals)
	}
}
```

- [ ] **Step 3: Run the tests to verify they fail**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run 'TestDecodeTextMatchesReader|TestTupleValues' -v`
Expected: FAIL, "undefined: decodeText".

- [ ] **Step 4: Implement the decoder**

```go
// internal/connector/postgres/feed_decode.go
package postgres

import (
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/config"
)

// decodeText converts one pgoutput text value into the Go value the
// reader's normalize produces for the same column, so a row hashes to the
// same version whether it was read from the database or from the WAL.
// The reader's test suite pins this equality for every column type in the
// test schema.
func decodeText(text []byte, col config.Column) any {
	s := string(text)
	switch {
	case col.Type == "boolean":
		return s == "t"
	case col.Type == "bytea":
		if b, err := hex.DecodeString(strings.TrimPrefix(s, `\x`)); err == nil {
			return b
		}
		return []byte(s)
	case col.Type == "json" || col.Type == "jsonb":
		var j any
		if err := json.Unmarshal(text, &j); err == nil {
			return j
		}
		return s
	case col.Kind == config.KindNumber:
		return json.Number(s)
	case col.Type == "date":
		if d, err := time.Parse("2006-01-02", s); err == nil {
			return d
		}
		return s
	case col.Kind == config.KindTime:
		return parsePgTime(s)
	}
	return s
}

// pgTimeLayouts are the forms Postgres prints timestamp and timestamptz
// in, with and without fractional seconds and with the three zone
// spellings it uses. A value with no zone is UTC, as lib/pq reads it.
var pgTimeLayouts = []string{
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
}

func parsePgTime(s string) any {
	for _, layout := range pgTimeLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t
		}
	}
	return s
}

// tupleValues decodes a tuple into values by column name, using the
// relation message for names and the catalog for types. toasted is true
// when any column was an unchanged TOAST value, which pgoutput does not
// send: the map then lacks that column and cannot be hashed.
func tupleValues(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData, info config.TableInfo) (map[string]any, bool) {
	values := make(map[string]any, len(tuple.Columns))
	toasted := false
	for i, c := range tuple.Columns {
		if i >= len(rel.Columns) {
			break
		}
		name := rel.Columns[i].Name
		switch c.DataType {
		case 'n':
			values[name] = nil
		case 'u':
			toasted = true
		case 't':
			values[name] = decodeText(c.Data, info.Columns[name])
		case 'b':
			values[name] = c.Data
		}
	}
	return values, toasted
}
```

- [ ] **Step 5: Run the tests**

Run: `go mod tidy && SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run 'TestDecodeTextMatchesReader|TestTupleValues' -v`
Expected: PASS. If a column type mismatches, the failure prints both value maps; adjust `decodeText` for that type (never `normalize`) until the hashes agree, and keep the test's table list intact.

- [ ] **Step 6: Commit**

```bash
git add go.mod go.sum internal/connector/postgres/feed_decode.go internal/connector/postgres/feed_decode_test.go
git commit -m "Postgres feed: decode pgoutput text to the reader's value kinds; add pglogrepl"
```

---

### Task 11: The message-to-entry mapper

**Files:**
- Create: `internal/connector/postgres/feed_map.go`
- Create: `internal/connector/postgres/feed_map_test.go`

**Interfaces:**
- Consumes: `tupleValues`, `scope.RowFrom`, `scope.Value`, `scope.Stamp`, `scope.StampVia`, `version.Of`, `connector.JoinKey`.
- Produces:
  - `type feedSource interface { ParentScope(table, key string) (map[string]string, bool, error); Invalidate(table, key string); Fetch(ctx context.Context, table string, keys []string) ([]connector.Row, error) }` (satisfied by `*Reader`).
  - `type action int` with `actNone`, `actCommit`, `actAdvance`, `actRotate`.
  - `newMapper(cfg *config.Config, schema string, tables map[string]config.TableInfo, src feedSource, log *slog.Logger) *mapper`.
  - `(*mapper) handle(ctx context.Context, msg pglogrepl.Message) (entries []journal.Entry, pos pglogrepl.LSN, act action, err error)`.
  - `(*mapper) keepalive(serverWALEnd pglogrepl.LSN) (pos pglogrepl.LSN, act action)`.

- [ ] **Step 1: Write the failing tests**

```go
// internal/connector/postgres/feed_map_test.go
package postgres

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/version"
)

type fakeSource struct {
	parents     map[string]map[string]string
	invalidated []string
	fetched     map[string]connector.Row
	fetches     int
}

func (f *fakeSource) ParentScope(table, key string) (map[string]string, bool, error) {
	p, ok := f.parents[table+"/"+key]
	return p, ok, nil
}
func (f *fakeSource) Invalidate(table, key string) { f.invalidated = append(f.invalidated, table+"/"+key) }
func (f *fakeSource) Fetch(_ context.Context, table string, keys []string) ([]connector.Row, error) {
	f.fetches++
	var out []connector.Row
	for _, k := range keys {
		if r, ok := f.fetched[table+"/"+k]; ok {
			out = append(out, r)
		}
	}
	return out, nil
}

const mapCfg = `{
  "auth": { "issuer": "https://a.example.com", "jwks": "https://a.example.com/jwks.json" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"] },
    "training_records": { "scopeFk": { "employee_id": "employees" } },
    "assets": { "scopes": { "team._id": true } },
    "pairs": { "scopes": { "tenant_id": true } }
  }
}`

var mapTables = map[string]config.TableInfo{
	"employees": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{
		"id": {Kind: config.KindNumber, Type: "bigint"}, "tenant_id": {Kind: config.KindNumber, Type: "integer"},
		"site_id": {Kind: config.KindNumber, Type: "integer"}, "first_name": {Kind: config.KindString, Type: "text"},
		"password_hash": {Kind: config.KindString, Type: "text"}, "notes": {Kind: config.KindString, Type: "text"}}},
	"training_records": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{
		"id": {Kind: config.KindString, Type: "uuid"}, "employee_id": {Kind: config.KindNumber, Type: "bigint"},
		"course": {Kind: config.KindString, Type: "text"}}},
	"assets": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{
		"id": {Kind: config.KindNumber, Type: "integer"}, "team": {Kind: config.KindJSON, Type: "jsonb"},
		"name": {Kind: config.KindString, Type: "text"}}},
	// Declared key order (b, a) differs from column order (a, b).
	"pairs": {PrimaryKey: []string{"b", "a"}, Columns: map[string]config.Column{
		"a": {Kind: config.KindString, Type: "text"}, "b": {Kind: config.KindString, Type: "text"},
		"tenant_id": {Kind: config.KindNumber, Type: "integer"}}},
}

func rel(id uint32, table string, cols ...string) *pglogrepl.RelationMessage {
	m := &pglogrepl.RelationMessage{RelationID: id, Namespace: "public", RelationName: table, ReplicaIdentity: 'f'}
	for _, c := range cols {
		m.Columns = append(m.Columns, &pglogrepl.RelationMessageColumn{Name: c})
	}
	return m
}

// tuple builds text-format tuple data; "\x00NULL" marks a NULL and
// "\x00TOAST" an unchanged TOAST column.
func tuple(vals ...string) *pglogrepl.TupleData {
	td := &pglogrepl.TupleData{}
	for _, v := range vals {
		switch v {
		case "\x00NULL":
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: 'n'})
		case "\x00TOAST":
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: 'u'})
		default:
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: 't', Data: []byte(v)})
		}
	}
	return td
}

type mapHarness struct {
	t   *testing.T
	m   *mapper
	src *fakeSource
}

func newMapHarness(t *testing.T) *mapHarness {
	t.Helper()
	cfg := testConfig(t, mapCfg)
	src := &fakeSource{parents: map[string]map[string]string{}, fetched: map[string]connector.Row{}}
	m := newMapper(cfg, "public", mapTables, src, nil)
	h := &mapHarness{t: t, m: m, src: src}
	for _, r := range []*pglogrepl.RelationMessage{
		rel(1, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash", "notes"),
		rel(2, "training_records", "id", "employee_id", "course"),
		rel(3, "assets", "id", "team", "name"),
		rel(4, "pairs", "a", "b", "tenant_id"),
		rel(5, "audit_log", "at", "who"),
	} {
		h.feed(r)
	}
	return h
}

func (h *mapHarness) feed(msg pglogrepl.Message) ([]journal.Entry, pglogrepl.LSN, action) {
	h.t.Helper()
	entries, pos, act, err := h.m.handle(context.Background(), msg)
	if err != nil {
		h.t.Fatal(err)
	}
	return entries, pos, act
}

// tx wraps messages in Begin and Commit and returns the commit result.
func (h *mapHarness) tx(msgs ...pglogrepl.Message) ([]journal.Entry, pglogrepl.LSN, action) {
	h.t.Helper()
	h.feed(&pglogrepl.BeginMessage{FinalLSN: 100})
	for _, m := range msgs {
		if _, _, act := h.feed(m); act != actNone {
			h.t.Fatalf("non-commit message produced action %v", act)
		}
	}
	return h.feed(&pglogrepl.CommitMessage{CommitLSN: 100, TransactionEndLSN: 108})
}

func TestMapInsertStampsAndHashes(t *testing.T) {
	h := newMapHarness(t)
	entries, pos, act := h.tx(&pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple("1", "42", "7", "Ana", "secret", "\x00NULL")})
	if act != actCommit || pos != 108 || len(entries) != 1 {
		t.Fatalf("act=%v pos=%v entries=%v", act, pos, entries)
	}
	e := entries[0]
	want := version.Of(map[string]any{"id": decodeText([]byte("1"), mapTables["employees"].Columns["id"]),
		"tenant_id": decodeText([]byte("42"), mapTables["employees"].Columns["tenant_id"]),
		"site_id": decodeText([]byte("7"), mapTables["employees"].Columns["site_id"]), "first_name": "Ana", "notes": nil})
	if e.Table != "employees" || e.Key != "1" || e.Op != journal.Insert || strings.Join(e.Scopes, ",") != "site_id:7,tenant_id:42" || e.Version != want {
		t.Errorf("entry = %+v (want version %s without the excluded column)", e, want)
	}
}

func TestMapPathScopeAndNullScope(t *testing.T) {
	h := newMapHarness(t)
	entries, _, _ := h.tx(
		&pglogrepl.InsertMessage{RelationID: 3, Tuple: tuple("1", `{"_id":"t1","name":"x"}`, "Drill")},
		&pglogrepl.InsertMessage{RelationID: 3, Tuple: tuple("2", `{"name":"no id"}`, "Saw")},
		&pglogrepl.InsertMessage{RelationID: 3, Tuple: tuple("3", "\x00NULL", "Lift")},
		&pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple("9", "42", "\x00NULL", "N", "s", "n")},
	)
	if len(entries) != 1 || entries[0].Key != "1" || entries[0].Scopes[0] != "team._id:t1" {
		t.Errorf("entries = %+v", entries)
	}
}

func TestMapUpdateScopeMove(t *testing.T) {
	h := newMapHarness(t)
	old := tuple("1", "42", "7", "Ana", "s", "n")
	moved := tuple("1", "42", "8", "Ana", "s", "n")
	entries, _, _ := h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O', OldTuple: old, NewTuple: moved})
	if len(entries) != 2 || entries[0].Op != journal.Delete || strings.Join(entries[0].Scopes, ",") != "site_id:7,tenant_id:42" ||
		entries[1].Op != journal.Update || strings.Join(entries[1].Scopes, ",") != "site_id:8,tenant_id:42" || entries[0].Key != "1" {
		t.Errorf("scope move = %+v", entries)
	}
	// Same scope: one update. The parent cache is invalidated either way.
	entries, _, _ = h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O', OldTuple: moved, NewTuple: tuple("1", "42", "8", "Anna", "s", "n")})
	if len(entries) != 1 || entries[0].Op != journal.Update {
		t.Errorf("plain update = %+v", entries)
	}
	if len(h.src.invalidated) != 2 || h.src.invalidated[0] != "employees/1" {
		t.Errorf("invalidated = %v", h.src.invalidated)
	}
	// Moved to a NULL scope: only the delete.
	entries, _, _ = h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O', OldTuple: moved, NewTuple: tuple("1", "42", "\x00NULL", "Ana", "s", "n")})
	if len(entries) != 1 || entries[0].Op != journal.Delete {
		t.Errorf("move to null = %+v", entries)
	}
}

func TestMapDeleteNeedsOldTuple(t *testing.T) {
	h := newMapHarness(t)
	entries, _, _ := h.tx(&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("2", "42", "7", "Ben", "s", "n")})
	if len(entries) != 1 || entries[0].Op != journal.Delete || entries[0].Version != "" || entries[0].Key != "2" || len(entries[0].Scopes) != 2 {
		t.Errorf("delete = %+v", entries)
	}
	entries, _, act := h.tx(&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'K', OldTuple: tuple("2", "\x00NULL", "\x00NULL", "\x00NULL", "\x00NULL", "\x00NULL")})
	if len(entries) != 0 || act != actCommit {
		t.Errorf("key-only delete must be skipped, not fail: %+v %v", entries, act)
	}
}

func TestMapScopeFkChild(t *testing.T) {
	h := newMapHarness(t)
	h.src.parents["employees/3"] = map[string]string{"tenant_id": "42", "site_id": "8"}
	entries, _, _ := h.tx(
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple("u1", "3", "MSHA")},
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple("u2", "404", "MSHA")},
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple("u3", "\x00NULL", "MSHA")},
	)
	if len(entries) != 1 || entries[0].Key != "u1" || strings.Join(entries[0].Scopes, ",") != "site_id:8,tenant_id:42" {
		t.Errorf("child entries = %+v", entries)
	}
}

func TestMapToastFallsBackToFetch(t *testing.T) {
	h := newMapHarness(t)
	h.src.fetched["employees/1"] = connector.Row{Table: "employees", Key: "1", Version: "h:fetched"}
	entries, _, _ := h.tx(&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("1", "42", "7", "Ana", "s", "\x00TOAST")})
	if len(entries) != 1 || entries[0].Version != "h:fetched" || h.src.fetches != 1 {
		t.Errorf("toast = %+v fetches=%d", entries, h.src.fetches)
	}
	entries, _, _ = h.tx(&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("5", "42", "7", "Eve", "s", "\x00TOAST")})
	if len(entries) != 1 || entries[0].Version != "" {
		t.Errorf("toast on a row that vanished = %+v", entries)
	}
}

func TestMapCompositeKeyOrder(t *testing.T) {
	h := newMapHarness(t)
	entries, _, _ := h.tx(&pglogrepl.InsertMessage{RelationID: 4, Tuple: tuple("A", "B", "42")})
	if len(entries) != 1 || entries[0].Key != "B\x1fA" {
		t.Errorf("composite key = %q", entries[0].Key)
	}
}

func TestMapUnconfiguredAndEmptyTransactions(t *testing.T) {
	h := newMapHarness(t)
	entries, pos, act := h.tx(&pglogrepl.InsertMessage{RelationID: 5, Tuple: tuple("now", "me")})
	if act != actCommit || pos != 108 || len(entries) != 0 {
		t.Errorf("unconfigured table: entries=%v pos=%v act=%v", entries, pos, act)
	}
	other := rel(6, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash", "notes")
	other.Namespace = "other"
	h.feed(other)
	entries, _, _ = h.tx(&pglogrepl.InsertMessage{RelationID: 6, Tuple: tuple("1", "42", "7", "Ana", "s", "n")})
	if len(entries) != 0 {
		t.Errorf("another schema's table must be ignored: %v", entries)
	}
}

func TestMapKeepalive(t *testing.T) {
	h := newMapHarness(t)
	if pos, act := h.m.keepalive(500); act != actAdvance || pos != 500 {
		t.Errorf("idle keepalive = %v %v", pos, act)
	}
	h.feed(&pglogrepl.BeginMessage{FinalLSN: 600})
	if _, act := h.m.keepalive(590); act != actNone {
		t.Error("a keepalive inside a transaction must not advance")
	}
}

func TestMapTruncateRotates(t *testing.T) {
	h := newMapHarness(t)
	h.feed(&pglogrepl.BeginMessage{FinalLSN: 100})
	_, _, act := h.feed(&pglogrepl.TruncateMessage{RelationIDs: []uint32{5}})
	if act != actNone {
		t.Error("truncating an unconfigured table is nothing")
	}
	_, _, act = h.feed(&pglogrepl.TruncateMessage{RelationIDs: []uint32{3}})
	if act != actRotate {
		t.Error("truncating a configured table rotates")
	}
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./internal/connector/postgres/ -run 'TestMap' -v`
Expected: FAIL, "undefined: newMapper".

- [ ] **Step 3: Implement the mapper**

```go
// internal/connector/postgres/feed_map.go
package postgres

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// feedSource is what the mapper needs from the reader: the parent lookup
// for scopeFk children, cache invalidation when a parent changes, and a
// fetch for rows whose WAL tuple is incomplete. *Reader satisfies it.
type feedSource interface {
	ParentScope(table, key string) (map[string]string, bool, error)
	Invalidate(table, key string)
	Fetch(ctx context.Context, table string, keys []string) ([]connector.Row, error)
}

// action tells the session what to do after a message.
type action int

const (
	actNone    action = iota
	actCommit         // append the returned entries with pos, then acknowledge pos
	actAdvance        // nothing changed; persist and acknowledge pos
	actRotate         // a configured table was truncated; rotate the epoch
)

// mapper turns pgoutput messages into journal entries. It keeps the
// relation cache and the entries of the transaction in progress and talks
// to no socket, so it is tested with messages built by hand.
type mapper struct {
	cfg     *config.Config
	schema  string
	tables  map[string]config.TableInfo
	src     feedSource
	log     *slog.Logger
	rels    map[uint32]*pglogrepl.RelationMessage
	parents map[string]bool // tables some scopeFk table points at
	pending []journal.Entry
	inTx    bool
	warned  map[string]bool
}

func newMapper(cfg *config.Config, schema string, tables map[string]config.TableInfo, src feedSource, log *slog.Logger) *mapper {
	if log == nil {
		log = slog.Default()
	}
	m := &mapper{cfg: cfg, schema: schema, tables: tables, src: src, log: log,
		rels: map[uint32]*pglogrepl.RelationMessage{}, parents: map[string]bool{}, warned: map[string]bool{}}
	for _, t := range cfg.Tables {
		if _, parent, ok := t.Fk(); ok {
			m.parents[parent] = true
		}
	}
	return m
}

// resolver adapts the source to scope.Resolver.
type resolver struct{ src feedSource }

func (r resolver) ParentScope(table, key string) (scope.Row, bool, error) {
	ps, ok, err := r.src.ParentScope(table, key)
	return scope.Row(ps), ok, err
}

// handle consumes one message. On a commit it returns the transaction's
// entries and the LSN to persist and acknowledge: the end of the
// transaction, so a restart never replays it.
func (m *mapper) handle(ctx context.Context, msg pglogrepl.Message) ([]journal.Entry, pglogrepl.LSN, action, error) {
	switch x := msg.(type) {
	case *pglogrepl.RelationMessage:
		m.rels[x.RelationID] = x
	case *pglogrepl.BeginMessage:
		m.pending, m.inTx = nil, true
	case *pglogrepl.CommitMessage:
		entries := m.pending
		m.pending, m.inTx = nil, false
		return entries, x.TransactionEndLSN, actCommit, nil
	case *pglogrepl.InsertMessage:
		return nil, 0, actNone, m.change(ctx, x.RelationID, journal.Insert, nil, x.Tuple)
	case *pglogrepl.UpdateMessage:
		var old *pglogrepl.TupleData
		if x.OldTupleType == 'O' {
			old = x.OldTuple
		}
		return nil, 0, actNone, m.change(ctx, x.RelationID, journal.Update, old, x.NewTuple)
	case *pglogrepl.DeleteMessage:
		if x.OldTupleType != 'O' {
			if r, ok := m.rels[x.RelationID]; ok && m.configured(r) && !m.warned[r.RelationName] {
				m.warned[r.RelationName] = true
				m.log.Error("delete carries only the key; set REPLICA IDENTITY FULL so deletes can be stamped", "table", r.RelationName)
			}
			return nil, 0, actNone, nil
		}
		return nil, 0, actNone, m.change(ctx, x.RelationID, journal.Delete, x.OldTuple, nil)
	case *pglogrepl.TruncateMessage:
		for _, id := range x.RelationIDs {
			if r, ok := m.rels[id]; ok && m.configured(r) {
				m.log.Warn("configured table truncated; every client will bootstrap", "table", r.RelationName)
				return nil, 0, actRotate, nil
			}
		}
	}
	return nil, 0, actNone, nil
}

// keepalive is called for a primary keepalive. Outside a transaction the
// server's WAL end is safe to persist and acknowledge: every transaction
// that touched the publication before it has already been delivered.
func (m *mapper) keepalive(serverWALEnd pglogrepl.LSN) (pglogrepl.LSN, action) {
	if m.inTx {
		return 0, actNone
	}
	return serverWALEnd, actAdvance
}

func (m *mapper) configured(r *pglogrepl.RelationMessage) bool {
	if r.Namespace != m.schema {
		return false
	}
	_, ok := m.cfg.Tables[r.RelationName]
	return ok
}

// change builds the entries for one row change and appends them to the
// transaction. old is the pre-image (REPLICA IDENTITY FULL), nil when the
// message carries none; new is nil for a delete.
func (m *mapper) change(ctx context.Context, relID uint32, op journal.Op, old, new *pglogrepl.TupleData) error {
	r, ok := m.rels[relID]
	if !ok {
		return fmt.Errorf("feed: change for unknown relation %d", relID)
	}
	if !m.configured(r) {
		return nil
	}
	table := r.RelationName
	t := m.cfg.Tables[table]
	info := m.tables[table]

	var oldKey string
	var oldScopes []string
	oldOK := false
	if old != nil {
		vals, _ := tupleValues(r, old, info)
		oldKey = keyOf(info, vals)
		oldScopes, oldOK = m.stamp(t, vals)
	}

	if op == journal.Delete {
		if m.parents[table] {
			m.src.Invalidate(table, oldKey)
		}
		if oldOK {
			m.pending = append(m.pending, journal.Entry{Table: table, Key: oldKey, Op: journal.Delete, Scopes: oldScopes})
		}
		return nil
	}

	vals, toasted := tupleValues(r, new, info)
	key := keyOf(info, vals)
	if m.parents[table] {
		m.src.Invalidate(table, key)
		if oldKey != "" && oldKey != key {
			m.src.Invalidate(table, oldKey)
		}
	}
	scopes, ok := m.stamp(t, vals)
	if oldOK && (!ok || oldKey != key || !sameStrings(oldScopes, scopes)) {
		m.pending = append(m.pending, journal.Entry{Table: table, Key: oldKey, Op: journal.Delete, Scopes: oldScopes})
	}
	if !ok {
		return nil
	}
	ver, err := m.version(ctx, t, table, key, vals, toasted)
	if err != nil {
		return err
	}
	m.pending = append(m.pending, journal.Entry{Table: table, Key: key, Op: op, Scopes: scopes, Version: ver})
	return nil
}

// stamp returns the scopes to record for a row, through the parent for a
// scopeFk table.
func (m *mapper) stamp(t config.Table, vals map[string]any) ([]string, bool) {
	if fkCol, _, isFk := t.Fk(); isFk {
		row := scope.Row{}
		if v, ok := scope.Value(vals, fkCol); ok {
			row[fkCol] = v
		}
		stamped, ok, err := scope.StampVia(m.cfg, t, row, resolver{m.src})
		if err != nil {
			m.log.Error("parent lookup failed; change not journaled", "err", err)
			return nil, false
		}
		return stamped, ok
	}
	return scope.Stamp(t, scope.RowFrom(t, vals))
}

// version hashes the synced columns of the WAL tuple. When pgoutput left
// a TOAST column out, the row is fetched once instead; a row that is
// already gone has no version.
func (m *mapper) version(ctx context.Context, t config.Table, table, key string, vals map[string]any, toasted bool) (string, error) {
	if toasted {
		rows, err := m.src.Fetch(ctx, table, []string{key})
		if err != nil {
			return "", err
		}
		if len(rows) == 1 {
			return rows[0].Version, nil
		}
		return "", nil
	}
	synced := make(version.Row, len(vals))
	for name, v := range vals {
		if !t.Excluded(name) {
			synced[name] = v
		}
	}
	return version.Of(synced), nil
}

// keyOf joins the primary key in the catalog's declared order, as text,
// the same way the reader renders keys.
func keyOf(info config.TableInfo, vals map[string]any) string {
	parts := make([]string, len(info.PrimaryKey))
	for i, col := range info.PrimaryKey {
		parts[i] = asText(vals[col])
	}
	return connector.JoinKey(parts)
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
```

- [ ] **Step 4: Run the mapper tests**

Run: `go test ./internal/connector/postgres/ -run 'TestMap' -v`
Expected: PASS without a database (the tests never set `SINCE_TEST_PG`).

- [ ] **Step 5: Commit**

```bash
git add internal/connector/postgres/feed_map.go internal/connector/postgres/feed_map_test.go
git commit -m "Postgres feed: map pgoutput messages to journal entries"
```

---

### Task 12: The replication session

**Files:**
- Create: `internal/connector/postgres/feed.go`
- Create: `internal/connector/postgres/feed_test.go`

**Interfaces:**
- Consumes: `newMapper`, `mapper.handle`, `mapper.keepalive`, `journal.Store` (`Append`, `Position`, `RotateEpoch`), `DSN`.
- Produces: `NewFeed(cat *Catalog, cfg *config.Config, db *config.Database, reader *Reader, store journal.Store, log *slog.Logger) *Feed`, `(*Feed) Run(ctx context.Context) error`, fields `MinBackoff`, `MaxBackoff`, `StatusInterval time.Duration`, const `connectorName = "postgres"`.
- Behavior: right after `START_REPLICATION` succeeds the start LSN is persisted with an empty append, so `store.Position` is the signal that the feed is live.

- [ ] **Step 1: Write the failing tests**

```go
// internal/connector/postgres/feed_test.go
package postgres

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/journal"
)

// feedRun owns one feed goroutine against a unique slot that is dropped
// when the test ends.
type feedRun struct {
	t      *testing.T
	cat    *Catalog
	cfg    *config.Config
	dbc    *config.Database
	reader *Reader
	slot   string
	cancel context.CancelFunc
	done   chan error
}

func newFeedRun(t *testing.T) *feedRun {
	t.Helper()
	slot := fmt.Sprintf("since_test_%d", rand.Int63())
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q },`, slot), 1)
	cfg := testConfig(t, src)
	dbc := testDB(t)
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	f := &feedRun{t: t, cat: cat, cfg: cfg, dbc: dbc, reader: NewReader(cat, cfg), slot: slot}
	t.Cleanup(func() {
		f.stop()
		for i := 0; i < 20; i++ {
			if _, err := cat.db.Exec(`SELECT pg_drop_replication_slot($1)`, slot); err == nil || strings.Contains(err.Error(), "does not exist") {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Logf("slot %s was not dropped", slot)
	})
	return f
}

func (f *feedRun) start(store journal.Store) {
	f.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	f.done = make(chan error, 1)
	feed := NewFeed(f.cat, f.cfg, f.dbc, f.reader, store, nil)
	feed.StatusInterval = time.Second
	go func() { f.done <- feed.Run(ctx) }()
	// Live when the start position is persisted.
	f.waitFor(func() bool { _, ok, _ := store.Position(ctx, connectorName); return ok })
}

func (f *feedRun) stop() {
	if f.cancel == nil {
		return
	}
	f.cancel()
	select {
	case err := <-f.done:
		if err != nil {
			f.t.Errorf("feed returned %v", err)
		}
	case <-time.After(10 * time.Second):
		f.t.Error("feed did not stop")
	}
	f.cancel = nil
}

func (f *feedRun) waitFor(cond func() bool) {
	f.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	f.t.Fatal("condition not met in time")
}

func (f *feedRun) waitHead(store journal.Store, n uint64) {
	f.t.Helper()
	f.waitFor(func() bool { h, _ := store.Head(context.Background()); return h >= n })
}

func (f *feedRun) exec(q string, args ...any) {
	f.t.Helper()
	if _, err := f.cat.db.Exec(q, args...); err != nil {
		f.t.Fatalf("%s: %v", q, err)
	}
}

func openStore(t *testing.T) *journal.SQLite {
	t.Helper()
	s, err := journal.OpenSQLite(filepath.Join(t.TempDir(), "j.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestFeedDeliversChanges(t *testing.T) {
	f := newFeedRun(t)
	store := openStore(t)
	f.start(store)
	ctx := context.Background()
	defer f.exec(`DELETE FROM assets WHERE id = 900`)

	f.exec(`INSERT INTO assets (id, team, name) VALUES (900, '{"_id":"t1"}', 'Pump')`)
	f.waitHead(store, 1)
	rows, _ := f.reader.Fetch(ctx, "assets", []string{"900"})
	entries, _ := store.Since(ctx, "assets", "900", 0)
	if len(entries) != 1 || entries[0].Op != journal.Insert || entries[0].Scopes[0] != "team._id:t1" || entries[0].Version != rows[0].Version {
		t.Fatalf("insert entry = %+v (reader version %s)", entries, rows[0].Version)
	}

	f.exec(`UPDATE assets SET name = 'Pump 2' WHERE id = 900`)
	f.exec(`UPDATE employees SET title = title WHERE id = 1`)
	f.exec(`DELETE FROM assets WHERE id = 900`)
	f.waitHead(store, 4)
	entries, _ = store.Since(ctx, "assets", "900", 0)
	ops := []string{}
	for _, e := range entries {
		ops = append(ops, string(e.Op))
	}
	if strings.Join(ops, ",") != "insert,update,delete" || entries[2].Version != "" {
		t.Errorf("asset entries = %+v", entries)
	}
	emp, _ := store.Since(ctx, "employees", "1", 0)
	if len(emp) != 1 || strings.Join(emp[0].Scopes, ",") != "site_id:7,tenant_id:42" {
		t.Errorf("employee entry = %+v", emp)
	}
	pos, ok, _ := store.Position(ctx, connectorName)
	if !ok || !strings.Contains(pos.Pos, "/") || pos.Seq != 4 {
		t.Errorf("position = %+v", pos)
	}
}

func TestFeedScopeMove(t *testing.T) {
	f := newFeedRun(t)
	store := openStore(t)
	f.start(store)
	ctx := context.Background()
	f.exec(`UPDATE employees SET site_id = 8 WHERE id = 1`)
	defer f.exec(`UPDATE employees SET site_id = 7 WHERE id = 1`)
	f.waitHead(store, 2)
	entries, _ := store.Since(ctx, "employees", "1", 0)
	if len(entries) != 2 || entries[0].Op != journal.Delete || strings.Join(entries[0].Scopes, ",") != "site_id:7,tenant_id:42" ||
		entries[1].Op != journal.Update || strings.Join(entries[1].Scopes, ",") != "site_id:8,tenant_id:42" {
		t.Errorf("scope move = %+v", entries)
	}
}

func TestFeedResumesAfterRestart(t *testing.T) {
	f := newFeedRun(t)
	store := openStore(t)
	ctx := context.Background()
	defer f.exec(`DELETE FROM assets WHERE id IN (901, 902)`)

	f.start(store)
	f.exec(`INSERT INTO assets (id, team, name) VALUES (901, '{"_id":"t1"}', 'A')`)
	f.waitHead(store, 1)
	epoch, _ := store.Epoch(ctx)
	f.stop()

	f.exec(`INSERT INTO assets (id, team, name) VALUES (902, '{"_id":"t1"}', 'B')`)
	f.exec(`UPDATE assets SET name = 'A2' WHERE id = 901`)
	f.start(store)
	f.waitHead(store, 3)
	time.Sleep(500 * time.Millisecond) // give a duplicate time to show up
	if h, _ := store.Head(ctx); h != 3 {
		t.Errorf("head = %d, want exactly 3 (no replay)", h)
	}
	a, _ := store.Since(ctx, "assets", "901", 0)
	b, _ := store.Since(ctx, "assets", "902", 0)
	if len(a) != 2 || a[0].Op != journal.Insert || a[1].Op != journal.Update || len(b) != 1 {
		t.Errorf("after restart: 901=%+v 902=%+v", a, b)
	}
	if e, _ := store.Epoch(ctx); e != epoch {
		t.Error("an exact resume must not rotate the epoch")
	}
}

func TestFeedFreshJournalRotatesEpoch(t *testing.T) {
	f := newFeedRun(t)
	first := openStore(t)
	f.start(first)
	f.stop()

	second := openStore(t)
	before, _ := second.Epoch(context.Background())
	f.start(second)
	after, _ := second.Epoch(context.Background())
	if before == after {
		t.Error("a new journal on an existing slot must rotate the epoch")
	}
}

func TestFeedDroppedSlotRotatesEpoch(t *testing.T) {
	f := newFeedRun(t)
	store := openStore(t)
	ctx := context.Background()
	f.start(store)
	f.stop()
	f.waitFor(func() bool { _, err := f.cat.db.Exec(`SELECT pg_drop_replication_slot($1)`, f.slot); return err == nil })
	before, _ := store.Epoch(ctx)
	f.start(store)
	if after, _ := store.Epoch(ctx); after == before {
		t.Error("a recreated slot must rotate the epoch")
	}
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run 'TestFeed' -v`
Expected: FAIL, "undefined: NewFeed".

- [ ] **Step 3: Implement the session**

```go
// internal/connector/postgres/feed.go
package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/journal"
)

// connectorName keys the feed's position in the journal.
const connectorName = "postgres"

// Feed consumes logical replication into the journal. It owns one
// replication slot, appends each transaction's entries together with the
// LSN reached, and acknowledges that LSN to Postgres only after the
// journal has committed it, so a restart resumes exactly.
type Feed struct {
	cat    *Catalog
	cfg    *config.Config
	db     *config.Database
	reader *Reader
	store  journal.Store
	log    *slog.Logger
	// MinBackoff and MaxBackoff bound the reconnect delay. Defaults 1s, 30s.
	MinBackoff, MaxBackoff time.Duration
	// StatusInterval is how often a standby status is sent unprompted.
	// Default 10s.
	StatusInterval time.Duration
}

// NewFeed builds a Feed over an open catalog and reader.
func NewFeed(cat *Catalog, cfg *config.Config, db *config.Database, reader *Reader, store journal.Store, log *slog.Logger) *Feed {
	if log == nil {
		log = slog.Default()
	}
	return &Feed{cat: cat, cfg: cfg, db: db, reader: reader, store: store, log: log,
		MinBackoff: time.Second, MaxBackoff: 30 * time.Second, StatusInterval: 10 * time.Second}
}

// fatalError wraps a condition the feed must not retry: a journal write
// failure, or a slot or publication problem on the first connection.
type fatalError struct{ err error }

func (e *fatalError) Error() string { return e.err.Error() }
func (e *fatalError) Unwrap() error { return e.err }

// setupError marks slot and publication problems; fatal on the first
// connection, retried afterwards.
type setupError struct{ err error }

func (e *setupError) Error() string { return e.err.Error() }
func (e *setupError) Unwrap() error { return e.err }

// Run streams until ctx ends. It returns nil on cancellation, and an error
// only for conditions that cannot be retried. Connection loss reconnects
// with backoff; the HTTP server keeps serving from the journal meanwhile.
func (f *Feed) Run(ctx context.Context) error {
	first := true
	backoff := f.MinBackoff
	for {
		err := f.session(ctx, first)
		if ctx.Err() != nil {
			return nil
		}
		var fatal *fatalError
		var setup *setupError
		if errors.As(err, &fatal) || (first && errors.As(err, &setup)) {
			return err
		}
		f.log.Error("feed disconnected; reconnecting", "err", redact(err), "in", backoff)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, f.MaxBackoff)
		first = false
	}
}

func (f *Feed) session(ctx context.Context, first bool) error {
	conn, err := pgconn.Connect(ctx, DSN(f.db)+"&replication=database")
	if err != nil {
		return redact(err)
	}
	defer conn.Close(context.Background())

	start, err := f.startPosition(ctx, conn)
	if err != nil {
		return err
	}
	slot, pub := f.cfg.Feed.Slot, f.cfg.Feed.Publication
	err = pglogrepl.StartReplication(ctx, conn, slot, start, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", "publication_names " + pq.QuoteLiteral(pub)},
	})
	if err != nil {
		return &setupError{fmt.Errorf("start replication on slot %q: %w", slot, redact(err))}
	}
	// Persist the start so a fresh journal records where it began and so
	// callers can tell the feed is live.
	if _, err := f.store.Append(ctx, nil, journal.Position{Connector: connectorName, Pos: start.String()}); err != nil {
		return &fatalError{fmt.Errorf("journal: %w", err)}
	}
	f.log.Info("feed streaming", "slot", slot, "publication", pub, "from", start.String())

	m := newMapper(f.cfg, f.cat.schema, f.cat.tables, f.reader, f.log)
	acked := start
	ack := func(reply bool) error {
		return pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
			WALWritePosition: acked, WALFlushPosition: acked, WALApplyPosition: acked, ReplyRequested: reply})
	}
	nextStatus := time.Now().Add(f.StatusInterval)
	for {
		if !time.Now().Before(nextStatus) {
			if err := ack(false); err != nil {
				return err
			}
			nextStatus = time.Now().Add(f.StatusInterval)
		}
		rctx, cancel := context.WithDeadline(ctx, nextStatus)
		raw, err := conn.ReceiveMessage(rctx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) && ctx.Err() == nil {
				continue
			}
			return err
		}
		switch msg := raw.(type) {
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("replication error %s: %s", msg.Code, msg.Message)
		case *pgproto3.CopyData:
			if len(msg.Data) == 0 {
				continue
			}
			switch msg.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				pk, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
				if err != nil {
					return err
				}
				if pos, act := m.keepalive(pk.ServerWALEnd); act == actAdvance && pos > acked {
					if _, err := f.store.Append(ctx, nil, journal.Position{Connector: connectorName, Pos: pos.String()}); err != nil {
						return &fatalError{fmt.Errorf("journal: %w", err)}
					}
					acked = pos
				}
				if pk.ReplyRequested {
					if err := ack(false); err != nil {
						return err
					}
				}
			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
				if err != nil {
					return err
				}
				lm, err := pglogrepl.Parse(xld.WALData)
				if err != nil {
					return fmt.Errorf("pgoutput: %w", err)
				}
				entries, pos, act, err := m.handle(ctx, lm)
				if err != nil {
					return err
				}
				switch act {
				case actCommit:
					if _, err := f.store.Append(ctx, entries, journal.Position{Connector: connectorName, Pos: pos.String()}); err != nil {
						return &fatalError{fmt.Errorf("journal: %w", err)}
					}
					acked = pos
					if err := ack(false); err != nil {
						return err
					}
				case actRotate:
					epoch, err := f.store.RotateEpoch(ctx)
					if err != nil {
						return &fatalError{fmt.Errorf("journal: %w", err)}
					}
					f.log.Warn("journal epoch rotated after truncate", "epoch", epoch)
				}
			}
		}
	}
}

// startPosition decides where to start from the persisted position and
// the slot's state, creating the slot and rotating the epoch as the spec's
// four cases require.
func (f *Feed) startPosition(ctx context.Context, conn *pgconn.PgConn) (pglogrepl.LSN, error) {
	slot := f.cfg.Feed.Slot
	pos, havePos, err := f.store.Position(ctx, connectorName)
	if err != nil {
		return 0, &fatalError{err}
	}
	slotLSN, haveSlot, err := slotState(ctx, conn, slot)
	if err != nil {
		return 0, err
	}
	create := func() (pglogrepl.LSN, error) {
		res, err := pglogrepl.CreateReplicationSlot(ctx, conn, slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{Mode: pglogrepl.LogicalReplication})
		if err != nil {
			return 0, &setupError{fmt.Errorf("create replication slot %q: %w", slot, redact(err))}
		}
		lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint)
		if err != nil {
			return 0, err
		}
		f.log.Info("created replication slot", "slot", slot, "at", res.ConsistentPoint)
		return lsn, nil
	}
	rotate := func(why string) error {
		epoch, err := f.store.RotateEpoch(ctx)
		if err != nil {
			return &fatalError{err}
		}
		f.log.Error("feed cannot resume exactly; journal epoch rotated, every client will bootstrap", "why", why, "epoch", epoch)
		return nil
	}
	switch {
	case !haveSlot && !havePos:
		return create()
	case haveSlot && havePos:
		start, err := pglogrepl.ParseLSN(pos.Pos)
		if err != nil {
			return 0, &fatalError{fmt.Errorf("persisted position %q: %w", pos.Pos, err)}
		}
		if start < slotLSN {
			if err := rotate("the slot advanced past the journal's position"); err != nil {
				return 0, err
			}
			return slotLSN, nil
		}
		return start, nil
	case haveSlot && !havePos:
		if err := rotate("the journal is new but the slot already exists"); err != nil {
			return 0, err
		}
		return slotLSN, nil
	default: // !haveSlot && havePos
		if err := rotate("the replication slot was dropped; changes since " + pos.Pos + " are lost"); err != nil {
			return 0, err
		}
		return create()
	}
}

// slotState reads the slot's confirmed flush LSN over the replication
// connection, which accepts simple queries.
func slotState(ctx context.Context, conn *pgconn.PgConn, slot string) (pglogrepl.LSN, bool, error) {
	results, err := conn.Exec(ctx, "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = "+pq.QuoteLiteral(slot)).ReadAll()
	if err != nil {
		return 0, false, redact(err)
	}
	if len(results) == 0 || len(results[0].Rows) == 0 {
		return 0, false, nil
	}
	lsn, err := pglogrepl.ParseLSN(string(results[0].Rows[0][0]))
	if err != nil {
		return 0, false, err
	}
	return lsn, true, nil
}
```

- [ ] **Step 4: Run the feed tests**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run 'TestFeed' -v -count=1`
Expected: PASS. If `START_REPLICATION` fails with "replication slot is active", the previous test's connection is still closing: the cleanup retries the drop for two seconds, which is enough in practice; otherwise raise the retry count. If `pgconn.Connect` rejects `replication=database`, build the string as a keyword form: `fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=%s replication=database", ...)` with the password quoted per libpq rules (wrap in single quotes, escape `\` and `'`).

- [ ] **Step 5: Run the whole package and vet**

Run: `go vet ./... && SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -count=1`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/connector/postgres/feed.go internal/connector/postgres/feed_test.go
git commit -m "Postgres feed: replication session with slot ownership, exact resume, and epoch rotation"
```

---

### Task 13: Serve runs the feed; end to end over HTTP through the feed

**Files:**
- Modify: `cmd/since/main.go` (`run`)
- Modify: `internal/connector/postgres/e2e_test.go` (`newE2E`, `TestE2EBootstrapThenIncremental`)

**Interfaces:**
- Consumes: `postgres.NewFeed`, `Feed.Run`.

- [ ] **Step 1: Make the e2e harness use the feed**

In `e2e_test.go`, change `newE2E` so the config carries a unique slot and a feed runs for the test's lifetime. Replace the line `cfg := testConfig(t, pushCfg)` with:

```go
	slot := fmt.Sprintf("since_e2e_%d", rand.Int63())
	cfg := testConfig(t, strings.Replace(pushCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q },`, slot), 1))
```

After `store` is opened and before the key generation, add:

```go
	r := NewReader(cat, cfg)
	feedCtx, stopFeed := context.WithCancel(context.Background())
	feed := NewFeed(cat, cfg, dbc, r, store, nil)
	feed.StatusInterval = time.Second
	done := make(chan error, 1)
	go func() { done <- feed.Run(feedCtx) }()
	t.Cleanup(func() {
		stopFeed()
		<-done
		for i := 0; i < 20; i++ {
			if _, err := cat.db.Exec(`SELECT pg_drop_replication_slot($1)`, slot); err == nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	for i := 0; i < 300; i++ {
		if _, ok, _ := store.Position(context.Background(), connectorName); ok {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
```

and delete the later `r := NewReader(cat, cfg)` line. Add imports `fmt` and `math/rand`.

In `TestE2EBootstrapThenIncremental`, replace the `e.store.Append(...)` block with real changes:

```go
	// Two changes at site 7, one at site 8, through the database.
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := e.reader.db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE employees SET title = 'Tech II' WHERE id = 1`)
	defer exec(`UPDATE employees SET title = 'Tech' WHERE id = 1`)
	exec(`UPDATE employees SET title = 'Tech II' WHERE id = 3`)
	defer exec(`UPDATE employees SET title = 'Tech' WHERE id = 3`)
	exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (61, 42, 7, 'Zed')`)
	exec(`DELETE FROM employees WHERE id = 61`)
	for i := 0; i < 300; i++ {
		if h, _ := e.store.Head(context.Background()); h >= 4 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
```

Change the delete assertion from key `"2"` to `"61"` and the cursor suffix from `":3"` to `":4"`.

- [ ] **Step 2: Run the e2e tests to verify they fail**

Run: `SINCE_TEST_PG=localhost:54329 go test ./internal/connector/postgres/ -run TestE2E -v -count=1`
Expected: PASS already if Task 12 is correct; a failure here means the feed and the HTTP path disagree and must be fixed before wiring serve. (The test is the verification step for this task's wiring, which changes no library code.)

- [ ] **Step 3: Wire the feed into serve**

In `cmd/since/main.go` `run`, after `puller`/`pusher` are built and before `srv`, add:

```go
	feed := postgres.NewFeed(cat, cfg, db, reader, store, log)
```

Then replace the shutdown goroutine and the two log lines at the end with:

```go
	feedErr := make(chan error, 1)
	go func() { feedErr <- feed.Run(ctx) }()

	go func() {
		select {
		case <-ctx.Done():
		case err := <-feedErr:
			if err != nil {
				log.Error("feed stopped", "err", err)
			}
			stop()
		}
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	log.Info("since listening", "addr", listen, "mode", cfg.Mode, "tables", len(cfg.Tables), "journal", cfg.Journal.Path, "db", db.String(),
		"slot", cfg.Feed.Slot, "publication", cfg.Feed.Publication)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	select {
	case err := <-feedErr:
		return err
	default:
		return nil
	}
```

Update the `run` doc comment to: "run serves check, pull and push while the feed fills the journal. A feed error that cannot be retried stops the server."

- [ ] **Step 4: Build, vet, and smoke-run against compose**

Run:

```bash
go build -o /tmp/since ./cmd/since
cat > /tmp/since-compose.json <<'JSON'
{ "mode": "pull",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "employees": { "scopes": { "tenant_id": true, "site_id": true } },
              "assets": { "scopes": { "team._id": true } } },
  "journal": { "path": "/tmp/since-compose.db" } }
JSON
SYNC_DB_TYPE=postgres SYNC_DB_HOST=localhost SYNC_DB_PORT=54329 SYNC_DB_NAME=app SYNC_DB_USER=since_rw SYNC_DB_PASSWORD=x SYNC_DB_SCHEMA=public SYNC_DB_TLS=false \
  /tmp/since check-config -config /tmp/since-compose.json
```

Expected: `catalog: ok` and a `feed: publication since_pub, slot since` line. Then start `serve` the same way in the background for ten seconds and confirm the log shows `feed streaming` and no `feed disconnected`. Stop it and drop the slot: `docker compose exec postgres psql -U postgres -d app -c "SELECT pg_drop_replication_slot('since')"`.

- [ ] **Step 5: Run everything**

Run: `make lint && SINCE_TEST_PG=localhost:54329 go test ./... -count=1`
Expected: PASS, no em-dash.

- [ ] **Step 6: Commit**

```bash
git add cmd/since/main.go internal/connector/postgres/e2e_test.go
git commit -m "Serve runs the Postgres feed; end-to-end tests pull real changes through it"
```

---

### Task 14: Supabase acceptance kit

**Files:**
- Create: `dev/supabase/setup.sql`
- Create: `dev/supabase/since.json`
- Create: `dev/supabase/README.md`
- Create: `dev/mint/main.go`
- Modify: `.gitignore` (add `dev/supabase/key.pem`, `dev/supabase/jwks.json`, `dev/supabase/since.db*`)

**Interfaces:**
- Produces: `go run ./dev/mint -dir dev/supabase -scope team._id:<id>` prints a JWT; writes `key.pem` and `jwks.json` into the directory on first run.

- [ ] **Step 1: Write the database setup**

```sql
-- dev/supabase/setup.sql
-- Run once against the local Supabase Postgres (lms-supabase):
--   docker exec -i supabase_db_lms-supabase psql -U postgres -d postgres < dev/supabase/setup.sql
-- Logical WAL is already on; the postgres role already has REPLICATION.
ALTER TABLE public.employees REPLICA IDENTITY FULL;
ALTER TABLE public.employee_certificates REPLICA IDENTITY FULL;
ALTER TABLE public.trainings REPLICA IDENTITY FULL;
CREATE PUBLICATION since_pub FOR TABLE public.employees, public.employee_certificates, public.trainings;
```

- [ ] **Step 2: Write the config**

```jsonc
// dev/supabase/since.json
{
  "mode": "pull",
  "auth": {
    "issuer": "https://since.dev",
    "jwks": "file://jwks.json"
  },
  "tables": {
    "employees": { "scopes": { "team._id": true }, "exclude": ["qrCodeImage"] },
    "employee_certificates": { "scopes": { "team._id": true } },
    "trainings": { "scopes": { "team._id": true } }
  },
  "journal": { "path": "dev/supabase/since.db", "retentionHours": 72 },
  "feed": { "publication": "since_pub", "slot": "since_dev" }
}
```

- [ ] **Step 3: Write the token minter**

```go
// Command mint is a development helper: it creates an RSA signing key and
// a JWKS on first run, then prints a JWT carrying the given scopes. It
// exists so the acceptance run has an issuer without standing one up.
package main

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type scopes []string

func (s *scopes) String() string     { return strings.Join(*s, ",") }
func (s *scopes) Set(v string) error { *s = append(*s, v); return nil }

func main() {
	dir := flag.String("dir", "dev/supabase", "directory holding key.pem and jwks.json")
	issuer := flag.String("issuer", "https://since.dev", "iss claim")
	sub := flag.String("sub", "dev", "sub claim")
	ttl := flag.Duration("ttl", 24*time.Hour, "token lifetime")
	var sc scopes
	flag.Var(&sc, "scope", "dimension:value, repeatable")
	flag.Parse()
	if len(sc) == 0 {
		fmt.Fprintln(os.Stderr, "mint: at least one -scope is required")
		os.Exit(2)
	}
	key, err := loadOrCreate(*dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mint:", err)
		os.Exit(1)
	}
	enc := base64.RawURLEncoding.EncodeToString
	h, _ := json.Marshal(map[string]string{"alg": "RS256", "kid": "dev"})
	p, _ := json.Marshal(map[string]any{"iss": *issuer, "sub": *sub, "exp": time.Now().Add(*ttl).Unix(), "scope": []string(sc)})
	signed := enc(h) + "." + enc(p)
	d := sha256.Sum256([]byte(signed))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, d[:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "mint:", err)
		os.Exit(1)
	}
	fmt.Println(signed + "." + enc(sig))
}

func loadOrCreate(dir string) (*rsa.PrivateKey, error) {
	pemPath := filepath.Join(dir, "key.pem")
	if b, err := os.ReadFile(pemPath); err == nil {
		block, _ := pem.Decode(b)
		if block == nil {
			return nil, fmt.Errorf("%s is not PEM", pemPath)
		}
		return x509.ParsePKCS1PrivateKey(block.Bytes)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(pemPath, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0o600); err != nil {
		return nil, err
	}
	enc := base64.RawURLEncoding.EncodeToString
	jwks, _ := json.MarshalIndent(map[string]any{"keys": []any{map[string]any{
		"kty": "RSA", "kid": "dev", "use": "sig", "alg": "RS256", "n": enc(key.N.Bytes()), "e": enc(big.NewInt(int64(key.E)).Bytes())}}}, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "jwks.json"), jwks, 0o644); err != nil {
		return nil, err
	}
	fmt.Fprintf(os.Stderr, "mint: wrote %s and %s\n", pemPath, filepath.Join(dir, "jwks.json"))
	return key, nil
}
```

- [ ] **Step 4: Write the runbook**

```markdown
<!-- dev/supabase/README.md -->
# Acceptance run against local Supabase

The target is the `lms-supabase` project's Postgres (container `supabase_db_lms-supabase`, port 55322). Its tables scope by `team->>'_id'`.

## One-time database setup

    docker exec -i supabase_db_lms-supabase psql -U postgres -d postgres < dev/supabase/setup.sql

## Start

    export SYNC_DB_TYPE=postgres SYNC_DB_HOST=localhost SYNC_DB_PORT=55322 SYNC_DB_NAME=postgres \
           SYNC_DB_USER=postgres SYNC_DB_PASSWORD=postgres SYNC_DB_SCHEMA=public SYNC_DB_TLS=false
    go run ./dev/mint -dir dev/supabase -scope team._id:TEAM_ID > /dev/null   # creates the key and JWKS
    go run ./cmd/since check-config -config dev/supabase/since.json
    go run ./cmd/since serve -config dev/supabase/since.json

`check-config` must print `catalog: ok` (warnings about indexes are fine). `serve` logs `feed streaming` within a second.

Pick a team id:

    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -Atc \
      "select team->>'_id', count(*) from employees group by 1 order by 2 desc limit 3"

## Pull

    TOKEN=$(go run ./dev/mint -dir dev/supabase -scope team._id:TEAM_ID)
    curl -s -H "Authorization: Bearer $TOKEN" 'localhost:8080/v1/sync/pull?limit=500' | head -c 600

Repeat with the returned `cursor` until `more` is false; the last page's cursor starts with `c:`. Then:

    curl -s -H "Authorization: Bearer $TOKEN" "localhost:8080/v1/sync/check?cursor=$CURSOR"

returns `"hasChanges": false`.

## Change rows and watch them arrive

    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -c \
      "update employees set notes = 'since test' where id = (select id from employees where team->>'_id' = 'TEAM_ID' limit 1)"

`check` now says true and `pull?cursor=$CURSOR` returns that one employee as an `upsert`. Delete a row the same way and it arrives as a `delete`. An update to an employee of another team never shows up.

## Clean up

    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -c "select pg_drop_replication_slot('since_dev')"
    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -c "drop publication since_pub"
    rm -f dev/supabase/since.db*
```

- [ ] **Step 5: Run it**

Follow the runbook exactly, against the live container. Record the three observed outputs (check-config summary, first pull page head, the upsert after the update) in the commit message body. Fix whatever the run exposes before committing; the runbook must be true.

- [ ] **Step 6: Commit**

```bash
git add dev/supabase dev/mint .gitignore
git commit -m "Dev: Supabase acceptance kit (setup SQL, config, token minter, runbook)"
```

---

### Task 15: Documentation and status

**Files:**
- Modify: `docs/configuration.md` (scopes form, feed section, Postgres setup block)
- Create: `docs/connectors/postgres.md`
- Modify: `README.md:12`
- Modify: `docs/roadmap.md` (Status paragraph)
- Modify: `docs/requirements.md:280-292` (Open items)
- Modify: `examples/since.json` (add a commented feed section)

- [ ] **Step 1: configuration.md**

In the `tables` reference, after the `scopes` row, add the sentence: "A scope may be a one-level path into a json or jsonb column, written `column.key`, for example `"team._id": true`. The dimension clients carry in tokens is the full path (`team._id:<value>`). The column is delivered whole; only the key is compared."

Add a `feed` section after `journal`:

```
### `feed`

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `publication` | identifier | `since_pub` | The Postgres publication the feed reads. It must include every configured table and publish insert, update and delete. |
| `slot` | identifier | `since` | The replication slot Since owns. Created on first start; never share it between servers. |
```

In the "PostgreSQL setup" block, after `CREATE PUBLICATION since_pub FOR ALL TABLES;` add:

```sql
-- Every synced table, so deletes and scope changes can be stamped:
ALTER TABLE employees REPLICA IDENTITY FULL;
ALTER TABLE training_records REPLICA IDENTITY FULL;
ALTER TABLE shift_types REPLICA IDENTITY FULL;
```

and in the layer-2 bullet list, extend the change-feed bullet with: "on Postgres also that every configured table has REPLICA IDENTITY FULL and is in the configured publication".

- [ ] **Step 2: connectors/postgres.md**

```markdown
# PostgreSQL connector

Logical replication with the `pgoutput` plugin. The slot's position (an LSN) is the feed position and is stored in the journal with the entries it follows.

## What the database needs

`wal_level = logical`; a role with `REPLICATION` and `SELECT` on the synced tables; a publication that includes every synced table (`CREATE PUBLICATION since_pub FOR ALL TABLES` is the simplest); and `REPLICA IDENTITY FULL` on every synced table. `since check-config` reports each missing piece with the statement that fixes it.

REPLICA IDENTITY FULL makes Postgres write the whole old row to the WAL on update and delete. Since needs it for two things: stamping a delete with the row's scope (the row is gone, so nothing else knows its tenant), and noticing a row that moved between scopes. The cost is WAL volume proportional to the width of updated and deleted rows.

## The slot

Since creates the slot named in `feed.slot` on first start and resumes from the journal's persisted LSN on every later start. Postgres keeps WAL from the slot's confirmed position until Since acknowledges it, and Since acknowledges only what the journal has committed. A stopped server therefore holds WAL; drop the slot if a server is decommissioned.

On start, four situations are handled:

| Journal position | Slot | Behavior |
| --- | --- | --- |
| none | missing | First run: create the slot, start there. |
| present | present | Resume at the persisted LSN. |
| none | present | The journal is new: rotate the epoch, start at the slot's position. Clients bootstrap. |
| present | missing | The slot was dropped and WAL is gone: rotate the epoch, recreate the slot. Clients bootstrap. |

## What becomes a journal entry

Inserts and updates on a configured table in the configured schema; deletes, stamped from the old row. A row whose scope column is NULL, or whose jsonb path has no key, produces no entry. An update that changes a row's scope writes a delete under the old scope and an update under the new one. A `scopeFk` child is stamped through its parent, read from the database and cached briefly; a change to the parent invalidates the cache.

The entry's version is computed from the WAL row with the same canonical form the reader uses. When Postgres leaves an unchanged TOAST value out of the WAL, the row is fetched once instead.

`TRUNCATE` of a configured table rotates the journal epoch: every client bootstraps.

## Failure behavior

Connection loss reconnects with backoff from one to thirty seconds while HTTP keeps serving from the journal. A journal write failure stops the server. A slot that cannot be created or a publication that is missing stops the server at startup and is retried with backoff if it happens later.
```

- [ ] **Step 3: README, roadmap, requirements, example**

README line 12: replace the status sentence with "Status: pre-release. Pull-only sync on PostgreSQL runs end to end: logical replication fills the journal, bootstrap and incremental pull serve clients over HTTP, and push with field-level merge works in pull-push mode. MongoDB has catalog validation only." Keep the links.

`docs/roadmap.md` Status paragraph: replace with "**Status.** Milestone 1 is complete on PostgreSQL, including the logical-replication consumer; milestone 2's push engine is complete and tested. What runs today: `check-config` (both validation layers, Postgres and MongoDB catalogs), `serve` with JWT auth, the Postgres feed, paged bootstrap, incremental pull, and push with per-field merge, all end to end against PostgreSQL. Scope columns may be a jsonb path. Next: the TypeScript SDK (milestone 3)."

`docs/requirements.md` Open items: delete the first bullet (the consumer) and the "Cursor format" bullet, and add:

```
- Path form for `scopeFk` (`"scopeFk": { "employee._id": "employees" }`) for schemas that keep the parent reference inside jsonb.
- A slot abandoned by a stopped server pins WAL until someone drops it; a staleness alarm belongs with the metrics work.
```

`examples/since.json`: after the `journal` line add

```jsonc
  // Postgres only. Defaults shown; the slot is created on first start.
  "feed": { "publication": "since_pub", "slot": "since" }
```

- [ ] **Step 4: Lint and commit**

Run: `make lint && go run ./cmd/since check-config -config examples/since.json --offline`
Expected: no em-dash, config parses (the database variables must be set to anything valid for the offline check).

```bash
git add docs README.md examples/since.json
git commit -m "Docs: Postgres feed, path scopes, feed section, epoch; milestone 1 complete"
```
