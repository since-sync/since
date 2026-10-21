package config

import (
	"errors"
	"strings"
	"testing"
)

// fakeCatalog is a hand-built catalog for layer-2 tests.
type fakeCatalog struct {
	tables   map[string]TableInfo
	feedErr  error
	readOnly map[string]bool
	noFKs    bool
}

func (f fakeCatalog) Table(name string) (TableInfo, bool) { t, ok := f.tables[name]; return t, ok }
func (f fakeCatalog) ChangeFeed() error                   { return f.feedErr }
func (f fakeCatalog) CanWrite(table string) bool          { return !f.readOnly[table] }
func (f fakeCatalog) DeclaresForeignKeys() bool           { return !f.noFKs }

func cols(kv ...string) map[string]Column {
	m := map[string]Column{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = Column{Kind: Kind(kv[i+1]), Type: kv[i+1]}
	}
	return m
}

func goodCatalog() fakeCatalog {
	return fakeCatalog{tables: map[string]TableInfo{
		"employees": {
			Columns:    cols("id", "uuid", "tenant_id", "number", "site_id", "number", "name", "string", "notes", "string", "password_hash", "string"),
			PrimaryKey: []string{"id"},
			Indexes:    [][]string{{"id"}, {"tenant_id", "site_id"}},
		},
		"training_records": {
			Columns:     cols("id", "uuid", "employee_id", "number", "score", "number", "comment", "string", "taken_at", "time"),
			PrimaryKey:  []string{"id"},
			ForeignKeys: []ForeignKey{{Columns: []string{"employee_id"}, TargetTable: "employees", TargetColumns: []string{"id"}}},
			Indexes:     [][]string{{"id"}, {"employee_id"}},
		},
	}}
}

const twoTables = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"],
                   "conflictResolution": "client" },
    "training_records": { "scopeFk": { "employee_id": "employees" },
                          "conflictResolution": { "strategy": "latest", "timestamp": "taken_at" } }
  }
}`

func catalogProblems(t *testing.T, cfg *Config, cat Catalog) ([]Warning, []string) {
	t.Helper()
	warnings, err := cfg.ValidateCatalog(cat, nil)
	if err == nil {
		return warnings, nil
	}
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	return warnings, ve.Problems
}

func wantProblem(t *testing.T, problems []string, want string) {
	t.Helper()
	for _, p := range problems {
		if strings.Contains(p, want) {
			return
		}
	}
	t.Errorf("no problem contains %q; got:\n  %s", want, strings.Join(problems, "\n  "))
}

func TestCatalogClean(t *testing.T) {
	cfg := mustParse(t, twoTables)
	warnings, problems := catalogProblems(t, cfg, goodCatalog())
	if len(problems) > 0 {
		t.Fatalf("unexpected problems: %v", problems)
	}
	if len(warnings) > 0 {
		t.Errorf("unexpected warnings: %v", warnings)
	}
}

func TestCatalogMissingThings(t *testing.T) {
	cfg := mustParse(t, strings.NewReplacer(
		`"exclude": ["password_hash"]`, `"exclude": ["pasword_hash"]`,
		`"site_id": true`, `"ste_id": true`,
	).Replace(twoTables))
	cat := goodCatalog()
	delete(cat.tables, "training_records")
	_, problems := catalogProblems(t, cfg, cat)
	wantProblem(t, problems, "tables.employees.scopes.ste_id: column does not exist")
	wantProblem(t, problems, `tables.employees.exclude: column "pasword_hash" does not exist`)
	wantProblem(t, problems, "tables.training_records: table does not exist")
}

func TestCatalogNoPrimaryKey(t *testing.T) {
	cfg := mustParse(t, twoTables)
	cat := goodCatalog()
	e := cat.tables["employees"]
	e.PrimaryKey = nil
	cat.tables["employees"] = e
	_, problems := catalogProblems(t, cfg, cat)
	wantProblem(t, problems, "tables.employees: table has no primary key")
}

func TestCatalogForeignKey(t *testing.T) {
	cfg := mustParse(t, twoTables)

	t.Run("points elsewhere", func(t *testing.T) {
		cat := goodCatalog()
		tr := cat.tables["training_records"]
		tr.ForeignKeys = []ForeignKey{{Columns: []string{"employee_id"}, TargetTable: "people"}}
		cat.tables["training_records"] = tr
		_, problems := catalogProblems(t, cfg, cat)
		wantProblem(t, problems, `tables.training_records.scopeFk.employee_id: foreign key points at "people", not "employees"`)
	})
	t.Run("references a column other than the primary key", func(t *testing.T) {
		cat := goodCatalog()
		tr := cat.tables["training_records"]
		tr.ForeignKeys = []ForeignKey{{Columns: []string{"employee_id"}, TargetTable: "employees", TargetColumns: []string{"legacy_id"}}}
		cat.tables["training_records"] = tr
		_, problems := catalogProblems(t, cfg, cat)
		wantProblem(t, problems, `tables.training_records.scopeFk.employee_id: foreign key references employees(legacy_id), not its primary key "id"`)
	})
	t.Run("no constraint", func(t *testing.T) {
		cat := goodCatalog()
		tr := cat.tables["training_records"]
		tr.ForeignKeys = nil
		cat.tables["training_records"] = tr
		_, problems := catalogProblems(t, cfg, cat)
		wantProblem(t, problems, "tables.training_records.scopeFk.employee_id: column has no foreign-key constraint")
	})
	t.Run("database without foreign keys passes on the file's word", func(t *testing.T) {
		cat := goodCatalog()
		tr := cat.tables["training_records"]
		tr.ForeignKeys = nil
		cat.tables["training_records"] = tr
		cat.noFKs = true
		_, problems := catalogProblems(t, cfg, cat)
		if len(problems) > 0 {
			t.Errorf("unexpected problems: %v", problems)
		}
	})
}

func TestCatalogIndexWarnings(t *testing.T) {
	cfg := mustParse(t, twoTables)
	cat := goodCatalog()
	e := cat.tables["employees"]
	e.Indexes = [][]string{{"id"}, {"tenant_id"}} // no composite
	cat.tables["employees"] = e
	tr := cat.tables["training_records"]
	tr.Indexes = [][]string{{"id"}}
	cat.tables["training_records"] = tr

	warnings, problems := catalogProblems(t, cfg, cat)
	if len(problems) > 0 {
		t.Fatalf("index gaps must warn, not fail: %v", problems)
	}
	if len(warnings) != 2 {
		t.Fatalf("want 2 warnings, got %d: %v", len(warnings), warnings)
	}
	joined := warnings[0].String() + warnings[1].String()
	if !strings.Contains(joined, "CREATE INDEX employees_site_id_tenant_id_idx ON employees (site_id, tenant_id);") {
		t.Errorf("missing employees fix:\n%s", joined)
	}
	if !strings.Contains(joined, "CREATE INDEX training_records_employee_id_idx ON training_records (employee_id);") {
		t.Errorf("missing training_records fix:\n%s", joined)
	}
}

func TestCatalogCompositeIndexAnyOrder(t *testing.T) {
	cfg := mustParse(t, twoTables)
	cat := goodCatalog()
	e := cat.tables["employees"]
	e.Indexes = [][]string{{"id"}, {"site_id", "tenant_id", "name"}} // reversed, with a trailing column
	cat.tables["employees"] = e
	warnings, _ := catalogProblems(t, cfg, cat)
	for _, w := range warnings {
		if w.Table == "employees" {
			t.Errorf("a composite index with the scope columns leading in any order should satisfy: %v", w)
		}
	}
}

// The latest strategy's timestamp must be a date or time column, or a key
// inside a json column.
func TestCatalogTimestampType(t *testing.T) {
	for _, c := range []struct{ ts, want string }{
		{"score", `tables.training_records.conflictResolution.timestamp: column "score" is number; the edit time must be a date or time column`},
		{"comment", `tables.training_records.conflictResolution.timestamp: column "comment" is string; the edit time must be a date or time column`},
		{"nope", `tables.training_records.conflictResolution.timestamp: column "nope" does not exist`},
		{"comment.at", `column "comment" is string, not json or jsonb; a path needs a json column`},
	} {
		cfg := mustParse(t, strings.Replace(twoTables, `"timestamp": "taken_at"`, `"timestamp": "`+c.ts+`"`, 1))
		_, problems := catalogProblems(t, cfg, goodCatalog())
		wantProblem(t, problems, c.want)
	}
}

func TestCatalogFeedAndGrants(t *testing.T) {
	cfg := mustParse(t, twoTables)
	cat := goodCatalog()
	cat.feedErr = errors.New("wal_level is replica; set wal_level=logical and restart")
	cat.readOnly = map[string]bool{"employees": true}
	_, problems := catalogProblems(t, cfg, cat)
	wantProblem(t, problems, "change feed: wal_level is replica")
	wantProblem(t, problems, "tables.employees: the database role cannot write to this table")

	// In pull mode the grant does not matter.
	pull := mustParse(t, strings.Replace(twoTables, `"mode": "pull-push"`, `"mode": "pull"`, 1))
	cat.feedErr = nil
	_, problems = catalogProblems(t, pull, cat)
	if len(problems) > 0 {
		t.Errorf("pull mode should not require write grants: %v", problems)
	}
}

func TestCatalogRequiresUUIDKey(t *testing.T) {
	cfg := mustParse(t, twoTables)
	cases := []struct {
		name string
		info TableInfo
		want string
	}{
		{"integer key", TableInfo{Columns: cols("id", "number"), PrimaryKey: []string{"id"}},
			`tables.employees: primary key "id" is number; Since requires a single-column UUID primary key on every table devices write; set writable: false if devices only read it`},
		{"composite key", TableInfo{Columns: cols("site", "uuid", "badge", "uuid"), PrimaryKey: []string{"site", "badge"}},
			"tables.employees: primary key is composite (site, badge)"},
		{"no key", TableInfo{Columns: cols("id", "uuid")},
			"tables.employees: table has no primary key"},
		{"text key", TableInfo{Columns: map[string]Column{"id": {Kind: KindString, Type: "character varying(36)"}}, PrimaryKey: []string{"id"}},
			`primary key "id" is character varying(36)`},
	}
	for _, c := range cases {
		cat := goodCatalog()
		emp := cat.tables["employees"]
		info := c.info
		for col, ci := range emp.Columns {
			if col != "id" {
				if info.Columns == nil {
					info.Columns = map[string]Column{}
				}
				info.Columns[col] = ci
			}
		}
		cat.tables["employees"] = info
		_, problems := catalogProblems(t, cfg, cat)
		if !strings.Contains(strings.Join(problems, "\n"), c.want) {
			t.Errorf("%s: want %q in\n%s", c.name, c.want, strings.Join(problems, "\n"))
		}
	}
}

// TestReadOnlyTableMayKeepItsKey: devices never create rows in a table
// they only read, so an integer key is fine there; a composite one is not.
// A default timestamp reaches every table, but only a writable table
// deciding by latest reads it: a read-only or create-only table without
// that column is fine.
func TestCatalogDefaultTimestampOnlyWhereLatestWrites(t *testing.T) {
	src := `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": { "strategy": "latest", "timestamp": "taken_at" } },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"], %s },
    "training_records": { "scopeFk": { "employee_id": "employees" } }
  }
}`
	for _, emp := range []string{`"writable": false`, `"conflictResolution": "create-only"`, `"conflictResolution": { "strategy": "create-only" }`, `"conflictResolution": "client"`} {
		cfg := mustParse(t, strings.Replace(src, "%s", emp, 1))
		_, problems := catalogProblems(t, cfg, goodCatalog())
		for _, p := range problems {
			if strings.Contains(p, "timestamp") {
				t.Errorf("employees with %s: %s", emp, p)
			}
		}
	}
	// A writable latest table still needs the column.
	cfg := mustParse(t, strings.Replace(src, "%s", `"writable": true`, 1))
	_, problems := catalogProblems(t, cfg, goodCatalog())
	wantProblem(t, problems, `tables.employees.conflictResolution.timestamp: column "taken_at" does not exist`)
}

func TestReadOnlyTableMayKeepItsKey(t *testing.T) {
	cfg := mustParse(t, strings.Replace(twoTables, `"exclude": ["password_hash"],`, `"exclude": ["password_hash"], "writable": false,`, 1))
	cat := goodCatalog()
	emp := cat.tables["employees"]
	emp.PrimaryKey = []string{"id"}
	emp.Columns["id"] = Column{Kind: KindNumber, Type: "bigint"}
	cat.tables["employees"] = emp
	_, problems := catalogProblems(t, cfg, cat)
	for _, p := range problems {
		if strings.Contains(p, "primary key") {
			t.Errorf("a read-only table with an integer key: %s", p)
		}
	}
}

func TestFKRanksAndApplyOrder(t *testing.T) {
	cfg := mustParse(t, twoTables)
	ranks := cfg.FKRanks(map[string]TableInfo{})
	if ranks["employees"] != 0 || ranks["training_records"] != 1 {
		t.Errorf("ranks from scopeFk = %v", ranks)
	}
	// Deletes first, children first; then upserts, parents first.
	if !ApplyBefore(true, 1, true, 0) || ApplyBefore(true, 0, true, 1) {
		t.Error("child deletes must precede parent deletes")
	}
	if !ApplyBefore(false, 0, false, 1) || ApplyBefore(false, 1, false, 0) {
		t.Error("parent upserts must precede child upserts")
	}
	if !ApplyBefore(true, 0, false, 0) || ApplyBefore(false, 0, true, 1) {
		t.Error("deletes must precede upserts")
	}
	if ApplyBefore(false, 1, false, 1) {
		t.Error("equal changes must keep their order")
	}
}

// A money column on a table devices write warns, with the change to
// numeric; on a read-only table, or excluded, it does not.
func TestCatalogMoneyOnWritableTableWarns(t *testing.T) {
	withMoney := func() fakeCatalog {
		cat := goodCatalog()
		e := cat.tables["employees"]
		e.Columns["pay"] = Column{Kind: KindNumber, Type: "money"}
		e.Columns["bonus"] = Column{Kind: KindNumber, Type: "bonus_amount", Base: "money"}
		cat.tables["employees"] = e
		return cat
	}
	warnings, problems := catalogProblems(t, mustParse(t, twoTables), withMoney())
	if len(problems) > 0 {
		t.Fatalf("money must warn, not fail: %v", problems)
	}
	if len(warnings) != 2 || !strings.Contains(warnings[0].String(), `column "bonus" is money`) ||
		!strings.Contains(warnings[1].String(), "ALTER TABLE employees ALTER COLUMN pay TYPE numeric(19,2) USING pay::numeric;") {
		t.Errorf("warnings = %v", warnings)
	}

	readOnly := strings.Replace(twoTables, `"exclude": ["password_hash"],`, `"exclude": ["password_hash", "bonus"], "writable": false,`, 1)
	if warnings, _ := catalogProblems(t, mustParse(t, readOnly), withMoney()); len(warnings) != 0 {
		t.Errorf("read-only table: %v", warnings)
	}
	excluded := strings.Replace(twoTables, `"exclude": ["password_hash"]`, `"exclude": ["password_hash", "pay", "bonus"]`, 1)
	if warnings, _ := catalogProblems(t, mustParse(t, excluded), withMoney()); len(warnings) != 0 {
		t.Errorf("excluded columns: %v", warnings)
	}
}
