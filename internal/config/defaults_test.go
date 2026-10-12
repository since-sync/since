package config

import (
	"strings"
	"testing"
)

// The defaults block lets a project state its scope columns, audit
// exclusions and merge rules once. Each table inherits what it does not
// override, and inherited settings that do not fit a table are dropped
// rather than reported as that table's mistake.
const withDefaults = `{
  "mode": "pull-push",
  "schema": "hr",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": {
    "scopes": { "tenant_id": true, "site_id": true },
    "exclude": ["password_hash", "updated_by"],
    "conflict": { "default": "client-wins", "onDelete": "update-wins",
                  "fields": { "notes": "append", "score": "max", "comment": "append" } },
    "writable": false
  },
  "tables": {
    "employees": { "writable": true, "conflict": { "fields": { "notes": "server-wins" } } },
    "training_records": { "scopeFk": { "employee_id": "employees" } }
  }
}`

func TestDefaultsInherit(t *testing.T) {
	cfg := mustParse(t, withDefaults)
	if cfg.SchemaOr("public") != "hr" {
		t.Errorf("schema = %q", cfg.Schema)
	}

	emp := cfg.Tables["employees"]
	if !emp.Scopes["tenant_id"] || !emp.Scopes["site_id"] {
		t.Errorf("employees should inherit default scopes, got %v", emp.Scopes)
	}
	if !emp.Excluded("password_hash") || !emp.Excluded("updated_by") {
		t.Error("employees should inherit default exclusions")
	}
	if len(emp.Exclude) != 0 {
		t.Errorf("inherited exclusions must not appear as the table's own list: %v", emp.Exclude)
	}
	if emp.Conflict.Default != RuleClientWins || emp.Conflict.OnDelete != UpdateWins {
		t.Errorf("employees should inherit default and onDelete, got %+v", emp.Conflict)
	}
	if r := emp.RuleFor("notes"); r.Rule != RuleServerWins || emp.Inherited("notes") {
		t.Errorf("table's own notes rule must win: %+v inherited=%v", r, emp.Inherited("notes"))
	}
	if r := emp.RuleFor("score"); r.Rule != RuleMax || !emp.Inherited("score") {
		t.Errorf("score should be inherited max: %+v", r)
	}
	if !emp.IsWritable() {
		t.Error("employees sets writable true and must keep it")
	}

	tr := cfg.Tables["training_records"]
	if len(tr.Scopes) != 0 {
		t.Errorf("a scopeFk table must not inherit default scopes: %v", tr.Scopes)
	}
	if tr.IsWritable() {
		t.Error("training_records should inherit writable false")
	}
	if r := tr.RuleFor("comment"); r.Rule != RuleAppend || r.Sep != DefaultAppendSep {
		t.Errorf("inherited append should get the default separator: %+v", r)
	}
}

func TestDefaultsPrunedAgainstCatalog(t *testing.T) {
	cfg := mustParse(t, withDefaults)
	cat := goodCatalog()
	if _, err := cfg.ValidateCatalog(cat, nil); err != nil {
		t.Fatalf("defaults naming columns some tables lack must not fail validation: %v", err)
	}
	// training_records has no password_hash, updated_by, or notes.
	tr := cfg.Tables["training_records"]
	if tr.Excluded("password_hash") || tr.Excluded("updated_by") {
		t.Error("exclusions for missing columns should be pruned")
	}
	if _, has := tr.Conflict.Fields["notes"]; has {
		t.Error("inherited rule for a missing column should be pruned")
	}
	if r := tr.RuleFor("score"); r.Rule != RuleMax {
		t.Errorf("inherited rule for an existing column must stay: %+v", r)
	}
	// employees has notes and password_hash but no score or comment.
	emp := cfg.Tables["employees"]
	if _, has := emp.Conflict.Fields["score"]; has {
		t.Error("employees has no score column; the inherited rule should be pruned")
	}
	if !emp.Excluded("password_hash") {
		t.Error("employees has password_hash; the inherited exclusion must stay")
	}
}

func TestDefaultsTableOwnMistakesStillReported(t *testing.T) {
	// A table's explicit exclude of a missing column is still an error;
	// only inherited ones are forgiven.
	src := strings.Replace(withDefaults, `"employees": { "writable": true,`, `"employees": { "exclude": ["nope"], "writable": true,`, 1)
	cfg := mustParse(t, src)
	_, err := cfg.ValidateCatalog(goodCatalog(), nil)
	if err == nil || !strings.Contains(err.Error(), `tables.employees.exclude: column "nope" does not exist`) {
		t.Errorf("explicit bad exclude must be reported, got %v", err)
	}
}

func TestDefaultsValidation(t *testing.T) {
	base := `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": %s,
  "tables": { "employees": {} }
}`
	cases := []struct{ defaults, want string }{
		{`{ "scopes": { "tenant_id": false } }`, "defaults.scopes.tenant_id: false is not allowed"},
		{`{ "scopes": { "tenant_id": true }, "exclude": ["tenant_id"] }`, "defaults.exclude: default scope column \"tenant_id\" cannot be excluded"},
		{`{ "scopes": { "tenant_id": true }, "exclude": ["a", "a"] }`, "defaults.exclude: \"a\" is listed twice"},
		{`{ "scopes": { "tenant_id": true }, "conflict": { "default": "whatever" } }`, "defaults.conflict.default: \"whatever\" is not a rule"},
		{`{ "scopes": { "tenant_id": true }, "conflict": { "fields": { "x": { "max": { "sep": "," } } } } }`, "defaults.conflict.fields.x: sep applies only to \"append\""},
		{`{ "bogus": true }`, `defaults: unknown field "bogus"`},
		{`{}`, "tables.employees: declare scope columns (scopes) or a one-hop foreign key to a scoped table (scopeFk), or set defaults.scopes"},
	}
	for _, c := range cases {
		wantError(t, strings.Replace(base, "%s", c.defaults, 1), Resolver{}, c.want)
	}
	wantError(t, strings.Replace(withDefaults, `"schema": "hr"`, `"schema": " hr"`, 1), Resolver{}, "schema: must not be empty or padded")
}

func TestDefaultsExcludeClashesWithTableScope(t *testing.T) {
	// A default exclusion that names a column some table uses as scope is
	// the defaults' problem, reported once with the table named.
	src := `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "exclude": ["site_id"] },
  "tables": { "employees": { "scopes": { "tenant_id": true, "site_id": true } } }
}`
	wantError(t, src, Resolver{}, `defaults.exclude: "site_id" is a scope column of employees`)
}
