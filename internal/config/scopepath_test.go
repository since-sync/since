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
		{`{ "scopes": { "team._id": true }, "conflictResolution": { "columns": { "team": "client" } } }`, `tables.assets.conflictResolution.columns.team: scope column "team" is never merged`},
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
