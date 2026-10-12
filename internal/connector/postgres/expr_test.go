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
		"(team ->> '_id'::text)":   "team._id",
		"((team ->> '_id'::text))": "team._id",
		`("Team" ->> '_id'::text)`: "Team._id",
		"(team ->> '_id')":         "team._id",
		"lower(name)":              "lower(name)",
		"site_id":                  "site_id",
	} {
		if got := indexColumnName(in); got != want {
			t.Errorf("indexColumnName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestIndexStatementPath(t *testing.T) {
	want := `CREATE INDEX CONCURRENTLY "assets_team__id_idx" ON "public"."assets" (("team" ->> '_id'));`
	c := &Catalog{schema: "public", schemas: map[string]string{}}
	if got := c.IndexStatement("assets", []string{"team._id"}); got != want {
		t.Errorf("got %s", got)
	}
}
