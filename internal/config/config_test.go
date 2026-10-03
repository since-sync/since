package config

import (
	"errors"
	"os"
	"strings"
	"testing"
)

const minimal = `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "employees": { "scopes": { "tenant_id": true } } }
}`

func mustParse(t *testing.T, src string) *Config {
	t.Helper()
	cfg, err := Parse([]byte(src), Resolver{})
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return cfg
}

func wantError(t *testing.T, src string, r Resolver, want ...string) {
	t.Helper()
	_, err := Parse([]byte(src), r)
	if err == nil {
		t.Fatalf("expected an error containing %q, got nil", want)
	}
	for _, w := range want {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("error %q does not contain %q", err, w)
		}
	}
}

func TestLoadExample(t *testing.T) {
	cfg, err := Load("../../examples/since.json")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != ModePull || cfg.PushEnabled() {
		t.Errorf("mode = %q", cfg.Mode)
	}
	if got := cfg.TableNames(); strings.Join(got, ",") != "employees,shift_types,training_records" {
		t.Errorf("tables = %v", got)
	}
	emp := cfg.Tables["employees"]
	if got := emp.ScopeColumns(); strings.Join(got, ",") != "site_id,tenant_id" {
		t.Errorf("employees scopes = %v", got)
	}
	if !emp.Excluded("password_hash") || emp.Excluded("name") {
		t.Errorf("employees exclude = %v", emp.Exclude)
	}
	if emp.Conflict != ConflictReject || !emp.IsWritable() {
		t.Errorf("employees conflict=%q writable=%v", emp.Conflict, emp.IsWritable())
	}
	tr := cfg.Tables["training_records"]
	col, table, ok := tr.Via()
	if !ok || col != "employee_id" || table != "employees" || tr.Conflict != ConflictLastWriteWins {
		t.Errorf("training_records via=%q->%q ok=%v conflict=%q", col, table, ok, tr.Conflict)
	}
	if st := cfg.Tables["shift_types"]; st.IsWritable() {
		t.Error("shift_types should not be writable")
	}
	if cfg.Journal.RetentionHours != 72 || cfg.Journal.Retention().Hours() != 72 {
		t.Errorf("retention = %d", cfg.Journal.RetentionHours)
	}
	if cfg.Auth.ScopeClaim != "scope" {
		t.Errorf("scopeClaim = %q", cfg.Auth.ScopeClaim)
	}
}

func TestDefaults(t *testing.T) {
	cfg := mustParse(t, minimal)
	if cfg.Mode != DefaultMode {
		t.Errorf("mode = %q", cfg.Mode)
	}
	if cfg.Auth.ScopeClaim != DefaultScopeClaim {
		t.Errorf("scopeClaim = %q", cfg.Auth.ScopeClaim)
	}
	if cfg.Journal.RetentionHours != DefaultRetentionHours {
		t.Errorf("retentionHours = %d", cfg.Journal.RetentionHours)
	}
	emp := cfg.Tables["employees"]
	if emp.Conflict != DefaultConflict || !emp.IsWritable() {
		t.Errorf("conflict=%q writable=%v", emp.Conflict, emp.IsWritable())
	}
	if _, _, ok := emp.Via(); ok {
		t.Error("employees should not have a scopeVia")
	}
}

func TestComments(t *testing.T) {
	src := `{
  // leading comment
  "mode": "pull-push", // trailing comment with "quotes" and // more
  "auth": { "issuer": "https://auth.example.com", // URL contains //
            "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "t": { "scopes": { "tenant_id": true }, "exclude": ["a//b", "c\\"] } }
}`
	cfg := mustParse(t, src)
	if cfg.Mode != ModePullPush {
		t.Errorf("mode = %q", cfg.Mode)
	}
	if cfg.Auth.Issuer != "https://auth.example.com" {
		t.Errorf("issuer = %q", cfg.Auth.Issuer)
	}
	if ex := cfg.Tables["t"].Exclude; len(ex) != 2 || ex[0] != "a//b" || ex[1] != `c\` {
		t.Errorf("exclude = %q", ex)
	}
}

func TestSyntaxErrorHasPosition(t *testing.T) {
	src := "{\n  \"mode\": \"pull\",\n  \"auth\": {\n    \"issuer\" \"x\"\n  }\n}"
	wantError(t, src, Resolver{}, "line 4")
}

func TestTopLevelShape(t *testing.T) {
	wantError(t, `[]`, Resolver{}, "top level must be a JSON object")
	wantError(t, minimal+` {}`, Resolver{}, "unexpected content after")
}

func TestUnknownFields(t *testing.T) {
	src := `{
  "modes": "pull",
  "auth": { "issuer": "https://a.example", "jwks": "https://a.example/j", "scope_claim": "scp" },
  "tables": { "t": { "scope_via": { "x": "y" }, "Scopes": { "a": true } } },
  "journal": { "retention": 1 }
}`
	wantError(t, src, Resolver{},
		`unknown field "modes" (did you mean "mode"?)`,
		`auth: unknown field "scope_claim" (did you mean "scopeClaim"?)`,
		`tables.t: unknown field "Scopes" (did you mean "scopes"?)`,
		`tables.t: unknown field "scope_via" (did you mean "scopeVia"?)`,
		`journal: unknown field "retention"`,
	)
}

func TestTypeMismatch(t *testing.T) {
	src := strings.Replace(minimal, `"tables"`, `"journal": { "retentionHours": "72" }, "tables"`, 1)
	wantError(t, src, Resolver{}, "journal.retentionHours", "expected int, got string")
}

func TestEnvReferences(t *testing.T) {
	env := map[string]string{"AUTH_HOST": "auth.example.com", "CLAIM": "scp"}
	r := Resolver{LookupEnv: func(k string) (string, bool) { v, ok := env[k]; return v, ok }}
	src := `{
  "auth": { "issuer": "https://${AUTH_HOST}", "jwks": "https://${AUTH_HOST}/jwks.json", "scopeClaim": "${CLAIM}" },
  "tables": { "employees": { "scopes": { "tenant_id": true } } }
}`
	cfg, err := Parse([]byte(src), r)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Auth.Issuer != "https://auth.example.com" || cfg.Auth.JWKS != "https://auth.example.com/jwks.json" || cfg.Auth.ScopeClaim != "scp" {
		t.Errorf("auth = %+v", cfg.Auth)
	}

	wantError(t, strings.Replace(src, "${CLAIM}", "${MISSING_CLAIM}", 1), r,
		"auth.scopeClaim: environment variable MISSING_CLAIM is not set")
}

func TestFileReferences(t *testing.T) {
	files := map[string]string{
		"/run/secrets/jwks": "{\"keys\":[]}\n",
	}
	env := map[string]string{"SECRETS": "/run/secrets"}
	r := Resolver{
		LookupEnv: func(k string) (string, bool) { v, ok := env[k]; return v, ok },
		ReadFile: func(name string) ([]byte, error) {
			if v, ok := files[name]; ok {
				return []byte(v), nil
			}
			return nil, os.ErrNotExist
		},
	}
	src := `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "file://${SECRETS}/jwks" },
  "tables": { "employees": { "scopes": { "tenant_id": true } } }
}`
	cfg, err := Parse([]byte(src), r)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Auth.JWKS != `{"keys":[]}` {
		t.Errorf("jwks = %q", cfg.Auth.JWKS)
	}
	wantError(t, strings.Replace(src, "/jwks", "/nope", 1), r, "auth.jwks:", "file does not exist")
}

func TestValidation(t *testing.T) {
	auth := `"auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" }`
	cases := []struct {
		name string
		src  string
		want []string
	}{
		{"bad mode", `{"mode":"push",` + auth + `,"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{`mode: "push" is not valid`}},
		{"missing auth", `{"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{"auth.issuer: required", "auth.jwks: required"}},
		{"issuer not a URL", `{"auth":{"issuer":"auth.example.com","jwks":"ftp://x/y"},"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{`auth.issuer: "auth.example.com" must be an http(s) URL`, `auth.jwks: "ftp://x/y" must be an http(s) URL`}},
		{"empty scope claim", `{` + auth[:len(auth)-2] + `,"scopeClaim":" "},"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{"auth.scopeClaim: must name a claim"}},
		{"no tables", `{` + auth + `,"tables":{}}`,
			[]string{"tables: at least one table is required"}},
		{"neither scopes nor via", `{` + auth + `,"tables":{"t":{}}}`,
			[]string{"tables.t: declare scope columns (scopes) or a one-hop foreign key"}},
		{"both scopes and via", `{` + auth + `,"tables":{"p":{"scopes":{"a":true}},"t":{"scopes":{"a":true},"scopeVia":{"p_id":"p"}}}}`,
			[]string{"tables.t: declare either scopes or scopeVia, not both"}},
		{"scope false", `{` + auth + `,"tables":{"t":{"scopes":{"a":false}}}}`,
			[]string{"tables.t.scopes.a: false is not allowed"}},
		{"via two hops", `{` + auth + `,"tables":{"p":{"scopes":{"a":true}},"m":{"scopeVia":{"p_id":"p"}},"t":{"scopeVia":{"m_id":"m"}}}}`,
			[]string{`tables.t.scopeVia.m_id: table "m" declares no scope columns`}},
		{"via unknown table", `{` + auth + `,"tables":{"t":{"scopeVia":{"p_id":"p"}}}}`,
			[]string{`tables.t.scopeVia.p_id: table "p" is not configured`}},
		{"via self", `{` + auth + `,"tables":{"t":{"scopeVia":{"t_id":"t"}}}}`,
			[]string{"tables.t.scopeVia.t_id: a table cannot reach scope through itself"}},
		{"via multiple", `{` + auth + `,"tables":{"p":{"scopes":{"a":true}},"t":{"scopeVia":{"p_id":"p","q_id":"p"}}}}`,
			[]string{"tables.t.scopeVia: declare exactly one foreign key"}},
		{"exclude scope column", `{` + auth + `,"tables":{"t":{"scopes":{"tenant_id":true},"exclude":["tenant_id"]}}}`,
			[]string{`tables.t.exclude: scope column "tenant_id" cannot be excluded`}},
		{"exclude via column", `{` + auth + `,"tables":{"p":{"scopes":{"a":true}},"t":{"scopeVia":{"p_id":"p"},"exclude":["p_id"]}}}`,
			[]string{`tables.t.exclude: foreign key "p_id" carries this table's scope`}},
		{"bad conflict", `{` + auth + `,"tables":{"t":{"scopes":{"a":true},"conflict":"merge"}}}`,
			[]string{`tables.t.conflict: "merge" is not valid`}},
		{"bad retention", `{` + auth + `,"tables":{"t":{"scopes":{"a":true}}},"journal":{"retentionHours":-1}}`,
			[]string{"journal.retentionHours: must be a positive number of hours, got -1"}},
		{"padded table name", `{` + auth + `,"tables":{" t":{"scopes":{"a":true}}}}`,
			[]string{`table name " t" must not be empty or padded`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantError(t, tc.src, Resolver{}, tc.want...)
		})
	}
}

func TestValidationCollectsEverything(t *testing.T) {
	_, err := Parse([]byte(`{"mode":"x","tables":{"t":{"conflict":"y"}}}`), Resolver{})
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if len(ve.Problems) < 4 {
		t.Errorf("expected mode, issuer, jwks, scopes and conflict problems, got %d:\n%v", len(ve.Problems), err)
	}
}

func TestInlineJWKS(t *testing.T) {
	src := `{"auth":{"issuer":"https://auth.example.com","jwks":"{\"keys\":[]}"},"tables":{"t":{"scopes":{"a":true}}}}`
	if cfg := mustParse(t, src); !strings.HasPrefix(cfg.Auth.JWKS, "{") {
		t.Errorf("jwks = %q", cfg.Auth.JWKS)
	}
}

func TestSchemaIsJSON(t *testing.T) {
	s := Schema()
	if len(s) == 0 || !strings.Contains(string(s), `"$schema"`) {
		t.Fatal("schema is empty or not a JSON Schema")
	}
	s[0] = 'x'
	if Schema()[0] == 'x' {
		t.Error("Schema returned shared backing storage")
	}
}
