package config

import (
	"bytes"
	"encoding/base64"
	"errors"
	"os"
	"reflect"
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
	if emp.Resolution.Strategy != StrategyLatest || emp.Resolution.Timestamp != "updated_at" || !emp.IsWritable() {
		t.Errorf("employees conflict=%+v writable=%v", emp.Resolution, emp.IsWritable())
	}
	tr := cfg.Tables["training_records"]
	col, table, ok := tr.Fk()
	if !ok || col != "employee_id" || table != "employees" || tr.Resolution.Strategy != StrategyLatest {
		t.Errorf("training_records fk=%q->%q ok=%v conflict=%+v (should inherit defaults)", col, table, ok, tr.Resolution)
	}
	if len(tr.Scopes) != 0 {
		t.Errorf("a scopeFk table must not inherit default scopes: %v", tr.Scopes)
	}
	if !emp.Excluded("updated_by") || len(emp.Exclude) != 1 {
		t.Errorf("employees should inherit updated_by and keep its own single exclusion: %v", emp.Exclude)
	}
	if st := cfg.Tables["shift_types"]; st.IsWritable() {
		t.Error("shift_types should not be writable")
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
	emp := cfg.Tables["employees"]
	// latest is the default strategy.
	if emp.Resolution.Strategy != StrategyLatest || !emp.IsWritable() {
		t.Errorf("conflict=%+v writable=%v", emp.Resolution, emp.IsWritable())
	}
	if _, _, ok := emp.Fk(); ok {
		t.Error("employees should not have a scopeFk")
	}
}

func TestComments(t *testing.T) {
	src := `{
  // leading comment
  "mode": "pull-push", // trailing comment with "quotes" and // more
  "auth": { "issuer": "https://auth.example.com", // URL contains //
            "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "t": { "scopes": { "tenant_id": true }, "exclude": ["a//b", "c\\"], "conflictResolution": "client" } }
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
  "tables": { "t": { "scope_fk": { "x": "y" }, "Scopes": { "a": true } } },
  "feed": { "slots": "s" }
}`
	wantError(t, src, Resolver{},
		`unknown field "modes" (did you mean "mode"?)`,
		`auth: unknown field "scope_claim" (did you mean "scopeClaim"?)`,
		`tables.t: unknown field "Scopes" (did you mean "scopes"?)`,
		`tables.t: unknown field "scope_fk" (did you mean "scopeFk"?)`,
		`feed: unknown field "slots"`,
	)
}

func TestTypeMismatch(t *testing.T) {
	src := strings.Replace(minimal, `"tables"`, `"pull": { "maxRows": "72" }, "tables"`, 1)
	wantError(t, src, Resolver{}, "pull.maxRows", "expected int, got string")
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
		{"too many connections", `{` + auth + `,"connections":{"read":600},"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{"connections.read: must be from 1 to 500, got 600"}},
		{"negative page cap", `{` + auth + `,"pull":{"maxRows":-1},"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{"pull.maxRows: must be a positive number of rows, got -1"}},
		{"no tables", `{` + auth + `,"tables":{}}`,
			[]string{"tables: at least one table is required"}},
		{"neither scopes nor via", `{` + auth + `,"tables":{"t":{}}}`,
			[]string{"tables.t: declare scope columns (scopes) or a one-hop foreign key"}},
		{"both scopes and via", `{` + auth + `,"tables":{"p":{"scopes":{"a":true}},"t":{"scopes":{"a":true},"scopeFk":{"p_id":"p"}}}}`,
			[]string{"tables.t: declare either scopes or scopeFk, not both"}},
		{"scope false", `{` + auth + `,"tables":{"t":{"scopes":{"a":false}}}}`,
			[]string{"tables.t.scopes.a: false is not allowed"}},
		{"via two hops", `{` + auth + `,"tables":{"p":{"scopes":{"a":true}},"m":{"scopeFk":{"p_id":"p"}},"t":{"scopeFk":{"m_id":"m"}}}}`,
			[]string{`tables.t.scopeFk.m_id: table "m" declares no scope columns`}},
		{"via unknown table", `{` + auth + `,"tables":{"t":{"scopeFk":{"p_id":"p"}}}}`,
			[]string{`tables.t.scopeFk.p_id: table "p" is not configured`}},
		{"via self", `{` + auth + `,"tables":{"t":{"scopeFk":{"t_id":"t"}}}}`,
			[]string{"tables.t.scopeFk.t_id: a table cannot reach scope through itself"}},
		{"via multiple", `{` + auth + `,"tables":{"p":{"scopes":{"a":true}},"t":{"scopeFk":{"p_id":"p","q_id":"p"}}}}`,
			[]string{"tables.t.scopeFk: declare exactly one foreign key"}},
		{"exclude scope column", `{` + auth + `,"tables":{"t":{"scopes":{"tenant_id":true},"exclude":["tenant_id"]}}}`,
			[]string{`tables.t.exclude: scope column "tenant_id" cannot be excluded`}},
		{"exclude via column", `{` + auth + `,"tables":{"p":{"scopes":{"a":true}},"t":{"scopeFk":{"p_id":"p"},"exclude":["p_id"]}}}`,
			[]string{`tables.t.exclude: foreign key "p_id" carries this table's scope`}},
		{"bad conflict shorthand", `{` + auth + `,"tables":{"t":{"scopes":{"a":true},"conflictResolution":"merge"}}}`,
			[]string{`tables.t.conflictResolution.strategy: "merge" is not a strategy`}},
		{"bad default rule", `{` + auth + `,"tables":{"t":{"scopes":{"a":true},"conflictResolution":{"strategy":"newest"}}}}`,
			[]string{`tables.t.conflictResolution.strategy: "newest" is not a strategy`}},
		{"column rules were removed", `{` + auth + `,"tables":{"t":{"scopes":{"a":true},"conflictResolution":{"columns":{"n":"client"}}}}}`,
			[]string{`tables.t.conflictResolution.columns: per-column rules were removed; the table's strategy decides the whole row`}},
		{"server was replaced", `{` + auth + `,"tables":{"t":{"scopes":{"a":true},"conflictResolution":"server"}}}`,
			[]string{`tables.t.conflictResolution.strategy: "server" was replaced; use latest`}},
		{"strategy required for writes", `{"mode":"pull-push",` + auth + `,"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{`tables.t.conflictResolution.timestamp: required: latest is the default strategy`}},
		{"unknown conflict key", `{` + auth + `,"tables":{"t":{"scopes":{"a":true},"conflictResolution":{"stratgy":"client"}}}}`,
			[]string{`tables.t.conflictResolution: unknown field "stratgy" (did you mean "strategy"?)`}},
		{"duplicate exclude", `{` + auth + `,"tables":{"t":{"scopes":{"a":true},"exclude":["x","x"]}}}`,
			[]string{`tables.t.exclude: "x" is listed twice`}},
		{"cipher bad alg", `{` + auth[:len(auth)-2] + `,"scopeCipher":{"alg":"aes-128-cbc","key":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}},"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{`auth.scopeCipher.alg: "aes-128-cbc" is not supported`}},
		{"cipher short key", `{` + auth[:len(auth)-2] + `,"scopeCipher":{"alg":"aes-256-gcm","key":"c2hvcnQ="}},"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{"auth.scopeCipher.key: must decode to 32 bytes"}},
		{"cipher not base64", `{` + auth[:len(auth)-2] + `,"scopeCipher":{"alg":"aes-256-gcm","key":"***"}},"tables":{"t":{"scopes":{"a":true}}}}`,
			[]string{"auth.scopeCipher.key: is not valid base64"}},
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
	_, err := Parse([]byte(`{"mode":"x","tables":{"t":{"conflictResolution":{"strategy":"y"}}}}`), Resolver{})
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

func TestConflictShorthands(t *testing.T) {
	auth := `"auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" }`
	cfg := mustParse(t, `{`+auth+`,"tables":{
	  "c":{"scopes":{"a":true},"conflictResolution":"client"},
	  "t":{"scopes":{"a":true},"conflictResolution":{"strategy":"latest","timestamp":"updated_at"}},
	  "o":{"scopes":{"a":true},"conflictResolution":{"strategy":"create-only"}}
	}}`)
	if cfg.Tables["c"].Resolution.Strategy != StrategyClient {
		t.Errorf("client shorthand = %+v", cfg.Tables["c"].Resolution)
	}
	if lt := cfg.Tables["t"].Resolution; lt.Strategy != StrategyLatest || lt.Timestamp != "updated_at" {
		t.Errorf("latest = %+v", lt)
	}
	if o := cfg.Tables["o"]; o.Resolution.Strategy != StrategyCreateOnly {
		t.Errorf("create-only = %+v", o.Resolution)
	}

	// Devices never delete through push, so there is no delete rule.
	wantError(t, `{`+auth+`,"tables":{"r":{"scopes":{"a":true},"conflictResolution":{"onDelete":"update-wins"}}}}`, Resolver{},
		`tables.r.conflictResolution: unknown field "onDelete"`)
	// A strategy is latest, client, or create-only.
	wantError(t, `{`+auth+`,"tables":{"r":{"scopes":{"a":true},"conflictResolution":"reject"}}}`, Resolver{},
		`tables.r.conflictResolution.strategy: "reject" is not a strategy; use one of latest, client, create-only`)
	// latest needs to know which column carries the edit time.
	wantError(t, `{"mode":"pull-push",`+auth+`,"tables":{"r":{"scopes":{"a":true},"conflictResolution":"latest"}}}`, Resolver{},
		"tables.r.conflictResolution.timestamp: required for the latest strategy")
	// A table devices cannot write never reads it.
	if _, err := Parse([]byte(`{"mode":"pull-push",`+auth+`,"tables":{"r":{"scopes":{"a":true},"writable":false,"conflictResolution":"latest"}}}`), Resolver{}); err != nil {
		t.Errorf("read-only latest table without a timestamp: %v", err)
	}
}

func TestFileReferenceRelativeToConfig(t *testing.T) {
	var asked string
	r := Resolver{
		BaseDir: "/etc/since",
		ReadFile: func(name string) ([]byte, error) {
			asked = name
			return []byte("{\"keys\":[]}"), nil
		},
	}
	src := `{"auth":{"issuer":"https://auth.example.com","jwks":"file://jwks.json"},"tables":{"t":{"scopes":{"a":true}}}}`
	mustParseWith(t, src, r)
	if asked != "/etc/since/jwks.json" {
		t.Errorf("relative file:// resolved to %q, want under the config directory", asked)
	}
	mustParseWith(t, strings.Replace(src, "file://jwks.json", "file:///abs/jwks.json", 1), r)
	if asked != "/abs/jwks.json" {
		t.Errorf("absolute file:// resolved to %q", asked)
	}
}

func mustParseWith(t *testing.T, src string, r Resolver) *Config {
	t.Helper()
	cfg, err := Parse([]byte(src), r)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return cfg
}

func TestAlertsEmail(t *testing.T) {
	base := `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "employees": { "scopes": { "tenant_id": true } } },
  "alerts": { "email": %s }
}`
	cfg := mustParse(t, strings.Replace(base, "%s", `{ "smtp": "smtp://u:p@smtp.example.com:587", "from": "Since <since@example.com>", "to": ["ops@example.com"] }`, 1))
	if cfg.Alerts.Email.DigestMinutes != DefaultDigestMinutes {
		t.Errorf("digest default = %d", cfg.Alerts.Email.DigestMinutes)
	}
	cases := []struct{ email, want string }{
		{`{ "smtp": "smtp://h", "from": "a@b.c", "to": ["o@b.c"], "digestMinutes": 30 }`, "alerts.email.digestMinutes: 30 is out of range; use 60 (an hour) to 1440 (a day)"},
		{`{ "smtp": "smtp://h", "from": "a@b.c", "to": ["o@b.c"], "digestMinutes": 2000 }`, "alerts.email.digestMinutes: 2000 is out of range"},
		{`{ "smtp": "http://h", "from": "a@b.c", "to": ["o@b.c"] }`, "alerts.email.smtp: must be smtp://host:port (STARTTLS) or smtps://host:port (TLS)"},
		{`{ "smtp": "smtp://h", "from": "nope", "to": ["o@b.c"] }`, `alerts.email.from: "nope" is not an email address`},
		{`{ "smtp": "smtp://h", "from": "a@b.c", "to": [] }`, "alerts.email.to: at least one recipient is required"},
		{`{ "smtp": "smtp://h", "from": "a@b.c", "to": ["o@b.c"], "webhook": "x" }`, `alerts.email: unknown field "webhook"`},
	}
	for _, c := range cases {
		wantError(t, strings.Replace(base, "%s", c.email, 1), Resolver{}, c.want)
	}
}

func TestScopeCipherPreviousKeys(t *testing.T) {
	enc := func(b byte) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32)) }
	a, b, c := enc(1), enc(2), enc(3)
	src := func(extra string) string {
		return `{"auth":{"issuer":"https://auth.example.com","jwks":"https://auth.example.com/jwks.json","scopeCipher":{"alg":"aes-256-gcm","key":"` + a + `"` + extra + `}},"tables":{"t":{"scopes":{"a":true}}}}`
	}
	cfg := mustParse(t, src(`,"previousKeys":["`+b+`","`+c+`"]`))
	prev, err := cfg.Auth.ScopeCipher.PreviousKeyBytes()
	if err != nil || len(prev) != 2 || !bytes.Equal(prev[0], bytes.Repeat([]byte{2}, 32)) {
		t.Fatalf("previous keys = %v %v", prev, err)
	}
	if got := mustParse(t, src(``)).Auth.ScopeCipher.PreviousKeys; len(got) != 0 {
		t.Errorf("previousKeys defaults to none, got %v", got)
	}
	// ${ENV} references work as they do for the current key.
	env := Resolver{LookupEnv: func(k string) (string, bool) { return b, k == "OLD_KEY" }}
	cfg = mustParseWith(t, src(`,"previousKeys":["${OLD_KEY}"]`), env)
	if cfg.Auth.ScopeCipher.PreviousKeys[0] != b {
		t.Errorf("env reference not resolved: %v", cfg.Auth.ScopeCipher.PreviousKeys)
	}
	// previousKeys does not change the hash of any table.
	h1, h2 := mustParse(t, src(``)).Hash(nil), mustParse(t, src(`,"previousKeys":["`+b+`"]`)).Hash(nil)
	if !reflect.DeepEqual(h1, h2) {
		t.Errorf("previousKeys changed the hash: %v vs %v", h1, h2)
	}

	wantError(t, src(`,"previousKeys":[""]`), Resolver{}, "auth.scopeCipher.previousKeys[0]: required")
	wantError(t, src(`,"previousKeys":["`+a+`"]`), Resolver{}, "auth.scopeCipher.previousKeys[0]: is the current key")
	wantError(t, src(`,"previousKeys":["`+b+`","`+b+`"]`), Resolver{}, "auth.scopeCipher.previousKeys[1]: is listed twice")
	wantError(t, src(`,"previousKeys":["c2hvcnQ="]`), Resolver{}, "auth.scopeCipher.previousKeys[0]: must decode to 32 bytes")
	wantError(t, src(`,"previousKeys":["***"]`), Resolver{}, "auth.scopeCipher.previousKeys[0]: is not valid base64")
	wantError(t, src(`,"previousKeys":"x"`), Resolver{}, "previousKeys")
}
