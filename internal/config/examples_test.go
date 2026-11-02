package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// shippedConfigs lists every since.json the repository ships.
func shippedConfigs(t *testing.T) []string {
	t.Helper()
	var all []string
	for _, pat := range []string{"../../examples/*/since.json", "../../examples/since.json", "../../dev/*/since.json"} {
		m, err := filepath.Glob(pat)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, m...)
	}
	if len(all) == 0 {
		t.Fatal("no shipped example configs found")
	}
	return all
}

// stripLineComments removes whole-line // comments, which the loader allows
// and plain JSON does not.
func stripLineComments(src []byte) []byte {
	var out []string
	for _, l := range strings.Split(string(src), "\n") {
		if strings.HasPrefix(strings.TrimSpace(l), "//") {
			continue
		}
		out = append(out, l)
	}
	return []byte(strings.Join(out, "\n"))
}

// TestShippedExamplesAgreeWithSchema checks every shipped config through the
// loader and against the structural rules of schema.json, so the two cannot
// drift. No JSON schema validator is vendored, so the rules are checked
// directly: the top-level keys, and the rule that a table declares scopes or
// scopeFk unless defaults.scopes is set.
func TestShippedExamplesAgreeWithSchema(t *testing.T) {
	var schema struct {
		Properties map[string]json.RawMessage `json:"properties"`
		Defs       struct {
			Table struct {
				Required   []string                   `json:"required"`
				OneOf      []json.RawMessage          `json:"oneOf"`
				Properties map[string]json.RawMessage `json:"properties"`
			} `json:"table"`
		} `json:"$defs"`
		Else struct {
			Properties struct {
				Tables struct {
					AdditionalProperties struct {
						AnyOf []struct {
							Required []string `json:"required"`
						} `json:"anyOf"`
					} `json:"additionalProperties"`
				} `json:"tables"`
			} `json:"properties"`
		} `json:"else"`
	}
	if err := json.Unmarshal(Schema(), &schema); err != nil {
		t.Fatal(err)
	}
	if len(schema.Defs.Table.Required) != 0 || len(schema.Defs.Table.OneOf) != 0 {
		t.Error("schema.json must not require scopes or scopeFk on every table: defaults.scopes supplies them")
	}
	needs := map[string]bool{}
	for _, a := range schema.Else.Properties.Tables.AdditionalProperties.AnyOf {
		for _, r := range a.Required {
			needs[r] = true
		}
	}
	if !needs["scopes"] || !needs["scopeFk"] {
		t.Fatal("schema.json must require scopes or scopeFk per table when defaults.scopes is absent")
	}

	env := Resolver{
		LookupEnv: func(string) (string, bool) { return strings.Repeat("x", 48), true },
		ReadFile: func(name string) ([]byte, error) {
			if b, err := os.ReadFile(name); err == nil {
				return b, nil
			}
			return []byte("https://example.test/jwks.json"), nil
		},
	}
	for _, path := range shippedConfigs(t) {
		path := path
		t.Run(path, func(t *testing.T) {
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			env.BaseDir = filepath.Dir(path)
			env.ReadFile = withBase(env.ReadFile, env.BaseDir)
			if _, err := Parse(src, env); err != nil {
				t.Fatalf("loader rejects %s: %v", path, err)
			}
			var raw struct {
				Defaults struct {
					Scopes map[string]json.RawMessage `json:"scopes"`
				} `json:"defaults"`
				Tables map[string]map[string]json.RawMessage `json:"tables"`
			}
			if err := json.Unmarshal(stripLineComments(src), &raw); err != nil {
				t.Fatal(err)
			}
			var top map[string]json.RawMessage
			if err := json.Unmarshal(stripLineComments(src), &top); err != nil {
				t.Fatal(err)
			}
			for k := range top {
				if _, ok := schema.Properties[k]; !ok && k != "$schema" {
					t.Errorf("%s: top-level key %q is not in schema.json", path, k)
				}
			}
			for name, tbl := range raw.Tables {
				for k := range tbl {
					if _, ok := schema.Defs.Table.Properties[k]; !ok {
						t.Errorf("%s: tables.%s.%s is not in schema.json", path, name, k)
					}
				}
				_, hasScopes := tbl["scopes"]
				_, hasFk := tbl["scopeFk"]
				if hasScopes && hasFk {
					t.Errorf("%s: tables.%s declares both scopes and scopeFk", path, name)
				}
				if len(raw.Defaults.Scopes) == 0 && !hasScopes && !hasFk {
					t.Errorf("%s: tables.%s has no scopes, scopeFk or defaults.scopes, yet the loader accepted it", path, name)
				}
			}
		})
	}
}

func withBase(read func(string) ([]byte, error), base string) func(string) ([]byte, error) {
	return func(name string) ([]byte, error) {
		if !filepath.IsAbs(name) {
			name = filepath.Join(base, name)
		}
		return read(name)
	}
}
