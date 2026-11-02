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
