package engine

import (
	"encoding/json"
	"testing"
	"time"
)

func TestAsString(t *testing.T) {
	ts := time.Date(2026, 10, 12, 8, 0, 0, 0, time.FixedZone("PDT", -7*3600))
	for _, c := range []struct {
		in   any
		want string
	}{
		{nil, ""}, {"x", "x"}, {json.Number("1.50"), "1.50"}, {3.0, "3"}, {2.5, "2.5"},
		{ts, "2026-10-12T15:00:00Z"}, {true, "true"},
	} {
		if got := asString(c.in); got != c.want {
			t.Errorf("asString(%#v) = %q, want %q", c.in, got, c.want)
		}
	}
}

// timeAt reads the row's timestamp as an instant, from a column or a key
// inside a json column, and nothing else counts as a time.
func TestTimeAt(t *testing.T) {
	ts := time.Date(2026, 10, 12, 9, 0, 0, 500_000_000, time.UTC)
	row := map[string]any{
		"at": ts, "text": "2026-10-12T03:30:00-07:00", "day": "2026-10-12",
		"meta": map[string]any{"edited": "2026-10-12T09:00:00Z", "n": 5}, "num": json.Number("1760000000"), "none": nil,
	}
	for _, c := range []struct {
		col  string
		want time.Time
		ok   bool
	}{
		{"at", ts, true},
		{"text", time.Date(2026, 10, 12, 10, 30, 0, 0, time.UTC), true},
		{"day", time.Date(2026, 10, 12, 0, 0, 0, 0, time.UTC), true},
		{"meta.edited", time.Date(2026, 10, 12, 9, 0, 0, 0, time.UTC), true},
		{"meta.n", time.Time{}, false},
		{"num", time.Time{}, false},
		{"none", time.Time{}, false},
		{"missing", time.Time{}, false},
	} {
		got, ok := timeAt(row, c.col)
		if ok != c.ok || !got.Equal(c.want) {
			t.Errorf("timeAt(%q) = %v %v, want %v %v", c.col, got, ok, c.want, c.ok)
		}
	}
}
