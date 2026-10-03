package version

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"strings"
	"testing"
	"time"
)

func TestDeterministic(t *testing.T) {
	a := Row{"id": int64(41), "status": "open", "qty": 10, "active": true}
	b := Row{"active": true, "qty": int32(10), "status": "open", "id": 41}
	if Of(a) != Of(b) {
		t.Errorf("column order and integer width must not matter:\n%s\n%s", Of(a), Of(b))
	}
	if !strings.HasPrefix(Of(a), Prefix) || len(Of(a)) != len(Prefix)+32 {
		t.Errorf("version shape = %q", Of(a))
	}
}

func TestValueChangesVersion(t *testing.T) {
	base := Row{"id": 1, "status": "open", "notes": ""}
	for name, changed := range map[string]Row{
		"status":        {"id": 1, "status": "done", "notes": ""},
		"notes":         {"id": 1, "status": "open", "notes": "x"},
		"null vs empty": {"id": 1, "status": "open", "notes": nil},
		"extra column":  {"id": 1, "status": "open", "notes": "", "x": 1},
	} {
		if Of(base) == Of(changed) {
			t.Errorf("%s: version did not change", name)
		}
	}
}

func TestNumbersAcrossDrivers(t *testing.T) {
	// The same NUMERIC/float/integer value arrives differently from
	// different drivers and must hash the same.
	same := []Row{
		{"v": 10},
		{"v": int64(10)},
		{"v": float64(10)},
		{"v": json.Number("10")},
		{"v": json.Number("10.00")},
		{"v": big.NewInt(10)},
		{"v": big.NewRat(10, 1)},
	}
	for i := 1; i < len(same); i++ {
		if Of(same[0]) != Of(same[i]) {
			t.Errorf("row %d (%T) hashes differently from int 10", i, same[i]["v"])
		}
	}
	fracs := []Row{{"v": 0.5}, {"v": json.Number("0.50")}, {"v": json.Number(".5")}, {"v": big.NewRat(1, 2)}}
	for i := 1; i < len(fracs); i++ {
		if Of(fracs[0]) != Of(fracs[i]) {
			t.Errorf("fraction row %d (%T %v) hashes differently from 0.5", i, fracs[i]["v"], fracs[i]["v"])
		}
	}
	if Of(Row{"v": json.Number("-0")}) != Of(Row{"v": 0}) {
		t.Error("-0 and 0 must agree")
	}
	if Of(Row{"v": 10}) == Of(Row{"v": "10"}) {
		t.Error("the integer 10 and the string \"10\" are different values")
	}
}

func TestTimes(t *testing.T) {
	ny, _ := time.LoadLocation("America/New_York")
	utc := time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)
	local := utc.In(ny)
	if Of(Row{"t": utc}) != Of(Row{"t": local}) {
		t.Error("the same instant in different zones must hash the same")
	}
	if Of(Row{"t": utc}) == Of(Row{"t": utc.Add(time.Nanosecond)}) {
		t.Error("nanosecond precision must be preserved")
	}
	var nilT *time.Time
	if Of(Row{"t": nilT}) != Of(Row{"t": nil}) {
		t.Error("nil *time.Time is NULL")
	}
}

func TestJSONColumns(t *testing.T) {
	a := Row{"j": map[string]any{"b": 1.0, "a": []any{true, "x"}}}
	b := Row{"j": map[string]any{"a": []any{true, "x"}, "b": 1.0}}
	if Of(a) != Of(b) {
		t.Error("JSON object key order must not matter")
	}
	c := Row{"j": map[string]any{"a": []any{"x", true}, "b": 1.0}}
	if Of(a) == Of(c) {
		t.Error("JSON array order matters")
	}
}

func TestCanonicalLayoutIsStable(t *testing.T) {
	// A fixed vector other implementations (the SDK) can check against.
	// Changing it is a protocol change.
	row := Row{"id": 7, "name": "Ana", "ok": true, "none": nil}
	want := "000000026964020000000137000000046e616d650400000003416e6100000004" +
		"6e6f6e65000000000000000002" + "6f6b" + "010000000131"
	got := hexOf(Canonical(row))
	if got != want {
		t.Errorf("canonical layout changed:\n got %s\nwant %s", got, want)
	}
	if v := Of(row); v != "h:"+shaPrefix(Canonical(row)) {
		t.Errorf("version = %q", v)
	}
}

func TestDiff(t *testing.T) {
	a := Row{"id": 1, "status": "open", "qty": 10, "notes": ""}
	b := Row{"id": 1, "status": "blocked", "qty": json.Number("10.0"), "notes": "", "extra": 1}
	if got := strings.Join(Diff(a, b), ","); got != "extra,status" {
		t.Errorf("diff = %q", got)
	}
	if len(Diff(a, a)) != 0 {
		t.Error("a row has no diff with itself")
	}
}

func hexOf(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, 0, 2*len(b))
	for _, c := range b {
		out = append(out, digits[c>>4], digits[c&15])
	}
	return string(out)
}

func shaPrefix(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}
