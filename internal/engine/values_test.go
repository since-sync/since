package engine

import (
	"encoding/json"
	"testing"
	"time"
)

func TestToFloat(t *testing.T) {
	for _, c := range []struct {
		in   any
		want float64
		ok   bool
	}{
		{42, 42, true}, {int64(-7), -7, true}, {3.5, 3.5, true}, {float32(2), 2, true},
		{json.Number("10.25"), 10.25, true}, {"12.5", 12.5, true}, {" 8 ", 8, true},
		{"12abc", 0, false}, {"", 0, false}, {"abc", 0, false}, {true, 0, false}, {nil, 0, false},
	} {
		got, ok := toFloat(c.in)
		if ok != c.ok || (ok && got != c.want) {
			t.Errorf("toFloat(%#v) = %v %v, want %v %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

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

func TestLaterThan(t *testing.T) {
	for _, c := range []struct {
		a, b      string
		after, ok bool
	}{
		{"2026-10-12T10:00:00Z", "2026-10-12T09:00:00Z", true, true},
		{"2026-10-12T09:00:00Z", "2026-10-12T10:00:00Z", false, true},
		{"2026-10-12T09:00:00Z", "2026-10-12T09:00:00Z", false, true}, // equal is not later
		{"2026-10-12T03:30:00-07:00", "2026-10-12T09:00:00Z", true, true},
		{"2026-10-12T09:00:00.500Z", "2026-10-12T09:00:00Z", true, true},
		// Date-only and zone-less timestamps, common in brownfield columns.
		{"2026-10-12", "2026-10-11", true, true},
		{"2026-10-11", "2026-10-12", false, true},
		{"2026-10-12 09:00:00", "2026-10-12 08:59:59", true, true},
		{"2026-10-12T09:00:00", "2026-10-12T08:00:00", true, true},
		// Numbers: epoch seconds or a counter.
		{"1760000001", "1760000000", true, true},
		{"5", "12", false, true},
		// Mixed or unreadable: not comparable.
		{"2026-10-12", "12", false, false},
		{"soon", "later", false, false},
	} {
		after, ok := laterThan(c.a, c.b)
		if after != c.after || ok != c.ok {
			t.Errorf("laterThan(%q, %q) = %v %v, want %v %v", c.a, c.b, after, ok, c.after, c.ok)
		}
	}
}

func TestPick(t *testing.T) {
	t9 := time.Date(2026, 10, 12, 9, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name      string
		cur, your any
		max       bool
		want      any
		ok        bool
	}{
		{"max number, device higher", json.Number("10"), json.Number("12"), true, json.Number("12"), true},
		{"max number, server higher", json.Number("10"), 8.0, true, json.Number("10"), true},
		{"min number", json.Number("10"), 8.0, false, 8.0, true},
		{"max time, device later", t9, "2026-10-12T10:00:00Z", true, t9.Add(time.Hour), true},
		{"max time, server later", t9, "2026-10-12T08:00:00Z", true, t9, true},
		{"min time, device earlier", t9, "2026-10-12T08:00:00Z", false, t9.Add(-time.Hour), true},
		{"time against a date", t9, "2026-10-13", true, time.Date(2026, 10, 13, 0, 0, 0, 0, time.UTC), true},
		{"time against garbage", t9, "nope", true, nil, false},
		{"number against garbage", json.Number("1"), "x", true, nil, false},
	} {
		got, ok := pick(c.cur, c.your, c.max)
		if ok != c.ok {
			t.Errorf("%s: ok = %v", c.name, ok)
			continue
		}
		if !ok {
			continue
		}
		if gt, isT := got.(time.Time); isT {
			if !gt.Equal(c.want.(time.Time)) {
				t.Errorf("%s: got %v, want %v", c.name, gt, c.want)
			}
			continue
		}
		if !sameValue(got, c.want) {
			t.Errorf("%s: got %#v, want %#v", c.name, got, c.want)
		}
	}
}

func TestAddDeltaIsExact(t *testing.T) {
	for _, c := range []struct {
		cur, yours, prev any
		want             string
	}{
		{json.Number("13"), json.Number("15"), json.Number("10"), "18"},
		{json.Number("12.25"), json.Number("10.30"), json.Number("10.10"), "12.45"},
		{json.Number("0.1"), json.Number("0.3"), json.Number("0.1"), "0.3"},
		{json.Number("100"), json.Number("97"), json.Number("100"), "97"},
		{json.Number("5"), json.Number("2"), json.Number("10"), "-3"},
		{json.Number("1.005"), json.Number("2.5"), json.Number("2"), "1.505"},
		{13.0, 15.0, 10.0, "18"},
	} {
		got, ok := addDelta(c.cur, c.yours, c.prev)
		if !ok || asString(got) != c.want {
			t.Errorf("addDelta(%v, %v, %v) = %v %v, want %s", c.cur, c.yours, c.prev, got, ok, c.want)
		}
	}
	if _, ok := addDelta(json.Number("1"), "x", json.Number("1")); ok {
		t.Error("a non-number cannot be summed")
	}
}
