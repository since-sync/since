package pgtext

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// toWire is a decoded value as a device receives it in a pull page and
// sends it back: JSON (NaN and the infinities as the strings pull spells
// them), read with UseNumber as the push handler reads a body.
func toWire(t *testing.T, v any) any {
	t.Helper()
	if f, ok := v.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
		v = FloatText(f)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %#v: %v", v, err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

// Every value of every type, as pull delivers it, comes back through
// FromWire as the value Decode gave: a row sent back untouched is the
// database's row.
func TestFromWireInvertsDecode(t *testing.T) {
	col := func(typ string) config.Column { return config.Column{Type: typ} }
	kind := func(typ string, k config.Kind) config.Column { return config.Column{Type: typ, Kind: k} }
	dom := func(typ, base string) config.Column { return config.Column{Type: typ, Base: base} }
	big40 := "1234567890123456789012345678901234567890"
	for _, c := range []struct {
		col  config.Column
		text string
	}{
		{col("smallint"), "-32768"}, {col("integer"), "42"}, {col("bigint"), "9223372036854775807"},
		{col("bigint"), "9007199254740992"},
		{col("numeric"), "1"}, {col("numeric(10,1)"), "1.0"}, {col("numeric(10,2)"), "1.50"},
		{col("numeric"), big40}, {col("numeric"), "-0.000123"}, {col("numeric"), "1000000000000000"},
		{col("numeric"), "NaN"}, {col("numeric"), "Infinity"}, {col("numeric"), "-Infinity"},
		{col("real"), "0.1"}, {col("real"), "0.33333334"}, {col("real"), "-0"}, {col("real"), "1e+15"},
		{col("real"), "NaN"}, {col("real"), "-Infinity"},
		{col("double precision"), "-0"}, {col("double precision"), "0.1"}, {col("double precision"), "0.12345678901234568"},
		{col("double precision"), "100"}, {col("double precision"), "1e+15"}, {col("double precision"), "4.9495933e+15"},
		{col("double precision"), "9.007199254740992e+15"}, {col("double precision"), "1.7976931348623157e+308"},
		{col("double precision"), "NaN"}, {col("double precision"), "Infinity"}, {col("double precision"), "-Infinity"},
		{kind("money", config.KindNumber), "$1,234.56"}, {kind("money", config.KindNumber), "-$0.50"},
		{col("boolean"), "t"}, {col("boolean"), "f"},
		{col("text"), ""}, {col("text"), "héllo\n"}, {col("character varying(20)"), "Ana"}, {col("character(3)"), "ab "},
		{col("uuid"), "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{col("bytea"), `\x00de5c`}, {col("bytea"), `\x`},
		{col("date"), "2026-10-20"}, {col("date"), "1969-07-20"}, {col("date"), "infinity"}, {col("date"), "-infinity"},
		{col("date"), "0044-03-15 BC"}, {col("date"), "10000-01-01"},
		{col("timestamp without time zone"), "2026-10-17 10:00:00.123456"},
		{col("timestamp without time zone"), "1969-12-31 23:59:59.999999"},
		{col("timestamp without time zone"), "infinity"}, {col("timestamp without time zone"), "0044-03-15 10:00:00 BC"},
		{col("timestamp without time zone"), "10000-01-01 00:00:00"},
		{col("timestamp with time zone"), "2026-10-17 10:00:00.123456+00"},
		{col("timestamp with time zone"), "1965-03-01 00:00:00.000001+00"},
		{col("timestamp with time zone"), "-infinity"}, {col("timestamp with time zone"), "0044-03-15 00:00:00+00 BC"},
		{col("timestamp with time zone"), "10000-01-01 00:00:00+00"},
		{col("time without time zone"), "10:30:00.5"}, {col("time with time zone"), "10:30:00+05:30"},
		{col("interval"), "1 day 02:03:04.5"},
		{col("json"), `{"b": 1, "a": [1.50, 2]}`},
		{col("jsonb"), `{"a": null, "b": {"x": 0.10, "y": 12345678901234567890}}`},
		{col("jsonb"), `null`}, {col("jsonb"), `"x"`}, {col("jsonb"), `12`}, {col("jsonb"), `1.50`}, {col("jsonb"), `true`},
		{col("text[]"), `{a,"b c","d\"e"}`}, {col("mood"), "happy"}, {col("inet"), "10.0.0.1"},
		{col("int4range"), "[1,5)"}, {kind("oid", config.KindNumber), "16384"},
		{dom("posint", "integer"), "5"}, {dom("price", "numeric"), "1.50"},
	} {
		want := Decode([]byte(c.text), false, c.col)
		got, err := FromWire(toWire(t, want), c.col)
		if err != nil {
			t.Errorf("%s %q: %v", c.col.Type, c.text, err)
			continue
		}
		wt, wv := tagValue(want)
		gt, gv := tagValue(got)
		if wt != gt || !bytes.Equal(wv, gv) {
			t.Errorf("%s %q: sent back as %#v, tag %d %q; Decode gave tag %d %q", c.col.Type, c.text, got, gt, gv, wt, wv)
		}
	}
}

// Other spellings of the same value compare as the value the database
// would store.
func TestFromWireCanonicalizes(t *testing.T) {
	col := func(typ string) config.Column { return config.Column{Type: typ} }
	for _, c := range []struct {
		col  config.Column
		sent any
		text string // what Postgres prints after storing it
	}{
		{col("double precision"), json.Number("1000000000000000"), "1e+15"},
		{col("double precision"), json.Number("4949593300000000"), "4.9495933e+15"},
		{col("double precision"), "NaN", "NaN"},
		{col("double precision"), "infinity", "Infinity"},
		{col("double precision"), "12.5", "12.5"},
		{col("real"), json.Number("0.1"), "0.1"},
		{col("real"), json.Number("-230691010"), "-2.3069101e+08"},
		{col("real"), json.Number("-230691000"), "-2.30691e+08"},
		{col("numeric"), json.Number("1e15"), "1000000000000000"},
		{col("numeric"), json.Number("1.5E2"), "150"},
		{col("numeric"), json.Number("-12e-3"), "-0.012"},
		{col("numeric"), json.Number("1234567890123456789012345678901234567890.5"), "1234567890123456789012345678901234567890.5"},
		{col("numeric"), "12.50", "12.50"},
		{col("numeric"), "nan", "NaN"},
		{col("numeric"), "-inf", "-Infinity"},
		{col("integer"), "42", "42"},
		{col("integer"), 42, "42"},
		{col("timestamp with time zone"), "2026-10-17T15:30:00.123456+05:30", "2026-10-17 10:00:00.123456+00"},
		{col("timestamp with time zone"), "2026-10-17 10:00:00.123456", "2026-10-17 10:00:00.123456+00"},
		{col("timestamp without time zone"), "2026-10-17T10:00:00.123456Z", "2026-10-17 10:00:00.123456"},
		{col("uuid"), "{A0EEBC999C0B4EF8BB6D6BB9BD380A11}", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{col("character(3)"), "ab", "ab "},
		{config.Column{Type: "oid", Kind: config.KindNumber}, json.Number("16384"), "16384"},
	} {
		got, err := FromWire(c.sent, c.col)
		if err != nil {
			t.Errorf("%s %v: %v", c.col.Type, c.sent, err)
			continue
		}
		want := Decode([]byte(c.text), false, c.col)
		if version.Of(version.Row{"v": got}) != version.Of(version.Row{"v": want}) {
			t.Errorf("%s %#v: got %#v, want %#v", c.col.Type, c.sent, got, want)
		}
	}
}

// A value that cannot be a value of the column is an error naming the
// type and the forms the column takes, and never quoting what was sent.
func TestFromWireRefuses(t *testing.T) {
	col := func(typ string) config.Column { return config.Column{Type: typ} }
	for _, c := range []struct {
		col    config.Column
		sent   any
		accept string
	}{
		{col("money"), json.Number("1234.56"), "`$1,234.56`"},
		{col("integer"), json.Number("1.5"), "no fraction"},
		{col("integer"), "secret-abc", "no fraction"},
		{col("bigint"), true, "no fraction"},
		{col("numeric"), "secret-abc", "NaN, Infinity or -Infinity"},
		{col("numeric"), json.Number("1e999999999"), "NaN, Infinity or -Infinity"},
		{col("double precision"), json.Number("1e400"), "NaN, Infinity or -Infinity"},
		{col("real"), json.Number("1e39"), "NaN, Infinity or -Infinity"},
		{col("boolean"), "secret-true", "true or false"},
		{col("bytea"), "secret not base64!", "base64"},
		{col("date"), "2026-10-20T00:00:00Z", "YYYY-MM-DD"},
		{col("date"), "secret-yesterday", "YYYY-MM-DD"},
		{col("timestamp with time zone"), "secret-yesterday", "RFC 3339"},
		{col("timestamp without time zone"), json.Number("1760000000"), "RFC 3339"},
		{col("uuid"), "secret-not-a-uuid", "UUID"},
		{col("text"), json.Number("123"), "send a string"},
		{col("character varying(20)"), true, "send a string"},
		{col("text[]"), []any{"a"}, "array literal"},
		{col("time without time zone"), json.Number("10"), "string pull delivered"},
	} {
		_, err := FromWire(c.sent, c.col)
		var we *WireError
		if !errors.As(err, &we) {
			t.Errorf("%s %#v: err %v, want a WireError", c.col.Type, c.sent, err)
			continue
		}
		msg := err.Error()
		if !strings.HasPrefix(msg, c.col.Type+";") || !strings.Contains(msg, c.accept) || strings.Contains(msg, "secret") {
			t.Errorf("%s %#v: %q", c.col.Type, c.sent, msg)
		}
	}
	// NULL fits every column.
	if v, err := FromWire(nil, col("money")); v != nil || err != nil {
		t.Errorf("null = %v %v", v, err)
	}
}

func TestFloatText(t *testing.T) {
	for f, want := range map[float64]string{math.Inf(1): "Infinity", math.Inf(-1): "-Infinity", 1e15: "1e+15", 0.1: "0.1", -2: "-2"} {
		if got := FloatText(f); got != want {
			t.Errorf("FloatText(%v) = %q, want %q", f, got, want)
		}
	}
	if FloatText(math.NaN()) != "NaN" {
		t.Error("NaN")
	}
}

// A real is taken at 64 bits, exactly as Decode takes the stored text:
// every value pull delivers for a real, integral or fractional, comes back
// equal, so pushing it unchanged writes nothing.
func TestFromWireRealRoundTrips(t *testing.T) {
	col := config.Column{Type: "real"}
	seed := rand.Int63()
	rng := rand.New(rand.NewSource(seed))
	for i := range 200 {
		var f float32
		switch i % 4 {
		case 0: // integral, up to the float32 range where integers are exact
			f = float32(rng.Int63n(1<<24) - 1<<23)
		case 1: // integral and rounded to a float32
			f = float32(1<<24 + rng.Int63n(1<<28-1<<24))
		case 2: // fractional
			f = float32(rng.NormFloat64() * math.Pow(10, float64(rng.Intn(16)-8)))
		default: // any finite bit pattern
			for f = math.Float32frombits(rng.Uint32()); math.IsNaN(float64(f)) || math.IsInf(float64(f), 0); {
				f = math.Float32frombits(rng.Uint32())
			}
		}
		// What Postgres prints for the stored real under
		// extra_float_digits = 3: the shortest text that reads back as it.
		text := strconv.FormatFloat(float64(f), 'g', -1, 32)
		stored := Decode([]byte(text), false, col)
		sent := toWire(t, stored)
		got, err := FromWire(sent, col)
		if err != nil {
			t.Fatalf("seed %d: %s sent as %v: %v", seed, text, sent, err)
		}
		if version.Of(version.Row{"v": got}) != version.Of(version.Row{"v": stored}) {
			t.Fatalf("seed %d: real %s pulled as %v pushed back as %#v; want %#v", seed, text, sent, got, stored)
		}
	}
}

// More precision than real holds is not rounded on the way in: the value
// differs from the stored one, push writes it, and the database keeps the
// float32 nearest it (push returns the stored text).
func TestFromWireRealKeepsPrecision(t *testing.T) {
	col := config.Column{Type: "real"}
	got, err := FromWire(json.Number("0.333333333333"), col)
	if err != nil {
		t.Fatal(err)
	}
	if got != 0.333333333333 {
		t.Errorf("got %#v, want the value sent", got)
	}
	if version.Of(version.Row{"v": got}) == version.Of(version.Row{"v": Decode([]byte("0.33333334"), false, col)}) {
		t.Error("a value with more precision than real compared equal to the stored one; push would not write it")
	}
}
