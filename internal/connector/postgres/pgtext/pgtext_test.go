package pgtext

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// tagValue is the tag and value bytes a one-column row encodes v as.
func tagValue(v any) (byte, []byte) {
	c := version.Canonical(version.Row{"v": v})
	// u32 len("v") | "v" | tag | u32 len(value) | value
	return c[5], c[10:]
}

// Every row of the type table in docs/design/spec-version.md, with the
// text Postgres prints under the pinned session settings.
func TestDecodeTypeTable(t *testing.T) {
	col := func(typ string) config.Column { return config.Column{Type: typ} }
	dom := func(typ, base string) config.Column { return config.Column{Type: typ, Base: base} }
	for _, c := range []struct {
		col  config.Column
		text string
		tag  byte
		want string
	}{
		{col("smallint"), "-32768", 2, "-32768"},
		{col("integer"), "42", 2, "42"},
		{col("integer"), "0", 2, "0"},
		{col("bigint"), "9223372036854775807", 2, "9223372036854775807"},

		{col("numeric"), "1", 2, "1"},
		{col("numeric(10,1)"), "1.0", 2, "1"},
		{col("numeric(10,2)"), "1.50", 3, "1.5"},
		{col("numeric(10,2)"), "10.00", 2, "10"},
		{col("numeric(10,2)"), "0.50", 3, "0.5"},
		{col("numeric(10,2)"), "-0.50", 3, "-0.5"},
		{col("numeric"), "1234567890123456789012345678901234567890", 2, "1234567890123456789012345678901234567890"},
		{col("numeric"), "12345678901234567890.123456789012345678900", 3, "12345678901234567890.1234567890123456789"},
		{col("numeric"), "NaN", 4, "NaN"},
		{col("numeric"), "Infinity", 4, "Infinity"},
		{col("numeric"), "-Infinity", 4, "-Infinity"},

		{col("real"), "0.1", 3, "0.1"},
		{col("real"), "0.33333334", 3, "0.33333334"},
		{col("real"), "100", 2, "100"},
		{col("double precision"), "-0", 2, "0"},
		{col("double precision"), "0.1", 3, "0.1"},
		{col("double precision"), "12.5", 3, "12.5"},
		{col("double precision"), "100000000000000", 2, "100000000000000"},
		{col("double precision"), "1e+15", 3, "1e+15"},
		{col("double precision"), "1.7976931348623157e+308", 3, "1.7976931348623157e+308"},
		{col("double precision"), "NaN", 3, "NaN"},
		{col("double precision"), "Infinity", 3, "Infinity"},
		{col("double precision"), "-Infinity", 3, "-Infinity"},

		{col("money"), "$1,234.56", 4, "$1,234.56"},
		{col("money"), "-$0.50", 4, "-$0.50"},

		{col("boolean"), "t", 1, "1"},
		{col("boolean"), "f", 1, "0"},

		{col("text"), "", 4, ""},
		{col("text"), "héllo\n", 4, "héllo\n"},
		{col("character varying(20)"), "Ana", 4, "Ana"},
		{col("character(3)"), "ab ", 4, "ab "},
		{col("uuid"), "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", 4, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},

		{col("bytea"), `\x00de5c`, 5, "\x00\xde\x5c"},
		{col("bytea"), `\x`, 5, ""},

		{col("date"), "2026-10-20", 6, "2026-10-20T00:00:00Z"},
		{col("date"), "1969-07-20", 6, "1969-07-20T00:00:00Z"},
		{col("date"), "infinity", 4, "infinity"},
		{col("timestamp without time zone"), "2026-10-17 10:00:00", 6, "2026-10-17T10:00:00Z"},
		{col("timestamp(6) without time zone"), "2026-10-17 10:00:00.1234", 6, "2026-10-17T10:00:00.1234Z"},
		{col("timestamp without time zone"), "1969-12-31 23:59:59.999999", 6, "1969-12-31T23:59:59.999999Z"},
		{col("timestamp with time zone"), "2026-10-17 10:00:00.123456+00", 6, "2026-10-17T10:00:00.123456Z"},
		{col("timestamp with time zone"), "1901-01-01 00:00:00.000001+00", 6, "1901-01-01T00:00:00.000001Z"},
		{col("timestamp with time zone"), "2026-10-17 15:30:00+05:30", 6, "2026-10-17T10:00:00Z"},
		{col("timestamp with time zone"), "-infinity", 4, "-infinity"},
		{col("timestamp with time zone"), "0044-03-15 00:00:00+00 BC", 4, "0044-03-15 00:00:00+00 BC"},

		{col("time without time zone"), "10:30:00.5", 4, "10:30:00.5"},
		{col("time without time zone"), "24:00:00", 4, "24:00:00"},
		{col("time with time zone"), "10:30:00+05:30", 4, "10:30:00+05:30"},
		{col("interval"), "1 day 02:03:04", 4, "1 day 02:03:04"},
		{col("interval"), "-1 years -2 mons", 4, "-1 years -2 mons"},

		{col("jsonb"), `{"b": 1, "a": [1.50, 2]}`, 7, `{"a":[1.5,2],"b":1}`},
		{col("json"), `{ "z" : {"y": 12345678901234567890, "x": 0.10} , "a": null }`, 7, `{"a":null,"z":{"x":0.1,"y":12345678901234567890}}`},

		{col("text[]"), `{a,"b c","d\"e"}`, 4, `{a,"b c","d\"e"}`},
		{col("numeric(10,2)[]"), `{1.00,NULL}`, 4, `{1.00,NULL}`},
		{col("integer[]"), `{1,2}`, 4, `{1,2}`},
		{col("mood"), "happy", 4, "happy"},
		{col("inet"), "10.0.0.1", 4, "10.0.0.1"},
		{col("cidr"), "10.0.0.0/8", 4, "10.0.0.0/8"},
		{col("macaddr"), "08:00:2b:01:02:03", 4, "08:00:2b:01:02:03"},
		{col("bit(4)"), "1010", 4, "1010"},
		{col("int4range"), "[1,5)", 4, "[1,5)"},
		{col("point"), "(1,2)", 4, "(1,2)"},
		{col("xml"), "<a>1</a>", 4, "<a>1</a>"},
		{col("tsvector"), "'cat':1", 4, "'cat':1"},
		{col("oid"), "16384", 4, "16384"},

		{dom("posint", "integer"), "5", 2, "5"},
		{dom("price", "numeric"), "1.50", 3, "1.5"},
		{dom("flag", "boolean"), "t", 1, "1"},
		{dom("at", "timestamp with time zone"), "2026-10-17 10:00:00+00", 6, "2026-10-17T10:00:00Z"},
	} {
		tag, got := tagValue(Decode([]byte(c.text), false, c.col))
		if tag != c.tag || string(got) != c.want {
			t.Errorf("%s %q: tag %d %q, want tag %d %q", c.col.Type, c.text, tag, got, c.tag, c.want)
		}
	}
}

// A json or jsonb value that is a scalar, not an object or array, decodes
// to the scalar, which the encoder writes under the scalar's own tag, so
// the jsonb value null hashes as SQL NULL does. The type table says tag 7
// for every json value; writing a scalar under tag 7 with its numbers
// exact needs a change in internal/version, whose layout this step keeps.
// This pins today's behavior so a change to it is deliberate.
func TestDecodeJSONScalars(t *testing.T) {
	j := config.Column{Type: "jsonb"}
	for _, c := range []struct {
		text string
		tag  byte
		want string
	}{
		{`"just a string"`, 4, "just a string"},
		{`12.50`, 3, "12.5"},
		{`true`, 1, "1"},
		{`null`, 0, ""},
	} {
		tag, got := tagValue(Decode([]byte(c.text), false, j))
		if tag != c.tag || string(got) != c.want {
			t.Errorf("%s: tag %d %q, want tag %d %q", c.text, tag, got, c.tag, c.want)
		}
	}
}

// NULL is tag 0 whatever the type, and an empty string is not NULL.
func TestDecodeNull(t *testing.T) {
	for _, typ := range []string{"text", "integer", "jsonb", "bytea", "timestamp with time zone"} {
		if v := Decode(nil, true, config.Column{Type: typ}); v != nil {
			t.Errorf("%s NULL decoded to %v", typ, v)
		}
	}
	tag, val := tagValue(Decode([]byte{}, false, config.Column{Type: "text"}))
	if tag != 4 || len(val) != 0 {
		t.Errorf("empty string: tag %d %q", tag, val)
	}
}

// The escape form must not be hex decoded, the mistake a bare TrimPrefix
// invites: the escaped bytes "abcd" are four, not two, while a doubled
// backslash and a backslash-octal escape are one byte each.
func TestDecodeByteaForms(t *testing.T) {
	by := config.Column{Type: "bytea"}
	for _, c := range []struct {
		text string
		want []byte
	}{
		{`\xdeadbeef`, []byte{0xde, 0xad, 0xbe, 0xef}},
		{`\x`, nil},
		{"abcd", []byte("abcd")},
		{`a\\b`, []byte(`a\b`)},
		{`\000\336\134`, []byte{0x00, 0xde, 0x5c}},
		{`ab\177cd`, []byte{'a', 'b', 0x7f, 'c', 'd'}},
	} {
		got, ok := Decode([]byte(c.text), false, by).([]byte)
		if !ok || !bytes.Equal(got, c.want) {
			t.Errorf("%q decoded to %v, want %v", c.text, got, c.want)
		}
	}
}

// The v1 vector of docs/reference/api/version.md, built from Postgres text.
func TestSpecVector(t *testing.T) {
	cols := map[string]config.Column{
		"id": {Type: "integer"}, "name": {Type: "text"}, "ok": {Type: "boolean"}, "none": {Type: "text"},
	}
	row := version.Row{
		"id":   Decode([]byte("7"), false, cols["id"]),
		"name": Decode([]byte("Ana"), false, cols["name"]),
		"ok":   Decode([]byte("t"), false, cols["ok"]),
		"none": Decode(nil, true, cols["none"]),
	}
	want := strings.Join([]string{
		"00000002", "6964", "02", "00000001", "37",
		"00000004", "6e616d65", "04", "00000003", "416e61",
		"00000004", "6e6f6e65", "00", "00000000",
		"00000002", "6f6b", "01", "00000001", "31",
	}, "")
	if got := hex.EncodeToString(version.Canonical(row)); got != want {
		t.Errorf("canonical bytes\n got %s\nwant %s", got, want)
	}
}

func TestTypeName(t *testing.T) {
	for in, want := range map[string]string{
		"numeric(10,2)":                  "numeric",
		"character varying(20)":          "character varying",
		"timestamp(3) with time zone":    "timestamp with time zone",
		"timestamp(3) without time zone": "timestamp without time zone",
		"numeric(10,2)[]":                "numeric[]",
		"text":                           "text",
	} {
		if got := TypeName(config.Column{Type: in}); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
	if got := TypeName(config.Column{Type: "price", Base: "numeric(12,2)"}); got != "numeric" {
		t.Errorf("domain: %q", got)
	}
}

func TestOptionsAndCheck(t *testing.T) {
	want := "-c DateStyle=ISO -c TimeZone=UTC -c IntervalStyle=postgres -c extra_float_digits=3 -c lc_monetary=C -c bytea_output=hex -c client_encoding=UTF8"
	if got := Options(); got != want {
		t.Errorf("Options() = %q", got)
	}
	good := []string{"ISO, MDY", "UTC", "postgres", "3", "C", "hex", "UTF8"}
	if err := Check(good); err != nil {
		t.Errorf("good settings: %v", err)
	}
	good[0] = "ISO"
	if err := Check(good); err != nil {
		t.Errorf("DateStyle ISO alone: %v", err)
	}
	bad := []string{"SQL, DMY", "Asia/Kolkata", "postgres", "0", "C", "hex", "UTF8"}
	err := Check(bad)
	if err == nil {
		t.Fatal("non-default settings must fail the check")
	}
	for _, name := range []string{"DateStyle", "TimeZone", "extra_float_digits"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("the error must name %s: %v", name, err)
		}
	}
	if strings.Contains(err.Error(), "IntervalStyle") {
		t.Errorf("a setting that took must not be named: %v", err)
	}
}
