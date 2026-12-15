package sqlval_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
	"github.com/since-sync/since/internal/version"
)

func TestTypeName(t *testing.T) {
	for in, want := range map[string]string{
		"decimal(5,2)": "decimal", "NVARCHAR(MAX)": "nvarchar", "int": "int",
		"timestamp": "rowversion", "rowversion": "rowversion", " datetime2(7) ": "datetime2",
	} {
		if got := sqlval.TypeName(in); got != want {
			t.Errorf("TypeName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSupported(t *testing.T) {
	for _, typ := range []string{"sql_variant", "geometry", "geography", "hierarchyid", "my_clr_type"} {
		if err := sqlval.Supported(typ); !errors.Is(err, sqlval.ErrUnsupported) {
			t.Errorf("Supported(%s) = %v", typ, err)
		}
	}
	for _, typ := range []string{"int", "nvarchar(max)", "datetimeoffset(7)", "timestamp", "json"} {
		if err := sqlval.Supported(typ); err != nil {
			t.Errorf("Supported(%s) = %v", typ, err)
		}
	}
}

// A row leaves its rowversion column out and names the column of a value
// that does not fit its type.
func TestRow(t *testing.T) {
	row, err := sqlval.Row(map[string]any{"id": int64(1), "rv": []byte{0, 0, 0, 0, 0, 0, 0, 9}, "name": "a"},
		map[string]string{"id": "int", "rv": "timestamp", "name": "nvarchar(10)"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(row, version.Row{"id": int64(1), "name": "a"}) {
		t.Errorf("row = %v", row)
	}
	if _, err := sqlval.Row(map[string]any{"id": "x"}, map[string]string{"id": "int"}); err == nil || !strings.Contains(err.Error(), "column id") {
		t.Errorf("a string for an int column = %v", err)
	}
	if _, err := sqlval.Row(map[string]any{"g": []byte{1}}, map[string]string{"g": "geography"}); !errors.Is(err, sqlval.ErrUnsupported) {
		t.Errorf("geography = %v", err)
	}
}

// Every reduced value is already its wire form; JSON encoding gives the
// client guide's forms.
func TestToWire(t *testing.T) {
	for _, c := range []struct {
		typ  string
		in   any
		want string
	}{
		{"decimal(5,2)", []byte("1.50"), `1.50`},
		{"money", []byte("12.3400"), `12.3400`},
		{"uniqueidentifier", []byte{0x99, 0xbc, 0xee, 0xa0, 0x0b, 0x9c, 0xf8, 0x4e, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}, `"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"`},
		{"varbinary(3)", []byte{0x00, 0xde, 0x5c}, `"AN5c"`},
		{"date", time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC), `"2026-10-20"`},
		{"datetimeoffset", time.Date(2026, 10, 17, 15, 30, 0, 0, time.FixedZone("", 5*3600+1800)), `"2026-10-17T10:00:00Z"`},
		{"datetime2(7)", time.Date(2026, 10, 17, 10, 0, 0, 123456700, time.UTC), `"2026-10-17T10:00:00.1234567Z"`},
		{"time(7)", time.Date(1, 1, 1, 10, 30, 0, 500000000, time.UTC), `"10:30:00.5"`},
		{"bit", true, `true`},
		{"real", float32(0.1), `0.1`},
	} {
		h, err := sqlval.Value(c.in, c.typ)
		if err != nil {
			t.Fatalf("%s: %v", c.typ, err)
		}
		b, err := json.Marshal(sqlval.ToWire(h))
		if err != nil || string(b) != c.want {
			t.Errorf("%s: wire %s %v, want %s", c.typ, b, err, c.want)
		}
	}
}

// What pull delivered, pushed back unchanged, is the value the database
// row reduces to: FromWire of the wire form equals Value of the stored
// value, so nothing is written.
func TestFromWireRoundTrip(t *testing.T) {
	for _, c := range []struct {
		typ    string
		stored any
	}{
		{"int", int64(42)}, {"tinyint", int64(255)}, {"bigint", int64(-9223372036854775808)},
		{"bit", false}, {"decimal(5,2)", []byte("1.50")}, {"decimal(38,0)", []byte("12345678901234567890123456789012345678")},
		{"money", []byte("-12.3400")}, {"real", float32(0.33333334)}, {"float", 0.1},
		{"nvarchar(10)", "héllo"}, {"nchar(3)", "ab "}, {"varchar(max)", ""},
		{"uniqueidentifier", []byte{0x99, 0xbc, 0xee, 0xa0, 0x0b, 0x9c, 0xf8, 0x4e, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}},
		{"varbinary(10)", []byte{0x00, 0xde, 0x5c}}, {"binary(4)", []byte{0x00, 0xde, 0x5c, 0x00}},
		{"date", time.Date(1969, 7, 20, 0, 0, 0, 0, time.UTC)},
		{"datetime2(7)", time.Date(2026, 10, 17, 10, 0, 0, 123456700, time.UTC)},
		{"datetime", time.Date(2026, 10, 17, 10, 0, 0, 123000000, time.UTC)},
		{"datetimeoffset(7)", time.Date(2026, 10, 17, 15, 30, 0, 100, time.FixedZone("", 19800))},
		{"time(7)", time.Date(1, 1, 1, 23, 59, 59, 999999900, time.UTC)},
		{"time(0)", time.Date(1, 1, 1, 8, 5, 9, 0, time.UTC)},
		{"json", `{"a": [1.50, 12345678901234567890], "b": null}`},
	} {
		h, err := sqlval.Value(c.stored, c.typ)
		if err != nil {
			t.Fatalf("%s: %v", c.typ, err)
		}
		b, err := json.Marshal(sqlval.ToWire(h))
		if err != nil {
			t.Fatal(err)
		}
		dec := json.NewDecoder(strings.NewReader(string(b)))
		dec.UseNumber()
		var wire any
		if err := dec.Decode(&wire); err != nil {
			t.Fatal(err)
		}
		back, err := sqlval.FromWire(wire, config.Column{Type: c.typ})
		if err != nil {
			t.Fatalf("%s: FromWire(%s): %v", c.typ, b, err)
		}
		if version.Of(version.Row{"v": back}) != version.Of(version.Row{"v": h}) {
			t.Errorf("%s: %s came back as %#v, stored %#v", c.typ, b, back, h)
		}
	}
}

func TestFromWireForms(t *testing.T) {
	num := func(s string) json.Number { return json.Number(s) }
	for _, c := range []struct {
		typ  string
		in   any
		want any
	}{
		{"int", num("7"), int64(7)},
		{"int", "7", int64(7)},
		{"int", 7, int64(7)},
		{"decimal(10,2)", num("1.5e2"), json.Number("150")},
		{"decimal(10,2)", "+12.30", json.Number("12.30")},
		{"decimal(38,20)", num("-1e-3"), json.Number("-0.001")},
		{"float", num("1e15"), 1e15},
		{"nchar(4)", "ab", "ab  "},
		{"char", "a", "a"},
		{"uniqueidentifier", "{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{"binary(4)", "AN5c", []byte{0x00, 0xde, 0x5c, 0x00}},
		{"date", "2026-10-20", version.Date(time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC))},
		{"datetime2", "2026-10-17T12:00:00+02:00", time.Date(2026, 10, 17, 10, 0, 0, 0, time.UTC)},
		{"datetime2", "2026-10-17 10:00:00.5", time.Date(2026, 10, 17, 10, 0, 0, 500000000, time.UTC)},
		{"datetimeoffset", "2026-10-17T15:30:00+05:30", time.Date(2026, 10, 17, 10, 0, 0, 0, time.UTC)},
		{"time(7)", "09:30", "09:30:00"},
		{"time(7)", "09:30:00.1234560", "09:30:00.123456"},
		{"bit", true, true},
		{"json", map[string]any{"a": num("1")}, map[string]any{"a": num("1")}},
	} {
		got, err := sqlval.FromWire(c.in, config.Column{Type: c.typ})
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("FromWire(%#v, %s) = %#v %v, want %#v", c.in, c.typ, got, err, c.want)
		}
	}
}

func TestFromWireRefusals(t *testing.T) {
	num := func(s string) json.Number { return json.Number(s) }
	for _, c := range []struct {
		typ string
		in  any
	}{
		{"int", num("1.5")}, {"int", num("2147483648")}, {"tinyint", num("-1")}, {"smallint", num("40000")},
		{"int", true}, {"int", "seven"},
		{"decimal(5,2)", "abc"}, {"decimal(5,2)", num("1e99")}, {"decimal(5,2)", true},
		{"float", "NaN"}, {"float", "Infinity"}, {"real", num("1e39")},
		{"bit", num("1")}, {"bit", "yes!"},
		{"nvarchar(10)", num("1")}, {"uniqueidentifier", "nope"}, {"varbinary(4)", "!!"},
		{"date", "2026-10-20T00:00:00Z"}, {"date", "yesterday"},
		{"datetime2", "yesterday"}, {"datetime2", num("1")},
		{"time", "25:00"}, {"time", "10:30:00.12345678"}, {"time", num("1")},
		{"timestamp", "AAAAAAAAB9A="},
	} {
		_, err := sqlval.FromWire(c.in, config.Column{Type: c.typ})
		var we *sqlval.WireError
		if !errors.As(err, &we) {
			t.Errorf("FromWire(%#v, %s) = %v, want a WireError", c.in, c.typ, err)
			continue
		}
		if s, ok := c.in.(string); ok && len(s) > 3 && strings.Contains(err.Error(), s) {
			t.Errorf("the error quotes the value: %v", err)
		}
	}
	if _, err := sqlval.FromWire("x", config.Column{Type: "geometry"}); !errors.Is(err, sqlval.ErrUnsupported) {
		t.Errorf("geometry = %v", err)
	}
}

func TestParam(t *testing.T) {
	for _, c := range []struct {
		typ  string
		in   any
		want any
	}{
		{"decimal(5,2)", json.Number("1.50"), "1.50"},
		// Every string goes as nvarchar: the driver sends an mssql.VarChar
		// as raw UTF-8, which the server reads in the column's code page.
		{"varchar(10)", "café ñ", "café ñ"},
		{"char(2)", "a ", "a "},
		{"text", "Жук", "Жук"},
		{"nvarchar(10)", "a", "a"},
		{"date", version.Date(time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC)), "2026-10-20"},
		{"datetime2(7)", time.Date(2026, 10, 17, 10, 0, 0, 123456700, time.UTC), "2026-10-17T10:00:00.1234567"},
		{"datetimeoffset", time.Date(2026, 10, 17, 10, 0, 0, 0, time.UTC), "2026-10-17T10:00:00Z"},
		{"json", map[string]any{"a": json.Number("1.50")}, `{"a":1.50}`},
		{"int", int64(3), int64(3)},
		{"int", nil, nil},
	} {
		got, err := sqlval.Param(c.in, config.Column{Type: c.typ})
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("Param(%#v, %s) = %#v %v, want %#v", c.in, c.typ, got, err, c.want)
		}
	}
}

func TestKeyText(t *testing.T) {
	guid := []byte{0x99, 0xbc, 0xee, 0xa0, 0x0b, 0x9c, 0xf8, 0x4e, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}
	for _, c := range []struct {
		typ  string
		in   any
		want string
	}{
		{"int", int64(-7), "-7"},
		{"bigint", int64(9223372036854775807), "9223372036854775807"},
		{"uniqueidentifier", guid, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{"uniqueidentifier", "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{"nvarchar(20)", "Ab c", "Ab c"},
		{"char(4)", "ab  ", "ab  "},
		{"decimal(10,0)", []byte("-1234567890"), "-1234567890"},
	} {
		got, err := sqlval.KeyText(c.in, c.typ)
		if err != nil || got != c.want {
			t.Errorf("KeyText(%v, %s) = %q %v, want %q", c.in, c.typ, got, err, c.want)
		}
		back, err := sqlval.ParseKey(got, c.typ)
		if err != nil {
			t.Errorf("ParseKey(%q, %s): %v", got, c.typ, err)
			continue
		}
		if again, err := sqlval.KeyText(unparam(back), c.typ); err != nil || again != got {
			t.Errorf("%s: key %q read back as %q %v", c.typ, got, again, err)
		}
	}
	for _, c := range []struct{ typ, text string }{
		{"int", "007"}, {"int", "+7"}, {"int", "2147483648"}, {"tinyint", "-1"}, {"int", "-0"},
		{"uniqueidentifier", "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"}, {"uniqueidentifier", "a0eebc999c0b4ef8bb6d6bb9bd380a11"},
		{"decimal(10,0)", "1.0"}, {"decimal(10,0)", "01"},
	} {
		if _, err := sqlval.ParseKey(c.text, c.typ); err == nil {
			t.Errorf("ParseKey(%q, %s) accepted a non-canonical key", c.text, c.typ)
		}
	}
	if _, err := sqlval.KeyText(1.5, "float"); err == nil {
		t.Error("a float key was accepted")
	}
	if _, err := sqlval.KeyText([]byte("1.50"), "decimal(5,2)"); err == nil {
		t.Error("a decimal key with a scale was accepted")
	}
	for _, typ := range []string{"varchar(10)", "char(4)"} {
		if p, _ := sqlval.ParseKey("café", typ); p != "café" {
			t.Errorf("a %s key parameter is %#v, want the plain string", typ, p)
		}
	}
}

// unparam turns a ParseKey parameter back into a driver-like value.
func unparam(v any) any { return v }

// The SQL of the text helpers: a code page column converts the nvarchar
// parameter in its own collation, a key comparison yields NULL for text
// the code page cannot hold, and nothing but a collation name enters the
// statement.
func TestTextExpressions(t *testing.T) {
	fits := "CAST(CAST(@p COLLATE Japanese_CI_AS AS varchar(12)) AS nvarchar(max)) COLLATE Latin1_General_BIN2 = @p COLLATE Latin1_General_BIN2"
	if got := sqlval.Fits("@p", "varchar(12)", "Japanese_CI_AS"); got != fits {
		t.Errorf("Fits = %s", got)
	}
	for _, c := range []struct{ typ, coll, want string }{
		{"varchar(12)", "Japanese_CI_AS", "(CASE WHEN " + fits + " THEN CAST(@p COLLATE Japanese_CI_AS AS varchar(12)) END)"},
		{"char(3)", "", "(CASE WHEN CAST(CAST(@p AS char(3)) AS nvarchar(max)) COLLATE Latin1_General_BIN2 = @p COLLATE Latin1_General_BIN2 THEN CAST(@p AS char(3)) END)"},
		{"nvarchar(20)", "Latin1_General_100_CS_AS", "(@p COLLATE Latin1_General_100_CS_AS)"},
		{"nchar(4)", "", "@p"},
		{"nvarchar(20)", "x'; DROP TABLE t; --", "@p"},
		{"int", "", "@p"},
		{"uniqueidentifier", "", "@p"},
	} {
		if got := sqlval.KeyExpr("@p", c.typ, c.coll); got != c.want {
			t.Errorf("KeyExpr(%s, %s)\n got %s\nwant %s", c.typ, c.coll, got, c.want)
		}
	}
	for typ, want := range map[string]string{
		"nvarchar(50)": "CAST(@p AS nvarchar(max))", "varchar(10)": "CAST(@p COLLATE Cyrillic_General_CI_AS AS varchar(max))",
		"char(3)": "CAST(@p COLLATE Cyrillic_General_CI_AS AS varchar(max))", "text": "CAST(@p COLLATE Cyrillic_General_CI_AS AS varchar(max))",
		"nchar(3)": "CAST(@p AS nvarchar(max))", "varbinary(16)": "CAST(@p AS varbinary(max))", "binary(4)": "CAST(@p AS varbinary(max))",
		"int": "CAST(@p AS int)", "decimal(9,2)": "CAST(@p AS decimal(9,2))", "datetime2(7)": "CAST(@p AS datetime2(7))",
		"uniqueidentifier": "CAST(@p AS uniqueidentifier)", "xml": "CAST(@p AS xml)",
	} {
		if got := sqlval.ValueExpr("@p", typ, "Cyrillic_General_CI_AS"); got != want {
			t.Errorf("ValueExpr(%s) = %s, want %s", typ, got, want)
		}
	}
	for typ, want := range map[string]bool{"char(2)": true, "varchar(max)": true, "text": true, "nvarchar(5)": false, "nchar(1)": false, "int": false} {
		if sqlval.CodePage(typ) != want {
			t.Errorf("CodePage(%s) = %v", typ, !want)
		}
	}
}

func TestCompositeKey(t *testing.T) {
	types := []string{"int", "nvarchar(10)"}
	key, err := sqlval.JoinKey([]any{int64(7), "a"}, types)
	if err != nil {
		t.Fatal(err)
	}
	parts, err := sqlval.SplitKey(key, types)
	if err != nil || len(parts) != 2 || parts[0] != int64(7) || parts[1] != "a" {
		t.Errorf("SplitKey(%q) = %v %v", key, parts, err)
	}
	if _, err := sqlval.SplitKey("7", types); err == nil {
		t.Error("a key with too few parts was accepted")
	}
}

func TestWritableKey(t *testing.T) {
	if err := sqlval.WritableKey("abc "); err == nil {
		t.Error("a key ending in a space was accepted")
	}
	if err := sqlval.WritableKey(strings.Repeat("é", 501)); err == nil {
		t.Error("a key of 1002 bytes was accepted")
	}
	if err := sqlval.WritableKey(strings.Repeat("é", 500)); err != nil {
		t.Errorf("a key of 1000 bytes: %v", err)
	}
}

func TestScopeText(t *testing.T) {
	for _, c := range []struct {
		typ  string
		in   any
		want string
	}{
		{"int", int64(7), "7"},
		{"nvarchar(10)", "A", "A"},
		{"int", nil, ""},
		{"bit", true, "true"},
		{"date", time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC), "2026-10-20"},
		{"datetimeoffset", time.Date(2026, 10, 17, 15, 30, 0, 0, time.FixedZone("", 19800)), "2026-10-17T10:00:00Z"},
		{"decimal(5,2)", []byte("1.50"), "1.5"},
		{"varbinary(2)", []byte{0xab, 0x01}, "ab01"},
	} {
		if got := sqlval.ScopeText(c.in, c.typ); got != c.want {
			t.Errorf("ScopeText(%v, %s) = %q, want %q", c.in, c.typ, got, c.want)
		}
	}
}

// U+0000 anywhere in key, scope or table text is malformed (design 2.2),
// as is a key over the limit; ordinary text passes.
func TestNulIsMalformed(t *testing.T) {
	for _, text := range []string{"a\x00b", "a\x00", "\x00", "\x00a"} {
		if err := sqlval.KeyFits(text); err == nil || !strings.Contains(err.Error(), "U+0000") {
			t.Errorf("sqlval.KeyFits(%q) = %v", text, err)
		}
		if err := sqlval.WritableKey(text); err == nil {
			t.Errorf("sqlval.WritableKey(%q) passed", text)
		}
		if err := sqlval.ScopeFits(text); err == nil {
			t.Errorf("sqlval.ScopeFits(%q) passed", text)
		}
		if err := sqlval.TableFits(text); err == nil {
			t.Errorf("sqlval.TableFits(%q) passed", text)
		}
	}
	for _, text := range []string{"", "a", "a b", "é"} {
		if sqlval.KeyFits(text) != nil || sqlval.ScopeFits(text) != nil || sqlval.TableFits(text) != nil {
			t.Errorf("%q refused", text)
		}
	}
	if sqlval.KeyFits(strings.Repeat("k", 1000)) != nil || sqlval.KeyFits(strings.Repeat("k", 1001)) == nil ||
		sqlval.ScopeFits(strings.Repeat("s", 500)) != nil || sqlval.ScopeFits(strings.Repeat("s", 501)) == nil ||
		sqlval.TableFits(strings.Repeat("t", 128)) != nil || sqlval.TableFits(strings.Repeat("t", 129)) == nil {
		t.Error("a length limit moved")
	}
}
