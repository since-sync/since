package bsonval_test

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
	"github.com/since-sync/since/internal/version"
)

const oidHex = "507f1f77bcf86cd799439011"

func TestKeyText(t *testing.T) {
	oid, _ := bson.ObjectIDFromHex(oidHex)
	uuid := bson.Binary{Subtype: 4, Data: []byte{0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}}
	for _, c := range []struct {
		in   any
		want string
	}{
		{oid, oidHex},
		{oidHex, oidHex}, // a child holding the hex string finds the same parent
		{uuid, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{"abc", "abc"},
		{int32(-7), "-7"},
		{int64(9007199254740993), "9007199254740993"},
	} {
		got, err := bsonval.KeyText(c.in)
		if err != nil || got != c.want {
			t.Errorf("KeyText(%v) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
	for _, bad := range []any{3.5, nil, true, bson.Binary{Subtype: 0, Data: []byte{1}}, bson.D{}} {
		if got, err := bsonval.KeyText(bad); err == nil {
			t.Errorf("KeyText(%v) = %q, want an error", bad, got)
		}
	}
}

func TestParseKey(t *testing.T) {
	oid, _ := bson.ObjectIDFromHex(oidHex)
	for _, c := range []struct {
		t    bsonval.IDType
		text string
		want any
	}{
		{bsonval.IDObjectID, oidHex, oid},
		{bsonval.IDUUID, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", bson.Binary{Subtype: 4, Data: []byte{0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}}},
		{bsonval.IDString, "Any text", "Any text"},
		{bsonval.IDInt32, "-12", int32(-12)},
		{bsonval.IDInt64, "9007199254740993", int64(9007199254740993)},
	} {
		got, err := bsonval.ParseKey(c.t, c.text)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("ParseKey(%s, %q) = %v, %v; want %v", c.t, c.text, got, err, c.want)
		}
		back, err := bsonval.KeyText(got)
		if err != nil || back != c.text {
			t.Errorf("round trip of %q = %q, %v", c.text, back, err)
		}
	}
	for _, c := range []struct {
		t    bsonval.IDType
		text string
	}{
		{bsonval.IDObjectID, "507F1F77BCF86CD799439011"},
		{bsonval.IDObjectID, "507f1f77"},
		{bsonval.IDUUID, "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"},
		{bsonval.IDUUID, "a0eebc999c0b4ef8bb6d6bb9bd380a11"},
		{bsonval.IDInt32, "2147483648"},
		{bsonval.IDInt32, "+5"},
		{bsonval.IDInt64, "007"},
		{bsonval.IDInt64, "1.0"},
		{"double", "1"},
	} {
		if got, err := bsonval.ParseKey(c.t, c.text); err == nil {
			t.Errorf("ParseKey(%s, %q) = %v, want an error", c.t, c.text, got)
		}
	}
}

func TestIDTypeOf(t *testing.T) {
	for in, want := range map[string]bsonval.IDType{"": bsonval.IDObjectID, "objectId": bsonval.IDObjectID, "binData": bsonval.IDUUID, "string": bsonval.IDString, "int": bsonval.IDInt32, "long": bsonval.IDInt64} {
		if got, err := bsonval.IDTypeOf(in); err != nil || got != want {
			t.Errorf("IDTypeOf(%q) = %q, %v", in, got, err)
		}
	}
	if _, err := bsonval.IDTypeOf("double"); err == nil {
		t.Error("double _id accepted")
	}
}

func TestScopeText(t *testing.T) {
	d, _ := bson.ParseDecimal128("7.00")
	oid, _ := bson.ObjectIDFromHex(oidHex)
	for _, c := range []struct {
		in   any
		want string
	}{
		{int32(7), "7"}, {int64(7), "7"}, {7.0, "7"}, {d, "7"},
		{2.5, "2.5"}, {"7", "7"}, {oid, oidHex}, {nil, ""},
		{bson.TypeNull, ""}, {true, "true"},
		{bson.NewDateTimeFromTime(time.UnixMilli(1792231200123)), "2026-10-17T10:00:00.123Z"},
	} {
		if c.in == bson.TypeNull {
			c.in = bson.RawValue{Type: bson.TypeNull}
		}
		if got := bsonval.ScopeText(c.in); got != c.want {
			t.Errorf("ScopeText(%v) = %q, want %q", c.in, got, c.want)
		}
	}
}

func mustRaw(t *testing.T, v any) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Missing and null hash the same, for declared and undeclared fields.
func TestRowMissingEqualsNull(t *testing.T) {
	fields := bsonval.Fields{Declared: []string{"x", "y"}, Exclude: []string{"secret"}}
	withNull := mustRaw(t, bson.D{{Key: "_id", Value: int32(1)}, {Key: "x", Value: nil}, {Key: "y", Value: "a"}, {Key: "extra", Value: nil}, {Key: "secret", Value: "s"}})
	without := mustRaw(t, bson.D{{Key: "_id", Value: int32(1)}, {Key: "y", Value: "a"}})
	a, b := bsonval.Row(withNull, fields), bsonval.Row(without, fields)
	if version.Of(a) != version.Of(b) || !reflect.DeepEqual(a, b) {
		t.Errorf("null %v and missing %v differ", a, b)
	}
	if v, ok := a["x"]; !ok || v != nil {
		t.Errorf("declared x = %v, %v; want present and nil", v, ok)
	}
	if _, ok := a["extra"]; ok {
		t.Error("undeclared null field is in the row")
	}
	if _, ok := a["secret"]; ok {
		t.Error("excluded field is in the row")
	}
	// An undeclared field with a value is part of the row.
	c := bsonval.Row(mustRaw(t, bson.D{{Key: "extra", Value: "e"}}), fields)
	if c["extra"] != "e" {
		t.Errorf("undeclared value missing: %v", c)
	}
	// A declared field that is excluded stays out.
	d := bsonval.Row(without, bsonval.Fields{Declared: []string{"secret"}, Exclude: []string{"secret"}})
	if _, ok := d["secret"]; ok {
		t.Error("excluded declared field is in the row")
	}
}

func rawOf(t *testing.T, v any) *bson.RawValue {
	t.Helper()
	if v == nil {
		return &bson.RawValue{Type: bson.TypeNull}
	}
	typ, b, err := bson.MarshalValue(v)
	if err != nil {
		t.Fatal(err)
	}
	return &bson.RawValue{Type: typ, Value: b}
}

func num(s string) json.Number { return json.Number(s) }

func TestFromWire(t *testing.T) {
	oid, _ := bson.ObjectIDFromHex(oidHex)
	dec, _ := bson.ParseDecimal128("12345678901234567890.123456789")
	uuidB := []byte{0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}
	ms := bson.DateTime(1792231200123)
	typ := func(s string) config.Column { return config.Column{Type: s} }

	cases := []struct {
		name   string
		v      any
		col    config.Column
		stored *bson.RawValue
		want   any
	}{
		// Rule 1: declared.
		{"declared objectId", oidHex, typ("objectId"), nil, oid},
		{"declared uuid by binData", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", typ("binData"), nil, bson.Binary{Subtype: 4, Data: uuidB}},
		{"declared binData base64", "AN5c", typ("binData"), nil, bson.Binary{Subtype: 0, Data: []byte{0x00, 0xde, 0x5c}}},
		{"declared date", "2026-10-17T10:00:00.123Z", typ("date"), nil, ms},
		{"declared date with offset", "2026-10-17T12:00:00.123+02:00", typ("date"), nil, ms},
		{"declared int", num("42"), typ("int"), nil, int32(42)},
		{"declared int, integral fraction", num("42.0"), typ("int"), nil, int32(42)},
		{"declared long", num("9007199254740993"), typ("long"), nil, int64(9007199254740993)},
		{"declared int, exponent", num("1.5e1"), typ("int"), nil, int32(15)},
		{"declared int, negative exponent", num("100e-2"), typ("int"), nil, int32(1)},
		{"declared long, negative zero", num("-0.0"), typ("long"), nil, int64(0)},
		{"declared long, below 2^53 with a fraction of zero", num("9007199254740991.000"), typ("long"), nil, int64(9007199254740991)},
		{"declared double from an integer", num("7"), typ("double"), nil, 7.0},
		{"declared double NaN", "NaN", typ("double"), nil, math.NaN()},
		{"declared decimal keeps every digit", num("12345678901234567890.123456789"), typ("decimal"), nil, dec},
		{"declared union with null", num("5"), typ("int|null"), nil, int32(5)},
		{"declared string stays a string", "123", typ("string"), nil, "123"},
		{"declared object", map[string]any{"b": num("1"), "a": "x"}, typ("object"), nil, bson.D{{Key: "a", Value: "x"}, {Key: "b", Value: int64(1)}}},
		{"declared array", []any{num("1.5"), nil}, typ("array"), nil, bson.A{1.5, nil}},
		{"declared wins over stored", "7", typ("string"), rawOf(t, int32(3)), "7"},
		{"null is null", nil, typ("int"), nil, nil},

		// Rule 2: stored.
		{"stored objectId", oidHex, typ(""), rawOf(t, oid), oid},
		{"stored date", "2026-10-17T10:00:00.123Z", typ(""), rawOf(t, ms), ms},
		{"stored int32", num("9"), typ(""), rawOf(t, int32(1)), int32(9)},
		{"stored int64", num("9"), typ(""), rawOf(t, int64(1)), int64(9)},
		{"stored double takes an integer", num("9"), typ(""), rawOf(t, 1.5), 9.0},
		{"stored decimal", num("9.10"), typ(""), rawOf(t, dec), mustDec(t, "9.10")},
		{"stored uuid", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", typ(""), rawOf(t, bson.Binary{Subtype: 4, Data: uuidB}), bson.Binary{Subtype: 4, Data: uuidB}},
		{"stored binData keeps its subtype", "AN5c", typ(""), rawOf(t, bson.Binary{Subtype: 128, Data: []byte{1}}), bson.Binary{Subtype: 128, Data: []byte{0x00, 0xde, 0x5c}}},
		{"union falls to stored", num("5"), typ("int|long"), rawOf(t, int64(1)), int64(5)},
		{"unknown declared type falls to stored", num("5"), typ("timestamp"), rawOf(t, int32(1)), int32(5)},
		{"stored string and a number: default", num("5"), typ(""), rawOf(t, "x"), int64(5)},
		{"stored objectId and a number: default", num("5"), typ(""), rawOf(t, oid), int64(5)},
		{"stored null: default", "x", typ(""), rawOf(t, nil), "x"},

		// Rule 3: default.
		{"default string", "abc", typ(""), nil, "abc"},
		{"default hex string stays a string", oidHex, typ(""), nil, oidHex},
		{"default bool", true, typ(""), nil, true},
		{"default integer is int64", num("42"), typ(""), nil, int64(42)},
		{"default negative integer", num("-42"), typ(""), nil, int64(-42)},
		{"default int64 edge", num("9223372036854775807"), typ(""), nil, int64(math.MaxInt64)},
		{"default integer beyond int64 is double", num("9223372036854775808"), typ(""), nil, 9223372036854775808.0},
		{"default fraction is double", num("1.5"), typ(""), nil, 1.5},
		{"default 1.0 is double", num("1.0"), typ(""), nil, 1.0},
		{"default exponent is double", num("1e3"), typ(""), nil, 1000.0},
		{"default nested", map[string]any{"z": num("1"), "a": []any{num("2.5"), "s", map[string]any{"k": true}}},
			typ(""), nil, bson.D{{Key: "a", Value: bson.A{2.5, "s", bson.D{{Key: "k", Value: true}}}}, {Key: "z", Value: int64(1)}}},
		{"default empty object", map[string]any{}, typ(""), nil, bson.D{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := bsonval.FromWire(c.v, c.col, c.stored)
			if err != nil {
				t.Fatal(err)
			}
			if f, ok := c.want.(float64); ok && math.IsNaN(f) {
				if g, ok := got.(float64); !ok || !math.IsNaN(g) {
					t.Fatalf("got %#v, want NaN", got)
				}
				return
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("got %#v (%T), want %#v (%T)", got, got, c.want, c.want)
			}
		})
	}
}

func mustDec(t *testing.T, s string) bson.Decimal128 {
	t.Helper()
	d, err := bson.ParseDecimal128(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// int32 and decimal128 are never chosen by default, and the default never
// changes how a number hashes: 5 as int64 and 5.0 as double are one version.
func TestFromWireNeverChoosesInt32OrDecimal(t *testing.T) {
	for _, n := range []string{"0", "1", "-1", "2147483647", "1.5", "1e2", "123456789012345678901234567890"} {
		got, err := bsonval.FromWire(num(n), config.Column{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		switch got.(type) {
		case int64, float64:
		default:
			t.Errorf("%s became %T", n, got)
		}
	}
	a, _ := bsonval.FromWire(num("5"), config.Column{}, nil)
	b, _ := bsonval.FromWire(num("5.0"), config.Column{}, nil)
	if version.Of(version.Row{"v": bsonval.HashValue(a)}) != version.Of(version.Row{"v": bsonval.HashValue(b)}) {
		t.Error("5 and 5.0 hash differently")
	}
}

func TestFromWireRefusals(t *testing.T) {
	typ := func(s string) config.Column { return config.Column{Type: s} }
	for _, c := range []struct {
		name   string
		v      any
		col    config.Column
		stored *bson.RawValue
		in     string // the error must name this
	}{
		{"objectId too short", "SECRETSECRET", typ("objectId"), nil, "objectId"},
		{"objectId from a number", num("5"), typ("objectId"), nil, "objectId"},
		{"date without a zone", "2026-10-17T10:00:00", typ("date"), nil, "date"},
		{"date finer than a millisecond", "2026-10-17T10:00:00.123456Z", typ("date"), nil, "date"},
		{"int overflow", num("2147483648"), typ("int"), nil, "int"},
		{"int fraction", num("1.5"), typ("int"), nil, "int"},
		{"int fraction beyond a double", num("1.0000000000000001"), typ("int"), nil, "int"},
		{"long fraction beyond a double", num("1.0000000000000001"), typ("long"), nil, "long"},
		{"long fraction by exponent", num("12345e-1"), typ("long"), nil, "long"},
		{"long underflow is no zero", num("1e-400"), typ("long"), nil, "long"},
		{"long at 2^53 with a fraction of zero", num("9007199254740992.0"), typ("long"), nil, "long"},
		{"long huge exponent", num("1e99999999999999999999"), typ("long"), nil, "long"},
		{"stored int32 fraction beyond a double", num("1.0000000000000001"), typ(""), rawOf(t, int32(1)), "int"},
		{"stored int64 fraction beyond a double", num("7.00000000000000001"), typ(""), rawOf(t, int64(1)), "long"},
		{"long from a string", "12", typ("long"), nil, "long"},
		{"double from a bool", true, typ("double"), nil, "double"},
		{"decimal beyond 34 digits", num("1234567890123456789012345678901234567890"), typ("decimal"), nil, "decimal"},
		{"binData bad base64", "!!!", typ("binData"), nil, "binData"},
		{"string from a number", num("1"), typ("string"), nil, "string"},
		{"bool from a string", "true", typ("bool"), nil, "bool"},
		{"object from an array", []any{}, typ("object"), nil, "object"},
		{"array from an object", map[string]any{}, typ("array"), nil, "array"},
		{"stored objectId, malformed text", "nope", typ(""), rawOf(t, mustOID(t)), "objectId"},
		{"stored int32 overflow", num("3000000000"), typ(""), rawOf(t, int32(1)), "int"},
		{"default number beyond double", num("1e999"), typ(""), nil, "double"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := bsonval.FromWire(c.v, c.col, c.stored)
			if err == nil {
				t.Fatalf("got %#v, want an error", got)
			}
			if !strings.Contains(err.Error(), c.in) || !strings.Contains(err.Error(), "malformed") {
				t.Errorf("error %q does not say malformed and %q", err, c.in)
			}
			for _, secret := range []string{"SECRETSECRET", "nope", "3000000000", "1e999", "!!!"} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("error quotes the value: %q", err)
				}
			}
		})
	}
}

func mustOID(t *testing.T) bson.ObjectID {
	oid, _ := bson.ObjectIDFromHex(oidHex)
	return oid
}

// What FromWire returns hashes as the pushed JSON hashes once stored: the
// engine compares versions of both.
func TestFromWireRoundTripsThroughRow(t *testing.T) {
	typed := func(typ string, v any) any {
		out, err := bsonval.FromWire(v, config.Column{Type: typ}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	doc := bson.D{
		{Key: "id", Value: typed("objectId", oidHex)},
		{Key: "at", Value: typed("date", "2026-10-17T10:00:00.123Z")},
		{Key: "n", Value: typed("decimal", num("1.50"))},
		{Key: "i", Value: typed("int", num("7"))},
		{Key: "o", Value: typed("object", map[string]any{"a": num("1")})},
	}
	row := bsonval.Row(mustRaw(t, doc), bsonval.Fields{})
	if row["id"] != oidHex || row["at"] != time.UnixMilli(1792231200123).UTC() || row["i"] != int64(7) {
		t.Errorf("row = %#v", row)
	}
	if got, want := version.Of(version.Row{"v": row["n"]}), version.Of(version.Row{"v": json.Number("1.50")}); got != want {
		t.Errorf("decimal hash %s, want %s", got, want)
	}
}

func TestToWire(t *testing.T) {
	dec := mustDec(t, "-0.000123")
	oid := mustOID(t)
	for _, c := range []struct {
		in   any
		want string
	}{
		{int32(42), `42`},
		{int64(9223372036854775807), `9223372036854775807`},
		{1.5, `1.5`},
		{math.NaN(), `"NaN"`},
		{math.Inf(-1), `"-Infinity"`},
		{dec, `-0.000123`},
		{mustDec(t, "1E+3"), `1000`},
		{mustDec(t, "Infinity"), `"Infinity"`},
		{oid, `"` + oidHex + `"`},
		{bson.Binary{Subtype: 4, Data: []byte{0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}}, `"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"`},
		{bson.Binary{Subtype: 0, Data: []byte{0x00, 0xde, 0x5c}}, `"AN5c"`},
		{bson.NewDateTimeFromTime(time.UnixMilli(1792231200123)), `"2026-10-17T10:00:00.123Z"`},
		{bson.NewDateTimeFromTime(time.UnixMilli(1792231200000)), `"2026-10-17T10:00:00Z"`},
		{nil, `null`},
		{bson.D{{Key: "d", Value: mustDec(t, "0.10")}, {Key: "n", Value: math.NaN()}, {Key: "a", Value: bson.A{int32(1), nil}}}, `{"a":[1,null],"d":0.10,"n":"NaN"}`},
	} {
		b, err := json.Marshal(bsonval.ToWire(c.in))
		if err != nil || string(b) != c.want {
			t.Errorf("ToWire(%v) = %s, %v; want %s", c.in, b, err, c.want)
		}
	}
}
