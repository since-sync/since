package bsonval

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/config"
)

// FromWire gives the Go value a pushed JSON value is written as
// (docs/design/mongodb.md 7.4). v is the value as the request body carries
// it, decoded with UseNumber. The type is decided in this order:
//
//  1. the declared bsonType of the property (col.Type; a union uses its one
//     non-null member, any other union falls through);
//  2. the BSON type of the same field in the stored document, when stored is
//     not nil and v is a form that type can take;
//  3. the default: a string is a string, a bool a bool, null null, an
//     object or array an embedded document or array with these same
//     defaults inside, a number written without a fraction or exponent that
//     fits in 64 bits an int64, any other number a double. int32 and
//     decimal128 are never chosen by default.
//
// It converts types and validates nothing else: a value that does not fit
// the chosen type is refused with an error that names the type and never
// quotes the value. Null is always null. Missing and null hash the same,
// so a field sent as null needs no special case.
func FromWire(v any, col config.Column, stored *bson.RawValue) (any, error) {
	if v == nil {
		return nil, nil
	}
	if t, ok := declaredType(col.Type); ok {
		return convertAs(t, -1, v)
	}
	if stored != nil {
		if t, sub, ok := storedType(*stored); ok && fitsStored(t, v) {
			return convertAs(t, sub, v)
		}
	}
	return defaultValue(v)
}

// declaredType reads the single bsonType of a property.
func declaredType(typ string) (string, bool) {
	var only string
	for _, p := range strings.Split(typ, "|") {
		p = strings.TrimSpace(p)
		if p == "" || p == "null" {
			continue
		}
		if only != "" {
			return "", false
		}
		only = p
	}
	switch only {
	case "objectId", "binData", "date", "int", "long", "double", "decimal",
		"string", "bool", "object", "array":
		return only, true
	}
	return "", false
}

// storedType names the type of a stored value and, for binData, its
// subtype. Types a pushed JSON value cannot be told apart from by form
// (strings, bools, documents, null) are left to the default.
func storedType(rv bson.RawValue) (string, int, bool) {
	switch rv.Type {
	case bson.TypeObjectID:
		return "objectId", -1, true
	case bson.TypeBinary:
		sub, _ := rv.Binary()
		return "binData", int(sub), true
	case bson.TypeDateTime:
		return "date", -1, true
	case bson.TypeInt32:
		return "int", -1, true
	case bson.TypeInt64:
		return "long", -1, true
	case bson.TypeDouble:
		return "double", -1, true
	case bson.TypeDecimal128:
		return "decimal", -1, true
	}
	return "", -1, false
}

// fitsStored says whether v has the JSON form a stored type is written
// from: a string for ObjectId, binData and date; a number for the numeric
// types, or one of the strings NaN, Infinity and -Infinity for double and
// decimal128.
func fitsStored(t string, v any) bool {
	switch t {
	case "objectId", "binData", "date":
		_, ok := v.(string)
		return ok
	case "int", "long":
		_, ok := numberText(v)
		return ok
	case "double", "decimal":
		if _, ok := numberText(v); ok {
			return true
		}
		s, ok := v.(string)
		return ok && specialNumber(s)
	}
	return false
}

func specialNumber(s string) bool {
	return s == "NaN" || s == "Infinity" || s == "-Infinity"
}

func convertAs(t string, subtype int, v any) (any, error) {
	switch t {
	case "string":
		if s, ok := v.(string); ok {
			return s, nil
		}
		return nil, wireErr("string", "a JSON string")
	case "bool":
		if b, ok := v.(bool); ok {
			return b, nil
		}
		return nil, wireErr("bool", "true or false")
	case "objectId":
		s, ok := v.(string)
		if !ok || len(s) != 24 {
			return nil, wireErr("objectId", "a string of 24 hex digits")
		}
		id, err := bson.ObjectIDFromHex(s)
		if err != nil {
			return nil, wireErr("objectId", "a string of 24 hex digits")
		}
		return id, nil
	case "binData":
		return toBinary(v, subtype)
	case "date":
		return toDate(v)
	case "int", "long":
		return toInteger(t, v)
	case "double":
		return toDouble(v)
	case "decimal":
		return toDecimal(v)
	case "object":
		m, ok := v.(map[string]any)
		if !ok {
			return nil, wireErr("object", "a JSON object")
		}
		return defaultDoc(m)
	case "array":
		a, ok := v.([]any)
		if !ok {
			return nil, wireErr("array", "a JSON array")
		}
		return defaultArray(a)
	}
	return defaultValue(v)
}

func wireErr(typ, forms string) error {
	return fmt.Errorf("malformed: the field is a %s; send %s", typ, forms)
}

// toBinary reads a string as binData: a hyphenated UUID is subtype 4,
// anything else standard base64 of the stored subtype (0 when it is new).
func toBinary(v any, subtype int) (any, error) {
	s, ok := v.(string)
	if !ok {
		return nil, wireErr("binData", "a base64 string or a UUID")
	}
	if b, ok := parseUUID(strings.ToLower(s)); ok && (subtype < 0 || subtype == int(bson.TypeBinaryUUID)) {
		return bson.Binary{Subtype: bson.TypeBinaryUUID, Data: b}, nil
	}
	data, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, wireErr("binData", "a base64 string or a UUID")
	}
	if subtype < 0 {
		subtype = int(bson.TypeBinaryGeneric)
	}
	return bson.Binary{Subtype: byte(subtype), Data: data}, nil
}

// toDate reads an RFC 3339 string with a zone. A date holds whole
// milliseconds, so a finer time is refused rather than rounded.
func toDate(v any) (any, error) {
	s, ok := v.(string)
	if !ok {
		return nil, wireErr("date", "an RFC 3339 string")
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil || t.Nanosecond()%int(time.Millisecond) != 0 {
		return nil, wireErr("date", "an RFC 3339 string with a zone and at most millisecond precision")
	}
	return bson.NewDateTimeFromTime(t), nil
}

// numberText returns the text of a JSON number.
func numberText(v any) (string, bool) {
	switch x := v.(type) {
	case json.Number:
		return string(x), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return "", false
		}
		return strconv.FormatFloat(x, 'g', -1, 64), true
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32), true
	case int:
		return strconv.FormatInt(int64(x), 10), true
	case int32:
		return strconv.FormatInt(int64(x), 10), true
	case int64:
		return strconv.FormatInt(x, 10), true
	}
	return "", false
}

func isIntegerText(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[0] == '-' {
		i = 1
	}
	if i == len(s) {
		return false
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// toInteger reads a number for an int32 or int64 field: an integer that
// fits, written with or without a fraction of zero or an exponent.
func toInteger(t string, v any) (any, error) {
	text, ok := numberText(v)
	if !ok {
		return nil, wireErr(t, "a whole number")
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		var ok bool
		if n, ok = exactInteger(text); !ok {
			return nil, wireErr(t, "a whole number that fits")
		}
	}
	if t == "int" {
		if n < math.MinInt32 || n > math.MaxInt32 {
			return nil, wireErr("int", "a whole number that fits 32 bits")
		}
		return int32(n), nil
	}
	return n, nil
}

// exactInteger reads a number written with a fraction or an exponent
// exactly, digit by digit, never through a float: 1.0000000000000001 is
// not a whole number, though it rounds to one as a double. Its value must
// be whole and below 2^53 in magnitude, the range where such a number
// means one integer whatever reads it.
func exactInteger(text string) (int64, bool) {
	s := text
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	exp := 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		e, err := strconv.Atoi(strings.TrimPrefix(s[i+1:], "+"))
		if err != nil {
			// An exponent beyond int: zero digits are zero, any others
			// are not a whole number that fits.
			e = math.MaxInt32
			if strings.HasPrefix(s[i+1:], "-") {
				e = math.MinInt32
			}
		}
		exp, s = e, s[:i]
	}
	whole, frac, _ := strings.Cut(s, ".")
	if whole == "" && frac == "" || !allDigits(whole) || !allDigits(frac) {
		return 0, false
	}
	digits := strings.TrimLeft(whole+frac, "0")
	if digits == "" {
		return 0, true
	}
	trimmed := strings.TrimRight(digits, "0")
	exp += len(digits) - len(trimmed) - len(frac)
	digits = trimmed
	// 2^53 has 16 digits: anything longer is past it.
	if exp < 0 || exp > 16 || len(digits)+exp > 16 {
		return 0, false
	}
	n, err := strconv.ParseInt(digits+strings.Repeat("0", exp), 10, 64)
	if err != nil || n >= 1<<53 {
		return 0, false
	}
	if neg {
		n = -n
	}
	return n, true
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func toDouble(v any) (any, error) {
	if s, ok := v.(string); ok && specialNumber(s) {
		switch s {
		case "NaN":
			return math.NaN(), nil
		case "Infinity":
			return math.Inf(1), nil
		}
		return math.Inf(-1), nil
	}
	text, ok := numberText(v)
	if !ok {
		return nil, wireErr("double", "a number")
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(f, 0) {
		return nil, wireErr("double", "a number that fits")
	}
	return f, nil
}

// toDecimal keeps every digit: the text goes to the decimal128 parser, not
// through a float.
func toDecimal(v any) (any, error) {
	text, ok := numberText(v)
	if !ok {
		s, isStr := v.(string)
		if !isStr || !specialNumber(s) {
			return nil, wireErr("decimal", "a number")
		}
		text = s
	}
	d, err := bson.ParseDecimal128(text)
	if err != nil {
		return nil, wireErr("decimal", "a number that fits 34 digits")
	}
	return d, nil
}

// defaultValue is rule 3 for any JSON value.
func defaultValue(v any) (any, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case string:
		return x, nil
	case bool:
		return x, nil
	case map[string]any:
		return defaultDoc(x)
	case []any:
		return defaultArray(x)
	}
	text, ok := numberText(v)
	if !ok {
		return nil, fmt.Errorf("malformed: a value of an unsupported JSON type")
	}
	if isIntegerText(text) {
		if n, err := strconv.ParseInt(text, 10, 64); err == nil {
			return n, nil
		}
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(f, 0) {
		return nil, fmt.Errorf("malformed: a number that does not fit a double")
	}
	return f, nil
}

// defaultDoc is an embedded document with its keys in sorted order: the
// request body has no key order to keep.
func defaultDoc(m map[string]any) (bson.D, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	d := make(bson.D, 0, len(keys))
	for _, k := range keys {
		e, err := defaultValue(m[k])
		if err != nil {
			return nil, err
		}
		d = append(d, bson.E{Key: k, Value: e})
	}
	return d, nil
}

func defaultArray(a []any) (bson.A, error) {
	out := make(bson.A, 0, len(a))
	for _, x := range a {
		e, err := defaultValue(x)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}
