package bsonval

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/version"
)

// Fields tells Row which top-level fields make up a document's row.
type Fields struct {
	// Declared lists the properties of the collection's $jsonSchema
	// validator. A declared field absent from a document is part of its row
	// as null; an undeclared one is part of it only when present and not
	// null, so missing and null hash the same either way.
	Declared []string
	// Exclude lists the fields that are not synced.
	Exclude []string
}

// Row reduces a document to the Go values internal/version hashes, as
// docs/design/mongodb.md section 7.2 lays out: every top-level field except
// those in Exclude, _id included. An element the driver cannot parse ends
// the row there; documents read from a server are always well formed.
func Row(doc bson.Raw, f Fields) version.Row {
	skip := make(map[string]bool, len(f.Exclude))
	for _, n := range f.Exclude {
		skip[n] = true
	}
	declared := make(map[string]bool, len(f.Declared))
	for _, n := range f.Declared {
		declared[n] = true
	}
	row := version.Row{}
	elems, _ := doc.Elements()
	for _, el := range elems {
		key := el.Key()
		if skip[key] {
			continue
		}
		v := reduce(el.Value(), false)
		if v == nil && !declared[key] {
			continue
		}
		row[key] = v
	}
	for _, n := range f.Declared {
		if _, ok := row[n]; !ok && !skip[n] {
			row[n] = nil
		}
	}
	return row
}

// HashValue reduces one value the way Row does, for a value held as a Go
// value (what FromWire returns) rather than as raw BSON.
func HashValue(v any) any {
	rv, err := toRaw(v)
	if err != nil {
		return nil
	}
	return reduce(rv, false)
}

// ToWire is the value as pull sends it in JSON: the client guide's
// Postgres forms where a pair exists. Numbers keep every digit (decimal128
// never goes through a float), NaN and the infinities are strings, dates
// are RFC 3339 UTC with a Z, UUIDs and ObjectIds are strings, binary is
// standard base64 and documents and arrays are maps and slices.
func ToWire(v any) any {
	rv, err := toRaw(v)
	if err != nil {
		return nil
	}
	return reduce(rv, true)
}

// toRaw gives any value the driver can encode, or a RawValue itself, as a
// RawValue, so the reductions below have one input form.
func toRaw(v any) (bson.RawValue, error) {
	switch x := v.(type) {
	case bson.RawValue:
		return x, nil
	case *bson.RawValue:
		if x != nil {
			return *x, nil
		}
	case nil:
	default:
		t, b, err := bson.MarshalValue(v)
		if err != nil {
			return bson.RawValue{}, err
		}
		return bson.RawValue{Type: t, Value: b}, nil
	}
	return bson.RawValue{Type: bson.TypeNull}, nil
}

// reduce maps a BSON value to the Go value of the type table. wire selects
// the JSON forms pull sends; otherwise the values are those the version
// encoder takes.
func reduce(rv bson.RawValue, wire bool) any {
	switch rv.Type {
	case bson.TypeNull, bson.TypeUndefined:
		return nil
	case bson.TypeBoolean:
		return rv.Boolean()
	case bson.TypeInt32:
		return int64(rv.Int32())
	case bson.TypeInt64:
		return rv.Int64()
	case bson.TypeDouble:
		f := rv.Double()
		if wire {
			return jsonFloat(f)
		}
		return f
	case bson.TypeDecimal128:
		return decimalValue(rv.Decimal128())
	case bson.TypeString:
		return rv.StringValue()
	case bson.TypeSymbol:
		return rv.Symbol()
	case bson.TypeObjectID:
		return rv.ObjectID().Hex()
	case bson.TypeBinary:
		sub, data := rv.Binary()
		if sub == bson.TypeBinaryUUID && len(data) == 16 {
			return uuidText(data)
		}
		if wire {
			return base64.StdEncoding.EncodeToString(data)
		}
		return append([]byte{}, data...)
	case bson.TypeDateTime:
		t := time.UnixMilli(rv.DateTime()).UTC()
		if wire {
			return t.Format(time.RFC3339Nano)
		}
		return t
	case bson.TypeEmbeddedDocument:
		return jsonDoc(rv.Document(), wire)
	case bson.TypeArray:
		return jsonArray(rv.Array(), wire)
	}
	return extJSON(rv)
}

// jsonValue is a value inside an embedded document or array: numbers as
// exact json.Number, double as float64, dates as RFC 3339, binary as base64.
func jsonValue(rv bson.RawValue, wire bool) any {
	switch rv.Type {
	case bson.TypeInt32:
		return json.Number(strconv.FormatInt(int64(rv.Int32()), 10))
	case bson.TypeInt64:
		return json.Number(strconv.FormatInt(rv.Int64(), 10))
	case bson.TypeDouble:
		if wire {
			return jsonFloat(rv.Double())
		}
		return rv.Double()
	case bson.TypeDateTime:
		return time.UnixMilli(rv.DateTime()).UTC().Format(time.RFC3339Nano)
	case bson.TypeBinary:
		sub, data := rv.Binary()
		if sub == bson.TypeBinaryUUID && len(data) == 16 {
			return uuidText(data)
		}
		return base64.StdEncoding.EncodeToString(data)
	}
	return reduce(rv, wire)
}

func jsonDoc(d bson.Raw, wire bool) map[string]any {
	out := map[string]any{}
	elems, _ := d.Elements()
	for _, el := range elems {
		out[el.Key()] = jsonValue(el.Value(), wire)
	}
	return out
}

func jsonArray(a bson.RawArray, wire bool) []any {
	out := []any{}
	vals, _ := a.Values()
	for _, v := range vals {
		out = append(out, jsonValue(v, wire))
	}
	return out
}

// jsonFloat keeps a float64 JSON can carry and spells NaN and the
// infinities as strings.
func jsonFloat(f float64) any {
	switch {
	case f != f:
		return "NaN"
	case f > 1.7976931348623157e308:
		return "Infinity"
	case f < -1.7976931348623157e308:
		return "-Infinity"
	}
	return f
}

// decimalValue is a decimal128 as the exact decimal text, coefficient and
// exponent expanded and never through float64, or the string NaN, Infinity
// or -Infinity.
func decimalValue(d bson.Decimal128) any {
	switch {
	case d.IsNaN():
		return "NaN"
	case d.IsInf() > 0:
		return "Infinity"
	case d.IsInf() < 0:
		return "-Infinity"
	}
	coef, exp, err := d.BigInt()
	if err != nil {
		return "NaN"
	}
	neg := coef.Sign() < 0
	digits := new(big.Int).Abs(coef).String()
	var s string
	switch {
	case exp >= 0:
		s = digits
		if digits != "0" {
			s += strings.Repeat("0", exp)
		}
	case len(digits) <= -exp:
		s = "0." + strings.Repeat("0", -exp-len(digits)) + digits
	default:
		s = digits[:len(digits)+exp] + "." + digits[len(digits)+exp:]
	}
	if neg {
		s = "-" + s
	}
	return json.Number(s)
}

// extJSON is the canonical Extended JSON text of a value, the form values
// with no counterpart in the table are hashed and sent as.
func extJSON(rv bson.RawValue) string {
	// A document {"v": value}: length, type, "v\x00", the value, 0.
	body := append([]byte{byte(rv.Type), 'v', 0}, rv.Value...)
	body = append(body, 0)
	n := len(body) + 4
	doc := append([]byte{byte(n), byte(n >> 8), byte(n >> 16), byte(n >> 24)}, body...)
	out, err := bson.MarshalExtJSON(bson.Raw(doc), true, false)
	if err != nil {
		return fmt.Sprintf("<%s>", rv.Type)
	}
	s := string(out)
	s = strings.TrimPrefix(s, `{"v":`)
	return strings.TrimSuffix(s, "}")
}

func uuidText(b []byte) string {
	const hexd = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for i, c := range b {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out = append(out, '-')
		}
		out = append(out, hexd[c>>4], hexd[c&15])
	}
	return string(out)
}
