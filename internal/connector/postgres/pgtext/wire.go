package pgtext

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// WireError is a pushed value that cannot be a value of its column. It
// names the column's type, what was sent (its JSON kind, never the value,
// so it is safe to log) and the forms the column accepts. Push prefixes
// the column name.
type WireError struct {
	Type    string
	Got     string
	Accepts string
}

func (e *WireError) Error() string {
	return fmt.Sprintf("%s; %s is not one of its values: %s", e.Type, e.Got, e.Accepts)
}

// The forms each kind of column accepts, as the client guide lists them.
const (
	acceptInteger   = "send a JSON number with no fraction, such as 42"
	acceptNumeric   = "send a JSON number (or a number as a string), or the string NaN, Infinity or -Infinity"
	acceptMoney     = "send the string pull delivered, such as `$1,234.56`; a device never composes it"
	acceptBool      = "send true or false"
	acceptBytes     = "send the bytes as standard base64"
	acceptDate      = "send YYYY-MM-DD, or the string pull delivered (infinity, -infinity, a BC date)"
	acceptTimestamp = "send an RFC 3339 time such as 2026-10-24T09:30:00Z, or the string pull delivered (infinity, -infinity, a BC time)"
	acceptUUID      = "send a UUID such as `a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11`"
	acceptText      = "send a string"
	acceptArray     = "send the array literal pull delivered as a string, such as `{a,\"b c\"}`"
	acceptString    = "send the string pull delivered"
)

// maxNumericExponent bounds the exponent of a numeric sent in exponent
// form. Postgres's numeric holds at most 131072 digits before the point
// and 16383 after, so nothing beyond it can be a value, and expanding
// 1e999999999 to plain digits would cost a gigabyte.
const maxNumericExponent = 131072 + 16383

// FromWire maps a value as a pushed JSON body carries it (decoded with
// UseNumber: nil, bool, json.Number, string, map[string]any, []any) to the
// Go value Decode gives for the text the database prints once it stores
// that value in a column of col's type. Push compares the two, so a row
// pulled and sent back untouched is the database's row on every path and
// nothing is written.
//
// Forms the database alone can judge (money, oid, ranges, arrays, enums,
// inet, time, timetz, interval, BC and infinite dates and timestamps, any
// other type) are passed through as the strings sent: the database is the
// last word on them. A value that cannot be a value of the column at all,
// such as a number for a text column or a string that is no time for a
// timestamp, is a *WireError.
func FromWire(v any, col config.Column) (any, error) {
	if v == nil {
		return nil, nil
	}
	v = goNumber(v)
	typ := TypeName(col)
	bad := func(accepts string) (any, error) {
		return nil, &WireError{Type: col.Type, Got: wireKind(v), Accepts: accepts}
	}
	switch typ {
	case "smallint", "integer", "bigint":
		s, ok := numberText(v)
		if !ok {
			return bad(acceptInteger)
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, nil
		} else if errors.Is(err, strconv.ErrRange) {
			// Digits past int64: no column of these types holds them,
			// and the database says so in its own words.
			return json.Number(s), nil
		}
		return bad(acceptInteger)
	case "numeric":
		if s, ok := v.(string); ok {
			if spelled, ok := nonFiniteSpelling(s); ok {
				return spelled, nil
			}
		}
		s, ok := numberText(v)
		if !ok {
			return bad(acceptNumeric)
		}
		plain, ok := plainDecimal(s)
		if !ok {
			return bad(acceptNumeric)
		}
		return json.Number(plain), nil
	case "real", "double precision":
		f, ok := wireFloat(v)
		if !ok {
			return bad(acceptNumeric)
		}
		// A real is taken exactly as Decode takes the stored text: at 64
		// bits, never rounded to float32 here. The number pull delivered
		// is that float64, so it compares equal and writes nothing; one
		// with more precision than real holds differs, is written, and
		// the database rounds it (push hands the stored value back).
		// Only a value no real can hold is refused, as the database would.
		if typ == "real" && !math.IsInf(f, 0) && math.Abs(f) > math.MaxFloat32 {
			return bad(acceptNumeric)
		}
		return f, nil
	case "money":
		if s, ok := v.(string); ok {
			return s, nil
		}
		return bad(acceptMoney)
	case "boolean":
		if b, ok := v.(bool); ok {
			return b, nil
		}
		return bad(acceptBool)
	case "bytea":
		if b, ok := v.([]byte); ok {
			return b, nil
		}
		s, ok := v.(string)
		if !ok {
			return bad(acceptBytes)
		}
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return bad(acceptBytes)
		}
		return b, nil
	case "date":
		switch x := v.(type) {
		case version.Date:
			return x, nil
		case time.Time:
			y, m, d := x.UTC().Date()
			return version.Date(time.Date(y, m, d, 0, 0, 0, 0, time.UTC)), nil
		}
		s, ok := v.(string)
		if !ok {
			return bad(acceptDate)
		}
		t := strings.TrimSpace(s)
		// A calendar day, not a moment: a full timestamp would be cut to
		// its UTC day, a day early or late for a user far from UTC.
		if d, err := time.Parse("2006-01-02", t); err == nil {
			return version.Date(d), nil
		}
		if outsideTimeRange(t) {
			return s, nil
		}
		return bad(acceptDate)
	case "timestamp without time zone", "timestamp with time zone":
		switch x := v.(type) {
		case time.Time:
			return x.UTC(), nil
		case version.Date:
			return time.Time(x).UTC(), nil
		}
		s, ok := v.(string)
		if !ok {
			return bad(acceptTimestamp)
		}
		t := strings.TrimSpace(s)
		if tm, ok := ParseTime(t); ok {
			// Compared as an instant: the same moment at any offset is
			// the same value, and a time without a zone is UTC, as
			// Decode reads a timestamp without time zone.
			return tm.UTC(), nil
		}
		if outsideTimeRange(t) {
			return s, nil
		}
		// Not a time Since can read: the database would take words such
		// as "yesterday" and store a moment nobody sent.
		return bad(acceptTimestamp)
	case "uuid":
		s, ok := v.(string)
		if !ok {
			return bad(acceptUUID)
		}
		u, ok := canonicalUUID(s)
		if !ok {
			return bad(acceptUUID)
		}
		return u, nil
	case "json", "jsonb":
		// Already decoded, numbers exact, as Decode decodes the stored
		// text.
		return v, nil
	case "text", "character varying", "character", "citext", "name":
		s, ok := v.(string)
		if !ok {
			return bad(acceptText)
		}
		return padChar(s, col), nil
	case "oid":
		// Delivered as its text; a number is its digits, as the database
		// prints them.
		switch x := v.(type) {
		case string:
			return x, nil
		case json.Number:
			return string(x), nil
		}
		return bad(acceptString)
	case "time without time zone", "time with time zone", "interval":
		if s, ok := v.(string); ok {
			return s, nil
		}
		return bad(acceptString)
	}
	if strings.HasSuffix(typ, "[]") {
		if s, ok := v.(string); ok {
			return s, nil
		}
		return bad(acceptArray)
	}
	switch col.Kind {
	case config.KindString:
		s, ok := v.(string)
		if !ok {
			return bad(acceptText)
		}
		return padChar(s, col), nil
	case config.KindNumber:
		// oid and the other numeric-category types Decode keeps as their
		// text: a number is its digits, as the database prints them.
		switch x := v.(type) {
		case string:
			return x, nil
		case json.Number:
			return string(x), nil
		}
		return bad(acceptString)
	case config.KindTime, config.KindBool, config.KindBinary, config.KindUUID:
		// time, timetz and any other type of these categories Decode
		// keeps as its text.
		if s, ok := v.(string); ok {
			return s, nil
		}
		return bad(acceptString)
	}
	// Types Since knows nothing of (enums, inet, ranges, interval,
	// composites, extensions): a string or number is its text, anything
	// else goes as sent and the database judges it.
	switch x := v.(type) {
	case string:
		return padChar(x, col), nil
	case json.Number:
		return string(x), nil
	}
	return v, nil
}

// goNumber turns a Go number, as a caller inside the process may pass
// one, into the json.Number a request body would have carried. The other
// Go values Decode produces (times, dates, bytes) are taken by the rules
// of the types that produce them.
func goNumber(v any) any {
	switch x := v.(type) {
	case int:
		return json.Number(strconv.Itoa(x))
	case int32:
		return json.Number(strconv.FormatInt(int64(x), 10))
	case int64:
		return json.Number(strconv.FormatInt(x, 10))
	case float32:
		return goNumber(float64(x))
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			// JSON spells them as strings; so does pull.
			_, b := version.Number(x)
			return string(b)
		}
		return json.Number(strconv.FormatFloat(x, 'g', -1, 64))
	}
	return v
}

// numberText is the text of a number sent bare or as a string, trimmed.
// A number sent as a string compares like the same number sent bare, so a
// retry of it is recognized.
func numberText(v any) (string, bool) {
	switch x := v.(type) {
	case json.Number:
		return string(x), true
	case string:
		s := strings.TrimSpace(x)
		return s, s != ""
	}
	return "", false
}

// wireFloat reads a float column's value: a number, a number as a string,
// or NaN and the infinities as pull spells them. A value past the range
// of a double is no value of the column.
func wireFloat(v any) (float64, bool) {
	if s, ok := v.(string); ok {
		if spelled, ok := nonFiniteSpelling(s); ok {
			f, _ := strconv.ParseFloat(spelled, 64)
			return f, true
		}
	}
	s, ok := numberText(v)
	if !ok {
		return 0, false
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		// Out of range, or not a number. NaN and the infinities were
		// read above, in the spellings Postgres accepts.
		return 0, false
	}
	return f, true
}

// nonFiniteSpelling maps the spellings Postgres accepts for NaN and the
// infinities (any case, "inf" for "infinity", an optional "+") to the one
// it prints.
func nonFiniteSpelling(s string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "nan":
		return "NaN", true
	case "infinity", "+infinity", "inf", "+inf":
		return "Infinity", true
	case "-infinity", "-inf":
		return "-Infinity", true
	}
	return "", false
}

// plainDecimal writes a decimal number without an exponent, exactly: the
// digits are moved, never rounded through a float, so a 40-digit value or
// 1.5e2 compares as the database prints it after storing it. A leading
// "+" is accepted, as Postgres accepts it.
func plainDecimal(s string) (string, bool) {
	s = strings.TrimPrefix(s, "+")
	if !isJSONNumber(s) {
		return "", false
	}
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	mant, expText, hasExp := strings.Cut(strings.ToLower(s), "e")
	if !hasExp {
		if neg {
			return "-" + mant, true
		}
		return mant, true
	}
	exp, err := strconv.Atoi(expText)
	if err != nil || exp > maxNumericExponent || exp < -maxNumericExponent {
		return "", false
	}
	intPart, frac, _ := strings.Cut(mant, ".")
	digits := intPart + frac
	point := len(intPart) + exp
	var out string
	switch {
	case point <= 0:
		out = "0." + strings.Repeat("0", -point) + digits
	case point >= len(digits):
		out = digits + strings.Repeat("0", point-len(digits))
	default:
		out = digits[:point] + "." + digits[point:]
	}
	// Leading zeros are not JSON; trailing ones are scale, which the
	// encoder strips.
	if i, f, ok := strings.Cut(out, "."); ok {
		i = strings.TrimLeft(i, "0")
		if i == "" {
			i = "0"
		}
		out = i + "." + f
	} else {
		out = strings.TrimLeft(out, "0")
		if out == "" {
			out = "0"
		}
	}
	if neg {
		out = "-" + out
	}
	return out, true
}

// timeLayouts are the spellings of a moment a device may send: RFC 3339
// with or without a zone, with a space instead of the T, Postgres's own
// offset forms, and a bare date. A time without a zone is read as UTC.
var timeLayouts = append([]string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
}, append(zonedLayouts, "2006-01-02")...)

// ParseTime reads a time as a device sends it (see timeLayouts).
func ParseTime(s string) (time.Time, bool) {
	for _, l := range timeLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// outsideTimeRange reports whether s is a date or time Postgres prints but
// Decode keeps as text: infinity, a BC value, or a year past 9999. Such a
// value travels as that text and comes back as it.
func outsideTimeRange(s string) bool {
	switch s {
	case "infinity", "-infinity":
		return true
	}
	if strings.HasSuffix(s, " BC") {
		return true
	}
	// A year of five or more digits.
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	return i >= 5 && i < len(s) && s[i] == '-'
}

// canonicalUUID writes a UUID the way Postgres prints it: lowercase,
// hyphenated. Braces, missing hyphens and capitals are accepted, as
// Postgres accepts them.
func canonicalUUID(s string) (string, bool) {
	t := strings.ToLower(strings.TrimSpace(s))
	t = strings.TrimSuffix(strings.TrimPrefix(t, "{"), "}")
	t = strings.ReplaceAll(t, "-", "")
	if len(t) != 32 {
		return "", false
	}
	for i := 0; i < len(t); i++ {
		if c := t[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return "", false
		}
	}
	return t[0:8] + "-" + t[8:12] + "-" + t[12:16] + "-" + t[16:20] + "-" + t[20:32], true
}

// padChar pads a value for a char(n) column to n characters with spaces,
// as the column stores and prints it, so "ab" sent for "ab " is the same
// value. Other columns keep the string as sent.
func padChar(s string, col config.Column) string {
	typ := col.Type
	if col.Base != "" {
		typ = col.Base
	}
	n, ok := charLength(typ)
	if !ok {
		return s
	}
	if l := len([]rune(s)); l < n {
		return s + strings.Repeat(" ", n-l)
	}
	return s
}

// charLength reads n from "character(n)", the spelling format_type gives
// char(n). "character varying(n)" is not padded.
func charLength(typ string) (int, bool) {
	rest, ok := strings.CutPrefix(typ, "character(")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimSuffix(rest, ")"))
	return n, err == nil && n > 0
}

// wireKind names what was sent, for an error that must not quote it.
func wireKind(v any) string {
	switch v.(type) {
	case string:
		return "this string"
	case bool:
		return "a boolean"
	case json.Number:
		return "a number"
	case map[string]any:
		return "an object"
	case []any:
		return "an array"
	}
	return fmt.Sprintf("a %T", v)
}

// FloatText is a float column's value in Postgres's input form: the
// shortest decimal that round-trips, and NaN and the infinities spelled
// as Postgres reads them (Go's own "+Inf" is not one of them).
func FloatText(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}
