package sqlval

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// WireError is a pushed value that cannot be a value of its column. It
// names the column's type, what was sent (its JSON kind, never the value,
// so it is safe to log) and the forms the column accepts. Push prefixes
// the column name; it answers malformed.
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
	acceptDecimal   = "send a JSON number, or a number as a string"
	acceptFloat     = "send a JSON number"
	acceptBool      = "send true or false"
	acceptBytes     = "send the bytes as standard base64"
	acceptDate      = "send YYYY-MM-DD"
	acceptTimestamp = "send an RFC 3339 time such as 2026-10-24T09:30:00Z"
	acceptTime      = "send a time of day such as 09:30:00 or 09:30:00.5"
	acceptUUID      = "send a UUID such as `a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11`"
	acceptText      = "send a string"
	acceptJSON      = "send any JSON value"
	acceptNone      = "the column is never written by push"
)

// integerRange is the range of each integer type.
var integerRange = map[string][2]int64{
	"tinyint":  {0, 255},
	"smallint": {math.MinInt16, math.MaxInt16},
	"int":      {math.MinInt32, math.MaxInt32},
	"bigint":   {math.MinInt64, math.MaxInt64},
}

// maxDecimalDigits bounds the digits of a decimal sent in exponent form:
// SQL Server's decimal holds at most 38, so nothing beyond it can be a
// value, and expanding 1e999999999 would cost a gigabyte.
const maxDecimalDigits = 38

// FromWire maps a value as a pushed JSON body carries it (decoded with
// UseNumber: nil, bool, json.Number, string, map[string]any, []any) to the
// value Value gives once the database stores it in a column of col's type.
// Push compares the two, so a row pulled and sent back untouched writes
// nothing. A value that cannot be a value of the column is a *WireError.
//
// Rounding the database does on store (a decimal with more scale than the
// column, a datetime2 with more digits, a real with more precision) is
// not done here: the value then differs, is written, and the row read
// back is what the database kept, as on Postgres.
func FromWire(v any, col config.Column) (any, error) {
	if v == nil {
		return nil, nil
	}
	v = goNumber(v)
	typ := col.Type
	name := TypeName(typ)
	bad := func(accepts string) (any, error) {
		return nil, &WireError{Type: typ, Got: wireKind(v), Accepts: accepts}
	}
	switch name {
	case "tinyint", "smallint", "int", "bigint":
		s, ok := numberText(v)
		if !ok {
			return bad(acceptInteger)
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			// Also "1.0" and "1e3": an integer column takes digits only,
			// as pull delivers them.
			return bad(acceptInteger)
		}
		r := integerRange[name]
		if n < r[0] || n > r[1] {
			return bad(acceptInteger)
		}
		return n, nil
	case "decimal", "numeric", "money", "smallmoney":
		s, ok := numberText(v)
		if !ok {
			return bad(acceptDecimal)
		}
		plain, ok := plainDecimal(s)
		if !ok {
			return bad(acceptDecimal)
		}
		return json.Number(plain), nil
	case "real", "float":
		s, ok := numberText(v)
		if !ok {
			return bad(acceptFloat)
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			// SQL Server stores no NaN or infinity.
			return bad(acceptFloat)
		}
		if name == "real" && math.Abs(f) > math.MaxFloat32 {
			return bad(acceptFloat)
		}
		return f, nil
	case "bit":
		if b, ok := v.(bool); ok {
			return b, nil
		}
		return bad(acceptBool)
	case "char", "nchar":
		s, ok := v.(string)
		if !ok {
			return bad(acceptText)
		}
		return padText(s, typ), nil
	case "varchar", "nvarchar", "text", "ntext", "xml", "sysname":
		s, ok := v.(string)
		if !ok {
			return bad(acceptText)
		}
		return s, nil
	case "uniqueidentifier":
		s, ok := v.(string)
		if !ok {
			return bad(acceptUUID)
		}
		u, ok := canonicalUUID(s)
		if !ok {
			return bad(acceptUUID)
		}
		return u, nil
	case "binary", "varbinary", "image":
		var b []byte
		switch x := v.(type) {
		case []byte:
			b = x
		case string:
			d, err := base64.StdEncoding.DecodeString(x)
			if err != nil {
				return bad(acceptBytes)
			}
			b = d
		default:
			return bad(acceptBytes)
		}
		if name == "binary" {
			// binary(n) stores n bytes, zero padded, and returns them so.
			if n, ok := typeLength(typ); ok && len(b) < n {
				b = append(b, make([]byte, n-len(b))...)
			}
		}
		return b, nil
	case "date":
		switch x := v.(type) {
		case version.Date:
			return x, nil
		case string:
			if d, err := time.Parse("2006-01-02", strings.TrimSpace(x)); err == nil {
				return version.Date(d), nil
			}
		}
		return bad(acceptDate)
	case "datetime2", "datetime", "smalldatetime", "datetimeoffset":
		switch x := v.(type) {
		case time.Time:
			return x.UTC(), nil
		case string:
			if t, ok := ParseTime(strings.TrimSpace(x)); ok {
				// Compared as an instant: a time with an offset is the
				// same value at any offset, and one without a zone is
				// UTC, as Value reads a datetime2.
				return t.UTC(), nil
			}
		}
		return bad(acceptTimestamp)
	case "time":
		s, ok := v.(string)
		if !ok {
			return bad(acceptTime)
		}
		t, ok := parseTimeOfDay(strings.TrimSpace(s))
		if !ok {
			return bad(acceptTime)
		}
		return t, nil
	case "json":
		return v, nil
	case "rowversion":
		return bad(acceptNone)
	}
	return nil, Supported(typ)
}

// Param is a value FromWire returned as the parameter push sends for a
// column of col's type. The statement converts it with CAST(@p AS <the
// declared type>) (design 7.3), so decimals and bigints never pass
// through a float: decimals, times and UUIDs go as text. A varchar column
// gets an mssql.VarChar, never the driver's default nvarchar, so a
// comparison with a varchar key seeks instead of converting the column.
func Param(v any, col config.Column) (any, error) {
	if v == nil {
		return nil, nil
	}
	name := TypeName(col.Type)
	switch x := v.(type) {
	case json.Number:
		return string(x), nil
	case version.Date:
		return time.Time(x).UTC().Format("2006-01-02"), nil
	case time.Time:
		if name == "datetimeoffset" {
			return x.UTC().Format("2006-01-02T15:04:05.9999999Z07:00"), nil
		}
		return x.UTC().Format("2006-01-02T15:04:05.9999999"), nil
	case string:
		switch name {
		case "char", "varchar", "text":
			return mssql.VarChar(x), nil
		}
		return x, nil
	case map[string]any, []any:
		b, err := json.Marshal(x)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	}
	return v, nil
}

// goNumber turns a Go number, as a caller inside the process may pass
// one, into the json.Number a request body would have carried.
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
			_, b := version.Number(x)
			return string(b)
		}
		return json.Number(strconv.FormatFloat(x, 'g', -1, 64))
	}
	return v
}

// numberText is the text of a number sent bare or as a string, trimmed.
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

// plainDecimal writes a decimal number without an exponent, exactly: the
// digits are moved, never rounded through a float. A leading "+" is
// accepted, as SQL Server accepts it.
func plainDecimal(s string) (string, bool) {
	s = strings.TrimPrefix(s, "+")
	if !isJSONNumber(s) {
		return "", false
	}
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	mant, expText, hasExp := strings.Cut(strings.ToLower(s), "e")
	out := mant
	if hasExp {
		exp, err := strconv.Atoi(expText)
		if err != nil || exp > maxDecimalDigits || exp < -maxDecimalDigits {
			return "", false
		}
		intPart, frac, _ := strings.Cut(mant, ".")
		digits := intPart + frac
		point := len(intPart) + exp
		switch {
		case point <= 0:
			out = "0." + strings.Repeat("0", -point) + digits
		case point >= len(digits):
			out = digits + strings.Repeat("0", point-len(digits))
		default:
			out = digits[:point] + "." + digits[point:]
		}
	}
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
// with or without a zone, with a space instead of the T, and a bare date.
var timeLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02",
}

// ParseTime reads a time as a device sends it; one without a zone is UTC.
func ParseTime(s string) (time.Time, bool) {
	for _, l := range timeLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// parseTimeOfDay reads hh:mm[:ss[.fraction]] (at most seven fraction
// digits, as time(7) holds) and writes it as TimeText does.
func parseTimeOfDay(s string) (string, bool) {
	hms, frac, hasFrac := strings.Cut(s, ".")
	parts := strings.Split(hms, ":")
	if len(parts) < 2 || len(parts) > 3 || (hasFrac && len(parts) != 3) {
		return "", false
	}
	var n [3]int
	limits := [3]int{23, 59, 59}
	for i, p := range parts {
		if len(p) != 2 || !allDigits(p) {
			return "", false
		}
		n[i], _ = strconv.Atoi(p)
		if n[i] > limits[i] {
			return "", false
		}
	}
	ns := 0
	if hasFrac {
		if frac == "" || len(frac) > 7 || !allDigits(frac) {
			return "", false
		}
		ns, _ = strconv.Atoi((frac + "000000000")[:9])
	}
	return TimeText(n[0], n[1], n[2], ns), true
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}

// padText pads a value for a char(n) or nchar(n) column to n characters
// with spaces, as the column stores and returns it.
func padText(s, typ string) string {
	n, ok := typeLength(typ)
	if !ok {
		n = 1 // char without a length is char(1)
	}
	if l := len([]rune(s)); l < n {
		return s + strings.Repeat(" ", n-l)
	}
	return s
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

// errKey is the error of a key text that cannot be a key of its type.
var errKey = errors.New("key text is not a key of the column's type")
