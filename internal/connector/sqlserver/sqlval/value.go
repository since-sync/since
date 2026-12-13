// Package sqlval is the one place a SQL Server value becomes the Go value the
// version encoder hashes and the wire carries, and the way back for a pushed
// value (docs/design/sqlserver.md, section 7). Every path that reads a row
// (the poll, pull, rebuild, push reading a row back) hands it the value as
// github.com/microsoft/go-mssqldb returns it, with the column's declared
// type, so each type has exactly one conversion.
//
// The forms are chosen so the same logical row has the same version as on
// Postgres: the parity test pairs each value with the Postgres vector that
// holds the same data.
package sqlval

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/since-sync/since/internal/version"
)

// TypeName is a declared type without its modifiers, lower case:
// "decimal(5,2)" is "decimal", "NVARCHAR(MAX)" is "nvarchar". rowversion is
// spelled timestamp in the catalog; both read as "rowversion".
func TypeName(typ string) string {
	t := strings.ToLower(strings.TrimSpace(typ))
	if i := strings.IndexByte(t, '('); i >= 0 {
		t = strings.TrimSpace(t[:i])
	}
	if t == "timestamp" {
		return "rowversion"
	}
	return t
}

// typeLength reads n from "nchar(10)" or "binary(4)": the declared length,
// ok false for max or no length.
func typeLength(typ string) (int, bool) {
	open := strings.IndexByte(typ, '(')
	if open < 0 {
		return 0, false
	}
	rest := strings.TrimSuffix(strings.TrimSpace(typ[open+1:]), ")")
	if i := strings.IndexByte(rest, ','); i >= 0 {
		rest = rest[:i]
	}
	n, err := strconv.Atoi(strings.TrimSpace(rest))
	return n, err == nil && n > 0
}

// ErrUnsupported is returned for a type with no canonical value
// (docs/design/sqlserver.md section 1): sql_variant, geometry, geography,
// hierarchyid and CLR types. check-config names the column with the
// exclude hint.
var ErrUnsupported = errors.New("type has no canonical value; exclude the column")

// Excluded reports whether a column of this type is left out of the synced
// columns without configuration: rowversion changes on every write and
// cannot be written (design 7.2).
func Excluded(typ string) bool { return TypeName(typ) == "rowversion" }

// Supported reports whether a column of this type can be synced: nil for
// every type of the table in design 7.2 (rowversion included: it is
// excluded, not refused), ErrUnsupported otherwise.
func Supported(typ string) error {
	switch TypeName(typ) {
	case "bit", "tinyint", "smallint", "int", "bigint",
		"decimal", "numeric", "money", "smallmoney", "real", "float",
		"char", "varchar", "nchar", "nvarchar", "text", "ntext", "xml", "sysname",
		"uniqueidentifier", "binary", "varbinary", "image",
		"date", "time", "datetime2", "datetime", "smalldatetime", "datetimeoffset",
		"json", "rowversion":
		return nil
	}
	return fmt.Errorf("%s: %w", typ, ErrUnsupported)
}

// Row reduces a row as the driver returned it to the values the version
// encoder hashes. types gives each column's declared type; a rowversion
// column is left out. A value of an unsupported type, or one that is not
// what the driver returns for its type, is an error naming the column.
func Row(values map[string]any, types map[string]string) (version.Row, error) {
	row := make(version.Row, len(values))
	for name, v := range values {
		typ, ok := types[name]
		if !ok {
			return nil, fmt.Errorf("column %s: no declared type", name)
		}
		if Excluded(typ) {
			continue
		}
		h, err := Value(v, typ)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", name, err)
		}
		row[name] = h
	}
	return row, nil
}

// Value reduces one value, as the driver returns it for a column of type
// typ, to the Go value the version encoder takes (design 7.2):
//
//   - NULL is nil; bit is bool; the integer types are int64;
//   - decimal, numeric, money and smallmoney are their exact text as a
//     json.Number, scale digits included, never through a float;
//   - real is the float64 nearest the shortest text that round trips the
//     float32 (as Postgres prints a real), float is float64;
//   - the character types and xml are strings, padding kept;
//   - uniqueidentifier is the lowercase hyphenated string;
//   - binary types are []byte;
//   - date is a version.Date; datetime2, datetime and smalldatetime are a
//     time.Time in UTC holding the stored wall clock; datetimeoffset is the
//     instant in UTC, the offset dropped;
//   - time is the text hh:mm:ss with the fraction trimmed of trailing
//     zeros, as Postgres prints a time;
//   - json (SQL Server 2025) is decoded with exact numbers.
func Value(v any, typ string) (any, error) {
	if v == nil {
		return nil, nil
	}
	name := TypeName(typ)
	bad := func() (any, error) {
		return nil, fmt.Errorf("a %T is not a value of type %s", v, typ)
	}
	switch name {
	case "bit":
		switch x := v.(type) {
		case bool:
			return x, nil
		case int64:
			return x != 0, nil
		}
		return bad()
	case "tinyint", "smallint", "int", "bigint":
		if n, ok := asInt64(v); ok {
			return n, nil
		}
		return bad()
	case "decimal", "numeric", "money", "smallmoney":
		s, ok := decimalText(v)
		if !ok {
			return bad()
		}
		return json.Number(s), nil
	case "real":
		switch x := v.(type) {
		case float32:
			return float32Value(x), nil
		case float64:
			return float32Value(float32(x)), nil
		}
		return bad()
	case "float":
		switch x := v.(type) {
		case float64:
			return x, nil
		case float32:
			return float64(x), nil
		}
		return bad()
	case "char", "varchar", "nchar", "nvarchar", "text", "ntext", "xml", "sysname":
		switch x := v.(type) {
		case string:
			return x, nil
		case []byte:
			return string(x), nil
		}
		return bad()
	case "uniqueidentifier":
		s, ok := uuidText(v)
		if !ok {
			return bad()
		}
		return s, nil
	case "binary", "varbinary", "image":
		if b, ok := v.([]byte); ok {
			return b, nil
		}
		return bad()
	case "date":
		if t, ok := v.(time.Time); ok {
			y, m, d := t.Date()
			return version.Date(time.Date(y, m, d, 0, 0, 0, 0, time.UTC)), nil
		}
		return bad()
	case "datetime2", "datetime", "smalldatetime":
		if t, ok := v.(time.Time); ok {
			return wallUTC(t), nil
		}
		return bad()
	case "datetimeoffset":
		if t, ok := v.(time.Time); ok {
			return t.UTC(), nil
		}
		return bad()
	case "time":
		if t, ok := v.(time.Time); ok {
			return TimeText(t.Hour(), t.Minute(), t.Second(), t.Nanosecond()), nil
		}
		return bad()
	case "json":
		var text []byte
		switch x := v.(type) {
		case string:
			text = []byte(x)
		case []byte:
			text = x
		default:
			return bad()
		}
		j, ok := decodeJSON(text)
		if !ok {
			return nil, fmt.Errorf("a json value that does not parse")
		}
		return j, nil
	case "rowversion":
		return nil, fmt.Errorf("rowversion columns are never synced")
	}
	return nil, Supported(typ)
}

// asInt64 reads the integer types as the driver returns them.
func asInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case int16:
		return int64(x), true
	case int8:
		return int64(x), true
	case uint8:
		return int64(x), true
	case int:
		return int64(x), true
	}
	return 0, false
}

// decimalText is the exact text of a decimal, numeric or money value: the
// driver returns it as []byte holding the digits with the column's scale
// ("1.50", "12.3400").
func decimalText(v any) (string, bool) {
	var s string
	switch x := v.(type) {
	case []byte:
		s = string(x)
	case string:
		s = x
	case json.Number:
		s = string(x)
	default:
		return "", false
	}
	s = strings.TrimSpace(s)
	if !isJSONNumber(s) {
		return "", false
	}
	return s, true
}

// float32Value is a real as Postgres hashes it: the float64 nearest the
// shortest decimal text that round trips the float32. float64(f) would
// carry the float32's binary error into the hash (0.1 would hash as
// 0.10000000149011612).
func float32Value(f float32) float64 {
	if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
		return float64(f)
	}
	g, _ := strconv.ParseFloat(strconv.FormatFloat(float64(f), 'g', -1, 32), 64)
	return g
}

// wallUTC is the stored wall clock of a value with no zone, read as UTC
// whatever location the driver gave it.
func wallUTC(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}

// TimeText is a time of day as Postgres prints a time: hh:mm:ss, then a
// point and the fraction only when it is not zero, trimmed of trailing
// zeros. time(7) keeps its seventh digit when it has one.
func TimeText(h, m, s, ns int) string {
	out := fmt.Sprintf("%02d:%02d:%02d", h, m, s)
	if ns == 0 {
		return out
	}
	frac := strings.TrimRight(fmt.Sprintf("%09d", ns), "0")
	return out + "." + frac
}

// uuidText is a uniqueidentifier as lowercase hyphenated text. The driver
// returns the 16 bytes as SQL Server stores them (the first three groups
// little endian); mssql.UniqueIdentifier puts them in textual order.
func uuidText(v any) (string, bool) {
	switch x := v.(type) {
	case []byte:
		if len(x) != 16 {
			return "", false
		}
		var u mssql.UniqueIdentifier
		if err := u.Scan(x); err != nil {
			return "", false
		}
		return strings.ToLower(u.String()), true
	case mssql.UniqueIdentifier:
		return strings.ToLower(x.String()), true
	case string:
		return canonicalUUID(x)
	}
	return "", false
}

// canonicalUUID writes a UUID lowercase and hyphenated. Braces, missing
// hyphens and capitals are accepted, as SQL Server accepts them.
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

// decodeJSON decodes a json value keeping numbers exact.
func decodeJSON(b []byte) (any, bool) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var j any
	if err := dec.Decode(&j); err != nil {
		return nil, false
	}
	if dec.More() {
		return nil, false
	}
	return j, true
}

// isJSONNumber reports whether s is a number as JSON writes it.
func isJSONNumber(s string) bool {
	i := 0
	if i < len(s) && s[i] == '-' {
		i++
	}
	if i >= len(s) {
		return false
	}
	if s[i] == '0' {
		i++
	} else if s[i] >= '1' && s[i] <= '9' {
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < len(s) && s[i] == '.' {
		i++
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	return i == len(s)
}

// ToWire is a reduced value (what Value returns) as pull sends it in JSON
// (design 7.3): decimals and money as JSON numbers with every digit,
// floats as JSON numbers, uniqueidentifier as a string, binary as standard
// base64 (encoding/json writes []byte so), dates as YYYY-MM-DD and times
// as RFC 3339 UTC with a Z. Every reduced value already has that JSON
// form, so it is returned as it is; NaN and the infinities, which SQL
// Server cannot store, are spelled as strings should one ever arrive.
func ToWire(v any) any {
	if f, ok := v.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
		_, b := version.Number(f)
		return string(b)
	}
	return v
}
