// Package pgtext is the one place a Postgres value becomes the Go value the
// version encoder hashes and the wire carries. Every path that reads a row
// (the feed from pgoutput, pull and rebuild from a SELECT, push from its
// RETURNING) hands it the value as Postgres's own text output, printed under
// the session settings in Session, so each type has exactly one conversion
// and no second one that must agree with it.
//
// The per-type rules are the type table of docs/design/spec-version.md.
// Type names are matched here and nowhere else.
package pgtext

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// Decode maps one value, as Postgres prints it, to the value
// version.Canonical expects for a column of col's type. isNull is SQL NULL,
// which is distinct from an empty text: an empty string stays a string.
//
// A text a rule cannot parse (a timestamp before year 1, which Postgres
// prints with a "BC" suffix, or the infinite dates and timestamps) is kept
// as the string Postgres printed, so it still hashes the same on every
// path.
func Decode(text []byte, isNull bool, col config.Column) any {
	if isNull {
		return nil
	}
	s := string(text)
	switch TypeName(col) {
	case "smallint", "integer", "bigint":
		// Every value fits an int64, the type pull has always delivered
		// them as; it hashes as the decimal digits (tag 2).
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n
		}
		return s
	case "numeric":
		// NaN and the infinities are not JSON numbers and travel as the
		// strings Postgres spells them (tag 4); a json.Number holding
		// them would fail the page's encoding.
		return number(s)
	case "real", "double precision":
		// Parsed at 64 bits, real included, so version.Number applies:
		// a real hashes as the float64 nearest its printed text, which
		// with extra_float_digits = 3 is the shortest text that round
		// trips the float32. NaN and the infinities parse to the IEEE
		// values and keep their spellings under tag 3.
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f
		}
		return s
	case "boolean":
		switch s {
		case "t":
			return true
		case "f":
			return false
		}
		return s
	case "bytea":
		return decodeBytea(s)
	case "date":
		if d, err := time.Parse("2006-01-02", s); err == nil {
			return version.Date(d)
		}
		return s
	case "timestamp without time zone":
		// No zone is read as UTC, so the moment does not depend on
		// where Since runs.
		if t, err := time.Parse("2006-01-02 15:04:05.999999999", s); err == nil {
			return t
		}
		return s
	case "timestamp with time zone":
		if t, ok := parseZoned(s); ok {
			return t.UTC()
		}
		return s
	case "json", "jsonb":
		if j, ok := decodeJSON(text); ok {
			return j
		}
		return s
	}
	// money (under lc_monetary = C), text and character types with
	// char(n) keeping its padding, uuid, time and timetz, interval,
	// arrays, enums and every other type: the output text, tag 4.
	return s
}

// TypeName is the type a column's values follow: the base type of a
// domain, otherwise the column's own, as format_type prints it with any
// type modifier removed ("numeric(10,2)" is "numeric", "timestamp(3) with
// time zone" is "timestamp with time zone"). An array keeps its "[]", so
// it never matches its element type's rule.
func TypeName(col config.Column) string {
	t := col.Type
	if col.Base != "" {
		t = col.Base
	}
	for {
		open := strings.IndexByte(t, '(')
		if open < 0 {
			return t
		}
		end := strings.IndexByte(t[open:], ')')
		if end < 0 {
			return t
		}
		t = t[:open] + t[open+end+1:]
	}
}

// number is an integer or numeric value: exact, as a json.Number, when the
// text is a JSON number, otherwise the string as printed.
func number(s string) any {
	if isJSONNumber(s) {
		return json.Number(s)
	}
	return s
}

// zonedLayouts are the forms a timestamp with time zone prints in under
// DateStyle = ISO: the offset to hours, to minutes, or (for zones whose
// historical offsets were not whole minutes) to seconds. Under TimeZone =
// UTC it is always "+00", the others are kept for a session where a
// pooler changed TimeZone after the self-check.
var zonedLayouts = []string{
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999-07:00:00",
}

func parseZoned(s string) (time.Time, bool) {
	for _, l := range zonedLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// decodeBytea reads either form a server can print a bytea in. The hex
// form (bytea_output = hex, pinned by Session) is "\x" and two hex digits
// per byte. The escape form is handled too, so a value printed by a
// session that slipped past the check still decodes: it spells a printable
// byte as itself, a backslash as two, and anything else as a backslash and
// three octal digits, so it must not be hex decoded.
func decodeBytea(s string) []byte {
	if hexed, ok := strings.CutPrefix(s, `\x`); ok {
		if b, err := hex.DecodeString(hexed); err == nil {
			return b
		}
		return []byte(s)
	}
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); {
		if s[i] != '\\' {
			out = append(out, s[i])
			i++
			continue
		}
		if i+1 < len(s) && s[i+1] == '\\' {
			out = append(out, '\\')
			i += 2
			continue
		}
		if i+4 <= len(s) {
			if b, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				out = append(out, byte(b))
				i += 4
				continue
			}
		}
		// A backslash no server would print: keep the byte as it came
		// so the feed stays running.
		out = append(out, s[i])
		i++
	}
	return out
}

// decodeJSON decodes a json or jsonb value keeping numbers exact
// (json.Number), so 12345678901234567890 is delivered and hashed as stored
// rather than rounded through a float.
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

// Setting is one session setting the text forms depend on.
type Setting struct {
	Name, Value string
	// ok accepts what SHOW reports for it. DateStyle reports its date
	// order too ("ISO, MDY"), which the ISO output does not depend on.
	ok func(string) bool
}

func equal(v string) func(string) bool {
	return func(got string) bool { return strings.EqualFold(got, v) }
}

// Session is what every connection Since opens sets, the replication
// connection included, so the text Postgres prints cannot vary with the
// server's, database's or role's defaults.
var Session = []Setting{
	{Name: "DateStyle", Value: "ISO", ok: func(got string) bool {
		return strings.EqualFold(got, "ISO") || strings.HasPrefix(strings.ToUpper(got), "ISO,")
	}},
	{Name: "TimeZone", Value: "UTC", ok: equal("UTC")},
	{Name: "IntervalStyle", Value: "postgres", ok: equal("postgres")},
	{Name: "extra_float_digits", Value: "3", ok: equal("3")},
	{Name: "lc_monetary", Value: "C", ok: equal("C")},
	{Name: "bytea_output", Value: "hex", ok: equal("hex")},
	{Name: "client_encoding", Value: "UTF8", ok: equal("UTF8")},
}

// Options is the Session settings as the libpq "options" connection
// parameter: "-c name=value" for each. Settings passed this way outrank a
// database's or role's defaults (ALTER DATABASE/ROLE ... SET) and
// postgresql.conf.
func Options() string {
	parts := make([]string, len(Session))
	for i, s := range Session {
		parts[i] = "-c " + s.Name + "=" + s.Value
	}
	return strings.Join(parts, " ")
}

// CheckQuery reads back every Session setting in one row, in Session
// order. It is plain SQL, so it runs on a replication connection too.
func CheckQuery() string {
	parts := make([]string, len(Session))
	for i, s := range Session {
		parts[i] = "current_setting('" + s.Name + "')"
	}
	return "SELECT " + strings.Join(parts, ", ")
}

// Check compares CheckQuery's row with Session and names every setting
// that did not take. A connection pooler that resets or rewrites startup
// parameters is the usual cause, since nothing set in the database can
// outrank them.
func Check(got []string) error {
	if len(got) != len(Session) {
		return fmt.Errorf("session settings: read %d values, want %d", len(got), len(Session))
	}
	var bad []string
	for i, s := range Session {
		if !s.ok(got[i]) {
			bad = append(bad, fmt.Sprintf("%s is %q, want %q", s.Name, got[i], s.Value))
		}
	}
	if len(bad) == 0 {
		return nil
	}
	return fmt.Errorf("the database session did not take the settings Since sets on every connection (%s); "+
		"row versions depend on them. Since passes them in the connection's options parameter: "+
		"if a connection pooler is in between, let it pass options through, or connect to Postgres directly",
		strings.Join(bad, "; "))
}
