package postgres

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/config"

	"github.com/since-sync/since/internal/version"
)

// decodeText converts one pgoutput text value into the Go value the
// reader's normalize produces for the same column, so a row hashes to the
// same version whether it was read from the database or from the WAL.
// The reader's test suite pins this equality for every column type in the
// test schema.
func decodeText(text []byte, col config.Column) any {
	s := string(text)
	switch {
	case col.Type == "boolean":
		// pgoutput sends a boolean as its output function prints it, "t"
		// or "f". A boolean cast to text, which is how the equality test
		// reproduces the feed's input, spells the same value "true" or
		// "false". Accept both so either source decodes alike.
		return s == "t" || s == "true"
	case col.Type == "bytea":
		return decodeBytea(s)
	case col.Type == "json" || col.Type == "jsonb":
		if j, ok := decodeJSON(text); ok {
			return j
		}
		return s
	case col.Type == "double precision" || col.Type == "real":
		// lib/pq parses every float column with strconv.ParseFloat at 64
		// bits, real included, so the reader holds a float64 that
		// version.Number canonicalizes. A decimal detour through
		// json.Number would part company with it on NaN and the
		// infinities, so parse the same way.
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f
		}
		return numberValue(s)
	case col.Kind == config.KindNumber:
		return numberValue(s)
	case col.Type == "date":
		if d, err := time.Parse("2006-01-02", s); err == nil {
			return version.Date(d)
		}
		return s
	case col.Kind == config.KindTime:
		return parsePgTime(s)
	}
	return s
}

// decodeBytea reads either of the two forms a server can print a bytea
// in, the way lib/pq's parseBytea does, so the column hashes alike
// whatever bytea_output is set to. The hex form, the default since
// Postgres 9.0, is a "\x" prefix and two hex digits per byte. The escape
// form spells a printable byte as itself, a backslash as two, and anything
// else as a backslash and three octal digits, so it must not be hex
// decoded: the escaped bytes "abcd" are four, not two.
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
		// A backslash no server would print. lib/pq fails the row here;
		// keep the byte as it came so the feed stays running.
		out = append(out, s[i])
		i++
	}
	return out
}

// pgTimeLayouts are the forms Postgres prints its date and time types in:
// first the timestamp types, with and without fractional seconds and with
// the three zone spellings it uses, then time and timetz, which carry no
// date. The zone of a timetz runs to minutes or, historically, to seconds,
// which is why lib/pq grows its own layout the same way. A value with no
// zone is UTC, as lib/pq reads it, and a time with no date lands on the
// zero date, as lib/pq's mustParse leaves it.
var pgTimeLayouts = []string{
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"15:04:05.999999999-07:00:00",
	"15:04:05.999999999-07:00",
	"15:04:05.999999999-07",
	"15:04:05.999999999",
}

func parsePgTime(s string) any {
	if t, ok := parsePgTimeLayouts(s); ok {
		return t
	}
	// Postgres prints the end of a day in a time or timetz column as
	// 24:00:00, which time.Parse rejects. lib/pq reads it as the next
	// midnight: it parses the value with 00:00:00 in place of the 24:00
	// and adds a day. Hour 24 is valid in no other Postgres time, so
	// replacing the hour alone matches that for every value a server can
	// print.
	if rest, ok := strings.CutPrefix(s, "24:"); ok {
		if t, ok := parsePgTimeLayouts("00:" + rest); ok {
			return t.Add(24 * time.Hour)
		}
	}
	return s
}

func parsePgTimeLayouts(s string) (time.Time, bool) {
	for _, layout := range pgTimeLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// tupleValues decodes a tuple into values by column name, using the
// relation message for names and the catalog for types. toasted lists the
// columns that were an unchanged TOAST value, which pgoutput does not
// send: the map lacks those columns and they cannot be hashed from this
// tuple. The caller decides whether a toasted column actually matters,
// since one excluded from sync does not require a fetch.
func tupleValues(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData, info config.TableInfo) (values map[string]any, toasted []string) {
	values = make(map[string]any, len(tuple.Columns))
	for i, c := range tuple.Columns {
		if i >= len(rel.Columns) {
			break
		}
		name := rel.Columns[i].Name
		switch c.DataType {
		case 'n':
			values[name] = nil
		case 'u':
			toasted = append(toasted, name)
		case 't':
			values[name] = decodeText(c.Data, info.Columns[name])
		case 'b':
			values[name] = c.Data
		}
	}
	return values, toasted
}

// decodeJSON decodes a json or jsonb value keeping numbers exact
// (json.Number), so 12345678901234567890 is delivered and hashed as
// stored rather than rounded through a float.
func decodeJSON(b []byte) (any, bool) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var j any
	if err := dec.Decode(&j); err != nil {
		return nil, false
	}
	return j, true
}
