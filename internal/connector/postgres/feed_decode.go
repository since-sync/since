package postgres

import (
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/config"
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
		if b, err := hex.DecodeString(strings.TrimPrefix(s, `\x`)); err == nil {
			return b
		}
		return []byte(s)
	case col.Type == "json" || col.Type == "jsonb":
		var j any
		if err := json.Unmarshal(text, &j); err == nil {
			return j
		}
		return s
	case col.Type == "double precision" || col.Type == "real":
		// lib/pq parses a float column with strconv.ParseFloat at the
		// column's width, so the reader holds a float64: NaN, the
		// infinities and a real's rounding do not survive a decimal
		// detour. Parse the same way to keep both paths on that form.
		bits := 64
		if col.Type == "real" {
			bits = 32
		}
		if f, err := strconv.ParseFloat(s, bits); err == nil {
			return f
		}
		return json.Number(s)
	case col.Kind == config.KindNumber:
		return json.Number(s)
	case col.Type == "date":
		if d, err := time.Parse("2006-01-02", s); err == nil {
			return d
		}
		return s
	case col.Kind == config.KindTime:
		return parsePgTime(s)
	}
	return s
}

// pgTimeLayouts are the forms Postgres prints timestamp and timestamptz
// in, with and without fractional seconds and with the three zone
// spellings it uses. A value with no zone is UTC, as lib/pq reads it.
var pgTimeLayouts = []string{
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
}

func parsePgTime(s string) any {
	for _, layout := range pgTimeLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t
		}
	}
	return s
}

// tupleValues decodes a tuple into values by column name, using the
// relation message for names and the catalog for types. toasted is true
// when any column was an unchanged TOAST value, which pgoutput does not
// send: the map then lacks that column and cannot be hashed.
func tupleValues(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData, info config.TableInfo) (map[string]any, bool) {
	values := make(map[string]any, len(tuple.Columns))
	toasted := false
	for i, c := range tuple.Columns {
		if i >= len(rel.Columns) {
			break
		}
		name := rel.Columns[i].Name
		switch c.DataType {
		case 'n':
			values[name] = nil
		case 'u':
			toasted = true
		case 't':
			values[name] = decodeText(c.Data, info.Columns[name])
		case 'b':
			values[name] = c.Data
		}
	}
	return values, toasted
}
