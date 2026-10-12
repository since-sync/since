package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// Postgres's text output format is exactly what pgoutput sends, so
// selecting every column as ::text reproduces the feed's input. The feed
// must hash it to the same version the reader computes.
func TestDecodeTextMatchesReader(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()
	for _, table := range []string{"assets", "employees", "training_records"} {
		info := r.tables[table]
		cols := r.Columns(table)
		sel := make([]string, len(cols))
		for i, c := range cols {
			sel[i] = pq.QuoteIdentifier(c) + "::text"
		}
		rows, err := r.db.Query("SELECT " + strings.Join(sel, ", ") + " FROM " + r.qualified(table) + " ORDER BY 1")
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			dest := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range dest {
				ptrs[i] = &dest[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			vals := map[string]any{}
			for i, c := range cols {
				if dest[i].Valid {
					vals[c] = decodeText([]byte(dest[i].String), info.Columns[c])
				} else {
					vals[c] = nil
				}
			}
			keyParts := make([]string, len(info.PrimaryKey))
			for i, pk := range info.PrimaryKey {
				keyParts[i] = asText(vals[pk])
			}
			key := strings.Join(keyParts, "\x1f")
			fetched, err := r.Fetch(ctx, table, []string{key})
			if err != nil || len(fetched) != 1 {
				t.Fatalf("%s %s: fetch %v %v", table, key, fetched, err)
			}
			if got := version.Of(vals); got != fetched[0].Version {
				t.Errorf("%s %s: feed %s, reader %s\nfeed=%v\nreader=%v", table, key, got, fetched[0].Version, vals, fetched[0].Values)
			}
			n++
		}
		if n == 0 {
			t.Errorf("%s: no rows", table)
		}
	}
}

// gadgets has a stored generated column ("twice") that the catalog must
// leave out of Columns, since Postgres never puts it in the WAL before
// version 18. The feed and the reader must still hash a gadgets row
// identically over the columns that remain.
func TestDecodeTextMatchesReaderForGeneratedColumnTable(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, gadgetsOnly)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	r := NewReader(cat, cfg)
	ctx := context.Background()

	const table = "gadgets"
	info := r.tables[table]
	cols := r.Columns(table)
	for _, c := range cols {
		if c == "twice" {
			t.Fatal("the generated column must not be among the synced columns")
		}
	}
	sel := make([]string, len(cols))
	for i, c := range cols {
		sel[i] = pq.QuoteIdentifier(c) + "::text"
	}
	rows, err := r.db.Query("SELECT " + strings.Join(sel, ", ") + " FROM " + r.qualified(table) + " ORDER BY 1")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		dest := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range dest {
			ptrs[i] = &dest[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		vals := map[string]any{}
		for i, c := range cols {
			if dest[i].Valid {
				vals[c] = decodeText([]byte(dest[i].String), info.Columns[c])
			} else {
				vals[c] = nil
			}
		}
		keyParts := make([]string, len(info.PrimaryKey))
		for i, pk := range info.PrimaryKey {
			keyParts[i] = asText(vals[pk])
		}
		key := strings.Join(keyParts, "\x1f")
		fetched, err := r.Fetch(ctx, table, []string{key})
		if err != nil || len(fetched) != 1 {
			t.Fatalf("%s %s: fetch %v %v", table, key, fetched, err)
		}
		if got := version.Of(vals); got != fetched[0].Version {
			t.Errorf("%s %s: feed %s, reader %s\nfeed=%v\nreader=%v", table, key, got, fetched[0].Version, vals, fetched[0].Values)
		}
		n++
	}
	if n == 0 {
		t.Error("gadgets: no rows")
	}
}

// Column types and values the seeded schema has no row for: real, the
// float special values, time, timetz and a bytea in either output format.
// Each literal is read from the server twice, once as the driver's own
// value, which the reader normalizes, and once as text, which the feed
// decodes. The two must hash alike, and taking the expectation from lib/pq
// itself keeps the test from certifying a divergence.
func TestDecodeTextMatchesDriverPerType(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()
	f8 := config.Column{Kind: config.KindNumber, Type: "double precision"}
	f4 := config.Column{Kind: config.KindNumber, Type: "real"}
	num := config.Column{Kind: config.KindNumber, Type: "numeric"}
	tm := config.Column{Kind: config.KindTime, Type: "time without time zone"}
	tmz := config.Column{Kind: config.KindTime, Type: "time with time zone"}
	ts := config.Column{Kind: config.KindTime, Type: "timestamp without time zone"}
	by := config.Column{Kind: config.KindBinary, Type: "bytea"}
	for _, c := range []struct {
		col     config.Column
		cast    string
		literal string
		// bytea is the bytea_output to read this case under, for the two
		// forms a server can print a bytea in.
		bytea string
	}{
		{col: f4, cast: "real", literal: "0.1"},
		{col: f4, cast: "real", literal: "(1.0/3)"},
		{col: f8, cast: "double precision", literal: "12.5"},
		{col: f8, cast: "double precision", literal: "100"},
		{col: f8, cast: "double precision", literal: "'NaN'"},
		{col: f8, cast: "double precision", literal: "'Infinity'"},
		{col: f8, cast: "double precision", literal: "'-Infinity'"},
		{col: num, cast: "numeric", literal: "'31.50'"},
		{col: tm, cast: "time", literal: "'10:30:00'"},
		{col: tm, cast: "time", literal: "'10:30:00.5'"},
		{col: tm, cast: "time", literal: "'24:00:00'"},
		{col: tmz, cast: "timetz", literal: "'10:30:00+05:30'"},
		{col: tmz, cast: "timetz", literal: "'10:30:00-07'"},
		{col: tmz, cast: "timetz", literal: "'24:00:00+00'"},
		{col: ts, cast: "timestamp", literal: "'2026-03-01 10:00:00.5'"},
		{col: by, cast: "bytea", literal: `'abcd'`, bytea: "hex"},
		{col: by, cast: "bytea", literal: `'abcd'`, bytea: "escape"},
		{col: by, cast: "bytea", literal: `'\x00de5c'`, bytea: "hex"},
		{col: by, cast: "bytea", literal: `'\x00de5c'`, bytea: "escape"},
	} {
		name := c.cast + " " + c.literal + " " + c.bytea
		expr := "(" + c.literal + "::" + c.cast + ")"
		tx, err := r.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if c.bytea != "" {
			if _, err := tx.ExecContext(ctx, "SET LOCAL bytea_output = '"+c.bytea+"'"); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
		var driverVal any
		var text string
		err = tx.QueryRowContext(ctx, "SELECT "+expr+", "+expr+"::text").Scan(&driverVal, &text)
		tx.Rollback()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		reader := normalize(driverVal, c.col)
		feed := decodeText([]byte(text), c.col)
		if version.Of(version.Row{"v": feed}) != version.Of(version.Row{"v": reader}) {
			t.Errorf("%s: text %q decodes to %v (%T), reader has %v (%T)",
				name, text, feed, feed, reader, reader)
		}
	}
}

// The escape form must not be hex decoded, the mistake a bare TrimPrefix
// invites: the escaped bytes "abcd" are four, not two, while a doubled
// backslash and a backslash-octal escape are one byte each.
func TestDecodeTextByteaForms(t *testing.T) {
	by := config.Column{Kind: config.KindBinary, Type: "bytea"}
	for _, c := range []struct {
		text string
		want []byte
	}{
		{`\xdeadbeef`, []byte{0xde, 0xad, 0xbe, 0xef}},
		{`\x`, nil},
		{"abcd", []byte("abcd")},
		{`a\\b`, []byte(`a\b`)},
		{`\000\336\134`, []byte{0x00, 0xde, 0x5c}},
		{`ab\177cd`, []byte{'a', 'b', 0x7f, 'c', 'd'}},
	} {
		got, ok := decodeText([]byte(c.text), by).([]byte)
		if !ok || !bytes.Equal(got, c.want) {
			t.Errorf("%q decoded to %v, want %v", c.text, got, c.want)
		}
	}
}

func TestTupleValues(t *testing.T) {
	info := config.TableInfo{Columns: map[string]config.Column{
		"id": {Kind: config.KindNumber, Type: "integer"}, "name": {Kind: config.KindString, Type: "text"},
		"team": {Kind: config.KindJSON, Type: "jsonb"}, "flag": {Kind: config.KindBool, Type: "boolean"},
	}, PrimaryKey: []string{"id"}}
	rel := &pglogrepl.RelationMessage{Columns: []*pglogrepl.RelationMessageColumn{{Name: "id"}, {Name: "name"}, {Name: "team"}, {Name: "flag"}}}
	tuple := &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
		{DataType: 't', Data: []byte("7")}, {DataType: 'u'}, {DataType: 't', Data: []byte(`{"_id":"t1"}`)}, {DataType: 'n'},
	}}
	vals, toasted := tupleValues(rel, tuple, info)
	if len(toasted) != 1 || toasted[0] != "name" {
		t.Errorf("an unchanged TOAST column must be named: %v", toasted)
	}
	if _, present := vals["name"]; present {
		t.Error("a TOASTed column has no value")
	}
	if vals["flag"] != nil || asText(vals["id"]) != "7" || vals["team"].(map[string]any)["_id"] != "t1" {
		t.Errorf("vals = %v", vals)
	}
}
