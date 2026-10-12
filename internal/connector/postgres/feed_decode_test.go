package postgres

import (
	"context"
	"database/sql"
	"math"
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

// The seeded schema has no real column and no special float value, so
// these cases pin the float path against the value lib/pq hands the
// reader for the same text: strconv.ParseFloat at the column's width.
func TestDecodeTextFloatsMatchDriver(t *testing.T) {
	f8 := config.Column{Kind: config.KindNumber, Type: "double precision"}
	f4 := config.Column{Kind: config.KindNumber, Type: "real"}
	for _, c := range []struct {
		col    config.Column
		text   string
		driver any
	}{
		{f8, "12.5", 12.5},
		{f8, "100", float64(100)},
		{f8, "NaN", math.NaN()},
		{f8, "Infinity", math.Inf(1)},
		{f8, "-Infinity", math.Inf(-1)},
		{f4, "0.1", float64(float32(0.1))},
	} {
		got := decodeText([]byte(c.text), c.col)
		if version.Of(version.Row{"v": got}) != version.Of(version.Row{"v": c.driver}) {
			t.Errorf("%s %q: feed has %v (%T), reader has %v", c.col.Type, c.text, got, got, c.driver)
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
	if !toasted {
		t.Error("an unchanged TOAST column must be reported")
	}
	if _, present := vals["name"]; present {
		t.Error("a TOASTed column has no value")
	}
	if vals["flag"] != nil || asText(vals["id"]) != "7" || vals["team"].(map[string]any)["_id"] != "t1" {
		t.Errorf("vals = %v", vals)
	}
}
