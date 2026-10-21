package postgres

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
	"github.com/since-sync/since/internal/version"
)

// textRead reads every row of table as push does, on a pgconn connection
// in text format, and decodes it with pgtext: the text it gets is what
// pgoutput sends the feed. Each row must hash to the version the reader
// computes for it.
func textReadMatchesReader(t *testing.T, r *Reader, table string) {
	t.Helper()
	ctx := context.Background()
	info := r.tables[table]
	cols := r.Columns(table)
	pc, err := r.cat.pushConn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer r.cat.releasePush(pc, true)
	res := pc.ExecParams(ctx, "SELECT "+strings.Join(quoteAll(cols, ""), ", ")+" FROM "+r.qualified(table)+" ORDER BY 1", nil, nil, nil, nil).Read()
	if res.Err != nil {
		t.Fatal(res.Err)
	}
	if len(res.Rows) == 0 {
		t.Fatalf("%s: no rows", table)
	}
	for _, raw := range res.Rows {
		vals := version.Row{}
		for i, c := range cols {
			vals[c] = pgtext.Decode(raw[i], raw[i] == nil, info.Columns[c])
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
			t.Errorf("%s %s: text read %s, reader %s\ntext=%v\nreader=%v", table, key, got, fetched[0].Version, vals, fetched[0].Values)
		}
	}
}

func TestTextReadMatchesReader(t *testing.T) {
	r := openReader(t)
	for _, table := range []string{"assets", "employees", "training_records"} {
		textReadMatchesReader(t, r, table)
	}
}

// gadgets has a stored generated column ("twice") that the catalog must
// leave out of Columns, since Postgres never puts it in the WAL before
// version 18. Every path must still hash a gadgets row identically over
// the columns that remain.
func TestTextReadMatchesReaderForGeneratedColumnTable(t *testing.T) {
	db := testDB(t)
	cfg := testConfig(t, gadgetsOnly)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	r := NewReader(cat, cfg)
	for _, c := range r.Columns("gadgets") {
		if c == "twice" {
			t.Fatal("the generated column must not be among the synced columns")
		}
	}
	textReadMatchesReader(t, r, "gadgets")
}

// The reader selects each column through its type's output function, so
// lib/pq never parses a value itself: every column arrives as text.
func TestReaderSelectsText(t *testing.T) {
	r := openReader(t)
	for _, table := range []string{"assets", "employees", "training_records"} {
		list := r.textList(table, r.Columns(table), "t.")
		for _, c := range r.Columns(table) {
			if !strings.Contains(list, "(t."+pq.QuoteIdentifier(c)+")") {
				t.Errorf("%s.%s is not read through an output function: %s", table, c, list)
			}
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
