package postgres

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/version"
)

type fakeSource struct {
	parents     map[string]map[string]string
	invalidated []string
	fetched     map[string]connector.Row
	fetches     int
	// err, when set, is what ParentScope returns instead of a lookup
	// result, simulating a transient database failure.
	err error
}

func (f *fakeSource) ParentScope(table, key string) (map[string]string, bool, error) {
	if f.err != nil {
		return nil, false, f.err
	}
	p, ok := f.parents[table+"/"+key]
	return p, ok, nil
}
func (f *fakeSource) Invalidate(table, key string) {
	f.invalidated = append(f.invalidated, table+"/"+key)
}
func (f *fakeSource) Fetch(_ context.Context, table string, keys []string) ([]connector.Row, error) {
	f.fetches++
	var out []connector.Row
	for _, k := range keys {
		if r, ok := f.fetched[table+"/"+k]; ok {
			out = append(out, r)
		}
	}
	return out, nil
}

const mapCfg = `{
  "auth": { "issuer": "https://a.example.com", "jwks": "https://a.example.com/jwks.json" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"] },
    "training_records": { "scopeFk": { "employee_id": "employees" } },
    "assets": { "scopes": { "team._id": true } },
    "pairs": { "scopes": { "tenant_id": true } }
  }
}`

var mapTables = map[string]config.TableInfo{
	"employees": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{
		"id": {Kind: config.KindNumber, Type: "bigint"}, "tenant_id": {Kind: config.KindNumber, Type: "integer"},
		"site_id": {Kind: config.KindNumber, Type: "integer"}, "first_name": {Kind: config.KindString, Type: "text"},
		"password_hash": {Kind: config.KindString, Type: "text"}, "notes": {Kind: config.KindString, Type: "text"}}},
	"training_records": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{
		"id": {Kind: config.KindString, Type: "uuid"}, "employee_id": {Kind: config.KindNumber, Type: "bigint"},
		"course": {Kind: config.KindString, Type: "text"}}},
	"assets": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{
		"id": {Kind: config.KindNumber, Type: "integer"}, "team": {Kind: config.KindJSON, Type: "jsonb"},
		"name": {Kind: config.KindString, Type: "text"}}},
	// Declared key order (b, a) differs from column order (a, b).
	"pairs": {PrimaryKey: []string{"b", "a"}, Columns: map[string]config.Column{
		"a": {Kind: config.KindString, Type: "text"}, "b": {Kind: config.KindString, Type: "text"},
		"tenant_id": {Kind: config.KindNumber, Type: "integer"}}},
}

func rel(id uint32, table string, cols ...string) *pglogrepl.RelationMessage {
	m := &pglogrepl.RelationMessage{RelationID: id, Namespace: "public", RelationName: table, ReplicaIdentity: 'f'}
	for _, c := range cols {
		m.Columns = append(m.Columns, &pglogrepl.RelationMessageColumn{Name: c})
	}
	return m
}

// tuple builds text-format tuple data; "\x00NULL" marks a NULL and
// "\x00TOAST" an unchanged TOAST column.
func tuple(vals ...string) *pglogrepl.TupleData {
	td := &pglogrepl.TupleData{}
	for _, v := range vals {
		switch v {
		case "\x00NULL":
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: 'n'})
		case "\x00TOAST":
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: 'u'})
		default:
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: 't', Data: []byte(v)})
		}
	}
	return td
}

type mapHarness struct {
	t   *testing.T
	m   *mapper
	src *fakeSource
}

// publicSchemas places every configured table in public unless it sets
// its own schema, as Open does with the connection default.
func publicSchemas(cfg *config.Config) map[string]string {
	schemas := map[string]string{}
	for name, t := range cfg.Tables {
		schemas[name] = t.SchemaOr("public")
	}
	return schemas
}

func newMapHarness(t *testing.T) *mapHarness {
	t.Helper()
	cfg := testConfig(t, mapCfg)
	src := &fakeSource{parents: map[string]map[string]string{}, fetched: map[string]connector.Row{}}
	m := newMapper(cfg, publicSchemas(cfg), mapTables, src, nil)
	h := &mapHarness{t: t, m: m, src: src}
	for _, r := range []*pglogrepl.RelationMessage{
		rel(1, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash", "notes"),
		rel(2, "training_records", "id", "employee_id", "course"),
		rel(3, "assets", "id", "team", "name"),
		rel(4, "pairs", "a", "b", "tenant_id"),
		rel(5, "audit_log", "at", "who"),
	} {
		h.feed(r)
	}
	return h
}

func (h *mapHarness) feed(msg pglogrepl.Message) ([]journal.Entry, pglogrepl.LSN, action) {
	h.t.Helper()
	entries, pos, act, err := h.m.handle(context.Background(), msg)
	if err != nil {
		h.t.Fatal(err)
	}
	return entries, pos, act
}

// tx wraps messages in Begin and Commit and returns the commit result.
func (h *mapHarness) tx(msgs ...pglogrepl.Message) ([]journal.Entry, pglogrepl.LSN, action) {
	h.t.Helper()
	h.feed(&pglogrepl.BeginMessage{FinalLSN: 100})
	for _, m := range msgs {
		if _, _, act := h.feed(m); act != actNone {
			h.t.Fatalf("non-commit message produced action %v", act)
		}
	}
	return h.feed(&pglogrepl.CommitMessage{CommitLSN: 100, TransactionEndLSN: 108})
}

func TestMapInsertStampsAndHashes(t *testing.T) {
	h := newMapHarness(t)
	entries, pos, act := h.tx(&pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple("1", "42", "7", "Ana", "secret", "\x00NULL")})
	if act != actCommit || pos != 108 || len(entries) != 1 {
		t.Fatalf("act=%v pos=%v entries=%v", act, pos, entries)
	}
	e := entries[0]
	want := version.Of(map[string]any{"id": decodeText([]byte("1"), mapTables["employees"].Columns["id"]),
		"tenant_id": decodeText([]byte("42"), mapTables["employees"].Columns["tenant_id"]),
		"site_id":   decodeText([]byte("7"), mapTables["employees"].Columns["site_id"]), "first_name": "Ana", "notes": nil})
	if e.Table != "employees" || e.Key != "1" || e.Op != journal.Insert || strings.Join(e.Scopes, ",") != "site_id:7,tenant_id:42" || e.Version != want {
		t.Errorf("entry = %+v (want version %s without the excluded column)", e, want)
	}
}

func TestMapPathScopeAndNullScope(t *testing.T) {
	h := newMapHarness(t)
	entries, _, _ := h.tx(
		&pglogrepl.InsertMessage{RelationID: 3, Tuple: tuple("1", `{"_id":"t1","name":"x"}`, "Drill")},
		&pglogrepl.InsertMessage{RelationID: 3, Tuple: tuple("2", `{"name":"no id"}`, "Saw")},
		&pglogrepl.InsertMessage{RelationID: 3, Tuple: tuple("3", "\x00NULL", "Lift")},
		&pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple("9", "42", "\x00NULL", "N", "s", "n")},
	)
	if len(entries) != 1 || entries[0].Key != "1" || entries[0].Scopes[0] != "team._id:t1" {
		t.Errorf("entries = %+v", entries)
	}
}

func TestMapUpdateScopeMove(t *testing.T) {
	h := newMapHarness(t)
	old := tuple("1", "42", "7", "Ana", "s", "n")
	moved := tuple("1", "42", "8", "Ana", "s", "n")
	entries, _, _ := h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O', OldTuple: old, NewTuple: moved})
	if len(entries) != 2 || entries[0].Op != journal.Delete || strings.Join(entries[0].Scopes, ",") != "site_id:7,tenant_id:42" ||
		entries[1].Op != journal.Update || strings.Join(entries[1].Scopes, ",") != "site_id:8,tenant_id:42" || entries[0].Key != "1" {
		t.Errorf("scope move = %+v", entries)
	}
	// Same scope: one update. The parent cache is invalidated either way.
	entries, _, _ = h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O', OldTuple: moved, NewTuple: tuple("1", "42", "8", "Anna", "s", "n")})
	if len(entries) != 1 || entries[0].Op != journal.Update {
		t.Errorf("plain update = %+v", entries)
	}
	if len(h.src.invalidated) != 2 || h.src.invalidated[0] != "employees/1" {
		t.Errorf("invalidated = %v", h.src.invalidated)
	}
	// Moved to a NULL scope: only the delete.
	entries, _, _ = h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O', OldTuple: moved, NewTuple: tuple("1", "42", "\x00NULL", "Ana", "s", "n")})
	if len(entries) != 1 || entries[0].Op != journal.Delete {
		t.Errorf("move to null = %+v", entries)
	}
}

func TestMapDeleteNeedsOldTuple(t *testing.T) {
	h := newMapHarness(t)
	entries, _, _ := h.tx(&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("2", "42", "7", "Ben", "s", "n")})
	if len(entries) != 1 || entries[0].Op != journal.Delete || entries[0].Version != "" || entries[0].Key != "2" || len(entries[0].Scopes) != 2 {
		t.Errorf("delete = %+v", entries)
	}
	entries, _, act := h.tx(&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'K', OldTuple: tuple("2", "\x00NULL", "\x00NULL", "\x00NULL", "\x00NULL", "\x00NULL")})
	if len(entries) != 0 || act != actCommit {
		t.Errorf("key-only delete must be skipped, not fail: %+v %v", entries, act)
	}
}

func TestMapScopeFkChild(t *testing.T) {
	h := newMapHarness(t)
	h.src.parents["employees/3"] = map[string]string{"tenant_id": "42", "site_id": "8"}
	entries, _, _ := h.tx(
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple("u1", "3", "MSHA")},
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple("u2", "404", "MSHA")},
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple("u3", "\x00NULL", "MSHA")},
	)
	if len(entries) != 1 || entries[0].Key != "u1" || strings.Join(entries[0].Scopes, ",") != "site_id:8,tenant_id:42" {
		t.Errorf("child entries = %+v", entries)
	}
}

func TestMapToastFallsBackToFetch(t *testing.T) {
	h := newMapHarness(t)
	h.src.fetched["employees/1"] = connector.Row{Table: "employees", Key: "1", Version: "h:fetched"}
	entries, _, _ := h.tx(&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("1", "42", "7", "Ana", "s", "\x00TOAST")})
	if len(entries) != 1 || entries[0].Version != "h:fetched" || h.src.fetches != 1 {
		t.Errorf("toast = %+v fetches=%d", entries, h.src.fetches)
	}
	entries, _, _ = h.tx(&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("5", "42", "7", "Eve", "s", "\x00TOAST")})
	if len(entries) != 1 || entries[0].Version != "" {
		t.Errorf("toast on a row that vanished = %+v", entries)
	}
}

func TestMapCompositeKeyOrder(t *testing.T) {
	h := newMapHarness(t)
	entries, _, _ := h.tx(&pglogrepl.InsertMessage{RelationID: 4, Tuple: tuple("A", "B", "42")})
	if len(entries) != 1 || entries[0].Key != "B\x1fA" {
		t.Errorf("composite key = %q", entries[0].Key)
	}
}

func TestMapUnconfiguredAndEmptyTransactions(t *testing.T) {
	h := newMapHarness(t)
	entries, pos, act := h.tx(&pglogrepl.InsertMessage{RelationID: 5, Tuple: tuple("now", "me")})
	if act != actCommit || pos != 108 || len(entries) != 0 {
		t.Errorf("unconfigured table: entries=%v pos=%v act=%v", entries, pos, act)
	}
	other := rel(6, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash", "notes")
	other.Namespace = "other"
	h.feed(other)
	entries, _, _ = h.tx(&pglogrepl.InsertMessage{RelationID: 6, Tuple: tuple("1", "42", "7", "Ana", "s", "n")})
	if len(entries) != 0 {
		t.Errorf("another schema's table must be ignored: %v", entries)
	}
}

func TestMapKeepalive(t *testing.T) {
	h := newMapHarness(t)
	if pos, act := h.m.keepalive(500); act != actAdvance || pos != 500 {
		t.Errorf("idle keepalive = %v %v", pos, act)
	}
	h.feed(&pglogrepl.BeginMessage{FinalLSN: 600})
	if _, act := h.m.keepalive(590); act != actNone {
		t.Error("a keepalive inside a transaction must not advance")
	}
}

func TestMapTruncateRotates(t *testing.T) {
	h := newMapHarness(t)
	h.feed(&pglogrepl.BeginMessage{FinalLSN: 100})
	_, _, act := h.feed(&pglogrepl.TruncateMessage{RelationIDs: []uint32{5}})
	if act != actNone {
		t.Error("truncating an unconfigured table is nothing")
	}
	_, _, act = h.feed(&pglogrepl.TruncateMessage{RelationIDs: []uint32{3}})
	if act != actRotate {
		t.Error("truncating a configured table rotates")
	}
}

// A transient failure resolving a scopeFk parent (not merely "no such
// parent", which is reported as found=false with no error) must make
// handle return an error instead of treating the row as scopeless: that
// would let the transaction commit and acknowledge, losing the change.
func TestMapScopeFkParentLookupErrorPropagates(t *testing.T) {
	h := newMapHarness(t)
	h.src.err = errors.New("connection reset")
	h.feed(&pglogrepl.BeginMessage{FinalLSN: 100})
	_, _, _, err := h.m.handle(context.Background(), &pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple("u1", "3", "MSHA")})
	if err == nil {
		t.Fatal("a parent lookup error must propagate, not be swallowed as no-scope")
	}
	if len(h.m.pending) != 0 {
		t.Errorf("no entry must be appended for a row whose scope lookup failed: %v", h.m.pending)
	}
}

// A toasted column that is excluded from sync cannot change the version,
// so it must not force a fetch.
func TestMapToastedExcludedColumnSkipsFetch(t *testing.T) {
	h := newMapHarness(t)
	entries, _, _ := h.tx(&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("1", "42", "7", "Ana", "\x00TOAST", "n")})
	if len(entries) != 1 || h.src.fetches != 0 {
		t.Errorf("toasted excluded column must compute the version from the tuple: entries=%+v fetches=%d", entries, h.src.fetches)
	}
	want := version.Of(map[string]any{"id": decodeText([]byte("1"), mapTables["employees"].Columns["id"]),
		"tenant_id": decodeText([]byte("42"), mapTables["employees"].Columns["tenant_id"]),
		"site_id":   decodeText([]byte("7"), mapTables["employees"].Columns["site_id"]), "first_name": "Ana", "notes": "n"})
	if entries[0].Version != want {
		t.Errorf("version = %s, want %s", entries[0].Version, want)
	}
}

// Schema drift on a configured table (a column added, removed, or
// renamed since startup) must be logged once, not once per message.
func TestMapSchemaDriftLoggedOncePerTable(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	cfg := testConfig(t, mapCfg)
	src := &fakeSource{parents: map[string]map[string]string{}, fetched: map[string]connector.Row{}}
	m := newMapper(cfg, publicSchemas(cfg), mapTables, src, log)

	drifted := rel(1, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash", "notes", "extra_column")
	if _, _, _, err := m.handle(context.Background(), drifted); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(buf.String(), "table columns changed since startup"); n != 1 {
		t.Fatalf("first drifted relation message must log once, got %d: %s", n, buf.String())
	}
	if _, _, _, err := m.handle(context.Background(), drifted); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(buf.String(), "table columns changed since startup"); n != 1 {
		t.Errorf("a second message for the same table must not log again, got %d: %s", n, buf.String())
	}
}

// A stored generated column is never in the WAL before Postgres 18, so a
// RelationMessage for a table with one never names it either. The catalog
// must leave it out of its own column set too, so the two agree and no
// drift is logged.
func TestMapNoDriftFromGeneratedColumn(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	cfg := testConfig(t, `{
  "auth": { "issuer": "https://a.example.com", "jwks": "https://a.example.com/jwks.json" },
  "tables": { "gadgets": { "scopes": { "tenant_id": true } } }
}`)
	tables := map[string]config.TableInfo{
		"gadgets": {PrimaryKey: []string{"id"}, Columns: map[string]config.Column{
			"id":        {Kind: config.KindNumber, Type: "integer"},
			"tenant_id": {Kind: config.KindNumber, Type: "integer"},
			"qty":       {Kind: config.KindNumber, Type: "integer"},
		}},
	}
	src := &fakeSource{parents: map[string]map[string]string{}, fetched: map[string]connector.Row{}}
	m := newMapper(cfg, publicSchemas(cfg), tables, src, log)

	// "twice" is the generated column; the relation message carries only
	// what pgoutput actually sends, matching the catalog once it excludes
	// the generated column too.
	r := rel(1, "gadgets", "id", "tenant_id", "qty")
	if _, _, _, err := m.handle(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(buf.String(), "table columns changed since startup"); n != 0 {
		t.Errorf("a relation message matching the catalog must not log drift, got %d: %s", n, buf.String())
	}
}
