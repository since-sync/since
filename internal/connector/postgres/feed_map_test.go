package postgres

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/version"
)

type fakeSource struct {
	parents     map[string]map[string]string
	invalidated []string
	fetched     map[string]connector.Row
	fetches     int
	// children maps "table/parentKey" to the child rows ChildRows returns.
	children map[string][]connector.Row
	// err, when set, is what ParentScope returns instead of a lookup
	// result, simulating a transient database failure.
	err error
	// live maps a table to its columns as the database has them now; a
	// table not listed cannot be looked up.
	live map[string][]string
}

func (f *fakeSource) LiveColumns(table string) ([]string, error) {
	if cols, ok := f.live[table]; ok {
		return cols, nil
	}
	return nil, errors.New("not available")
}

func (f *fakeSource) ParentScope(table, key string) (map[string]string, bool, error) {
	if f.err != nil {
		return nil, false, f.err
	}
	p, ok := f.parents[table+"/"+key]
	return p, ok, nil
}
func (f *fakeSource) ChildRows(_ context.Context, table, fkCol, parentKey string, each func([]connector.Row) error) error {
	if rows := f.children[table+"/"+parentKey]; len(rows) > 0 {
		return each(rows)
	}
	return nil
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

func newMapHarness(t *testing.T) *mapHarness {
	t.Helper()
	cfg := testConfig(t, mapCfg)
	src := &fakeSource{parents: map[string]map[string]string{}, fetched: map[string]connector.Row{}}
	m := newMapper(cfg, "public", mapTables, src, nil)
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
	want := version.Of(map[string]any{"id": pgtext.Decode([]byte("1"), false, mapTables["employees"].Columns["id"]),
		"tenant_id": pgtext.Decode([]byte("42"), false, mapTables["employees"].Columns["tenant_id"]),
		"site_id":   pgtext.Decode([]byte("7"), false, mapTables["employees"].Columns["site_id"]), "first_name": "Ana", "notes": nil})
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
	if len(h.m.Pending()) != 0 {
		t.Errorf("no entry must be appended for a row whose scope lookup failed: %v", h.m.Pending())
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
	want := version.Of(map[string]any{"id": pgtext.Decode([]byte("1"), false, mapTables["employees"].Columns["id"]),
		"tenant_id": pgtext.Decode([]byte("42"), false, mapTables["employees"].Columns["tenant_id"]),
		"site_id":   pgtext.Decode([]byte("7"), false, mapTables["employees"].Columns["site_id"]), "first_name": "Ana", "notes": "n"})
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
	m := newMapper(cfg, "public", mapTables, src, log)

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

// A stop, a migration and a start: the feed replays changes written
// before the migration, described by the old columns. The table matches
// what the server loaded, so this is not drift.
func TestMapNoDriftWhenReplayingOlderWAL(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	cfg := testConfig(t, mapCfg)
	src := &fakeSource{parents: map[string]map[string]string{}, fetched: map[string]connector.Row{},
		live: map[string][]string{"employees": {"id", "tenant_id", "site_id", "first_name", "password_hash", "notes"}}}
	m := newMapper(cfg, "public", mapTables, src, log)
	old := rel(1, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash")
	if _, _, _, err := m.handle(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "table columns changed since startup") {
		t.Errorf("replayed WAL from before a migration reported as drift: %s", buf.String())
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
	m := newMapper(cfg, "public", tables, src, log)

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

// Access revocation, as the mapper sees it.
func TestMapAccessRevocation(t *testing.T) {
	children := []connector.Row{{Table: "training_records", Key: "c1", Version: "h:c1"}, {Table: "training_records", Key: "c2", Version: "h:c2"}}
	// A parent moves: each child loses the old site and gains the new one,
	// in the parent's transaction, with its version.
	h := newMapHarness(t)
	h.src.children = map[string][]connector.Row{"training_records/1": children}
	entries, _, _ := h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O',
		OldTuple: tuple("1", "42", "7", "Ana", "s", "n"), NewTuple: tuple("1", "42", "8", "Ana", "s", "n")})
	want := "delete:c1:site_id:7,tenant_id:42 delete:c2:site_id:7,tenant_id:42 update:c1:site_id:8,tenant_id:42 update:c2:site_id:8,tenant_id:42"
	if got := ops(entries, "training_records"); got != want {
		t.Errorf("move:\n got %s\nwant %s", got, want)
	}
	for _, e := range entries {
		if e.Table == "training_records" && e.Op == journal.Update && e.Version == "" {
			t.Errorf("child upsert without a version: %+v", e)
		}
	}

	// An edit that keeps the scope does not touch the children.
	entries, _, _ = h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O',
		OldTuple: tuple("1", "42", "8", "Ana", "s", "n"), NewTuple: tuple("1", "42", "8", "Anna", "s", "n")})
	if got := ops(entries, "training_records"); got != "" {
		t.Errorf("same-scope edit touched children: %s", got)
	}

	// A parent moved to a NULL scope: the children are only revoked.
	entries, _, _ = h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O',
		OldTuple: tuple("1", "42", "8", "Ana", "s", "n"), NewTuple: tuple("1", "42", "\x00NULL", "Ana", "s", "n")})
	if got := ops(entries, "training_records"); got != "delete:c1:site_id:8,tenant_id:42 delete:c2:site_id:8,tenant_id:42" {
		t.Errorf("move to null: %s", got)
	}

	// A cascade: the parent's delete comes first, then its children's,
	// when the parent can no longer be looked up. They carry its scope.
	h = newMapHarness(t)
	entries, _, _ = h.tx(
		&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("5", "42", "7", "Leo", "s", "n")},
		&pglogrepl.DeleteMessage{RelationID: 2, OldTupleType: 'O', OldTuple: tuple("c5", "5", "a")},
	)
	if got := ops(entries, "training_records"); got != "delete:c5:site_id:7,tenant_id:42" {
		t.Errorf("cascade: %q", got)
	}
	// The memory of deleted parents ends with the transaction.
	entries, _, _ = h.tx(&pglogrepl.DeleteMessage{RelationID: 2, OldTupleType: 'O', OldTuple: tuple("c6", "5", "a")})
	if len(entries) != 0 {
		t.Errorf("a later transaction must not reuse a deleted parent's scope: %+v", entries)
	}

	// A parent deleted while children remain (no cascade, no declared key):
	// the orphans are revoked too.
	h = newMapHarness(t)
	h.src.children = map[string][]connector.Row{"training_records/6": {{Table: "training_records", Key: "c7"}}}
	entries, _, _ = h.tx(&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("6", "42", "7", "Mo", "s", "n")})
	if got := ops(entries, "training_records"); got != "delete:c7:site_id:7,tenant_id:42" {
		t.Errorf("orphans: %q", got)
	}
}

// TestMapChildDeleteReachesEarlierParentScopes is the lagging feed: a
// parent moves and a child is deleted in a later transaction, both before
// the feed processes the move. The move's revocation no longer finds the
// child, so the child's own delete must reach the scope the parent left.
func TestMapChildDeleteReachesEarlierParentScopes(t *testing.T) {
	store, err := journal.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	h := newMapHarness(t)
	h.m.History = store
	h.src.parents["employees/1"] = map[string]string{"tenant_id": "42", "site_id": "8"}

	// The move, journaled with no children found.
	moved, _, _ := h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O',
		OldTuple: tuple("1", "42", "7", "Ana", "s", "n"), NewTuple: tuple("1", "42", "8", "Ana", "s", "n")})
	if _, err := store.Append(context.Background(), moved, journal.Position{}); err != nil {
		t.Fatal(err)
	}

	entries, _, _ := h.tx(&pglogrepl.DeleteMessage{RelationID: 2, OldTupleType: 'O', OldTuple: tuple("c1", "1", "a")})
	var got []string
	for _, e := range entries {
		got = append(got, string(e.Op)+":"+strings.Join(e.Scopes, ","))
	}
	want := "delete:site_id:7,tenant_id:42 delete:site_id:8,tenant_id:42"
	if strings.Join(got, " ") != want {
		t.Errorf("child delete:\n got %s\nwant %s", strings.Join(got, " "), want)
	}
}

// TestMapRestoredParentGrantsItsChildren: a parent deleted without its
// children cascading, then inserted again under the same key. The delete
// revoked the children on every device; the insert grants them again.
func TestMapRestoredParentGrantsItsChildren(t *testing.T) {
	store, err := journal.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	h := newMapHarness(t)
	h.m.History = store
	h.src.children = map[string][]connector.Row{"training_records/6": {{Table: "training_records", Key: "c7", Version: "v"}}}

	deleted, _, _ := h.tx(&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("6", "42", "7", "Mo", "s", "n")})
	if _, err := store.Append(context.Background(), deleted, journal.Position{}); err != nil {
		t.Fatal(err)
	}
	entries, _, _ := h.tx(&pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple("6", "42", "7", "Mo", "s", "n")})
	if got := ops(entries, "training_records"); got != "update:c7:site_id:7,tenant_id:42" {
		t.Errorf("restored parent's children: %q", got)
	}

	// A parent inserted for the first time looks up no children.
	h = newMapHarness(t)
	h.m.History = store
	h.src.children = map[string][]connector.Row{"training_records/9": {{Table: "training_records", Key: "c9"}}}
	entries, _, _ = h.tx(&pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple("9", "42", "7", "New", "s", "n")})
	if got := ops(entries, "training_records"); got != "" {
		t.Errorf("new parent: %q", got)
	}
}

// ops renders a table's entries as op:key:scopes.
func ops(es []journal.Entry, table string) string {
	var out []string
	for _, e := range es {
		if e.Table == table {
			out = append(out, string(e.Op)+":"+e.Key+":"+strings.Join(e.Scopes, ","))
		}
	}
	return strings.Join(out, " ")
}

// TestMapChildDeleteBeforeItsParentIsUnresolvable: a child and then its
// parent deleted, the parent already gone when the child's delete is
// read and never journaled before (last written before the server
// started). The parent's own delete names its scope, and the child's
// delete goes out under it.
func TestMapChildDeleteBeforeItsParentIsUnresolvable(t *testing.T) {
	h := newMapHarness(t)
	entries, _, _ := h.tx(
		&pglogrepl.DeleteMessage{RelationID: 2, OldTupleType: 'O', OldTuple: tuple("c1", "7", "a")},
		&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("7", "42", "7", "Ana", "s", "n")},
	)
	if got := ops(entries, "training_records"); got != "delete:c1:site_id:7,tenant_id:42" {
		t.Errorf("same transaction: %q", got)
	}
	// In two transactions, as a lagging feed reads them.
	h = newMapHarness(t)
	entries, _, _ = h.tx(&pglogrepl.DeleteMessage{RelationID: 2, OldTupleType: 'O', OldTuple: tuple("c2", "8", "a")})
	if got := ops(entries, "training_records"); got != "" {
		t.Errorf("before the parent is known: %q", got)
	}
	entries, _, _ = h.tx(&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("8", "42", "8", "Bo", "s", "n")})
	if got := ops(entries, "training_records"); got != "delete:c2:site_id:8,tenant_id:42" {
		t.Errorf("with the parent's delete: %q", got)
	}
}

// TestMapReparentReachesTheOldParentsEarlierScope: the old parent moved
// from site 7 to 8, then the child moved to another parent, both before
// the feed read either. The move's revocation found no child; the
// child's own move must still reach site 7.
func TestMapReparentReachesTheOldParentsEarlierScope(t *testing.T) {
	store, err := journal.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	h := newMapHarness(t)
	h.m.History = store
	h.src.parents["employees/1"] = map[string]string{"tenant_id": "42", "site_id": "8"}
	h.src.parents["employees/2"] = map[string]string{"tenant_id": "42", "site_id": "9"}
	moved, _, _ := h.tx(&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O',
		OldTuple: tuple("1", "42", "7", "Ana", "s", "n"), NewTuple: tuple("1", "42", "8", "Ana", "s", "n")})
	if _, err := store.Append(context.Background(), moved, journal.Position{}); err != nil {
		t.Fatal(err)
	}
	entries, _, _ := h.tx(&pglogrepl.UpdateMessage{RelationID: 2, OldTupleType: 'O',
		OldTuple: tuple("c1", "1", "a"), NewTuple: tuple("c1", "2", "a")})
	got := ops(entries, "training_records")
	for _, want := range []string{"delete:c1:site_id:7,tenant_id:42", "delete:c1:site_id:8,tenant_id:42", "update:c1:site_id:9,tenant_id:42"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %s in %q", want, got)
		}
	}
}

// collectTx runs one transaction through a collecting mapper and returns
// what the applier would receive.
func (h *mapHarness) collectTx(msgs ...pglogrepl.Message) (apply.Txn, bool) {
	h.t.Helper()
	h.m.collect = true
	h.feed(&pglogrepl.BeginMessage{FinalLSN: 100, Xid: 4242})
	for _, m := range msgs {
		h.feed(m)
	}
	at := time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC)
	if _, _, act := h.feed(&pglogrepl.CommitMessage{CommitLSN: 100, TransactionEndLSN: 108, CommitTime: at}); act != actCommit {
		h.t.Fatalf("commit action = %v", act)
	}
	txn, rotate := h.m.takeTxn()
	if txn.XID != "4242" || !txn.CommitAt.Equal(at) {
		h.t.Errorf("txn xid %q at %v", txn.XID, txn.CommitAt)
	}
	return txn, rotate
}

func TestCollectDecodesForTheApplier(t *testing.T) {
	h := newMapHarness(t)
	txn, rotate := h.collectTx(
		&pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple("1", "42", "7", "Ana", "secret", "\x00NULL")},
		// REPLICA IDENTITY DEFAULT: an update that kept its key carries
		// no old tuple; one that changed it carries the old key ('K').
		&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("1", "42", "8", "Ana", "secret", "n")},
		&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'K', OldTuple: tuple("1", "\x00NULL", "\x00NULL", "\x00NULL", "\x00NULL", "\x00NULL"),
			NewTuple: tuple("2", "42", "8", "Ana", "secret", "n")},
		&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'K', OldTuple: tuple("2", "\x00NULL", "\x00NULL", "\x00NULL", "\x00NULL", "\x00NULL")},
		&pglogrepl.InsertMessage{RelationID: 4, Tuple: tuple("x", "y", "42")},
		&pglogrepl.InsertMessage{RelationID: 5, Tuple: tuple("2026-01-01", "me")},
	)
	if rotate {
		t.Error("no truncate, yet rotate")
	}
	if len(txn.Changes) != 5 {
		t.Fatalf("changes = %+v", txn.Changes)
	}
	ins, upd, rekey, del, pair := txn.Changes[0], txn.Changes[1], txn.Changes[2], txn.Changes[3], txn.Changes[4]
	emp := mapTables["employees"].Columns
	if ins.Op != apply.Insert || ins.Table != "employees" || ins.Key != "1" || ins.OldKey != "" || ins.Unknown {
		t.Errorf("insert = %+v", ins)
	}
	if _, ok := ins.Values["password_hash"]; ok {
		t.Error("an excluded column reached the applier")
	}
	if want := (map[string]any{"id": pgtext.Decode([]byte("1"), false, emp["id"]), "tenant_id": pgtext.Decode([]byte("42"), false, emp["tenant_id"]),
		"site_id": pgtext.Decode([]byte("7"), false, emp["site_id"]), "first_name": "Ana", "notes": nil}); version.Of(ins.Values) != version.Of(want) {
		t.Errorf("insert values = %v", ins.Values)
	}
	if upd.Op != apply.Update || upd.OldKey != "" || upd.Key != "1" {
		t.Errorf("update = %+v", upd)
	}
	if rekey.OldKey != "1" || rekey.Key != "2" {
		t.Errorf("key change = %+v", rekey)
	}
	if del.Op != apply.Delete || del.OldKey != "2" || del.Key != "" || del.Values != nil {
		t.Errorf("delete = %+v", del)
	}
	// The key in the catalog's declared order (b, a), as the reader joins it.
	if pair.Key != connector.JoinKey([]string{"y", "x"}) {
		t.Errorf("composite key = %q", pair.Key)
	}
}

func TestCollectToastMarksUnknownOnlyForSyncedColumns(t *testing.T) {
	h := newMapHarness(t)
	txn, _ := h.collectTx(
		&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("1", "42", "7", "Ana", "\x00TOAST", "n")},
		&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("1", "42", "7", "Ana", "s", "\x00TOAST")},
	)
	if len(txn.Changes) != 2 || txn.Changes[0].Unknown || !txn.Changes[1].Unknown {
		t.Errorf("changes = %+v (an excluded TOAST column is not unknown, a synced one is)", txn.Changes)
	}
}

func TestCollectTruncateAndSinceSchema(t *testing.T) {
	h := newMapHarness(t)
	// A relation in Since's own schema, named like a synced table: never
	// decoded, whatever the configuration says.
	own := rel(9, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash", "notes")
	own.Namespace = changes.Schema
	h.feed(own)
	txn, rotate := h.collectTx(
		&pglogrepl.InsertMessage{RelationID: 9, Tuple: tuple("1", "42", "7", "Ana", "s", "n")},
		&pglogrepl.TruncateMessage{RelationIDs: []uint32{9, 5, 2, 1}},
	)
	if !rotate {
		t.Error("a truncate of configured tables must rotate the journal at commit")
	}
	if len(txn.Changes) != 2 || txn.Changes[0].Op != apply.Truncate || txn.Changes[0].Table != "training_records" ||
		txn.Changes[1].Op != apply.Truncate || txn.Changes[1].Table != "employees" {
		t.Errorf("changes = %+v", txn.Changes)
	}
}

func TestCollectOffKeepsNothing(t *testing.T) {
	h := newMapHarness(t)
	h.feed(&pglogrepl.BeginMessage{Xid: 1})
	h.feed(&pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple("1", "42", "7", "Ana", "s", "n")})
	h.feed(&pglogrepl.CommitMessage{TransactionEndLSN: 8})
	if txn, _ := h.m.takeTxn(); len(txn.Changes) != 0 {
		t.Errorf("a mapper without the applier collected %+v", txn.Changes)
	}
}
