package postgres

import (
	"bytes"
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
	"github.com/since-sync/since/internal/version"
)

const decoderCfg = `{
  "auth": { "issuer": "https://a.example.com", "jwks": "https://a.example.com/jwks.json" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"] },
    "training_records": { "scopeFk": { "employee_id": "employees" } },
    "assets": { "scopes": { "team._id": true } },
    "pairs": { "scopes": { "tenant_id": true } }
  }
}`

var decoderTables = map[string]config.TableInfo{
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
	m := &pglogrepl.RelationMessage{RelationID: id, Namespace: "public", RelationName: table, ReplicaIdentity: 'd'}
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

type decoderHarness struct {
	t   *testing.T
	d   *decoder
	log *bytes.Buffer
}

func newDecoderHarness(t *testing.T) *decoderHarness {
	t.Helper()
	buf := &bytes.Buffer{}
	d := newDecoder(testConfig(t, decoderCfg), "public", decoderTables, nil, nil, slog.New(slog.NewTextHandler(buf, nil)))
	h := &decoderHarness{t: t, d: d, log: buf}
	for _, r := range []*pglogrepl.RelationMessage{
		rel(1, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash", "notes"),
		rel(2, "training_records", "id", "employee_id", "course"),
		rel(3, "assets", "id", "team", "name"),
		rel(4, "pairs", "a", "b", "tenant_id"),
		rel(5, "audit_log", "at", "who"),
	} {
		h.d.handle(r)
	}
	return h
}

// tx runs one transaction through the decoder and returns what the
// applier would receive, with the position to acknowledge.
func (h *decoderHarness) tx(msgs ...pglogrepl.Message) (apply.Txn, pglogrepl.LSN) {
	h.t.Helper()
	at := time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC)
	h.d.handle(&pglogrepl.BeginMessage{FinalLSN: 100, Xid: 4242})
	for _, m := range msgs {
		if _, _, act := h.d.handle(m); act != actNone {
			h.t.Fatalf("message %T ended the transaction", m)
		}
	}
	txn, pos, act := h.d.handle(&pglogrepl.CommitMessage{CommitLSN: 100, TransactionEndLSN: 108, CommitTime: at})
	if act != actCommit || pos != 108 {
		h.t.Fatalf("commit action = %v at %v", act, pos)
	}
	if txn.XID != "4242" || !txn.CommitAt.Equal(at) {
		h.t.Errorf("txn xid %q at %v", txn.XID, txn.CommitAt)
	}
	return txn, pos
}

func TestDecodeForTheApplier(t *testing.T) {
	h := newDecoderHarness(t)
	txn, _ := h.tx(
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
	if len(txn.Changes) != 5 {
		t.Fatalf("changes = %+v", txn.Changes)
	}
	ins, upd, rekey, del, pair := txn.Changes[0], txn.Changes[1], txn.Changes[2], txn.Changes[3], txn.Changes[4]
	emp := decoderTables["employees"].Columns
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

// A whole old row (a table set to log full rows) is as good as the key:
// only the key is taken from it.
func TestDecodeFullOldRowGivesTheKey(t *testing.T) {
	h := newDecoderHarness(t)
	txn, _ := h.tx(
		&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("1", "42", "7", "Ana", "s", "n"), NewTuple: tuple("2", "42", "7", "Ana", "s", "n")},
		&pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("2", "42", "7", "Ana", "s", "n")},
	)
	if len(txn.Changes) != 2 || txn.Changes[0].OldKey != "1" || txn.Changes[0].Key != "2" || txn.Changes[1].OldKey != "2" || txn.Changes[1].Values != nil {
		t.Errorf("changes = %+v", txn.Changes)
	}
}

func TestDecodeToastMarksUnknownOnlyForSyncedColumns(t *testing.T) {
	h := newDecoderHarness(t)
	txn, _ := h.tx(
		&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("1", "42", "7", "Ana", "\x00TOAST", "n")},
		&pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple("1", "42", "7", "Ana", "s", "\x00TOAST")},
	)
	if len(txn.Changes) != 2 || txn.Changes[0].Unknown || !txn.Changes[1].Unknown {
		t.Errorf("changes = %+v (an excluded TOAST column is not unknown, a synced one is)", txn.Changes)
	}
}

func TestDecodeTruncateAndSinceSchema(t *testing.T) {
	h := newDecoderHarness(t)
	// A relation in Since's own schema, named like a synced table: never
	// decoded, whatever the configuration says.
	own := rel(9, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash", "notes")
	own.Namespace = changes.Schema
	h.d.handle(own)
	txn, _ := h.tx(
		&pglogrepl.InsertMessage{RelationID: 9, Tuple: tuple("1", "42", "7", "Ana", "s", "n")},
		&pglogrepl.TruncateMessage{RelationIDs: []uint32{9, 5, 2, 1}},
	)
	if len(txn.Changes) != 2 || txn.Changes[0].Op != apply.Truncate || txn.Changes[0].Table != "training_records" ||
		txn.Changes[1].Op != apply.Truncate || txn.Changes[1].Table != "employees" {
		t.Errorf("changes = %+v", txn.Changes)
	}
}

// Outside a transaction the server's WAL end is safe to acknowledge;
// inside one it is not.
func TestDecodeKeepalive(t *testing.T) {
	h := newDecoderHarness(t)
	if pos, act := h.d.keepalive(50); act != actAdvance || pos != 50 {
		t.Errorf("idle keepalive = %v %v", pos, act)
	}
	h.d.handle(&pglogrepl.BeginMessage{Xid: 1})
	if _, act := h.d.keepalive(60); act != actNone {
		t.Errorf("keepalive inside a transaction = %v", act)
	}
	h.d.handle(&pglogrepl.CommitMessage{TransactionEndLSN: 70})
	if pos, act := h.d.keepalive(80); act != actAdvance || pos != 80 {
		t.Errorf("keepalive after the commit = %v %v", pos, act)
	}
}

// Schema drift on a configured table (a column added, removed, or
// renamed since startup) is reported once, not once per message.
func TestDecodeSchemaDriftLoggedOncePerTable(t *testing.T) {
	h := newDecoderHarness(t)
	drifted := rel(1, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash", "notes", "extra_column")
	h.d.handle(drifted)
	if n := strings.Count(h.log.String(), "table columns changed since startup"); n != 1 {
		t.Fatalf("first drifted relation message must log once, got %d: %s", n, h.log.String())
	}
	h.d.handle(drifted)
	if n := strings.Count(h.log.String(), "table columns changed since startup"); n != 1 {
		t.Errorf("a second message for the same table must not log again, got %d: %s", n, h.log.String())
	}
}

// A stop, a migration and a start: the feed replays changes written before
// the migration, described by the old columns. The table matches what the
// server loaded, so this is not drift.
func TestDecodeNoDriftWhenReplayingOlderWAL(t *testing.T) {
	h := newDecoderHarness(t)
	h.d.live = func(table string) ([]string, error) {
		if table == "employees" {
			return []string{"id", "tenant_id", "site_id", "first_name", "password_hash", "notes"}, nil
		}
		return nil, errors.New("not available")
	}
	h.d.handle(rel(1, "employees", "id", "tenant_id", "site_id", "first_name", "password_hash"))
	if strings.Contains(h.log.String(), "table columns changed since startup") {
		t.Errorf("replayed WAL from before a migration reported as drift: %s", h.log.String())
	}
}

// A stored generated column is never in the WAL before Postgres 18, so a
// RelationMessage for a table with one never names it either. The catalog
// leaves it out of its own column set too, so the two agree and no drift
// is logged.
func TestDecodeNoDriftFromGeneratedColumn(t *testing.T) {
	var buf bytes.Buffer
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
	d := newDecoder(cfg, "public", tables, nil, nil, slog.New(slog.NewTextHandler(&buf, nil)))
	d.handle(rel(1, "gadgets", "id", "tenant_id", "qty"))
	if n := strings.Count(buf.String(), "table columns changed since startup"); n != 0 {
		t.Errorf("a relation message matching the catalog must not log drift, got %d: %s", n, buf.String())
	}
}
