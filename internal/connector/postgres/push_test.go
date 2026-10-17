package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// These tests exercise the push algorithm end to end against real tables
// with real constraints. Each test works on rows it creates and deletes.

const pushCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"],
                   "conflictResolution": "client" },
    "training_records": { "scopeFk": { "employee_id": "employees" },
                          "conflictResolution": { "strategy": "latest", "timestamp": "taken_at" } },
    "shift_types": { "scopes": { "tenant_id": true }, "writable": false },
    "assets": { "scopes": { "team._id": true }, "conflictResolution": "client" }
  }
}`

type harness struct {
	t      *testing.T
	ctx    context.Context
	db     *sql.DB
	reader *Reader
	pusher *engine.Pusher
	site7  scope.Set
	site8  scope.Set
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return newHarnessWith(t, pushCfg)
}

func newHarnessWith(t *testing.T, src string) *harness {
	t.Helper()
	dbc := testDB(t)
	cfg := testConfig(t, src)
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	r := NewReader(cat, cfg)
	p := engine.NewPusher(cfg, cat.tables, r, r, nil)
	s7, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	s8, _ := scope.Parse([]string{"tenant_id:42", "site_id:8"})
	return &harness{t: t, ctx: context.Background(), db: cat.db, reader: r, pusher: p, site7: s7, site8: s8}
}

func (h *harness) exec(q string, args ...any) {
	h.t.Helper()
	if _, err := h.db.Exec(q, args...); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) row(table, key string) (map[string]any, string) {
	h.t.Helper()
	rows, err := h.reader.Fetch(h.ctx, table, []string{key})
	if err != nil || len(rows) != 1 {
		h.t.Fatalf("fetch %s/%s: %v %v", table, key, rows, err)
	}
	return rows[0].Values, rows[0].Version
}

func (h *harness) push(set scope.Set, c engine.PushChange) engine.Result {
	h.t.Helper()
	return mustPush(h.t, h.pusher, h.ctx, set, 0, []engine.PushChange{c})[0]
}

// TestPushClientWritesWhatDiffers: under the client strategy the incoming
// row is written, only the columns that differ from the database's, and
// the result carries the row as it now stands.
func TestPushClientWritesWhatDiffers(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title, notes) VALUES (u(201), 42, 7, 'T', 'Tech', '') ON CONFLICT (id) DO UPDATE SET title='Tech', notes=''`)
	defer h.exec(`DELETE FROM employees WHERE id = u(201)`)
	row, v := h.row("employees", uid(201))
	values := map[string]any{}
	for k, val := range row {
		values[k] = val
	}
	values["title"] = "Lead"
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(201)}, Values: values})
	if res.Status != engine.Applied || res.Version == v || strings.Join(res.Applied, ",") != "title" || res.Row["title"] != "Lead" {
		t.Fatalf("result = %+v", res)
	}

	// The office changes notes; a device that still holds the old notes
	// pushes its whole row. client writes every column that differs: the
	// office's notes are replaced. That is the strategy, as documented.
	h.exec(`UPDATE employees SET notes = 'office' WHERE id = u(201)`)
	values["first_name"] = "Tee"
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(201)}, Values: values})
	if res.Status != engine.Applied || strings.Join(res.Applied, ",") != "first_name,notes" {
		t.Fatalf("stale whole row = %+v", res)
	}
	if vals, _ := h.row("employees", uid(201)); vals["notes"] != "" || vals["first_name"] != "Tee" {
		t.Errorf("row = %v", vals)
	}
}

// TestPushLatest: the timestamp decides. Later or equal is written;
// earlier comes back as conflict with the database's row; a row without a
// readable timestamp is malformed; a database row without one is kept.
func TestPushLatest(t *testing.T) {
	h := newHarness(t)
	id := "00000000-0000-0000-0000-000000000097"
	h.exec(`INSERT INTO training_records (id, employee_id, course, score, taken_at) VALUES ($1, u(1), 'latest', 10, '2026-10-20T10:00:00.123456Z')
	        ON CONFLICT (id) DO UPDATE SET score = 10, taken_at = '2026-10-20T10:00:00.123456Z'`, id)
	defer h.exec(`DELETE FROM training_records WHERE id = $1`, id)
	push := func(score int, at any) engine.Result {
		values := map[string]any{"id": id, "employee_id": uid(1), "course": "latest", "score": score}
		if at != nil {
			values["taken_at"] = at
		}
		return h.push(h.site7, engine.PushChange{Table: "training_records", Key: map[string]any{"id": id}, Values: values})
	}

	// Earlier than the database's: kept out, the device gets the row.
	res := push(11, "2026-10-20T09:00:00Z")
	if res.Status != engine.Conflict || fmt.Sprint(res.Current["score"]) != "10" || res.Version == "" {
		t.Fatalf("earlier = %+v", res)
	}
	// Milliseconds against microseconds: .123 is before .123456, so a row
	// sent back at JavaScript precision loses and the database's stays.
	if res := push(12, "2026-10-20T10:00:00.123Z"); res.Status != engine.Conflict {
		t.Errorf("millisecond copy = %+v", res)
	}
	// Equal: the incoming row is accepted.
	if res := push(13, "2026-10-20T10:00:00.123456Z"); res.Status != engine.Applied {
		t.Errorf("equal = %+v", res)
	}
	// Later: written.
	res = push(14, "2026-10-21T08:00:00+02:00")
	if res.Status != engine.Applied || strings.Join(res.Applied, ",") != "score,taken_at" {
		t.Fatalf("later = %+v", res)
	}
	// The same row again, as after a lost response: applied, nothing written.
	if again := push(14, "2026-10-21T08:00:00+02:00"); again.Status != engine.Applied || len(again.Applied) != 0 || again.Version != res.Version {
		t.Errorf("retry = %+v", again)
	}
	// No timestamp: malformed, nothing compared.
	if res := push(15, nil); res.Status != engine.Rejected || res.Reason != engine.ReasonMalformed {
		t.Errorf("no timestamp = %+v", res)
	}
	// Not a time: refused before anything else.
	if res := push(15, "yesterday"); res.Status != engine.Rejected || res.Reason != engine.ReasonMalformed {
		t.Errorf("unreadable timestamp = %+v", res)
	}
	// A database row with no timestamp cannot be compared: it stays.
	h.exec(`UPDATE training_records SET taken_at = NULL WHERE id = $1`, id)
	if res := push(16, "2030-01-01T00:00:00Z"); res.Status != engine.Conflict {
		t.Errorf("database row without a timestamp = %+v", res)
	}
	if vals, _ := h.row("training_records", id); vals["score"] != int64(14) {
		t.Errorf("score = %v, want 14", vals["score"])
	}
}

// TestPushCreateOnly: devices create rows and never change existing ones.
func TestPushCreateOnly(t *testing.T) {
	h := newHarnessWith(t, strings.Replace(pushCfg, `"conflictResolution": "client" },
    "training_records"`, `"conflictResolution": "create-only" },
    "training_records"`, 1))
	defer h.exec(`DELETE FROM employees WHERE id = u(205)`)
	m := engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(205)},
		Values: map[string]any{"id": uid(205), "tenant_id": 42, "site_id": 7, "first_name": "D"}}
	if res := h.push(h.site7, m); res.Status != engine.Applied {
		t.Fatalf("create = %+v", res)
	}
	if res := h.push(h.site7, m); res.Status != engine.Applied {
		t.Errorf("retried create = %+v", res)
	}
	m.Values = map[string]any{"id": uid(205), "tenant_id": 42, "site_id": 7, "first_name": "Dee"}
	res := h.push(h.site7, m)
	if res.Status != engine.Conflict || res.Current["first_name"] != "D" {
		t.Errorf("change to an existing row = %+v", res)
	}
}

func TestPushInsertAndRetry(t *testing.T) {
	h := newHarness(t)
	defer h.exec(`DELETE FROM employees WHERE id = u(206)`)
	m := engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(206)},
		Values: map[string]any{"id": uid(206), "tenant_id": 42, "site_id": 7, "first_name": "E", "title": "Tech"}}
	res := h.push(h.site7, m)
	if res.Status != engine.Applied || res.Version == "" {
		t.Fatalf("insert = %+v", res)
	}
	// The same push again, as after a lost response: the row already holds
	// these values, so nothing is written and the result is the same.
	again := h.push(h.site7, m)
	if again.Status != engine.Applied || again.Version != res.Version {
		t.Errorf("retried insert = %+v", again)
	}
	// Another device's row for the same key: under the client strategy it
	// is written.
	other := m
	other.Values = map[string]any{"id": uid(206), "tenant_id": 42, "site_id": 7, "first_name": "Someone", "title": "Tech"}
	res = h.push(h.site7, other)
	if res.Status != engine.Applied || strings.Join(res.Applied, ",") != "first_name" {
		t.Errorf("change to an existing row = %+v", res)
	}
}

func TestPushScopeEnforcement(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(207), 42, 7, 'F') ON CONFLICT (id) DO NOTHING`)
	defer h.exec(`DELETE FROM employees WHERE id = u(207)`)

	// Site 8's token cannot touch site 7's row, and cannot learn it exists.
	res := h.push(h.site8, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(207)},
		Values: map[string]any{"first_name": "X"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope || res.Current != nil {
		t.Errorf("cross-site update = %+v", res)
	}
	// Nobody moves a row to another site.
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(207)},
		Values: map[string]any{"site_id": 8}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("scope column change = %+v", res)
	}
	// Inserting into another site is refused before the database is touched.
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(208)},
		Values: map[string]any{"id": uid(208), "tenant_id": 42, "site_id": 8, "first_name": "G"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("cross-site insert = %+v", res)
	}
	// A scopeFk child: the parent decides. Employee 3 is at site 8.
	res = h.push(h.site7, engine.PushChange{Table: "training_records", Key: map[string]any{"id": "00000000-0000-0000-0000-000000000099"},
		Values: map[string]any{"id": "00000000-0000-0000-0000-000000000099", "employee_id": uid(3), "course": "x", "score": 1}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("child insert under another site's parent = %+v", res)
	}
	// Read-only table and excluded column.
	res = h.push(h.site7, engine.PushChange{Table: "shift_types", Key: map[string]any{"id": uid(1)}, Values: map[string]any{"name": "y"}})
	if res.Reason != engine.ReasonReadOnly {
		t.Errorf("read-only = %+v", res)
	}
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(207)}, Values: map[string]any{"password_hash": "y"}})
	if res.Reason != engine.ReasonExcluded {
		t.Errorf("excluded = %+v", res)
	}
}

func TestPushConstraintFailure(t *testing.T) {
	h := newHarness(t)
	// The schema has CHECK (score BETWEEN 0 AND 100). A scope-valid insert
	// that violates it must come back as a constraint rejection naming it.
	defer h.exec(`DELETE FROM training_records WHERE id = '00000000-0000-0000-0000-000000000098'`)
	res := h.push(h.site7, engine.PushChange{Table: "training_records", Key: map[string]any{"id": "00000000-0000-0000-0000-000000000098"},
		Values: map[string]any{"id": "00000000-0000-0000-0000-000000000098", "employee_id": uid(1), "course": "x", "score": 250}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonConstraint || !strings.Contains(res.Detail, "score_range") {
		t.Errorf("check violation = %+v", res)
	}
}

func TestPushRetryIsHarmless(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(209), 42, 7, 'H') ON CONFLICT (id) DO UPDATE SET first_name='H'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(209)`)

	c := engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(209)},
		Values: map[string]any{"first_name": "Hal"}}
	first := h.push(h.site7, c)
	// The response was lost; the device sends the same change. The row
	// already holds its values.
	second := h.push(h.site7, c)
	if first.Status != engine.Applied || second.Status != engine.Applied || first.Version != second.Version {
		t.Errorf("retry: first=%+v second=%+v", first, second)
	}
	if len(second.Applied) != 0 {
		t.Errorf("a retry writes nothing: %+v", second)
	}
}

func TestPushWholeRowWritesOnlyWhatChanged(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title, notes) VALUES (u(211), 42, 7, 'W', 'Tech', '') ON CONFLICT (id) DO UPDATE SET title='Tech', notes=''`)
	defer h.exec(`DELETE FROM employees WHERE id = u(211)`)
	row, _ := h.row("employees", uid(211))
	// Devices often send the whole row, scope columns and all. Only the
	// edited column is written, and unchanged scope columns are fine.
	values := map[string]any{}
	for k, v := range row {
		if k != "password_hash" {
			values[k] = v
		}
	}
	values["title"] = "Lead"
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(211)}, Values: values})
	if res.Status != engine.Applied || strings.Join(res.Applied, ",") != "title" {
		t.Errorf("whole-row push = %+v", res)
	}
	// Changing a scope column in a whole row is still refused.
	values["site_id"] = 8
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(211)}, Values: values})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("scope move in a whole row = %+v", res)
	}
}

func TestPushRowDeletedOnServerIsGone(t *testing.T) {
	h := newHarness(t)
	store, err := journal.OpenSQLite(filepath.Join(t.TempDir(), "j.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := testConfig(t, pushCfg)
	cat, err := Open(context.Background(), testDB(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	r := NewReader(cat, cfg)
	p := engine.NewPusher(cfg, cat.tables, r, r, store)

	// The office deleted the row; the feed journaled the delete.
	if _, err := store.Append(h.ctx, []journal.Entry{{Table: "employees", Key: uid(212), Op: journal.Delete, Scopes: []string{"site_id:7", "tenant_id:42"}}},
		journal.Position{Connector: "test", Pos: "1"}); err != nil {
		t.Fatal(err)
	}
	// A device that edited its copy offline pushes. The edit does not
	// bring the row back.
	res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{{Table: "employees", Key: map[string]any{"id": uid(212)},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "Ghost"}}})[0]
	if res.Status != engine.Gone {
		t.Fatalf("an edit to a row deleted on the server = %+v", res)
	}
	var n int
	h.db.QueryRow(`SELECT count(*) FROM employees WHERE id = u(212)`).Scan(&n)
	if n != 0 {
		t.Error("the deleted row was resurrected")
	}

	// A key the journal never saw deleted is a new row.
	defer h.exec(`DELETE FROM employees WHERE id = u(213)`)
	res = mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{{Table: "employees", Key: map[string]any{"id": uid(213)},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "New"}}})[0]
	if res.Status != engine.Applied {
		t.Fatalf("a new row = %+v", res)
	}
	if vals, _ := h.row("employees", uid(213)); vals["first_name"] != "New" {
		t.Errorf("inserted row = %v", vals)
	}
}

func TestPushScopeByPath(t *testing.T) {
	h := newHarness(t)
	t1, _ := scope.Parse([]string{"team._id:t1"})
	t2, _ := scope.Parse([]string{"team._id:t2"})
	defer h.exec(`DELETE FROM assets WHERE id IN (u(300), u(301))`)

	res := h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(300)},
		Values: map[string]any{"id": uid(300), "team": map[string]any{"_id": "t1", "name": "Team One"}, "name": "Pump"}})
	if res.Status != engine.Applied {
		t.Fatalf("insert in scope = %+v", res)
	}
	res = h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(301)},
		Values: map[string]any{"id": uid(301), "team": map[string]any{"_id": "t2"}, "name": "Pump"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("insert for another team = %+v", res)
	}
	res = h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(301)},
		Values: map[string]any{"id": uid(301), "team": map[string]any{"name": "no id"}, "name": "Pump"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("insert without the key = %+v", res)
	}
	res = h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(300)},
		Values: map[string]any{"team": map[string]any{"_id": "t2"}}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("changing the scope column = %+v", res)
	}
	res = h.push(t2, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(300)},
		Values: map[string]any{"name": "X"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope || res.Current != nil {
		t.Errorf("cross-team update = %+v", res)
	}
	res = h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(300)},
		Values: map[string]any{"name": "Pump 2"}})
	if res.Status != engine.Applied {
		t.Errorf("in-scope update = %+v", res)
	}
}

func TestPushKeySpellingDoesNotMatter(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title) VALUES (u(210), 42, 7, 'K', 'Tech') ON CONFLICT (id) DO UPDATE SET title='Tech'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(210)`)
	upper := strings.ToUpper(uid(210))
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": upper},
		Values: map[string]any{"title": "Lead"}})
	if res.Status != engine.Applied {
		t.Fatalf("an uppercase key must address the same row: %+v", res)
	}
	if vals, _ := h.row("employees", uid(210)); vals["title"] != "Lead" {
		t.Errorf("row = %v", vals)
	}
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": 210},
		Values: map[string]any{"title": "x"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonMalformed {
		t.Errorf("an integer key on a UUID table is malformed: %+v", res)
	}
}

// sequentialOnly hides BatchWriter, forcing the transaction-per-change path
// connectors without batching use.
type sequentialOnly struct{ connector.Writer }

func TestPushBatchIsolatesAFailedWrite(t *testing.T) {
	h := newHarness(t)
	for _, n := range []int{220, 221} {
		h.exec(`INSERT INTO training_records (id, employee_id, course, score, taken_at) VALUES (u($1), u(1), 'b', 10, '2026-01-01T00:00:00Z')
		        ON CONFLICT (id) DO UPDATE SET score = 10, taken_at = '2026-01-01T00:00:00Z'`, n)
	}
	defer h.exec(`DELETE FROM training_records WHERE id IN (u(220), u(221), u(222))`)
	// Three changes; the middle one breaks the score_range check.
	at := "2026-02-01T00:00:00Z"
	res := mustPush(t, h.pusher, h.ctx, h.site7, 0, []engine.PushChange{
		{Table: "training_records", Key: map[string]any{"id": uid(220)}, Values: map[string]any{"score": 50, "taken_at": at}},
		{Table: "training_records", Key: map[string]any{"id": uid(221)}, Values: map[string]any{"score": 500, "taken_at": at}},
		{Table: "training_records", Key: map[string]any{"id": uid(222)}, Values: map[string]any{"employee_id": uid(1), "course": "new", "score": 70}},
	})
	if res[0].Status != engine.Applied || res[2].Status != engine.Applied {
		t.Fatalf("the writes around a refused one must stand: %+v", res)
	}
	if res[1].Status != engine.Rejected || res[1].Reason != engine.ReasonConstraint || !strings.Contains(res[1].Detail, "score_range") {
		t.Errorf("refused write = %+v", res[1])
	}
	// Nothing from a refused change was written, so it lists nothing applied.
	if len(res[1].Applied) != 0 || res[1].Row != nil {
		t.Errorf("a rejected result must not list applied columns: %+v", res[1])
	}
	for n, want := range map[int]int64{220: 50, 221: 10, 222: 70} {
		vals, v := h.row("training_records", uid(int64(n)))
		if vals["score"] != want {
			t.Errorf("record %d score = %v, want %d", n, vals["score"], want)
		}
		for _, r := range res {
			if r.Key["id"] == uid(int64(n)) && r.Status == engine.Applied && r.Version != v {
				t.Errorf("record %d: pushed version %s, pulled version %s", n, r.Version, v)
			}
		}
	}
}

func TestPushBatchSameRowTwice(t *testing.T) {
	h := newHarness(t)
	defer h.exec(`DELETE FROM employees WHERE id = u(230)`)
	// Created and edited offline, both sent in one push.
	res := mustPush(t, h.pusher, h.ctx, h.site7, 0, []engine.PushChange{
		{Table: "employees", Key: map[string]any{"id": uid(230)}, Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "Twice", "title": "Tech"}},
		{Table: "employees", Key: map[string]any{"id": uid(230)}, Values: map[string]any{"title": "Lead"}},
	})
	if res[0].Status != engine.Applied {
		t.Fatalf("insert = %+v", res[0])
	}
	// The second is decided against the row the first wrote: under the
	// client strategy it is written.
	if res[1].Status != engine.Applied || strings.Join(res[1].Applied, ",") != "title" {
		t.Errorf("second change = %+v", res[1])
	}
	res = mustPush(t, h.pusher, h.ctx, h.site7, 0, []engine.PushChange{
		{Table: "employees", Key: map[string]any{"id": uid(230)}, Values: map[string]any{"title": "Lead"}},
		{Table: "employees", Key: map[string]any{"id": uid(230)}, Values: map[string]any{"title": "Lead"}},
	})
	if res[0].Status != engine.Applied || res[1].Status != engine.Applied || res[0].Version != res[1].Version {
		t.Errorf("an edit and its duplicate in one push = %+v", res)
	}
	if vals, v := h.row("employees", uid(230)); vals["title"] != "Lead" || v != res[0].Version {
		t.Errorf("row = %v %s", vals, v)
	}
}

func TestPushBatchVersionMatchesPullForEveryType(t *testing.T) {
	h := newHarness(t)
	t1, _ := scope.Parse([]string{"team._id:t1"})
	defer h.exec(`DELETE FROM assets WHERE id = u(240)`)
	res := h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(240)}, Values: map[string]any{
		"team": map[string]any{"_id": "t1", "name": "Team One"}, "name": "Every Type", "weight": 12.75,
		"tags": []any{"x", map[string]any{"k": json.Number("1"), "big": json.Number("12345678901234567890")}}, "created": "2026-10-12T14:30:00.123456-07:00",
		"blob": base64.StdEncoding.EncodeToString([]byte("\x00\x01binary")), "flag": true}})
	if res.Status != engine.Applied {
		t.Fatalf("insert = %+v", res)
	}
	vals, pulled := h.row("assets", uid(240))
	if res.Version != pulled {
		t.Errorf("batched write version %s differs from pull's %s", res.Version, pulled)
	}
	if b, _ := vals["blob"].([]byte); string(b) != "\x00\x01binary" {
		t.Errorf("blob stored as %q", vals["blob"])
	}
	// A number inside jsonb too large for a float arrives exactly.
	if j, _ := json.Marshal(vals["tags"]); !strings.Contains(string(j), `"big":12345678901234567890`) {
		t.Errorf("jsonb number rounded: %s", j)
	}

	// The row as pull sends it (JSON, so bytes as base64), pushed back
	// unchanged, changes nothing.
	var wire map[string]any
	j, _ := json.Marshal(vals)
	dec := json.NewDecoder(bytes.NewReader(j))
	dec.UseNumber()
	dec.Decode(&wire)
	again := h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(240)}, Values: wire})
	if again.Status != engine.Applied || len(again.Applied) != 0 || again.Version != pulled {
		t.Errorf("round trip = %+v", again)
	}
	if bad := h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(240)},
		Values: map[string]any{"blob": "not base64!"}}); bad.Status != engine.Rejected || bad.Reason != engine.ReasonMalformed {
		t.Errorf("blob that is not base64 = %+v", bad)
	}
}

func TestPushSequentialPathStillWorks(t *testing.T) {
	h := newHarness(t)
	cfg := testConfig(t, pushCfg)
	p := engine.NewPusher(cfg, h.reader.tables, sequentialOnly{h.reader}, h.reader, nil)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title) VALUES (u(250), 42, 7, 'S', 'Tech') ON CONFLICT (id) DO UPDATE SET title='Tech'`)
	defer h.exec(`DELETE FROM employees WHERE id IN (u(250), u(251))`)
	res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{
		{Table: "employees", Key: map[string]any{"id": uid(250)}, Values: map[string]any{"title": "Lead"}},
		{Table: "employees", Key: map[string]any{"id": uid(251)}, Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "New"}},
	})
	if res[0].Status != engine.Applied || res[1].Status != engine.Applied {
		t.Fatalf("sequential path = %+v", res)
	}
	if _, v := h.row("employees", uid(250)); v != res[0].Version {
		t.Errorf("version mismatch on the sequential path")
	}
	checkResultRow(t, h, "employees", uid(251), res[1])
}

// checkResultRow asserts that a push result carries the whole row as pull
// would deliver it: every synced column, including those the database
// filled in, nothing excluded, and hashing to the result's version.
func checkResultRow(t *testing.T, h *harness, table, key string, res engine.Result) {
	t.Helper()
	pulled, ver := h.row(table, key)
	if res.Row == nil {
		t.Fatalf("%s result carries no row", res.Status)
	}
	if got := version.Of(version.Row(res.Row)); got != res.Version || got != ver {
		t.Errorf("row hashes to %s; result version %s, pulled %s", got, res.Version, ver)
	}
	for col := range pulled {
		if _, ok := res.Row[col]; !ok {
			t.Errorf("result row lacks %s", col)
		}
	}
	if _, ok := res.Row["password_hash"]; ok {
		t.Error("result row carries an excluded column")
	}
}

func TestPushResultCarriesTheRow(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title) VALUES (u(260), 42, 7, 'R', 'Tech') ON CONFLICT (id) DO UPDATE SET title='Tech', first_name='R'`)
	defer h.exec(`DELETE FROM employees WHERE id IN (u(260), u(261))`)
	// A new row: the database fills in what the device did not send.
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(261)},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "New"}})
	if res.Status != engine.Applied {
		t.Fatalf("insert = %+v", res)
	}
	checkResultRow(t, h, "employees", uid(261), res)

	// An edit, then a retry of it that writes nothing.
	edit := engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(260)}, Values: map[string]any{"title": "Lead"}}
	res = h.push(h.site7, edit)
	checkResultRow(t, h, "employees", uid(260), res)
	res = h.push(h.site7, edit)
	if res.Status != engine.Applied {
		t.Fatalf("retry = %+v", res)
	}
	checkResultRow(t, h, "employees", uid(260), res)

}

// A device creates a parent and its child offline and pushes both, in
// whichever order its outbox holds them. The parent is written first and
// the child is checked against it inside the same transaction.
func TestPushParentAndChildInOnePush(t *testing.T) {
	h := newHarness(t)
	cfg := testConfig(t, pushCfg)
	paths := map[string]*engine.Pusher{
		"batched":    h.pusher,
		"sequential": engine.NewPusher(cfg, h.reader.tables, sequentialOnly{h.reader}, h.reader, nil),
	}
	n := int64(270)
	for name, p := range paths {
		parent, child := uid(n), uid(n+1)
		n += 2
		t.Cleanup(func() {
			h.exec(`DELETE FROM training_records WHERE id = $1`, child)
			h.exec(`DELETE FROM employees WHERE id = $1`, parent)
		})
		res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{
			// Child first, and the parent's key spelled in capitals.
			{Table: "training_records", Key: map[string]any{"id": child},
				Values: map[string]any{"employee_id": strings.ToUpper(parent), "course": "Lockout", "score": 90}},
			{Table: "employees", Key: map[string]any{"id": parent},
				Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "New"}},
		})
		if res[0].Status != engine.Applied || res[1].Status != engine.Applied {
			t.Fatalf("%s: child then parent = %+v", name, res)
		}
		// Results stay in the order sent.
		if res[0].Table != "training_records" || res[1].Table != "employees" {
			t.Errorf("%s: results reordered: %s, %s", name, res[0].Table, res[1].Table)
		}
		var cnt int
		h.db.QueryRow(`SELECT count(*) FROM training_records WHERE id = $1 AND employee_id = $2`, child, parent).Scan(&cnt)
		if cnt != 1 {
			t.Errorf("%s: child not written", name)
		}
	}

	// A child of a new parent in another site is still refused.
	parent, child := uid(280), uid(281)
	defer h.exec(`DELETE FROM training_records WHERE id = $1`, child)
	defer h.exec(`DELETE FROM employees WHERE id = $1`, parent)
	res := mustPush(t, h.pusher, h.ctx, h.site7, 0, []engine.PushChange{
		{Table: "employees", Key: map[string]any{"id": parent}, Values: map[string]any{"tenant_id": 42, "site_id": 8, "first_name": "Elsewhere"}},
		{Table: "training_records", Key: map[string]any{"id": child}, Values: map[string]any{"employee_id": parent, "course": "x"}},
	})
	if res[0].Status != engine.Rejected || res[1].Status != engine.Rejected || res[1].Reason != engine.ReasonScope {
		t.Errorf("child of an out-of-scope parent = %+v", res)
	}
}

// Two tables with scopes of their own, related only by a foreign key the
// database declares: a downtime record and its root-cause analysis, both
// created offline. The push is ordered by the declared key.
func TestPushOrdersByDeclaredForeignKey(t *testing.T) {
	h := newHarness(t)
	su := superDB(t, testDB(t))
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS public.downtime_events (id uuid PRIMARY KEY, tenant_id int NOT NULL, site_id int NOT NULL, reason text)`,
		`CREATE TABLE IF NOT EXISTS public.rcas (id uuid PRIMARY KEY, tenant_id int NOT NULL, site_id int NOT NULL,
		   downtime_id uuid NOT NULL REFERENCES public.downtime_events (id), finding text)`,
		`GRANT SELECT, INSERT, UPDATE ON public.downtime_events, public.rcas TO since_rw`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { su.Exec(`DROP TABLE public.rcas, public.downtime_events`) })

	cfg := testConfig(t, `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "scopes": { "tenant_id": true, "site_id": true }, "conflictResolution": "client" },
  "tables": { "downtime_events": {}, "rcas": {} }
}`)
	cat, err := Open(context.Background(), testDB(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	r := NewReader(cat, cfg)
	down, rca := uid(290), uid(291)
	for name, p := range map[string]*engine.Pusher{
		"batched":    engine.NewPusher(cfg, cat.tables, r, r, nil),
		"sequential": engine.NewPusher(cfg, cat.tables, sequentialOnly{r}, r, nil),
	} {
		su.Exec(`DELETE FROM public.rcas`)
		su.Exec(`DELETE FROM public.downtime_events`)
		res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{
			{Table: "rcas", Key: map[string]any{"id": rca},
				Values: map[string]any{"tenant_id": 42, "site_id": 7, "downtime_id": down, "finding": "bearing failure"}},
			{Table: "downtime_events", Key: map[string]any{"id": down},
				Values: map[string]any{"tenant_id": 42, "site_id": 7, "reason": "conveyor stopped"}},
		})
		if res[0].Status != engine.Applied || res[1].Status != engine.Applied {
			t.Errorf("%s: RCA sent before its downtime record = %+v", name, res)
		}
	}

	// Where a row points is the app's data, not scope: Since transports it
	// by the rules and leaves references to the database. A row in the
	// token's scope that points at another site's record is written; one
	// that points at no record is the database's foreign-key refusal.
	p := engine.NewPusher(cfg, cat.tables, r, r, nil)
	su.Exec(`INSERT INTO public.downtime_events VALUES (u(292), 42, 8, 'other site')`)
	res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{{Table: "rcas", Key: map[string]any{"id": uid(294)},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "downtime_id": uid(292), "finding": "x"}}})
	if res[0].Status != engine.Applied {
		t.Errorf("RCA pointing at another site's record = %+v", res[0])
	}
	res = mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{{Table: "rcas", Key: map[string]any{"id": uid(295)},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "downtime_id": uid(293), "finding": "x"}}})
	if res[0].Status != engine.Rejected || res[0].Reason != engine.ReasonConstraint {
		t.Errorf("RCA pointing at no record = %+v", res[0])
	}
}

// mustPush pushes and fails the test if the request as a whole fails.
func mustPush(t testing.TB, p *engine.Pusher, ctx context.Context, set scope.Set, cursor uint64, changes []engine.PushChange) []engine.Result {
	t.Helper()
	res, err := p.Push(ctx, set, cursor, changes)
	if err != nil {
		t.Fatalf("push failed as a whole: %v", err)
	}
	return res
}

// TestPushDatabaseOutageFailsTheRequest: a database that cannot be reached
// is never reported as a per-change rejection, which a device treats as
// final and drops. The request fails as a whole and is sent again.
func TestPushDatabaseOutageFailsTheRequest(t *testing.T) {
	dbc := testDB(t)
	cfg := testConfig(t, pushCfg)
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	r := NewReader(cat, cfg)
	site7, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	// The database goes away: pooled connections close and new ones
	// cannot be made.
	cat.Close()
	cat.dsn = "postgres://since_rw@127.0.0.1:1/app?sslmode=disable&connect_timeout=2"
	change := []engine.PushChange{{Table: "employees", Key: map[string]any{"id": uid(470)},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "Offline"}}}
	for name, p := range map[string]*engine.Pusher{
		"batched":    engine.NewPusher(cfg, cat.tables, r, r, nil),
		"sequential": engine.NewPusher(cfg, cat.tables, sequentialOnly{r}, r, nil),
	} {
		res, err := p.Push(context.Background(), site7, 0, change)
		if !errors.Is(err, engine.ErrUnavailable) || res != nil {
			t.Errorf("%s: results %+v, err %v; want no results and ErrUnavailable", name, res, err)
		}
	}
}

// TestPushRefusesValuesOfTheWrongKind: a JSON boolean or number sent for a
// text column is refused, not stored as its text.
func TestPushRefusesValuesOfTheWrongKind(t *testing.T) {
	h := newHarness(t)
	for _, v := range []any{true, json.Number("123")} {
		res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(207)},
			Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": v}})
		if res.Status != engine.Rejected || res.Reason != engine.ReasonMalformed || !strings.Contains(res.Detail, `column "first_name" is text`) {
			t.Errorf("%v = %+v", v, res)
		}
	}
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(207)},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "ok", "active": "yes"}})
	if res.Status != engine.Rejected || !strings.Contains(res.Detail, `column "active" is boolean`) {
		t.Errorf("string for a boolean = %+v", res)
	}
}

// TestPushChildUnderParentThatLeftTheScope: a parent's scope, once read,
// is cached for lookups; a push must not trust that cache. The parent
// moves to another site, no change feed runs to invalidate the cache, and
// a child created under it by a token of the old site is refused.
func TestPushChildUnderParentThatLeftTheScope(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(301), 42, 7, 'Mover') ON CONFLICT (id) DO UPDATE SET site_id = 7`)
	t.Cleanup(func() {
		h.db.Exec(`DELETE FROM training_records WHERE employee_id = u(301)`)
		h.db.Exec(`DELETE FROM employees WHERE id = u(301)`)
	})
	child := func(n int64) engine.PushChange {
		return engine.PushChange{Table: "training_records", Key: map[string]any{"id": uid(n)},
			Values: map[string]any{"id": uid(n), "employee_id": uid(301), "course": "c", "taken_at": "2026-10-17T10:00:00Z"}}
	}
	// Warm every cache with the parent in site 7.
	if _, ok, err := h.reader.ParentScope("employees", uid(301)); err != nil || !ok {
		t.Fatalf("parent scope: %v %v", ok, err)
	}
	if res := h.push(h.site7, child(302)); res.Status != engine.Applied {
		t.Fatalf("child while the parent is in scope: %+v", res)
	}
	h.exec(`UPDATE employees SET site_id = 8 WHERE id = u(301)`)
	if res := h.push(h.site7, child(303)); res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("child under a parent now in site 8, pushed by a site 7 token: %+v", res)
	}
	// The existing child moved with its parent: an edit from site 7 is
	// refused too.
	edit := child(302)
	edit.Values["course"] = "edited"
	if res := h.push(h.site7, edit); res.Status == engine.Applied {
		t.Errorf("edit of a child whose parent left the scope: %+v", res)
	}
	if res := h.push(h.site8, child(304)); res.Status != engine.Applied {
		t.Errorf("child pushed by the parent's new site: %+v", res)
	}
}
