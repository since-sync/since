package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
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
                   "conflictResolution": { "strategy": "server",
                                 "columns": { "notes": "client", "title": "client", "pay_rate": "server", "active": "reject" } } },
    "training_records": { "scopeFk": { "employee_id": "employees" },
                          "conflictResolution": { "columns": { "score": "client" } } },
    "shift_types": { "scopes": { "tenant_id": true }, "writable": false },
    "assets": { "scopes": { "team._id": true } }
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
	dbc := testDB(t)
	cfg := testConfig(t, pushCfg)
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

func str(p string) *string { return &p }

func TestPushAppliedWhenBaseMatches(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title, notes) VALUES (u(201), 42, 7, 'T', 'Tech', '') ON CONFLICT (id) DO UPDATE SET title='Tech', notes=''`)
	defer h.exec(`DELETE FROM employees WHERE id = u(201)`)

	_, v := h.row("employees", uid(201))
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(201)},
		Base: str(v), Values: map[string]any{"title": "Lead"}, Prev: map[string]any{"title": "Tech"}})
	if res.Status != engine.Applied || res.Version == v || strings.Join(res.Applied, ",") != "title" {
		t.Fatalf("result = %+v", res)
	}
	vals, v2 := h.row("employees", uid(201))
	if vals["title"] != "Lead" || v2 != res.Version {
		t.Errorf("row = %v version %s", vals, v2)
	}
}

func TestPushMergesDisjointFields(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title, notes, pay_rate) VALUES (u(202), 42, 7, 'A', 'Tech', '', 10) ON CONFLICT (id) DO UPDATE SET title='Tech', notes='', pay_rate=10`)
	defer h.exec(`DELETE FROM employees WHERE id = u(202)`)

	_, base := h.row("employees", uid(202))
	// Someone else changes pay_rate after Ana pulled.
	h.exec(`UPDATE employees SET pay_rate = 12 WHERE id = u(202)`)

	// Ana pushes a change to first_name against the old base. first_name
	// is untouched on the server → written, no collision.
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(202)},
		Base: str(base), Values: map[string]any{"first_name": "Ana"}, Prev: map[string]any{"first_name": "A"}})
	if res.Status != engine.Merged || strings.Join(res.Applied, ",") != "first_name" || len(res.Overridden) != 0 {
		t.Fatalf("result = %+v", res)
	}
	vals, _ := h.row("employees", uid(202))
	if vals["first_name"] != "Ana" || string(vals["pay_rate"].(json.Number)) != "12.00" {
		t.Errorf("row = %v (both changes must survive)", vals)
	}
}

func TestPushRulesOnCollision(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title, notes, pay_rate, active) VALUES (u(203), 42, 7, 'B', 'Tech', 'first', 10, true) ON CONFLICT (id) DO UPDATE SET title='Tech', notes='first', pay_rate=10, active=true`)
	defer h.exec(`DELETE FROM employees WHERE id = u(203)`)
	_, base := h.row("employees", uid(203))

	// Server moves every field Ana is about to touch.
	h.exec(`UPDATE employees SET first_name = 'Bee', title = 'Lead', notes = 'second', pay_rate = 15 WHERE id = u(203)`)

	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(203)}, Base: str(base),
		Values: map[string]any{"first_name": "Ben", "title": "Senior", "notes": "third", "pay_rate": 12},
		Prev:   map[string]any{"first_name": "B", "title": "Tech", "notes": "first", "pay_rate": 10}})
	if res.Status != engine.Merged {
		t.Fatalf("result = %+v", res)
	}
	// first_name: default server strategy → overridden.
	// title: client rule → applied.
	// notes: client rule → "third".
	// pay_rate: server rule → server's 15 stays, reported as overridden.
	if strings.Join(res.Applied, ",") != "notes,title" {
		t.Errorf("applied = %v", res.Applied)
	}
	over := map[string]engine.FieldOutcome{}
	for _, o := range res.Overridden {
		over[o.Field] = o
	}
	if over["first_name"].Rule != "server" || over["first_name"].Yours != "Ben" || over["first_name"].Current != "Bee" {
		t.Errorf("first_name outcome = %+v", over["first_name"])
	}
	if over["pay_rate"].Rule != "server" {
		t.Errorf("pay_rate outcome = %+v", over["pay_rate"])
	}
	vals, _ := h.row("employees", uid(203))
	if vals["first_name"] != "Bee" || vals["title"] != "Senior" || vals["notes"] != "third" || string(vals["pay_rate"].(json.Number)) != "15.00" {
		t.Errorf("row after merge = %v", vals)
	}
}

func TestPushRejectRuleReturnsConflict(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, active, title) VALUES (u(204), 42, 7, 'C', true, 'Tech') ON CONFLICT (id) DO UPDATE SET active=true, title='Tech'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(204)`)
	_, base := h.row("employees", uid(204))
	h.exec(`UPDATE employees SET active = false WHERE id = u(204)`)

	// active collides (no prev, so both sides count as changing it) and
	// its rule is reject → nothing written, even title.
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(204)}, Base: str(base),
		Values: map[string]any{"active": true, "title": "Lead"}, Prev: map[string]any{"title": "Tech"}})
	if res.Status != engine.Conflict || len(res.Diff) != 1 || res.Diff[0].Field != "active" || res.Current == nil {
		t.Fatalf("result = %+v", res)
	}
	vals, _ := h.row("employees", uid(204))
	if vals["title"] != "Tech" || vals["active"] != false {
		t.Errorf("conflict must write nothing; row = %v", vals)
	}

	// The whole row sent with its prev: active equals the device's prev, so
	// the device did not edit it. The office's false stands, the reject
	// rule never fires, and the title edit lands.
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(204)}, Base: str(base),
		Values: map[string]any{"active": true, "title": "Lead"}, Prev: map[string]any{"active": true, "title": "Tech"}})
	if res.Status != engine.Merged || strings.Join(res.Applied, ",") != "title" || len(res.Overridden) != 0 {
		t.Fatalf("untouched column = %+v", res)
	}
	if vals, _ := h.row("employees", uid(204)); vals["title"] != "Lead" || vals["active"] != false {
		t.Errorf("row = %v", vals)
	}
}

// TestPushUntouchedColumnsStand: under the client strategy, a whole-row
// push must not write back the stale value of a column the device never
// edited, nor trip a read-only check on it.
func TestPushUntouchedColumnsStand(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, notes, pay_rate) VALUES (u(206), 42, 7, 'E', 'n', 10) ON CONFLICT (id) DO UPDATE SET notes='n', pay_rate=10, first_name='E'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(206)`)
	before, base := h.row("employees", uid(206))
	h.exec(`UPDATE employees SET notes = 'office' WHERE id = u(206)`)

	values := map[string]any{}
	for k, v := range before {
		values[k] = v
	}
	values["first_name"] = "Eve"
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(206)}, Base: str(base),
		Values: values, Prev: before})
	if res.Status != engine.Merged || strings.Join(res.Applied, ",") != "first_name" || len(res.Overridden) != 0 {
		t.Fatalf("result = %+v", res)
	}
	if vals, _ := h.row("employees", uid(206)); vals["notes"] != "office" || vals["first_name"] != "Eve" {
		t.Errorf("row = %v", vals)
	}
}

func TestPushMissingPrevIsACollision(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(205), 42, 7, 'D') ON CONFLICT (id) DO UPDATE SET first_name='D'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(205)`)
	_, base := h.row("employees", uid(205))
	h.exec(`UPDATE employees SET title = 'moved' WHERE id = u(205)`)

	// No prev for first_name and the row moved → conservative: collision → server strategy.
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(205)}, Base: str(base),
		Values: map[string]any{"first_name": "Dee"}})
	if res.Status != engine.Merged || len(res.Overridden) != 1 || len(res.Applied) != 0 {
		t.Fatalf("result = %+v", res)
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
	// A device with no base sending different values for a row that
	// exists: nothing is written blind; it gets the current row to rebase.
	other := m
	other.Values = map[string]any{"id": uid(206), "tenant_id": 42, "site_id": 7, "first_name": "Someone", "title": "Tech"}
	res = h.push(h.site7, other)
	if res.Status != engine.Conflict || res.Current["first_name"] != "E" || len(res.Diff) != 1 || res.Diff[0].Field != "first_name" {
		t.Errorf("no-base change to an existing row = %+v", res)
	}
}

func TestPushScopeEnforcement(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(207), 42, 7, 'F') ON CONFLICT (id) DO NOTHING`)
	defer h.exec(`DELETE FROM employees WHERE id = u(207)`)
	_, base := h.row("employees", uid(207))

	// Site 8's token cannot touch site 7's row, and cannot learn it exists.
	res := h.push(h.site8, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(207)}, Base: str(base),
		Values: map[string]any{"first_name": "X"}, Prev: map[string]any{"first_name": "F"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope || res.Current != nil {
		t.Errorf("cross-site update = %+v", res)
	}
	// Nobody moves a row to another site.
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(207)}, Base: str(base),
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
	res = h.push(h.site7, engine.PushChange{Table: "shift_types", Key: map[string]any{"id": uid(1)}, Base: str("h:x"), Values: map[string]any{"name": "y"}})
	if res.Reason != engine.ReasonReadOnly {
		t.Errorf("read-only = %+v", res)
	}
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(207)}, Base: str(base), Values: map[string]any{"password_hash": "y"}})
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

// TestPushMergeRetryIsHarmless: a merge whose response was lost, sent
// again unchanged, writes nothing the second time. Every rule is
// idempotent, so the retry finds the row already holding the result.
func TestPushMergeRetryIsHarmless(t *testing.T) {
	h := newHarness(t)
	id := "00000000-0000-0000-0000-000000000097"
	h.exec(`INSERT INTO training_records (id, employee_id, course, score) VALUES ($1, u(1), 'retry', 10) ON CONFLICT (id) DO UPDATE SET score = 10`, id)
	defer h.exec(`DELETE FROM training_records WHERE id = $1`, id)
	_, base := h.row("training_records", id)
	h.exec(`UPDATE training_records SET score = 13 WHERE id = $1`, id)

	change := engine.PushChange{Table: "training_records", Key: map[string]any{"id": id}, Base: str(base),
		Values: map[string]any{"score": 15}, Prev: map[string]any{"score": 10}}
	first := h.push(h.site7, change)
	if first.Status != engine.Merged || strings.Join(first.Applied, ",") != "score" {
		t.Fatalf("first = %+v", first)
	}
	again := h.push(h.site7, change)
	if again.Status != engine.Applied || len(again.Applied) != 0 || again.Version != first.Version {
		t.Errorf("retry = %+v", again)
	}
	if vals, _ := h.row("training_records", id); vals["score"] != int64(15) {
		t.Errorf("score = %v, want 15", vals["score"])
	}
}

func TestPushRetryIsHarmless(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(209), 42, 7, 'H') ON CONFLICT (id) DO UPDATE SET first_name='H'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(209)`)
	_, base := h.row("employees", uid(209))
	c := engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(209)}, Base: str(base),
		Values: map[string]any{"first_name": "Hal"}, Prev: map[string]any{"first_name": "H"}}
	first := h.push(h.site7, c)
	// The response was lost; the device sends the same change, still
	// carrying its old base. The row already holds its values.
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
	row, base := h.row("employees", uid(211))
	// Devices often send the whole row, scope columns and all. Only the
	// edited column is written, and unchanged scope columns are fine.
	values := map[string]any{}
	for k, v := range row {
		if k != "password_hash" {
			values[k] = v
		}
	}
	values["title"] = "Lead"
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(211)}, Base: str(base), Values: values})
	if res.Status != engine.Applied || strings.Join(res.Applied, ",") != "title" {
		t.Errorf("whole-row push = %+v", res)
	}
	// Changing a scope column in a whole row is still refused.
	_, base = h.row("employees", uid(211))
	values["site_id"] = 8
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(211)}, Base: str(base), Values: values})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("scope move in a whole row = %+v", res)
	}
}

// The journal was lost (a new epoch, nothing in it), and the row was
// deleted while the device held an edit to it. The device's base proves
// the row existed, so the edit is gone, not a new row.
func TestPushEditToMissingRowIsGoneWithoutJournal(t *testing.T) {
	h := newHarness(t)
	store, err := journal.OpenSQLite(filepath.Join(t.TempDir(), "fresh.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := testConfig(t, pushCfg)
	p := engine.NewPusher(cfg, h.reader.tables, h.reader, h.reader, store)

	res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{{Table: "employees", Key: map[string]any{"id": uid(214)}, Base: str("h:pulled-long-ago"),
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "Ghost"}}})[0]
	if res.Status != engine.Gone {
		t.Fatalf("an edit to a missing row with an empty journal = %+v", res)
	}
	var n int
	h.db.QueryRow(`SELECT count(*) FROM employees WHERE id = u(214)`).Scan(&n)
	if n != 0 {
		h.exec(`DELETE FROM employees WHERE id = u(214)`)
		t.Error("the deleted row was resurrected")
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
	res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{{Table: "employees", Key: map[string]any{"id": uid(212)}, Base: str("h:old"),
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "Ghost"}, Prev: map[string]any{"first_name": "G"}}})[0]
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
	_, base := h.row("assets", uid(300))
	res = h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(300)}, Base: str(base),
		Values: map[string]any{"team": map[string]any{"_id": "t2"}}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("changing the scope column = %+v", res)
	}
	res = h.push(t2, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(300)}, Base: str(base),
		Values: map[string]any{"name": "X"}, Prev: map[string]any{"name": "Pump"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope || res.Current != nil {
		t.Errorf("cross-team update = %+v", res)
	}
	res = h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(300)}, Base: str(base),
		Values: map[string]any{"name": "Pump 2"}, Prev: map[string]any{"name": "Pump"}})
	if res.Status != engine.Applied {
		t.Errorf("in-scope update = %+v", res)
	}
}

func TestPushKeySpellingDoesNotMatter(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title) VALUES (u(210), 42, 7, 'K', 'Tech') ON CONFLICT (id) DO UPDATE SET title='Tech'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(210)`)
	_, base := h.row("employees", uid(210))
	upper := strings.ToUpper(uid(210))
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": upper},
		Base: str(base), Values: map[string]any{"title": "Lead"}, Prev: map[string]any{"title": "Tech"}})
	if res.Status != engine.Applied {
		t.Fatalf("an uppercase key must address the same row: %+v", res)
	}
	if vals, _ := h.row("employees", uid(210)); vals["title"] != "Lead" {
		t.Errorf("row = %v", vals)
	}
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": 210},
		Base: str(base), Values: map[string]any{"title": "x"}})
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
		h.exec(`INSERT INTO training_records (id, employee_id, course, score) VALUES (u($1), u(1), 'b', 10) ON CONFLICT (id) DO UPDATE SET score = 10`, n)
	}
	defer h.exec(`DELETE FROM training_records WHERE id IN (u(220), u(221), u(222))`)
	_, b220 := h.row("training_records", uid(220))
	_, b221 := h.row("training_records", uid(221))

	// Three changes; the middle one breaks the score_range check.
	res := mustPush(t, h.pusher, h.ctx, h.site7, 0, []engine.PushChange{
		{Table: "training_records", Key: map[string]any{"id": uid(220)}, Base: str(b220), Values: map[string]any{"score": 50}},
		{Table: "training_records", Key: map[string]any{"id": uid(221)}, Base: str(b221), Values: map[string]any{"score": 500}},
		{Table: "training_records", Key: map[string]any{"id": uid(222)}, Values: map[string]any{"employee_id": uid(1), "course": "new", "score": 70}},
	})
	if res[0].Status != engine.Applied || res[2].Status != engine.Applied {
		t.Fatalf("the writes around a refused one must stand: %+v", res)
	}
	if res[1].Status != engine.Rejected || res[1].Reason != engine.ReasonConstraint || !strings.Contains(res[1].Detail, "score_range") {
		t.Errorf("refused write = %+v", res[1])
	}
	// Nothing from a refused change was written, so it lists nothing applied.
	if len(res[1].Applied) != 0 || len(res[1].Overridden) != 0 || res[1].Row != nil {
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
	// The second has no base but the row exists and differs: by the
	// contract it must carry the first result's version. Without it, it is
	// a conflict, and the row is untouched.
	if res[1].Status != engine.Conflict || res[1].Version != res[0].Version {
		t.Errorf("second change without base = %+v", res[1])
	}
	base := res[0].Version
	res = mustPush(t, h.pusher, h.ctx, h.site7, 0, []engine.PushChange{
		{Table: "employees", Key: map[string]any{"id": uid(230)}, Base: &base, Values: map[string]any{"title": "Lead"}},
		{Table: "employees", Key: map[string]any{"id": uid(230)}, Base: &base, Values: map[string]any{"title": "Lead"}},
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
	again := h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(240)}, Base: &pulled, Values: wire})
	if again.Status != engine.Applied || len(again.Applied) != 0 || again.Version != pulled {
		t.Errorf("round trip = %+v", again)
	}
	if bad := h.push(t1, engine.PushChange{Table: "assets", Key: map[string]any{"id": uid(240)}, Base: &pulled,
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
	_, base := h.row("employees", uid(250))
	res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{
		{Table: "employees", Key: map[string]any{"id": uid(250)}, Base: str(base), Values: map[string]any{"title": "Lead"}},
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
	_, base := h.row("employees", uid(260))

	// A new row: the database fills in what the device did not send.
	res := h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(261)},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "New"}})
	if res.Status != engine.Applied {
		t.Fatalf("insert = %+v", res)
	}
	checkResultRow(t, h, "employees", uid(261), res)

	// An edit, then a retry of it that writes nothing.
	edit := engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(260)}, Base: str(base), Values: map[string]any{"title": "Lead"}}
	res = h.push(h.site7, edit)
	checkResultRow(t, h, "employees", uid(260), res)
	res = h.push(h.site7, edit)
	if res.Status != engine.Applied {
		t.Fatalf("retry = %+v", res)
	}
	checkResultRow(t, h, "employees", uid(260), res)

	// A merge where every column goes to the server writes nothing either.
	h.exec(`UPDATE employees SET first_name = 'Rae' WHERE id = u(260)`)
	res = h.push(h.site7, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(260)}, Base: str(base),
		Values: map[string]any{"first_name": "Ray"}})
	if res.Status != engine.Merged || len(res.Overridden) != 1 {
		t.Fatalf("merge = %+v", res)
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
  "defaults": { "scopes": { "tenant_id": true, "site_id": true } },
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

	// A row with scope columns of its own still may not point at a parent
	// the token cannot see. Another site's record and one that does not
	// exist get the same answer.
	p := engine.NewPusher(cfg, cat.tables, r, r, nil)
	su.Exec(`INSERT INTO public.downtime_events VALUES (u(292), 42, 8, 'other site')`)
	for _, parent := range []string{uid(292), uid(293)} {
		res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{{Table: "rcas", Key: map[string]any{"id": uid(294)},
			Values: map[string]any{"tenant_id": 42, "site_id": 7, "downtime_id": parent, "finding": "x"}}})
		if res[0].Status != engine.Rejected || res[0].Reason != engine.ReasonScope || !strings.Contains(res[0].Detail, "no such downtime_events row in the token's scope") {
			t.Errorf("RCA pointing at %s = %+v", parent, res[0])
		}
	}
	// Nor be moved to one by an edit.
	_, base := func() (map[string]any, string) {
		rows, _ := r.Fetch(h.ctx, "rcas", []string{rca})
		return rows[0].Values, rows[0].Version
	}()
	res := mustPush(t, p, h.ctx, h.site7, 0, []engine.PushChange{{Table: "rcas", Key: map[string]any{"id": rca}, Base: &base,
		Values: map[string]any{"downtime_id": uid(292)}}})
	if res[0].Status != engine.Rejected || res[0].Reason != engine.ReasonScope {
		t.Errorf("RCA edited to point at another site = %+v", res[0])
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
