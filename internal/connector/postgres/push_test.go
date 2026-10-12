package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/scope"
)

// These tests exercise the push algorithm end to end against real tables
// with real constraints. Each test works on rows it creates and deletes.

const pushCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"],
                   "conflictResolution": { "strategy": "server",
                                 "columns": { "notes": "append", "title": "client", "pay_rate": "max", "active": "reject" } } },
    "training_records": { "scopeFk": { "employee_id": "employees" },
                          "conflictResolution": { "columns": { "score": "sum" }, "onDelete": "update-wins" } },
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

var mutationSeq int

func (h *harness) push(set scope.Set, m engine.Mutation) engine.Result {
	h.t.Helper()
	if m.ID == "" {
		mutationSeq++
		m.ID = fmt.Sprintf("m-%d", mutationSeq)
	}
	res := h.pusher.Push(h.ctx, "client-a", set, 0, []engine.Mutation{m})
	return res[0]
}

func str(p string) *string { return &p }

func TestPushAppliedWhenBaseMatches(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title, notes) VALUES (u(201), 42, 7, 'T', 'Tech', '') ON CONFLICT (id) DO UPDATE SET title='Tech', notes=''`)
	defer h.exec(`DELETE FROM employees WHERE id = u(201)`)

	_, v := h.row("employees", uid(201))
	res := h.push(h.site7, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": uid(201)},
		Base: str(v), Set: map[string]any{"title": "Lead"}, Prev: map[string]any{"title": "Tech"}})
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
	res := h.push(h.site7, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": uid(202)},
		Base: str(base), Set: map[string]any{"first_name": "Ana"}, Prev: map[string]any{"first_name": "A"}})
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

	res := h.push(h.site7, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": uid(203)}, Base: str(base),
		Set:  map[string]any{"first_name": "Ben", "title": "Senior", "notes": "third", "pay_rate": 12},
		Prev: map[string]any{"first_name": "B", "title": "Tech", "notes": "first", "pay_rate": 10}})
	if res.Status != engine.Merged {
		t.Fatalf("result = %+v", res)
	}
	// first_name: default server strategy → overridden.
	// title: client rule → applied.
	// notes: append → "second\nthird".
	// pay_rate: max(15, 12) → server's 15 stays, reported as overridden.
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
	if over["pay_rate"].Rule != "max" {
		t.Errorf("pay_rate outcome = %+v", over["pay_rate"])
	}
	vals, _ := h.row("employees", uid(203))
	if vals["first_name"] != "Bee" || vals["title"] != "Senior" || vals["notes"] != "second\nthird" || string(vals["pay_rate"].(json.Number)) != "15.00" {
		t.Errorf("row after merge = %v", vals)
	}
}

func TestPushRejectRuleReturnsConflict(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, active, title) VALUES (u(204), 42, 7, 'C', true, 'Tech') ON CONFLICT (id) DO UPDATE SET active=true, title='Tech'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(204)`)
	_, base := h.row("employees", uid(204))
	h.exec(`UPDATE employees SET active = false WHERE id = u(204)`)

	// active collides and its rule is reject → nothing written, even title.
	res := h.push(h.site7, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": uid(204)}, Base: str(base),
		Set: map[string]any{"active": true, "title": "Lead"}, Prev: map[string]any{"active": true, "title": "Tech"}})
	if res.Status != engine.Conflict || len(res.Diff) != 1 || res.Diff[0].Field != "active" || res.Current == nil {
		t.Fatalf("result = %+v", res)
	}
	vals, _ := h.row("employees", uid(204))
	if vals["title"] != "Tech" || vals["active"] != false {
		t.Errorf("conflict must write nothing; row = %v", vals)
	}
}

func TestPushMissingPrevIsACollision(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(205), 42, 7, 'D') ON CONFLICT (id) DO UPDATE SET first_name='D'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(205)`)
	_, base := h.row("employees", uid(205))
	h.exec(`UPDATE employees SET title = 'moved' WHERE id = u(205)`)

	// No prev for first_name and the row moved → conservative: collision → server strategy.
	res := h.push(h.site7, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": uid(205)}, Base: str(base),
		Set: map[string]any{"first_name": "Dee"}})
	if res.Status != engine.Merged || len(res.Overridden) != 1 || len(res.Applied) != 0 {
		t.Fatalf("result = %+v", res)
	}
}

func TestPushInsertAndRetry(t *testing.T) {
	h := newHarness(t)
	defer h.exec(`DELETE FROM employees WHERE id = u(206)`)
	m := engine.Mutation{ID: "ins-1", Table: "employees", Op: "insert", Key: map[string]any{"id": uid(206)},
		Set: map[string]any{"id": uid(206), "tenant_id": 42, "site_id": 7, "first_name": "E", "title": "Tech"}}
	res := h.push(h.site7, m)
	if res.Status != engine.Applied || res.Version == "" {
		t.Fatalf("insert = %+v", res)
	}
	// Same mutation again, different client (so the retry map does not
	// answer): the row exists with the same content → applied, same version.
	again := h.pusher.Push(h.ctx, "client-b", h.site7, 0, []engine.Mutation{m})[0]
	if again.Status != engine.Applied || again.Version != res.Version {
		t.Errorf("retried insert = %+v", again)
	}
	// Someone else created a different row with that key → conflict.
	other := m
	other.ID = "ins-2"
	other.Set = map[string]any{"id": uid(206), "tenant_id": 42, "site_id": 7, "first_name": "Someone", "title": "Tech"}
	res = h.pusher.Push(h.ctx, "client-c", h.site7, 0, []engine.Mutation{other})[0]
	if res.Status != engine.Conflict || res.Current["first_name"] != "E" {
		t.Errorf("colliding insert = %+v", res)
	}
}

func TestPushScopeEnforcement(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(207), 42, 7, 'F') ON CONFLICT (id) DO NOTHING`)
	defer h.exec(`DELETE FROM employees WHERE id = u(207)`)
	_, base := h.row("employees", uid(207))

	// Site 8's token cannot touch site 7's row, and cannot learn it exists.
	res := h.push(h.site8, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": uid(207)}, Base: str(base),
		Set: map[string]any{"first_name": "X"}, Prev: map[string]any{"first_name": "F"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope || res.Current != nil {
		t.Errorf("cross-site update = %+v", res)
	}
	// Nobody moves a row to another site.
	res = h.push(h.site7, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": uid(207)}, Base: str(base),
		Set: map[string]any{"site_id": 8}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("scope column change = %+v", res)
	}
	// Inserting into another site is refused before the database is touched.
	res = h.push(h.site7, engine.Mutation{Table: "employees", Op: "insert", Key: map[string]any{"id": uid(208)},
		Set: map[string]any{"id": uid(208), "tenant_id": 42, "site_id": 8, "first_name": "G"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("cross-site insert = %+v", res)
	}
	// A scopeFk child: the parent decides. Employee 3 is at site 8.
	res = h.push(h.site7, engine.Mutation{Table: "training_records", Op: "insert", Key: map[string]any{"id": "00000000-0000-0000-0000-000000000099"},
		Set: map[string]any{"id": "00000000-0000-0000-0000-000000000099", "employee_id": uid(3), "course": "x", "score": 1}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("child insert under another site's parent = %+v", res)
	}
	// Read-only table and excluded column.
	res = h.push(h.site7, engine.Mutation{Table: "shift_types", Op: "update", Key: map[string]any{"id": uid(1)}, Base: str("h:x"), Set: map[string]any{"name": "y"}})
	if res.Reason != engine.ReasonReadOnly {
		t.Errorf("read-only = %+v", res)
	}
	res = h.push(h.site7, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": uid(207)}, Base: str(base), Set: map[string]any{"password_hash": "y"}})
	if res.Reason != engine.ReasonExcluded {
		t.Errorf("excluded = %+v", res)
	}
}

func TestPushConstraintFailure(t *testing.T) {
	h := newHarness(t)
	// The schema has CHECK (score BETWEEN 0 AND 100). A scope-valid insert
	// that violates it must come back as a constraint rejection naming it.
	defer h.exec(`DELETE FROM training_records WHERE id = '00000000-0000-0000-0000-000000000098'`)
	res := h.push(h.site7, engine.Mutation{Table: "training_records", Op: "insert", Key: map[string]any{"id": "00000000-0000-0000-0000-000000000098"},
		Set: map[string]any{"id": "00000000-0000-0000-0000-000000000098", "employee_id": uid(1), "course": "x", "score": 250}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonConstraint || !strings.Contains(res.Detail, "score_range") {
		t.Errorf("check violation = %+v", res)
	}
}

func TestPushSumAndDeleteRules(t *testing.T) {
	h := newHarness(t)
	id := "00000000-0000-0000-0000-000000000097"
	h.exec(`INSERT INTO training_records (id, employee_id, course, score) VALUES ($1, u(1), 'sum', 10) ON CONFLICT (id) DO UPDATE SET score = 10`, id)
	defer h.exec(`DELETE FROM training_records WHERE id = $1`, id)
	_, base := h.row("training_records", id)
	h.exec(`UPDATE training_records SET score = 13 WHERE id = $1`, id) // +3 on the server

	// Client adds +5 (10 → 15) against the old base: sum → 13 + 5 = 18.
	res := h.push(h.site7, engine.Mutation{Table: "training_records", Op: "update", Key: map[string]any{"id": id}, Base: str(base),
		Set: map[string]any{"score": 15}, Prev: map[string]any{"score": 10}})
	if res.Status != engine.Merged {
		t.Fatalf("sum = %+v", res)
	}
	vals, v := h.row("training_records", id)
	if vals["score"] != int64(18) {
		t.Errorf("score = %v, want 18", vals["score"])
	}

	// update-wins: a delete against a changed row is a conflict.
	h.exec(`UPDATE training_records SET course = 'changed' WHERE id = $1`, id)
	res = h.push(h.site7, engine.Mutation{Table: "training_records", Op: "delete", Key: map[string]any{"id": id}, Base: str(v)})
	if res.Status != engine.Conflict {
		t.Errorf("delete against changed row with update-wins = %+v", res)
	}
	_, v = h.row("training_records", id)
	res = h.push(h.site7, engine.Mutation{Table: "training_records", Op: "delete", Key: map[string]any{"id": id}, Base: str(v)})
	if res.Status != engine.Applied {
		t.Errorf("delete with matching base = %+v", res)
	}
	res = h.push(h.site7, engine.Mutation{Table: "training_records", Op: "delete", Key: map[string]any{"id": id}, Base: str(v)})
	if res.Status != engine.Gone {
		t.Errorf("second delete = %+v", res)
	}
}

func TestPushIdempotentRetryMap(t *testing.T) {
	h := newHarness(t)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(209), 42, 7, 'H') ON CONFLICT (id) DO UPDATE SET first_name='H'`)
	defer h.exec(`DELETE FROM employees WHERE id = u(209)`)
	_, base := h.row("employees", uid(209))
	m := engine.Mutation{ID: "retry-1", Table: "employees", Op: "update", Key: map[string]any{"id": uid(209)}, Base: str(base),
		Set: map[string]any{"first_name": "Hal"}, Prev: map[string]any{"first_name": "H"}}
	first := h.pusher.Push(h.ctx, "client-r", h.site7, 0, []engine.Mutation{m})[0]
	second := h.pusher.Push(h.ctx, "client-r", h.site7, 0, []engine.Mutation{m})[0]
	if first.Status != engine.Applied || second.Status != engine.Applied || first.Version != second.Version {
		t.Errorf("retry: first=%+v second=%+v", first, second)
	}
}

var _ = config.RuleSum

func TestPushScopeByPath(t *testing.T) {
	h := newHarness(t)
	t1, _ := scope.Parse([]string{"team._id:t1"})
	t2, _ := scope.Parse([]string{"team._id:t2"})
	defer h.exec(`DELETE FROM assets WHERE id IN (u(300), u(301))`)

	res := h.push(t1, engine.Mutation{Table: "assets", Op: "insert", Key: map[string]any{"id": uid(300)},
		Set: map[string]any{"id": uid(300), "team": map[string]any{"_id": "t1", "name": "Team One"}, "name": "Pump"}})
	if res.Status != engine.Applied {
		t.Fatalf("insert in scope = %+v", res)
	}
	res = h.push(t1, engine.Mutation{Table: "assets", Op: "insert", Key: map[string]any{"id": uid(301)},
		Set: map[string]any{"id": uid(301), "team": map[string]any{"_id": "t2"}, "name": "Pump"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("insert for another team = %+v", res)
	}
	res = h.push(t1, engine.Mutation{Table: "assets", Op: "insert", Key: map[string]any{"id": uid(301)},
		Set: map[string]any{"id": uid(301), "team": map[string]any{"name": "no id"}, "name": "Pump"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("insert without the key = %+v", res)
	}
	_, base := h.row("assets", uid(300))
	res = h.push(t1, engine.Mutation{Table: "assets", Op: "update", Key: map[string]any{"id": uid(300)}, Base: str(base),
		Set: map[string]any{"team": map[string]any{"_id": "t2"}}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
		t.Errorf("changing the scope column = %+v", res)
	}
	res = h.push(t2, engine.Mutation{Table: "assets", Op: "update", Key: map[string]any{"id": uid(300)}, Base: str(base),
		Set: map[string]any{"name": "X"}, Prev: map[string]any{"name": "Pump"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonScope || res.Current != nil {
		t.Errorf("cross-team update = %+v", res)
	}
	res = h.push(t1, engine.Mutation{Table: "assets", Op: "update", Key: map[string]any{"id": uid(300)}, Base: str(base),
		Set: map[string]any{"name": "Pump 2"}, Prev: map[string]any{"name": "Pump"}})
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
	res := h.push(h.site7, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": upper},
		Base: str(base), Set: map[string]any{"title": "Lead"}, Prev: map[string]any{"title": "Tech"}})
	if res.Status != engine.Applied {
		t.Fatalf("an uppercase key must address the same row: %+v", res)
	}
	if vals, _ := h.row("employees", uid(210)); vals["title"] != "Lead" {
		t.Errorf("row = %v", vals)
	}
	res = h.push(h.site7, engine.Mutation{Table: "employees", Op: "update", Key: map[string]any{"id": 210},
		Base: str(base), Set: map[string]any{"title": "x"}})
	if res.Status != engine.Rejected || res.Reason != engine.ReasonMalformed {
		t.Errorf("an integer key on a UUID table is malformed: %+v", res)
	}
}
