package postgres

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/scope"
)

// Work orders are edited only from phones. Two phones pull the same row,
// go offline, and both edit it. Each pushes its whole row; the strategy
// decides. These tests pin what each strategy does in that situation,
// including when a phone's clock is wrong.
const latestCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "scopes": { "tenant_id": true, "site_id": true } },
  "tables": {
    "work_orders": { "conflictResolution": %s }
  }
}`

func newLatestHarness(t *testing.T, resolution string) *harness {
	t.Helper()
	dbc := testDB(t)
	cfg := testConfig(t, fmt.Sprintf(latestCfg, resolution))
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	if _, err := cfg.ValidateCatalog(cat, cat.IndexStatement); err != nil {
		t.Fatalf("catalog: %v", err)
	}
	r := NewReader(cat, cfg)
	s7, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	h := &harness{t: t, ctx: context.Background(), db: cat.db, reader: r,
		pusher: engine.NewPusher(cfg, cat.tables, r, r, nil), site7: s7}
	h.exec(`DELETE FROM work_orders WHERE id = u(1)`)
	h.exec(`INSERT INTO work_orders (id, tenant_id, site_id, status, notes, edited_at, meta)
	        VALUES (u(1), 42, 7, 'open', '', '2026-10-12T08:00:00Z', '{"modifiedAt": "2026-10-12T08:00:00Z"}')`)
	t.Cleanup(func() { h.db.Exec(`DELETE FROM work_orders WHERE id = u(1)`) })
	return h
}

// phoneRow is the row as a phone holds it after its own edit: the pulled
// row with the edited columns replaced. drop removes columns.
func phoneRow(before, set map[string]any, drop ...string) map[string]any {
	row := map[string]any{}
	for k, v := range before {
		row[k] = v
	}
	for k, v := range set {
		row[k] = v
	}
	for _, k := range drop {
		delete(row, k)
	}
	return row
}

// twoPhones runs the shared scenario: both phones pull the same row, phone
// A pushes its whole row first, phone B pushes its whole row later. It
// returns phone B's result and the row as stored afterwards.
func twoPhones(h *harness, aSet, bSet map[string]any, bDrop ...string) (engine.Result, map[string]any) {
	h.t.Helper()
	before, _ := h.row("work_orders", uid(1))
	a := h.push(h.site7, engine.PushChange{Table: "work_orders", Key: map[string]any{"id": uid(1)}, Values: phoneRow(before, aSet)})
	if a.Status != engine.Applied {
		h.t.Fatalf("phone A, first to sync, should apply cleanly: %+v", a)
	}
	b := h.push(h.site7, engine.PushChange{Table: "work_orders", Key: map[string]any{"id": uid(1)}, Values: phoneRow(before, bSet, bDrop...)})
	after, _ := h.row("work_orders", uid(1))
	return b, after
}

func TestLatestTakesTheLaterEditTime(t *testing.T) {
	h := newLatestHarness(t, `{ "strategy": "latest", "timestamp": "edited_at" }`)
	// A edited at 09:00, synced first. B edited at 10:00, synced later.
	b, row := twoPhones(h,
		map[string]any{"status": "in-progress", "edited_at": "2026-10-12T09:00:00Z"},
		map[string]any{"status": "done", "edited_at": "2026-10-12T10:00:00Z"})
	if b.Status != engine.Applied || row["status"] != "done" {
		t.Errorf("B's later edit should win: %+v row=%v", b, row)
	}
}

func TestLatestOffsetsCompareAsInstants(t *testing.T) {
	h := newLatestHarness(t, `{ "strategy": "latest", "timestamp": "edited_at" }`)
	// B's phone is on Pacific time: 03:30-07:00 is 10:30Z, later than A's 09:00Z.
	b, row := twoPhones(h,
		map[string]any{"status": "in-progress", "edited_at": "2026-10-12T09:00:00Z"},
		map[string]any{"status": "done", "edited_at": "2026-10-12T03:30:00-07:00"})
	if row["status"] != "done" {
		t.Errorf("an offset timestamp must compare as an instant: %+v row=%v", b, row)
	}
}

func TestLatestTrustsAWrongClock(t *testing.T) {
	h := newLatestHarness(t, `{ "strategy": "latest", "timestamp": "edited_at" }`)
	// B really edited later, but its clock runs a day behind. latest trusts
	// the column, so A's row stays and B gets it back as a conflict.
	b, row := twoPhones(h,
		map[string]any{"status": "in-progress", "edited_at": "2026-10-12T09:00:00Z"},
		map[string]any{"status": "done", "edited_at": "2026-10-11T10:00:00Z"})
	if row["status"] != "in-progress" {
		t.Fatalf("latest compares the column it is given: row=%v", row)
	}
	if b.Status != engine.Conflict || b.Current["status"] != "in-progress" {
		t.Errorf("B must get the database's row back: %+v", b)
	}
}

func TestLatestPushWithoutTimestampIsMalformed(t *testing.T) {
	h := newLatestHarness(t, `{ "strategy": "latest", "timestamp": "edited_at" }`)
	b, row := twoPhones(h,
		map[string]any{"status": "in-progress", "edited_at": "2026-10-12T09:00:00Z"},
		map[string]any{"status": "done"}, "edited_at")
	if row["status"] != "in-progress" || b.Status != engine.Rejected || b.Reason != engine.ReasonMalformed {
		t.Errorf("a row that does not carry the edit time cannot be compared: %+v row=%v", b, row)
	}
}

func TestLatestByJSONPath(t *testing.T) {
	h := newLatestHarness(t, `{ "strategy": "latest", "timestamp": "meta.modifiedAt" }`)
	b, row := twoPhones(h,
		map[string]any{"status": "in-progress", "meta": map[string]any{"modifiedAt": "2026-10-12T09:00:00Z"}},
		map[string]any{"status": "done", "meta": map[string]any{"modifiedAt": "2026-10-12T10:00:00Z"}})
	if row["status"] != "done" {
		t.Errorf("the later meta.modifiedAt should win: %+v row=%v", b, row)
	}
}

func TestClientAndCreateOnlyNeedNoClock(t *testing.T) {
	// client: the last row to land wins, no timestamp compared.
	h := newLatestHarness(t, `"client"`)
	_, row := twoPhones(h, map[string]any{"status": "in-progress"}, map[string]any{"status": "done"})
	if row["status"] != "done" {
		t.Errorf("client takes the last sync to land: %v", row)
	}

	// create-only: no phone changes an existing row.
	h = newLatestHarness(t, `"create-only"`)
	before, _ := h.row("work_orders", uid(1))
	res := h.push(h.site7, engine.PushChange{Table: "work_orders", Key: map[string]any{"id": uid(1)},
		Values: phoneRow(before, map[string]any{"status": "done"})})
	if res.Status != engine.Conflict || res.Current["status"] != "open" {
		t.Errorf("create-only keeps the existing row: %+v", res)
	}
}

func TestLatestTimestampMustBeADateOrTime(t *testing.T) {
	dbc := testDB(t)
	cfg := testConfig(t, fmt.Sprintf(latestCfg, `{ "strategy": "latest", "timestamp": "status" }`))
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	_, err = cfg.ValidateCatalog(cat, cat.IndexStatement)
	if err == nil || !strings.Contains(err.Error(), `tables.work_orders.conflictResolution.timestamp: column "status" is text; the edit time must be a date or time column`) {
		t.Errorf("a text column cannot carry the edit time: %v", err)
	}
}
