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
// go offline, and both edit it. The row version detects the collision
// without any clock; the strategy decides it. These tests pin what each
// strategy does in that situation, including when a phone's clock is wrong.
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

// twoPhones runs the shared scenario: both phones pull at the same version,
// phone A pushes first, phone B pushes later from the stale version. It
// returns phone B's result and the row as stored afterwards.
func twoPhones(h *harness, aSet, bSet map[string]any) (engine.Result, map[string]any) {
	h.t.Helper()
	before, base := h.row("work_orders", uid(1))
	prev := func(set map[string]any) map[string]any {
		p := map[string]any{}
		for k := range set {
			p[k] = before[k]
		}
		if p["edited_at"] != nil {
			p["edited_at"] = "2026-10-12T08:00:00Z"
		}
		return p
	}
	a := h.push(h.site7, engine.PushChange{Table: "work_orders", Key: map[string]any{"id": uid(1)},
		Base: str(base), Values: aSet, Prev: prev(aSet)})
	if a.Status != engine.Applied {
		h.t.Fatalf("phone A, first to sync, should apply cleanly: %+v", a)
	}
	b := h.push(h.site7, engine.PushChange{Table: "work_orders", Key: map[string]any{"id": uid(1)},
		Base: str(base), Values: bSet, Prev: prev(bSet)})
	after, _ := h.row("work_orders", uid(1))
	return b, after
}

func TestLatestTakesTheLaterEditTime(t *testing.T) {
	h := newLatestHarness(t, `{ "strategy": "latest", "timestamp": "edited_at" }`)
	// A edited at 09:00, synced first. B edited at 10:00, synced later.
	b, row := twoPhones(h,
		map[string]any{"status": "in-progress", "edited_at": "2026-10-12T09:00:00Z"},
		map[string]any{"status": "done", "edited_at": "2026-10-12T10:00:00Z"})
	if b.Status != engine.Merged || row["status"] != "done" {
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
	// the column, so A's value stays and B is told exactly why.
	b, row := twoPhones(h,
		map[string]any{"status": "in-progress", "edited_at": "2026-10-12T09:00:00Z"},
		map[string]any{"status": "done", "edited_at": "2026-10-11T10:00:00Z"})
	if row["status"] != "in-progress" {
		t.Fatalf("latest compares the column it is given: row=%v", row)
	}
	if len(b.Overridden) == 0 || b.Overridden[0].Rule != "latest (server edited_at is later)" {
		t.Errorf("the push result must say why B's value lost: %+v", b.Overridden)
	}
}

func TestLatestPushWithoutTimestampKeepsServer(t *testing.T) {
	h := newLatestHarness(t, `{ "strategy": "latest", "timestamp": "edited_at" }`)
	b, row := twoPhones(h,
		map[string]any{"status": "in-progress", "edited_at": "2026-10-12T09:00:00Z"},
		map[string]any{"status": "done"})
	if row["status"] != "in-progress" || len(b.Overridden) == 0 || b.Overridden[0].Rule != "latest (push carries no edited_at)" {
		t.Errorf("a push that does not carry the edit time cannot be later: %+v row=%v", b, row)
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

func TestServerAndClientNeedNoClock(t *testing.T) {
	// The same two phones with no timestamp at all: server keeps the first
	// sync, client takes the last. Detection came from the row version.
	h := newLatestHarness(t, `"server"`)
	_, row := twoPhones(h, map[string]any{"status": "in-progress"}, map[string]any{"status": "done"})
	if row["status"] != "in-progress" {
		t.Errorf("server keeps the first sync to land: %v", row)
	}

	h = newLatestHarness(t, `"client"`)
	_, row = twoPhones(h, map[string]any{"status": "in-progress"}, map[string]any{"status": "done"})
	if row["status"] != "done" {
		t.Errorf("client takes the last sync to land: %v", row)
	}
}

func TestColumnRulesApplyUnderEveryStrategy(t *testing.T) {
	// Whatever the strategy, a column's own rule decides it: phone B's
	// notes win under "client" even though its edit is the older one.
	for _, res := range []string{
		`{ "strategy": "server", "columns": { "notes": "client" } }`,
		`{ "strategy": "latest", "timestamp": "edited_at", "columns": { "notes": "client" } }`,
	} {
		h := newLatestHarness(t, res)
		_, row := twoPhones(h,
			map[string]any{"notes": "replaced pump", "edited_at": "2026-10-12T09:00:00Z"},
			map[string]any{"notes": "checked seals", "edited_at": "2026-10-11T09:00:00Z"})
		if row["notes"] != "checked seals" {
			t.Errorf("%s: notes = %q", res, row["notes"])
		}
	}
}

func TestLatestTimestampMustBeATimeOrNumber(t *testing.T) {
	dbc := testDB(t)
	cfg := testConfig(t, fmt.Sprintf(latestCfg, `{ "strategy": "latest", "timestamp": "status" }`))
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	_, err = cfg.ValidateCatalog(cat, cat.IndexStatement)
	if err == nil || !strings.Contains(err.Error(), `tables.work_orders.conflictResolution.timestamp: column "status" is text; the edit time must be a timestamp or a number`) {
		t.Errorf("a text column cannot carry the edit time: %v", err)
	}
}
