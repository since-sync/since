package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/scope"
)

// Push decides each row from the live database row and the row's entry in
// since_changes (design section 10). These tests write the entries
// themselves, on a database of their own with no feed running, so each
// state the feed can leave behind is set up exactly: a deleted entry, a
// purged one, and a live entry the feed has not caught up on.

const decideCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": {
    "work_orders": { "scopes": { "tenant_id": true, "site_id": true }, "conflictResolution": %s },
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"],
                   "conflictResolution": "client" },
    "training_records": { "scopeFk": { "employee_id": "employees" }, "conflictResolution": "client" }
  }
}`

// decideWorld is a database of its own, its pushers on both paths, and a
// superuser connection that plays the office and the feed.
type decideWorld struct {
	t       *testing.T
	ctx     context.Context
	su      *sql.DB
	reader  *Reader
	pushers map[string]*engine.Pusher
	pos     int64
}

func newDecideWorld(t *testing.T, dbc *config.Database, su *sql.DB, resolution string) *decideWorld {
	t.Helper()
	cfg := testConfig(t, fmt.Sprintf(decideCfg, resolution))
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	r := NewReader(cat, cfg)
	return &decideWorld{t: t, ctx: context.Background(), su: su, reader: r, pos: 1000, pushers: map[string]*engine.Pusher{
		"batched":    engine.NewPusher(cfg, cat.tables, r, r),
		"sequential": engine.NewPusher(cfg, cat.tables, sequentialOnly{r}, r),
	}}
}

func (w *decideWorld) exec(q string, args ...any) {
	w.t.Helper()
	if _, err := w.su.Exec(q, args...); err != nil {
		w.t.Fatalf("%s: %v", q, err)
	}
}

// entry writes the row's entry as the feed would: live or deleted, at the
// next position, under scope.
func (w *decideWorld) entry(table, key, scopeKey, version string, deleted bool) {
	w.t.Helper()
	w.pos++
	var v any
	if version != "" {
		v = version
	}
	w.exec(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, changed_at, deleted)
	        VALUES ($1, $2, $3, $4, 1, $5, $5, now(), $6)`, table, key, scopeKey, v, w.pos, deleted)
}

// stored returns the row as the database holds it, with its version, or
// false when there is none.
func (w *decideWorld) stored(table, key string) (map[string]any, string, bool) {
	w.t.Helper()
	rows, err := w.reader.Fetch(w.ctx, table, []string{key})
	if err != nil {
		w.t.Fatal(err)
	}
	if len(rows) == 0 {
		return nil, "", false
	}
	return rows[0].Values, rows[0].Version, true
}

func (w *decideWorld) push(path string, set scope.Set, c engine.PushChange) engine.Result {
	w.t.Helper()
	return mustPush(w.t, w.pushers[path], w.ctx, set, []engine.PushChange{c})[0]
}

// TestPushDecisionTable runs every row of the design's table under every
// strategy, on both push paths.
func TestPushDecisionTable(t *testing.T) {
	dbc, su := changesDatabase(t)
	site7, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	const scope7 = "site_id:7,tenant_id:42"
	strategies := []struct {
		name, resolution string
		// liveWins says whether a later device row replaces a live row;
		// officeWins whether an office edit later than the device's stays.
		liveWins, officeWins bool
	}{
		{"client", `"client"`, true, false},
		{"latest", `{ "strategy": "latest", "timestamp": "edited_at" }`, true, true},
		{"create-only", `"create-only"`, false, true},
	}
	n := int64(5000)
	for _, s := range strategies {
		w := newDecideWorld(t, dbc, su, s.resolution)
		for _, path := range []string{"batched", "sequential"} {
			t.Run(s.name+"/"+path, func(t *testing.T) {
				w.t = t
				next := func() string { n++; return uid(n) }
				device := func(key, status, version string) engine.PushChange {
					return engine.PushChange{Table: "work_orders", Key: map[string]any{"id": key}, Version: version,
						Values: map[string]any{"tenant_id": 42, "site_id": 7, "status": status, "notes": "", "edited_at": "2026-02-01T00:00:00Z"}}
				}
				office := func(key, status, at string) {
					w.exec(`INSERT INTO work_orders (id, tenant_id, site_id, status, notes, edited_at) VALUES ($1, 42, 7, $2, '', $3)`, key, status, at)
				}

				// A live row with its entry: the strategy decides against it.
				live := next()
				office(live, "open", "2026-01-01T00:00:00Z")
				_, v, _ := w.stored("work_orders", live)
				w.entry("work_orders", live, scope7, v, false)
				res := w.push(path, site7, device(live, "done", v))
				row, stored, _ := w.stored("work_orders", live)
				if s.liveWins {
					if res.Status != engine.Applied || row["status"] != "done" {
						t.Errorf("live row: %+v, row %v", res, row)
					}
				} else if res.Status != engine.Conflict || row["status"] != "open" {
					t.Errorf("live row: %+v, row %v", res, row)
				}
				if res.Version != stored {
					t.Errorf("live row: result version %s, stored row %s", res.Version, stored)
				}

				// A deleted row (deleted entry, row missing), with and
				// without version: gone, and nothing is written.
				for _, version := range []string{"", v} {
					key := next()
					w.entry("work_orders", key, scope7, v, true)
					if res := w.push(path, site7, device(key, "done", version)); res.Status != engine.Gone {
						t.Errorf("deleted row, version %q: %+v", version, res)
					}
					if _, _, ok := w.stored("work_orders", key); ok {
						t.Errorf("deleted row, version %q: brought back", version)
					}
				}

				// A purged row (no entry, row missing) with version: it
				// existed, so it is gone.
				key := next()
				if res := w.push(path, site7, device(key, "done", v)); res.Status != engine.Gone {
					t.Errorf("purged row with version: %+v", res)
				}
				if _, _, ok := w.stored("work_orders", key); ok {
					t.Error("purged row with version: brought back")
				}

				// No entry and no version: a new row, inserted after the
				// scope check, under every strategy. A device that never
				// sends version gets the same for a purged row (the
				// documented compatibility case).
				key = next()
				res = w.push(path, site7, device(key, "new", ""))
				row, stored, ok := w.stored("work_orders", key)
				if res.Status != engine.Applied || !ok || row["status"] != "new" || res.Version != stored {
					t.Errorf("new row: %+v, row %v", res, row)
				}
				site8, _ := scope.Parse([]string{"tenant_id:42", "site_id:8"})
				if res := w.push(path, site8, device(next(), "new", "")); res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
					t.Errorf("new row outside the token's scope: %+v", res)
				}

				// The feed has not recorded a hard delete yet: the entry is
				// still live, the row is missing. The entry proves the row
				// existed, so even without a version it is gone.
				key = next()
				w.entry("work_orders", key, scope7, v, false)
				if res := w.push(path, site7, device(key, "done", "")); res.Status != engine.Gone {
					t.Errorf("row deleted, feed behind: %+v", res)
				}
				if _, _, ok := w.stored("work_orders", key); ok {
					t.Error("row deleted, feed behind: brought back")
				}

				// A back-office edit the feed has not recorded: the entry
				// holds an older version. The strategy decides against the
				// live row, and the result carries the stored row's version.
				key = next()
				office(key, "open", "2026-01-01T00:00:00Z")
				_, old, _ := w.stored("work_orders", key)
				w.entry("work_orders", key, scope7, old, false)
				w.exec(`UPDATE work_orders SET status = 'office', edited_at = '2026-03-01T00:00:00Z' WHERE id = $1`, key)
				res = w.push(path, site7, device(key, "device", old))
				row, stored, _ = w.stored("work_orders", key)
				if s.officeWins {
					if res.Status != engine.Conflict || res.Current["status"] != "office" || row["status"] != "office" {
						t.Errorf("unrecorded office edit: %+v, row %v", res, row)
					}
				} else if res.Status != engine.Applied || row["status"] != "device" {
					t.Errorf("unrecorded office edit: %+v, row %v", res, row)
				}
				if res.Version != stored || res.Version == old {
					t.Errorf("unrecorded office edit: result version %s, stored row %s, entry %s", res.Version, stored, old)
				}
			})
		}
	}
}

// TestPushChildUnderUnrecordedParentMove: the office moves an employee to
// another site and the feed has not recorded it, so the employee's entry
// still says site 7. A child pushed under that employee is checked against
// the parent's live row, read in the push's transaction: site 8.
func TestPushChildUnderUnrecordedParentMove(t *testing.T) {
	dbc, su := changesDatabase(t)
	w := newDecideWorld(t, dbc, su, `"client"`)
	site7, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	site8, _ := scope.Parse([]string{"tenant_id:42", "site_id:8"})
	n := int64(6000)
	for _, path := range []string{"batched", "sequential"} {
		t.Run(path, func(t *testing.T) {
			w.t = t
			n++
			emp, child := uid(n), uid(n+500)
			w.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES ($1, 42, 7, 'Mover')`, emp)
			w.exec(`INSERT INTO training_records (id, employee_id, course, score) VALUES ($1, $2, 'Old', 50)`, child, emp)
			w.entry("employees", emp, "site_id:7,tenant_id:42", "", false)
			w.entry("training_records", child, "site_id:7,tenant_id:42", "", false)
			w.exec(`UPDATE employees SET site_id = 8 WHERE id = $1`, emp)

			for name, c := range map[string]engine.PushChange{
				"new child": {Table: "training_records", Key: map[string]any{"id": uid(n + 1000)},
					Values: map[string]any{"employee_id": emp, "course": "New", "score": 60}},
				"existing child": {Table: "training_records", Key: map[string]any{"id": child},
					Values: map[string]any{"employee_id": emp, "course": "Edited", "score": 60}},
			} {
				if res := w.push(path, site7, c); res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
					t.Errorf("%s under the old scope: %+v", name, res)
				}
			}
			if row, _, _ := w.stored("training_records", child); row["course"] != "Old" {
				t.Errorf("existing child written under the old scope: %v", row)
			}
			if _, _, ok := w.stored("training_records", uid(n+1000)); ok {
				t.Error("new child inserted under the old scope")
			}
			// Under the parent's live scope the same push lands.
			res := w.push(path, site8, engine.PushChange{Table: "training_records", Key: map[string]any{"id": uid(n + 1000)},
				Values: map[string]any{"employee_id": emp, "course": "New", "score": 60}})
			if res.Status != engine.Applied {
				t.Errorf("new child under the live scope: %+v", res)
			}
		})
	}
}

// waitEntry waits until the feed has written the row's entry in the given
// state: deleted, or live under scopeKey.
func (e *e2e) waitEntry(table, key, scopeKey string, deleted bool) {
	e.t.Helper()
	for i := 0; i < 400; i++ {
		var n int
		if deleted {
			e.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = $1 AND doc_id = $2 AND deleted
			               AND NOT EXISTS (SELECT 1 FROM since.since_changes WHERE source_table = $1 AND doc_id = $2 AND NOT deleted)`, table, key).Scan(&n)
		} else {
			e.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = $1 AND doc_id = $2 AND scope = $3 AND NOT deleted`, table, key, scopeKey).Scan(&n)
		}
		if n > 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	e.t.Fatalf("the feed did not record %s %s (deleted %v, scope %q) in time", table, key, deleted, scopeKey)
}

// TestE2EPushRetriedCreateAfterHardDelete: a device creates a row and loses
// the response, the office hard-deletes the row, and the device retries
// its create. Once the feed has recorded the delete the retry is gone;
// with the version from the first result it stays gone after the entry is
// purged. A device that never sends version brings a purged row back (the
// documented compatibility case).
func TestE2EPushRetriedCreateAfterHardDelete(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	key := uid(7100)
	push := func(body map[string]any) (int, map[string]any) {
		t.Helper()
		return e.do("POST", "/sync/push", tok, body)
	}
	create := func(version string) map[string]any {
		t.Helper()
		c := map[string]any{"table": "employees", "key": map[string]any{"id": key},
			"values": map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "Retry"}}
		if version != "" {
			c["version"] = version
		}
		// The cursor is accepted and ignored.
		code, body := push(map[string]any{"cursor": "v1.whatever", "changes": []any{c}})
		if code != 200 {
			t.Fatalf("push: %d %v", code, body)
		}
		r := body["results"].([]any)[0].(map[string]any)
		if _, ok := r["missed"]; ok {
			t.Errorf("result carries a missed list: %v", r)
		}
		return r
	}
	count := func() int {
		var n int
		e.su.QueryRow(`SELECT count(*) FROM employees WHERE id = $1`, key).Scan(&n)
		return n
	}

	first := create("")
	if first["status"] != "applied" || first["version"] == nil {
		t.Fatalf("create = %v", first)
	}
	version := first["version"].(string)
	rows, _ := e.reader.Fetch(context.Background(), "employees", []string{key})
	if len(rows) != 1 || rows[0].Version != version {
		t.Fatalf("result version %s, stored row %v", version, rows)
	}
	// The response was lost; the retry finds the row it made.
	if again := create(""); again["status"] != "applied" || again["version"] != version {
		t.Errorf("retry of a create that landed = %v", again)
	}

	e.su.Exec(`DELETE FROM employees WHERE id = $1`, key)
	e.waitEntry("employees", key, "", true)
	if r := create(""); r["status"] != "gone" {
		t.Errorf("retry after the delete was recorded = %v", r)
	}
	if count() != 0 {
		t.Fatal("the deleted row was brought back")
	}

	// Housekeeping purges the deleted entry. The version still proves the
	// row existed.
	e.su.Exec(`DELETE FROM since.since_changes WHERE source_table = 'employees' AND doc_id = $1`, key)
	if r := create(version); r["status"] != "gone" {
		t.Errorf("retry with version after the purge = %v", r)
	}
	if count() != 0 {
		t.Fatal("the purged row was brought back despite its version")
	}
	// Without version nothing says the row existed: it is inserted again.
	if r := create(""); r["status"] != "applied" {
		t.Errorf("retry without version after the purge = %v", r)
	}
	if count() != 1 {
		t.Error("a device without version could not create the row")
	}

	// base and prev are refused with a hint naming version.
	for _, field := range []string{"base", "prev"} {
		code, body := push(map[string]any{"changes": []any{map[string]any{"table": "employees", "key": map[string]any{"id": key},
			"values": map[string]any{"first_name": "x"}, field: "h:0"}}})
		if detail, _ := body["detail"].(string); code != 400 || !strings.Contains(detail, `"version"`) {
			t.Errorf("%s: %d %v", field, code, body)
		}
	}
}

// shareHook runs after every share-locked read of a push, while the push
// still holds the locks, and commit just before the push commits.
type shareHook struct {
	*Reader
	after, commit func()
}

func (h shareHook) BeginBatch(ctx context.Context) (connector.Batch, error) {
	b, err := h.Reader.BeginBatch(ctx)
	if err != nil {
		return nil, err
	}
	return hookBatch{Batch: b, after: h.after, commit: h.commit}, nil
}

type hookBatch struct {
	connector.Batch
	after, commit func()
}

func (b hookBatch) Commit(ctx context.Context) error {
	b.commit()
	return b.Batch.Commit(ctx)
}

func (b hookBatch) Share(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	got, err := b.Batch.Share(ctx, table, keys)
	if err == nil {
		b.after()
	}
	return got, err
}

// TestE2EPushHoldsParentAgainstConcurrentMove: while a push holds the
// share lock on a child's parent, the office moves the parent to another
// site in another connection. The move waits for the push, the push
// decides against the parent as it stood (in the token's scope), and the
// feed then moves the child with its parent: no row lands under the wrong
// scope.
func TestE2EPushHoldsParentAgainstConcurrentMove(t *testing.T) {
	e := newE2E(t)
	ctx := context.Background()
	emp, child := uid(7200), uid(7201)
	if _, err := e.su.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES ($1, 42, 7, 'Parent')`, emp); err != nil {
		t.Fatal(err)
	}
	e.waitEntry("employees", emp, "site_id:7,tenant_id:42", false)

	moveSQL := `UPDATE employees SET site_id = 8 WHERE id = '` + emp + `'`
	// The move reports whether the push had reached its commit when the
	// move's own statement returned.
	type outcome struct {
		err          error
		afterThePush bool
	}
	moved := make(chan outcome, 1)
	var committing atomic.Bool
	started := false
	hook := shareHook{Reader: e.reader, commit: func() { committing.Store(true) }, after: func() {
		if started {
			return
		}
		started = true
		go func() {
			_, err := e.su.Exec(moveSQL)
			moved <- outcome{err, committing.Load()}
		}()
		// The move must be waiting on the push's lock before the push
		// goes on.
		for i := 0; i < 200; i++ {
			var waiting bool
			e.su.QueryRow(`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database()
			               AND query = $1 AND wait_event_type = 'Lock')`, moveSQL).Scan(&waiting)
			if waiting {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Error("the move did not wait for the push's share lock")
	}}
	p := engine.NewPusher(e.cfg, e.cat.tables, hook, e.reader)
	site7, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	res := mustPush(t, p, ctx, site7, []engine.PushChange{{Table: "training_records", Key: map[string]any{"id": child},
		Values: map[string]any{"employee_id": emp, "course": "Under the old site", "score": 70}}})[0]
	if res.Status != engine.Applied {
		t.Fatalf("child push = %+v", res)
	}
	if !started {
		t.Fatal("the push read no parent under a share lock")
	}
	m := <-moved
	if m.err != nil {
		t.Fatal(m.err)
	}
	if !m.afterThePush {
		t.Error("the move finished before the push committed")
	}
	// The feed moves the child with its parent.
	e.waitEntry("training_records", child, "site_id:8,tenant_id:42", false)
	var old int
	e.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'training_records' AND doc_id = $1
	               AND scope = 'site_id:7,tenant_id:42' AND NOT deleted`, child).Scan(&old)
	if old != 0 {
		t.Error("the child kept a live entry under the parent's old scope")
	}
}
