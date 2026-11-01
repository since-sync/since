package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/engine"
)

// An office transaction holds a row a device pushes to. The push does not
// wait for it for ever: it is answered 503 with Retry-After and a detail
// that says why, within the limit it was given, and it is counted in
// since_push_contended_total, not as an unavailable source. A pull and a
// check made while the push waits are not held up, and the push goes
// through once the office lets go.
func TestPushHeldByOfficeTransaction(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limits string
		within time.Duration
	}{
		// The lock wait is the limit that applies.
		{"lock timeout", `"lockTimeoutSeconds": 1, "transactionSeconds": 30`, 1 * time.Second},
		// The transaction's time runs out while it waits for the lock.
		{"statement timeout", `"lockTimeoutSeconds": 30, "transactionSeconds": 1`, 1 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := strings.Replace(pushCfg, `"mode": "pull-push",`, `"mode": "pull-push", "push": { `+tc.limits+` },`, 1)
			e := newE2EWith(t, src)
			tok := e.token("tenant_id:42", "site_id:7")
			cursor := e.steady(tok)

			rows, _ := e.reader.Fetch(context.Background(), "employees", []string{uid(1)})
			origTitle := rows[0].Values["title"]
			defer e.reader.db.Exec(`UPDATE employees SET title = $1 WHERE id = u(1)`, origTitle)

			office, err := e.reader.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer office.Rollback()
			if _, err := office.Exec(`UPDATE employees SET notes = 'office is editing' WHERE id = u(1)`); err != nil {
				t.Fatal(err)
			}

			type answer struct {
				code    int
				retry   string
				body    map[string]any
				elapsed time.Duration
			}
			pushed := make(chan answer, 1)
			go func() {
				start := time.Now()
				var buf bytes.Buffer
				json.NewEncoder(&buf).Encode(map[string]any{"changes": []any{map[string]any{
					"table": "employees", "key": map[string]any{"id": uid(1)}, "values": map[string]any{"title": "Held"}}}})
				req, _ := http.NewRequest("POST", e.srv.URL+"/sync/push", &buf)
				req.Header.Set("Authorization", "Bearer "+tok)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Error(err)
					pushed <- answer{}
					return
				}
				defer resp.Body.Close()
				a := answer{code: resp.StatusCode, retry: resp.Header.Get("Retry-After"), elapsed: time.Since(start)}
				json.NewDecoder(resp.Body).Decode(&a.body)
				pushed <- a
			}()

			// While the push waits, pull and check answer at once.
			time.Sleep(300 * time.Millisecond)
			for _, path := range []string{"/sync/pull?cursor=" + cursor, "/sync/check?cursor=" + cursor} {
				start := time.Now()
				code, _ := e.do("GET", path, tok, nil)
				if d := time.Since(start); code != 200 || d > 500*time.Millisecond {
					t.Errorf("%s during the held push: %d in %v", path, code, d)
				}
			}

			a := <-pushed
			if a.code != 503 || a.body["detail"] != "locked" || a.retry == "" {
				t.Fatalf("held push = %d retry %q %v", a.code, a.retry, a.body)
			}
			if a.elapsed < tc.within-200*time.Millisecond || a.elapsed > tc.within+2*time.Second {
				t.Errorf("held push answered after %v, want about %v", a.elapsed, tc.within)
			}
			if n := e.obs.Metrics().Value("since_push_contended_total", "reason", "locked"); n != 1 {
				t.Errorf("since_push_contended_total{reason=locked} = %v, want 1", n)
			}
			if n := e.obs.Metrics().Value("since_critical_events_total", "kind", "source-unavailable"); n != 0 {
				t.Errorf("a held push raised source-unavailable (%v)", n)
			}

			// The office lets go: the same push now goes through, on the
			// connection the failed one gave back.
			office.Rollback()
			code, body := e.do("POST", "/sync/push", tok, map[string]any{"changes": []any{map[string]any{
				"table": "employees", "key": map[string]any{"id": uid(1)}, "values": map[string]any{"title": "Held"}}}})
			if code != 200 || body["results"].([]any)[0].(map[string]any)["status"] != "applied" {
				t.Errorf("push after the office let go = %d %v", code, body)
			}
			if _, ok := body["cursor"]; ok {
				t.Errorf("push response carries a top-level cursor: %v", body)
			}
		})
	}
}

// The push transaction carries its limits.
func TestPushBeginSQL(t *testing.T) {
	if got, want := pushBeginSQL(5*time.Second, 30*time.Second, 16), "BEGIN; SET LOCAL lock_timeout = 5000; SET LOCAL statement_timeout = 30000"; got != want {
		t.Errorf("16: %q", got)
	}
	if got, want := pushBeginSQL(2*time.Second, 9*time.Second, 17), "BEGIN; SET LOCAL lock_timeout = 2000; SET LOCAL statement_timeout = 9000; SET LOCAL transaction_timeout = 9000"; got != want {
		t.Errorf("17: %q", got)
	}
}

// The connection a lock timeout used goes back to the pool: the failed
// statement was an ordinary ERROR, not a broken connection.
func TestPushLockTimeoutKeepsConnection(t *testing.T) {
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, `"mode": "pull-push", "push": { "lockTimeoutSeconds": 1 },`, 1)
	h := newHarnessWith(t, src)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title, notes) VALUES (u(207), 42, 7, 'L', 'Tech', '') ON CONFLICT (id) DO NOTHING`)
	defer h.exec(`DELETE FROM employees WHERE id = u(207)`)
	office, err := h.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer office.Rollback()
	if _, err := office.Exec(`UPDATE employees SET notes = 'x' WHERE id = u(207)`); err != nil {
		t.Fatal(err)
	}
	_, err = h.pusher.Push(h.ctx, h.site7, []engine.PushChange{{Table: "employees", Key: map[string]any{"id": uid(207)}, Values: map[string]any{"title": "L"}}})
	var ce *engine.ContentionError
	if !errors.As(err, &ce) || ce.Detail != "locked" {
		t.Fatalf("err = %v", err)
	}
	if len(h.reader.cat.push) < 1 {
		t.Error("the connection was dropped instead of returned to the pool")
	}
}

// A push the database picks as the loser of a deadlock is run again as a
// fresh transaction and goes through, each change written once. The office
// holds one row and then asks for the other that the push has locked.
func TestPushDeadlockRetriesAndApplies(t *testing.T) {
	h := newHarness(t)
	for _, n := range []int{208, 209} {
		h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title, notes) VALUES (u($1), 42, 7, 'D', 'Tech', '') ON CONFLICT (id) DO UPDATE SET title = 'Tech', notes = ''`, n)
	}
	defer h.exec(`DELETE FROM employees WHERE id IN (u(208), u(209))`)

	office, err := h.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer office.Rollback()
	if _, err := office.Exec(`UPDATE employees SET notes = 'office' WHERE id = u(209)`); err != nil {
		t.Fatal(err)
	}
	officeDone := make(chan error, 1)
	go func() {
		// The push has locked 208 and waits for 209 by now.
		time.Sleep(300 * time.Millisecond)
		_, err := office.Exec(`UPDATE employees SET notes = 'office too' WHERE id = u(208)`)
		if err == nil {
			err = office.Commit()
		}
		officeDone <- err
	}()
	var changes []engine.PushChange
	for _, n := range []int64{208, 209} {
		changes = append(changes, engine.PushChange{Table: "employees", Key: map[string]any{"id": uid(n)}, Values: map[string]any{"title": "Lead"}})
	}
	retries := 0
	h.pusher.RetryDelay = func() time.Duration { retries++; return 10 * time.Millisecond }
	start := time.Now()
	results, err := h.pusher.Push(h.ctx, h.site7, changes)
	if err != nil {
		t.Fatalf("push: %v (after %v)", err, time.Since(start))
	}
	if err := <-officeDone; err != nil {
		t.Fatalf("office: %v", err)
	}
	if retries != 1 {
		t.Errorf("the push was retried %d times, want 1 (the deadlock did not happen, or was not retried)", retries)
	}
	for i, r := range results {
		if r.Status != engine.Applied || strings.Join(r.Applied, ",") != "title" {
			t.Errorf("result %d = %+v", i, r)
		}
	}
	for _, n := range []int64{208, 209} {
		if vals, _ := h.row("employees", uid(n)); vals["title"] != "Lead" {
			t.Errorf("row %d = %v", n, vals)
		}
	}
}
