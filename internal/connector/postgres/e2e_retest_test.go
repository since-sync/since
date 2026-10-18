package postgres

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
)

// A parent and its child written in one transaction: the child is stamped
// from the parent the stream carried, not from a lookup that may not see
// the parent yet.
func TestMapChildOfParentInSameTransaction(t *testing.T) {
	h := newMapHarness(t)
	// The source knows no parent 7: a live lookup would miss it.
	entries, _, _ := h.tx(
		&pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple("7", "42", "9", "Ana", "\x00NULL", "\x00NULL")},
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple("c1", "7", "MSHA")},
	)
	var child bool
	for _, e := range entries {
		if e.Table == "training_records" && e.Key == "c1" && strings.Join(e.Scopes, ",") == "site_id:9,tenant_id:42" {
			child = true
		}
	}
	if !child {
		t.Errorf("child not journaled under its parent's scope: %+v", entries)
	}
	// A later transaction still knows the parent from the stream, and its
	// move is what a child created after it is stamped with.
	entries, _, _ = h.tx(
		&pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: 'O', OldTuple: tuple("7", "42", "9", "Ana", "\x00NULL", "\x00NULL"),
			NewTuple: tuple("7", "42", "10", "Ana", "\x00NULL", "\x00NULL")},
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple("c2", "7", "MSHA")},
	)
	child = false
	for _, e := range entries {
		if e.Key == "c2" && strings.Join(e.Scopes, ",") == "site_id:10,tenant_id:42" {
			child = true
		}
	}
	if !child {
		t.Errorf("child after a move: %+v", entries)
	}
}

// retestSchema: teams own projects, tasks reach scope through projects,
// comments reference tasks with a team of their own; statuses are an unscoped
// lookup with an integer key; an orders table carries a protected column,
// a guarded trigger, a numeric that can hold NaN, a date, and an integer
// foreign key.
func retestSchema(t *testing.T) *e2e {
	t.Helper()
	su := superDB(t, testDB(t))
	for _, q := range []string{
		`DROP TABLE IF EXISTS public.rt_comments, public.rt_tasks, public.rt_projects, public.rt_statuses CASCADE`,
		`CREATE TABLE public.rt_statuses (id serial PRIMARY KEY, name text NOT NULL)`,
		`CREATE TABLE public.rt_projects (id uuid PRIMARY KEY, team_id uuid NOT NULL, name text, budget numeric,
		   approved_by text, due date, status_id int REFERENCES public.rt_statuses (id))`,
		`CREATE TABLE public.rt_tasks (id uuid PRIMARY KEY, project_id uuid NOT NULL REFERENCES public.rt_projects (id) ON DELETE CASCADE, title text)`,
		`CREATE TABLE public.rt_comments (id uuid PRIMARY KEY, team_id uuid NOT NULL, task_id uuid NOT NULL REFERENCES public.rt_tasks (id), body text)`,
		`CREATE INDEX ON public.rt_projects (team_id)`, `CREATE INDEX ON public.rt_tasks (project_id)`,
		`CREATE INDEX ON public.rt_comments (team_id)`, `CREATE INDEX ON public.rt_comments (task_id)`, `CREATE INDEX ON public.rt_projects (status_id)`,
		`ALTER TABLE public.rt_statuses REPLICA IDENTITY FULL`, `ALTER TABLE public.rt_projects REPLICA IDENTITY FULL`,
		`ALTER TABLE public.rt_tasks REPLICA IDENTITY FULL`, `ALTER TABLE public.rt_comments REPLICA IDENTITY FULL`,
		`GRANT SELECT ON public.rt_statuses TO since_rw`,
		`GRANT SELECT, INSERT, UPDATE ON public.rt_tasks, public.rt_comments TO since_rw`,
		`GRANT SELECT, INSERT ON public.rt_projects TO since_rw`,
		`GRANT UPDATE (name, budget, due, status_id) ON public.rt_projects TO since_rw`,
		`CREATE OR REPLACE FUNCTION public.rt_guard() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN
		   IF NEW.title = 'locked' THEN RAISE EXCEPTION 'asset under lockout, tag TAG-SECRET-55' USING ERRCODE = '55000'; END IF;
		   RETURN NEW;
		 END $$`,
		`CREATE TRIGGER rt_guard BEFORE INSERT OR UPDATE ON public.rt_tasks FOR EACH ROW EXECUTE FUNCTION public.rt_guard()`,
		`INSERT INTO public.rt_statuses (name) VALUES ('open'), ('closed')`,
		`INSERT INTO public.rt_projects VALUES (u(700), u(1), 'red project', 10, NULL, '2026-10-24', 1), (u(710), u(2), 'blue project', 'NaN', NULL, NULL, 1)`,
		`INSERT INTO public.rt_tasks VALUES (u(701), u(700), 'red task'), (u(711), u(710), 'blue task')`,
		inPublication("public.rt_statuses", "public.rt_projects", "public.rt_tasks", "public.rt_comments"),
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	t.Cleanup(func() {
		su.Exec(`DROP TABLE IF EXISTS public.rt_comments, public.rt_tasks, public.rt_projects, public.rt_statuses CASCADE`)
		su.Exec(`DROP FUNCTION IF EXISTS public.rt_guard()`)
	})
	return newE2EWith(t, `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": {
    "rt_statuses": { "scopes": false },
    "rt_projects": { "scopes": { "team_id": true } },
    "rt_tasks": { "scopeFk": { "project_id": "rt_projects" } },
    "rt_comments": { "scopes": { "team_id": true } }
  }
}`)
}

func pushOne(e *e2e, tok string, change map[string]any) (int, map[string]any) {
	e.t.Helper()
	code, body := e.do("POST", "/sync/push", tok, map[string]any{"cursor": "", "changes": []any{change}})
	if code != 200 {
		return code, body
	}
	return code, body["results"].([]any)[0].(map[string]any)
}

func TestE2ERetestFindings(t *testing.T) {
	e := retestSchema(t)
	red := e.token("team_id:" + uid(1))
	blue := e.token("team_id:" + uid(2))

	t.Run("unscoped table reaches every token, NaN encodes", func(t *testing.T) {
		for _, tok := range []string{red, blue} {
			got, seen := map[string]int{}, map[string]bool{}
			for c := ""; ; {
				code, body := e.do("GET", "/sync/pull?cursor="+c, tok, nil)
				if code != 200 {
					t.Fatalf("pull: %d %v", code, body)
				}
				for _, ch := range body["changes"].([]any) {
					m := ch.(map[string]any)
					if id := m["table"].(string) + fmt.Sprint(m["key"]); !seen[id] {
						seen[id] = true
						got[m["table"].(string)]++
					}
				}
				c = body["cursor"].(string)
				if body["more"] != true {
					break
				}
			}
			if got["rt_statuses"] != 2 || got["rt_projects"] == 0 {
				t.Errorf("bootstrap tables = %v", got)
			}
		}
	})

	t.Run("a reference outside the scope is the app's data", func(t *testing.T) {
		// The comment is red, so red may write it. That it points at a blue
		// task is the app's data, which Since transports as it is.
		_, res := pushOne(e, red, map[string]any{"table": "rt_comments", "key": map[string]any{"id": uid(720)},
			"values": map[string]any{"id": uid(720), "team_id": uid(1), "task_id": uid(711), "body": "cross-team"}})
		if res["status"] != "applied" {
			t.Errorf("cross-team reference: %v", res)
		}
		_, res = pushOne(e, red, map[string]any{"table": "rt_comments", "key": map[string]any{"id": uid(721)},
			"values": map[string]any{"id": uid(721), "team_id": uid(1), "task_id": uid(701), "body": "fine"}})
		if res["status"] != "applied" {
			t.Errorf("own-team comment: %v", res)
		}
	})

	t.Run("bad integer foreign key is that change's rejection", func(t *testing.T) {
		for _, v := range []any{2.5, 10000000000} {
			code, res := pushOne(e, red, map[string]any{"table": "rt_projects", "key": map[string]any{"id": uid(730)},
				"values": map[string]any{"id": uid(730), "team_id": uid(1), "status_id": v}})
			if code != 200 || res["status"] != "rejected" {
				t.Errorf("status_id %v: %d %v", v, code, res)
			}
		}
	})

	t.Run("trigger error in a transient class is the change's, and stays out of logs", func(t *testing.T) {
		code, res := pushOne(e, red, map[string]any{"table": "rt_tasks", "key": map[string]any{"id": uid(701)},
			"values": map[string]any{"title": "locked"}})
		if code != 200 || res["status"] != "rejected" || !strings.Contains(fmt.Sprint(res["detail"]), "lockout") {
			t.Errorf("trigger 55000: %d %v", code, res)
		}
		if strings.Contains(e.logs.String(), "TAG-SECRET") {
			t.Errorf("trigger message reached the log: %s", e.logs.String())
		}
	})

	t.Run("a date takes a date only", func(t *testing.T) {
		_, res := pushOne(e, red, map[string]any{"table": "rt_projects", "key": map[string]any{"id": uid(700)},
			"values": map[string]any{"due": "2026-10-23T14:00:00Z"}})
		if res["status"] != "rejected" || !strings.Contains(fmt.Sprint(res["detail"]), "YYYY-MM-DD") {
			t.Errorf("timestamp into date: %v", res)
		}
	})

	t.Run("a whole row that would change a protected column is refused", func(t *testing.T) {
		su := superDB(t, testDB(t))
		h0, _ := e.store.Head(context.Background())
		su.Exec(`UPDATE public.rt_projects SET approved_by = 'boss' WHERE id = u(700)`)
		e.waitHead(h0, 1)
		_, res := pushOne(e, red, map[string]any{"table": "rt_projects", "key": map[string]any{"id": uid(700)},
			"values": map[string]any{"id": uid(700), "team_id": uid(1), "name": "renamed", "approved_by": nil, "budget": 10, "due": "2026-10-24", "status_id": 1}})
		// The device's copy predates the approval. Since judges nothing:
		// the row would write approved_by, which the role may not update.
		if res["status"] != "rejected" || res["reason"] != "read-only" {
			t.Errorf("whole row with stale approved_by: %v", res)
		}
	})

	t.Run("too many changes is a request error", func(t *testing.T) {
		changes := make([]any, 501)
		for i := range changes {
			changes[i] = map[string]any{"table": "rt_tasks", "key": map[string]any{"id": uid(int64(800 + i))}, "values": map[string]any{"title": "x"}}
		}
		if code, body := e.do("POST", "/sync/push", red, map[string]any{"cursor": "", "changes": changes}); code != 413 || body["error"] != "too-many" {
			t.Errorf("501 changes: %d %v", code, body)
		}
	})

	t.Run("a cursor follows its scope", func(t *testing.T) {
		cursor := e.steady(red)
		if code, body := e.do("GET", "/sync/pull?cursor="+cursor, blue, nil); code != 409 || body["error"] != "cursor-too-old" {
			t.Errorf("red cursor, blue token: %d %v", code, body)
		}
		if code, body := e.do("GET", "/sync/check?cursor="+cursor, blue, nil); code != 409 {
			t.Errorf("check: %d %v", code, body)
		}
	})

	t.Run("lowercase bearer", func(t *testing.T) {
		code, _ := e.doWith("GET", "/sync/check?cursor=", "", nil, map[string]string{"Authorization": "bearer " + red})
		if code != 200 {
			t.Errorf("lowercase bearer: %d", code)
		}
	})
}

// version returns the version of one row as a bootstrap delivers it.
func (e *e2e) version(tok, table, key string) string {
	e.t.Helper()
	for c := ""; ; {
		_, body := e.do("GET", "/sync/pull?cursor="+c, tok, nil)
		for _, ch := range body["changes"].([]any) {
			m := ch.(map[string]any)
			if m["table"] == table && fmt.Sprint(m["key"].(map[string]any)["id"]) == key {
				return m["version"].(string)
			}
		}
		c = body["cursor"].(string)
		if body["more"] != true {
			break
		}
	}
	e.t.Fatalf("%s %s not delivered", table, key)
	return ""
}
