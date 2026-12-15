package acceptance

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// kinds are the database kinds the suite can run on, with the variable that
// says one is available.
var kinds = []struct {
	name string
	env  string
	make func(*testing.T) fixture
}{
	{"postgres", "SINCE_TEST_PG", newPG},
	{"mongodb", mongotest.Env, newMongo},
	{"sqlserver", "SINCE_TEST_MSSQL", newMSSQL},
}

// env is one scenario's world: a database, the real server over it, and the
// devices that talk to it.
type env struct {
	t      *testing.T
	f      fixture
	srv    *server
	opts   cfgOpts
	keyCol string
	base   time.Time
	// priorities says whether the lookup table is in the configuration now.
	priorities bool
}

func newEnv(t *testing.T, mk func(*testing.T) fixture, o cfgOpts) *env {
	t.Helper()
	f := mk(t)
	e := &env{t: t, f: f, opts: o, keyCol: "id", priorities: !o.NoPriorities}
	if f.Kind() == "mongodb" {
		e.keyCol = "_id"
	}
	e.srv = newServer(t, f, o)
	// Database times are in the past and ordered from here.
	e.base = time.Now().Add(-6 * time.Hour).Truncate(time.Second)
	return e
}

// at is a time offset from the scenario's base.
func (e *env) at(d time.Duration) time.Time { return e.base.Add(d) }

func (e *env) start() { e.t.Helper(); e.srv.Start() }

func (e *env) tables() []string {
	if e.priorities {
		return []string{"sites", "tasks", "priorities"}
	}
	return []string{"sites", "tasks"}
}

// expected is what the database holds for a tenant's scope: its sites, the
// tasks of those sites, and the lookup table whole.
func (e *env) expected(table, tenant string) []rec {
	e.t.Helper()
	sites := map[string]bool{}
	var out []rec
	for _, s := range e.f.Rows(e.t, "sites") {
		if s["tenant_id"] == tenant {
			sites[s["id"]] = true
		}
	}
	for _, r := range e.f.Rows(e.t, table) {
		switch table {
		case "sites":
			if r["tenant_id"] != tenant {
				continue
			}
		case "tasks":
			if !sites[r["site_id"]] {
				continue
			}
		}
		out = append(out, r)
	}
	return out
}

// seed makes the same small data on every kind: two sites of alpha, one of
// beta, tasks under each, and three priorities. It returns the ids.
type seeded struct {
	a1, a2, b1 string   // sites
	ta         []string // tasks of a1
	tb         []string // tasks of b1
	t2         []string // tasks of a2
}

func (e *env) seed() seeded {
	e.t.Helper()
	s := seeded{a1: e.f.NewID(), a2: e.f.NewID(), b1: e.f.NewID()}
	e.f.AddSite(e.t, s.a1, tenantA, "Alpha one", e.at(0))
	e.f.AddSite(e.t, s.a2, tenantA, "Alpha two", e.at(0))
	e.f.AddSite(e.t, s.b1, tenantB, "Beta one", e.at(0))
	add := func(site string, n int, prefix string) []string {
		var ids []string
		var rows []rec
		for i := 0; i < n; i++ {
			id := e.f.NewID()
			ids = append(ids, id)
			rows = append(rows, rec{"id": id, "site_id": site, "title": fmt.Sprintf("%s %d", prefix, i), "done": "false", "updated_at": stamp(e.at(time.Minute))})
		}
		e.f.AddTasks(e.t, rows)
		return ids
	}
	s.ta = add(s.a1, 3, "alpha task")
	s.t2 = add(s.a2, 2, "alpha two task")
	s.tb = add(s.b1, 2, "beta task")
	for i, l := range []string{"low", "normal", "high"} {
		e.f.AddPriority(e.t, i+1, l)
	}
	return s
}

// taskValues is a task as a device sends it.
func (e *env) taskValues(id, site, title string, done bool, at time.Time) map[string]any {
	return map[string]any{e.keyCol: id, "site_id": site, "title": title, "done": done, "updated_at": at.UTC().Format(time.RFC3339Nano)}
}

func (e *env) siteValues(id, tenant, name string, at time.Time) map[string]any {
	return map[string]any{e.keyCol: id, "tenant_id": tenant, "name": name, "updated_at": at.UTC().Format(time.RFC3339Nano)}
}

func (d *device) saveTask(id, site, title string, done bool, at time.Time) {
	d.host.edit("tasks", id, d.e.keyCol, d.e.taskValues(id, site, title, done, at))
}

func (d *device) saveSite(id, name string, at time.Time) {
	d.host.edit("sites", id, d.e.keyCol, d.e.siteValues(id, d.tenant, name, at))
}

// dbTask is a task row of the database by id.
func (e *env) dbTask(id string) (rec, bool) {
	for _, r := range e.f.Rows(e.t, "tasks") {
		if r["id"] == id {
			return r, true
		}
	}
	return nil, false
}

// kindsToRun lists the kinds whose variable is set, and says why the others
// are skipped.
func kindsToRun(t *testing.T) {
	for _, k := range kinds {
		if os.Getenv(k.env) == "" {
			t.Logf("%s: %s is not set, so the %s acceptance suite is skipped", k.name, k.env, k.name)
		}
	}
}

func hasPrefixAny(s string, p ...string) bool {
	for _, x := range p {
		if strings.HasPrefix(s, x) {
			return true
		}
	}
	return false
}
