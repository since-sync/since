package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	mathrand "math/rand"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/scope"
)

// Pull served from since_changes, against a feed writing it: pages that
// apply on a device enforcing foreign keys, the cases the design names,
// the query plan, and the page cost.

// crewSchema adds two tables with declared foreign keys to the fixture:
// crews, and crew members that point at a crew (SET NULL when the crew
// goes) and at an employee who may work at another site.
var crewSchema = []string{
	`CREATE TABLE public.crews (id uuid PRIMARY KEY, tenant_id int NOT NULL, site_id int NOT NULL, name text)`,
	`CREATE TABLE public.crew_members (id uuid PRIMARY KEY, tenant_id int NOT NULL, site_id int NOT NULL,
	   crew_id uuid REFERENCES public.crews (id) ON DELETE SET NULL,
	   employee_id uuid REFERENCES public.employees (id) ON DELETE CASCADE, note text)`,
	`CREATE INDEX ON public.crews (tenant_id, site_id)`,
	`CREATE INDEX ON public.crew_members (tenant_id, site_id)`,
	`CREATE INDEX ON public.crew_members (crew_id)`,
	`CREATE INDEX ON public.crew_members (employee_id)`,
	`CREATE INDEX ON public.training_records (employee_id)`,
	`GRANT SELECT, INSERT, UPDATE, DELETE ON public.crews, public.crew_members TO since_rw`,
	inPublication("public.crews", "public.crew_members"),
}

const crewCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"] },
    "training_records": { "scopeFk": { "employee_id": "employees" } },
    "shift_types": { "scopes": { "tenant_id": true }, "writable": false },
    "crews": { "scopes": { "tenant_id": true, "site_id": true } },
    "crew_members": { "scopes": { "tenant_id": true, "site_id": true } }
  }
}`

func newCrewE2E(t *testing.T) *e2e {
	t.Helper()
	dbc, su := changesDatabase(t)
	for _, q := range crewSchema {
		if _, err := su.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	return newE2EOn(t, dbc, su, crewCfg)
}

// settle waits until since_changes holds every change committed before
// the call: a marker row outside the test's scope gets an entry at or
// below applied_through.
func (e *e2e) settle() {
	e.t.Helper()
	e.settleWithin(settleWithin)
}

// settleWithin is how long settle waits. Under the churn of
// TestPullPagesApplyUnderForeignKeys on a loaded two-core machine the
// feed took up to 12.9 s to apply the backlog (measured over twelve runs
// with two busy loops beside the test: 1.2 s to 12.9 s, median 6.5 s), so
// the old 12 s was too short; 30 s leaves room over the worst case seen.
const settleWithin = 30 * time.Second

// settleWithin is settle waiting at most d.
func (e *e2e) settleWithin(d time.Duration) {
	e.t.Helper()
	id := mathrand.Int63n(1<<40) + 1<<41
	if _, err := e.su.Exec(`INSERT INTO shift_types VALUES (u($1), 43, 'marker')`, id); err != nil {
		e.t.Fatal(err)
	}
	start := time.Now()
	for time.Since(start) < d {
		var ok bool
		e.su.QueryRow(`SELECT EXISTS (SELECT 1 FROM since.since_changes WHERE source_table = 'shift_types' AND doc_id = $1
			AND position <= (SELECT (data->>'n')::bigint FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'applied_through'))`, uid(id)).Scan(&ok)
		if ok {
			e.t.Logf("since_changes caught up in %v", time.Since(start).Round(time.Millisecond))
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	e.t.Fatal("since_changes did not catch up in time")
}

// sqliteDevice applies pages the way the device contract says: one
// transaction per page with foreign keys deferred, a delete removing the
// row's local dependents (ON DELETE CASCADE), the cursor stored with it.
type sqliteDevice struct {
	t      *testing.T
	db     *sql.DB
	cursor string
	pages  int
	waits  int
	// su, when set, lets a failure name the entries involved; history
	// is every operation applied per row id, for the same purpose.
	su      *sql.DB
	history map[string][]string
}

// deviceTables are the device's tables: a row's data and version, and the
// foreign keys the device enforces. crew_members.employee_id is not
// enforced: a crew member may point at an employee of another site.
var deviceTables = map[string]string{
	"employees":        ``,
	"shift_types":      ``,
	"crews":            ``,
	"training_records": `, employee_id TEXT REFERENCES employees (id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED`,
	"crew_members":     `, crew_id TEXT REFERENCES crews (id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED`,
}

func newSQLiteDevice(t *testing.T) *sqliteDevice {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+filepath.Join(t.TempDir(), "device.db")+"?_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	for table, fks := range deviceTables {
		if _, err := db.Exec(fmt.Sprintf(`CREATE TABLE %s (id TEXT PRIMARY KEY, version TEXT, data TEXT%s)`, table, fks)); err != nil {
			t.Fatal(err)
		}
	}
	return &sqliteDevice{t: t, db: db}
}

// apply stores one page. A page that leaves a foreign key unsatisfied
// fails its commit, and the test with it.
func (d *sqliteDevice) apply(page map[string]any) {
	d.t.Helper()
	tx, err := d.db.Begin()
	if err != nil {
		d.t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`PRAGMA defer_foreign_keys = ON`); err != nil {
		d.t.Fatal(err)
	}
	for _, c := range page["changes"].([]any) {
		ch := c.(map[string]any)
		table := ch["table"].(string)
		id := ch["key"].(map[string]any)["id"].(string)
		if d.history != nil {
			c, _ := changes.DecodeCursor(d.cursor)
			d.history[id] = append(d.history[id], fmt.Sprintf("page %d after %d: %v", d.pages, c.Pos, ch["op"]))
		}
		if ch["op"] == "delete" {
			if _, err := tx.Exec(`DELETE FROM `+table+` WHERE id = ?`, id); err != nil {
				d.t.Fatal(err)
			}
			continue
		}
		row := ch["row"].(map[string]any)
		data, _ := json.Marshal(row)
		cols, vals := []string{"id", "version", "data"}, []any{id, ch["version"], string(data)}
		switch table {
		case "training_records":
			cols, vals = append(cols, "employee_id"), append(vals, row["employee_id"])
		case "crew_members":
			cols, vals = append(cols, "crew_id"), append(vals, row["crew_id"])
		}
		var set []string
		for _, c := range cols[1:] {
			set = append(set, c+" = excluded."+c)
		}
		q := fmt.Sprintf(`INSERT INTO %s (%s) VALUES (?%s) ON CONFLICT (id) DO UPDATE SET %s`,
			table, strings.Join(cols, ", "), strings.Repeat(", ?", len(cols)-1), strings.Join(set, ", "))
		if _, err := tx.Exec(q, vals...); err != nil {
			d.t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		d.explainFailure(page)
		d.t.Fatalf("page %d does not apply under foreign keys: %v\n%v", d.pages, err, page["changes"])
	}
	d.cursor = page["cursor"].(string)
	d.pages++
}

// explainFailure logs, for a page that failed its foreign keys, the
// cursors around it and the entries of every row the page refers to.
func (d *sqliteDevice) explainFailure(page map[string]any) {
	if d.su == nil {
		return
	}
	before, _ := changes.DecodeCursor(d.cursor)
	after, _ := changes.DecodeCursor(page["cursor"].(string))
	d.t.Logf("cursor before %+v after %+v", before, after)
	for _, c := range page["changes"].([]any) {
		ch := c.(map[string]any)
		ids := []string{ch["key"].(map[string]any)["id"].(string)}
		if row, ok := ch["row"].(map[string]any); ok {
			for _, col := range []string{"employee_id", "crew_id"} {
				if v, ok := row[col].(string); ok {
					ids = append(ids, v)
				}
			}
		}
		for _, id := range ids {
			var held int
			for table := range deviceTables {
				var n int
				d.db.QueryRow(`SELECT count(*) FROM `+table+` WHERE id = ?`, id).Scan(&n)
				held += n
			}
			rows, _ := d.su.Query(`SELECT source_table, scope, position, deleted, coalesce(version, '') FROM since.since_changes WHERE doc_id = $1 ORDER BY position`, id)
			for rows.Next() {
				var tbl, sc, v string
				var p int64
				var del bool
				rows.Scan(&tbl, &sc, &p, &del, &v)
				d.t.Logf("  %s (device holds %d): %s %q at %d deleted %v %s", id, held, tbl, sc, p, del, v)
			}
			rows.Close()
			d.t.Logf("  %s history %v", id, d.history[id])
		}
	}
}

// pullAll pulls until more is false, waiting briefly on a waiting page.
func (d *sqliteDevice) pullAll(e *e2e, tok string, limit int) {
	d.t.Helper()
	d.su = e.su
	if d.history == nil {
		d.history = map[string][]string{}
	}
	// A waiting page lasts until the feed writes the change it waits for:
	// as long as the feed's lag, which under the heaviest churn here
	// reached 12.9 s (settleWithin). The cursor never passes a row in
	// flight, so a device waits that long too.
	waiting := 0
	var waitedSince time.Time
	for i := 0; ; i++ {
		if i > 20000 || waiting > 0 && time.Since(waitedSince) > settleWithin {
			c, _ := changes.DecodeCursor(d.cursor)
			rows, _ := e.su.Query(`SELECT source_table, doc_id, scope, position, deleted FROM since.since_changes
				WHERE source_table <> '~since' AND position > $1 ORDER BY position LIMIT 20`, c.Pos-2)
			for rows.Next() {
				var a, b, sc string
				var p int64
				var del bool
				rows.Scan(&a, &b, &sc, &p, &del)
				d.t.Logf("%d %s %s %q deleted %v", p, a, b, sc, del)
			}
			rows.Close()
			var emp, site sql.NullString
			e.su.QueryRow(`SELECT r.employee_id::text, p.site_id::text FROM training_records r LEFT JOIN employees p ON p.id = r.employee_id
				WHERE r.id = (SELECT doc_id::uuid FROM since.since_changes WHERE source_table = 'training_records' AND position > $1 ORDER BY position LIMIT 1)`, c.Pos).Scan(&emp, &site)
			d.t.Logf("next training record's employee %v in site %v", emp, site)
			rows, _ = e.su.Query(`SELECT source_table, doc_id, scope, position, deleted FROM since.since_changes WHERE doc_id = $1`, emp.String)
			for rows.Next() {
				var a, b, sc string
				var p int64
				var del bool
				rows.Scan(&a, &b, &sc, &p, &del)
				d.t.Logf("  its entries: %d %s %s %q deleted %v", p, a, b, sc, del)
			}
			rows.Close()
			d.t.Fatalf("the pull never ended (waiting %d) at %+v", waiting, c)
		}
		path := "/sync/pull?cursor=" + url.QueryEscape(d.cursor)
		if limit > 0 {
			path += fmt.Sprintf("&limit=%d", limit)
		}
		code, page := e.do("GET", path, tok, nil)
		if code != 200 {
			d.t.Fatalf("pull: %d %v", code, page)
		}
		if len(page["changes"].([]any)) == 0 && page["more"] == true && page["cursor"] == d.cursor {
			d.waits++
			if waiting == 0 {
				waitedSince = time.Now()
			}
			waiting++
			time.Sleep(20 * time.Millisecond)
			continue
		}
		waiting = 0
		d.apply(page)
		if page["more"] != true {
			return
		}
	}
}

// contents lists the device's rows as table/id@version.
func (d *sqliteDevice) contents() []string {
	d.t.Helper()
	var out []string
	for table := range deviceTables {
		rows, err := d.db.Query(`SELECT id, version FROM ` + table)
		if err != nil {
			d.t.Fatal(err)
		}
		for rows.Next() {
			var id, v string
			rows.Scan(&id, &v)
			out = append(out, table+"/"+id+"@"+v)
		}
		rows.Close()
	}
	sort.Strings(out)
	return out
}

// expected lists the source rows the token tenant 42, site 7 can see, as
// contents does, with the version pull computes.
func expected(t *testing.T, e *e2e) []string {
	t.Helper()
	queries := map[string]string{
		"employees":        `SELECT id::text FROM employees WHERE tenant_id = 42 AND site_id = 7`,
		"shift_types":      `SELECT id::text FROM shift_types WHERE tenant_id = 42`,
		"crews":            `SELECT id::text FROM crews WHERE tenant_id = 42 AND site_id = 7`,
		"crew_members":     `SELECT id::text FROM crew_members WHERE tenant_id = 42 AND site_id = 7`,
		"training_records": `SELECT r.id::text FROM training_records r JOIN employees p ON p.id = r.employee_id WHERE p.tenant_id = 42 AND p.site_id = 7`,
	}
	var out []string
	for table, q := range queries {
		rows, err := e.su.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for rows.Next() {
			var id string
			rows.Scan(&id)
			ids = append(ids, id)
		}
		rows.Close()
		got, err := e.reader.Fetch(context.Background(), table, ids)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range got {
			out = append(out, table+"/"+r.Key+"@"+r.Version)
		}
	}
	sort.Strings(out)
	return out
}

func sameContents(t *testing.T, what string, got, want []string) {
	t.Helper()
	if strings.Join(got, "\n") == strings.Join(want, "\n") {
		return
	}
	g, w := map[string]bool{}, map[string]bool{}
	for _, x := range got {
		g[x] = true
	}
	for _, x := range want {
		w[x] = true
	}
	for x := range g {
		if !w[x] {
			t.Errorf("%s: extra %s", what, x)
		}
	}
	for x := range w {
		if !g[x] {
			t.Errorf("%s: missing %s", what, x)
		}
	}
}

// churn makes random changes of every kind the design names until stop
// closes: inserts, updates, moves between sites (the children follow),
// SET NULL, a re-point to a brand-new parent, a moved child then its
// deleted parent, references into another site's scope.
func churn(t *testing.T, db *sql.DB, seed int64, stop <-chan struct{}) {
	rng := mathrand.New(mathrand.NewSource(seed))
	next := int64(1_000_000 + seed*1_000_000)
	id := func() int64 { next++; return next }
	site := func() int { return 7 + rng.Intn(2) }
	exec := func(qs ...string) {
		tx, err := db.Begin()
		if err != nil {
			t.Error(err)
			return
		}
		for _, q := range qs {
			if _, err := tx.Exec(q); err != nil {
				tx.Rollback()
				return // a random target that no longer fits: skip
			}
		}
		if err := tx.Commit(); err != nil {
			t.Error(err)
		}
	}
	pick := func(table string) string {
		var v sql.NullString
		db.QueryRow(`SELECT id::text FROM ` + table + ` WHERE id >= u(1000000) ORDER BY random() LIMIT 1`).Scan(&v)
		if !v.Valid {
			return "u(1)"
		}
		return "'" + v.String + "'"
	}
	for {
		select {
		case <-stop:
			return
		default:
		}
		switch rng.Intn(10) {
		case 0, 1:
			exec(fmt.Sprintf(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(%d), 42, %d, 'e')`, id(), site()))
		case 2:
			exec(fmt.Sprintf(`UPDATE employees SET site_id = %d, notes = 'moved' WHERE id = %s`, site(), pick("employees")))
		case 3:
			exec(fmt.Sprintf(`INSERT INTO training_records (id, employee_id, course) VALUES (u(%d), %s, 'c')`, id(), pick("employees")))
		case 4: // re-point to a brand-new parent, in one transaction
			p := id()
			exec(fmt.Sprintf(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(%d), 42, %d, 'new')`, p, site()),
				fmt.Sprintf(`UPDATE training_records SET employee_id = u(%d) WHERE id = %s`, p, pick("training_records")))
		case 5: // moved child, then its old parent deleted
			from, to := pick("employees"), pick("employees")
			exec(fmt.Sprintf(`UPDATE training_records SET employee_id = %s WHERE employee_id = %s`, to, from))
			exec(fmt.Sprintf(`DELETE FROM employees WHERE id = %s AND id <> %s`, from, to))
		case 6:
			exec(fmt.Sprintf(`INSERT INTO crews VALUES (u(%d), 42, %d, 'c')`, id(), site()))
		case 7: // a member of a crew, working for an employee of either site
			exec(fmt.Sprintf(`INSERT INTO crew_members SELECT u(%d), 42, c.site_id, c.id, %s, 'm' FROM crews c WHERE c.id = %s`, id(), pick("employees"), pick("crews")))
		case 8: // SET NULL: the crew goes, its members stay
			exec(fmt.Sprintf(`DELETE FROM crews WHERE id = %s`, pick("crews")))
		case 9: // re-point a member to a brand-new crew
			c := id()
			m := pick("crew_members")
			exec(fmt.Sprintf(`INSERT INTO crews SELECT u(%d), 42, site_id, 'new' FROM crew_members WHERE id = %s`, c, m),
				fmt.Sprintf(`UPDATE crew_members SET crew_id = u(%d) WHERE id = %s`, c, m))
		}
	}
}

// Every page applies on a device enforcing foreign keys (deferred to
// commit), at page sizes 1, 7 and the default, while the source churns;
// once it stops, each device holds exactly what the token can see.
func TestPullPagesApplyUnderForeignKeys(t *testing.T) {
	e := newCrewE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	sizes := []int{1, 7, 0}
	devices := make([]*sqliteDevice, len(sizes))
	for i := range sizes {
		devices[i] = newSQLiteDevice(t)
	}
	stop := make(chan struct{})
	var once sync.Once
	halt := func() { once.Do(func() { close(stop) }) }
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); churn(t, e.su, 1, stop) }()
	defer func() { halt(); wg.Wait() }()
	// Devices sync while the source changes, a first sync and then
	// incremental pages.
	deadline := time.Now().Add(4 * time.Second)
	// The churn stops at the deadline even while a device waits on a row
	// in flight: that wait lasts until the feed catches up.
	time.AfterFunc(4*time.Second, halt)
	var dwg sync.WaitGroup
	for i, d := range devices {
		dwg.Add(1)
		go func(d *sqliteDevice, size int) {
			defer dwg.Done()
			for time.Now().Before(deadline) {
				d.pullAll(e, tok, size)
				time.Sleep(30 * time.Millisecond)
			}
		}(d, sizes[i])
	}
	dwg.Wait()
	if t.Failed() {
		return
	}
	halt()
	wg.Wait()
	e.settle()
	want := expected(t, e)
	if len(want) < 20 {
		t.Fatalf("the churn made too little: %d rows", len(want))
	}
	for i, d := range devices {
		d.pullAll(e, tok, sizes[i])
		sameContents(t, fmt.Sprintf("page size %d", sizes[i]), d.contents(), want)
		t.Logf("page size %d: %d pages, %d waits, %d rows", sizes[i], d.pages, d.waits, len(want))
	}
}

// The cases the design names, one at a time, each pulled at page size 1
// and applied under foreign keys.
func TestPullNamedCases(t *testing.T) {
	e := newCrewE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	d := newSQLiteDevice(t)
	d.pullAll(e, tok, 1)
	step := func(what string, qs ...string) {
		t.Helper()
		tx, _ := e.su.Begin()
		for _, q := range qs {
			if _, err := tx.Exec(q); err != nil {
				t.Fatalf("%s: %s: %v", what, q, err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		e.settle()
		d.pullAll(e, tok, 1)
		sameContents(t, what, d.contents(), expected(t, e))
	}
	step("crew and members", `INSERT INTO crews VALUES (u(500), 42, 7, 'a'), (u(501), 42, 7, 'b')`,
		`INSERT INTO crew_members VALUES (u(510), 42, 7, u(500), u(1), 'x'), (u(511), 42, 7, u(500), u(2), 'y')`)
	step("SET NULL", `DELETE FROM crews WHERE id = u(500)`)
	step("re-point to a brand-new parent", `INSERT INTO crews VALUES (u(502), 42, 7, 'new')`,
		`UPDATE crew_members SET crew_id = u(502) WHERE id = u(510)`)
	step("re-point a child to a brand-new employee", `INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(520), 42, 7, 'n')`,
		`UPDATE training_records SET employee_id = u(520) WHERE id = u(1)`)
	step("moved child then deleted parent", `INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(521), 42, 7, 'old')`,
		`INSERT INTO training_records (id, employee_id, course) VALUES (u(530), u(521), 'c')`)
	step("moved child then deleted parent (2)", `UPDATE training_records SET employee_id = u(2) WHERE id = u(530)`,
		`DELETE FROM employees WHERE id = u(521)`)
	step("a parent moves away with its child", `UPDATE employees SET site_id = 8 WHERE id = u(520)`)
	step("and comes back", `UPDATE employees SET site_id = 7 WHERE id = u(520)`)
	// A member in site 7 working for an employee of site 8: the reference
	// is outside the scope, and the cursor keeps advancing.
	before := d.cursor
	step("a reference into another site's scope", `INSERT INTO crew_members VALUES (u(540), 42, 7, u(502), u(3), 'z')`)
	if d.cursor == before || d.waits != 0 {
		t.Errorf("the cursor did not advance past a reference into another site (waits %d)", d.waits)
	}
}

// The page query reads each scope key's entries on the (scope, position)
// index, never the whole table by position.
func TestPullPagePlan(t *testing.T) {
	e := newCrewE2E(t)
	// Many entries in other scopes, a few in the device's.
	if _, err := e.su.Exec(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, position, deleted)
		SELECT 'employees', 'x' || g, 'site_id:' || (g % 500) || ',tenant_id:42', 'h:0', 1000000 + g, false FROM generate_series(1, 200000) g`); err != nil {
		t.Fatal(err)
	}
	e.su.Exec(`ANALYZE since.since_changes`)
	defer e.su.Exec(`DELETE FROM since.since_changes WHERE position > 1000000`)
	keys := []string{"site_id:7,tenant_id:42", "tenant_id:42", "*"}
	after := changes.Position{Pos: 5, Scope: "tenant_id:42", DocID: "abc"}
	// The statement pageEntries runs, explained with its arguments.
	tx, err := e.su.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var plan []string
	rec := &explainQuerier{tx: tx, plan: &plan}
	if _, err := pageEntries(context.Background(), rec, keys, after, 2_000_000, 2000, false); err != nil {
		t.Fatal(err)
	}
	text := strings.Join(plan, "\n")
	t.Logf("page plan:\n%s", text)
	if !strings.Contains(text, changes.IndexScopePosition) || strings.Contains(text, "Seq Scan") {
		t.Errorf("the page query does not read the (scope, position) index per key:\n%s", text)
	}
	plan = nil
	if _, err := hasChanges(context.Background(), rec, keys, after, 2_000_000); err != nil {
		t.Fatal(err)
	}
	text = strings.Join(plan, "\n")
	t.Logf("check plan:\n%s", text)
	if !strings.Contains(text, changes.IndexScopePosition) || strings.Contains(text, "Seq Scan") {
		t.Errorf("the check query does not probe the (scope, position) index:\n%s", text)
	}
}

// explainQuerier runs EXPLAIN of each statement instead of the statement.
type explainQuerier struct {
	tx   *sql.Tx
	plan *[]string
}

func (q *explainQuerier) explain(ctx context.Context, query string, args ...any) {
	rows, err := q.tx.QueryContext(ctx, `EXPLAIN (COSTS OFF) `+query, args...)
	if err != nil {
		*q.plan = append(*q.plan, err.Error())
		return
	}
	defer rows.Close()
	for rows.Next() {
		var line string
		rows.Scan(&line)
		*q.plan = append(*q.plan, line)
	}
}

func (q *explainQuerier) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	q.explain(ctx, query, args...)
	return q.tx.QueryContext(ctx, `SELECT `+entryColumns+` FROM `+qualifiedTable+` WHERE false`)
}

func (q *explainQuerier) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	q.explain(ctx, query, args...)
	return q.tx.QueryRowContext(ctx, `SELECT false`)
}

// The incremental page cost: 2,000 changed rows, a token with three scope
// keys. The old journal's pull measured 33 ms median on this fixture.
func TestPullIncrementalPageCost(t *testing.T) {
	e := newE2E(t)
	ctx := context.Background()
	p := engine.NewPuller(e.cfg, e.cat.tables, e.reader, e.pg, nil)
	set := scope.Set{"tenant_id": "42", "site_id": "7", "team._id": "t1"}
	if n := len(p.ScopeKeys(set)); n != 4 { // three, and "*", which every device reads
		t.Fatalf("%d scope keys", n)
	}
	cur := ""
	for {
		pg, err := p.Pull(ctx, set, cur, 2000)
		if err != nil {
			t.Fatal(err)
		}
		cur = pg.Cursor
		if !pg.More {
			break
		}
	}
	if _, err := e.su.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) SELECT u(100000+g), 42, 7, 'x' FROM generate_series(1,2000) g`); err != nil {
		t.Fatal(err)
	}
	e.settle()
	var ds []time.Duration
	for i := 0; i < 15; i++ {
		start := time.Now()
		pg, err := p.Pull(ctx, set, cur, 2000)
		if err != nil {
			t.Fatal(err)
		}
		ds = append(ds, time.Since(start))
		if len(pg.Changes) != 2000 {
			t.Fatalf("page of %d", len(pg.Changes))
		}
	}
	sort.Slice(ds, func(a, b int) bool { return ds[a] < ds[b] })
	t.Logf("incremental page of 2000 rows, 4 scope keys: min %v median %v max %v", ds[0], ds[len(ds)/2], ds[len(ds)-1])
}

// Rows are read in the pull's snapshot: under a read transaction, Fetch
// does not see a row committed after the snapshot began, and a key that
// cannot match its column (which fails the statement) does not end the
// transaction.
func TestFetchInSnapshot(t *testing.T) {
	e := newE2E(t)
	ctx := context.Background()
	tx, err := e.pg.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	sctx := changes.WithReadTx(ctx, tx)
	if _, _, err := tx.Get(sctx, changes.DocAppliedThrough); err != nil { // the snapshot begins
		t.Fatal(err)
	}
	if _, err := e.su.Exec(`INSERT INTO employees (id, tenant_id, site_id) VALUES (u(900), 42, 7)`); err != nil {
		t.Fatal(err)
	}
	rows, err := e.reader.Fetch(sctx, "employees", []string{uid(1), uid(900), "not-a-uuid"})
	if err != nil || len(rows) != 1 || rows[0].Key != uid(1) {
		t.Fatalf("in the snapshot: %v %v", rows, err)
	}
	if _, err := tx.Lookup(sctx, "employees", []string{uid(1)}); err != nil {
		t.Errorf("the transaction ended: %v", err)
	}
	if rows, _ := e.reader.Fetch(ctx, "employees", []string{uid(900)}); len(rows) != 1 {
		t.Error("outside the snapshot the new row is there")
	}
}

// Page and HasChanges order and cut by bytes, whatever the database's
// collation, so a page never splits or repeats rows sharing a position.
func TestStorePageOrder(t *testing.T) {
	e := newE2E(t)
	ctx := context.Background()
	// A linguistic collation sorts "b" before "B"; bytes put "B" first.
	for _, q := range []string{
		`ALTER TABLE since.since_changes ALTER COLUMN doc_id TYPE text COLLATE "en-x-icu"`,
		`ALTER TABLE since.since_changes ALTER COLUMN scope TYPE text COLLATE "en-x-icu"`,
	} {
		if _, err := e.su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.su.Exec(`INSERT INTO since.since_changes (source_table, doc_id, scope, position, deleted) VALUES
		('employees', 'b', 'k:1', 900, false), ('employees', 'B', 'k:1', 900, false), ('employees', 'a', 'k:2', 900, false),
		('employees', 'Z', 'k:1', 901, true), ('employees', 'y', 'k:3', 902, false)`); err != nil {
		t.Fatal(err)
	}
	keys := []string{"k:2", "k:1", ""}
	var got []string
	after := changes.Position{Pos: 899}
	for {
		page, err := e.pg.Page(ctx, keys, after, 950, 1, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		got = append(got, fmt.Sprintf("%d/%s/%s", page[0].Position, page[0].Scope, page[0].DocID))
		after = page[0].At()
	}
	want := []string{"900/k:1/B", "900/k:1/b", "900/k:2/a", "901/k:1/Z"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("pages %v, want %v", got, want)
	}
	all, _ := e.pg.Page(ctx, keys, changes.Position{Pos: 899}, 950, 10, true)
	if len(all) != 3 {
		t.Errorf("skipping deleted: %d entries", len(all))
	}
	for _, c := range []struct {
		after changes.Position
		want  bool
	}{
		{changes.Position{Pos: 899}, true},
		{changes.Position{Pos: 900, Scope: "k:1", DocID: "b"}, true},
		{changes.Position{Pos: 901, Scope: "k:1", DocID: "Z"}, false},
		{changes.Through(900), true},
		{changes.Through(901), false},
	} {
		if has, err := e.pg.HasChanges(ctx, keys, c.after, 950); err != nil || has != c.want {
			t.Errorf("HasChanges after %+v = %v %v", c.after, has, err)
		}
	}
	tail, err := e.pg.EntriesAfter(ctx, 899, 901, 10)
	if err != nil || len(tail) != 4 || tail[0].DocID != "B" || tail[3].DocID != "Z" {
		t.Errorf("EntriesAfter = %v %v", tail, err)
	}
}

// More concurrent pulls than read connections all finish: a pull reads
// everything (rows, generations, identity) on the connection its snapshot
// holds and never waits for a second one while holding it. With two
// connections, two pulls each holding one and waiting for another would
// wait for ever.
func TestPullsOutnumberReadConnections(t *testing.T) {
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, `"mode": "pull-push", "connections": { "read": 2 },`, 1)
	e := newE2EWith(t, src)
	if got := e.cat.db.Stats().MaxOpenConnections; got != 2 {
		t.Fatalf("the pool allows %d connections, want 2", got)
	}
	p := engine.NewPuller(e.cfg, e.cat.tables, e.reader, e.pg, nil)
	set := scope.Set{"tenant_id": "42", "site_id": "7", "team._id": "t1"}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const pulls = 8
	var wg sync.WaitGroup
	errs := make(chan error, pulls)
	pages := make(chan int, pulls)
	for i := 0; i < pulls; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cur, n := "", 0
			for {
				pg, err := p.Pull(ctx, set, cur, 2)
				if err != nil {
					errs <- err
					return
				}
				if (cur == "") != (pg.TotalPages != nil) {
					errs <- fmt.Errorf("totalPages %v on the page with cursor %q", pg.TotalPages, cur)
					return
				}
				n++
				cur = pg.Cursor
				if !pg.More {
					pages <- n
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	close(pages)
	for err := range errs {
		t.Errorf("pull failed: %v", err)
	}
	for n := range pages {
		if n < 2 {
			t.Errorf("a first sync took %d pages; the test needs several so pulls overlap", n)
		}
	}
}

// A pull that finds every read connection in use past the wait for one is
// turned away at once with the busy answer, 503 and Retry-After, not left
// queueing, and raises no source-unavailable alert.
func TestPullBusyWhenEveryReadConnectionIsHeld(t *testing.T) {
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, `"mode": "pull-push", "connections": { "read": 2 },`, 1)
	e := newE2EWith(t, src)
	e.pg.AcquireWait = 200 * time.Millisecond
	ctx := context.Background()
	var held []changes.ReadTx
	for i := 0; i < 2; i++ {
		tx, err := e.pg.BeginRead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, tx)
	}
	release := func() {
		for _, tx := range held {
			tx.Rollback(ctx)
		}
		held = nil
	}
	defer release()

	p := engine.NewPuller(e.cfg, e.cat.tables, e.reader, e.pg, nil)
	start := time.Now()
	_, err := p.Pull(ctx, scope.Set{"tenant_id": "42", "site_id": "7", "team._id": "t1"}, "", 10)
	if !errors.Is(err, connector.ErrBusy) {
		t.Fatalf("pull with every connection held: %v, want connector.ErrBusy", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("the busy answer took %v", took)
	}

	req, _ := http.NewRequest("GET", e.srv.URL+"/sync/pull", nil)
	req.Header.Set("Authorization", "Bearer "+e.token("tenant_id:42", "site_id:7"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	json.NewDecoder(resp.Body).Decode(&body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" || body["detail"] != engine.DetailBusy {
		t.Errorf("busy pull answered %d, Retry-After %q, %v", resp.StatusCode, resp.Header.Get("Retry-After"), body)
	}
	if n := e.obs.Metrics().Value("since_critical_events_total", "kind", "source-unavailable"); n != 0 {
		t.Errorf("a busy pool raised %v source-unavailable alerts", n)
	}

	// Once a connection is free again, the pull is served.
	release()
	if _, err := p.Pull(ctx, scope.Set{"tenant_id": "42", "site_id": "7", "team._id": "t1"}, "", 10); err != nil {
		t.Fatalf("pull after the connections were released: %v", err)
	}
}

// The first-sync estimate counts the live entries of the scope in the
// pull's snapshot, and a pass with a cursor on the same data is unchanged.
func TestPullFirstSyncEstimate(t *testing.T) {
	src := strings.Replace(pushCfg, `"mode": "pull-push",`, `"mode": "pull-push", "connections": { "read": 2 },`, 1)
	e := newE2EWith(t, src)
	p := engine.NewPuller(e.cfg, e.cat.tables, e.reader, e.pg, nil)
	set := scope.Set{"tenant_id": "42", "site_id": "7", "team._id": "t1"}
	ctx := context.Background()
	pass := func() (first *engine.PullResult, pages []string) {
		cur := ""
		for i := 0; i < 1000; i++ {
			pg, err := p.Pull(ctx, set, cur, 2)
			if err != nil {
				t.Fatal(err)
			}
			if cur == "" {
				first = pg
			}
			c := *pg
			c.TotalPages, c.TotalPagesCapped = nil, false
			b, _ := json.Marshal(c)
			pages = append(pages, string(b))
			cur = pg.Cursor
			if !pg.More {
				return
			}
		}
		t.Fatal("no end")
		return
	}
	first, a := pass()
	_, b := pass()
	if !slices.Equal(a, b) {
		t.Fatal("two passes over the same data differ")
	}
	if first.TotalPages == nil || *first.TotalPages < 1 {
		t.Fatalf("no estimate: %+v", first)
	}
	if len(a) < *first.TotalPages {
		t.Fatalf("estimate %d is above the %d pages taken", *first.TotalPages, len(a))
	}
	// The count itself: bounded by limit+1, and the transaction is still
	// usable after it, also when the statement is cut short.
	tx, err := e.pg.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	ec := tx.(changes.EntryCounter)
	keys := p.ScopeKeys(set)
	all, err := ec.CountLive(ctx, keys, 1<<40, 1_000_000, 2*time.Second)
	if err != nil || all < 1 {
		t.Fatalf("count %d: %v", all, err)
	}
	if n, err := ec.CountLive(ctx, keys, 1<<40, 0, 2*time.Second); err != nil || n != 1 {
		t.Fatalf("count with limit 0: %d, %v", n, err)
	}
	if _, err := ec.CountLive(ctx, keys, 1<<40, 1_000_000, time.Nanosecond); err != nil {
		t.Logf("a cut-short count fails: %v", err)
	}
	if n, err := ec.CountLive(ctx, keys, 1<<40, 1_000_000, 2*time.Second); err != nil || n != all {
		t.Fatalf("count after a cut-short count: %d, %v", n, err)
	}
}
