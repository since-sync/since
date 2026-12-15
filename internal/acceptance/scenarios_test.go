package acceptance

import (
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/since-sync/since/internal/client"
)

// scenario is one named case of the matrix. skip names the kinds it does
// not apply to, with the reason.
type scenario struct {
	name string
	opts cfgOpts
	skip map[string]string
	run  func(t *testing.T, e *env)
}

var scenarios = []scenario{
	{name: "first-sync-empty-device", run: firstSync},
	{name: "database-change-reaches-device", run: databaseChanges},
	{name: "device-writes-reach-database", run: deviceWrites},
	{name: "two-devices-see-each-other", run: twoDevices},
	{name: "offline-edits-then-sync", run: offlineEdits},
	{name: "conflict-latest", opts: cfgOpts{Conflict: "latest"}, run: conflictLatest},
	{name: "conflict-client", opts: cfgOpts{Conflict: "client"}, run: conflictClient},
	{name: "conflict-create-only", opts: cfgOpts{Conflict: "create-only"}, run: conflictCreateOnly},
	{name: "scopes-are-disjoint-and-enforced", run: scopes},
	{name: "constraint-violation-rejected-rest-applies", run: constraintViolation},
	{name: "refused-token-then-good-token", run: refusedToken},
	{name: "large-first-sync-resumes-after-restart", run: largeFirstSync},
	{name: "server-killed-during-push-loop", opts: cfgOpts{LeaseSeconds: 3}, run: killedDuringPush},
	{name: "purge-then-device-away-longer-resyncs", opts: cfgOpts{RetentionDays: 1}, run: purged},
	{name: "table-removed-from-config", opts: cfgOpts{RemovedTables: "delete"}, run: tableRemoved},
	{name: "same-device-reconnects-far-behind", run: farBehind},
}

func TestAcceptance(t *testing.T) {
	ran := 0
	for _, k := range kinds {
		k := k
		if os.Getenv(k.env) == "" {
			t.Run(k.name, func(t *testing.T) {
				t.Skipf("%s is not set: the %s acceptance suite needs a %s to run against", k.env, k.name, k.name)
			})
			continue
		}
		ran++
		t.Run(k.name, func(t *testing.T) {
			for _, sc := range scenarios {
				sc := sc
				t.Run(sc.name, func(t *testing.T) {
					if why := sc.skip[k.name]; why != "" {
						t.Skip(why)
					}
					e := newEnv(t, k.make, sc.opts)
					sc.run(t, e)
				})
			}
		})
	}
	if ran == 0 {
		t.Log("no database variable is set (SINCE_TEST_PG, SINCE_TEST_MONGO, SINCE_TEST_MSSQL): nothing ran")
	}
}

func count(rows []rec, table string) int { return len(rows) }

// firstSync: a device with nothing pulls what its token may see, exactly.
func firstSync(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	d := e.newDevice("dev-a", tenantA)
	if !d.converge(t, "first sync") {
		return
	}
	if n := len(d.host.snapshot("sites")); n != 2 {
		t.Errorf("the device holds %d sites, want 2", n)
	}
	if n := len(d.host.snapshot("tasks")); n != 5 {
		t.Errorf("the device holds %d tasks, want 5 (3 + 2)", n)
	}
	if n := len(d.host.snapshot("priorities")); n != 3 {
		t.Errorf("the device holds %d priorities, want 3", n)
	}
	if _, ok := d.host.get("sites", seed.b1); ok {
		t.Error("the device holds the other tenant's site")
	}
	// A scope with no rows of its own still gets the lookup table and a cursor.
	g := e.newDevice("dev-g", "gamma")
	if g.converge(t, "first sync of an empty scope") && len(g.host.snapshot("sites")) != 0 {
		t.Error("the gamma device holds sites")
	}
	if g.host.state.Cursor == "" {
		t.Error("the empty scope stored no cursor")
	}
}

// databaseChanges: inserts, updates and deletes made in the database reach a
// device that already synced.
func databaseChanges(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	d := e.newDevice("dev-a", tenantA)
	if !d.converge(t, "first sync") {
		return
	}
	nt := e.f.NewID()
	e.f.AddTasks(t, []rec{{"id": nt, "site_id": seed.a1, "title": "from the office", "done": "false", "updated_at": stamp(e.at(2 * time.Minute))}})
	e.f.SetTask(t, seed.ta[0], "renamed in the database", true, e.at(3*time.Minute))
	e.f.DeleteTask(t, seed.ta[1])
	if !d.converge(t, "insert, update and delete") {
		return
	}
	if r, ok := d.host.get("tasks", nt); !ok || r["title"] != "from the office" {
		t.Errorf("the inserted task: %v %v", r, ok)
	}
	if r, _ := d.host.get("tasks", seed.ta[0]); r["title"] != "renamed in the database" || r["done"] != "true" {
		t.Errorf("the updated task: %v", r)
	}
	if _, ok := d.host.get("tasks", seed.ta[1]); ok {
		t.Error("the deleted task is still on the device")
	}
	// A new site, its task and a new lookup row arrive too.
	s2 := e.f.NewID()
	e.f.AddSite(t, s2, tenantA, "Alpha three", e.at(4*time.Minute))
	e.f.AddTasks(t, []rec{{"id": e.f.NewID(), "site_id": s2, "title": "on the new site", "done": "false", "updated_at": stamp(e.at(5 * time.Minute))}})
	e.f.AddPriority(t, 4, "urgent")
	d.converge(t, "a new site with a task, and a lookup row")
}

// deviceWrites: inserts and edits made on a device reach the database, a new
// site and its task in one push, parent first.
func deviceWrites(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	d := e.newDevice("dev-a", tenantA)
	if !d.converge(t, "first sync") {
		return
	}
	site, task := e.f.NewID(), e.f.NewID()
	// The child is queued before its parent: the server writes the parent first.
	d.saveTask(task, site, "task on the new site", false, e.at(10*time.Minute))
	d.saveSite(site, "Made on the device", e.at(10*time.Minute))
	d.saveTask(seed.ta[0], seed.a1, "edited on the device", true, e.at(11*time.Minute))
	if !d.converge(t, "device writes") {
		return
	}
	if r, ok := e.dbTask(task); !ok || r["title"] != "task on the new site" || r["site_id"] != site {
		t.Errorf("the new task in the database: %v %v", r, ok)
	}
	if r, _ := e.dbTask(seed.ta[0]); r["title"] != "edited on the device" || r["done"] != "true" {
		t.Errorf("the edited task in the database: %v", r)
	}
	if n := d.host.settled["applied"]; n != 3 {
		t.Errorf("applied outcomes = %d, want 3 (%v)", n, d.host.settled)
	}
}

// twoDevices: an edit of one device reaches the other through the server.
func twoDevices(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	d1, d2 := e.newDevice("dev-1", tenantA), e.newDevice("dev-2", tenantA)
	if !d1.converge(t, "d1 first sync") || !d2.converge(t, "d2 first sync") {
		return
	}
	nt := e.f.NewID()
	d1.saveTask(nt, seed.a1, "made on one", false, e.at(10*time.Minute))
	if !d1.converge(t, "d1 push") || !d2.converge(t, "d2 receives it") {
		return
	}
	if r, ok := d2.host.get("tasks", nt); !ok || r["title"] != "made on one" {
		t.Errorf("d2 did not get the task: %v %v", r, ok)
	}
	d2.saveTask(nt, seed.a1, "renamed on two", true, e.at(11*time.Minute))
	if !d2.converge(t, "d2 push") || !d1.converge(t, "d1 receives the edit") {
		return
	}
	if r, _ := d1.host.get("tasks", nt); r["title"] != "renamed on two" || r["done"] != "true" {
		t.Errorf("d1 after d2's edit: %v", r)
	}
}

// offlineEdits: a device edits with the server away, fails to sync, and
// catches up when the server is back, with the database changed meanwhile.
func offlineEdits(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	d := e.newDevice("dev-a", tenantA)
	if !d.converge(t, "first sync") {
		return
	}
	e.srv.Stop()
	nt := e.f.NewID()
	d.saveTask(nt, seed.a1, "made offline", false, e.at(10*time.Minute))
	d.saveTask(seed.ta[0], seed.a1, "edited offline", true, e.at(11*time.Minute))
	if err := d.sync(20 * time.Second); err == nil {
		t.Error("a sync with the server down reported success")
	}
	if d.host.pendingCount() != 2 {
		t.Errorf("pending after a failed sync = %d, want 2", d.host.pendingCount())
	}
	// The office changes another row while the server is down.
	e.f.SetTask(t, seed.t2[0], "office edit while down", false, e.at(12*time.Minute))
	e.srv.Start()
	if !d.converge(t, "back online") {
		return
	}
	if r, ok := e.dbTask(nt); !ok || r["title"] != "made offline" {
		t.Errorf("the offline task in the database: %v %v", r, ok)
	}
	if r, _ := d.host.get("tasks", seed.t2[0]); r["title"] != "office edit while down" {
		t.Errorf("the change made while the server was down: %v", r)
	}
}

// twoWriters sets up the race of the conflict scenarios: both devices hold
// one task; d1 edits it at a later time and pushes; d2 edits the same task
// at an earlier time (offline until now) and pushes second.
func twoWriters(t *testing.T, e *env) (d1, d2 *device, seed seeded, task string, ok bool) {
	seed = e.seed()
	e.start()
	d1, d2 = e.newDevice("dev-1", tenantA), e.newDevice("dev-2", tenantA)
	if !d1.converge(t, "d1 first sync") || !d2.converge(t, "d2 first sync") {
		return
	}
	task = seed.ta[0]
	d1.saveTask(task, seed.a1, "d1 later edit", false, e.at(20*time.Minute))
	if !d1.converge(t, "d1 pushes first") {
		return
	}
	d2.saveTask(task, seed.a1, "d2 earlier edit", true, e.at(10*time.Minute))
	if err := d2.sync(30 * time.Second); err != nil {
		t.Errorf("d2's push cycle: %v", err)
	}
	return d1, d2, seed, task, true
}

func conflictLatest(t *testing.T, e *env) {
	d1, d2, seed, task, ok := twoWriters(t, e)
	if !ok {
		return
	}
	// The later timestamp wins: d1's edit stays, d2's older one is a conflict.
	if o := d2.host.lastOutcome[rk("tasks", task)]; o.Status != client.StatusConflict {
		t.Errorf("d2's older edit: status %q, want conflict", o.Status)
	}
	if r, _ := e.dbTask(task); r["title"] != "d1 later edit" {
		t.Errorf("the database holds %q, want d1's later edit", r["title"])
	}
	if r, _ := d2.host.get("tasks", task); r["title"] != "d1 later edit" {
		t.Errorf("the loser's device holds %q, want the database's row", r["title"])
	}
	d1.converge(t, "d1")
	d2.converge(t, "d2")
	// An edit later than the database's is written, and d1 gets it back.
	d2.saveTask(task, seed.a1, "d2 newest edit", true, e.at(30*time.Minute))
	d2.converge(t, "d2 newer push")
	if r, _ := e.dbTask(task); r["title"] != "d2 newest edit" {
		t.Errorf("the database holds %q, want d2's newest edit", r["title"])
	}
	d1.converge(t, "d1 after d2's winning edit")
}

func conflictClient(t *testing.T, e *env) {
	d1, d2, _, task, ok := twoWriters(t, e)
	if !ok {
		return
	}
	// The client strategy writes every push: the last pusher wins whatever its clock says.
	if o := d2.host.lastOutcome[rk("tasks", task)]; o.Status != client.StatusApplied {
		t.Errorf("d2's edit: status %q, want applied", o.Status)
	}
	if r, _ := e.dbTask(task); r["title"] != "d2 earlier edit" {
		t.Errorf("the database holds %q, want the last writer's row (d2)", r["title"])
	}
	d2.converge(t, "d2")
	if !d1.converge(t, "d1 loses its edit to the last writer") {
		return
	}
	if r, _ := d1.host.get("tasks", task); r["title"] != "d2 earlier edit" {
		t.Errorf("the overwritten device holds %q, want d2's row", r["title"])
	}
}

func conflictCreateOnly(t *testing.T, e *env) {
	d1, d2, seed, task, ok := twoWriters(t, e)
	if !ok {
		return
	}
	// Existing rows are never written over: d1's own edit already conflicted
	// with the database's original, and so did d2's.
	if o := d1.host.lastOutcome[rk("tasks", task)]; o.Status != client.StatusConflict {
		t.Errorf("d1's edit of an existing row: status %q, want conflict", o.Status)
	}
	if o := d2.host.lastOutcome[rk("tasks", task)]; o.Status != client.StatusConflict {
		t.Errorf("d2's edit of an existing row: status %q, want conflict", o.Status)
	}
	if r, _ := e.dbTask(task); r["title"] != "alpha task 0" {
		t.Errorf("the database holds %q, want the original row", r["title"])
	}
	for _, d := range []*device{d1, d2} {
		if r, _ := d.host.get("tasks", task); r["title"] != "alpha task 0" {
			t.Errorf("%s holds %q, want the database's original", d.name, r["title"])
		}
	}
	// A new row is still inserted.
	nt := e.f.NewID()
	d2.saveTask(nt, seed.a1, "created under create-only", false, e.at(40*time.Minute))
	d2.converge(t, "d2 creates a row")
	d1.converge(t, "d1 receives it")
	if r, ok := e.dbTask(nt); !ok || r["title"] != "created under create-only" {
		t.Errorf("the created row in the database: %v %v", r, ok)
	}
}

// scopes: two tokens see disjoint rows; pushes outside the scope are refused
// with reason scope and change nothing.
func scopes(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	da, db := e.newDevice("dev-alpha", tenantA), e.newDevice("dev-beta", tenantB)
	if !da.converge(t, "alpha first sync") || !db.converge(t, "beta first sync") {
		return
	}
	for _, id := range append([]string{seed.b1}, seed.tb...) {
		if _, ok := da.host.get("sites", id); ok {
			t.Errorf("alpha holds beta's site %s", id)
		}
		if _, ok := da.host.get("tasks", id); ok {
			t.Errorf("alpha holds beta's task %s", id)
		}
	}
	// A new task under a site of the other tenant, and an edit of an existing
	// row of the other tenant.
	outside := e.f.NewID()
	da.saveTask(outside, seed.b1, "into beta's site", false, e.at(10*time.Minute))
	da.saveTask(seed.tb[0], seed.b1, "alpha edits beta's task", true, e.at(11*time.Minute))
	if !da.converge(t, "push outside the scope") {
		return
	}
	for _, id := range []string{outside, seed.tb[0]} {
		o := da.host.lastOutcome[rk("tasks", id)]
		if o.Status != client.StatusRejected || o.Reason != "scope" {
			t.Errorf("push of %s outside the scope: status %q reason %q, want rejected/scope", id, o.Status, o.Reason)
		}
	}
	if _, ok := e.dbTask(outside); ok {
		t.Error("the task outside the scope reached the database")
	}
	if r, _ := e.dbTask(seed.tb[0]); r["title"] != "beta task 0" {
		t.Errorf("beta's task was changed to %q", r["title"])
	}
	db.converge(t, "beta after the refused pushes")
}

// constraintViolation: the database refuses one row of a batch; the others
// apply and the device is told.
func constraintViolation(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	d := e.newDevice("dev-a", tenantA)
	if !d.converge(t, "first sync") {
		return
	}
	good1, bad, good2 := e.f.NewID(), e.f.NewID(), e.f.NewID()
	d.saveTask(good1, seed.a1, "first good", false, e.at(10*time.Minute))
	d.saveTask(bad, seed.a1, strings.Repeat("x", maxTitle+1), false, e.at(10*time.Minute))
	d.saveTask(good2, seed.a1, "second good", false, e.at(10*time.Minute))
	if !d.converge(t, "a batch with one refused row") {
		return
	}
	if o := d.host.lastOutcome[rk("tasks", bad)]; o.Status != client.StatusRejected || o.Reason != "constraint" {
		t.Errorf("the row that breaks the constraint: status %q reason %q, want rejected/constraint", o.Status, o.Reason)
	}
	for _, id := range []string{good1, good2} {
		if r, ok := e.dbTask(id); !ok {
			t.Errorf("the good row %s did not apply (%v)", id, r)
		}
	}
	if _, ok := e.dbTask(bad); ok {
		t.Error("the row that breaks the constraint is in the database")
	}
	if _, ok := d.host.get("tasks", bad); ok {
		t.Error("the device still holds the refused row")
	}
}

// refusedToken: expired and wrongly signed tokens get 401 and no data; the
// same device syncs once it has a good token.
func refusedToken(t *testing.T, e *env) {
	e.seed()
	e.start()
	check := func(tok string) int {
		req, _ := http.NewRequest("GET", e.srv.URL+"/sync/check", nil)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	expired := mint(e.srv.secret, time.Now().Add(-time.Hour), "tenant_id:"+tenantA)
	wrongKey := mint("another-secret-another-secret-another-secret", time.Now().Add(time.Hour), "tenant_id:"+tenantA)
	for name, tok := range map[string]string{"expired": expired, "wrong key": wrongKey, "none": ""} {
		if code := check(tok); code != 401 {
			t.Errorf("%s token: status %d, want 401", name, code)
		}
	}
	if code := check(e.srv.token(time.Hour, "tenant_id:"+tenantA)); code != 200 {
		t.Errorf("good token: status %d, want 200", code)
	}

	d := e.newDevice("dev-a", tenantA, withToken(func(bool) string { return expired }))
	if err := d.sync(20 * time.Second); !isCycleEnded(err) {
		t.Errorf("a sync with a refused token ended with %v, want the cycle ended", err)
	}
	if d.host.count(client.EventAuthFailed) == 0 {
		t.Error("the device was not told auth-failed")
	}
	if n := len(d.host.snapshot("sites")); n != 0 {
		t.Errorf("a refused token received %d sites", n)
	}
	d.setToken(func(bool) string { return e.srv.token(time.Hour, "tenant_id:"+tenantA) })
	d.converge(t, "the same device with a good token")

	// A host that gives a good token only when asked to refresh recovers inside one sync.
	r := e.newDevice("dev-r", tenantA, withToken(func(refresh bool) string {
		if refresh {
			return e.srv.token(time.Hour, "tenant_id:"+tenantA)
		}
		return wrongKey
	}))
	r.converge(t, "a token refreshed after a 401")
}

// largeFirstSync: 5,000 rows page correctly and the download resumes after the
// server is stopped and started again part way.
func largeFirstSync(t *testing.T, e *env) {
	seed := e.seed()
	var rows []rec
	for i := 0; i < 5000; i++ {
		rows = append(rows, rec{"id": e.f.NewID(), "site_id": seed.a1, "title": "bulk", "done": "false", "updated_at": stamp(e.at(time.Minute))})
	}
	e.f.AddTasks(t, rows)
	e.start()
	// The first fill of since_changes is done when a device of the scope holds
	// everything; a pull during the fill answers with what is filled so far.
	if !e.newDevice("dev-warm", tenantA).converge(t, "the first fill") {
		return
	}
	d := e.newDevice("dev-a", tenantA)
	var stopped atomic.Bool
	d.hook = func(req *http.Request) {
		if d.pullCount() == 3 && stopped.CompareAndSwap(false, true) {
			e.srv.Stop()
		}
	}
	err := d.sync(60 * time.Second)
	if !stopped.Load() {
		t.Fatalf("the download ended before the third page (err %v, pulls %d)", err, d.pullCount())
	}
	if err == nil {
		t.Error("a sync across a stopped server reported success")
	}
	before := d.pullCount()
	if d.host.state.Cursor == "" && d.host.state.Staged == "" {
		t.Error("the device kept no resume point after three pages")
	}
	d.mu.Lock()
	d.hook = nil
	d.mu.Unlock()
	e.srv.Start()
	if !d.converge(t, "the download after the restart") {
		return
	}
	after := d.pullCount() - before
	if got := len(d.host.snapshot("tasks")); got != 5000+5 {
		t.Errorf("the device holds %d tasks, want 5005", got)
	}
	// 5,010 rows at 500 a page is 11 pages; resuming after 3 needs about 8.
	if after > 9 {
		t.Errorf("the download started over after the restart: %d more pulls (3 before)", after)
	}
}

// killedDuringPush: SIGKILL during a loop of pushes; after the restart every
// row is in the database once and the device agrees.
func killedDuringPush(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	d := e.newDevice("dev-a", tenantA)
	if !d.converge(t, "first sync") {
		return
	}
	const n = 2500
	ids := map[string]bool{}
	for i := 0; i < n; i++ {
		id := e.f.NewID()
		ids[id] = true
		d.saveTask(id, seed.a1, "pushed in a loop", false, e.at(10*time.Minute))
	}
	before := e.f.Count(t, "tasks")
	done := make(chan error, 1)
	go func() { done <- d.sync(60 * time.Second) }()
	deadline := time.Now().Add(30 * time.Second)
	killedAt := -1
	for time.Now().Before(deadline) {
		if c := e.f.Count(t, "tasks"); c > before {
			e.srv.Kill()
			killedAt = c - before
			break
		}
		time.Sleep(time.Millisecond)
	}
	if killedAt < 0 {
		t.Fatal("no pushed row reached the database before the deadline")
	}
	<-done
	t.Logf("killed with %d of %d rows in the database", killedAt, n)
	e.srv.Start()
	if !d.converge(t, "after the restart") {
		return
	}
	got := e.f.Rows(t, "tasks")
	seen := map[string]int{}
	for _, r := range got {
		seen[r["id"]]++
	}
	for id := range ids {
		if seen[id] != 1 {
			t.Errorf("task %s is in the database %d times, want once", id, seen[id])
		}
	}
	for id, c := range seen {
		if c != 1 {
			t.Errorf("task %s is duplicated %d times", id, c)
		}
	}
	if len(got) != before+n {
		t.Errorf("the database holds %d tasks, want %d", len(got), before+n)
	}
	// A device that never saw the push agrees with the database too.
	e.newDevice("dev-fresh", tenantA).converge(t, "a new device after the crash")
}

// purged: with the server's record of deletes aged out and purged, a device
// that was away longer resyncs and ends equal to the database.
func purged(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	away, near := e.newDevice("dev-away", tenantA), e.newDevice("dev-near", tenantA)
	if !away.converge(t, "away: first sync") || !near.converge(t, "near: first sync") {
		return
	}
	e.f.DeleteTask(t, seed.ta[0])
	e.f.DeleteTask(t, seed.t2[0])
	e.f.SetTask(t, seed.ta[1], "changed while away", true, e.at(15*time.Minute))
	// The second device sees the deletes: the journal holds them now.
	if !near.converge(t, "near: sees the deletes") {
		return
	}
	e.srv.Stop()
	e.f.AgeDeleted(t, 3)
	out, errs, err := e.srv.run(e.f.ServeEnv(), "purge", "--config", e.srv.cfg)
	if err != nil {
		// A product gap on some kinds (see the report); the server also purges
		// when it starts feeding, so the scenario goes on with that path.
		t.Errorf("`since purge` failed: %v\n%s\n%s", err, out, errs)
	}
	e.srv.Start()
	if !away.converge(t, "away: back after the purge") {
		return
	}
	found := false
	away.host.mu.Lock()
	for _, ev := range away.host.events {
		if ev.Kind == client.EventResyncRequired {
			found = true
			if ev.Reason != "purged" {
				t.Errorf("resync reason %q, want purged", ev.Reason)
			}
		}
	}
	away.host.mu.Unlock()
	if !found {
		t.Error("the device that was away longer than the retention was not told to download again")
	}
	near.converge(t, "near: after the purge")
}

// tableRemoved: a table taken out of the config is deleted from devices when
// removedTables is delete, and a new device never gets it.
func tableRemoved(t *testing.T, e *env) {
	e.seed()
	e.start()
	d := e.newDevice("dev-a", tenantA)
	if !d.converge(t, "first sync") {
		return
	}
	if len(d.host.snapshot("priorities")) != 3 {
		t.Fatalf("the device holds %d priorities before the change, want 3", len(d.host.snapshot("priorities")))
	}
	e.srv.Stop()
	e.opts.NoPriorities = true
	e.priorities = false
	e.srv.writeConfig(e.opts)
	e.srv.Start()
	if !d.converge(t, "after the table left the config") {
		return
	}
	deadline := time.Now().Add(30 * time.Second)
	for len(d.host.snapshot("priorities")) != 0 && time.Now().Before(deadline) {
		d.sync(20 * time.Second)
		time.Sleep(25 * time.Millisecond)
	}
	if n := len(d.host.snapshot("priorities")); n != 0 {
		t.Errorf("the device still holds %d priorities after the table was removed (removedTables: delete)", n)
	}
	if n := e.f.Count(t, "priorities"); n != 3 {
		t.Errorf("the database holds %d priorities, want 3: removing a table from the config must not touch the data", n)
	}
	f := e.newDevice("dev-fresh", tenantA)
	f.converge(t, "a new device")
	if n := len(f.host.snapshot("priorities")); n != 0 {
		t.Errorf("a new device received %d rows of a table that is not configured", n)
	}
	// The remaining tables still sync.
	e.f.AddTasks(t, []rec{{"id": e.f.NewID(), "site_id": firstSite(e), "title": "after the removal", "done": "false", "updated_at": stamp(e.at(time.Hour))}})
	d.converge(t, "a change after the removal")
}

func firstSite(e *env) string {
	for _, s := range e.f.Rows(e.t, "sites") {
		if s["tenant_id"] == tenantA {
			return s["id"]
		}
	}
	return ""
}

// farBehind: the same device id comes back, on a new client over the same
// stored state, with its cursor far behind a database that changed a lot.
func farBehind(t *testing.T, e *env) {
	seed := e.seed()
	e.start()
	d := e.newDevice("dev-same", tenantA)
	if !d.converge(t, "first sync") {
		return
	}
	var rows []rec
	for i := 0; i < 1500; i++ {
		rows = append(rows, rec{"id": e.f.NewID(), "site_id": seed.a2, "title": "while away", "done": "false", "updated_at": stamp(e.at(time.Minute))})
	}
	e.f.AddTasks(t, rows)
	for i := 0; i < 200; i++ {
		e.f.SetTask(t, rows[i]["id"], "changed again", true, e.at(2*time.Minute))
	}
	for i := 200; i < 400; i++ {
		e.f.DeleteTask(t, rows[i]["id"])
	}
	e.f.DeleteTask(t, seed.ta[0])
	back := e.newDevice("dev-same", tenantA, withHost(d.host), withLimit(100))
	back.converge(t, "the same device id, cursor far behind")
	if back.pullCount() < 10 {
		t.Errorf("the catch-up took %d pulls, want at least 10 pages of 100", back.pullCount())
	}
}

var _ = exec.Command
