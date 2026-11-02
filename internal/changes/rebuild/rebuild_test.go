package rebuild

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/changes/changestest"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// The test schema: sites carry their own scope, employees reach scope
// through sites (scopeFk) and exclude a column, statuses are unscoped.
func testConfig() *config.Config {
	return &config.Config{Tables: map[string]config.Table{
		"sites":     {Scopes: map[string]bool{"tenant_id": true, "site_id": true}},
		"employees": {ScopeFk: map[string]string{"site_id": "sites"}, Exclude: []string{"secret"}},
		"statuses":  {Unscoped: true},
	}}
}

func testCatalog() map[string]config.TableInfo {
	return map[string]config.TableInfo{
		"sites":     {PrimaryKey: []string{"id"}},
		"employees": {PrimaryKey: []string{"id"}},
		"statuses":  {PrimaryKey: []string{"id"}},
	}
}

const (
	scope7 = "site_id:7,tenant_id:42"
	scope8 = "site_id:8,tenant_id:42"
)

// hash1 are the configuration hashes the rebuilds run under.
var hash1 = map[string]string{"sites": "hash-sites", "employees": "hash-employees", "statuses": "hash-statuses"}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// source is an in-memory set of source tables. Keys that are integers
// sort as integers, as an integer primary key does in the database, so
// the source's order differs from the text order of since_changes.
type source struct {
	mu     sync.Mutex
	tables map[string]map[string]map[string]any
	// scans records the after key of every ScanTable call, by table.
	scans []scanCall
	// failScan fails the ScanTable call with this number (from 1), once.
	failScan, calls int
	// probes records the number of keys of every Exists call.
	probes []int
	// onScan, when set, runs at every ScanTable call.
	onScan func()
}

type scanCall struct {
	table string
	after string
	first bool
}

var errScan = errors.New("scan failed")

func newSource() *source { return &source{tables: map[string]map[string]map[string]any{}} }

func (s *source) put(table, key string, values map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tables[table] == nil {
		s.tables[table] = map[string]map[string]any{}
	}
	s.tables[table][key] = values
}

func (s *source) drop(table, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tables[table], key)
}

// less is the source's key order.
func less(a, b string) bool {
	x, errA := strconv.Atoi(a)
	y, errB := strconv.Atoi(b)
	if errA == nil && errB == nil {
		return x < y
	}
	return a < b
}

func (s *source) ScanTable(_ context.Context, table string, after *string, limit int) ([]Row, string, bool, error) {
	s.mu.Lock()
	s.calls++
	call := scanCall{table: table, first: after == nil}
	if after != nil {
		call.after = *after
	}
	s.scans = append(s.scans, call)
	fail := s.calls == s.failScan
	hook := s.onScan
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	if fail {
		return nil, "", false, errScan
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for k := range s.tables[table] {
		if after == nil || less(*after, k) {
			keys = append(keys, k)
		}
	}
	slices.SortFunc(keys, func(a, b string) int {
		switch {
		case less(a, b):
			return -1
		case less(b, a):
			return 1
		}
		return 0
	})
	more := len(keys) > limit
	if more {
		keys = keys[:limit]
	}
	rows := make([]Row, len(keys))
	for i, k := range keys {
		rows[i] = Row{Key: k, Values: s.tables[table][k]}
	}
	last := ""
	if len(keys) > 0 {
		last = keys[len(keys)-1]
	}
	return rows, last, more, nil
}

func (s *source) Exists(_ context.Context, table string, keys []string) (map[string]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.probes = append(s.probes, len(keys))
	out := map[string]bool{}
	for _, k := range keys {
		if _, ok := s.tables[table][k]; ok {
			out[k] = true
		}
	}
	return out, nil
}

func site(id string, siteN int64) map[string]any {
	return map[string]any{"id": id, "tenant_id": int64(42), "site_id": siteN, "name": "site " + id}
}

func emp(id, siteID string) map[string]any {
	v := map[string]any{"id": id, "name": "emp " + id, "secret": "x", "site_id": nil}
	if siteID != "" {
		v["site_id"] = siteID
	}
	return v
}

// seed fills the source with two sites, three employees (one without a
// site) and a few statuses.
func seed(s *source) {
	s.put("sites", "s1", site("s1", 7))
	s.put("sites", "s2", site("s2", 8))
	s.put("employees", "e1", emp("e1", "s1"))
	s.put("employees", "e2", emp("e2", "s2"))
	s.put("employees", "e3", emp("e3", ""))
	for _, k := range []string{"9", "10", "100", "2"} {
		s.put("statuses", k, map[string]any{"id": k})
	}
}

type harness struct {
	t   *testing.T
	db  *changestest.DB
	src *source
	a   *apply.Applier
	r   *Rebuilder
	// written sums what the Written hook reported.
	written int64
}

func newHarness(t *testing.T, batch, every int) *harness {
	h := &harness{t: t, db: changestest.New(), src: newSource()}
	h.a = apply.New(testConfig(), testCatalog(), apply.Options{BatchRows: batch, Log: quiet})
	h.r = New(testConfig(), testCatalog(), h.a, h.src, Options{BatchRows: batch, ProgressEvery: every, Log: quiet,
		Written: func(n int64) { h.written += n }})
	return h
}

// mark sets the rebuild mark as the feeder does.
func (h *harness) mark(reason string) {
	h.db.Mu.Lock()
	defer h.db.Mu.Unlock()
	data, _ := json.Marshal(Mark{Reason: reason, From: "0/1"})
	h.db.Docs[changes.DocRebuild] = data
}

func (h *harness) run(reason string) Result {
	h.t.Helper()
	res, err := h.r.Run(context.Background(), h.db, reason, hash1)
	if err != nil {
		h.t.Fatalf("Run: %v", err)
	}
	return res
}

func (h *harness) live(table, doc string) changes.Entry {
	h.t.Helper()
	e, ok := h.db.Live(table, doc)
	if !ok {
		h.t.Fatalf("%s/%s: no live entry", table, doc)
	}
	return e
}

// positions maps every row (live and deleted) to its position.
func (h *harness) positions() map[changestest.Key]int64 {
	out := map[changestest.Key]int64{}
	for _, e := range h.db.All() {
		out[changestest.Key{Table: e.SourceTable, Doc: e.DocID, Scope: e.Scope}] = e.Position
	}
	return out
}

// liveSet is every live entry without its positions, for comparing two
// tables built differently.
func liveSet(db *changestest.DB) map[[2]string]string {
	out := map[[2]string]string{}
	for _, e := range db.All() {
		if e.Deleted {
			continue
		}
		v, p := "<nil>", "<nil>"
		if e.Version != nil {
			v = *e.Version
		}
		if e.Parent != nil {
			p = *e.Parent
		}
		out[[2]string{e.SourceTable, e.DocID}] = e.Scope + "|" + v + "|" + p
	}
	return out
}

// versionOf is the version pull computes: the synced columns only.
func versionOf(table string, values map[string]any) string {
	t := testConfig().Tables[table]
	synced := version.Row{}
	for k, v := range values {
		if !t.Excluded(k) {
			synced[k] = v
		}
	}
	return version.Of(synced)
}

// checkEqual checks that the live entries are exactly the source rows,
// with the versions pull computes.
func (h *harness) checkEqual() {
	h.t.Helper()
	n := 0
	for table, rows := range h.src.tables {
		for key, values := range rows {
			e := h.live(table, key)
			if e.Version == nil || *e.Version != versionOf(table, values) {
				h.t.Errorf("%s/%s: version %v", table, key, e.Version)
			}
			n++
		}
	}
	if got := len(liveSet(h.db)); got != n {
		h.t.Errorf("%d live entries, %d source rows", got, n)
	}
	h.db.Mu.Lock()
	defer h.db.Mu.Unlock()
	if h.db.Applied != h.db.Counter {
		h.t.Errorf("applied_through %d, counter %d", h.db.Applied, h.db.Counter)
	}
}

func (h *harness) doc(id string) (json.RawMessage, bool) { return h.db.Doc(id) }

// A first setup fills since_changes from the source, exactly as the feed
// would have written the same rows, and records where it ended.
func TestFirstSetupFills(t *testing.T) {
	h := newHarness(t, 2, 10)
	seed(h.src)
	h.mark(changes.RebuildNeverFed)
	res := h.run("")
	h.checkEqual()
	if !res.FirstSetup || res.Resumed || res.Scanned != 9 || res.Written != 9 || res.Deleted != 0 || h.written != 9 {
		t.Errorf("result %+v, written hook %d", res, h.written)
	}
	if e := h.live("sites", "s1"); e.Scope != scope7 {
		t.Errorf("s1 = %+v", e)
	}
	if e := h.live("employees", "e2"); e.Scope != scope8 || e.Parent == nil || *e.Parent != "s2" {
		t.Errorf("e2 = %+v", e)
	}
	if e := h.live("employees", "e3"); e.Scope != changes.ScopeNone || e.Parent != nil {
		t.Errorf("e3, without a site = %+v", e)
	}
	if e := h.live("statuses", "10"); e.Scope != changes.ScopeEveryone {
		t.Errorf("status = %+v", e)
	}
	// Parents are written before their children.
	if h.live("sites", "s2").Position > h.live("employees", "e2").Position {
		t.Error("a child was written before its parent")
	}
	if _, ok := h.doc(changes.DocRebuild); ok {
		t.Error("the mark is still set")
	}
	if d, _ := h.doc(changes.DocSetupEnd); string(d) != `{"n":9}` {
		t.Errorf("setup end = %s, want the counter 9", d)
	}
	wantHash, _ := changes.EncodeConfigHash(hash1)
	if d, _ := h.doc(changes.DocConfigHash); string(d) != string(wantHash) {
		t.Errorf("config hash = %s", d)
	}

	// The same rows applied by the feed, one transaction each in an
	// arbitrary order, leave the same live entries.
	feed := changestest.New()
	a := apply.New(testConfig(), testCatalog(), apply.Options{Log: quiet})
	for _, table := range []string{"employees", "statuses", "sites"} {
		for key, values := range h.src.tables[table] {
			if _, _, err := a.Apply(context.Background(), feed, apply.Txn{Changes: []apply.Change{{Table: table, Op: apply.Insert, Key: key, Values: values}}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	want, got := liveSet(feed), liveSet(h.db)
	if len(want) != len(got) {
		t.Fatalf("feed-built %d entries, rebuilt %d", len(want), len(got))
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%v: rebuilt %q, feed-built %q", k, got[k], v)
		}
	}
}

// A second run, with nothing changed in the source, writes nothing and
// records no setup end (it is not a first setup).
func TestSecondRunWritesNothing(t *testing.T) {
	h := newHarness(t, 3, 1)
	seed(h.src)
	h.mark(changes.RebuildNeverFed)
	h.run("")
	before := h.positions()
	h.db.Mu.Lock()
	counter, commits := h.db.Counter, h.db.Commits
	h.db.Mu.Unlock()
	res := h.run("")
	if res.Written != 0 || res.Deleted != 0 || res.FirstSetup || res.Reason != changes.RebuildOnDemand {
		t.Errorf("second run %+v", res)
	}
	h.db.Mu.Lock()
	defer h.db.Mu.Unlock()
	if h.db.Counter != counter || h.db.Commits != commits {
		t.Errorf("counter %d -> %d, entry commits %d -> %d", counter, h.db.Counter, commits, h.db.Commits)
	}
	if !mapsEqual(before, h.positionsLocked()) {
		t.Error("positions moved")
	}
}

func (h *harness) positionsLocked() map[changestest.Key]int64 {
	out := map[changestest.Key]int64{}
	for k, e := range h.db.Rows {
		out[k] = e.Position
	}
	return out
}

func mapsEqual(a, b map[changestest.Key]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// A row that changed while the feed was down gets a new entry; the others
// keep their positions.
func TestChangedRow(t *testing.T) {
	h := newHarness(t, 2, 10)
	seed(h.src)
	h.run("")
	before := h.positions()
	changed := emp("e1", "s1")
	changed["name"] = "renamed"
	h.src.put("employees", "e1", changed)
	// An excluded column changes nothing.
	quiet := emp("e2", "s2")
	quiet["secret"] = "other"
	h.src.put("employees", "e2", quiet)
	res := h.run("")
	if res.Written != 1 {
		t.Fatalf("written %d, want 1", res.Written)
	}
	h.checkEqual()
	after := h.positions()
	for k, p := range before {
		moved := after[k] != p
		if moved != (k.Doc == "e1") {
			t.Errorf("%v: position %d -> %d", k, p, after[k])
		}
	}
	if e := h.live("employees", "e1"); e.Edits != 2 {
		t.Errorf("edits %d, want 2", e.Edits)
	}
}

// A row deleted while the feed was down is marked deleted, last, children
// before parents; a child left without its parent moves to no scope.
func TestDeletedRows(t *testing.T) {
	h := newHarness(t, 2, 10)
	seed(h.src)
	h.src.put("employees", "e4", emp("e4", "s1"))
	h.run("")
	h.src.drop("sites", "s1")
	h.src.drop("employees", "e1")
	h.src.drop("employees", "e4")
	h.src.drop("sites", "s2") // e2 stays, with no parent now
	res := h.run("")
	if res.Deleted != 4 {
		t.Fatalf("deleted %d, want 4", res.Deleted)
	}
	h.checkEqual()
	h.db.Mu.Lock()
	rows := h.db.Rows
	h.db.Mu.Unlock()
	pos := func(table, doc, scope string) int64 {
		e, ok := rows[changestest.Key{Table: table, Doc: doc, Scope: scope}]
		if !ok || !e.Deleted {
			t.Fatalf("%s/%s/%s: not deleted", table, doc, scope)
		}
		return e.Position
	}
	if pos("employees", "e1", scope7) > pos("sites", "s1", scope7) || pos("employees", "e4", scope7) > pos("sites", "s1", scope7) {
		t.Error("a parent was deleted before its child")
	}
	if e := h.live("employees", "e2"); e.Scope != changes.ScopeNone {
		t.Errorf("e2 without its site = %+v", e)
	}
	if !rows[changestest.Key{Table: "employees", Doc: "e2", Scope: scope8}].Deleted {
		t.Error("e2's old scope row is not marked deleted")
	}
}

// A parent that moved scope while the feed was down moves, and its
// children follow it.
func TestMovedScope(t *testing.T) {
	h := newHarness(t, 2, 10)
	seed(h.src)
	h.run("")
	h.src.put("sites", "s1", site("s1", 8))
	res := h.run("")
	if e := h.live("sites", "s1"); e.Scope != scope8 {
		t.Errorf("s1 = %+v", e)
	}
	if e := h.live("employees", "e1"); e.Scope != scope8 {
		t.Errorf("e1 did not follow its site: %+v", e)
	}
	h.db.Mu.Lock()
	for _, k := range []changestest.Key{{Table: "sites", Doc: "s1", Scope: scope7}, {Table: "employees", Doc: "e1", Scope: scope7}} {
		if !h.db.Rows[k].Deleted {
			t.Errorf("%v: the old scope's row is not marked deleted", k)
		}
	}
	h.db.Mu.Unlock()
	// Two rows move, each with its exit row.
	if res.Written != 4 {
		t.Errorf("written %d, want 4", res.Written)
	}
	h.checkEqual()
}

// A child whose parent the feed never wrote has scope "": the rebuild's
// insert of the parent gives it the parent's scope.
func TestChildOfUnfedParent(t *testing.T) {
	h := newHarness(t, 2, 10)
	seed(h.src)
	// The feed wrote the child alone, during the first start before the
	// rebuild ran: its parent had no entry.
	if _, _, err := h.a.Apply(context.Background(), h.db, apply.Txn{Changes: []apply.Change{{Table: "employees", Op: apply.Insert, Key: "e1", Values: emp("e1", "s1")}}}); err != nil {
		t.Fatal(err)
	}
	if e := h.live("employees", "e1"); e.Scope != changes.ScopeNone {
		t.Fatalf("e1 before the rebuild = %+v", e)
	}
	h.mark(changes.RebuildNeverFed)
	h.run("")
	if e := h.live("employees", "e1"); e.Scope != scope7 || e.Parent == nil || *e.Parent != "s1" {
		t.Errorf("e1 after the rebuild = %+v", e)
	}
	h.checkEqual()
}

// Keys whose text order differs from the source's order (9 and 10): the
// deletes page since_changes in its own order and probe the source by
// key, so no live entry is marked deleted.
func TestTextOrderKeys(t *testing.T) {
	h := newHarness(t, 2, 1)
	for i := 1; i <= 25; i++ {
		k := strconv.Itoa(i)
		h.src.put("statuses", k, map[string]any{"id": k})
	}
	h.run("")
	res := h.run("")
	if res.Deleted != 0 || res.Written != 0 || res.Checked != 25 {
		t.Errorf("second run %+v", res)
	}
	h.checkEqual()
}

// An interrupted rebuild resumes from its recorded progress, and the end
// result is the clean run's.
func TestInterruptAndResume(t *testing.T) {
	clean := newHarness(t, 2, 1)
	big(clean.src)
	clean.mark(changes.RebuildNeverFed)
	clean.run("")

	h := newHarness(t, 2, 1)
	big(h.src)
	h.mark(changes.RebuildNeverFed)
	// The scan order is sites (3 batches for 5 rows), statuses (one empty
	// page), employees (5 batches for 9 rows): fail the second batch of
	// employees.
	h.src.failScan = 6
	if _, err := h.r.Run(context.Background(), h.db, "", hash1); !errors.Is(err, errScan) {
		t.Fatalf("Run = %v, want the scan error", err)
	}
	m := readMark(t, h.db)
	if m.Progress == nil || m.Progress.Phase != phaseScan || m.Progress.Table != "employees" || m.Progress.Key == nil || *m.Progress.Key != "e2" {
		t.Fatalf("progress %+v", m.Progress)
	}
	h.src.scans = nil
	res := h.run("")
	if !res.Resumed || !res.FirstSetup {
		t.Errorf("resumed run %+v", res)
	}
	if first := h.src.scans[0]; first.table != "employees" || first.after != "e2" {
		t.Errorf("resumed with %+v, want employees after e2", first)
	}
	for _, c := range h.src.scans {
		if c.table == "sites" {
			t.Errorf("the resumed run scanned sites again: %+v", c)
		}
	}
	if !equalLive(liveSet(clean.db), liveSet(h.db)) {
		t.Error("the resumed run's entries differ from a clean run's")
	}
	h.checkEqual()
	if d, _ := h.doc(changes.DocSetupEnd); d == nil {
		t.Error("no setup end after the resumed first setup")
	}
}

// big fills the source with more rows than a few batches hold.
func big(s *source) {
	for i := 1; i <= 5; i++ {
		id := "s" + strconv.Itoa(i)
		s.put("sites", id, site(id, int64(6+i)))
	}
	for i := 1; i <= 9; i++ {
		id := "e" + strconv.Itoa(i)
		s.put("employees", id, emp(id, "s"+strconv.Itoa(1+i%5)))
	}
}

func readMark(t *testing.T, db *changestest.DB) Mark {
	t.Helper()
	data, ok := db.Doc(changes.DocRebuild)
	if !ok {
		t.Fatal("no rebuild mark")
	}
	var m Mark
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func equalLive(a, b map[[2]string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// Progress counts only for the reason and the configuration hash it was
// recorded under: a new reason, or a new hash, starts from the beginning.
func TestProgressOfAnotherReasonOrHashRestarts(t *testing.T) {
	for _, c := range []struct {
		name         string
		reason, hash string
	}{
		{"reason", "the slot was lost again", ""},
		{"hash", changes.RebuildNeverFed, "another-hash"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, 2, 1)
			big(h.src)
			k := "e2"
			data, _ := json.Marshal(Mark{Reason: c.reason, From: "0/2",
				Progress: &Progress{Reason: changes.RebuildNeverFed, Hash: digest(h.r.Order(), hash1), Phase: phaseScan, Table: "employees", Key: &k}})
			if c.name == "hash" {
				data, _ = json.Marshal(Mark{Reason: c.reason, From: "0/2",
					Progress: &Progress{Reason: c.reason, Hash: c.hash, Phase: phaseScan, Table: "employees", Key: &k}})
			}
			h.db.Docs[changes.DocRebuild] = data
			res := h.run("")
			if res.Resumed {
				t.Error("resumed from progress that does not count")
			}
			if first := h.src.scans[0]; first.table != "sites" || !first.first {
				t.Errorf("first scan %+v, want sites from the beginning", first)
			}
			h.checkEqual()
		})
	}
}

// Progress in the delete phase resumes there: no table is scanned again.
func TestResumeInDeletes(t *testing.T) {
	h := newHarness(t, 2, 1)
	big(h.src)
	h.run("")
	h.src.drop("employees", "e9")
	h.src.drop("employees", "e1")
	k := "e5"
	data, _ := json.Marshal(Mark{Reason: changes.RebuildOnDemand,
		Progress: &Progress{Reason: changes.RebuildOnDemand, Hash: digest(h.r.Order(), hash1), Phase: phaseDeletes, Table: "employees", Key: &k}})
	h.db.Docs[changes.DocRebuild] = data
	h.src.scans = nil
	res := h.run("")
	if len(h.src.scans) != 0 {
		t.Errorf("tables scanned again: %+v", h.src.scans)
	}
	// e1 sorts before the recorded key, where the interrupted run had
	// already looked; the resumed run looks only after it, so here it
	// deletes e9 alone.
	if res.Deleted != 1 {
		t.Errorf("deleted %d, want 1 (e9, after the recorded key)", res.Deleted)
	}
	if _, ok := h.db.Live("employees", "e9"); ok {
		t.Error("e9 is still live")
	}
}

// A mark the feeder replaced while the rebuild ran is left for its own
// run: the rebuild does not clear it.
func TestMarkReplacedMeanwhile(t *testing.T) {
	h := newHarness(t, 2, 100)
	seed(h.src)
	h.mark(changes.RebuildNeverFed)
	h.src.onScan = func() {
		h.src.onScan = nil
		h.mark("the slot was lost")
	}
	if _, err := h.r.Run(context.Background(), h.db, "", hash1); !errors.Is(err, errMarkChanged) {
		t.Fatalf("Run = %v, want errMarkChanged", err)
	}
	if m := readMark(t, h.db); m.Reason != "the slot was lost" {
		t.Errorf("mark %+v", m)
	}
	if _, ok := h.doc(changes.DocSetupEnd); ok {
		t.Error("setup end recorded for a rebuild that did not finish")
	}
}

// Without a mark, Run sets one for its reason first, so a crash leaves it
// for the next start to finish.
func TestRunSetsTheMarkFirst(t *testing.T) {
	h := newHarness(t, 2, 100)
	seed(h.src)
	h.src.failScan = 1
	if _, err := h.r.Run(context.Background(), h.db, changes.RebuildConfigChanged, hash1); err == nil {
		t.Fatal("no error")
	}
	if m := readMark(t, h.db); m.Reason != changes.RebuildConfigChanged {
		t.Errorf("mark %+v", m)
	}
	res := h.run("")
	if res.Reason != changes.RebuildConfigChanged || res.FirstSetup {
		t.Errorf("result %+v", res)
	}
	if _, ok := h.doc(changes.DocRebuild); ok {
		t.Error("the mark is still set")
	}
}

// Every batch is its own short source transaction: positions are
// contiguous and applied_through moves at the end of each.
func TestBatchesAreTransactions(t *testing.T) {
	h := newHarness(t, 2, 100)
	for i := 0; i < 7; i++ {
		k := strconv.Itoa(i)
		h.src.put("statuses", k, map[string]any{"id": k})
	}
	start := time.Now()
	h.r.opts.Now = func() time.Time { return start }
	h.run("")
	h.db.Mu.Lock()
	defer h.db.Mu.Unlock()
	// A full batch commits its entries, then moves applied_through in a
	// commit of its own; the last, shorter one does both at once.
	if moves := slices.Compact(slices.Clone(h.db.AppliedAt)); !slices.Equal(moves, []int64{0, 2, 4, 6, 7}) {
		t.Errorf("applied_through after each commit: %v, want one move per batch", h.db.AppliedAt)
	}
	for _, e := range h.db.Rows {
		if !e.ChangedAt.Equal(start) {
			t.Errorf("%s changed at %v, want the scan time", e.DocID, e.ChangedAt)
		}
	}
}

// reconfigure replaces the rebuilder and applier of h with ones for cfg,
// as a restart with an edited configuration does; the source and
// since_changes stay.
func (h *harness) reconfigure(cfg *config.Config, tables map[string]config.TableInfo, opts Options) {
	opts.Log = quiet
	if opts.BatchRows == 0 {
		opts.BatchRows = 2
	}
	h.a = apply.New(cfg, tables, apply.Options{BatchRows: opts.BatchRows, Log: quiet})
	h.r = New(cfg, tables, h.a, h.src, opts)
}

// withoutTables is the test configuration minus the named tables.
func withoutTables(names ...string) (*config.Config, map[string]config.TableInfo) {
	cfg, cat := testConfig(), testCatalog()
	for _, n := range names {
		delete(cfg.Tables, n)
		delete(cat, n)
	}
	return cfg, cat
}

func (h *harness) stillLive(table string) int {
	n := 0
	for _, e := range h.db.All() {
		if e.SourceTable == table && !e.Deleted {
			n++
		}
	}
	return n
}

// Tables that left the configuration while their entries stayed: with
// removedTables "delete" their live entries are marked deleted, children
// before parents, and the configured tables are untouched.
func TestRemovedTablesAreMarkedDeleted(t *testing.T) {
	h := newHarness(t, 2, 100)
	seed(h.src)
	h.run("")
	live := h.stillLive("sites")
	cfg, cat := withoutTables("employees", "statuses")
	h.reconfigure(cfg, cat, Options{RemovedTables: config.RemovedTablesDelete})
	before := h.positions()
	res, err := h.r.Run(context.Background(), h.db, "", map[string]string{"sites": hash1["sites"]})
	if err != nil {
		t.Fatal(err)
	}
	if res.Deleted != 7 || res.Written != 7 {
		t.Errorf("result %+v, want the 3 employees and 4 statuses marked deleted", res)
	}
	if h.stillLive("employees") != 0 || h.stillLive("statuses") != 0 {
		t.Errorf("entries of the removed tables are still live")
	}
	if h.stillLive("sites") != live {
		t.Errorf("a configured table lost entries")
	}
	// Children first: employees carry a parent key, statuses do not.
	var lastEmp, firstStatus int64
	firstStatus = 1 << 62
	for _, e := range h.db.All() {
		if !e.Deleted {
			continue
		}
		switch e.SourceTable {
		case "employees":
			lastEmp = max(lastEmp, e.Position)
		case "statuses":
			firstStatus = min(firstStatus, e.Position)
		}
	}
	if lastEmp == 0 || lastEmp > firstStatus {
		t.Errorf("employees deleted up to %d, statuses from %d: children must go first", lastEmp, firstStatus)
	}
	for k, p := range h.positions() {
		if k.Table == "sites" && before[k] != p {
			t.Errorf("%v moved from %d to %d", k, before[k], p)
		}
	}
	if len(h.src.scans) == 0 {
		t.Fatal("nothing scanned")
	}
	h.db.Mu.Lock()
	defer h.db.Mu.Unlock()
	if h.db.Applied != h.db.Counter {
		t.Errorf("applied_through %d, counter %d", h.db.Applied, h.db.Counter)
	}
	hashes, _ := h.db.Docs[changes.DocConfigHash]
	if got, _ := changes.DecodeConfigHash(hashes); got["statuses"] != "" || got["sites"] == "" {
		t.Errorf("stored hashes %v: the removed table must go, the others stay", got)
	}
}

// With removedTables "keep" (the default) the entries stay and the rebuild
// only says so.
func TestRemovedTablesAreKept(t *testing.T) {
	for _, setting := range []string{"", config.RemovedTablesKeep} {
		h := newHarness(t, 2, 100)
		seed(h.src)
		h.run("")
		var logged strings.Builder
		cfg, cat := withoutTables("employees", "statuses")
		h.reconfigure(cfg, cat, Options{RemovedTables: setting})
		h.r.opts.Log = slog.New(slog.NewTextHandler(&logged, nil))
		before := h.positions()
		res := h.run("")
		if res.Deleted != 0 || res.Written != 0 {
			t.Errorf("setting %q: result %+v, want nothing written", setting, res)
		}
		if h.stillLive("employees") != 3 || h.stillLive("statuses") != 4 {
			t.Errorf("setting %q: entries of the removed tables were touched", setting)
		}
		if !maps.Equal(before, h.positions()) {
			t.Errorf("setting %q: positions changed", setting)
		}
		out := logged.String()
		for _, want := range []string{"table=employees", `"live entries"=3`, "table=statuses", `"live entries"=4`, "keep"} {
			if !strings.Contains(out, want) {
				t.Errorf("setting %q: log lacks %q:\n%s", setting, want, out)
			}
		}
		if strings.Count(out, "table=statuses") != 1 {
			t.Errorf("setting %q: the table is named more than once:\n%s", setting, out)
		}
	}
}

// A mark that names tables rebuilds those tables alone; the stored hashes
// of the others stay as they were.
func TestMarkNamesTheTablesToRebuild(t *testing.T) {
	h := newHarness(t, 2, 100)
	seed(h.src)
	h.run("")
	h.src.scans = nil
	h.src.probes = nil
	h.src.drop("employees", "e2")
	data, _ := json.Marshal(Mark{Reason: changes.RebuildConfigChanged, From: "0/1", Tables: []string{"employees"}})
	h.db.Docs[changes.DocRebuild] = data
	newHashes := maps.Clone(hash1)
	newHashes["employees"] = "hash-employees-2"
	newHashes["sites"] = "hash-sites-2" // changed meanwhile, not marked: stays as stored
	res, err := h.r.Run(context.Background(), h.db, "", newHashes)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range h.src.scans {
		if c.table != "employees" {
			t.Errorf("scanned %s, only employees was marked", c.table)
		}
	}
	if !slices.Equal(res.Tables, []string{"employees"}) || res.Scanned != 2 || res.Deleted != 1 {
		t.Errorf("result %+v", res)
	}
	raw, _ := h.doc(changes.DocConfigHash)
	got, _ := changes.DecodeConfigHash(raw)
	if got["employees"] != "hash-employees-2" || got["sites"] != hash1["sites"] || got["statuses"] != hash1["statuses"] {
		t.Errorf("stored hashes %v", got)
	}
}

// A mark that names only a removed table scans nothing.
func TestMarkOfRemovedTablesOnlyScansNothing(t *testing.T) {
	h := newHarness(t, 2, 100)
	seed(h.src)
	h.run("")
	cfg, cat := withoutTables("statuses")
	h.reconfigure(cfg, cat, Options{RemovedTables: config.RemovedTablesDelete})
	h.src.scans = nil
	data, _ := json.Marshal(Mark{Reason: changes.RebuildConfigChanged, Tables: []string{"statuses"}})
	h.db.Docs[changes.DocRebuild] = data
	res := h.run("")
	if len(h.src.scans) != 0 || res.Deleted != 4 {
		t.Errorf("scans %v, result %+v", h.src.scans, res)
	}
}

// The delete phase asks the source about probeRows keys at a time.
func TestDeletePhaseProbesInBatches(t *testing.T) {
	h := newHarness(t, 100, 100)
	for i := 0; i < 25; i++ {
		k := strconv.Itoa(i)
		h.src.put("statuses", k, map[string]any{"id": k})
	}
	h.reconfigure(testConfig(), testCatalog(), Options{BatchRows: 100, ProbeRows: 10})
	h.run("")
	h.src.drop("statuses", "3")
	h.src.probes = nil
	res := h.run("")
	if res.Deleted != 1 {
		t.Errorf("deleted %d, want 1", res.Deleted)
	}
	if !slices.Equal(h.src.probes, []int{10, 10, 5}) {
		t.Errorf("probe sizes %v, want 10, 10 and 5", h.src.probes)
	}
}
