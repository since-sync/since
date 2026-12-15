package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// An in-memory since_changes and source, enough to drive pull: the
// entries, the bookkeeping rows, the generations, and the source rows.

type memStore struct {
	changes.Store // methods pull never calls
	entries       []changes.Entry
	docs          map[string]string // bookkeeping rows' data
	gens          []changes.Generation
	identity      string
	vouch         string // the reason Vouch gives
	reads         int    // read transactions begun
	horizon       int64  // the purge horizon: a position below it is purged
	// keyCols are the key columns of tables not configured.
	keyCols  map[string][]string
	countErr error // CountLive fails with it
	noCount  bool  // CountLive fails: the estimate is off
}

func (s *memStore) PurgeHorizon(context.Context) (int64, error) { return s.horizon, nil }
func (s *memStore) KeyColumns(_ context.Context, table string) ([]string, bool, error) {
	c, ok := s.keyCols[table]
	return c, ok, nil
}

func (s *memStore) Identity(context.Context) (string, error) { return s.identity, nil }
func (s *memStore) Generations(context.Context) ([]changes.Generation, error) {
	return s.gens, nil
}
func (s *memStore) Vouch(_ context.Context, identity, gen string, pos int64) (string, error) {
	if s.vouch != "" {
		return s.vouch, nil
	}
	if identity != s.identity || !slices.ContainsFunc(s.gens, func(g changes.Generation) bool { return g.ID == gen }) {
		return changes.ReasonRestored, nil
	}
	if pos < s.horizon {
		return changes.ReasonPurged, nil
	}
	return "", nil
}
func (s *memStore) AppliedThrough(context.Context) (int64, error) {
	var v struct{ N int64 }
	json.Unmarshal([]byte(s.docs[changes.DocAppliedThrough]), &v)
	return v.N, nil
}
func (s *memStore) BeginRead(context.Context) (changes.ReadTx, error) {
	s.reads++
	return &memTx{s: s}, nil
}

type memTx struct {
	changes.ReadTx
	s *memStore
}

func (t *memTx) Rollback(context.Context) error { return nil }
func (t *memTx) Get(_ context.Context, doc string) (json.RawMessage, bool, error) {
	d, ok := t.s.docs[doc]
	return json.RawMessage(d), ok, nil
}
func (t *memTx) Lookup(_ context.Context, table string, ids []string) (map[string]changes.Entry, error) {
	out := map[string]changes.Entry{}
	for _, e := range t.s.entries {
		if e.SourceTable == table && !e.Deleted && slices.Contains(ids, e.DocID) {
			out[e.DocID] = e
		}
	}
	return out, nil
}

// Page is the reference semantics of changes.PageSource.
func (t *memTx) Page(_ context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	var out []changes.Entry
	for _, e := range t.s.entries {
		if slices.Contains(scopes, e.Scope) && changes.ComparePositions(e.At(), after) > 0 && e.Position <= upTo && !(skipDeleted && e.Deleted) {
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b changes.Entry) int { return changes.ComparePositions(a.At(), b.At()) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
func (t *memTx) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	p, _ := t.Page(ctx, scopes, after, upTo, 1, false)
	return len(p) > 0, nil
}

type memReader struct {
	connector.Reader
	rows map[string]map[string]version.Row // table, key, values
}

func (r *memReader) Fetch(_ context.Context, table string, keys []string) ([]connector.Row, error) {
	var out []connector.Row
	for _, k := range keys {
		if v, ok := r.rows[table][k]; ok {
			out = append(out, connector.Row{Table: table, Key: k, Values: v, Version: version.Of(v)})
		}
	}
	return out, nil
}

const memCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true } },
    "training_records": { "scopeFk": { "employee_id": "employees" } },
    "badges": { "scopes": { "tenant_id": true, "site_id": true } }
  }
}`

const k7, k8, k9 = "site_id:7,tenant_id:42", "site_id:8,tenant_id:42", "site_id:9,tenant_id:42"

type world struct {
	t      *testing.T
	store  *memStore
	reader *memReader
	p      *Puller
	pos    int64
	// txn, when set, is the Txn of the entries written: they belong to
	// one source transaction starting there. 0 leaves Txn unset.
	txn int64
}

func newWorld(t *testing.T) *world {
	t.Helper()
	cfg, err := config.Parse([]byte(memCfg), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string]config.TableInfo{
		"employees":        {PrimaryKey: []string{"id"}},
		"training_records": {PrimaryKey: []string{"id"}, ForeignKeys: []config.ForeignKey{{Columns: []string{"employee_id"}, TargetTable: "employees", TargetColumns: []string{"id"}}}},
		"badges":           {PrimaryKey: []string{"id"}, ForeignKeys: []config.ForeignKey{{Columns: []string{"employee_id"}, TargetTable: "employees", TargetColumns: []string{"id"}}}},
	}
	w := &world{t: t,
		store: &memStore{identity: "cluster", docs: map[string]string{changes.DocAppliedThrough: `{"n": 0}`},
			gens: []changes.Generation{{Number: 1, ID: "00000000000000a1", Start: 1}}},
		reader: &memReader{rows: map[string]map[string]version.Row{}}}
	w.p = NewPuller(cfg, tables, w.reader, w.store, nil)
	return w
}

// row sets a source row.
func (w *world) row(table, id string, values version.Row) {
	if w.reader.rows[table] == nil {
		w.reader.rows[table] = map[string]version.Row{}
	}
	values["id"] = id
	w.reader.rows[table][id] = values
}

func (w *world) gone(table, id string) { delete(w.reader.rows[table], id) }

func emp(site int) version.Row {
	return version.Row{"tenant_id": "42", "site_id": strconv.Itoa(site)}
}

// entry writes an entry at the next position, replacing the one with the
// same (table, doc, scope), as the feed does, and moves applied_through.
func (w *world) entry(table, id, scopeKey string, deleted bool) int64 {
	w.pos++
	e := changes.Entry{SourceTable: table, DocID: id, Scope: scopeKey, Position: w.pos, Txn: w.txn, Deleted: deleted}
	w.store.entries = slices.DeleteFunc(w.store.entries, func(x changes.Entry) bool {
		return x.SourceTable == table && x.DocID == id && x.Scope == scopeKey
	})
	w.store.entries = append(w.store.entries, e)
	w.store.docs[changes.DocAppliedThrough] = `{"n": ` + strconv.FormatInt(w.pos, 10) + `}`
	return w.pos
}

func (w *world) pull(keys []string, cursor string, limit int) *PullResult {
	w.t.Helper()
	res, err := w.p.pull(context.Background(), keys, fingerprint(keys), cursor, limit)
	if err != nil {
		w.t.Fatal(err)
	}
	return res
}

// fingerprint stands for a token's scope fingerprint in tests that name
// the scope keys directly.
func fingerprint(keys []string) string { return changes.ScopeFingerprint(keys, "test") }

func ops(res *PullResult) string {
	var s []string
	for _, c := range res.Changes {
		s = append(s, c.Op[:1]+":"+c.Table[:1]+":"+c.Key["id"].(string))
	}
	return strings.Join(s, " ")
}

// A document that moves between two scopes the device holds is never
// deleted from the device, at page size 1: the deleted entry of the old
// scope is dropped while the live one is in the new scope.
func TestPullMoveBetweenHeldScopesKeepsRow(t *testing.T) {
	for _, rowSite := range []int{7, 9} {
		w := newWorld(t)
		keys := []string{k7, k8}
		w.row("employees", "e1", emp(8))
		w.entry("employees", "e1", k8, false)
		first := w.pull(keys, "", 1)
		if ops(first) != "u:e:e1" {
			t.Fatalf("first page = %q", ops(first))
		}
		// Moved to site 7 (held); with rowSite 9 it moved on again and the
		// feed has not caught up.
		w.row("employees", "e1", emp(rowSite))
		w.entry("employees", "e1", k8, true)
		w.entry("employees", "e1", k7, false)
		var got []string
		cursor := first.Cursor
		for {
			res := w.pull(keys, cursor, 1)
			got = append(got, ops(res))
			if len(got) > 10 {
				c, _ := changes.DecodeCursor(res.Cursor)
				t.Fatalf("no end: %q %+v %+v", got, c, res)
			}
			cursor = res.Cursor
			if !res.More || res.RetryAfter > 0 {
				break
			}
		}
		want := []string{"u:e:e1", "u:e:e1", ""}
		if rowSite == 9 {
			// The old scope's delete is dropped; the live entry's page
			// waits: the row has left the held scopes, and that change,
			// still on its way, brings the delete. The cursor stays before
			// the live entry until it does.
			want = []string{"", ""}
		}
		if !slices.Equal(got, want) {
			t.Errorf("row in site %d: pages %q, want %q", rowSite, got, want)
		}
		if rowSite == 9 {
			w.entry("employees", "e1", k7, true)
			w.entry("employees", "e1", k9, false)
			if got, _ := w.pullAll(keys, cursor, 1); strings.Join(got, " ") != "d:e:e1" {
				t.Errorf("once the feed caught up: %q, want the delete", got)
			}
		}
	}
}

// One operation per document per page, whatever entries it has there.
func TestPullOneOperationPerDocument(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7, k8}
	w.row("employees", "e1", emp(8))
	w.entry("employees", "e1", k8, false)
	start := w.pull(keys, "", 0)
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k8, true)
	w.entry("employees", "e1", k7, false)
	if got := ops(w.pull(keys, start.Cursor, 0)); got != "u:e:e1" {
		t.Errorf("page = %q, want one upsert", got)
	}
	// Gone from the source: one delete for both entries.
	w.gone("employees", "e1")
	w.entry("employees", "e1", k7, true)
	if got := ops(w.pull(keys, start.Cursor, 0)); got != "d:e:e1" {
		t.Errorf("page = %q, want one delete", got)
	}
}

// A first page sends no deletes: deleted entries are skipped, and a live
// entry whose row is gone goes without an operation, the cursor stopping
// before it until the feed writes the delete.
func TestPullFirstPageSendsNoDeletes(t *testing.T) {
	w := newWorld(t)
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	w.entry("employees", "e2", k7, true)
	w.entry("employees", "e3", k7, false) // its row is already gone
	res := w.pull([]string{k7}, "", 0)
	c, _ := changes.DecodeCursor(res.Cursor)
	if ops(res) != "u:e:e1" || !res.More || c.Pos != 1 {
		t.Errorf("first page = %q more %v at %d, want e1, stopping before e3", ops(res), res.More, c.Pos)
	}
	// e3's delete lies after A0, so it is sent (harmless to a device that
	// never held the row).
	w.entry("employees", "e3", k7, true)
	if got, last := w.pullAll([]string{k7}, res.Cursor, 0); strings.Join(got, " ") != "d:e:e3" || last.More {
		t.Errorf("after the feed wrote e3's delete: %q", got)
	}
}

// A row whose reference is in flight (the referenced row exists in the
// device's scope but has no entry yet) ends the page before it; when it
// is the first row, the page waits.
func TestPullWaitsForReferenceInFlight(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7}
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	start := w.pull(keys, "", 0)

	w.row("employees", "e2", emp(7)) // no entry yet
	w.row("badges", "b1", version.Row{"tenant_id": "42", "site_id": "7", "employee_id": "e2"})
	w.entry("badges", "b1", k7, false)
	res := w.pull(keys, start.Cursor, 0)
	if len(res.Changes) != 0 || res.Cursor != start.Cursor || !res.More || res.RetryAfter != w.p.RetryAfter || res.RetryAfter <= 0 {
		t.Fatalf("waiting page = %+v", res)
	}

	// A row before it goes out alone and the page ends early.
	w.store.entries = slices.DeleteFunc(w.store.entries, func(e changes.Entry) bool { return e.DocID == "b1" })
	w.row("employees", "e3", emp(7))
	w.entry("employees", "e3", k7, false)
	at := w.entry("badges", "b1", k7, false)
	res = w.pull(keys, start.Cursor, 0)
	if ops(res) != "u:e:e3" || !res.More || res.RetryAfter != 0 {
		t.Fatalf("early page = %q more %v", ops(res), res.More)
	}
	c, _ := changes.DecodeCursor(res.Cursor)
	if c.Pos != at-1 {
		t.Errorf("cursor at %d, want %d", c.Pos, at-1)
	}

	// The feed catches up: the reference and its dependent go out.
	w.entry("employees", "e2", k7, false)
	if got := ops(w.pull(keys, res.Cursor, 0)); got != "u:b:b1 u:e:e2" {
		t.Errorf("after catch-up = %q", got)
	}
}

// A referenced row the device lacks whose entry lies beyond the page goes
// out with the page, ahead of its dependent; one outside the device's
// scopes never stops the page.
func TestPullClosure(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7}
	w.row("badges", "b1", version.Row{"tenant_id": "42", "site_id": "7", "employee_id": "e1"})
	w.row("employees", "e1", emp(7))
	w.entry("badges", "b1", k7, false)
	w.entry("employees", "e1", k7, false)
	res := w.pull(keys, "", 1)
	if ops(res) != "u:e:e1 u:b:b1" || !res.More {
		t.Fatalf("page = %q more %v", ops(res), res.More)
	}
	// Into another site's scope: the cursor keeps advancing.
	w.row("employees", "e9", emp(9))
	w.entry("employees", "e9", k9, false)
	w.row("badges", "b2", version.Row{"tenant_id": "42", "site_id": "7", "employee_id": "e9"})
	w.entry("badges", "b2", k7, false)
	cursor := res.Cursor
	for i := 0; ; i++ {
		res = w.pull(keys, cursor, 1)
		if len(res.Changes) == 0 && res.More {
			t.Fatalf("page %d waits: %+v", i, res)
		}
		cursor = res.Cursor
		if !res.More {
			break
		}
	}
	if c, _ := changes.DecodeCursor(cursor); c.Pos != w.pos {
		t.Errorf("cursor stopped at %d of %d", c.Pos, w.pos)
	}
}

// A scopeFk child's scope is its parent's as the parent stands.
func TestPullChildFollowsParent(t *testing.T) {
	w := newWorld(t)
	w.row("employees", "e1", emp(8))
	w.row("training_records", "t1", version.Row{"employee_id": "e1"})
	w.entry("employees", "e1", k7, false)
	w.entry("training_records", "t1", k7, false)
	w.entry("employees", "e1", k7, true)
	w.entry("employees", "e1", k8, false)
	start := w.pull([]string{k7}, "", 0)
	if ops(start) != "" {
		t.Errorf("first page = %q: the parent moved to site 8, neither row is in scope", ops(start))
	}
}

// bootstrap is true while the cursor a page hands out is below the end of
// the first setup scan: false on the last page of a first sync.
func TestPullBootstrap(t *testing.T) {
	w := newWorld(t)
	for _, id := range []string{"e1", "e2", "e3"} {
		w.row("employees", id, emp(7))
		w.entry("employees", id, k7, false)
	}
	if !w.pull([]string{k7}, "", 0).Bootstrap {
		t.Error("no setup_end: a first sync is bootstrap")
	}
	w.store.docs[changes.DocSetupEnd] = `{"n": 3}`
	var got []bool
	cursor := ""
	for {
		res := w.pull([]string{k7}, cursor, 1)
		got = append(got, res.Bootstrap)
		cursor = res.Cursor
		if !res.More {
			break
		}
	}
	if want := []bool{true, true, false, false}; !slices.Equal(got, want) {
		t.Errorf("bootstrap by page %v, want %v", got, want)
	}
}

// Every cursor Since cannot vouch for is a CursorError with its reason,
// on pull and on check.
func TestPullRefusals(t *testing.T) {
	w := newWorld(t)
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	set := scope.Set{"tenant_id": "42", "site_id": "7"}
	first, err := w.p.Pull(context.Background(), set, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	good := first.Cursor
	other := changes.EncodeCursor(changes.Cursor{Identity: "cluster", Generation: "00000000000000ff", Pos: 1, Fingerprint: w.p.Fingerprint(set)})
	for _, c := range []struct {
		cursor, reason, vouch string
		set                   scope.Set
	}{
		{"c:abc.12345678:5", changes.ReasonMalformed, "", nil},
		{"b:abc:0:0:", changes.ReasonMalformed, "", nil},
		{"v2.not-base64!", changes.ReasonMalformed, "", nil},
		{"v2." + strings.TrimPrefix(good, "v2.")[:6], changes.ReasonMalformed, "", nil},
		{good, changes.ReasonScope, "", scope.Set{"tenant_id": "42", "site_id": "8"}},
		{other, changes.ReasonRestored, "", nil},
		{good, changes.ReasonPurged, changes.ReasonPurged, nil},
	} {
		w.store.vouch = c.vouch
		s := c.set
		if s == nil {
			s = set
		}
		_, err := w.p.Pull(context.Background(), s, c.cursor, 0)
		var ce *CursorError
		if !errors.As(err, &ce) || ce.Reason != c.reason || ce.Detail == "" {
			t.Errorf("pull %q: %v, want %s", c.cursor, err, c.reason)
		}
		_, _, err = w.p.Check(context.Background(), s, c.cursor)
		if !errors.As(err, &ce) || ce.Reason != c.reason {
			t.Errorf("check %q: %v, want %s", c.cursor, err, c.reason)
		}
	}
}

func TestCheck(t *testing.T) {
	w := newWorld(t)
	set := scope.Set{"tenant_id": "42", "site_id": "7"}
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	res, err := w.p.Pull(context.Background(), set, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if has, c, err := w.p.Check(context.Background(), set, res.Cursor); err != nil || has || c != res.Cursor {
		t.Errorf("check after a full pull = %v %q %v", has, c, err)
	}
	w.entry("employees", "e2", k8, false) // another site
	if has, _, _ := w.p.Check(context.Background(), set, res.Cursor); has {
		t.Error("a change in another scope is not news")
	}
	w.entry("employees", "e1", k7, false)
	if has, _, _ := w.p.Check(context.Background(), set, res.Cursor); !has {
		t.Error("a change in scope is news")
	}
}

// A cursor names the generation its position belongs to.
func TestGenerationOf(t *testing.T) {
	w := newWorld(t)
	w.store.gens = []changes.Generation{{Number: 1, ID: "a", Start: 1}, {Number: 2, ID: "b", Start: 10}, {Number: 3, ID: "c", Start: 20}}
	for pos, want := range map[int64]string{0: "a", 1: "a", 9: "a", 10: "b", 19: "b", 20: "c", 99: "c"} {
		if got, _ := w.p.generationOf(context.Background(), pos); got != want {
			t.Errorf("position %d: %s, want %s", pos, got, want)
		}
	}
	w.store.gens = w.store.gens[1:] // a purged prefix
	if got, _ := w.p.generationOf(context.Background(), 3); got != "b" {
		t.Errorf("before every kept start: %s", got)
	}
	w.store.gens = nil
	if _, err := w.p.generationOf(context.Background(), 3); !errors.Is(err, ErrNotFed) {
		t.Errorf("no generation: %v", err)
	}
}

// A page that is not full leaves the cursor after applied_through, so a
// quiet scope's cursor never falls below the purge horizon.
func TestPullCursorReachesAppliedThrough(t *testing.T) {
	w := newWorld(t)
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	w.entry("employees", "e2", k8, false)
	res := w.pull([]string{k7}, "", 0)
	c, _ := changes.DecodeCursor(res.Cursor)
	if c.Place() != changes.Through(2) || res.More {
		t.Errorf("cursor %+v more %v", c, res.More)
	}
}

// A row that depends on a change in flight and has changed itself since
// its entry was written is skipped, not sent: its own change brings it
// later. The cursor never passes its entry: skipped first, the page waits;
// once the feed writes the change, everything goes.
func TestPullSkipsRowWhoseOwnChangeIsOnItsWay(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7}
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	start := w.pull(keys, "", 0)

	w.row("badges", "b1", version.Row{"tenant_id": "42", "site_id": "7", "employee_id": "e1"})
	w.entry("badges", "b1", k7, false)
	old := "h:old"
	w.store.entries[len(w.store.entries)-1].Version = &old
	// Re-pointed to a brand-new employee; neither change is in since_changes yet.
	w.row("employees", "e2", emp(7))
	w.row("badges", "b1", version.Row{"tenant_id": "42", "site_id": "7", "employee_id": "e2"})
	w.row("employees", "e3", emp(7))
	w.entry("employees", "e3", k7, false)
	res := w.pull(keys, start.Cursor, 0)
	if len(res.Changes) != 0 || !res.More || res.RetryAfter <= 0 || res.Cursor != start.Cursor {
		t.Errorf("page = %q more %v retry %v, want a waiting page", ops(res), res.More, res.RetryAfter)
	}
	w.entry("employees", "e2", k7, false)
	w.entry("badges", "b1", k7, false)
	if got, _ := w.pullAll(keys, start.Cursor, 0); strings.Join(got, " ") != "u:e:e3 u:e:e2 u:b:b1" {
		t.Errorf("once the feed caught up: %q", got)
	}
}

// The cursor never jumps over a skipped row: it stops just before the
// earliest entry that went without its operation, whatever the page sent
// after it, at any page size.
func TestPullCursorNeverPassesSkippedEntry(t *testing.T) {
	for _, limit := range []int{1, 2, 0} {
		w := newWorld(t)
		keys := []string{k7}
		for _, id := range []string{"e1", "e2", "e3"} {
			w.row("employees", id, emp(7))
			w.entry("employees", id, k7, false)
		}
		start := w.pull(keys, "", 0)
		w.row("employees", "e4", emp(7))
		p4 := w.entry("employees", "e4", k7, false)
		w.row("employees", "e5", emp(8)) // moved to site 8; the feed has not seen it
		p5 := w.entry("employees", "e5", k7, false)
		w.row("employees", "e6", emp(7))
		w.entry("employees", "e6", k7, false)
		// e6 changed again by a transaction not applied in full yet.
		at := w.entry("employees", "e6", k7, false)
		w.store.docs[changes.DocAppliedThrough] = `{"n": ` + strconv.FormatInt(at-1, 10) + `}`
		cursor := start.Cursor
		for i := 0; i < 10; i++ {
			res := w.pull(keys, cursor, limit)
			c, _ := changes.DecodeCursor(res.Cursor)
			if c.Pos >= p5 {
				t.Fatalf("limit %d: the cursor reached %d, past the skipped entry at %d", limit, c.Pos, p5)
			}
			cursor = res.Cursor
			if res.RetryAfter > 0 {
				break
			}
		}
		if c, _ := changes.DecodeCursor(cursor); c.Pos != p4 {
			t.Errorf("limit %d: held at %d, want %d, just before the skipped entry", limit, c.Pos, p4)
		}
		// The feed catches up: e5's move and e6's change.
		w.entry("employees", "e5", k7, true)
		w.entry("employees", "e5", k8, false)
		w.store.docs[changes.DocAppliedThrough] = `{"n": ` + strconv.FormatInt(w.pos, 10) + `}`
		got, last := w.pullAll(keys, cursor, limit)
		if all := strings.Join(got, " "); all != "u:e:e6 d:e:e5" {
			t.Errorf("limit %d: after the feed: %q", limit, all)
		}
		if c, _ := changes.DecodeCursor(last.Cursor); c.Place() != changes.Through(w.pos) {
			t.Errorf("limit %d: ends at %+v", limit, c.Place())
		}
	}
}

// A cursor held back before a skipped entry that falls below the purge
// horizon meanwhile is purged: the device resyncs.
func TestPullHeldCursorBelowHorizonIsPurged(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7}
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	start := w.pull(keys, "", 0)
	w.row("employees", "e1", emp(8))
	w.entry("employees", "e1", k7, false) // its move is in flight
	res := w.pull(keys, start.Cursor, 0)
	if res.Cursor != start.Cursor || res.RetryAfter <= 0 {
		t.Fatalf("not held: %+v", res)
	}
	w.store.horizon = w.pos + 1
	var ce *CursorError
	if _, err := w.p.pull(context.Background(), keys, fingerprint(keys), res.Cursor, 0); !errors.As(err, &ce) || ce.Reason != changes.ReasonPurged {
		t.Errorf("a held cursor below the horizon: %v, want purged", err)
	}
}

// place is the place a page's cursor holds.
func (r *PullResult) place(t *testing.T) changes.Position {
	t.Helper()
	c, err := changes.DecodeCursor(r.Cursor)
	if err != nil {
		t.Fatal(err)
	}
	return c.Place()
}

// fixedPages is a page source that answers one selection whatever it is
// asked: a local copy ahead of or behind the pull's snapshot.
type fixedPages struct{ entries []changes.Entry }

func (f *fixedPages) Page(context.Context, []string, changes.Position, int64, int, bool) ([]changes.Entry, error) {
	return f.entries, nil
}
func (f *fixedPages) HasChanges(context.Context, []string, changes.Position, int64) (bool, error) {
	return len(f.entries) > 0, nil
}

// The selected entries are checked against the live entries in the pull's
// snapshot: a live entry newer than applied_through skips the row (a
// later page brings it), an older one ends the page before it.
func TestPullSelectionAgainstSnapshot(t *testing.T) {
	keys := []string{k7}
	at := func(id string, pos int64) changes.Entry {
		return changes.Entry{SourceTable: "employees", DocID: id, Scope: k7, Position: pos}
	}
	t.Run("live entry past applied_through", func(t *testing.T) {
		w := newWorld(t)
		w.row("employees", "e1", emp(7))
		w.entry("employees", "e1", k7, false)
		start := w.pull(keys, "", 0)
		w.row("employees", "e1", emp(7))
		w.pos = 4
		w.entry("employees", "e1", k7, false) // at 5, by a transaction not applied in full
		w.store.docs[changes.DocAppliedThrough] = `{"n": 4}`
		w.p.pages = &fixedPages{[]changes.Entry{at("e1", 2)}} // a selection that has not seen it
		res := w.pull(keys, start.Cursor, 0)
		c, _ := changes.DecodeCursor(res.Cursor)
		if ops(res) != "" || !res.More || res.RetryAfter <= 0 || c.Place() != start.place(t) {
			t.Errorf("page %q more %v at %+v; want a waiting page, the row comes with its entry at 5", ops(res), res.More, c.Place())
		}
	})
	t.Run("live entry older than the selection", func(t *testing.T) {
		w := newWorld(t)
		w.row("employees", "e0", emp(7))
		w.row("employees", "e1", emp(7))
		w.entry("employees", "e0", k7, false)
		w.entry("employees", "e1", k7, false)
		start := w.pull(keys, "", 1) // e0
		w.pos = 6
		w.store.docs[changes.DocAppliedThrough] = `{"n": 6}`
		// The selection has e1 at 6; the snapshot's live entry is at 2.
		w.p.pages = &fixedPages{[]changes.Entry{at("e1", 6)}}
		res := w.pull(keys, start.Cursor, 0)
		if len(res.Changes) != 0 || res.Cursor != start.Cursor || !res.More || res.RetryAfter <= 0 {
			t.Errorf("first entry in flight: %q %v, want a waiting page", ops(res), res.More)
		}
		w.row("employees", "e2", emp(7))
		w.store.entries = append(w.store.entries, at("e2", 5))
		w.p.pages = &fixedPages{[]changes.Entry{at("e2", 5), at("e1", 6)}}
		res = w.pull(keys, start.Cursor, 0)
		c, _ := changes.DecodeCursor(res.Cursor)
		if ops(res) != "u:e:e2" || !res.More || c.Pos != 5 {
			t.Errorf("page %q more %v at %d, want e2 alone, ending before e1", ops(res), res.More, c.Pos)
		}
	})
}

// pullAll pulls from cursor until more is false and returns every page's
// operations and the last result.
func (w *world) pullAll(keys []string, cursor string, limit int) ([]string, *PullResult) {
	w.t.Helper()
	var got []string
	for i := 0; ; i++ {
		if i > 1000 {
			w.t.Fatal("the pull never ended")
		}
		res := w.pull(keys, cursor, limit)
		if o := ops(res); o != "" {
			got = append(got, o)
		}
		cursor = res.Cursor
		if !res.More {
			return got, res
		}
	}
}

// A first sync whose live entries all lie below the purge horizon ends:
// its cursors carry A0, and a horizon at or below A0 does not purge them.
func TestFirstSyncBelowPurgeHorizon(t *testing.T) {
	w := newWorld(t)
	for i := range 115 {
		id := fmt.Sprintf("e%03d", i)
		w.row("employees", id, emp(7))
		w.pos += 150
		w.entry("employees", id, k7, false)
	}
	w.pos = 25000
	w.store.docs[changes.DocAppliedThrough] = `{"n": 25000}`
	w.store.horizon = 20000
	got, last := w.pullAll([]string{k7}, "", 50)
	n := 0
	for _, o := range got {
		n += len(strings.Fields(o))
	}
	if n != 115 || len(got) != 3 {
		t.Errorf("%d rows in %d pages, want 115 in 3", n, len(got))
	}
	if c, _ := changes.DecodeCursor(last.Cursor); c.FirstSync != 0 || c.Place() != changes.Through(25000) {
		t.Errorf("the last cursor %+v still carries A0", c)
	}
	// An incremental cursor below the horizon is purged as before.
	stale := changes.EncodeCursor(changes.Cursor{Identity: "cluster", Generation: w.store.gens[0].ID, Pos: 300, Fingerprint: fingerprint([]string{k7})})
	var ce *CursorError
	if _, err := w.p.pull(context.Background(), []string{k7}, fingerprint([]string{k7}), stale, 50); !errors.As(err, &ce) || ce.Reason != changes.ReasonPurged {
		t.Errorf("a cursor without A0 below the horizon: %v", err)
	}
}

// A first sync's cursor whose generation row was purged is answered
// purged, A0 or not: A0 only excuses entries the horizon removed, and the
// store vouched for no generation.
func TestFirstSyncOfAPurgedGeneration(t *testing.T) {
	w := newWorld(t)
	w.row("employees", "e1", emp(7))
	w.pos = 100
	w.entry("employees", "e1", k7, false)
	w.store.docs[changes.DocAppliedThrough] = `{"n": 100}`
	w.store.horizon = 50
	keys := []string{k7}
	c := changes.Cursor{Identity: "cluster", Generation: "00000000000000b7", Pos: 40, FirstSync: 60, Fingerprint: fingerprint(keys)}
	w.store.vouch = changes.ReasonPurged // the store's answer for a purged generation
	var ce *CursorError
	if _, err := w.p.pull(context.Background(), keys, fingerprint(keys), changes.EncodeCursor(c), 50); !errors.As(err, &ce) || ce.Reason != changes.ReasonPurged {
		t.Errorf("a first-sync cursor of a purged generation: %v, want 409 purged", err)
	}
	// The same cursor in a recorded generation: A0 excuses the horizon.
	w.store.vouch = ""
	c.Generation = w.store.gens[0].ID
	if _, err := w.p.pull(context.Background(), keys, fingerprint(keys), changes.EncodeCursor(c), 50); err != nil {
		t.Errorf("a first-sync cursor below the horizon in a recorded generation: %v", err)
	}
}

// A first sync sends no deletes for rows deleted before it began (the
// device never held them), on any page; a delete after A0 is sent, even
// when a purge ran meanwhile; bootstrap is false on its last page.
func TestFirstSyncDeletes(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7}
	w.row("employees", "e1", emp(7))
	w.row("employees", "e2", emp(7))
	w.entry("employees", "e1", k7, false)
	w.entry("employees", "old", k7, true) // deleted before the first sync
	w.entry("employees", "e2", k7, false)
	w.entry("employees", "old2", k7, true)
	w.store.docs[changes.DocSetupEnd] = `{"n": 4}`
	first := w.pull(keys, "", 1)
	if ops(first) != "u:e:e1" || !first.More || !first.Bootstrap {
		t.Fatalf("first page %q more %v bootstrap %v", ops(first), first.More, first.Bootstrap)
	}
	if c, _ := changes.DecodeCursor(first.Cursor); c.FirstSync != 4 {
		t.Fatalf("A0 = %d, want 4", c.FirstSync)
	}
	// While the first sync runs: e1 is deleted, and housekeeping purges
	// up to a horizon at A0.
	w.gone("employees", "e1")
	w.entry("employees", "e1", k7, true)
	w.store.horizon = 4
	got, last := w.pullAll(keys, first.Cursor, 1)
	if strings.Join(got, " ") != "u:e:e2 d:e:e1" {
		t.Errorf("the rest of the first sync = %q, want e2 and the delete of e1 only", got)
	}
	if last.Bootstrap {
		t.Error("bootstrap on the last page of a first sync")
	}
}

// The deletes of a table no longer configured go out, keyed by the
// table's key columns; its live entries do not. Without key columns (the
// table is gone) nothing is sent.
func TestPullRemovedTableDeletes(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7}
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	start := w.pull(keys, "", 0)
	w.store.keyCols = map[string][]string{"gadgets": {"gid", "n"}}
	w.entry("gadgets", connector.JoinKey([]string{"g1", "1"}), k7, false)
	w.entry("gadgets", connector.JoinKey([]string{"g2", "2"}), k7, true)
	w.entry("gizmos", "z1", k7, true)
	res := w.pull(keys, start.Cursor, 0)
	if len(res.Changes) != 1 {
		t.Fatalf("changes %+v, want the delete of g2 alone", res.Changes)
	}
	c := res.Changes[0]
	if c.Table != "gadgets" || c.Op != "delete" || c.Key["gid"] != "g2" || c.Key["n"] != "2" || len(c.Key) != 2 {
		t.Errorf("change %+v", c)
	}
}

// The scope fingerprint depends on the token's claims and what the scopes
// mean, never on which tables are configured: adding or removing a table
// keeps a cursor, changing a table's scope columns answers scope.
func TestFingerprintIgnoresTables(t *testing.T) {
	w := newWorld(t)
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	set := scope.Set{"tenant_id": "42", "site_id": "7"}
	res, err := w.p.Pull(context.Background(), set, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	with := func(edit func(string) string) *Puller {
		cfg, err := config.Parse([]byte(edit(memCfg)), config.Resolver{})
		if err != nil {
			t.Fatal(err)
		}
		return NewPuller(cfg, w.p.tables, w.reader, w.store, nil)
	}
	for name, c := range map[string]struct {
		edit   func(string) string
		reason string
	}{
		"a table added": {func(s string) string {
			return strings.Replace(s, `"badges":`, `"crews": { "scopes": { "tenant_id": true, "site_id": true } }, "badges":`, 1)
		}, ""},
		"a table removed": {func(s string) string {
			return strings.Replace(s, `,
    "badges": { "scopes": { "tenant_id": true, "site_id": true } }`, "", 1)
		}, ""},
		"a scope column changed": {func(s string) string {
			return strings.Replace(s, `"badges": { "scopes": { "tenant_id": true, "site_id": true } }`, `"badges": { "scopes": { "tenant_id": true } }`, 1)
		}, changes.ReasonScope},
	} {
		p := with(c.edit)
		_, err := p.Pull(context.Background(), set, res.Cursor, 0)
		var ce *CursorError
		switch {
		case c.reason == "" && err != nil:
			t.Errorf("%s: %v", name, err)
		case c.reason != "" && (!errors.As(err, &ce) || ce.Reason != c.reason):
			t.Errorf("%s: %v, want %s", name, err, c.reason)
		}
	}
	if w.p.Fingerprint(set) == w.p.Fingerprint(scope.Set{"tenant_id": "42", "site_id": "8"}) {
		t.Error("the claims do not count")
	}
}

// A page carries at most limit plus pull.maxRows changes: it ends before
// the entry whose closure would take it past that, and the first entry's
// closure goes whole, whatever its size.
func TestPullClosureCap(t *testing.T) {
	const chainCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": {
    "c1": { "scopes": { "tenant_id": true, "site_id": true } },
    "c2": { "scopes": { "tenant_id": true, "site_id": true } },
    "c3": { "scopes": { "tenant_id": true, "site_id": true } }
  }
}`
	cfg, err := config.Parse([]byte(chainCfg), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	ref := func(target string) []config.ForeignKey {
		return []config.ForeignKey{{Columns: []string{"ref"}, TargetTable: target, TargetColumns: []string{"id"}}}
	}
	tables := map[string]config.TableInfo{
		"c1": {PrimaryKey: []string{"id"}},
		"c2": {PrimaryKey: []string{"id"}, ForeignKeys: ref("c1")},
		"c3": {PrimaryKey: []string{"id"}, ForeignKeys: ref("c2")},
	}
	w := newWorld(t)
	w.p = NewPuller(cfg, tables, w.reader, w.store, nil)
	w.p.MaxRows = 2
	row := func(table, id, to string) {
		v := emp(7)
		if to != "" {
			v["ref"] = to
		}
		w.row(table, id, v)
	}
	// Two chains c3 -> c2 -> c1, the dependents' entries first.
	for _, n := range []string{"a", "b"} {
		row("c1", n+"1", "")
		row("c2", n+"2", n+"1")
		row("c3", n+"3", n+"2")
	}
	for _, id := range []string{"a3", "b3", "a2", "b2", "a1", "b1"} {
		w.entry("c"+id[1:], id, k7, false)
	}
	// limit 1: the first entry's closure (three rows) exceeds 1 + 2 and
	// goes whole.
	res := w.pull([]string{k7}, "", 1)
	if ops(res) != "u:c:a1 u:c:a2 u:c:a3" {
		t.Errorf("limit 1: %q", ops(res))
	}
	// limit 2: a3 with its closure is three changes; b3 with its own would
	// make six, past 2 + 2, so the page ends before b3.
	res = w.pull([]string{k7}, "", 2)
	c, _ := changes.DecodeCursor(res.Cursor)
	if ops(res) != "u:c:a1 u:c:a2 u:c:a3" || !res.More || c.Pos != 1 {
		t.Errorf("limit 2: %q more %v at %d", ops(res), res.More, c.Pos)
	}
	w.p.MaxRows = 4 // 2 + 4: both chains fit
	if res = w.pull([]string{k7}, "", 2); len(res.Changes) != 6 {
		t.Errorf("limit 2, maxRows 4: %q", ops(res))
	}
}

// A referenced row the device holds by its entry, but that changed since
// (it may have left the device's scopes and come back while the feed was
// behind), goes out with its dependent: the page applies under foreign
// keys whatever the device did with it.
func TestPullHeldReferenceThatChangedGoesWithIt(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7}
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	v := version.Of(w.reader.rows["employees"]["e1"])
	w.store.entries[0].Version = &v
	start := w.pull(keys, "", 0)
	// The row changes; its entry has not caught up.
	w.row("employees", "e1", version.Row{"tenant_id": "42", "site_id": "7", "notes": "moved and back"})
	w.row("badges", "b1", version.Row{"tenant_id": "42", "site_id": "7", "employee_id": "e1"})
	w.entry("badges", "b1", k7, false)
	if got := ops(w.pull(keys, start.Cursor, 0)); got != "u:e:e1 u:b:b1" {
		t.Errorf("page = %q, want the changed employee ahead of the badge", got)
	}
	// Unchanged, it is held and does not go again.
	w.row("employees", "e1", emp(7))
	if got := ops(w.pull(keys, start.Cursor, 0)); got != "u:b:b1" {
		t.Errorf("page = %q, want the badge alone", got)
	}
}

// "*" is in every device's key set whether or not a scopes:false table is
// configured, and the scope rules leave it out: removing the last such
// table and adding it back keeps every cursor, and the device gets the
// table's rows on the cursor it holds.
func TestUnscopedTableKeepsCursors(t *testing.T) {
	w := newWorld(t)
	set := scope.Set{"tenant_id": "42", "site_id": "7"}
	with := func(src string) *Puller {
		cfg, err := config.Parse([]byte(src), config.Resolver{})
		if err != nil {
			t.Fatal(err)
		}
		tables := map[string]config.TableInfo{"statuses": {PrimaryKey: []string{"id"}}}
		for k, v := range w.p.tables {
			tables[k] = v
		}
		return NewPuller(cfg, tables, w.reader, w.store, nil)
	}
	withStatuses := with(strings.Replace(memCfg, `"badges":`, `"statuses": { "scopes": false }, "badges":`, 1))
	without := w.p
	if !slices.Contains(without.ScopeKeys(set), changes.ScopeEveryone) {
		t.Errorf("scope keys %q without an unscoped table lack %q", without.ScopeKeys(set), changes.ScopeEveryone)
	}
	if withStatuses.Fingerprint(set) != without.Fingerprint(set) {
		t.Error("adding a scopes:false table changes the fingerprint")
	}
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	w.row("statuses", "s1", version.Row{"name": "open"})
	w.entry("statuses", "s1", changes.ScopeEveryone, false)
	res, err := withStatuses.Pull(context.Background(), set, "", 0)
	if err != nil || ops(res) != "u:e:e1 u:s:s1" {
		t.Fatalf("first sync with statuses: %q %v", ops(res), err)
	}
	// The last scopes:false table removed: its rows' deletes reach the
	// device on the cursor it holds.
	w.gone("statuses", "s1")
	w.entry("statuses", "s1", changes.ScopeEveryone, true)
	without.keyCols.Store("statuses", []string{"id"})
	res, err = without.Pull(context.Background(), set, res.Cursor, 0)
	if err != nil || ops(res) != "d:s:s1" {
		t.Fatalf("after removing statuses: %q %v", ops(res), err)
	}
	// Added back: the same cursor holds, and a new row reaches the device.
	w.row("statuses", "s2", version.Row{"name": "closed"})
	w.entry("statuses", "s2", changes.ScopeEveryone, false)
	res, err = withStatuses.Pull(context.Background(), set, res.Cursor, 0)
	if err != nil || ops(res) != "u:s:s2" {
		t.Fatalf("after adding statuses back: %q %v", ops(res), err)
	}
	if _, _, err := withStatuses.Check(context.Background(), set, res.Cursor); err != nil {
		t.Errorf("check after adding statuses back: %v", err)
	}
}

// The chaos seed 21 row: an employee moved from site 7 to 8 and the feed
// wrote that; it moved back to 7, and that change is in flight when the
// device pulls past site 7's deleted entry. The row is not sent (its entry
// says site 8) and the cursor stops before the entry. The move back is
// then lost with the slot and the row deleted; the rebuild marks the site
// 8 entry deleted. The device, still before site 7's deleted entry, gets
// the delete.
func TestPullRowAheadOfItsEntryIsHeld(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7}
	w.row("employees", "e0", emp(7))
	w.entry("employees", "e0", k7, false)
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	start := w.pull(keys, "", 0)
	if ops(start) != "u:e:e0 u:e:e1" {
		t.Fatalf("first sync %q", ops(start))
	}
	// Moved to site 8, written by the feed.
	w.entry("employees", "e1", k7, true)
	w.entry("employees", "e1", k8, false)
	// Moved back to 7, not written yet.
	w.row("employees", "e1", emp(7))
	res := w.pull(keys, start.Cursor, 0)
	if len(res.Changes) != 0 || res.RetryAfter <= 0 || res.Cursor != start.Cursor {
		t.Fatalf("page %q retry %v: the row ahead of its entry went out or the cursor moved", ops(res), res.RetryAfter)
	}
	// The move back is lost; the row is deleted; the rebuild marks the
	// site 8 entry deleted.
	w.gone("employees", "e1")
	w.entry("employees", "e1", k8, true)
	got, _ := w.pullAll(keys, res.Cursor, 0)
	if strings.Join(got, " ") != "d:e:e1" {
		t.Errorf("after the rebuild: %q, want the delete", got)
	}
}

// CountLive is the first-sync estimate's count against the in-memory
// entries; countErr makes it fail.
func (t *memTx) CountLive(_ context.Context, scopes []string, upTo int64, limit int, _ time.Duration) (int64, error) {
	if t.s.countErr != nil {
		return 0, t.s.countErr
	}
	if t.s.noCount {
		return 0, errors.New("unused")
	}
	var n int64
	for _, e := range t.s.entries {
		if slices.Contains(scopes, e.Scope) && e.Position <= upTo && !e.Deleted {
			n++
		}
	}
	return min(n, int64(limit)+1), nil
}

func worldOf(t *testing.T, n int) *world {
	w := newWorld(t)
	for i := range n {
		id := fmt.Sprintf("e%03d", i)
		w.row("employees", id, emp(7))
		w.entry("employees", id, k7, false)
	}
	w.entry("employees", "gone", k7, true) // deleted: not counted
	return w
}

func TestTotalPagesFirstPageOnly(t *testing.T) {
	for _, tc := range []struct{ rows, limit, want int }{{25, 10, 3}, {25, 5, 5}, {30, 10, 3}, {0, 10, 1}, {3, 10, 1}} {
		w := worldOf(t, tc.rows)
		first := w.pull([]string{k7}, "", tc.limit)
		if first.TotalPages == nil || *first.TotalPages != tc.want || first.TotalPagesCapped {
			t.Fatalf("rows %d limit %d: totalPages %v capped %v, want %d", tc.rows, tc.limit, first.TotalPages, first.TotalPagesCapped, tc.want)
		}
		cursor := first.Cursor
		for i := 0; first.More && i < 100; i++ {
			next := w.pull([]string{k7}, cursor, tc.limit)
			if next.TotalPages != nil || next.TotalPagesCapped {
				t.Fatal("a page with a cursor carries totalPages")
			}
			cursor = next.Cursor
			first.More = next.More
		}
	}
}

func TestTotalPagesUsesEffectiveLimit(t *testing.T) {
	w := worldOf(t, 25)
	w.p.MaxRows = 5
	if r := w.pull([]string{k7}, "", 1000); r.TotalPages == nil || *r.TotalPages != 5 {
		t.Fatalf("limit capped to MaxRows: %v", r.TotalPages)
	}
}

func TestTotalPagesCapped(t *testing.T) {
	old := TotalPagesCap
	TotalPagesCap = 20
	defer func() { TotalPagesCap = old }()
	w := worldOf(t, 25)
	r := w.pull([]string{k7}, "", 10)
	if r.TotalPages == nil || *r.TotalPages != 2 || !r.TotalPagesCapped {
		t.Fatalf("capped: %v %v", r.TotalPages, r.TotalPagesCapped)
	}
	TotalPagesCap = 25 // exactly the cap: not capped
	if r = w.pull([]string{k7}, "", 10); r.TotalPages == nil || *r.TotalPages != 3 || r.TotalPagesCapped {
		t.Fatalf("at the cap: %v %v", r.TotalPages, r.TotalPagesCapped)
	}
}

func TestTotalPagesOmittedOnFailure(t *testing.T) {
	w := worldOf(t, 25)
	w.store.countErr = errors.New("canceling statement due to statement timeout")
	r := w.pull([]string{k7}, "", 10)
	if r.TotalPages != nil || r.TotalPagesCapped || len(r.Changes) != 10 || !r.More {
		t.Fatalf("a failed count changed the pull: %+v", r)
	}
	b, _ := json.Marshal(r)
	if strings.Contains(string(b), "totalPages") {
		t.Fatal(string(b))
	}
}

// The estimate changes nothing else: a full pass yields identical pages and
// cursors with and without it.
func TestTotalPagesChangesNothingElse(t *testing.T) {
	pass := func(noCount bool) []string {
		w := worldOf(t, 37)
		w.store.noCount = noCount
		var out []string
		cursor := ""
		for range 100 {
			r := w.pull([]string{k7}, cursor, 4)
			r.TotalPages, r.TotalPagesCapped = nil, false
			b, _ := json.Marshal(r)
			out = append(out, string(b))
			cursor = r.Cursor
			if !r.More {
				return out
			}
		}
		t.Fatal("no end")
		return nil
	}
	if a, b := pass(false), pass(true); !slices.Equal(a, b) {
		t.Fatal("pages differ with the estimate")
	}
}
