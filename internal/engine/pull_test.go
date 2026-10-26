package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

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
	e := changes.Entry{SourceTable: table, DocID: id, Scope: scopeKey, Position: w.pos, Deleted: deleted}
	w.store.entries = slices.DeleteFunc(w.store.entries, func(x changes.Entry) bool {
		return x.SourceTable == table && x.DocID == id && x.Scope == scopeKey
	})
	w.store.entries = append(w.store.entries, e)
	w.store.docs[changes.DocAppliedThrough] = `{"n": ` + strconv.FormatInt(w.pos, 10) + `}`
	return w.pos
}

func (w *world) pull(keys []string, cursor string, limit int) *PullResult {
	w.t.Helper()
	res, err := w.p.pull(context.Background(), keys, cursor, limit)
	if err != nil {
		w.t.Fatal(err)
	}
	return res
}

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
			if !res.More {
				break
			}
		}
		want := []string{"u:e:e1", "u:e:e1", ""}
		if rowSite == 9 {
			// The old scope's delete is dropped; the live entry's page sends
			// the delete, because the row is now outside the held scopes.
			want = []string{"", "d:e:e1", ""}
		}
		if !slices.Equal(got, want) {
			t.Errorf("row in site %d: pages %q, want %q", rowSite, got, want)
		}
	}
}

// One operation per document per page, whatever entries it has there.
func TestPullOneOperationPerDocument(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7, k8}
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k8, false)
	start := w.pull(keys, "", 0)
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
// entry whose row is gone is dropped.
func TestPullFirstPageSendsNoDeletes(t *testing.T) {
	w := newWorld(t)
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	w.entry("employees", "e2", k7, true)
	w.entry("employees", "e3", k7, false) // its row is already gone
	res := w.pull([]string{k7}, "", 0)
	if ops(res) != "u:e:e1" || res.More {
		t.Errorf("first page = %q more %v", ops(res), res.More)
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

func TestPullBootstrap(t *testing.T) {
	w := newWorld(t)
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	if !w.pull([]string{k7}, "", 0).Bootstrap {
		t.Error("no setup_end: a first sync is bootstrap")
	}
	w.store.docs[changes.DocSetupEnd] = `{"n": 1}`
	first := w.pull([]string{k7}, "", 0)
	if !first.Bootstrap {
		t.Error("from position 0 before setup_end: bootstrap")
	}
	if w.pull([]string{k7}, first.Cursor, 0).Bootstrap {
		t.Error("past setup_end: not bootstrap")
	}
}

// Every cursor Since cannot vouch for is a CursorError with its reason,
// on pull and on check.
func TestPullRefusals(t *testing.T) {
	w := newWorld(t)
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	good := w.pull([]string{k7}, "", 0).Cursor
	other := changes.EncodeCursor(changes.Cursor{Identity: "cluster", Generation: "00000000000000ff", Pos: 1, Fingerprint: changes.ScopeFingerprint([]string{k7})})
	set := scope.Set{"tenant_id": "42", "site_id": "7"}
	for _, c := range []struct {
		cursor, reason, vouch string
		keys                  []string
	}{
		{"c:abc.12345678:5", changes.ReasonMalformed, "", nil},
		{"b:abc:0:0:", changes.ReasonMalformed, "", nil},
		{"v2.not-base64!", changes.ReasonMalformed, "", nil},
		{"v2." + strings.TrimPrefix(good, "v2.")[:6], changes.ReasonMalformed, "", nil},
		{good, changes.ReasonScope, "", []string{k8}},
		{other, changes.ReasonRestored, "", nil},
		{good, changes.ReasonPurged, changes.ReasonPurged, nil},
	} {
		w.store.vouch = c.vouch
		keys := c.keys
		if keys == nil {
			keys = []string{k7}
		}
		_, err := w.p.pull(context.Background(), keys, c.cursor, 0)
		var ce *CursorError
		if !errors.As(err, &ce) || ce.Reason != c.reason || ce.Detail == "" {
			t.Errorf("pull %q: %v, want %s", c.cursor, err, c.reason)
		}
		if c.keys == nil {
			_, _, err = w.p.Check(context.Background(), set, c.cursor)
			if !errors.As(err, &ce) || ce.Reason != c.reason {
				t.Errorf("check %q: %v, want %s", c.cursor, err, c.reason)
			}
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
// its entry was written is skipped, not waited for: its own change brings
// it later, and the cursor moves on.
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
	if ops(res) != "u:e:e3" || res.More || res.RetryAfter != 0 {
		t.Errorf("page = %q more %v retry %v", ops(res), res.More, res.RetryAfter)
	}
}
