//go:build cgo

package local

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// fakeOrigin is the database side: entries keyed like since_changes
// (table, doc, scope), bookkeeping values, and a count of every call the
// copy or a reader makes on it.
type fakeOrigin struct {
	mu       sync.Mutex
	rows     map[[3]string]changes.Entry
	applied  int64
	horizon  int64
	identity string
	gens     []changes.Generation

	calls          map[string]int
	afterEntriesFn func(n int) // runs at the start of the nth EntriesAfter call
}

func newOrigin() *fakeOrigin {
	return &fakeOrigin{
		rows: map[[3]string]changes.Entry{}, identity: "cluster-1", calls: map[string]int{},
		gens: []changes.Generation{{Number: 1, ID: "aaaaaaaaaaaaaaaa", Start: 1}},
	}
}

// put writes an entry as the feeder does, replacing the same key.
func (o *fakeOrigin) put(e changes.Entry) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if e.ChangedAt.IsZero() {
		e.ChangedAt = time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC).Add(time.Duration(e.Position) * time.Second)
	}
	o.rows[[3]string{e.SourceTable, e.DocID, e.Scope}] = e
	if e.Position > o.applied {
		o.applied = e.Position
	}
}

func (o *fakeOrigin) setApplied(n int64) { o.mu.Lock(); o.applied = n; o.mu.Unlock() }

func (o *fakeOrigin) count(name string) int { o.mu.Lock(); defer o.mu.Unlock(); return o.calls[name] }

func (o *fakeOrigin) total() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, c := range o.calls {
		n += c
	}
	return n
}

func (o *fakeOrigin) reset() { o.mu.Lock(); o.calls = map[string]int{}; o.mu.Unlock() }

func (o *fakeOrigin) note(name string) { o.mu.Lock(); o.calls[name]++; o.mu.Unlock() }

func less(a, b changes.Entry) bool { return compareEntries(a, b) < 0 }

func (o *fakeOrigin) sorted() []changes.Entry {
	var all []changes.Entry
	for _, e := range o.rows {
		all = append(all, e)
	}
	slices.SortFunc(all, compareEntries)
	return all
}

func (o *fakeOrigin) Page(_ context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	o.note("page")
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []changes.Entry
	for _, e := range o.sorted() {
		if e.Position > upTo || !slices.Contains(scopes, e.Scope) || (skipDeleted && e.Deleted) {
			continue
		}
		if !less(changes.Entry{Position: after.Pos, Scope: after.Scope, DocID: after.DocID}, e) {
			continue
		}
		out = append(out, e)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

func (o *fakeOrigin) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	o.note("has")
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, e := range o.rows {
		if e.Position <= upTo && slices.Contains(scopes, e.Scope) &&
			less(changes.Entry{Position: after.Pos, Scope: after.Scope, DocID: after.DocID}, e) {
			return true, nil
		}
	}
	return false, nil
}

func (o *fakeOrigin) Identity(context.Context) (string, error) {
	o.note("identity")
	return o.identity, nil
}
func (o *fakeOrigin) AppliedThrough(context.Context) (int64, error) {
	o.note("applied")
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.applied, nil
}
func (o *fakeOrigin) PurgeHorizon(context.Context) (int64, error) {
	o.note("horizon")
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.horizon, nil
}
func (o *fakeOrigin) Generations(context.Context) ([]changes.Generation, error) {
	o.note("generations")
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.gens), nil
}

func (o *fakeOrigin) EntriesAfter(_ context.Context, after, upTo int64, limit int) ([]changes.Entry, error) {
	o.note("entries")
	o.mu.Lock()
	n := o.calls["entries"]
	fn := o.afterEntriesFn
	o.mu.Unlock()
	if fn != nil {
		fn(n)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []changes.Entry
	for _, e := range o.sorted() {
		if e.Position > after && e.Position <= upTo {
			out = append(out, e)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

// populate fills the origin with a mix: three scopes, several tables,
// updates that supersede earlier positions, deletes, a move (two entries
// at one position), parents, and a null version.
func populate(o *fakeOrigin, docs int) {
	scopes := []string{"site_id:1", "site_id:2", "tenant_id:9", "*"}
	pos := int64(0)
	for i := 0; i < docs; i++ {
		pos++
		v := fmt.Sprintf("h:%032d", i)
		e := changes.Entry{
			SourceTable: []string{"employees", "shifts"}[i%2], DocID: fmt.Sprint(i),
			Scope: scopes[i%len(scopes)], Version: &v, Edits: int64(i%3 + 1), Position: pos, Txn: pos,
		}
		if i%5 == 0 {
			p := "employees|" + fmt.Sprint(i/2)
			e.Parent = &p
		}
		if i%11 == 0 {
			e.Version = nil
		}
		if i%7 == 3 {
			e.Deleted = true
		}
		o.put(e)
	}
	// A move: the old-scope entry is deleted at the same position as the
	// new live one.
	pos++
	v := "h:moved"
	o.put(changes.Entry{SourceTable: "employees", DocID: "1000", Scope: "site_id:2", Version: &v, Edits: 2, Position: pos, Txn: pos})
	o.put(changes.Entry{SourceTable: "employees", DocID: "1000", Scope: "site_id:1", Version: &v, Edits: 2, Position: pos, Txn: pos, Deleted: true})
}

func testJournal(t *testing.T, o *fakeOrigin, opt Options) (*Journal, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "local.db")
	opt.OwnsFile = true
	j, err := Open(context.Background(), path, o, opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	return j, path
}

func catchUp(t *testing.T, j *Journal) {
	t.Helper()
	if err := j.Cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// pullAll runs a whole pull through src the way the engine does: pages of
// size limit, each continuing from the last entry of the one before, and
// returns the pages. It is the shared helper behind every on/off
// comparison.
func pullAll(t *testing.T, src changes.PageSource, scopes []string, limit int, upTo int64, skipDeleted bool) [][]changes.Entry {
	t.Helper()
	var pages [][]changes.Entry
	var after changes.Position
	for {
		page, err := src.Page(context.Background(), scopes, after, upTo, limit, skipDeleted)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			return pages
		}
		pages = append(pages, page)
		last := page[len(page)-1]
		after = changes.Position{Pos: last.Position, Scope: last.Scope, DocID: last.DocID}
		if len(pages) > 10000 {
			t.Fatal("pull does not end")
		}
	}
}

// samePulls runs the same pulls through both sources and fails on any
// difference in any page.
func samePulls(t *testing.T, a, b changes.PageSource, upTo int64) {
	t.Helper()
	scopeSets := [][]string{{"site_id:1"}, {"site_id:1", "site_id:2", "*"}, {"tenant_id:9", "*", "site_id:2"}, {"nope"}}
	for _, scopes := range scopeSets {
		for _, limit := range []int{1, 7, 1000} {
			for _, skip := range []bool{false, true} {
				got, want := pullAll(t, a, scopes, limit, upTo, skip), pullAll(t, b, scopes, limit, upTo, skip)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("scopes %v limit %d skipDeleted %v: pages differ\n a: %v\n b: %v", scopes, limit, skip, got, want)
				}
			}
		}
	}
}

func TestPagesIdenticalOnAndOff(t *testing.T) {
	o := newOrigin()
	populate(o, 60)
	j, _ := testJournal(t, o, Options{BatchRows: 8})
	catchUp(t, j)
	if j.CopiedThrough() != o.applied {
		t.Fatalf("copied %d, applied %d", j.CopiedThrough(), o.applied)
	}
	samePulls(t, j, o, o.applied)
	// Entries past an older upTo are never returned either.
	samePulls(t, j, o, o.applied/2)
	if c, _ := j.Served(); c == 0 {
		t.Fatal("nothing was served from the copy")
	}
	for _, scopes := range [][]string{{"site_id:1"}, {"site_id:1", "site_id:2"}, {"nope"}} {
		for _, after := range []changes.Position{{}, {Pos: 20, Scope: "site_id:1", DocID: "4"}, {Pos: 61}, {Pos: 1000}} {
			got, _ := j.HasChanges(context.Background(), scopes, after, o.applied)
			want, _ := o.HasChanges(context.Background(), scopes, after, o.applied)
			if got != want {
				t.Errorf("HasChanges(%v, %+v) = %v, origin says %v", scopes, after, got, want)
			}
		}
	}
}

func TestChangesAfterTheCopyAreCopiedAndSuperseded(t *testing.T) {
	o := newOrigin()
	populate(o, 20)
	j, _ := testJournal(t, o, Options{BatchRows: 5})
	catchUp(t, j)
	// A document changes again (same key, new position) and is deleted.
	v := "h:new"
	o.put(changes.Entry{SourceTable: "employees", DocID: "0", Scope: "site_id:1", Version: &v, Edits: 9, Position: 100, Txn: 100})
	o.put(changes.Entry{SourceTable: "shifts", DocID: "1", Scope: "site_id:2", Edits: 5, Position: 101, Txn: 101, Deleted: true})
	catchUp(t, j)
	samePulls(t, j, o, o.applied)
}

func TestCopyHeldBehind(t *testing.T) {
	o := newOrigin()
	populate(o, 30)
	j, _ := testJournal(t, o, Options{})
	catchUp(t, j)
	held := j.CopiedThrough()
	// The database moves on; the copy is not told (held behind on purpose).
	for i := int64(1); i <= 10; i++ {
		v := fmt.Sprint("h:late", i)
		o.put(changes.Entry{SourceTable: "employees", DocID: fmt.Sprint("late", i), Scope: "site_id:1", Version: &v, Edits: 1, Position: held + i, Txn: held + i})
	}
	o.reset()
	got := pullAll(t, j, []string{"site_id:1"}, 4, o.applied, false)
	want := pullAll(t, o, []string{"site_id:1"}, 4, o.applied, false)
	o.reset()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("behind the cursor's needs, pages differ:\n got %v\nwant %v", got, want)
	}
	copyN, originN := j.Served()
	if originN == 0 {
		t.Fatalf("expected the origin to answer, served copy=%d origin=%d", copyN, originN)
	}
	// An older upTo is still within the copy.
	before := o.count("page")
	pullAll(t, j, []string{"site_id:1"}, 4, held, false)
	if o.count("page") != before {
		t.Error("a pull within the copy went to the database")
	}
	catchUp(t, j)
	samePulls(t, j, o, o.applied)
}

func TestFileDeletedMidLoad(t *testing.T) {
	o := newOrigin()
	populate(o, 40)
	clock := &fakeClock{t: time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)}
	j, path := testJournal(t, o, Options{BatchRows: 4, Now: clock.now})
	o.afterEntriesFn = func(n int) {
		if n == 3 {
			os.Remove(path)
		}
	}
	catchUp(t, j) // the load notices the loss and starts again
	o.afterEntriesFn = nil
	if j.Rebuilds() != 1 {
		t.Fatalf("rebuilds = %d, want 1", j.Rebuilds())
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the file was not recreated: %v", err)
	}
	if j.CopiedThrough() != o.applied {
		t.Fatalf("copied %d, applied %d", j.CopiedThrough(), o.applied)
	}
	samePulls(t, j, o, o.applied)

	// Deleted while idle: pulls go on from the database until the copy
	// has caught up again, with the same pages throughout.
	clock.advance(time.Minute) // the backoff of the first replacement is over
	os.Remove(path)
	os.Remove(path + "-wal")
	os.Remove(path + "-shm")
	samePulls(t, j, o, o.applied)
	if err := j.checkFilePresent(context.Background()); err != nil {
		t.Fatal(err)
	}
	if j.Ready() && j.CopiedThrough() != 0 {
		t.Fatal("a rebuilt copy claims entries it has not copied")
	}
	samePulls(t, j, o, o.applied)
	catchUp(t, j)
	if j.Rebuilds() != 2 {
		t.Fatalf("rebuilds = %d, want 2", j.Rebuilds())
	}
	samePulls(t, j, o, o.applied)
}

func TestDamagedFileIsReplaced(t *testing.T) {
	o := newOrigin()
	populate(o, 10)
	path := filepath.Join(t.TempDir(), "local.db")
	if err := os.WriteFile(path, []byte(strings.Repeat("not a database ", 500)), 0o600); err != nil {
		t.Fatal(err)
	}
	j, err := Open(context.Background(), path, o, Options{OwnsFile: true})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	catchUp(t, j)
	samePulls(t, j, o, o.applied)
}

func TestAnotherDatabaseOrARestoreRebuilds(t *testing.T) {
	o := newOrigin()
	populate(o, 20)
	j, _ := testJournal(t, o, Options{VerifyEvery: time.Nanosecond})
	catchUp(t, j)

	// Another cluster: the copy is dropped and copied again.
	o.mu.Lock()
	o.identity = "cluster-2"
	o.mu.Unlock()
	catchUp(t, j)
	if j.Rebuilds() != 1 {
		t.Fatalf("rebuilds after an identity change = %d", j.Rebuilds())
	}
	samePulls(t, j, o, o.applied)

	// A restore under one identity: applied_through goes back.
	o.mu.Lock()
	for k, e := range o.rows {
		if e.Position > 10 {
			delete(o.rows, k)
		}
	}
	o.applied = 10
	o.mu.Unlock()
	catchUp(t, j)
	if j.Rebuilds() != 2 || j.CopiedThrough() != 10 {
		t.Fatalf("rebuilds %d copied %d after a restore", j.Rebuilds(), j.CopiedThrough())
	}
	samePulls(t, j, o, o.applied)

	// A generation row that differs from the one copied.
	o.mu.Lock()
	o.gens = []changes.Generation{{Number: 1, ID: "bbbbbbbbbbbbbbbb", Start: 1}}
	o.mu.Unlock()
	catchUp(t, j)
	if j.Rebuilds() != 3 {
		t.Fatalf("rebuilds after a generation change = %d", j.Rebuilds())
	}
	// A new generation after the copied ones is not a difference.
	o.mu.Lock()
	o.gens = append(o.gens, changes.Generation{Number: 2, ID: "cccccccccccccccc", Start: 11})
	o.mu.Unlock()
	catchUp(t, j)
	if j.Rebuilds() != 3 {
		t.Fatalf("a new generation caused a rebuild: %d", j.Rebuilds())
	}
}

// TestCounterSetBackRebuilds is a restore that sets the position counter
// back under a copy that holds the positions it hands out again: the new
// generation starts at or below copied_through, and the writes after it
// reuse positions the copy never reads again. applied_through does not go
// below the copy (it stayed, or the writes outran the tailer), so only the
// generation says so. The copy must be rebuilt; serving it would hold a
// moved document at its old position for good.
func TestCounterSetBackRebuilds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		applied int64 // applied_through after the writes; 0 keeps it
	}{
		{"applied through stays", 0},
		{"writes outran the tailer", 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := newOrigin()
			populate(o, 20)
			j, _ := testJournal(t, o, Options{VerifyEvery: time.Hour})
			catchUp(t, j)
			copied := j.CopiedThrough()

			// The counter goes back to 15: generation 2 starts at 16,
			// and document 3 moves from site_id:2 to site_id:1 at the
			// reused position 17.
			v := "h:reused"
			o.mu.Lock()
			o.gens = append(o.gens, changes.Generation{Number: 2, ID: "dddddddddddddddd", Start: 16})
			o.mu.Unlock()
			o.put(changes.Entry{SourceTable: "shifts", DocID: "3", Scope: "site_id:1", Version: &v, Edits: 9, Position: 17, Txn: 17})
			o.put(changes.Entry{SourceTable: "shifts", DocID: "3", Scope: "site_id:2", Version: &v, Edits: 9, Position: 17, Txn: 17, Deleted: true})
			if tc.applied > 0 {
				o.setApplied(tc.applied)
			} else {
				o.setApplied(copied)
			}
			catchUp(t, j)
			if j.Rebuilds() != 1 {
				t.Fatalf("rebuilds after the counter went back = %d, want 1", j.Rebuilds())
			}
			catchUp(t, j)
			samePulls(t, j, o, o.applied)

			// A generation recorded after the copied positions, and
			// copied past, is no reason for another rebuild.
			o.mu.Lock()
			o.gens = append(o.gens, changes.Generation{Number: 3, ID: "eeeeeeeeeeeeeeee", Start: o.applied + 1})
			o.mu.Unlock()
			o.put(changes.Entry{SourceTable: "employees", DocID: "x", Scope: "site_id:1", Version: &v, Edits: 1, Position: o.applied + 1, Txn: o.applied + 1})
			catchUp(t, j)
			o.put(changes.Entry{SourceTable: "employees", DocID: "y", Scope: "site_id:1", Version: &v, Edits: 1, Position: o.applied + 1, Txn: o.applied + 1})
			catchUp(t, j)
			if j.Rebuilds() != 1 {
				t.Fatalf("a generation after the copy caused a rebuild: %d", j.Rebuilds())
			}
			samePulls(t, j, o, o.applied)
		})
	}
}

func TestPurgedDeletedEntriesAreTrimmed(t *testing.T) {
	o := newOrigin()
	populate(o, 40)
	j, _ := testJournal(t, o, Options{VerifyEvery: time.Nanosecond})
	catchUp(t, j)
	// Housekeeping purges deleted entries up to position 25.
	o.mu.Lock()
	for k, e := range o.rows {
		if e.Deleted && e.Position <= 25 {
			delete(o.rows, k)
		}
	}
	o.horizon = 25
	o.mu.Unlock()
	catchUp(t, j)
	samePulls(t, j, o, o.applied)
}

// purgeThrough removes the deleted entries up to horizon and moves the
// horizon there, as housekeeping does.
func (o *fakeOrigin) purgeThrough(horizon int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for k, e := range o.rows {
		if e.Deleted && e.Position <= horizon {
			delete(o.rows, k)
		}
	}
	o.horizon = horizon
}

// A row deleted after the copy last read, its deleted entry purged before
// the copy reads it: the copy must not keep the row's earlier live entry.
// Once with the journal closed over the purge (a restart), once with the
// purge landing while the tailer reads its next batch.
func TestPurgePastTheCopyRebuildsIt(t *testing.T) {
	for _, restart := range []bool{true, false} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			o := newOrigin()
			populate(o, 20)
			j, path := testJournal(t, o, Options{})
			catchUp(t, j)
			before := j.Rebuilds()
			// Doc "4" (live, site_id:1) is deleted at a new position.
			o.put(changes.Entry{SourceTable: "employees", DocID: "4", Scope: "site_id:1", Edits: 2, Position: 100, Txn: 100, Deleted: true})
			v := "h:later"
			o.put(changes.Entry{SourceTable: "shifts", DocID: "5", Scope: "site_id:2", Version: &v, Edits: 2, Position: 101, Txn: 101})
			if restart {
				j.Close()
				o.purgeThrough(100)
				var err error
				if j, err = Open(context.Background(), path, o, Options{OwnsFile: true}); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { j.Close() })
			} else {
				o.mu.Lock()
				o.afterEntriesFn = func(int) { o.purgeThrough(100) }
				o.mu.Unlock()
			}
			for i := 0; i < 3; i++ {
				catchUp(t, j)
			}
			if j.CopiedThrough() != o.applied || !j.Ready() {
				t.Fatalf("copied %d of %d, ready %v", j.CopiedThrough(), o.applied, j.Ready())
			}
			if j.Rebuilds() == before {
				t.Error("the copy was not rebuilt")
			}
			samePulls(t, j, o, o.applied)
		})
	}
}

// A purge whose horizon the copy had already read past rebuilds nothing,
// across a restart too.
func TestPurgeBehindTheCopyKeepsIt(t *testing.T) {
	o := newOrigin()
	populate(o, 20)
	j, path := testJournal(t, o, Options{})
	catchUp(t, j)
	j.Close()
	o.purgeThrough(o.applied)
	j, err := Open(context.Background(), path, o, Options{OwnsFile: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	catchUp(t, j)
	if n := j.Rebuilds(); n != 0 {
		t.Errorf("%d rebuilds", n)
	}
	samePulls(t, j, o, o.applied)
}

// The copy trims with the purge's own predicate: a deleted entry below the
// horizon that is still younger than the retention stays (the database
// keeps it too), an old one goes.
func TestTrimUsesTheRetentionNotOnlyTheHorizon(t *testing.T) {
	now := time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)
	o := newOrigin()
	put := func(doc string, pos int64, deleted bool, age time.Duration) {
		o.put(changes.Entry{SourceTable: "t", DocID: doc, Scope: "*", Position: pos, Txn: pos, Edits: 1, Deleted: deleted, ChangedAt: now.Add(-age)})
	}
	put("old", 1, true, 200*24*time.Hour)
	put("young", 2, true, 24*time.Hour)
	put("live", 3, false, 200*24*time.Hour)
	put("above", 9, true, 200*24*time.Hour)
	o.horizon = 5
	j, _ := testJournal(t, o, Options{VerifyEvery: time.Nanosecond, Retention: 90 * 24 * time.Hour, Now: func() time.Time { return now }})
	catchUp(t, j)
	now = now.Add(time.Minute)
	catchUp(t, j) // the verification after the copy trims
	have := map[string]bool{}
	es, err := j.Page(context.Background(), []string{"*"}, changes.Position{}, 9, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		have[e.DocID] = true
	}
	if have["old"] || !have["young"] || !have["live"] || !have["above"] {
		t.Errorf("the copy holds %v, want young, live and above but not old", have)
	}
	// Time passes: the young entry is now past the retention, and still
	// below the horizon, so the next verification trims it.
	now = now.Add(100 * 24 * time.Hour)
	catchUp(t, j)
	es, _ = j.Page(context.Background(), []string{"*"}, changes.Position{}, 9, 100, false)
	for _, e := range es {
		if e.DocID == "young" {
			t.Errorf("the aged entry is still in the copy")
		}
	}
}

func TestTwoInstancesServeIdenticalPages(t *testing.T) {
	o := newOrigin()
	populate(o, 50)
	a, _ := testJournal(t, o, Options{BatchRows: 6})
	b, _ := testJournal(t, o, Options{BatchRows: 11})
	catchUp(t, a)
	catchUp(t, b)
	samePulls(t, a, b, o.applied)
	// One instance lags and the other does not: still the same pages.
	v := "h:x"
	o.put(changes.Entry{SourceTable: "employees", DocID: "n", Scope: "site_id:1", Version: &v, Edits: 1, Position: 500, Txn: 500})
	catchUp(t, b)
	samePulls(t, a, b, o.applied)
	samePulls(t, a, o, o.applied)
}

func TestCheckCostsTheDatabaseNothing(t *testing.T) {
	o := newOrigin()
	populate(o, 50)
	j, _ := testJournal(t, o, Options{})
	catchUp(t, j)
	o.reset()
	scopes := []string{"site_id:1", "*"}
	for _, after := range []changes.Position{{}, {Pos: 30}, {Pos: 5000}} {
		if _, err := j.HasChanges(context.Background(), scopes, after, o.applied); err != nil {
			t.Fatal(err)
		}
	}
	if n := o.total(); n != 0 {
		t.Fatalf("%d database calls for three checks (%v)", n, o.calls)
	}
	// A copy that is behind sends the check to the database.
	o.setApplied(o.applied + 5)
	if _, err := j.HasChanges(context.Background(), scopes, changes.Position{Pos: 30}, o.applied); err != nil {
		t.Fatal(err)
	}
	if o.count("has") != 1 {
		t.Fatalf("a check past the copy made %d database checks, want 1", o.count("has"))
	}
}

func TestNotReadyUntilVerified(t *testing.T) {
	o := newOrigin()
	populate(o, 5)
	j, _ := testJournal(t, o, Options{})
	if !j.Ready() {
		t.Fatal("Open verified against the database and the copy is still not ready")
	}
	j.ready.Store(false)
	o.reset()
	pullAll(t, j, []string{"site_id:1"}, 3, o.applied, false)
	if c, _ := j.Served(); c != 0 {
		t.Fatal("an unready copy answered")
	}
}

func TestManyScopesAreMergedInOrder(t *testing.T) {
	was := chunkScopes
	chunkScopes = 7
	t.Cleanup(func() { chunkScopes = was })
	o := newOrigin()
	var scopes []string
	for i := 0; i < chunkScopes*2+37; i++ {
		s := fmt.Sprintf("site_id:%05d", i)
		scopes = append(scopes, s)
		o.put(changes.Entry{SourceTable: "t", DocID: fmt.Sprint(i), Scope: s, Edits: 1, Position: int64(1 + (i*7919)%2000), Txn: 1})
	}
	j, _ := testJournal(t, o, Options{BatchRows: 100})
	catchUp(t, j)
	for _, limit := range []int{1, 50, 5000} {
		got, want := pullAll(t, j, scopes, limit, o.applied, false), pullAll(t, o, scopes, limit, o.applied, false)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("limit %d: pages differ", limit)
		}
	}
}

func TestOneBigPositionGroupStillCopies(t *testing.T) {
	// Every entry at one position, more than the batch: the copy widens
	// the batch rather than stalling.
	o := newOrigin()
	for i := 0; i < 25; i++ {
		o.put(changes.Entry{SourceTable: "t", DocID: fmt.Sprint(i), Scope: "*", Edits: 1, Position: 3, Txn: 3})
	}
	j, _ := testJournal(t, o, Options{BatchRows: 4})
	catchUp(t, j)
	if j.CopiedThrough() != 3 {
		t.Fatalf("copied %d", j.CopiedThrough())
	}
	samePulls(t, j, o, 3)
}

func TestRunStopsWithItsContext(t *testing.T) {
	o := newOrigin()
	populate(o, 10)
	j, _ := testJournal(t, o, Options{Poll: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { j.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for j.CopiedThrough() != o.applied && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if j.CopiedThrough() != o.applied {
		t.Fatal("Run did not copy")
	}
	v := "h:z"
	o.put(changes.Entry{SourceTable: "t", DocID: "z", Scope: "*", Version: &v, Edits: 1, Position: 99, Txn: 99})
	for j.CopiedThrough() != 99 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if j.CopiedThrough() != 99 {
		t.Fatal("Run did not follow a move of applied_through")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
}

func TestSharedFileIsNeverDeleted(t *testing.T) {
	o := newOrigin()
	populate(o, 10)
	path := filepath.Join(t.TempDir(), "shared.db")
	j, err := Open(context.Background(), path, o, Options{OwnsFile: false})
	if err != nil {
		t.Fatal(err)
	}
	catchUp(t, j)
	// Another user's table in the same file survives a rebuild.
	if _, err := j.db.Exec(`CREATE TABLE entries (seq INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if err := j.reset(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := j.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name = 'entries'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("the other table is gone: %d %v", n, err)
	}
	j.Close()
}

// fakeClock is a clock the tests move by hand.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func TestMetaRoundTrip(t *testing.T) {
	v, p := "h:abc", "parent-1"
	at := time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.UTC)
	for _, e := range []changes.Entry{
		{SourceTable: "employees", DocID: "e1", Scope: "site_id:1", Version: &v, Edits: 3, Position: 9, Txn: 7, ChangedAt: at, Parent: &p, Deleted: true},
		{SourceTable: "t", DocID: "", Scope: "*", Edits: 0, Position: 1},
		{SourceTable: "", DocID: "x", Scope: "*", Version: &v, Edits: -1, Position: 2, Txn: 1 << 40},
	} {
		meta := appendMeta(nil, &e)
		row := e.DocID + string(meta)
		var strs [2]string
		got, err := decodeEntry(row, len(e.DocID), e.Scope, e.Position, &strs)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, e) {
			t.Errorf("round trip: got %+v want %+v", got, e)
		}
		// Every truncation is refused, never a panic.
		for n := 1; n < len(meta); n++ {
			decodeEntry(e.DocID+string(meta[:n]), len(e.DocID), e.Scope, e.Position, &strs)
		}
	}
}

// A page starting inside a position, with keys on both sides of the
// cursor's scope, comes out as the database's would.
func TestPageBoundsAroundTheCursorScope(t *testing.T) {
	o := newOrigin()
	for i, sc := range []string{"a", "b", "c"} {
		for k := 0; k < 4; k++ {
			o.put(changes.Entry{SourceTable: "t", DocID: fmt.Sprint(k), Scope: sc, Edits: 1, Position: int64(1 + (i+k)%3), Txn: 1})
		}
	}
	j, _ := testJournal(t, o, Options{BatchRows: 100})
	catchUp(t, j)
	scopes := []string{"c", "a", "b", "a", ""}
	for _, after := range []changes.Position{{}, {Pos: 1, Scope: "b", DocID: "1"}, {Pos: 2, Scope: "a", DocID: "9"}, {Pos: 2, Scope: "zz"}, {Pos: 3, Scope: "c", DocID: "3"}} {
		for _, skip := range []bool{false, true} {
			for _, limit := range []int{1, 3, 100} {
				got, err := j.Page(context.Background(), scopes, after, o.applied, limit, skip)
				if err != nil {
					t.Fatal(err)
				}
				want, _ := o.Page(context.Background(), []string{"a", "b", "c"}, after, o.applied, limit, skip)
				if !reflect.DeepEqual(got, want) {
					t.Errorf("after %+v skip %v limit %d:\n got %v\nwant %v", after, skip, limit, got, want)
				}
			}
		}
	}
}

func TestCorruptFileIsReplacedWithBackoff(t *testing.T) {
	for _, damage := range []string{"corrupt", "notadb"} {
		t.Run(damage, func(t *testing.T) {
			o := newOrigin()
			populate(o, 30)
			clock := &fakeClock{t: time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)}
			j, path := testJournal(t, o, Options{BatchRows: 10, Now: clock.now})
			catchUp(t, j)
			samePulls(t, j, o, o.applied)
			spoil := func() {
				j.Close()
				j.mu.Lock()
				defer j.mu.Unlock()
				switch damage {
				case "notadb":
					os.Remove(path + "-wal")
					os.Remove(path + "-shm")
					if err := os.WriteFile(path, []byte(strings.Repeat("this is not a database ", 400)), 0o600); err != nil {
						t.Fatal(err)
					}
				default:
					// Overwrite pages in the middle of the file.
					b, err := os.ReadFile(path)
					if err != nil || len(b) < 8192 {
						t.Fatalf("file: %v %d", err, len(b))
					}
					for i := 4096; i < len(b); i++ {
						b[i] = 0xAB
					}
					os.Remove(path + "-wal")
					os.Remove(path + "-shm")
					if err := os.WriteFile(path, b, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				db, err := sql.Open("sqlite3", "file:"+path+"?_busy_timeout=5000")
				if err != nil {
					t.Fatal(err)
				}
				j.db = db
			}
			before := j.Rebuilds()
			spoil()
			o.setApplied(o.applied + 0)
			// The first sight of the damage replaces the file at once.
			if err := j.Cycle(context.Background()); err != nil {
				t.Fatalf("cycle: %v", err)
			}
			if j.Rebuilds() != before+1 {
				t.Fatalf("rebuilds = %d, want %d", j.Rebuilds(), before+1)
			}
			catchUp(t, j)
			samePulls(t, j, o, o.applied)
			// Damaged again at once: the replacement waits.
			spoil()
			err := j.Cycle(context.Background())
			if err == nil || !strings.Contains(err.Error(), "waits") {
				t.Fatalf("second replacement within the wait: %v", err)
			}
			if j.Rebuilds() != before+1 {
				t.Fatalf("rebuilds moved during the wait: %d", j.Rebuilds())
			}
			// Once the wait has passed it is replaced, and the wait doubled.
			clock.advance(1100 * time.Millisecond)
			if err := j.Cycle(context.Background()); err != nil {
				t.Fatalf("after the wait: %v", err)
			}
			if j.Rebuilds() != before+2 || j.replaceWait != 2*time.Second {
				t.Fatalf("rebuilds %d wait %v", j.Rebuilds(), j.replaceWait)
			}
			catchUp(t, j)
			samePulls(t, j, o, o.applied)
		})
	}
}

func TestReplaceWaitDoublesToAnUpperBoundAndStartsOver(t *testing.T) {
	o := newOrigin()
	populate(o, 5)
	clock := &fakeClock{t: time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)}
	j, _ := testJournal(t, o, Options{Now: clock.now})
	ctx := context.Background()
	var waits []time.Duration
	for i := 0; i < 12; i++ {
		if err := j.replaceFile(ctx, "test"); err != nil {
			t.Fatal(err)
		}
		waits = append(waits, j.replaceWait)
		clock.advance(j.replaceWait)
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, 64 * time.Second,
		128 * time.Second, 256 * time.Second, 300 * time.Second, 300 * time.Second, 300 * time.Second}
	if !reflect.DeepEqual(waits, want) {
		t.Fatalf("waits = %v", waits)
	}
	// A long quiet spell starts the wait over.
	clock.advance(time.Hour)
	if err := j.replaceFile(ctx, "test"); err != nil || j.replaceWait != time.Second {
		t.Fatalf("after a quiet hour: wait %v err %v", j.replaceWait, err)
	}
}

func TestFileIsPrivate(t *testing.T) {
	o := newOrigin()
	populate(o, 10)
	j, path := testJournal(t, o, Options{})
	catchUp(t, j)
	for _, suffix := range []string{"", "-wal", "-shm"} {
		fi, err := os.Stat(path + suffix)
		if err != nil {
			continue // the log files exist only while there is something in them
		}
		if fi.Mode().Perm() != 0o600 {
			t.Errorf("%s has mode %v, want 0600", path+suffix, fi.Mode().Perm())
		}
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("main file: %v %v", fi, err)
	}
}

func TestBehindCountsPositionsNotCopied(t *testing.T) {
	o := newOrigin()
	populate(o, 40)
	j, _ := testJournal(t, o, Options{BatchRows: 5})
	if j.Behind() != 0 {
		t.Fatalf("behind before any cycle: %d", j.Behind())
	}
	o.afterEntriesFn = func(n int) {
		if n == 2 {
			o.mu.Lock()
			o.calls["stop"]++
			o.mu.Unlock()
		}
	}
	catchUp(t, j)
	if j.Behind() != 0 {
		t.Fatalf("behind after catching up: %d", j.Behind())
	}
	o.put(changes.Entry{SourceTable: "t", DocID: "late", Scope: "site_id:1", Edits: 1, Position: o.applied + 10, Txn: 1})
	// Read applied_through the way a cycle does, without copying.
	j.appliedSeen.Store(o.applied)
	if got := j.Behind(); got != 10 {
		t.Fatalf("behind = %d, want 10", got)
	}
}

// failingOrigin makes the copy fail on demand.
type failingOrigin struct {
	*fakeOrigin
	fail error
}

func (f *failingOrigin) AppliedThrough(ctx context.Context) (int64, error) {
	if f.fail != nil {
		return 0, f.fail
	}
	return f.fakeOrigin.AppliedThrough(ctx)
}

type lines struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lines) Write(p []byte) (int, error) { l.mu.Lock(); defer l.mu.Unlock(); return l.b.Write(p) }
func (l *lines) String() string              { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func TestFailingCyclesLogOncePerMinuteWithACount(t *testing.T) {
	o := &failingOrigin{fakeOrigin: newOrigin(), fail: errors.New("database is away")}
	populate(o.fakeOrigin, 5)
	clock := &fakeClock{t: time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)}
	var out lines
	log := slog.New(slog.NewTextHandler(&out, nil))
	path := filepath.Join(t.TempDir(), "local.db")
	j, err := Open(context.Background(), path, o, Options{Now: clock.now, Log: log, OwnsFile: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	out.b.Reset()
	cycle := func() { j.noteCycle(j.Cycle(context.Background())) }
	cycle() // the first failure is logged at once
	for i := 0; i < 50; i++ {
		clock.advance(time.Second)
		cycle()
	}
	count := func() int { return strings.Count(out.String(), "copy failed") }
	if count() != 1 {
		t.Fatalf("%d lines in 50 seconds:\n%s", count(), out.String())
	}
	clock.advance(15 * time.Second)
	cycle()
	if count() != 2 || !strings.Contains(out.String(), `"failed cycles since the last line"=51`) {
		t.Fatalf("lines:\n%s", out.String())
	}
	o.fail = nil
	cycle()
	if !strings.Contains(out.String(), "copying again") {
		t.Fatalf("no recovery line:\n%s", out.String())
	}
}

// ruinMiddle overwrites the second half of a closed journal file with
// bytes that are not pages, leaving the header, the schema pages at the
// front and the file's length alone.
func ruinMiddle(t *testing.T, path string) {
	t.Helper()
	os.Remove(path + "-wal")
	os.Remove(path + "-shm")
	b, err := os.ReadFile(path)
	if err != nil || len(b) < 64*1024 {
		t.Fatalf("file: %v, %d bytes", err, len(b))
	}
	for i := len(b) / 2; i < len(b); i++ {
		b[i] = 0xAB
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func fullJournalFile(t *testing.T, o *fakeOrigin) string {
	t.Helper()
	j, path := testJournal(t, o, Options{BatchRows: 500})
	catchUp(t, j)
	if j.CopiedThrough() != o.applied {
		t.Fatalf("copied %d, applied %d", j.CopiedThrough(), o.applied)
	}
	j.Close()
	return path
}

// A file small enough to check quickly is checked whole at open: bad pages
// behind a good header are found and the file is replaced. A file past the
// limit is checked by its header alone, which costs nothing at start-up
// (PRAGMA quick_check measured 9.4 s on 1.09 GB with a cold cache), and
// opens as it is.
func TestOpenChecksSmallFilesWholeAndLargeFilesByHeader(t *testing.T) {
	o := newOrigin()
	populate(o, 3000)
	path := fullJournalFile(t, o)
	ruinMiddle(t, path)

	open := func() *Journal {
		j, err := Open(context.Background(), path, o, Options{OwnsFile: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { j.Close() })
		return j
	}

	saved := fullCheckLimit
	defer func() { fullCheckLimit = saved }()

	fullCheckLimit = 1 // everything counts as large
	if j := open(); j.CopiedThrough() != o.applied {
		t.Fatalf("a large file was checked whole: copied_through = %d, want %d (kept)", j.CopiedThrough(), o.applied)
	}

	fullCheckLimit = saved // 128 MiB: this file is small
	if j := open(); j.CopiedThrough() != 0 {
		t.Fatalf("a small file with bad pages was kept: copied_through = %d", j.CopiedThrough())
	}
}

// Whatever the size, a read that fails is followed by the whole check at
// the next cycle, and a file that fails it is replaced like a missing one.
func TestReadErrorRunsTheWholeCheckAndReplacesAFailingFile(t *testing.T) {
	o := newOrigin()
	populate(o, 3000)
	path := fullJournalFile(t, o)
	ruinMiddle(t, path)
	saved := fullCheckLimit
	defer func() { fullCheckLimit = saved }()
	fullCheckLimit = 1

	j, err := Open(context.Background(), path, o, Options{OwnsFile: true})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if err := j.Cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !j.Ready() || j.Rebuilds() != 0 {
		t.Fatalf("ready %v rebuilds %d: nothing has gone wrong yet", j.Ready(), j.Rebuilds())
	}

	// An error that is not plainly damage (the disk failing, say).
	j.readFailed(errors.New("disk I/O error"))
	if !j.suspect.Load() {
		t.Fatal("a failed read did not mark the file for the whole check")
	}
	if err := j.Cycle(context.Background()); err != nil {
		t.Fatalf("cycle: %v", err)
	}
	if j.Rebuilds() != 1 || j.suspect.Load() {
		t.Fatalf("rebuilds %d suspect %v: the file that fails the check must be replaced", j.Rebuilds(), j.suspect.Load())
	}
	catchUp(t, j)
	scopes := []string{"site_id:1", "site_id:2", "tenant_id:9", "*"}
	if got, want := pullAll(t, j, scopes, 500, o.applied, false), pullAll(t, o, scopes, 500, o.applied, false); !reflect.DeepEqual(got, want) {
		t.Fatal("pages after the replacement differ from the database's")
	}

	// A read error on a healthy file costs a check and nothing else.
	j.readFailed(errors.New("disk I/O error"))
	if err := j.Cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if j.Rebuilds() != 1 || !j.Ready() {
		t.Errorf("healthy file after a read error: rebuilds %d ready %v", j.Rebuilds(), j.Ready())
	}

	// A reader that merely gave up (its request ended) says nothing about the file.
	j.readFailed(context.Canceled)
	if j.suspect.Load() {
		t.Error("a cancelled read marked the file suspect")
	}
}

// The header check refuses what is not a SQLite file, an impossible page
// size, and a file shorter than its header says.
func TestHeaderCheck(t *testing.T) {
	o := newOrigin()
	populate(o, 50)
	path := fullJournalFile(t, o)
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	write := func(b []byte) string {
		p := filepath.Join(t.TempDir(), "h.db")
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if err := checkHeader(write(good), int64(len(good))); err != nil {
		t.Fatalf("a good file: %v", err)
	}
	truncated := good[:len(good)-4096]
	if err := checkHeader(write(truncated), int64(len(truncated))); err == nil || !strings.Contains(err.Error(), "header says") {
		t.Errorf("truncated: %v", err)
	}
	if err := checkHeader(write(good[:60]), 60); err == nil {
		t.Error("shorter than a header was accepted")
	}
	junk := []byte(strings.Repeat("this is not a database ", 100))
	if err := checkHeader(write(junk), int64(len(junk))); err == nil || !strings.Contains(err.Error(), "not a SQLite") {
		t.Errorf("junk: %v", err)
	}
	odd := append([]byte(nil), good...)
	odd[16], odd[17] = 0x03, 0x00 // 768 bytes
	if err := checkHeader(write(odd), int64(len(odd))); err == nil || !strings.Contains(err.Error(), "page size") {
		t.Errorf("odd page size: %v", err)
	}
}
