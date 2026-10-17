package journal

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/scope"
)

func open(t *testing.T) *SQLite {
	t.Helper()
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

var (
	site7  = []string{"site_id:7", "tenant_id:42"}
	site8  = []string{"site_id:8", "tenant_id:42"}
	tenant = []string{"tenant_id:42"}
)

func e(table, key string, op Op, scopes []string, ver string) Entry {
	return Entry{Table: table, Key: key, Op: op, Scopes: scopes, Version: ver}
}

func TestAppendAssignsSeqAndPersistsPosition(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	entries := []Entry{e("employees", "1", Insert, site7, "h:a"), e("employees", "2", Insert, site8, "h:b")}
	last, err := s.Append(ctx, entries, Position{Connector: "pg", Pos: "0/16B3748"})
	if err != nil || last != 2 || entries[0].Seq != 1 || entries[1].Seq != 2 {
		t.Fatalf("append: last=%d seqs=%d,%d err=%v", last, entries[0].Seq, entries[1].Seq, err)
	}
	p, ok, _ := s.Position(ctx, "pg")
	if !ok || p.Pos != "0/16B3748" || p.Seq != 2 {
		t.Errorf("position = %+v ok=%v", p, ok)
	}
	// Position-only append advances the position without entries.
	if _, err := s.Append(ctx, nil, Position{Connector: "pg", Pos: "0/16B3800"}); err != nil {
		t.Fatal(err)
	}
	p, _, _ = s.Position(ctx, "pg")
	if p.Pos != "0/16B3800" || p.Seq != 2 {
		t.Errorf("position after empty append = %+v", p)
	}
	if _, ok, _ := s.Position(ctx, "nope"); ok {
		t.Error("unknown connector should have no position")
	}
	if h, _ := s.Head(ctx); h != 2 {
		t.Errorf("head = %d", h)
	}
}

func TestAfterFiltersByScopeAndCoalesces(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	_, err := s.Append(ctx, []Entry{
		e("employees", "1", Insert, site7, "h:1a"),
		e("employees", "2", Insert, site8, "h:2a"),
		e("shift_types", "9", Insert, tenant, "h:9a"),
		e("employees", "1", Update, site7, "h:1b"),
		e("employees", "1", Update, site7, "h:1c"),
		e("employees", "3", Insert, site7, "h:3a"),
		e("employees", "3", Delete, site7, ""),
	}, Position{})
	if err != nil {
		t.Fatal(err)
	}

	keys := []string{ScopeKey(site7), ScopeKey(tenant)}
	changes, next, more, err := s.After(ctx, 0, keys, 100)
	if err != nil {
		t.Fatal(err)
	}
	if more || next != 7 {
		t.Errorf("next=%d more=%v", next, more)
	}
	got := render(changes)
	want := "employees/1 update h:1c @5|shift_types/9 insert h:9a @3|employees/3 delete  @7"
	if got != want {
		t.Errorf("changes:\n got %s\nwant %s", got, want)
	}
	for _, c := range changes {
		if c.Key == "2" {
			t.Error("site 8's row leaked into site 7's pull")
		}
	}
}

func TestAfterPagesAndReportsMore(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	var entries []Entry
	for i := 0; i < 10; i++ {
		entries = append(entries, e("t", string(rune('a'+i)), Insert, site7, "h:x"))
	}
	s.Append(ctx, entries, Position{})
	keys := []string{ScopeKey(site7)}

	c1, next, more, _ := s.After(ctx, 0, keys, 4)
	if len(c1) != 4 || next != 4 || !more {
		t.Fatalf("page1: n=%d next=%d more=%v", len(c1), next, more)
	}
	c2, next, more, _ := s.After(ctx, next, keys, 4)
	if len(c2) != 4 || next != 8 || !more {
		t.Fatalf("page2: n=%d next=%d more=%v", len(c2), next, more)
	}
	c3, next, more, _ := s.After(ctx, next, keys, 4)
	if len(c3) != 2 || next != 10 || more {
		t.Fatalf("page3: n=%d next=%d more=%v", len(c3), next, more)
	}
	c4, next, more, _ := s.After(ctx, next, keys, 4)
	if len(c4) != 0 || next != 10 || more {
		t.Fatalf("page4 (caught up): n=%d next=%d more=%v", len(c4), next, more)
	}
}

func TestSinceAndLatest(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	s.Append(ctx, []Entry{
		e("employees", "1", Insert, site7, "h:1a"),
		e("employees", "1", Update, site7, "h:1b"),
		e("employees", "2", Insert, site7, "h:2a"),
		e("employees", "1", Update, site7, "h:1c"),
	}, Position{})

	since, _ := s.Since(ctx, "employees", "1", 1)
	if len(since) != 2 || since[0].Version != "h:1b" || since[1].Version != "h:1c" {
		t.Errorf("since = %+v", since)
	}
	since, _ = s.Since(ctx, "employees", "1", 4)
	if len(since) != 0 {
		t.Errorf("client at cursor 4 is current, got %+v", since)
	}
	latest, ok, _ := s.Latest(ctx, "employees", "1")
	if !ok || latest.Seq != 4 || latest.Version != "h:1c" || strings.Join(latest.Scopes, ",") != "site_id:7,tenant_id:42" {
		t.Errorf("latest = %+v ok=%v", latest, ok)
	}
	if _, ok, _ := s.Latest(ctx, "employees", "404"); ok {
		t.Error("unknown row should have no latest")
	}
}

func TestPruneAndCursorTooOld(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	old := time.Now().Add(-100 * time.Hour)
	s.Append(ctx, []Entry{
		{Table: "t", Key: "1", Op: Insert, Scopes: site7, Version: "h:1", At: old},
		{Table: "t", Key: "2", Op: Insert, Scopes: site7, Version: "h:2", At: old},
		{Table: "t", Key: "3", Op: Insert, Scopes: site7, Version: "h:3"},
	}, Position{})

	n, err := s.Prune(ctx, time.Now().Add(-72*time.Hour))
	if err != nil || n != 2 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	if oldest, _ := s.Oldest(ctx); oldest != 3 {
		t.Errorf("oldest = %d", oldest)
	}
	// A client at cursor 0 or 1 missed entries that are gone.
	keys := []string{ScopeKey(site7)}
	if _, _, _, err := s.After(ctx, 0, keys, 10); !errors.Is(err, ErrCursorTooOld) {
		t.Errorf("cursor 0: got %v", err)
	}
	if _, _, _, err := s.After(ctx, 1, keys, 10); !errors.Is(err, ErrCursorTooOld) {
		t.Errorf("cursor 1: got %v", err)
	}
	// Cursor 2 is exactly oldest-1: nothing between it and the oldest was lost.
	if c, _, _, err := s.After(ctx, 2, keys, 10); err != nil || len(c) != 1 {
		t.Errorf("cursor 2: %v %v", c, err)
	}
	// Prune never removes the newest entry, so Head stays stable.
	s.Prune(ctx, time.Now().Add(time.Hour))
	if h, _ := s.Head(ctx); h != 3 {
		t.Errorf("head after aggressive prune = %d", h)
	}
}

// An entry stamped earlier than the one before it (the clock moved back)
// is not pruned out of the middle of the journal: a cursor before it
// would pass the too-old check and miss it.
func TestPruneKeepsAPrefixAfterTheClockMovedBack(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	old := time.Now().Add(-100 * time.Hour)
	s.Append(ctx, []Entry{
		{Table: "t", Key: "1", Op: Insert, Scopes: site7, Version: "h:1", At: old},
		{Table: "t", Key: "2", Op: Insert, Scopes: site7, Version: "h:2"},
		{Table: "t", Key: "3", Op: Insert, Scopes: site7, Version: "h:3", At: old},
		{Table: "t", Key: "4", Op: Insert, Scopes: site7, Version: "h:4"},
	}, Position{})
	if n, err := s.Prune(ctx, time.Now().Add(-72*time.Hour)); err != nil || n != 1 {
		t.Fatalf("pruned %d, %v; want only entry 1", n, err)
	}
	c, _, _, err := s.After(ctx, 1, []string{ScopeKey(site7)}, 10)
	if err != nil || len(c) != 3 {
		t.Errorf("cursor 1: %v %v, want entries 2, 3 and 4", c, err)
	}
}

// A row whose newer entry lies beyond the page is left for that entry:
// read now, it may already refer to rows journaled after the cut.
func TestAfterDeliversARowAtItsNewestEntry(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	s.Append(ctx, []Entry{
		{Table: "child", Key: "c", Op: Update, Scopes: site7, Version: "h:1"},
		{Table: "filler", Key: "1", Op: Insert, Scopes: site7, Version: "h:2"},
		{Table: "parent", Key: "p", Op: Insert, Scopes: site7, Version: "h:3"},
		{Table: "child", Key: "c", Op: Update, Scopes: site7, Version: "h:4"},
	}, Position{})
	keys := []string{ScopeKey(site7)}
	c, next, more, err := s.After(ctx, 0, keys, 2)
	if err != nil || !more || next != 2 || len(c) != 1 || c[0].Key != "1" {
		t.Fatalf("first page: %+v next %d more %v err %v; want filler alone", c, next, more, err)
	}
	c, next, more, err = s.After(ctx, next, keys, 2)
	if err != nil || more || len(c) != 2 || c[0].Key != "p" || c[1].Key != "c" {
		t.Fatalf("second page: %+v next %d more %v err %v; want parent then child", c, next, more, err)
	}
}

// A large prune runs while the feed appends: no append fails, and the
// prune finishes.
func TestPruneWhileAppending(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	old := time.Now().Add(-100 * time.Hour)
	batch := make([]Entry, 0, 1000)
	for i := 0; i < 30; i++ {
		batch = batch[:0]
		for j := 0; j < 1000; j++ {
			batch = append(batch, Entry{Table: "t", Key: fmt.Sprint(i*1000 + j), Op: Update, Scopes: site7, Version: "h", At: old})
		}
		if _, err := s.Append(ctx, batch, Position{}); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan struct{})
	errs := make(chan error, 1)
	go func() {
		defer close(errs)
		for {
			select {
			case <-done:
				return
			default:
			}
			if _, err := s.Append(ctx, nil, Position{Connector: "pg", Pos: "0/1"}); err != nil {
				errs <- err
				return
			}
		}
	}()
	n, err := s.Prune(ctx, time.Now().Add(-time.Hour))
	close(done)
	if err := <-errs; err != nil {
		t.Errorf("append during prune: %v", err)
	}
	if err != nil || n != 29999 {
		t.Errorf("pruned %d, %v; want every entry but the newest", n, err)
	}
}

func TestScopeKeysFor(t *testing.T) {
	cfg := &config.Config{Tables: map[string]config.Table{
		"employees":        {Scopes: map[string]bool{"tenant_id": true, "site_id": true}},
		"training_records": {ScopeFk: map[string]string{"employee_id": "employees"}},
		"shift_types":      {Scopes: map[string]bool{"tenant_id": true}},
		"global":           {Scopes: map[string]bool{"region": true}},
	}}
	set, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	got := ScopeKeysFor(cfg, set)
	want := []string{ScopeKey(site7), ScopeKey(tenant)}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("keys = %q, want %q", got, want)
	}
	tenantOnly, _ := scope.Parse([]string{"tenant_id:42"})
	if got := ScopeKeysFor(cfg, tenantOnly); len(got) != 1 || got[0] != ScopeKey(tenant) {
		t.Errorf("tenant-only token keys = %q", got)
	}
}

func TestEpochIsStableAndRotates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	ctx := context.Background()
	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	e1, err := s.Epoch(ctx)
	if err != nil || len(e1) != 8 {
		t.Fatalf("epoch = %q %v", e1, err)
	}
	s.Close()
	s, _ = OpenSQLite(path)
	defer s.Close()
	if e2, _ := s.Epoch(ctx); e2 != e1 {
		t.Errorf("epoch changed across reopen: %s then %s", e1, e2)
	}
	s.Append(ctx, []Entry{e("employees", "1", Insert, site7, "h:a")}, Position{Connector: "pg", Pos: "0/1"})
	e3, err := s.RotateEpoch(ctx)
	if err != nil || e3 == e1 || len(e3) != 8 {
		t.Fatalf("rotate = %q %v", e3, err)
	}
	if got, _ := s.Epoch(ctx); got != e3 {
		t.Errorf("epoch after rotate = %s, want %s", got, e3)
	}
	if h, _ := s.Head(ctx); h != 1 {
		t.Errorf("rotation must keep entries; head = %d", h)
	}
	other, _ := OpenSQLite(filepath.Join(t.TempDir(), "other.db"))
	defer other.Close()
	if e4, _ := other.Epoch(ctx); e4 == e3 {
		t.Error("two journals should not share an epoch")
	}
}

func render(cs []Change) string {
	parts := make([]string, len(cs))
	for i, c := range cs {
		parts[i] = c.Table + "/" + c.Key + " " + string(c.Op) + " " + c.Version + " @" + itoa(c.Seq)
	}
	return strings.Join(parts, "|")
}

func itoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func TestDeletedKeysOutliveEntries(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	deleted := func(key string) bool {
		t.Helper()
		ok, err := s.WasDeleted(ctx, "work_orders", key)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	s.Append(ctx, []Entry{e("work_orders", "a", Insert, site7, "h:a"), e("work_orders", "b", Insert, site7, "h:b")}, Position{})
	// A real delete; and a scope move, journaled as a delete under the old
	// scope then an upsert under the new one.
	s.Append(ctx, []Entry{e("work_orders", "a", Delete, site7, ""), e("work_orders", "b", Delete, site7, ""), e("work_orders", "b", Update, site8, "h:b2")}, Position{})
	if !deleted("a") || deleted("b") || deleted("never") {
		t.Fatalf("deleted a=%v b=%v never=%v", deleted("a"), deleted("b"), deleted("never"))
	}

	// Pruning every entry keeps the key.
	s.Append(ctx, []Entry{e("other", "x", Insert, site7, "h:x")}, Position{})
	if n, err := s.Prune(ctx, time.Now().Add(time.Hour)); err != nil || n == 0 {
		t.Fatalf("prune: %d %v", n, err)
	}
	if !deleted("a") {
		t.Error("the deleted key was forgotten with its entries")
	}

	// Restoring the row forgets it; deleting it again remembers it.
	s.Append(ctx, []Entry{e("work_orders", "a", Insert, site7, "h:a")}, Position{})
	if deleted("a") {
		t.Error("a restored row still reads as deleted")
	}
	s.Append(ctx, []Entry{e("work_orders", "a", Delete, site7, "")}, Position{})
	if !deleted("a") {
		t.Error("a second delete was not remembered")
	}

	// The deleted-key retention ends it.
	if n, err := s.PruneDeletedKeys(ctx, time.Now().Add(time.Hour)); err != nil || n != 1 {
		t.Fatalf("prune deleted keys: %d %v", n, err)
	}
	if deleted("a") {
		t.Error("deleted key survived its retention")
	}
}
