package sqlserver

// The feed's logic without a server (design 11.1, unit layer): a fake
// Change Tracking source and the in-memory since_changes of changestest
// behind the real feed core. Poll ordering, the overlap, splitting,
// retention expiry, restore detection and position encoding.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/changestest"
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/config"
)

func quietLog() *slog.Logger {
	if os.Getenv("SINCE_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// fakeCT is an in-memory Change Tracking: a version counter, the net
// change row of each key, the live rows, and the minimum valid version of
// each table. It has no MVCC: a snapshot sees the state as it is.
type fakeCT struct {
	mu      sync.Mutex
	version int64
	at      time.Time
	off     bool
	// ct holds each key's net change, live each key's row.
	ct   map[string]map[string]ctRow
	live map[string]map[string]map[string]any
	// minValid is each table's minimum valid version; untracked tables
	// answer NULL.
	minValid  map[string]int64
	untracked map[string]bool
	// hidden keys are committed but not yet visible to a snapshot (the
	// late-visible commit of design 4.2).
	hidden map[string]bool
	// afterCurrent runs right after current() answered: a commit between
	// @to and the snapshot.
	afterCurrent  func()
	snapshots     int
	currents      int
	minValidReads int
}

func newFakeCT(tables ...string) *fakeCT {
	f := &fakeCT{version: 10, at: time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC),
		ct: map[string]map[string]ctRow{}, live: map[string]map[string]map[string]any{},
		minValid: map[string]int64{}, untracked: map[string]bool{}, hidden: map[string]bool{}}
	for _, t := range tables {
		f.ct[t], f.live[t] = map[string]ctRow{}, map[string]map[string]any{}
	}
	return f
}

// commit runs one transaction: every change in fn gets the next version.
func (f *fakeCT) commit(fn func(v int64)) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.version++
	fn(f.version)
	return f.version
}

func (f *fakeCT) set(v int64, table, key string, values map[string]any) {
	op := "U"
	if _, ok := f.live[table][key]; !ok {
		op = "I"
	}
	if old, ok := f.ct[table][key]; ok && old.op == "I" {
		op = "I"
	}
	f.live[table][key] = values
	f.ct[table][key] = ctRow{version: v, op: op, key: key}
}

func (f *fakeCT) del(v int64, table, key string) {
	delete(f.live[table], key)
	f.ct[table][key] = ctRow{version: v, op: "D", key: key}
}

func (f *fakeCT) current(context.Context) (int64, time.Time, bool, error) {
	f.mu.Lock()
	f.currents++
	v, at, off := f.version, f.at, f.off
	hook := f.afterCurrent
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return v, at, !off, nil
}

func (f *fakeCT) snapshot(context.Context) (ctSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapshots++
	return fakeSnap{f}, nil
}

func (f *fakeCT) keys(table string) []string {
	var ks []string
	for k := range f.ct[table] {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

func (f *fakeCT) scan(_ context.Context, table string, after *string, limit int) ([]rebuild.Row, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ks []string
	for k := range f.live[table] {
		if !f.hidden[table+"/"+k] && (after == nil || k > *after) {
			ks = append(ks, k)
		}
	}
	slices.Sort(ks)
	var out []rebuild.Row
	for _, k := range ks {
		if len(out) == limit {
			break
		}
		out = append(out, rebuild.Row{Key: k, Values: f.live[table][k]})
	}
	return out, nil
}

func (f *fakeCT) exists(_ context.Context, table string, keys []string) (map[string]bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]bool{}
	for _, k := range keys {
		if _, ok := f.live[table][k]; ok {
			out[k] = true
		}
	}
	return out, nil
}

func (f *fakeCT) minValidAll(_ context.Context, tables []string) (map[string]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.minValidReads++
	out := map[string]int64{}
	for _, t := range tables {
		if !f.untracked[t] {
			out[t] = f.minValid[t]
		}
	}
	return out, nil
}

type fakeSnap struct{ f *fakeCT }

func (s fakeSnap) minValid(_ context.Context, table string) (int64, bool, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	if s.f.untracked[table] {
		return 0, false, nil
	}
	return s.f.minValid[table], true, nil
}

func (s fakeSnap) changes(_ context.Context, table string, from int64, after *string, limit int) ([]ctRow, error) {
	f := s.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.minValid[table] > from {
		return nil, fmt.Errorf("fake: CHANGETABLE of %s from %d below its minimum valid version %d", table, from, f.minValid[table])
	}
	var out []ctRow
	for _, k := range f.keys(table) {
		r := f.ct[table][k]
		if r.version <= from || f.hidden[table+"/"+k] || (after != nil && k <= *after) {
			continue
		}
		if len(out) == limit {
			break
		}
		if vals, ok := f.live[table][k]; ok {
			r.present, r.values = true, vals
		}
		out = append(out, r)
	}
	return out, nil
}

func (s fakeSnap) commit() error { return nil }
func (s fakeSnap) rollback()     {}

// fakeStore is a changes.Store over changestest's since_changes: the lease
// is always granted, and the feed position is kept as the SQL Server store
// keeps it, {"version", "from", "minValid"}.
type fakeStore struct {
	changes.Store
	db *changestest.DB
}

func (s *fakeStore) Acquire(_ context.Context, owner string, _ time.Duration) (changes.Lease, bool, error) {
	return changes.Lease{Owner: owner, Generation: 1}, true, nil
}
func (s *fakeStore) Renew(context.Context, string, time.Duration) (bool, error) { return true, nil }
func (s *fakeStore) Release(context.Context, string) error                      { return nil }
func (s *fakeStore) Begin(ctx context.Context, _ string) (changes.WriteTx, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return posTx{tx}, nil
}
func (s *fakeStore) BeginRead(ctx context.Context) (changes.ReadTx, error) {
	return s.db.BeginRead(ctx)
}
func (s *fakeStore) Position(context.Context) (int64, error) {
	s.db.Mu.Lock()
	defer s.db.Mu.Unlock()
	return s.db.Counter, nil
}
func (s *fakeStore) AppliedThrough(context.Context) (int64, error) {
	s.db.Mu.Lock()
	defer s.db.Mu.Unlock()
	return s.db.Applied, nil
}

// posTx records the feed position in the SQL Server store's shape.
type posTx struct{ changes.WriteTx }

func (t posTx) SetFeedPosition(ctx context.Context, p string) error {
	data, err := feedPositionDoc(p)
	if err != nil {
		return err
	}
	return t.Set(ctx, changes.DocFeedPosition, data)
}

// The test schema: sites carry their own scope, rooms reach scope through
// sites (scopeFk), notes are unscoped.
func feedTestConfig() (*config.Config, map[string]config.TableInfo) {
	cfg := &config.Config{
		Tables: map[string]config.Table{
			"sites": {Scopes: map[string]bool{"site_id": true}},
			"rooms": {ScopeFk: map[string]string{"site_id": "sites"}},
			"notes": {Unscoped: true},
		},
		Changes: config.Changes{BatchRows: 100, LeaseSeconds: 30, LeaseRenewSeconds: 10, TransactionSeconds: 60},
	}
	cat := map[string]config.TableInfo{
		"sites": {PrimaryKey: []string{"id"}},
		"rooms": {PrimaryKey: []string{"id"}},
		"notes": {PrimaryKey: []string{"id"}},
	}
	return cfg, cat
}

// testFeed is a feed on src over a fresh in-memory since_changes, holding
// the lease, positioned at src's current version as a first start leaves
// it.
func testFeed(t *testing.T, src *fakeCT) (*Feed, *changestest.DB) {
	t.Helper()
	cfg, cat := feedTestConfig()
	f := newFeed(src, cfg, cat, quietLog())
	db := changestest.New()
	f.WriteChanges(&fakeStore{db: db}, "w")
	if err := f.side.Hold(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.pos = ctPosition{src.version, src.version}
	f.recorded = f.pos
	f.keptAt = time.Now()
	for _, tb := range f.order {
		f.minSeen[tb] = src.minValid[tb]
	}
	return f, db
}

// recorded is the recorded position's version:from, without the tables'
// minimum valid versions (recordedMinValid has them).
func recorded(t *testing.T, db *changestest.DB) string {
	t.Helper()
	return head(recordedText(t, db))
}

func recordedText(t *testing.T, db *changestest.DB) string {
	t.Helper()
	data, ok := db.Doc(changes.DocFeedPosition)
	if !ok {
		return ""
	}
	pos, err := recordedPosition(data)
	if err != nil {
		t.Fatal(err)
	}
	return pos
}

// head is a position text without the tables' minimum valid versions.
func head(pos string) string {
	h, _, _ := strings.Cut(pos, "|")
	return h
}

func mustPoll(t *testing.T, f *Feed) {
	t.Helper()
	if err := f.poll(context.Background()); err != nil {
		t.Fatalf("poll: %v", err)
	}
}

func site(id int) map[string]any {
	return map[string]any{"id": int64(id), "site_id": int64(id), "name": "s"}
}

// The position text and its JSON form (design 2.2).
func TestRecordedPosition(t *testing.T) {
	pos, err := recordedPosition(json.RawMessage(`{"version": 1234, "from": 1200}`))
	if err != nil || pos != "1234:1200" {
		t.Fatalf("recordedPosition = %q %v", pos, err)
	}
	if p, err := parsePosition(pos); err != nil || p != (ctPosition{1234, 1200}) || p.String() != pos {
		t.Fatalf("parsePosition = %+v %v", p, err)
	}
	for _, bad := range []string{`{"version": 5}`, `{"lsn": "0/1"}`, `{"version": 5, "from": 6}`, `{"version": -1, "from": -1}`, `[]`} {
		if _, err := recordedPosition(json.RawMessage(bad)); err == nil {
			t.Errorf("recordedPosition(%s) was accepted", bad)
		}
	}
}

// The position records each table's minimum valid version (design 4.8);
// a position of the first format, without them, still reads.
func TestRecordedPositionWithMinimumValidVersions(t *testing.T) {
	pos, err := recordedPosition(json.RawMessage(`{"version": 12, "from": 10, "minValid": {"a|b": 3, "notes": 10}}`))
	if err != nil || pos != `12:10|{"a|b":3,"notes":10}` {
		t.Fatalf("recordedPosition = %q %v", pos, err)
	}
	v, from, mv, err := parseFeedPositionText(pos)
	if err != nil || v != 12 || from != 10 || len(mv) != 2 || mv["a|b"] != 3 || mv["notes"] != 10 {
		t.Fatalf("parseFeedPositionText = %d %d %v %v", v, from, mv, err)
	}
	if p, err := parsePosition(pos); err != nil || p != (ctPosition{12, 10}) {
		t.Fatalf("parsePosition = %+v %v", p, err)
	}
	doc, err := feedPositionDoc(pos)
	if err != nil || string(doc) != `{"from":10,"minValid":{"a|b":3,"notes":10},"version":12}` {
		t.Fatalf("feedPositionDoc = %s %v", doc, err)
	}
	if doc, _ := feedPositionDoc("12:10"); string(doc) != `{"from":10,"version":12}` {
		t.Fatalf("first-format doc = %s", doc)
	}
	if _, _, _, err := parseFeedPositionText("12:10|{not json"); err == nil {
		t.Fatal("a malformed position was accepted")
	}
}

// A TRUNCATE while Since is stopped on a quiet database leaves the current
// version where the recorded position is and sets the table's minimum
// valid version onto it. The start compares it with the version recorded
// with the position and rebuilds that table; a position of the first
// format, without it, takes a minimum valid version equal to the resume
// point as lost.
func TestStartSeesATruncateWhileStopped(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	src.live["notes"]["n"] = map[string]any{"id": "n"}
	src.live["sites"]["1"] = site(1)
	cfg, cat := feedTestConfig()
	db := changestest.New()
	run := func(until func() bool) *bytes.Buffer {
		t.Helper()
		var logged bytes.Buffer
		var mu sync.Mutex
		f := newFeed(src, cfg, cat, slog.New(slog.NewTextHandler(lockedWriter{&mu, &logged}, nil)))
		f.WriteChanges(&fakeStore{db: db}, "w")
		f.PollInterval = time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- f.Run(ctx) }()
		waitFor(t, until)
		time.Sleep(20 * time.Millisecond)
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		return &logged
	}
	run(func() bool { _, ok := db.Live("notes", "n"); return ok })
	if !strings.Contains(recordedText(t, db), `"notes":`) {
		t.Fatalf("the recorded position %q has no minimum valid versions", recordedText(t, db))
	}
	truncate := func() {
		src.mu.Lock()
		delete(src.live["notes"], "n")
		clear(src.ct["notes"])
		src.minValid["notes"] = src.version
		src.mu.Unlock()
	}
	truncate()
	site1, _ := db.Live("sites", "1")
	run(func() bool { _, ok := db.Live("notes", "n"); return !ok })
	if again, _ := db.Live("sites", "1"); again.Position != site1.Position {
		t.Fatal("a table that lost nothing was rebuilt")
	}

	// A first-format position: the same TRUNCATE is taken as lost.
	src.mu.Lock()
	src.live["notes"]["m"] = map[string]any{"id": "m"}
	src.mu.Unlock()
	src.commit(func(v int64) { src.set(v, "notes", "m", map[string]any{"id": "m"}) })
	run(func() bool {
		_, ok := db.Live("notes", "m")
		return ok && recorded(t, db) == FeedPosition(src.version, src.version)
	})
	data, _ := json.Marshal(map[string]int64{"version": src.version, "from": src.version})
	db.Mu.Lock()
	db.Docs[changes.DocFeedPosition] = data
	db.Mu.Unlock()
	truncate()
	src.mu.Lock()
	delete(src.live["notes"], "m")
	src.mu.Unlock()
	run(func() bool { _, ok := db.Live("notes", "m"); return !ok })
}

// lockedWriter serializes writes to a buffer a running feed logs to.
type lockedWriter struct {
	mu *sync.Mutex
	b  *bytes.Buffer
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

// An idle poll, with the current version unmoved, still sees a table's
// minimum valid version move onto the poll's start: a TRUNCATE on a quiet
// database is rebuilt at the next poll, not at the next tracked commit.
func TestIdlePollSeesATruncate(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	src.commit(func(v int64) { src.set(v, "notes", "a", map[string]any{"id": "a"}) })
	mustPoll(t, f)
	mustPoll(t, f)
	mustPoll(t, f)
	if _, ok := db.Live("notes", "a"); !ok || f.pos.from != f.pos.version {
		t.Fatalf("not quiet: %v", f.pos)
	}
	snaps := src.snapshots
	src.mu.Lock()
	delete(src.live["notes"], "a")
	clear(src.ct["notes"])
	src.minValid["notes"] = src.version
	src.mu.Unlock()
	mustPoll(t, f)
	if _, ok := db.Live("notes", "a"); ok {
		t.Fatal("a row truncated on a quiet database survived the next poll")
	}
	if !strings.Contains(recordedText(t, db), fmt.Sprintf(`"notes":%d`, src.version)) {
		t.Errorf("the recorded position %q does not hold the new minimum valid version", recordedText(t, db))
	}
	snaps = src.snapshots
	mustPoll(t, f)
	if src.snapshots != snaps {
		t.Error("an idle poll after the rebuild read again")
	}
}

// Rows become changes in version order, then table and key; a row that is
// there is an upsert whatever its letter says, one that is not a delete,
// and a key read twice counts once (design 4.2 and 4.3).
func TestPollChanges(t *testing.T) {
	vals := map[string]any{"id": int64(1)}
	got := pollChanges([]ctRow{
		{table: "sites", key: "9", version: 7, op: "U", present: true, values: vals},
		{table: "rooms", key: "2", version: 5, op: "D"},
		{table: "rooms", key: "1", version: 5, op: "D", present: true, values: vals},
		{table: "notes", key: "3", version: 5, op: "I", present: true, values: vals},
		{table: "sites", key: "4", version: 6, op: "I"},
		{table: "rooms", key: "2", version: 8, op: "I", present: true, values: vals},
	})
	want := []string{"notes 3 insert", "rooms 1 update", "sites 4 delete", "sites 9 update", "rooms 2 insert"}
	var have []string
	for _, c := range got {
		have = append(have, fmt.Sprintf("%s %s %s", c.Table, c.Key+c.OldKey, c.Op))
	}
	if !slices.Equal(have, want) {
		t.Fatalf("changes\n got %v\nwant %v", have, want)
	}
}

// A poll applies the rows as they stand, with changed_at at the time @to
// was read, and records its end and start in the same transaction.
func TestPollAppliesAndRecords(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	v := src.commit(func(v int64) {
		src.set(v, "sites", "1", site(1))
		src.set(v, "rooms", "10", map[string]any{"id": int64(10), "site_id": int64(1)})
	})
	src.at = src.at.Add(time.Minute)
	mustPoll(t, f)
	e, ok := db.Live("rooms", "10")
	if !ok || e.Scope != "site_id:1" || !e.ChangedAt.Equal(src.at) {
		t.Fatalf("room entry %+v %v", e, ok)
	}
	if got := recorded(t, db); got != FeedPosition(v, 10) {
		t.Fatalf("recorded %q, want %q", got, FeedPosition(v, 10))
	}
	if f.CaughtUp() {
		t.Error("caught up after a poll that found new rows")
	}
	if at, applied := f.LastApplied(); !at.Equal(src.at) || applied.IsZero() {
		t.Errorf("last applied %v %v", at, applied)
	}
}

// An idle poll reads one version and opens no snapshot; a version that
// moved with no synced change is recorded at most once per status
// interval (design 4.6).
func TestPollIdleAndUnsyncedProgress(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	f.StatusInterval = time.Hour
	mustPoll(t, f)
	if src.snapshots != 0 || db.Commits != 0 || src.minValidReads != 1 {
		t.Fatalf("an idle poll opened %d snapshots, committed %d and read the minimum valid versions %d times, want 0, 0, 1",
			src.snapshots, db.Commits, src.minValidReads)
	}
	if !f.CaughtUp() {
		t.Error("not caught up after an idle poll")
	}
	src.commit(func(int64) {}) // a write to an unsynced table
	mustPoll(t, f)
	if src.snapshots != 1 || recorded(t, db) != "" {
		t.Fatalf("snapshots %d, recorded %q", src.snapshots, recorded(t, db))
	}
	f.StatusInterval = 0
	v := src.commit(func(int64) {})
	mustPoll(t, f)
	if got := recorded(t, db); got != FeedPosition(v, v-1) {
		t.Fatalf("recorded %q after the status interval", got)
	}
	if db.Counter != 0 {
		t.Fatalf("positions handed out: %d", db.Counter)
	}
}

// The overlap (design 4.2): each poll reads from the previous poll's
// start, so a commit at or below @to that the snapshot did not see yet is
// read by the next poll, and rows read twice write nothing the second
// time.
func TestPollOverlap(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	var late int64
	src.commit(func(v int64) { src.set(v, "sites", "1", site(1)) })
	late = src.commit(func(v int64) { src.set(v, "sites", "2", site(2)) })
	src.hidden["sites/2"] = true
	mustPoll(t, f)
	if _, ok := db.Live("sites", "2"); ok {
		t.Fatal("a hidden commit was applied")
	}
	counter := db.Counter
	delete(src.hidden, "sites/2")
	// The version did not move; the poll reads the overlap all the same.
	mustPoll(t, f)
	e, ok := db.Live("sites", "2")
	if !ok {
		t.Fatalf("the late-visible commit at version %d was skipped", late)
	}
	if db.Counter != counter+1 || e.Position != db.Counter {
		t.Fatalf("the overlap rewrote rows: counter %d -> %d", counter, db.Counter)
	}
	if one, _ := db.Live("sites", "1"); one.Position != 1 {
		t.Fatalf("site 1 moved to %d when read again", one.Position)
	}
	// Once the overlap is read, a poll with nothing new opens no snapshot.
	snaps := src.snapshots
	mustPoll(t, f)
	if db.Counter != counter+1 || src.snapshots != snaps {
		t.Fatalf("counter %d, %d snapshots after a poll with nothing new", db.Counter, src.snapshots-snaps)
	}
}

// A row changed twice between polls is one entry in its newer state; a row
// deleted and inserted again within one poll is an upsert; a row inserted
// and deleted between polls leaves nothing (design 11.1, feed layer).
func TestPollNetChanges(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	src.commit(func(v int64) { src.set(v, "sites", "1", site(1)) })
	mustPoll(t, f)
	src.commit(func(v int64) { src.set(v, "notes", "n", map[string]any{"id": "n", "text": "a"}) })
	src.commit(func(v int64) { src.set(v, "notes", "n", map[string]any{"id": "n", "text": "b"}) })
	src.commit(func(v int64) { src.del(v, "sites", "1") })
	src.commit(func(v int64) {
		src.set(v, "sites", "1", map[string]any{"id": int64(1), "site_id": int64(2), "name": "s"})
	})
	src.commit(func(v int64) { src.set(v, "notes", "gone", map[string]any{"id": "gone"}) })
	src.commit(func(v int64) { src.del(v, "notes", "gone") })
	mustPoll(t, f)
	if e, ok := db.Live("sites", "1"); !ok || e.Scope != "site_id:2" {
		t.Fatalf("site 1 after delete and insert: %+v %v", e, ok)
	}
	n, ok := db.Live("notes", "n")
	if !ok {
		t.Fatal("note n missing")
	}
	want := versionOf(map[string]any{"id": "n", "text": "b"})
	if n.Version == nil || *n.Version != want {
		t.Fatalf("note n has version %v, want the newer state's", n.Version)
	}
	for _, e := range db.All() {
		if e.SourceTable == "notes" && e.DocID == "gone" {
			t.Fatalf("a row inserted and deleted between polls has an entry: %+v", e)
		}
	}
}

func versionOf(row map[string]any) string {
	src := newFakeCT("notes")
	f, db := testFeedOn(src)
	src.commit(func(v int64) { src.set(v, "notes", "x", row) })
	f.poll(context.Background())
	e, _ := db.Live("notes", "x")
	if e.Version == nil {
		return ""
	}
	return *e.Version
}

func testFeedOn(src *fakeCT) (*Feed, *changestest.DB) {
	cfg, cat := feedTestConfig()
	f := newFeed(src, cfg, cat, quietLog())
	db := changestest.New()
	f.WriteChanges(&fakeStore{db: db}, "w")
	f.side.Hold(context.Background())
	f.pos = ctPosition{src.version, src.version}
	return f, db
}

// A row changed after @to is left to the next poll and counted (design 4.4
// and 12.1).
func TestPollPostponesRowsAfterTo(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	src.commit(func(v int64) { src.set(v, "sites", "1", site(1)) })
	to := src.version
	src.commit(func(v int64) { src.set(v, "sites", "2", site(2)) })
	got, err := f.read(context.Background(), f.pos.from, to)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.postponed) != 1 || len(got.rows) != 1 || got.rows[0].key != "1" {
		t.Fatalf("read %d rows, %d postponed", len(got.rows), len(got.postponed))
	}
	src.afterCurrent = func() {
		src.afterCurrent = nil
		src.commit(func(v int64) { src.set(v, "sites", "3", site(3)) })
	}
	mustPoll(t, f)
	if _, ok := db.Live("sites", "3"); ok {
		t.Fatal("a row changed after @to was applied by the poll")
	}
	if _, ok := db.Live("sites", "2"); !ok {
		t.Fatal("site 2 missing")
	}
	mustPoll(t, f)
	if _, ok := db.Live("sites", "3"); !ok {
		t.Fatal("the postponed row was not applied by the next poll")
	}
}

// A poll still reading after PollSnapshot reads each remaining page in a
// fresh snapshot, keeping @to as its end (design 4.4).
func TestPollSplits(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	f.cfg.Changes.BatchRows = 2
	now := time.Unix(0, 0)
	f.now = func() time.Time { return now }
	f.beforePage = func() { now = now.Add(time.Second) }
	f.PollSnapshot = 2 * time.Second
	to := src.commit(func(v int64) {
		for i := 1; i <= 7; i++ {
			src.set(v, "sites", fmt.Sprint(i), site(i))
		}
	})
	mustPoll(t, f)
	if n := len(db.All()); n != 7 {
		t.Fatalf("%d entries after a split poll, want 7", n)
	}
	if src.snapshots < 3 {
		t.Fatalf("%d snapshots: the poll did not split", src.snapshots)
	}
	if got := recorded(t, db); got != FeedPosition(to, 10) {
		t.Fatalf("recorded %q", got)
	}
	if !f.splitWarned {
		t.Error("no poll-split event")
	}
	src.commit(func(int64) {})
	now = time.Unix(0, 0)
	f.beforePage = nil
	mustPoll(t, f)
	if f.splitWarned {
		t.Error("the split episode did not end with a poll that fit its snapshot")
	}
}

// A TRUNCATE on a quiet database: the server sets the table's minimum
// valid version to the current version, which does not move and equals
// the poll's start, and records no row deletes. The move alone tells the
// feed the table lost history; it is rebuilt and the truncated row goes.
func TestPollTruncateOnAQuietDatabase(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	src.commit(func(v int64) { src.set(v, "sites", "1", site(1)) })
	mustPoll(t, f)
	src.commit(func(v int64) { src.set(v, "notes", "a", map[string]any{"id": "a"}) })
	mustPoll(t, f)
	mustPoll(t, f)
	if f.pos.from != src.version || f.pos.version != src.version {
		t.Fatalf("position %v, want both at %d", f.pos, src.version)
	}
	var logged bytes.Buffer
	f.log = slog.New(slog.NewTextHandler(&logged, nil))
	marks := func() int { return strings.Count(logged.String(), "history was lost") }
	src.mu.Lock()
	delete(src.live["sites"], "1")
	clear(src.ct["sites"])
	src.minValid["sites"] = src.version
	src.mu.Unlock()
	src.commit(func(v int64) { src.set(v, "notes", "b", map[string]any{"id": "b"}) })
	mustPoll(t, f)
	if _, ok := db.Live("sites", "1"); ok {
		t.Fatal("a truncated row survived")
	}
	if _, ok := db.Live("notes", "b"); !ok {
		t.Fatal("the poll's own row is missing")
	}
	// The move is seen once: the next polls do not rebuild again.
	if marks() != 1 {
		t.Fatalf("%d rebuild marks for one TRUNCATE:\n%s", marks(), logged.String())
	}
	// Since repaired it by itself: warnings that name the table and what
	// was rewritten and removed, and no error.
	for _, line := range strings.Split(logged.String(), "\n") {
		if strings.Contains(line, "level=ERROR") {
			t.Errorf("a repaired TRUNCATE is logged as an error: %s", line)
		}
	}
	if !strings.Contains(logged.String(), "level=WARN msg=\"Change Tracking history was lost for table(s) rooms, sites") ||
		!strings.Contains(logged.String(), "truncates or reloads a synced table") {
		t.Errorf("no warning naming the table and what to check:\n%s", logged.String())
	}
	if !strings.Contains(logged.String(), "level=WARN msg=\"since_changes rebuild finished\"") || !strings.Contains(logged.String(), "written=") || !strings.Contains(logged.String(), "deleted=") {
		t.Errorf("no warning with the rows rewritten and removed:\n%s", logged.String())
	}
	src.commit(func(v int64) { src.set(v, "notes", "c", map[string]any{"id": "c"}) })
	mustPoll(t, f)
	mustPoll(t, f)
	if _, ok := db.Doc(changes.DocRebuild); ok {
		t.Fatal("a rebuild mark is left")
	}
	if marks() != 1 {
		t.Fatalf("the same TRUNCATE was marked for a rebuild %d times", marks())
	}
	if _, ok := db.Live("notes", "c"); !ok {
		t.Fatal("a row after the rebuild is missing")
	}
}

// Retention expiry for one table (design 4.8): the other tables' rows are
// applied, the lost table and its scopeFk children are rebuilt, and the
// polls go on reading the rebuilt table from its minimum valid version.
func TestPollRetentionExpiry(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	src.commit(func(v int64) {
		src.set(v, "sites", "1", site(1))
		src.set(v, "rooms", "10", map[string]any{"id": int64(10), "site_id": int64(1)})
	})
	mustPoll(t, f)
	// History of sites is lost (a TRUNCATE and reload): the rebuild must
	// find site 2 and drop site 1.
	src.commit(func(v int64) {
		delete(src.live["sites"], "1")
		delete(src.ct["sites"], "1")
		src.live["sites"]["2"] = site(2)
		src.ct["sites"]["2"] = ctRow{version: v, op: "I", key: "2"}
		src.minValid["sites"] = v
	})
	src.commit(func(v int64) { src.set(v, "notes", "n", map[string]any{"id": "n"}) })
	mustPoll(t, f)
	if _, ok := db.Live("notes", "n"); !ok {
		t.Fatal("the other tables' rows were not applied")
	}
	if _, ok := db.Live("sites", "1"); ok {
		t.Fatal("site 1 survived the rebuild")
	}
	if _, ok := db.Live("sites", "2"); !ok {
		t.Fatal("site 2 missing after the rebuild")
	}
	if e, ok := db.Live("rooms", "10"); !ok || e.Scope != changes.ScopeNone {
		t.Fatalf("room 10 kept the scope of a parent that is gone: %+v %v", e, ok)
	}
	if _, ok := db.Doc(changes.DocRebuild); ok {
		t.Fatal("the rebuild mark is still there")
	}
	if _, ok := f.floors["sites"]; !ok {
		t.Fatal("no floor for the rebuilt table")
	}
	// The next polls read sites from its minimum valid version.
	src.commit(func(v int64) { src.set(v, "sites", "3", site(3)) })
	mustPoll(t, f)
	mustPoll(t, f)
	src.commit(func(int64) {})
	mustPoll(t, f)
	if _, ok := db.Live("sites", "3"); !ok {
		t.Fatal("site 3 missing after the rebuild")
	}
	if len(f.floors) != 0 {
		t.Fatalf("floors %v once the polls passed them", f.floors)
	}
}

// The lost tables with their scopeFk children.
func TestWithChildren(t *testing.T) {
	cfg, cat := feedTestConfig()
	cfg.Tables["beds"] = config.Table{ScopeFk: map[string]string{"room_id": "rooms"}}
	cat["beds"] = config.TableInfo{PrimaryKey: []string{"id"}}
	f := newFeed(nil, cfg, cat, quietLog())
	if got := f.withChildren([]string{"sites"}); !slices.Equal(got, []string{"beds", "rooms", "sites"}) {
		t.Fatalf("withChildren = %v", got)
	}
	if got := f.withChildren([]string{"notes"}); !slices.Equal(got, []string{"notes"}) {
		t.Fatalf("withChildren = %v", got)
	}
}

// A version that goes backwards is a restore (design 4.8), in a poll and
// at a start.
func TestRestoreDetection(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, _ := testFeed(t, src)
	src.commit(func(v int64) { src.set(v, "sites", "1", site(1)) })
	mustPoll(t, f)
	src.version -= 2
	if err := f.poll(context.Background()); !errors.Is(err, changes.ErrRestored) {
		t.Fatalf("poll after the version went back: %v", err)
	}
	if _, _, err := f.streamStart(context.Background(), f.recorded.String(), true); !errors.Is(err, changes.ErrRestored) {
		t.Fatalf("start after the version went back: %v", err)
	}
	// A new process (no version read yet) finds the recorded position
	// ahead of the database: lost, with a new generation.
	f.lastTo = 0
	pos, lost, err := f.streamStart(context.Background(), FeedPosition(src.version+5, src.version+1), true)
	if err != nil || !lost || !f.restoreNow || head(pos) != FeedPosition(src.version, src.version) {
		t.Fatalf("streamStart = %q %v %v (restore %v)", pos, lost, err, f.restoreNow)
	}
	if !strings.HasPrefix(f.starter.LostReason(pos, "x"), restoredReason) {
		t.Fatal("the lost reason does not name the restore")
	}
}

// The start decisions (design 4.1): nothing recorded starts at the current
// version; a position some tables lost is kept and those tables are
// rebuilt; a position every table lost is the lost path; an untracked
// table ends the session.
func TestStreamStart(t *testing.T) {
	ctx := context.Background()
	src := newFakeCT("sites", "rooms", "notes")
	f, _ := testFeed(t, src)
	if pos, lost, err := f.streamStart(ctx, "", false); err != nil || lost || pos != `10:10|{"notes":0,"rooms":0,"sites":0}` {
		t.Fatalf("first start: %q %v %v", pos, lost, err)
	}
	src.version = 20
	if pos, lost, err := f.streamStart(ctx, "15:12", true); err != nil || lost || pos != "15:12" || len(f.startLost) != 0 {
		t.Fatalf("resume: %q %v %v %v", pos, lost, err, f.startLost)
	}
	src.minValid["sites"] = 13
	if pos, lost, err := f.streamStart(ctx, "15:12", true); err != nil || lost || pos != "15:12" || !slices.Equal(f.startLost, []string{"sites"}) {
		t.Fatalf("partial loss: %q %v %v %v", pos, lost, err, f.startLost)
	}
	src.minValid["rooms"], src.minValid["notes"] = 13, 14
	if pos, lost, err := f.streamStart(ctx, "15:12", true); err != nil || !lost || pos != `20:20|{"notes":14,"rooms":13,"sites":13}` {
		t.Fatalf("every table lost: %q %v %v", pos, lost, err)
	}
	src.untracked["notes"] = true
	if _, _, err := f.streamStart(ctx, "15:12", true); !errors.Is(err, errTableUntracked) {
		t.Fatalf("untracked table: %v", err)
	}
	src.off = true
	if _, _, err := f.streamStart(ctx, "15:12", true); err == nil || !strings.Contains(err.Error(), "Change Tracking is off") {
		t.Fatalf("Change Tracking off: %v", err)
	}
}

// A first start loads every table (the never-fed rebuild) and then polls;
// a later start with a lost table rebuilds that table only.
func TestRunLoadsAndPolls(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	src.live["sites"]["1"] = site(1)
	src.live["rooms"]["10"] = map[string]any{"id": int64(10), "site_id": int64(1)}
	cfg, cat := feedTestConfig()
	f := newFeed(src, cfg, cat, quietLog())
	db := changestest.New()
	f.WriteChanges(&fakeStore{db: db}, "w")
	f.PollInterval = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	waitFor(t, func() bool { _, ok := db.Live("rooms", "10"); return ok })
	src.commit(func(v int64) { src.set(v, "notes", "n", map[string]any{"id": "n"}) })
	waitFor(t, func() bool { _, ok := db.Live("notes", "n"); return ok })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if e, _ := db.Live("rooms", "10"); e.Scope != "site_id:1" {
		t.Fatalf("room scope %q", e.Scope)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

// Key text longer than since_changes holds stops the feed before the poll
// (design section 1).
func TestPollKeyTooLong(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	f, db := testFeed(t, src)
	long := strings.Repeat("k", 1001)
	src.commit(func(v int64) { src.set(v, "notes", long, map[string]any{"id": long}) })
	var kt *keyTooLong
	if err := f.poll(context.Background()); !errors.As(err, &kt) {
		t.Fatalf("poll: %v", err)
	}
	if db.Commits != 0 {
		t.Fatal("the poll applied something")
	}
	src.commit(func(v int64) {
		delete(src.ct["notes"], long)
		delete(src.live["notes"], long)
		src.set(v, "sites", "1", map[string]any{"id": int64(1), "site_id": strings.Repeat("s", 600)})
	})
	if err := f.poll(context.Background()); !errors.As(err, &kt) || !strings.Contains(err.Error(), "scope text") {
		t.Fatalf("poll with a long scope: %v", err)
	}
}

// A table without a primary key, or with a key type that has no key text,
// is refused before the feed polls (design section 1).
func TestTableMetaRefuses(t *testing.T) {
	cfg := &config.Config{Tables: map[string]config.Table{"t": {Unscoped: true}}}
	if _, err := newTableMeta("dbo", "t", cfg.Tables["t"], config.TableInfo{Columns: map[string]config.Column{"a": {Type: "int"}}}); err == nil || !strings.Contains(err.Error(), "no primary key") {
		t.Fatalf("no primary key: %v", err)
	}
	info := config.TableInfo{PrimaryKey: []string{"k"}, Columns: map[string]config.Column{"k": {Type: "datetime2(7)"}}}
	if _, err := newTableMeta("dbo", "t", cfg.Tables["t"], info); err == nil {
		t.Fatal("a datetime2 key was accepted")
	}
	f := NewFeed(nil, cfg, map[string]config.TableInfo{"t": {}}, quietLog())
	f.WriteChanges(&fakeStore{db: changestest.New()}, "w")
	var fatal *fatalError
	if err := f.Run(context.Background()); !errors.As(err, &fatal) {
		t.Fatalf("Run with a table without a primary key: %v", err)
	}
}

// The statements the poll and the rebuild send, for a composite key.
func TestFeedQueries(t *testing.T) {
	cfg := &config.Config{Tables: map[string]config.Table{"line]s": {Unscoped: true, Exclude: []string{"secret"}}}}
	info := config.TableInfo{PrimaryKey: []string{"order_id", "n"}, Columns: map[string]config.Column{
		"order_id": {Type: "uniqueidentifier"}, "n": {Type: "int"}, "qty": {Type: "decimal(9,2)"},
		"secret": {Type: "nvarchar(50)"}, "rv": {Type: "timestamp"}}}
	m, err := newTableMeta("app", "line]s", cfg.Tables["line]s"], info)
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT TOP (@n) ct.SYS_CHANGE_VERSION, ct.SYS_CHANGE_OPERATION, ct.[order_id], ct.[n], CASE WHEN t.[order_id] IS NULL THEN 0 ELSE 1 END, t.[n], t.[order_id], t.[qty]" +
		" FROM CHANGETABLE(CHANGES [app].[line]]s], @from) AS ct LEFT JOIN [app].[line]]s] AS t ON t.[order_id] = ct.[order_id] AND t.[n] = ct.[n]" +
		" WHERE ((ct.[order_id] > @a0) OR (ct.[order_id] = @a0 AND ct.[n] > @a1)) ORDER BY ct.[order_id], ct.[n]"
	if got := m.changesQuery(true); got != want {
		t.Fatalf("changes query\n got %s\nwant %s", got, want)
	}
	want = "SELECT TOP (@n) t.[order_id], t.[n], t.[n], t.[order_id], t.[qty] FROM [app].[line]]s] AS t ORDER BY t.[order_id], t.[n]"
	if got := m.scanQuery(false); got != want {
		t.Fatalf("scan query\n got %s\nwant %s", got, want)
	}
	want = "SELECT t.[order_id], t.[n] FROM [app].[line]]s] AS t JOIN (VALUES (@p0, @p1), (@p2, @p3)) AS v(c0, c1) ON t.[order_id] = v.c0 AND t.[n] = v.c1"
	if got := m.existsQuery(2); got != want {
		t.Fatalf("exists query\n got %s\nwant %s", got, want)
	}
	if _, err := m.afterArgs("not-a-uuid\x1f1"); err == nil {
		t.Fatal("a malformed resume key was accepted")
	}
}

// A start whose recorded position some tables lost rebuilds those tables
// and their scopeFk children only, then polls from the recorded position.
func TestRunRebuildsLostTablesAtStart(t *testing.T) {
	src := newFakeCT("sites", "rooms", "notes")
	src.live["sites"]["1"] = site(1)
	src.live["notes"]["n"] = map[string]any{"id": "n"}
	cfg, cat := feedTestConfig()
	db := changestest.New()
	run := func(until func() bool) {
		t.Helper()
		f := newFeed(src, cfg, cat, quietLog())
		f.WriteChanges(&fakeStore{db: db}, "w")
		f.PollInterval = time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- f.Run(ctx) }()
		waitFor(t, until)
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	run(func() bool { _, ok := db.Live("notes", "n"); return ok })
	// While the feed is down: site 2 arrives and the history of sites is
	// lost; note n disappears without a trace in Change Tracking, which a
	// partial rebuild of sites must not notice.
	src.mu.Lock()
	src.version += 5
	src.minValid["sites"] = src.version
	src.live["sites"]["2"] = site(2)
	delete(src.live["notes"], "n")
	src.mu.Unlock()
	run(func() bool { _, ok := db.Live("sites", "2"); return ok })
	if _, ok := db.Live("notes", "n"); !ok {
		t.Fatal("a table that lost nothing was rebuilt")
	}
	if _, ok := db.Doc(changes.DocRebuild); ok {
		t.Fatal("the rebuild mark is still there")
	}
}
