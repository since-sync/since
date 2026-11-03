package feedcore

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/changestest"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/observe"
)

// The start-of-session decisions (Starter.Start) against the in-memory
// since_changes, one case per branch: the cases the Postgres feed tests
// cover through a database, here without one.

// quietLog discards the log unless SINCE_TEST_LOG is set.
func quietLog() *slog.Logger {
	if os.Getenv("SINCE_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// fakeStore is a changes.Store over changestest's since_changes: the lease
// is always granted, and the counters read the committed state.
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
	return s.db.Begin(ctx)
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

// syncBuf is a log sink safe for the goroutines of a feed.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// lostPrefix is the start of the test connector's lost-position reason.
const lostPrefix = "stream ahead of recorded feed position, possibly a restore"

// startRun is one connector start over a fake since_changes. Positions
// are decimal numbers; the stream can start at pos, and a recorded
// position below it is lost.
type startRun struct {
	db  *changestest.DB
	cfg *config.Config
	obs *observe.Observer
	out *syncBuf
	st  *Starter
	pos int64
}

func newStartRun(t *testing.T, removed string, tables ...string) *startRun {
	t.Helper()
	cfg := &config.Config{Tables: map[string]config.Table{}, Changes: config.Changes{RemovedTables: removed}}
	for _, name := range tables {
		cfg.Tables[name] = config.Table{}
	}
	out := &syncBuf{}
	log := slog.New(slog.NewTextHandler(out, nil))
	db := changestest.New()
	side := NewSide(SideOptions{Store: &fakeStore{db: db}, Owner: "me", Lease: time.Minute, Renew: time.Hour, TxLimit: time.Hour, Log: log})
	r := &startRun{db: db, cfg: cfg, out: out, obs: observe.New(quietLog(), nil), pos: 100}
	r.st = &Starter{
		Side: side, Config: cfg, Log: log,
		Position: func(data json.RawMessage) (string, error) {
			var v struct {
				LSN string `json:"lsn"`
			}
			err := json.Unmarshal(data, &v)
			return v.LSN, err
		},
		LostPrefix: lostPrefix,
		LostReason: func(pos, recorded string) string {
			return lostPrefix + " (stream " + pos + ", recorded feed position " + recorded + ")"
		},
		EventAttrs: []any{"stream", "test"},
	}
	return r
}

// stream is the connector's StreamStart.
func (r *startRun) stream(_ context.Context, recorded string, found bool) (string, bool, error) {
	pos := strconv.FormatInt(r.pos, 10)
	if !found {
		return pos, false, nil
	}
	n, err := strconv.ParseInt(recorded, 10, 64)
	if err != nil {
		return "", false, err
	}
	return pos, n < r.pos, nil
}

func (r *startRun) start(t *testing.T, hashes map[string]string) (start, reason string) {
	t.Helper()
	start, reason, err := r.st.Start(context.Background(), r.obs, hashes, r.stream)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return start, reason
}

// fed records a feed position and the hashes, as an earlier session that
// applied something leaves them.
func (r *startRun) fed(t *testing.T, feed string, hashes map[string]string) {
	t.Helper()
	r.db.Feed = feed
	if hashes != nil {
		data, err := changes.EncodeConfigHash(hashes)
		if err != nil {
			t.Fatal(err)
		}
		r.db.Docs[changes.DocConfigHash] = data
	}
}

func (r *startRun) mark(t *testing.T) *Mark {
	t.Helper()
	data, ok := r.db.Doc(changes.DocRebuild)
	if !ok {
		return nil
	}
	m := &Mark{}
	if err := json.Unmarshal(data, m); err != nil {
		t.Fatal(err)
	}
	return m
}

func (r *startRun) setMark(t *testing.T, m Mark) {
	t.Helper()
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	r.db.Docs[changes.DocRebuild] = data
}

func (r *startRun) critical() float64 {
	return r.obs.Metrics().Value("since_critical_events_total", "kind", string(observe.RebuildNeeded))
}

func (r *startRun) storedHashes(t *testing.T) map[string]string {
	t.Helper()
	data, ok := r.db.Doc(changes.DocConfigHash)
	if !ok {
		return nil
	}
	h, err := changes.DecodeConfigHash(data)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

var hashesAB = map[string]string{"a": "ha", "b": "hb"}

// A first-ever start: no feed position. The stream's position is recorded
// with the never-fed mark in one transaction, the hashes are stored, and
// the event is a warning, not a critical one.
func TestStartNeverFed(t *testing.T) {
	r := newStartRun(t, config.RemovedTablesKeep, "a", "b")
	start, reason := r.start(t, hashesAB)
	if start != "100" || reason != changes.RebuildNeverFed {
		t.Fatalf("start %q reason %q", start, reason)
	}
	if r.db.Feed != "100" {
		t.Errorf("feed position %q, want the stream's", r.db.Feed)
	}
	if m := r.mark(t); m == nil || m.Reason != changes.RebuildNeverFed || m.From != "100" || m.Tables != nil {
		t.Errorf("mark %+v", m)
	}
	if h := r.storedHashes(t); len(h) != 2 || h["a"] != "ha" {
		t.Errorf("stored hashes %v", h)
	}
	if n := r.critical(); n != 0 {
		t.Errorf("%v critical events for a first start", n)
	}
	if !strings.Contains(r.out.String(), "event=rebuild-needed") || !strings.Contains(r.out.String(), "stream=test") {
		t.Errorf("the event was not logged with the connector's attributes:\n%s", r.out)
	}
}

// A recorded position the stream can resume from, the same configuration
// and no mark: resume there, nothing to rebuild, nothing written.
func TestStartResumes(t *testing.T) {
	r := newStartRun(t, config.RemovedTablesKeep, "a", "b")
	r.fed(t, "200", hashesAB)
	commits := r.db.Commits
	start, reason := r.start(t, hashesAB)
	if start != "200" || reason != "" {
		t.Fatalf("start %q reason %q", start, reason)
	}
	if r.mark(t) != nil || r.db.Commits != commits || r.db.Feed != "200" {
		t.Errorf("a plain resume wrote: mark %+v, commits %d -> %d, feed %q", r.mark(t), commits, r.db.Commits, r.db.Feed)
	}
}

// Recorded entries from before the hashes were kept: they are stored now,
// with nothing to compare against.
func TestStartStoresMissingHashes(t *testing.T) {
	r := newStartRun(t, config.RemovedTablesKeep, "a", "b")
	r.fed(t, "200", nil)
	if start, reason := r.start(t, hashesAB); start != "200" || reason != "" {
		t.Fatalf("start %q reason %q", start, reason)
	}
	if h := r.storedHashes(t); h["b"] != "hb" {
		t.Errorf("stored hashes %v", h)
	}
}

// The stream is ahead of the recorded position: changes may be missing.
// It resumes at the stream, marked for a rebuild with the connector's
// lost-position reason, and the event is a warning.
func TestStartLostPosition(t *testing.T) {
	r := newStartRun(t, config.RemovedTablesKeep, "a", "b")
	r.fed(t, "40", hashesAB)
	start, reason := r.start(t, hashesAB)
	if start != "100" || !strings.HasPrefix(reason, lostPrefix) || !strings.Contains(reason, "recorded feed position 40") {
		t.Fatalf("start %q reason %q", start, reason)
	}
	if r.db.Feed != "100" {
		t.Errorf("feed position %q", r.db.Feed)
	}
	if m := r.mark(t); m == nil || m.Reason != reason || m.From != "100" {
		t.Errorf("mark %+v", m)
	}
	if n := r.critical(); n != 0 {
		t.Errorf("%v critical events for a lost position", n)
	}
}

// A mark left by an earlier start is run again; a mark that is neither the
// first setup nor a lost position (an interrupted on-demand rebuild here)
// is a critical event, once per start however many sessions find it.
func TestStartPendingMark(t *testing.T) {
	r := newStartRun(t, config.RemovedTablesKeep, "a", "b")
	r.fed(t, "200", hashesAB)
	r.setMark(t, Mark{Reason: changes.RebuildOnDemand, From: "150"})
	for range 2 {
		if start, reason := r.start(t, hashesAB); start != "200" || reason != changes.RebuildOnDemand {
			t.Fatalf("start %q reason %q", start, reason)
		}
	}
	if n := r.critical(); n != 1 {
		t.Errorf("%v critical events, want 1", n)
	}
	if m := r.mark(t); m.From != "150" {
		t.Errorf("the mark was rewritten: %+v", m)
	}
}

// Tables whose hash changed, new tables and removed ones are marked for a
// rebuild of those tables, from the start position.
func TestStartConfigChanged(t *testing.T) {
	r := newStartRun(t, config.RemovedTablesKeep, "a", "b", "c")
	r.fed(t, "200", map[string]string{"a": "ha", "b": "old", "gone": "hg"})
	start, reason := r.start(t, map[string]string{"a": "ha", "b": "hb", "c": "hc"})
	if start != "200" || reason != changes.RebuildConfigChanged {
		t.Fatalf("start %q reason %q", start, reason)
	}
	if m := r.mark(t); m == nil || m.From != "200" || !slices.Equal(m.Tables, []string{"b", "c", "gone"}) {
		t.Errorf("mark %+v", m)
	}
	// The hashes are the rebuild's to store when it ends.
	if h := r.storedHashes(t); h["b"] != "old" {
		t.Errorf("stored hashes %v", h)
	}
}

// The hash of a removed table is forgotten at the start that marks its
// removal, not when the rebuild ends: a rebuild that never finishes (a
// process killed, or one that never held the lease long enough) must not
// leave the hash for the table configured again to match, or a device
// installed in between never receives its rows.
func TestStartForgetsRemovedHashes(t *testing.T) {
	for _, mode := range []string{config.RemovedTablesKeep, config.RemovedTablesDelete} {
		t.Run(mode, func(t *testing.T) {
			r := newStartRun(t, mode, "a", "b")
			r.fed(t, "200", map[string]string{"a": "ha", "b": "old", "gone": "hg"})
			if _, reason := r.start(t, hashesAB); reason != changes.RebuildConfigChanged {
				t.Fatalf("reason %q", reason)
			}
			h := r.storedHashes(t)
			if _, ok := h["gone"]; ok {
				t.Errorf("stored hashes %v still know the removed table", h)
			}
			if h["a"] != "ha" || h["b"] != "old" {
				t.Errorf("stored hashes %v, want the others as they were", h)
			}
			// Configured again before any rebuild ran: it reads as new.
			r.st.logged = false
			if _, reason := r.start(t, map[string]string{"a": "ha", "b": "hb", "gone": "hg"}); reason != changes.RebuildConfigChanged {
				t.Fatalf("reason %q", reason)
			}
			if m := r.mark(t); m == nil || !slices.Contains(m.Tables, "gone") {
				t.Errorf("mark %+v, want it to cover the table configured again", m)
			}
			if _, ok := r.storedHashes(t)["gone"]; ok {
				t.Error("the table configured again has a stored hash before its rebuild ran")
			}
		})
	}
}

// The old single-hash form counts as every table changed: the mark names
// no tables, which means all of them.
func TestStartOldFormHash(t *testing.T) {
	r := newStartRun(t, config.RemovedTablesKeep, "a", "b")
	r.fed(t, "200", nil)
	r.db.Docs[changes.DocConfigHash] = json.RawMessage(`{"hash": "x"}`)
	if _, reason := r.start(t, hashesAB); reason != changes.RebuildConfigChanged {
		t.Fatalf("reason %q", reason)
	}
	if m := r.mark(t); m == nil || m.Tables != nil {
		t.Errorf("mark %+v, want every table", m)
	}
}

// A pending partial rebuild grows to cover the tables changed since, with
// its reason and position kept; one that already covers them is left as
// it is; and one of every table covers any change.
func TestStartPendingMarkGrows(t *testing.T) {
	r := newStartRun(t, config.RemovedTablesKeep, "a", "b", "c")
	r.fed(t, "200", map[string]string{"a": "ha", "b": "hb", "c": "old"})
	r.setMark(t, Mark{Reason: changes.RebuildConfigChanged, From: "150", Tables: []string{"b"}})
	now := map[string]string{"a": "ha", "b": "hb", "c": "hc"}
	if _, reason := r.start(t, now); reason != changes.RebuildConfigChanged {
		t.Fatalf("reason %q", reason)
	}
	if m := r.mark(t); m.From != "150" || !slices.Equal(m.Tables, []string{"b", "c"}) {
		t.Fatalf("grown mark %+v", m)
	}
	commits := r.db.Commits
	r.start(t, now)
	if r.db.Commits != commits {
		t.Errorf("a mark that covers the change was written again")
	}

	all := newStartRun(t, config.RemovedTablesKeep, "a", "b", "c")
	all.fed(t, "200", map[string]string{"a": "ha", "b": "hb", "c": "old"})
	all.setMark(t, Mark{Reason: changes.RebuildOnDemand, From: "150"})
	if _, reason := all.start(t, now); reason != changes.RebuildOnDemand {
		t.Fatalf("reason %q", reason)
	}
	if m := all.mark(t); m.Tables != nil || m.Reason != changes.RebuildOnDemand {
		t.Errorf("a mark of every table changed: %+v", m)
	}
}

// With changes.removedTables delete, live entries of a table that is not
// configured mark a rebuild of it at start, however it came to be
// unconfigured: here no hashes are stored at all. With keep they are left
// alone.
func TestStartRemovedTablesDelete(t *testing.T) {
	for _, mode := range []string{config.RemovedTablesDelete, config.RemovedTablesKeep} {
		t.Run(mode, func(t *testing.T) {
			r := newStartRun(t, mode, "a", "b")
			r.fed(t, "200", nil)
			r.db.Rows[changestest.Key{Table: "old", Doc: "1", Scope: "*"}] = changes.Entry{SourceTable: "old", DocID: "1", Scope: "*", Position: 1}
			r.db.Rows[changestest.Key{Table: "a", Doc: "1", Scope: "*"}] = changes.Entry{SourceTable: "a", DocID: "1", Scope: "*", Position: 2}
			_, reason := r.start(t, hashesAB)
			if h := r.storedHashes(t); h["a"] != "ha" {
				t.Errorf("stored hashes %v", h)
			}
			m := r.mark(t)
			if mode == config.RemovedTablesKeep {
				if reason != "" || m != nil {
					t.Fatalf("keep: reason %q mark %+v", reason, m)
				}
				return
			}
			if reason != changes.RebuildConfigChanged || m == nil || !slices.Equal(m.Tables, []string{"old"}) {
				t.Fatalf("delete: reason %q mark %+v", reason, m)
			}
		})
	}
}

// The rebuild-needed event is reported once per start, however many
// sessions find the mark, and says what happens and what to do.
func TestRebuildNeededOncePerStart(t *testing.T) {
	obs := observe.New(quietLog(), nil)
	st := &Starter{Config: &config.Config{}, Log: quietLog()}
	st.RebuildNeeded(obs, "the slot was lost", "0/1", true)
	st.RebuildNeeded(obs, "the slot was lost", "0/1", true)
	if n := obs.Metrics().Value("since_critical_events_total", "kind", string(observe.RebuildNeeded)); n != 1 {
		t.Errorf("%v rebuild-needed events, want 1", n)
	}
	// A first-ever start is expected: logged, never a critical event.
	obs = observe.New(quietLog(), nil)
	st = &Starter{Config: &config.Config{}, Log: quietLog()}
	st.RebuildNeeded(obs, changes.RebuildNeverFed, "0/1", false)
	if n := obs.Metrics().Value("since_critical_events_total", "kind", string(observe.RebuildNeeded)); n != 0 {
		t.Errorf("%v critical events for a first start, want 0", n)
	}
	for _, want := range []string{"next start", "keep their cursors", "since rebuild"} {
		if !strings.Contains(RebuildNeededMessage, want) {
			t.Errorf("the message lacks %q", want)
		}
	}
}

func TestMergeTables(t *testing.T) {
	if got := mergeTables([]string{"b"}, []string{"a", "b"}, false); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("union = %v", got)
	}
	if got := mergeTables([]string{"b"}, nil, true); got != nil {
		t.Errorf("all = %v, want nil", got)
	}
}

func TestRebuildReason(t *testing.T) {
	for _, c := range []struct {
		mark *Mark
		want string
	}{
		{nil, ""},
		{&Mark{Reason: "lost"}, "lost"},
		{&Mark{Reason: changes.RebuildNeverFed}, changes.RebuildNeverFed},
		{&Mark{Reason: changes.RebuildConfigChanged, Tables: []string{"employees"}}, changes.RebuildConfigChanged},
	} {
		if got := RebuildReason(c.mark); got != c.want {
			t.Errorf("RebuildReason(%v) = %q, want %q", c.mark, got, c.want)
		}
	}
}

// CatchUpApplied moves applied_through to the counter when it lags, and
// writes nothing when it does not.
func TestCatchUpApplied(t *testing.T) {
	r := newStartRun(t, config.RemovedTablesKeep, "a")
	r.db.Counter, r.db.Applied = 7, 3
	if err := r.st.Side.CatchUpApplied(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r.db.Applied != 7 {
		t.Fatalf("applied_through %d, want 7", r.db.Applied)
	}
	commits := r.db.Commits
	if err := r.st.Side.CatchUpApplied(context.Background()); err != nil || r.db.Commits != commits {
		t.Errorf("caught up already: %v, commits %d -> %d", err, commits, r.db.Commits)
	}
}
