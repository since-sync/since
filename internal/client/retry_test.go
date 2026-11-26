package client

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// stepClock is a fake clock whose Sleep moves time forward at once and
// records the wait.
type stepClock struct {
	mu     sync.Mutex
	now    time.Time
	sleeps []time.Duration
}

func (k *stepClock) Now() time.Time { k.mu.Lock(); defer k.mu.Unlock(); return k.now }

func (k *stepClock) Sleep(ctx context.Context, d time.Duration) error {
	k.mu.Lock()
	k.sleeps = append(k.sleeps, d)
	if d > 0 {
		k.now = k.now.Add(d)
	}
	k.mu.Unlock()
	return ctx.Err()
}

func (k *stepClock) waits() []time.Duration {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]time.Duration(nil), k.sleeps...)
}

type draw struct {
	what   string
	n, got int64
}

type drawLog struct {
	mu    sync.Mutex
	draws []draw
}

func (l *drawLog) Draw(what string, n, got int64) {
	l.mu.Lock()
	l.draws = append(l.draws, draw{what, n, got})
	l.mu.Unlock()
}

// testHost keeps batches and events, and can report a pending row that
// appears when begin-resync is applied.
type testHost struct {
	mu      sync.Mutex
	state   State
	batches []Batch
	events  []Event
	pending []Local
	log     []string // Apply kinds and "settle", in call order
}

// edit adds one pending row, as an edit made by the app.
func (h *testHost) edit() {
	h.mu.Lock()
	h.pending = []Local{{Table: "t", Key: map[string]string{"id": "9"},
		Values: map[string]json.RawMessage{"id": json.RawMessage("9")}, Rev: "r1"}}
	h.mu.Unlock()
}

func (h *testHost) Token(context.Context, bool) (string, error) { return "t", nil }
func (h *testHost) Load(context.Context) (State, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state, nil
}
func (h *testHost) Apply(_ context.Context, b Batch) ([]Local, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.batches = append(h.batches, b)
	h.log = append(h.log, b.Kind)
	switch b.Kind {
	case KindBeginResync:
		h.state = State{Resyncing: true}
	case KindCommit:
		h.state.Cursor = b.Cursor
		if b.Sweep {
			h.state.Resyncing = false
		}
	}
	return nil, nil
}
func (h *testHost) Pending(_ context.Context, after string, _ int) (PendingPage, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if after != "" || len(h.pending) == 0 {
		return PendingPage{}, nil
	}
	return PendingPage{Rows: h.pending, Next: "p1"}, nil
}
func (h *testHost) Settle(context.Context, []Outcome, string) error {
	h.mu.Lock()
	h.pending = nil
	h.log = append(h.log, "settle")
	h.mu.Unlock()
	return nil
}
func (h *testHost) Event(e Event) { h.mu.Lock(); h.events = append(h.events, e); h.mu.Unlock() }

func (h *testHost) kinds() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var k []string
	for _, b := range h.batches {
		k = append(k, b.Kind)
	}
	return k
}

func (h *testHost) eventsOf(kind string) []Event {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []Event
	for _, e := range h.events {
		if e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

func caughtUp(w http.ResponseWriter, cursor string) {
	_ = json.NewEncoder(w).Encode(map[string]any{"cursor": cursor, "more": false, "changes": []any{}})
}

func newTestClient(t *testing.T, url string, h Host, k *stepClock, rec Recorder) *Client {
	t.Helper()
	c, err := New(Options{BaseURL: url, Host: h, Clock: k, Rand: rand.New(rand.NewSource(1)), Recorder: rec})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// Three 503 answers: the first retry waits one second, the next ones double
// with jitter, and every random draw is recorded.
func TestBackoffWaits(t *testing.T) {
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		if n <= 3 {
			w.WriteHeader(503)
			return
		}
		caughtUp(w, "c1")
	}))
	defer srv.Close()
	k := &stepClock{now: time.Unix(1000, 0)}
	rec := &drawLog{}
	c := newTestClient(t, srv.URL, &testHost{}, k, rec)
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	w := k.waits()
	if len(w) != 4 || len(rec.draws) != 3 {
		t.Fatalf("waits %v draws %v", w, rec.draws)
	}
	d := rec.draws
	if d[0].what != DrawStart || d[0].n != int64(2*time.Second) || w[0] != time.Duration(d[0].got) {
		t.Fatalf("start wait %v draw %+v", w[0], d[0])
	}
	if w[1] != time.Second {
		t.Fatalf("first retry waited %v", w[1])
	}
	if d[1].what != DrawBackoff || w[2] != time.Second+time.Duration(d[1].got) || w[2] < time.Second || w[2] > 2*time.Second {
		t.Fatalf("second retry waited %v draw %+v", w[2], d[1])
	}
	if w[3] != 2*time.Second+time.Duration(d[2].got) || w[3] > 4*time.Second {
		t.Fatalf("third retry waited %v draw %+v", w[3], d[2])
	}
	if c.wait != 0 || !c.notBefore.IsZero() {
		t.Fatalf("backoff not reset after success")
	}
}

// Retry-After sets the first wait and is a floor for the next ones.
func TestRetryAfterFloor(t *testing.T) {
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		if n <= 2 {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(503)
			_, _ = w.Write([]byte(`{"error":"busy"}`))
			return
		}
		caughtUp(w, "c1")
	}))
	defer srv.Close()
	k := &stepClock{}
	c := newTestClient(t, srv.URL, &testHost{}, k, nil)
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	w := k.waits()
	if len(w) != 3 || w[1] != 7*time.Second || w[2] < 7*time.Second || w[2] > 14*time.Second {
		t.Fatalf("waits %v", w)
	}
}

// A 4xx answer is final: one request, an error event, no wait.
func TestClientErrorNotRetried(t *testing.T) {
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		w.WriteHeader(400)
		_, _ = w.Write([]byte(`{"error":"bad-request","detail":"limit"}`))
	}))
	defer srv.Close()
	k := &stepClock{}
	h := &testHost{}
	c := newTestClient(t, srv.URL, h, k, nil)
	if err := c.Sync(context.Background()); !errors.Is(err, ErrCycleEnded) {
		t.Fatalf("got %v", err)
	}
	if n != 1 || len(k.waits()) != 1 || len(h.eventsOf(EventError)) != 1 {
		t.Fatalf("requests %d waits %v events %v", n, k.waits(), h.events)
	}
}

// A dropped connection is retried.
func TestTransportErrorRetried(t *testing.T) {
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		if n == 1 {
			hj, _ := w.(http.Hijacker)
			conn, _, _ := hj.Hijack()
			_ = conn.Close()
			return
		}
		caughtUp(w, "c1")
	}))
	defer srv.Close()
	k := &stepClock{}
	c := newTestClient(t, srv.URL, &testHost{}, k, nil)
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n != 2 || k.waits()[1] != time.Second {
		t.Fatalf("requests %d waits %v", n, k.waits())
	}
}

// A cycle that runs out of budget ends offline; the next cycle first waits
// the "not before" time and keeps doubling from the wait reached.
func TestBackoffCarriesAcrossCycles(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(503)
	}))
	defer srv.Close()
	k := &stepClock{}
	h := &testHost{}
	c := newTestClient(t, srv.URL, h, k, nil)
	if err := c.Sync(context.Background()); !errors.Is(err, ErrCycleEnded) {
		t.Fatalf("got %v", err)
	}
	if len(h.eventsOf(EventOffline)) != 1 {
		t.Fatalf("no offline event")
	}
	if c.wait != maxWait {
		t.Fatalf("wait reached %v", c.wait)
	}
	first := len(k.waits())
	_ = c.Sync(context.Background())
	w := k.waits()
	if len(w) <= first || w[first] < maxWait/2 || w[first] > maxWait {
		t.Fatalf("second cycle did not wait first: %v", w[first:])
	}
}

// A tier refusal is remembered: later calls fail at once with no request.
func TestTierRefusedRemembered(t *testing.T) {
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		w.WriteHeader(403)
		_, _ = w.Write([]byte(`{"error":"forbidden","detail":"replication-tier"}`))
	}))
	defer srv.Close()
	h := &testHost{}
	c := newTestClient(t, srv.URL, h, &stepClock{}, nil)
	if err := c.Sync(context.Background()); !errors.Is(err, ErrTierRefused) || !errors.Is(err, ErrCycleEnded) {
		t.Fatalf("got %v", err)
	}
	if err := c.Sync(context.Background()); !errors.Is(err, ErrTierRefused) {
		t.Fatalf("second call got %v", err)
	}
	if n != 1 || len(h.eventsOf(EventTierRefused)) != 1 {
		t.Fatalf("requests %d events %v", n, h.events)
	}
}

// A 409 on check: report, push the edit made meanwhile, then begin-resync,
// pull from scratch, and sweep on the caught-up commit.
func TestResyncOn409(t *testing.T) {
	var paths []string
	h := &testHost{state: State{Cursor: "old"}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		switch r.URL.Path {
		case "/sync/check":
			h.edit()
			w.WriteHeader(409)
			_, _ = w.Write([]byte(`{"error":"cursor-too-old","reason":"purged"}`))
		case "/sync/push":
			_, _ = w.Write([]byte(`{"results":[{"table":"t","key":{"id":"9"},"status":"applied","version":"v2","row":{"id":9}}]}`))
		case "/sync/pull":
			if r.URL.Query().Get("cursor") != "" {
				t.Errorf("resync pull sent a cursor")
			}
			caughtUp(w, "c9")
		}
	}))
	defer srv.Close()
	c := newTestClient(t, srv.URL, h, &stepClock{}, nil)
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := len(paths); got != 3 || paths[0] != "/sync/check" || paths[1] != "/sync/push" || paths[2] != "/sync/pull" {
		t.Fatalf("requests %v", paths)
	}
	if got := h.log; len(got) != 4 || got[0] != "settle" || got[1] != KindBeginResync || got[2] != KindDiscard || got[3] != KindCommit {
		t.Fatalf("order %v, want settle, begin-resync, discard, commit", got)
	}
	last := h.batches[len(h.batches)-1]
	if !last.Sweep || last.Cursor != "c9" {
		t.Fatalf("last batch %+v", last)
	}
	ev := h.eventsOf(EventResyncRequired)
	if len(ev) != 1 || ev[0].Reason != "purged" || h.state.Resyncing || !c.Synced() {
		t.Fatalf("events %v state %+v", ev, h.state)
	}
}

// An interrupted resync resumes: the stored cursor is pulled without a
// check, and the caught-up commit sweeps.
func TestResyncResumes(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if r.URL.Path != "/sync/pull" || r.URL.Query().Get("cursor") != "c5" {
			t.Errorf("unexpected %s %s", r.URL.Path, r.URL.RawQuery)
		}
		caughtUp(w, "c6")
	}))
	defer srv.Close()
	h := &testHost{state: State{Cursor: "c5", Resyncing: true}}
	c := newTestClient(t, srv.URL, h, &stepClock{}, nil)
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	last := h.batches[len(h.batches)-1]
	if len(paths) != 1 || !last.Sweep || h.state.Resyncing {
		t.Fatalf("requests %v last %+v", paths, last)
	}
}

// 409 on every pull: the cycle gives up after a few resyncs with an error.
func TestResyncGivesUp(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(409)
		_, _ = w.Write([]byte(`{"error":"cursor-too-old","reason":"restored"}`))
	}))
	defer srv.Close()
	h := &testHost{}
	c := newTestClient(t, srv.URL, h, &stepClock{}, nil)
	if err := c.Sync(context.Background()); !errors.Is(err, ErrCycleEnded) {
		t.Fatalf("got %v", err)
	}
	if len(h.eventsOf(EventResyncRequired)) != maxResyncs || len(h.eventsOf(EventError)) != 1 {
		t.Fatalf("events %v", h.events)
	}
}

// A queued cycle runs under the context of the call that queued it:
// cancelling the first caller does not cancel it.
func TestQueuedCycleOwnContext(t *testing.T) {
	var mu sync.Mutex
	pulls := 0
	inPull := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		pulls++
		p := pulls
		mu.Unlock()
		if p == 1 {
			close(inPull)
			<-r.Context().Done()
			return
		}
		caughtUp(w, "c1")
	}))
	defer srv.Close()
	c := newTestClient(t, srv.URL, &testHost{}, &stepClock{}, nil)
	ctx1, cancel1 := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() { first <- c.Sync(ctx1) }()
	<-inPull
	second := make(chan error, 1)
	go func() { second <- c.Sync(context.Background()) }()
	for {
		c.mu.Lock()
		q := c.queued != nil
		c.mu.Unlock()
		if q {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel1()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("first got %v", err)
	}
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("queued cycle got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued cycle did not finish")
	}
}
