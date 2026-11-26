package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// orderHost serves one page of pending rows with a table order, and records
// whether the running cycle was past push when Pending was first called.
type orderHost struct {
	testHost
	c        *Client
	page     PendingPage
	once     sync.Once
	pastPush bool
}

func (h *orderHost) Pending(_ context.Context, after string, _ int) (PendingPage, error) {
	h.once.Do(func() {
		h.c.mu.Lock()
		h.pastPush = h.c.running != nil && h.c.running.pastPush
		h.c.mu.Unlock()
	})
	if after != "" {
		return PendingPage{}, nil
	}
	return h.page, nil
}

func row(table, id string) Local {
	return Local{Table: table, Key: map[string]string{"id": id},
		Values: map[string]json.RawMessage{"id": json.RawMessage(id)}, Rev: "r"}
}

// A page listing children before parents, split down to single rows by 413
// answers: every parent row reaches the server before any child row.
func TestSplitPushSendsParentsFirst(t *testing.T) {
	var mu sync.Mutex
	var sent []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/sync/push":
			data, _ := io.ReadAll(r.Body)
			var b pushRequest
			if err := json.Unmarshal(data, &b); err != nil {
				t.Errorf("push body: %v", err)
			}
			if len(b.Changes) > 1 {
				w.WriteHeader(413)
				_, _ = w.Write([]byte(`{"error":"too-large"}`))
				return
			}
			mu.Lock()
			sent = append(sent, b.Changes[0].Table)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{map[string]any{
				"table": b.Changes[0].Table, "key": b.Changes[0].Key, "status": "applied", "version": "v"}}})
		case "/sync/pull":
			caughtUp(w, "c1")
		}
	}))
	defer srv.Close()
	h := &orderHost{page: PendingPage{
		Rows:   []Local{row("child", "1"), row("parent", "1"), row("child", "2"), row("parent", "2")},
		Next:   "p1",
		Tables: []string{"parent", "child"},
	}}
	c := newTestClient(t, srv.URL, h, &stepClock{}, nil)
	h.c = c
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"parent", "parent", "child", "child"}
	if len(sent) != len(want) {
		t.Fatalf("sent %v", sent)
	}
	for i := range want {
		if sent[i] != want[i] {
			t.Fatalf("sent %v, want %v", sent, want)
		}
	}
}

// A cycle is past push from its first Pending call, so an edit plus Sync
// after it queues a new cycle instead of joining one that may miss the edit.
func TestPastPushAtFirstPending(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		caughtUp(w, "c1")
	}))
	defer srv.Close()
	h := &orderHost{}
	c := newTestClient(t, srv.URL, h, &stepClock{}, nil)
	h.c = c
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !h.pastPush {
		t.Fatalf("cycle not marked past push when Pending was first called")
	}
}

// failHost fails one hook.
type failHost struct {
	testHost
	fail string
}

var errHook = errors.New("hook failed")

func (h *failHost) Token(ctx context.Context, r bool) (string, error) {
	if h.fail == "token" {
		return "", errHook
	}
	return h.testHost.Token(ctx, r)
}
func (h *failHost) Load(ctx context.Context) (State, error) {
	if h.fail == "load" {
		return State{}, errHook
	}
	return h.testHost.Load(ctx)
}
func (h *failHost) Pending(ctx context.Context, after string, max int) (PendingPage, error) {
	if h.fail == "pending" {
		return PendingPage{}, errHook
	}
	return h.testHost.Pending(ctx, after, max)
}
func (h *failHost) Apply(ctx context.Context, b Batch) ([]Local, error) {
	if h.fail == "stage" && b.Kind == KindStage {
		return nil, errHook
	}
	return h.testHost.Apply(ctx, b)
}

// A failed Load, Pending, Token or stage ends the cycle with one error event.
func TestHookFailureEndsCycleWithEvent(t *testing.T) {
	for _, fail := range []string{"load", "pending", "token", "stage"} {
		t.Run(fail, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"cursor": "c1", "more": true, "openGroup": true,
					"changes": []any{map[string]any{"table": "t", "key": map[string]string{"id": "1"}, "op": "upsert", "version": "v", "row": map[string]any{"id": 1}}}})
			}))
			defer srv.Close()
			h := &failHost{fail: fail}
			c := newTestClient(t, srv.URL, h, &stepClock{}, nil)
			if err := c.Sync(context.Background()); !errors.Is(err, ErrCycleEnded) {
				t.Fatalf("err %v", err)
			}
			ev := h.eventsOf(EventError)
			if len(ev) != 1 || !errors.Is(ev[0].Err, errHook) {
				t.Fatalf("error events %+v", ev)
			}
		})
	}
}

// A row answered too large is reported once per cycle and not sent again
// until its Rev changes.
func TestTooLargeNotRetriedUntilChanged(t *testing.T) {
	pushes := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/sync/push":
			pushes++
			w.WriteHeader(413)
			_, _ = w.Write([]byte(`{"error":"too-large"}`))
		default:
			caughtUp(w, "c1")
		}
	}))
	defer srv.Close()
	h := &orderHost{page: PendingPage{Rows: []Local{row("t", "1")}, Next: "p1"}}
	c := newTestClient(t, srv.URL, h, &stepClock{}, nil)
	h.c = c
	for i := 0; i < 2; i++ {
		if err := c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if pushes != 1 || len(h.eventsOf(EventPushTooLarge)) != 2 {
		t.Fatalf("pushes %d, too-large events %d", pushes, len(h.eventsOf(EventPushTooLarge)))
	}
	h.page.Rows[0].Rev = "r2"
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pushes != 2 {
		t.Fatalf("changed row not sent again: pushes %d", pushes)
	}
}

// A child of a row held back as too large is held back too, in the same
// cycle and the next, with one push-held event per cycle naming the parent;
// a grandchild is held through it.
func TestTooLargeParentHoldsChildren(t *testing.T) {
	var mu sync.Mutex
	var sent []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/sync/push":
			data, _ := io.ReadAll(r.Body)
			var b pushRequest
			if err := json.Unmarshal(data, &b); err != nil {
				t.Errorf("push body: %v", err)
			}
			for _, ch := range b.Changes {
				if ch.Table == "parent" {
					w.WriteHeader(413)
					_, _ = w.Write([]byte(`{"error":"too-large"}`))
					return
				}
			}
			res := []any{}
			mu.Lock()
			for _, ch := range b.Changes {
				sent = append(sent, ch.Table)
				res = append(res, map[string]any{"table": ch.Table, "key": ch.Key, "status": "applied", "version": "v"})
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"results": res})
		default:
			caughtUp(w, "c1")
		}
	}))
	defer srv.Close()
	child := row("child", "1")
	child.Parent = &RowRef{Table: "parent", Key: map[string]string{"id": "1"}}
	grand := row("grand", "1")
	grand.Parent = &RowRef{Table: "child", Key: map[string]string{"id": "1"}}
	h := &orderHost{page: PendingPage{
		Rows:   []Local{grand, child, row("parent", "1"), row("other", "1")},
		Next:   "p1",
		Tables: []string{"parent", "child", "grand", "other"},
	}}
	c := newTestClient(t, srv.URL, h, &stepClock{}, nil)
	h.c = c
	for i := 0; i < 2; i++ {
		if err := c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range sent {
		if s != "other" {
			t.Fatalf("sent %v, want only other", sent)
		}
	}
	ev := h.eventsOf(EventPushHeld)
	if len(ev) != 4 {
		t.Fatalf("push-held events %+v", ev)
	}
	if ev[0].Row.Table != "child" || ev[0].Detail != `parent {"id":"1"}` {
		t.Fatalf("first push-held %+v", ev[0])
	}
}
