package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type nowClock struct{}

func (nowClock) Now() time.Time                                   { return time.Unix(0, 0) }
func (nowClock) Sleep(ctx context.Context, d time.Duration) error { return ctx.Err() }

type smokeHost struct {
	batches []Batch
	cursor  string
}

func (h *smokeHost) Token(context.Context, bool) (string, error) { return "t", nil }
func (h *smokeHost) Load(context.Context) (State, error)         { return State{Cursor: h.cursor}, nil }
func (h *smokeHost) Apply(_ context.Context, b Batch) ([]Local, error) {
	h.batches = append(h.batches, b)
	if b.Kind == KindCommit {
		h.cursor = b.Cursor
	}
	return nil, nil
}
func (h *smokeHost) Pending(context.Context, string, int) (PendingPage, error) {
	return PendingPage{}, nil
}
func (h *smokeHost) Settle(context.Context, []Outcome, string) error { return nil }
func (h *smokeHost) Event(Event)                                     {}

// Two pages of one open group: the first is staged, the second commits both.
func TestStageThenCommit(t *testing.T) {
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Since-Protocol") != "3" {
			t.Errorf("missing protocol header")
		}
		n++
		p := map[string]any{"cursor": "c1", "more": true, "openGroup": true,
			"changes": []any{map[string]any{"table": "t", "key": map[string]string{"id": "1"}, "op": "upsert", "version": "v", "row": json.RawMessage(`{"id":1.50}`)}}}
		if n == 2 {
			p["cursor"], p["more"], p["openGroup"] = "c2", false, false
		}
		_ = json.NewEncoder(w).Encode(p)
	}))
	defer srv.Close()
	h := &smokeHost{}
	c, err := New(Options{BaseURL: srv.URL, Host: h, Clock: nowClock{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	kinds := []string{}
	for _, b := range h.batches {
		kinds = append(kinds, b.Kind)
	}
	if len(kinds) != 3 || kinds[0] != KindDiscard || kinds[1] != KindStage || kinds[2] != KindCommit || !h.batches[2].Staged {
		t.Fatalf("batches %v", kinds)
	}
	if string(h.batches[1].Changes[0].Row["id"]) != "1.50" || h.cursor != "c2" || !c.Synced() {
		t.Fatalf("exact value or cursor lost: %s %s", h.batches[1].Changes[0].Row["id"], h.cursor)
	}
}
