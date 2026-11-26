package clienttest

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/since-sync/since/internal/client"
)

// A pulled delete of a parent drops the pending child that points at it to
// the rejected list, deletes the stored child that is not pending, and
// returns the pending one as dropped.
func TestRecordingHostPendingChild(t *testing.T) {
	h := NewRecordingHost()
	h.Refs = []Ref{{Table: "c", Column: "p", Parent: "p"}}
	h.Rows["p"] = map[string]json.RawMessage{"1": json.RawMessage(`{"id":"1"}`)}
	h.Rows["c"] = map[string]json.RawMessage{"9": json.RawMessage(`{"id":"9","p":"1"}`)}
	child := client.Local{Table: "c", Key: map[string]string{"id": "8"}, Values: Row("id", `"8"`, "p", `"1"`), Rev: "r1"}
	h.PendingRows = []client.Local{child}

	dropped, err := h.Apply(context.Background(), client.Batch{Kind: client.KindCommit, Cursor: "c1",
		Changes: []client.Change{{Table: "p", Key: map[string]string{"id": "1"}, Op: "delete"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(dropped) != 1 || dropped[0].Key["id"] != "8" {
		t.Fatalf("dropped %v, want the pending child 8", dropped)
	}
	if len(h.PendingRows) != 0 || len(h.Rejected) != 1 || h.Rejected[0].Reason != "parent-deleted" {
		t.Fatalf("pending %v, rejected %v", h.PendingRows, h.Rejected)
	}
	if len(h.Rows["p"]) != 0 || len(h.Rows["c"]) != 0 {
		t.Fatalf("rows left: %v %v", h.Rows["p"], h.Rows["c"])
	}
}

// Begin-resync marks every stored row; a commit unmarks what it touches and
// the sweep deletes the rest, except a pending row.
func TestRecordingHostResyncSweep(t *testing.T) {
	h := NewRecordingHost()
	h.Rows["t"] = map[string]json.RawMessage{
		"1": json.RawMessage(`{"id":"1"}`),
		"2": json.RawMessage(`{"id":"2"}`),
		"3": json.RawMessage(`{"id":"3"}`),
	}
	h.PendingRows = []client.Local{{Table: "t", Key: map[string]string{"id": "3"}, Rev: "r1"}}
	ctx := context.Background()
	if _, err := h.Apply(ctx, client.Batch{Kind: client.KindBeginResync}); err != nil {
		t.Fatal(err)
	}
	if len(h.Marked["t"]) != 3 || !h.State.Resyncing {
		t.Fatalf("marked %v, resyncing %v", h.Marked, h.State.Resyncing)
	}
	if _, err := h.Apply(ctx, client.Batch{Kind: client.KindStage, Cursor: "r1",
		Changes: []client.Change{{Table: "t", Key: map[string]string{"id": "1"}, Op: "upsert", Row: Row("id", `"1"`)}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Apply(ctx, client.Batch{Kind: client.KindCommit, Cursor: "r2", Staged: true, Sweep: true}); err != nil {
		t.Fatal(err)
	}
	_, has1 := h.Rows["t"]["1"]
	_, has2 := h.Rows["t"]["2"]
	_, has3 := h.Rows["t"]["3"]
	if !has1 || has2 || !has3 || h.State.Resyncing || h.State.Cursor != "r2" {
		t.Fatalf("rows %v, resyncing %v, cursor %q", h.Rows["t"], h.State.Resyncing, h.State.Cursor)
	}
}

// Settle unmarks every row it stores while a resync is running, so a
// resync that falls back and commits page by page never sweeps a row the
// server just confirmed, even after the row left the outbox.
func TestRecordingHostSettleUnmarksDuringResync(t *testing.T) {
	h := NewRecordingHost()
	for _, id := range []string{"1", "2", "3", "4", "5"} {
		h.Rows["t"] = ensure(h.Rows["t"])
		h.Rows["t"][id] = json.RawMessage(`{"id":"` + id + `"}`)
	}
	key := func(id string) map[string]string { return map[string]string{"id": id} }
	rows := []client.Local{
		{Table: "t", Key: key("3"), Rev: "r1"},
		{Table: "t", Key: key("4"), Rev: "r1"},
		{Table: "t", Key: key("5"), Rev: "r1"},
	}
	h.PendingRows = append([]client.Local{}, rows...)
	ctx := context.Background()
	if _, err := h.Apply(ctx, client.Batch{Kind: client.KindBeginResync}); err != nil {
		t.Fatal(err)
	}
	// A fallback commit (no sweep) that passes the pending row 3's entry.
	if _, err := h.Apply(ctx, client.Batch{Kind: client.KindCommit, Cursor: "r1",
		Changes: []client.Change{{Table: "t", Key: key("3"), Op: "upsert", Row: Row("id", `"3"`)}}}); err != nil {
		t.Fatal(err)
	}
	if err := h.Settle(ctx, []client.Outcome{
		{Sent: rows[0], Status: client.StatusApplied, Version: "v2", Row: Row("id", `"3"`, "v", `2`)},
		{Sent: rows[1], Status: client.StatusConflict, Version: "v3", Row: Row("id", `"4"`, "v", `3`)},
		{Sent: rows[2], Status: client.StatusRejected, Reason: "invalid", Row: Row("id", `"5"`, "v", `1`)},
	}, "3"); err != nil {
		t.Fatal(err)
	}
	if len(h.PendingRows) != 0 {
		t.Fatalf("outbox %v, want empty", h.PendingRows)
	}
	if _, err := h.Apply(ctx, client.Batch{Kind: client.KindCommit, Cursor: "r2", Sweep: true}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"3", "4", "5"} {
		if _, ok := h.Rows["t"][id]; !ok {
			t.Errorf("row %s swept after Settle stored it", id)
		}
	}
	if len(h.Rows["t"]) != 3 {
		t.Fatalf("rows %v, want only 3, 4, 5", h.Rows["t"])
	}
}

func ensure(m map[string]json.RawMessage) map[string]json.RawMessage {
	if m == nil {
		return map[string]json.RawMessage{}
	}
	return m
}
