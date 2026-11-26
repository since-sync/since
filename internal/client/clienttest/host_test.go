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
