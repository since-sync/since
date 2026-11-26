package clienttest

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/since-sync/since/internal/client"
)

// RecordingHost implements client.Host in memory. It keeps the stored
// cursor, the staged cursor, staging and the resync flag, hands out the
// pending rows it was given, and records every hook call in order so a test
// or a fixture can compare the trace.
type RecordingHost struct {
	mu sync.Mutex

	TokenValue string
	State      client.State
	Staging    []client.Change
	// PendingRows is the outbox. Pending pages through it; Settle removes
	// what was settled.
	PendingRows []client.Local
	// Rows holds the stored rows by table and id, as the last apply or
	// settle left them.
	Rows map[string]map[string]json.RawMessage
	// Marked holds the rows marked by begin-resync, by table and id. A
	// commit unmarks what it touches; the sweep deletes what is left.
	Marked map[string]map[string]bool
	// Refs are the foreign keys the store enforces, for the pending-child
	// rule and for deleting the children of a pulled delete.
	Refs []Ref
	// Rejected is the rejected list: pending rows a pull made impossible
	// to push (reason parent-deleted).
	Rejected []Rejection
	// FailApply makes the next FailApply commit batches fail without
	// changing anything, to test the core's apply retries. Other batch
	// kinds are not failed.
	FailApply int

	Batches  []client.Batch
	Settles  [][]client.Outcome
	Events   []client.Event
	Trace    []TraceEntry
	tokenRef int
}

// Ref is one foreign key: Column of Table holds the id of a Parent row.
type Ref struct {
	Table  string `json:"table"`
	Column string `json:"column"`
	Parent string `json:"parent"`
}

// Rejection is one entry of the rejected list.
type Rejection struct {
	Row    client.Local
	Reason string
}

// ErrApply is what Apply returns while FailApply is above zero.
var ErrApply = errors.New("clienttest: apply failed on purpose")

// TraceEntry is one hook call, in a form that encodes to stable JSON.
type TraceEntry struct {
	Hook     string           `json:"hook"`
	Refresh  bool             `json:"refresh,omitempty"`
	Kind     string           `json:"kind,omitempty"`
	Cursor   string           `json:"cursor,omitempty"`
	Staged   bool             `json:"staged,omitempty"`
	Sweep    bool             `json:"sweep,omitempty"`
	Changes  []client.Change  `json:"changes,omitempty"`
	Dropped  []TraceDropped   `json:"dropped,omitempty"`
	Failed   bool             `json:"failed,omitempty"`
	After    string           `json:"after,omitempty"`
	Max      int              `json:"max,omitempty"`
	Outcomes []TraceOutcome   `json:"outcomes,omitempty"`
	Next     string           `json:"next,omitempty"`
	Event    *TraceEvent      `json:"event,omitempty"`
	Progress *client.Progress `json:"progress,omitempty"`
}

// TraceOutcome is one settled push outcome.
type TraceOutcome struct {
	Table   string                     `json:"table"`
	Key     map[string]string          `json:"key"`
	Status  string                     `json:"status"`
	Version string                     `json:"version,omitempty"`
	Row     map[string]json.RawMessage `json:"row,omitempty"`
	Reason  string                     `json:"reason,omitempty"`
}

// TraceDropped is one pending row an apply dropped.
type TraceDropped struct {
	Table string            `json:"table"`
	Key   map[string]string `json:"key"`
}

// TraceEvent is one event, without the error value, which does not encode.
type TraceEvent struct {
	Kind   string `json:"kind"`
	Synced bool   `json:"synced,omitempty"`
	Reason string `json:"reason,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// NewRecordingHost returns a host with an empty store and token "t0".
func NewRecordingHost() *RecordingHost {
	return &RecordingHost{TokenValue: "t0", Rows: map[string]map[string]json.RawMessage{}, Marked: map[string]map[string]bool{}}
}

func (h *RecordingHost) add(e TraceEntry) { h.Trace = append(h.Trace, e) }

// Token returns TokenValue, or "t<n>" after the n-th refresh.
func (h *RecordingHost) Token(_ context.Context, refresh bool) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.add(TraceEntry{Hook: "token", Refresh: refresh})
	if refresh {
		h.tokenRef++
		h.TokenValue = "t" + itoa(h.tokenRef)
	}
	return h.TokenValue, nil
}

// Load returns the stored state.
func (h *RecordingHost) Load(context.Context) (client.State, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.add(TraceEntry{Hook: "load"})
	return h.State, nil
}

// Apply runs a batch against the in-memory store, in one step: a failed
// apply changes nothing.
func (h *RecordingHost) Apply(_ context.Context, b client.Batch) ([]client.Local, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.Batches = append(h.Batches, b)
	e := TraceEntry{Hook: "apply", Kind: b.Kind, Cursor: b.Cursor, Staged: b.Staged, Sweep: b.Sweep, Changes: b.Changes}
	if h.FailApply > 0 && b.Kind == client.KindCommit {
		h.FailApply--
		e.Failed = true
		h.add(e)
		return nil, ErrApply
	}
	var dropped []client.Local
	switch b.Kind {
	case client.KindDiscard:
		h.Staging, h.State.Staged, h.State.StagedCount = nil, "", 0
	case client.KindStage:
		h.Staging = append(h.Staging, b.Changes...)
		h.State.Staged = b.Cursor
		h.State.StagedCount = len(h.Staging)
	case client.KindBeginResync:
		h.Staging, h.State.Staged, h.State.StagedCount, h.State.Cursor, h.State.Resyncing = nil, "", 0, "", true
		h.Marked = map[string]map[string]bool{}
		for table, rows := range h.Rows {
			for id := range rows {
				h.mark(table, id, true)
			}
		}
	case client.KindCommit:
		all := b.Changes
		if b.Staged {
			all = append(append([]client.Change{}, h.Staging...), b.Changes...)
		}
		for _, c := range all {
			id := c.Key["id"]
			h.mark(c.Table, id, false)
			if h.isPending(c.Table, id) {
				continue
			}
			if c.Op == "delete" {
				dropped = append(dropped, h.deleteRow(c.Table, id)...)
				continue
			}
			if h.Rows[c.Table] == nil {
				h.Rows[c.Table] = map[string]json.RawMessage{}
			}
			raw, _ := json.Marshal(c.Row)
			h.Rows[c.Table][id] = raw
		}
		h.Staging, h.State.Staged, h.State.StagedCount = nil, "", 0
		h.State.Cursor = b.Cursor
		if b.Sweep {
			for table, ids := range h.Marked {
				for id := range ids {
					if !h.isPending(table, id) {
						dropped = append(dropped, h.deleteRow(table, id)...)
					}
				}
			}
			h.Marked = map[string]map[string]bool{}
			h.State.Resyncing = false
		}
	}
	for _, d := range dropped {
		e.Dropped = append(e.Dropped, TraceDropped{Table: d.Table, Key: d.Key})
	}
	h.add(e)
	return dropped, nil
}

// unmarkWhileResyncing unmarks a row Settle stored, so the sweep of a resync
// that is still running keeps it.
func (h *RecordingHost) unmarkWhileResyncing(table, id string) {
	if h.State.Resyncing {
		h.mark(table, id, false)
	}
}

func (h *RecordingHost) mark(table, id string, on bool) {
	if on {
		if h.Marked[table] == nil {
			h.Marked[table] = map[string]bool{}
		}
		h.Marked[table][id] = true
		return
	}
	delete(h.Marked[table], id)
}

// deleteRow deletes a stored row and, through Refs, its children. A child
// that is pending cannot stay, since its parent is gone: it moves to the
// rejected list with reason parent-deleted, leaves the outbox, is deleted
// and is returned as dropped. It returns the dropped rows.
func (h *RecordingHost) deleteRow(table, id string) []client.Local {
	delete(h.Rows[table], id)
	h.mark(table, id, false)
	var dropped []client.Local
	for _, ref := range h.Refs {
		if ref.Parent != table {
			continue
		}
		// Pending children first: they leave the outbox.
		kept := h.PendingRows[:0:0]
		for _, l := range h.PendingRows {
			if l.Table == ref.Table && refersTo(l.Values[ref.Column], id) {
				h.Rejected = append(h.Rejected, Rejection{Row: l, Reason: "parent-deleted"})
				dropped = append(dropped, l)
				dropped = append(dropped, h.deleteRow(l.Table, l.Key["id"])...)
				continue
			}
			kept = append(kept, l)
		}
		h.PendingRows = kept
		// Stored children that are not pending are deleted with the parent.
		for cid, raw := range h.Rows[ref.Table] {
			var row map[string]json.RawMessage
			if json.Unmarshal(raw, &row) == nil && refersTo(row[ref.Column], id) {
				dropped = append(dropped, h.deleteRow(ref.Table, cid)...)
			}
		}
	}
	return dropped
}

// refersTo reports whether a column value holds the id, as a JSON string.
func refersTo(v json.RawMessage, id string) bool {
	var s string
	return len(v) > 0 && json.Unmarshal(v, &s) == nil && s == id
}

func (h *RecordingHost) isPending(table, id string) bool {
	for _, l := range h.PendingRows {
		if l.Table == table && l.Key["id"] == id {
			return true
		}
	}
	return false
}

// Pending pages through PendingRows; the resume point is the row index.
func (h *RecordingHost) Pending(_ context.Context, after string, max int) (client.PendingPage, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.add(TraceEntry{Hook: "pending", After: after, Max: max})
	start := atoi(after)
	if start >= len(h.PendingRows) {
		return client.PendingPage{}, nil
	}
	end := start + max
	if end > len(h.PendingRows) {
		end = len(h.PendingRows)
	}
	rows := append([]client.Local{}, h.PendingRows[start:end]...)
	return client.PendingPage{Rows: rows, Next: itoa(end)}, nil
}

// Settle records the outcomes and clears the settled rows from the outbox.
func (h *RecordingHost) Settle(_ context.Context, outcomes []client.Outcome, next string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.Settles = append(h.Settles, outcomes)
	e := TraceEntry{Hook: "settle", Next: next}
	for _, o := range outcomes {
		e.Outcomes = append(e.Outcomes, TraceOutcome{Table: o.Sent.Table, Key: o.Sent.Key, Status: o.Status, Version: o.Version, Row: o.Row, Reason: o.Reason})
		id := o.Sent.Key["id"]
		switch o.Status {
		case client.StatusApplied, client.StatusConflict:
			if h.Rows[o.Sent.Table] == nil {
				h.Rows[o.Sent.Table] = map[string]json.RawMessage{}
			}
			raw, _ := json.Marshal(o.Row)
			h.Rows[o.Sent.Table][id] = raw
			h.unmarkWhileResyncing(o.Sent.Table, id)
		case client.StatusRejected:
			// The server's row, when the outcome carries one, is restored.
			if o.Row != nil {
				if h.Rows[o.Sent.Table] == nil {
					h.Rows[o.Sent.Table] = map[string]json.RawMessage{}
				}
				raw, _ := json.Marshal(o.Row)
				h.Rows[o.Sent.Table][id] = raw
				h.unmarkWhileResyncing(o.Sent.Table, id)
			}
		case client.StatusGone:
			delete(h.Rows[o.Sent.Table], id)
		}
		for i, l := range h.PendingRows {
			if l.Table == o.Sent.Table && l.Key["id"] == o.Sent.Key["id"] && l.Rev == o.Sent.Rev {
				h.PendingRows = append(h.PendingRows[:i], h.PendingRows[i+1:]...)
				break
			}
		}
	}
	h.add(e)
	return nil
}

// Event records the event.
func (h *RecordingHost) Event(ev client.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.Events = append(h.Events, ev)
	e := TraceEntry{Hook: "event", Event: &TraceEvent{Kind: ev.Kind, Synced: ev.Synced, Reason: ev.Reason, Detail: ev.Detail}}
	if ev.Kind == client.EventProgress {
		p := ev.Progress
		e.Progress = &p
	}
	h.add(e)
}

// FakeClock never really sleeps: Sleep moves its time on and records the
// wait, so a fixture holds the waits the core asked for.
type FakeClock struct {
	mu    sync.Mutex
	now   time.Time
	Waits []time.Duration
}

// NewFakeClock starts at a fixed instant.
func NewFakeClock() *FakeClock {
	return &FakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

// Now returns the fake time.
func (c *FakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }

// Sleep records d and moves the time on, unless ctx has ended.
func (c *FakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Waits = append(c.Waits, d)
	if d > 0 {
		c.now = c.now.Add(d)
	}
	return nil
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func atoi(s string) int {
	n := 0
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0
		}
		n = n*10 + int(r-'0')
	}
	return n
}

var _ client.Host = (*RecordingHost)(nil)
var _ client.Clock = (*FakeClock)(nil)
