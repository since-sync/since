package acceptance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/client"
	"github.com/since-sync/since/internal/client/clienttest"
)

// stored is one row a device holds: what it shows, and the last row the
// server confirmed (what a rejected edit falls back to).
type stored struct {
	vals    map[string]json.RawMessage
	base    map[string]json.RawMessage
	version string // the version the server last gave; "" for a row never acknowledged
}

// memHost is a device's storage: an in-memory host for the real client core.
// The key column is whatever the kind calls it (id, or _id on MongoDB).
type memHost struct {
	mu sync.Mutex

	token func(refresh bool) string
	state client.State
	rows  map[string]map[string]*stored // table -> key -> row
	// outbox holds the rows edited here and not yet settled, by table/key.
	outbox  map[string]client.Local
	order   []string // outbox keys in edit order
	rev     int
	staging []client.Change
	marked  map[string]bool // table/key marked by begin-resync
	events  []client.Event
	// settled counts push outcomes by status; reasons the rejected ones.
	settled map[string]int
	reasons []string
	// lastOutcome is the latest outcome per table/key.
	lastOutcome map[string]client.Outcome
}

func newMemHost(token func(refresh bool) string) *memHost {
	return &memHost{token: token, rows: map[string]map[string]*stored{}, outbox: map[string]client.Local{},
		marked: map[string]bool{}, settled: map[string]int{}, lastOutcome: map[string]client.Outcome{}}
}

func rk(table, key string) string { return table + "/" + key }

func keyOf(m map[string]string) string {
	for _, v := range m {
		return v
	}
	return ""
}

func (h *memHost) Token(_ context.Context, refresh bool) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.token(refresh), nil
}

func (h *memHost) Load(context.Context) (client.State, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state, nil
}

// put stores a row the server confirmed.
func (h *memHost) put(table, key string, vals map[string]json.RawMessage, version string) {
	if h.rows[table] == nil {
		h.rows[table] = map[string]*stored{}
	}
	h.rows[table][key] = &stored{vals: vals, base: vals, version: version}
	delete(h.marked, rk(table, key))
}

func (h *memHost) drop(table, key string) {
	delete(h.rows[table], key)
	delete(h.marked, rk(table, key))
}

func (h *memHost) Apply(_ context.Context, b client.Batch) ([]client.Local, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch b.Kind {
	case client.KindDiscard:
		h.staging, h.state.Staged, h.state.StagedCount = nil, "", 0
	case client.KindStage:
		h.staging = append(h.staging, b.Changes...)
		h.state.Staged, h.state.StagedCount = b.Cursor, len(h.staging)
	case client.KindBeginResync:
		h.staging, h.state.Staged, h.state.StagedCount, h.state.Cursor, h.state.Resyncing = nil, "", 0, "", true
		h.marked = map[string]bool{}
		for table, rows := range h.rows {
			for key := range rows {
				h.marked[rk(table, key)] = true
			}
		}
	case client.KindCommit:
		all := b.Changes
		if b.Staged {
			all = append(append([]client.Change{}, h.staging...), b.Changes...)
		}
		for _, c := range all {
			key := keyOf(c.Key)
			if _, pending := h.outbox[rk(c.Table, key)]; pending {
				delete(h.marked, rk(c.Table, key))
				continue // a local edit not yet pushed stands until it is
			}
			if c.Op == "delete" {
				h.drop(c.Table, key)
				continue
			}
			h.put(c.Table, key, c.Row, c.Version)
		}
		h.staging, h.state.Staged, h.state.StagedCount = nil, "", 0
		h.state.Cursor = b.Cursor
		if b.Sweep {
			for k := range h.marked {
				table, key, _ := strings.Cut(k, "/")
				if _, pending := h.outbox[k]; !pending {
					h.drop(table, key)
				}
			}
			h.marked = map[string]bool{}
			h.state.Resyncing = false
		}
	}
	return nil, nil
}

func (h *memHost) Pending(_ context.Context, after string, max int) (client.PendingPage, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	start, _ := strconv.Atoi(after)
	var rows []client.Local
	i := start
	for ; i < len(h.order) && len(rows) < max; i++ {
		if l, ok := h.outbox[h.order[i]]; ok {
			rows = append(rows, l)
		}
	}
	if len(rows) == 0 {
		return client.PendingPage{}, nil
	}
	return client.PendingPage{Rows: rows, Next: strconv.Itoa(i), Tables: []string{"sites", "tasks"}}, nil
}

func (h *memHost) Settle(_ context.Context, outcomes []client.Outcome, _ string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, o := range outcomes {
		table, key := o.Sent.Table, keyOf(o.Sent.Key)
		k := rk(table, key)
		h.settled[o.Status]++
		h.lastOutcome[k] = o
		current, edited := h.outbox[k]
		stillOurs := edited && current.Rev == o.Sent.Rev
		switch o.Status {
		case client.StatusApplied, client.StatusConflict:
			if stillOurs || !edited {
				h.put(table, key, o.Row, o.Version)
			} else if s := h.rows[table][key]; s != nil { // edited again meanwhile: keep the edit, learn the version
				s.base, s.version = o.Row, o.Version
			}
		case client.StatusRejected:
			h.reasons = append(h.reasons, o.Reason)
			if stillOurs {
				if s := h.rows[table][key]; s != nil && s.base != nil {
					s.vals = s.base
				} else {
					h.drop(table, key)
				}
			}
		case client.StatusGone:
			h.drop(table, key)
		}
		if stillOurs {
			delete(h.outbox, k)
		}
	}
	return nil
}

func (h *memHost) Event(e client.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, e)
}

// edit stores a local edit and queues it for push.
func (h *memHost) edit(table, key, keyCol string, vals map[string]any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	raw := map[string]json.RawMessage{}
	for k, v := range vals {
		b, _ := json.Marshal(v)
		raw[k] = b
	}
	if h.rows[table] == nil {
		h.rows[table] = map[string]*stored{}
	}
	s := h.rows[table][key]
	if s == nil {
		s = &stored{}
		h.rows[table][key] = s
	}
	s.vals = raw
	h.rev++
	k := rk(table, key)
	if _, ok := h.outbox[k]; !ok {
		h.order = append(h.order, k)
	}
	h.outbox[k] = client.Local{Table: table, Key: map[string]string{keyCol: key}, Values: raw, Version: s.version, Rev: strconv.Itoa(h.rev)}
}

func (h *memHost) pendingCount() int { h.mu.Lock(); defer h.mu.Unlock(); return len(h.outbox) }

func (h *memHost) count(kind string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, e := range h.events {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

func (h *memHost) snapshot(table string) []rec {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []rec
	for _, s := range h.rows[table] {
		out = append(out, fromRow(s.vals))
	}
	return out
}

func (h *memHost) get(table, key string) (rec, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.rows[table][key]
	if s == nil {
		return nil, false
	}
	return fromRow(s.vals), true
}

// hookTransport lets a scenario act on the Nth response, for example to
// stop the server in the middle of a download.
type hookTransport struct {
	rt    http.RoundTripper
	after func(req *http.Request)
}

func (h *hookTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := h.rt.RoundTrip(req)
	if err == nil && h.after != nil {
		h.after(req)
	}
	return resp, err
}

// device is one real client core with its own host.
type device struct {
	e      *env
	name   string
	tenant string
	host   *memHost
	cl     *client.Client
	// token is what the host hands out; a scenario may swap it.
	mu    sync.Mutex
	tok   func(refresh bool) string
	pulls int
	hook  func(req *http.Request)
}

type devOpt func(*device, *client.Options)

func withLimit(n int) devOpt { return func(_ *device, o *client.Options) { o.Limit = n } }
func withToken(f func(refresh bool) string) devOpt {
	return func(d *device, _ *client.Options) { d.tok = f }
}
func withDeviceID(id string) devOpt { return func(_ *device, o *client.Options) { o.DeviceID = id } }

func (e *env) newDevice(name, tenant string, opts ...devOpt) *device {
	e.t.Helper()
	d := &device{e: e, name: name, tenant: tenant}
	d.tok = func(bool) string { return e.srv.token(time.Hour, "tenant_id:"+tenant) }
	o := client.Options{BaseURL: e.srv.URL, DeviceID: name, Clock: clienttest.NewFakeClock()}
	for _, f := range opts {
		f(d, &o)
	}
	tokenFn := func(refresh bool) string { d.mu.Lock(); defer d.mu.Unlock(); return d.tok(refresh) }
	if d.host == nil {
		d.host = newMemHost(tokenFn)
	} else {
		d.host.token = tokenFn
	}
	o.Host = d.host
	o.HTTPClient = &http.Client{Transport: &hookTransport{rt: &http.Transport{DisableCompression: true}, after: func(req *http.Request) {
		if req.URL.Path == "/sync/pull" {
			d.mu.Lock()
			d.pulls++
			hook := d.hook
			d.mu.Unlock()
			if hook != nil {
				hook(req)
			}
		}
	}}}
	cl, err := client.New(o)
	if err != nil {
		e.t.Fatal(err)
	}
	d.cl = cl
	return d
}

func (d *device) setToken(f func(refresh bool) string) { d.mu.Lock(); d.tok = f; d.mu.Unlock() }
func (d *device) pullCount() int                       { d.mu.Lock(); defer d.mu.Unlock(); return d.pulls }

// sync runs one cycle.
func (d *device) sync(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.cl.Sync(ctx)
}

// diff compares what the device holds with what the database holds for the
// device's scope, exactly. "" when they are equal.
func (d *device) diff() string {
	var out []string
	for _, table := range d.e.tables() {
		if s := diffRows(table, d.host.snapshot(table), d.e.expected(table, d.tenant)); s != "" {
			out = append(out, s)
		}
	}
	return strings.Join(out, "\n")
}

// converge syncs the device until it holds exactly what the database holds
// for its scope and has nothing left to push, or the deadline passes. It
// polls: the feed takes a moment to carry a change to the journal.
func (d *device) converge(t *testing.T, why string) bool {
	t.Helper()
	return d.convergeWithin(t, why, 60*time.Second)
}

func (d *device) convergeWithin(t *testing.T, why string, within time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(within)
	var lastErr error
	var diff string
	for {
		lastErr = d.sync(30 * time.Second)
		diff = d.diff()
		if diff == "" && d.host.pendingCount() == 0 && lastErr == nil {
			return true
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Errorf("%s: device %s did not end equal to the database (last sync error: %v; pending %d):\n%s", why, d.name, lastErr, d.host.pendingCount(), diff)
	return false
}

// syncErr is sync that expects the cycle to end with the error the core
// reports through an event.
func isCycleEnded(err error) bool { return errors.Is(err, client.ErrCycleEnded) }

var _ = fmt.Sprint

func withHost(h *memHost) devOpt {
	return func(d *device, _ *client.Options) { d.host = h }
}
