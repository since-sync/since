package client

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Client is one sync core. At most one cycle runs at a time.
type Client struct {
	o    Options
	host Host
	tr   *transport

	mu      sync.Mutex
	running *run
	queued  *run

	// Read at any time through the accessors.
	synced    bool
	overflows int
	progress  Progress

	// Backoff carried across cycles; reset by a successful request.
	notBefore time.Time
	wait      time.Duration
	lastOK    time.Time
}

type run struct {
	done     chan struct{}
	err      error
	pastPush bool
}

// ErrCycleEnded is returned when a cycle ended for a reason already reported
// through an event (auth-failed, apply-failed, tier-refused, offline, error).
var ErrCycleEnded = errors.New("sync cycle ended")

// New builds a client. BaseURL and Host are required.
func New(o Options) (*Client, error) {
	if o.Host == nil || o.BaseURL == "" {
		return nil, errors.New("client: BaseURL and Host are required")
	}
	o.fill()
	tr, err := newTransport(&o)
	if err != nil {
		return nil, err
	}
	c := &Client{o: o, host: o.Host, tr: tr}
	// A process that starts waits a random 0 to 2 seconds before its first
	// request, so a fleet does not retry together.
	c.notBefore = o.Clock.Now().Add(time.Duration(o.Rand.Int63n(int64(2 * time.Second))))
	return c, nil
}

// Synced reports whether the last pass caught up.
func (c *Client) Synced() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.synced }

// StagingOverflows counts passes that fell back at the staging limit.
func (c *Client) StagingOverflows() int { c.mu.Lock(); defer c.mu.Unlock(); return c.overflows }

// Progress is the current first-sync progress.
func (c *Client) Progress() Progress { c.mu.Lock(); defer c.mu.Unlock(); return c.progress }

// Sync runs one cycle, or joins the running one. If the running cycle has
// already passed its push step, the call joins one queued cycle that runs
// after it, so an edit followed by Sync is always pushed.
func (c *Client) Sync(ctx context.Context) error {
	c.mu.Lock()
	var r *run
	switch {
	case c.running == nil:
		r = &run{done: make(chan struct{})}
		c.running = r
		go c.runLoop(ctx, r)
	case !c.running.pastPush:
		r = c.running
	default:
		if c.queued == nil {
			c.queued = &run{done: make(chan struct{})}
		}
		r = c.queued
	}
	c.mu.Unlock()
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runLoop runs r, then the queued cycle if any.
// TODO(c1-a): a queued cycle runs under the context of the call that started
// the first one; give it the context of the first caller that joined it.
func (c *Client) runLoop(ctx context.Context, r *run) {
	for r != nil {
		r.err = c.cycle(ctx, r)
		c.mu.Lock()
		close(r.done)
		r = c.queued
		c.queued = nil
		c.running = r
		c.mu.Unlock()
	}
}

func (c *Client) setSynced(v bool) {
	c.mu.Lock()
	changed := c.synced != v
	c.synced = v
	c.mu.Unlock()
	if changed {
		c.host.Event(Event{Kind: EventSyncState, Synced: v})
	}
}

// cycle is one Sync: load, push, check, pull (section 1.1).
func (c *Client) cycle(ctx context.Context, r *run) error {
	if err := c.waitNotBefore(ctx); err != nil {
		return err
	}
	st, err := c.host.Load(ctx)
	if err != nil {
		return err
	}
	pushed, err := c.pushStep(ctx)
	c.mu.Lock()
	r.pastPush = true
	c.mu.Unlock()
	if err != nil {
		return err
	}
	for resyncs := 0; ; resyncs++ {
		err = c.pullStep(ctx, st, pushed)
		var he *HTTPError
		if !errors.As(err, &he) || he.Status != 409 || resyncs >= 3 {
			return err
		}
		// Section 1.5: report, mark, push what is pending, pull from scratch.
		c.host.Event(Event{Kind: EventResyncRequired, Reason: he.Reason, Detail: he.Detail})
		if err := c.applyRetry(ctx, Batch{Kind: KindBeginResync}); err != nil {
			return err
		}
		if _, err := c.pushStep(ctx); err != nil {
			return err
		}
		st = State{Resyncing: true}
		pushed = true
	}
}

// pullStep checks, then pulls one pass when anything is waiting.
func (c *Client) pullStep(ctx context.Context, st State, pushed bool) error {
	if st.Cursor != "" && st.Staged == "" && !pushed {
		var a checkAnswer
		err := c.request(ctx, func(refresh bool) error {
			var err error
			a, err = c.tr.check(ctx, st.Cursor, refresh)
			return err
		})
		if err != nil {
			return c.endOnHTTP(err)
		}
		if !a.HasChanges {
			c.setSynced(true)
			return nil
		}
	}
	return c.pullPass(ctx, st)
}

// applyRetry runs a batch, retrying a failed Apply up to MaxApplyRetries
// times, then ends the cycle with apply-failed. It returns the dropped rows
// through events after success.
func (c *Client) applyRetry(ctx context.Context, b Batch) error {
	var err error
	for i := 0; i < c.o.MaxApplyRetries; i++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var dropped []Local
		dropped, err = c.host.Apply(ctx, b)
		if err == nil {
			for i := range dropped {
				row := dropped[i]
				c.host.Event(Event{Kind: EventRejected, Reason: "parent-deleted", Row: &row})
			}
			return nil
		}
	}
	bb := b
	c.host.Event(Event{Kind: EventApplyFailed, Batch: &bb, Err: err, Detail: err.Error()})
	return ErrCycleEnded
}

// endOnHTTP turns a final request error into events for the answers that end
// the cycle with a report. 409 is passed through for the resync flow.
func (c *Client) endOnHTTP(err error) error {
	var he *HTTPError
	if !errors.As(err, &he) {
		return err
	}
	switch {
	case he.Status == 409:
		return err
	case he.Status == 401:
		c.host.Event(Event{Kind: EventAuthFailed, Detail: he.Detail})
	case he.Status == 403 && he.Detail == "replication-tier":
		// TODO(c1-a): a tier refusal must stop all further cycles until restart.
		c.host.Event(Event{Kind: EventTierRefused, Detail: he.Detail})
	default:
		c.host.Event(Event{Kind: EventError, Detail: he.Detail, Err: he})
	}
	return ErrCycleEnded
}

// --- retries (minimal; package 3 replaces this with retry.go) ---

const (
	maxWait     = 5 * time.Minute
	retryBudget = 10 * time.Minute
)

func (c *Client) waitNotBefore(ctx context.Context) error {
	c.mu.Lock()
	d := c.notBefore.Sub(c.o.Clock.Now())
	c.mu.Unlock()
	if d > 0 {
		return c.o.Clock.Sleep(ctx, d)
	}
	return ctx.Err()
}

// request sends one request through fn, retrying the same request on 5xx,
// timeouts and dropped connections, and asking for a fresh token once on 401.
// TODO(c1-a): package 3 moves this to retry.go and records the random draws
// for the conformance fixtures.
func (c *Client) request(ctx context.Context, fn func(refresh bool) error) error {
	refresh, refreshed := false, false
	start := c.o.Clock.Now()
	for {
		err := fn(refresh)
		refresh = false
		if err == nil {
			c.mu.Lock()
			c.wait, c.notBefore, c.lastOK = 0, time.Time{}, c.o.Clock.Now()
			c.mu.Unlock()
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var he *HTTPError
		var te *transportError
		retry := false
		var floor time.Duration
		switch {
		case errors.As(err, &he) && he.Status == 401 && !refreshed:
			refresh, refreshed = true, true
			continue
		case errors.As(err, &he) && he.Status >= 500:
			retry, floor = true, he.RetryAfter
		case errors.As(err, &te):
			retry = true
		}
		if !retry {
			return err
		}
		if c.o.Clock.Now().Sub(start) > retryBudget {
			c.host.Event(Event{Kind: EventOffline, Err: err})
			return ErrCycleEnded
		}
		c.mu.Lock()
		w := c.wait * 2
		if w == 0 {
			w = time.Second
			if floor > 0 {
				w = floor
			}
		}
		if w > maxWait {
			w = maxWait
		}
		c.wait = w
		d := w/2 + time.Duration(c.o.Rand.Int63n(int64(w/2)+1))
		if d < floor {
			d = floor
		}
		c.notBefore = c.o.Clock.Now().Add(d)
		c.mu.Unlock()
		if err := c.o.Clock.Sleep(ctx, d); err != nil {
			return err
		}
	}
}
