package client

import (
	"context"
	"errors"
	"fmt"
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
	failSince time.Time // first failure this cycle since a success; zero when none

	// Rows answered too large, by rowID, to the Rev that was too large; such
	// a row is not sent again until its Rev changes. tooLargeSeen holds the
	// rows already reported this cycle.
	tooLarge     map[string]string
	tooLargeSeen map[string]bool

	// Set by a replication-tier refusal; every later Sync fails at once
	// until the process restarts.
	tierRefused bool
}

type run struct {
	ctx      context.Context // the context of the call that started or first joined it
	done     chan struct{}
	err      error
	pastPush bool
}

// ErrCycleEnded is returned when a cycle ended for a reason already reported
// through an event (auth-failed, apply-failed, tier-refused, offline, error).
var ErrCycleEnded = errors.New("sync cycle ended")

// ErrTierRefused is returned once the server refused this client as a
// replicating child of a replicating parent, and by every Sync after it until
// the process restarts. errors.Is(err, ErrCycleEnded) is true for it.
var ErrTierRefused = fmt.Errorf("%w: refused at this replication tier", ErrCycleEnded)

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
	c.notBefore = o.Clock.Now().Add(c.startDelay())
	return c, nil
}

// Synced reports whether the last pass caught up.
func (c *Client) Synced() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.synced }

// StagingOverflows counts passes that fell back at the staging limit.
func (c *Client) StagingOverflows() int { c.mu.Lock(); defer c.mu.Unlock(); return c.overflows }

// Progress is the current first-sync progress.
func (c *Client) Progress() Progress { c.mu.Lock(); defer c.mu.Unlock(); return c.progress }

// Sync runs one cycle, or joins the running one. If the running cycle has
// already called Pending in its push step, the call joins one queued cycle that runs
// after it, so an edit followed by Sync is always pushed.
func (c *Client) Sync(ctx context.Context) error {
	c.mu.Lock()
	if c.tierRefused {
		c.mu.Unlock()
		return ErrTierRefused
	}
	var r *run
	switch {
	case c.running == nil:
		r = &run{ctx: ctx, done: make(chan struct{})}
		c.running = r
		go c.runLoop(r)
	case !c.running.pastPush:
		r = c.running
	default:
		if c.queued == nil {
			c.queued = &run{ctx: ctx, done: make(chan struct{})}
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

// runLoop runs r, then the queued cycle if any. Each cycle runs under the
// context of the call that started it or first joined it, so cancelling one
// caller never cancels a cycle queued by another.
func (c *Client) runLoop(r *run) {
	for r != nil {
		c.mu.Lock()
		refused := c.tierRefused
		c.mu.Unlock()
		if refused {
			r.err = ErrTierRefused
		} else {
			r.err = c.cycle(r.ctx, r)
		}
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
	// The retry budget is per cycle; the wait and "not before" carry over.
	c.mu.Lock()
	c.failSince = time.Time{}
	c.tooLargeSeen = nil
	c.mu.Unlock()
	if err := c.waitNotBefore(ctx); err != nil {
		return err
	}
	st, err := c.host.Load(ctx)
	if err != nil {
		return c.hostFailed(ctx, fmt.Errorf("load: %w", err))
	}
	// pushStep marks r past push when it first calls Pending.
	pushed, err := c.pushStep(ctx)
	if err != nil {
		return err
	}
	err = c.pullStep(ctx, st, pushed)
	var he *HTTPError
	if errors.As(err, &he) && he.Status == 409 {
		return c.resync(ctx, he)
	}
	return err
}

// pullStep checks, then pulls one pass when anything is waiting.
func (c *Client) pullStep(ctx context.Context, st State, pushed bool) error {
	// A resync in progress always pulls: a check that finds nothing would
	// leave the sweep undone.
	if st.Cursor != "" && st.Staged == "" && !pushed && !st.Resyncing {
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
		c.mu.Lock()
		c.tierRefused = true
		c.mu.Unlock()
		c.host.Event(Event{Kind: EventTierRefused, Detail: he.Detail})
		return ErrTierRefused
	default:
		c.host.Event(Event{Kind: EventError, Detail: he.Detail, Err: he})
	}
	return ErrCycleEnded
}

// hostFailed ends the cycle after a failed hook (Load, Pending, Token, or a
// stage Apply) with one error event, unless ctx ended or the failure was
// already reported.
func (c *Client) hostFailed(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, ErrCycleEnded) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	c.host.Event(Event{Kind: EventError, Detail: err.Error(), Err: err})
	return ErrCycleEnded
}
