package client

import (
	"context"
	"errors"
	"time"
)

// Retry rules from design section 1.4.
const (
	firstWait   = time.Second
	maxWait     = 5 * time.Minute
	retryBudget = 10 * time.Minute
	startSpread = 2 * time.Second
)

// Draw purposes, as passed to Recorder.Draw.
const (
	DrawStart   = "start"   // the 0 to 2 second wait before a process's first request
	DrawBackoff = "backoff" // the jittered part of a retry wait
)

// Recorder is told of every random draw the core makes: what it was for, the
// bound n passed to Int63n, and the value drawn. A conformance fixture
// records these and replays them, so a port can check its waits exactly.
type Recorder interface {
	Draw(what string, n int64, got int64)
}

// draw returns a random value in [0, n) and records it. n must be above 0.
func (c *Client) draw(what string, n int64) int64 {
	v := c.o.Rand.Int63n(n)
	if c.o.Recorder != nil {
		c.o.Recorder.Draw(what, n, v)
	}
	return v
}

// startDelay is the random wait before a process's first request, so a fleet
// that restarts together does not send together.
func (c *Client) startDelay() time.Duration {
	return time.Duration(c.draw(DrawStart, int64(startSpread)))
}

// waitNotBefore waits until the "not before" time kept from earlier failures
// (or from start), cancellable through ctx.
func (c *Client) waitNotBefore(ctx context.Context) error {
	c.mu.Lock()
	d := c.notBefore.Sub(c.o.Clock.Now())
	c.mu.Unlock()
	if d > 0 {
		return c.o.Clock.Sleep(ctx, d)
	}
	return ctx.Err()
}

// succeeded resets the backoff after a successful request.
func (c *Client) succeeded() {
	c.mu.Lock()
	c.wait, c.notBefore, c.failSince = 0, time.Time{}, time.Time{}
	c.lastOK = c.o.Clock.Now()
	c.mu.Unlock()
}

// nextWait works out the wait before the next retry and stores it as the
// "not before" time. The first retry waits Retry-After if given, else one
// second. Each further retry doubles the wait reached, even across cycles,
// capped at five minutes, and waits a random time between half and all of
// it, never below Retry-After.
func (c *Client) nextWait(floor time.Duration) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	var d time.Duration
	if c.wait == 0 {
		w := firstWait
		if floor > 0 {
			w = floor
		}
		c.wait, d = w, w
	} else {
		w := c.wait * 2
		if w > maxWait {
			w = maxWait
		}
		c.wait = w
		half := w / 2
		d = half + time.Duration(c.draw(DrawBackoff, int64(w-half)+1))
	}
	if d < floor {
		d = floor
	}
	c.notBefore = c.o.Clock.Now().Add(d)
	return d
}

// retryable tells whether a failed request is sent again, and the least wait
// the server asked for. 5xx and failures with no answer are retried; any
// other answer (4xx) is final.
func retryable(err error) (bool, time.Duration) {
	var he *HTTPError
	var te *transportError
	switch {
	case errors.As(err, &he):
		return he.Status >= 500, he.RetryAfter
	case errors.As(err, &te):
		return true, 0
	}
	return false, 0
}

// request sends one request through fn, retrying the same request on 5xx,
// timeouts and dropped connections, and asking for a fresh token once on
// 401. fn must resend the identical request each time. When ten minutes pass
// in this cycle with no successful request the cycle ends with offline.
func (c *Client) request(ctx context.Context, fn func(refresh bool) error) error {
	refresh, refreshed := false, false
	for {
		err := fn(refresh)
		refresh = false
		if err == nil {
			c.succeeded()
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var tke *tokenError
		if errors.As(err, &tke) {
			return c.hostFailed(ctx, err)
		}
		var he *HTTPError
		if errors.As(err, &he) && he.Status == 401 && !refreshed {
			refresh, refreshed = true, true
			continue
		}
		retry, floor := retryable(err)
		if !retry {
			return err
		}
		c.mu.Lock()
		now := c.o.Clock.Now()
		if c.failSince.IsZero() {
			c.failSince = now
		}
		out := now.Sub(c.failSince) >= retryBudget
		c.mu.Unlock()
		if out {
			// Keep a wait for the next cycle, so a caller that retries at
			// once does not hit the server at once.
			c.nextWait(floor)
			c.host.Event(Event{Kind: EventOffline, Err: err})
			return ErrCycleEnded
		}
		if err := c.o.Clock.Sleep(ctx, c.nextWait(floor)); err != nil {
			return err
		}
	}
}
