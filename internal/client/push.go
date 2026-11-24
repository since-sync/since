package client

import (
	"context"
	"errors"
)

// pushStep sends every pending row, one Pending page per request, settling
// each response before asking for the next page (section 1.1, step 2). It
// reports whether anything was pushed. A 403 that is not a tier refusal ends
// the push step with push-refused and the cycle goes on to pull.
func (c *Client) pushStep(ctx context.Context) (bool, error) {
	pushed := false
	after := ""
	for {
		if ctx.Err() != nil {
			return pushed, ctx.Err()
		}
		page, err := c.host.Pending(ctx, after, MaxPushRows)
		if err != nil {
			return pushed, err
		}
		if len(page.Rows) == 0 {
			if page.Next != "" {
				if err := c.settleRetry(ctx, nil, page.Next); err != nil {
					return pushed, err
				}
			}
			return pushed, nil
		}
		outcomes, err := c.sendRows(ctx, page.Rows)
		if err != nil {
			// A split push may have had some halves answered before another
			// failed: record those first, with no resume point, because rows
			// of this page are still unsent.
			if len(outcomes) > 0 {
				pushed = true
				if serr := c.settleOutcomes(ctx, outcomes, ""); serr != nil {
					return pushed, serr
				}
			}
			var he *HTTPError
			if errors.As(err, &he) && he.Status == 403 && he.Detail != "replication-tier" {
				c.host.Event(Event{Kind: EventPushRefused, Detail: he.Detail})
				return pushed, nil
			}
			return pushed, c.endOnHTTP(err)
		}
		pushed = true
		if err := c.settleOutcomes(ctx, outcomes, page.Next); err != nil {
			return pushed, err
		}
		after = page.Next
	}
}

// settleOutcomes records one response and then emits an event for each
// outcome that needs one, once, after Settle returns without error.
func (c *Client) settleOutcomes(ctx context.Context, outcomes []Outcome, next string) error {
	if err := c.settleRetry(ctx, outcomes, next); err != nil {
		return err
	}
	for i := range outcomes {
		o := outcomes[i]
		switch o.Status {
		case StatusConflict:
			c.host.Event(Event{Kind: EventConflict, Outcome: &o})
		case StatusRejected:
			c.host.Event(Event{Kind: EventRejected, Outcome: &o, Reason: o.Reason, Detail: o.Detail})
		case StatusGone:
			c.host.Event(Event{Kind: EventGone, Outcome: &o})
		}
	}
	return nil
}

// settleRetry records a response, retrying a failed Settle like Apply.
func (c *Client) settleRetry(ctx context.Context, outcomes []Outcome, next string) error {
	var err error
	for i := 0; i < c.o.MaxApplyRetries; i++ {
		if err = c.host.Settle(ctx, outcomes, next); err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	c.host.Event(Event{Kind: EventApplyFailed, Err: err, Detail: err.Error()})
	return ErrCycleEnded
}

// sendRows pushes rows, splitting in two on a body over the limit or a
// 413 too-large. A single row over the limit is reported with push-too-large
// and left out of the outcomes for this cycle.
func (c *Client) sendRows(ctx context.Context, rows []Local) ([]Outcome, error) {
	body, err := encodePush(rows)
	if err != nil {
		return nil, err
	}
	tooLarge := len(body) > MaxPushBytes
	var ans pushAnswer
	if !tooLarge {
		err = c.request(ctx, func(refresh bool) error {
			var err error
			ans, err = c.tr.push(ctx, body, refresh) // the same body on every retry
			return err
		})
		var he *HTTPError
		if errors.As(err, &he) && he.Status == 413 && he.Code == "too-large" {
			tooLarge = true
		} else if err != nil {
			return nil, err
		}
	}
	if tooLarge {
		if len(rows) == 1 {
			r := rows[0]
			c.host.Event(Event{Kind: EventPushTooLarge, Row: &r})
			return nil, nil
		}
		half := len(rows) / 2
		a, err := c.sendRows(ctx, rows[:half])
		if err != nil {
			return a, err // a holds any answered part of the first half
		}
		b, err := c.sendRows(ctx, rows[half:])
		if err != nil {
			return a, err // the caller settles a before reporting err
		}
		return append(a, b...), nil
	}
	if len(ans.Results) != len(rows) {
		return nil, &transportError{errors.New("push answer has a different number of results than rows sent")}
	}
	out := make([]Outcome, len(rows))
	for i, res := range ans.Results {
		o := Outcome{Sent: rows[i], Status: res.Status, Version: res.Version, Reason: res.Reason, Detail: res.Detail}
		switch res.Status {
		case StatusApplied:
			o.Row = res.Row
		case StatusConflict:
			o.Row = res.Current
		}
		out[i] = o
	}
	return out, nil
}
