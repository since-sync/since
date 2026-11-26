package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

// pushStep sends every pending row, one Pending page per request, settling
// each response before asking for the next page (section 1.1, step 2). It
// reports whether anything was pushed. A 403 that is not a tier refusal ends
// the push step with push-refused and the cycle goes on to pull.
func (c *Client) pushStep(ctx context.Context) (bool, error) {
	pushed := false
	after := ""
	// From the first Pending on, an edit may be missed by this push, so a
	// Sync from now on queues a new cycle instead of joining this one.
	c.mu.Lock()
	if c.running != nil {
		c.running.pastPush = true
	}
	c.mu.Unlock()
	for {
		if ctx.Err() != nil {
			return pushed, ctx.Err()
		}
		page, err := c.host.Pending(ctx, after, MaxPushRows)
		if err != nil {
			return pushed, c.hostFailed(ctx, fmt.Errorf("pending: %w", err))
		}
		if len(page.Rows) == 0 {
			if page.Next != "" {
				if err := c.settleRetry(ctx, nil, page.Next); err != nil {
					return pushed, err
				}
			}
			return pushed, nil
		}
		rows := c.skipTooLarge(parentsFirst(page.Rows, page.Tables))
		if len(rows) == 0 {
			if err := c.settleRetry(ctx, nil, page.Next); err != nil {
				return pushed, err
			}
			after = page.Next
			continue
		}
		outcomes, err := c.sendRows(ctx, rows)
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
	// A parent found too large in an earlier half holds its children back.
	rows = c.holdChildren(rows)
	if len(rows) == 0 {
		return nil, nil
	}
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
			c.reportTooLarge(rows[0])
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

// parentsFirst orders rows by the table dependency order, parents first,
// keeping the page's order within a table. Every prefix of the result holds
// each listed parent table's rows before its children's, so any split of it
// sent in order keeps every child after its parent.
func parentsFirst(rows []Local, tables []string) []Local {
	if len(tables) == 0 {
		return rows
	}
	rank := make(map[string]int, len(tables))
	for i, t := range tables {
		if _, ok := rank[t]; !ok {
			rank[t] = i
		}
	}
	of := func(t string) int {
		if r, ok := rank[t]; ok {
			return r
		}
		return len(tables)
	}
	out := append([]Local(nil), rows...)
	sort.SliceStable(out, func(i, j int) bool { return of(out[i].Table) < of(out[j].Table) })
	return out
}

func rowID(r Local) string {
	k, _ := json.Marshal(r.Key) // map keys are sorted
	return r.Table + "\x00" + string(k)
}

// reportTooLarge remembers a row the server cannot take at this Rev and
// reports it with push-too-large, once per cycle.
func (c *Client) reportTooLarge(r Local) {
	id := rowID(r)
	c.mu.Lock()
	if c.tooLarge == nil {
		c.tooLarge = map[string]string{}
	}
	c.tooLarge[id] = r.Rev
	if c.tooLargeSeen == nil {
		c.tooLargeSeen = map[string]bool{}
	}
	seen := c.tooLargeSeen[id]
	c.tooLargeSeen[id] = true
	c.mu.Unlock()
	if !seen {
		c.host.Event(Event{Kind: EventPushTooLarge, Row: &r})
	}
}

// skipTooLarge leaves out rows already answered too large at the same Rev,
// reporting each once per cycle; a row whose Rev changed is sent again.
func (c *Client) skipTooLarge(rows []Local) []Local {
	c.mu.Lock()
	n := len(c.tooLarge)
	c.mu.Unlock()
	if n == 0 {
		return rows
	}
	out := rows[:0:0]
	for _, r := range rows {
		id := rowID(r)
		c.mu.Lock()
		rev, ok := c.tooLarge[id]
		if ok && rev != r.Rev {
			delete(c.tooLarge, id)
			ok = false
		}
		c.mu.Unlock()
		if ok {
			c.reportTooLarge(r)
			continue
		}
		if c.held(r) {
			continue
		}
		out = append(out, r)
	}
	return out
}

// holdChildren leaves out rows whose parent is held back.
func (c *Client) holdChildren(rows []Local) []Local {
	out := rows[:0:0]
	for _, r := range rows {
		if !c.held(r) {
			out = append(out, r)
		}
	}
	return out
}

const heldPrefix = "held\x00"

// held reports whether r must wait because its parent is held back (too
// large, or itself held), emitting push-held once per cycle for it.
func (c *Client) held(r Local) bool {
	if r.Parent == nil {
		return false
	}
	pid := rowID(Local{Table: r.Parent.Table, Key: r.Parent.Key})
	id := rowID(r)
	c.mu.Lock()
	_, big := c.tooLarge[pid]
	hold := big || c.tooLargeSeen[heldPrefix+pid]
	seen := c.tooLargeSeen[heldPrefix+id]
	if hold {
		if c.tooLargeSeen == nil {
			c.tooLargeSeen = map[string]bool{}
		}
		c.tooLargeSeen[heldPrefix+id] = true
	}
	c.mu.Unlock()
	if hold && !seen {
		k, _ := json.Marshal(r.Parent.Key)
		c.host.Event(Event{Kind: EventPushHeld, Row: &r, Detail: r.Parent.Table + " " + string(k)})
	}
	return hold
}
