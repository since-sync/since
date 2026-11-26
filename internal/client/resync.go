package client

import (
	"context"
	"errors"
)

// maxResyncs is how many 409 answers in a row one cycle follows before it
// gives up with an error event. A 409 during a resync restarts it.
const maxResyncs = 3

// resync runs the 409 flow of design section 1.5, starting from the 409
// answer he:
//
//  1. one resync-required event with the reason;
//  2. push everything pending (the cycle's push may not cover edits made
//     since);
//  3. Apply begin-resync: the host marks every synced row, empties its
//     cursor and staging, and stores the resync flag;
//  4. pull from the empty cursor as an ordinary pass, whose caught-up
//     commit carries Sweep.
//
// The host stores the resync flag, so a resync interrupted at any step
// resumes on the next cycle: Load reports Resyncing, the pass goes on from
// the stored cursor, and the sweep happens once, when the download ends.
func (c *Client) resync(ctx context.Context, he *HTTPError) error {
	for n := 0; ; n++ {
		if n >= maxResyncs {
			c.host.Event(Event{Kind: EventError, Detail: he.Detail, Err: he})
			return ErrCycleEnded
		}
		c.setSynced(false)
		c.setProgress(Progress{})
		c.host.Event(Event{Kind: EventResyncRequired, Reason: he.Reason, Detail: he.Detail})
		// Push first (the device contract's order): edits made since the
		// cycle's push go out before any row is marked.
		if _, err := c.pushStep(ctx); err != nil {
			return err
		}
		if err := c.applyRetry(ctx, Batch{Kind: KindBeginResync}); err != nil {
			return err
		}
		// What begin-resync stored: no cursor, no staging, the flag set.
		err := c.pullPass(ctx, State{Resyncing: true})
		var again *HTTPError
		if !errors.As(err, &again) || again.Status != 409 {
			return err
		}
		he = again
	}
}
