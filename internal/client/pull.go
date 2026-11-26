package client

import (
	"context"
	"fmt"
)

// pullPass runs one pull pass from the stored cursor, or from the staged
// cursor when the host kept staging across a restart (section 1.2).
func (c *Client) pullPass(ctx context.Context, st State) error {
	cursor := st.Cursor
	staged := false
	count := 0 // staged entries this pass
	if st.Staged != "" {
		// Continue the interrupted pass from the stored staged cursor. The
		// host reports how many entries staging holds through Load, so the
		// staging limit counts them as if this pass had staged them.
		cursor, staged, count = st.Staged, true, st.StagedCount
	} else if err := c.applyRetry(ctx, Batch{Kind: KindDiscard}); err != nil {
		return err
	}
	fromEmpty := cursor == ""
	fallback := false
	first := true
	done := 0
	c.setProgress(Progress{})

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var page pullPage
		cur := cursor
		err := c.request(ctx, func(refresh bool) error {
			var err error
			page, err = c.tr.pull(ctx, cur, c.o.Limit, refresh)
			return err
		})
		if err != nil {
			return c.endOnHTTP(err)
		}
		// A waiting page: store nothing, wait, pull again with the same cursor.
		if len(page.Changes) == 0 && page.More && page.RetryAfter > 0 {
			if err := c.o.Clock.Sleep(ctx, page.RetryAfter); err != nil {
				return err
			}
			continue
		}

		done++
		p := Progress{PagesDone: done}
		if first && fromEmpty && page.TotalPages > 0 {
			p.PagesTotal, p.Capped = page.TotalPages, page.TotalPagesCapped
		} else if !first {
			prev := c.Progress()
			p.PagesTotal, p.Capped = prev.PagesTotal, prev.Capped
		}
		if p.PagesTotal > 0 && p.PagesTotal < p.PagesDone {
			p.PagesTotal = p.PagesDone
		}
		first = false
		c.setProgress(p)
		c.host.Event(Event{Kind: EventProgress, Progress: p})

		caughtUp := !page.OpenGroup && !page.More
		if !caughtUp {
			// An empty page that is not a wait: move to its cursor at once.
			if len(page.Changes) == 0 {
				cursor = page.Cursor
				continue
			}
			if !fallback && count+len(page.Changes) > c.o.StagingLimit {
				fallback = true
				c.mu.Lock()
				c.overflows++
				n := c.overflows
				c.mu.Unlock()
				c.host.Event(Event{Kind: EventStagingOverflow, StagingOverflows: n})
			}
			if !fallback || (page.OpenGroup && count+len(page.Changes) <= c.o.StagingLimit) {
				// A stage is never retried: a failure interrupts the pass.
				if _, err := c.host.Apply(ctx, Batch{Kind: KindStage, Changes: page.Changes, Cursor: page.Cursor}); err != nil {
					return c.hostFailed(ctx, fmt.Errorf("stage: %w", err))
				}
				count += len(page.Changes)
				staged = true
				cursor = page.Cursor
				c.setSynced(false)
				continue
			}
		}
		// Caught up, or in fallback a page that closes its group (or one of a
		// group past the limit): apply staging and the page, store its cursor.
		b := Batch{Kind: KindCommit, Changes: page.Changes, Cursor: page.Cursor, Staged: staged,
			Sweep: caughtUp && st.Resyncing}
		if err := c.applyRetry(ctx, b); err != nil {
			return err
		}
		staged, count = false, 0
		cursor = page.Cursor
		if caughtUp {
			c.setSynced(true)
			return nil
		}
		c.setSynced(false)
	}
}

func (c *Client) setProgress(p Progress) {
	c.mu.Lock()
	c.progress = p
	c.mu.Unlock()
}
