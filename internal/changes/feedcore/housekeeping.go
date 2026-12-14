package feedcore

// Housekeeping (docs/design/since-changes.md, section 11): the purge loop
// the lease holder runs between feed transactions. Each step is one short
// transaction of the store's (changes.Purger) under the writer lease.

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/observe"
)

// PurgeOptions are the purge settings of the configuration.
func PurgeOptions(c config.Changes) changes.PurgeOptions {
	return changes.PurgeOptions{Retention: c.Retention(), BatchRows: c.BatchRows, TxLimit: c.Transaction(), BatchPause: c.PurgeBatchPause()}
}

// Purge runs one purge pass as the lease holder, reporting each batch to
// o (it may be nil). The lease renewal skips while a batch runs (its
// transaction extends the lease itself). A lease found lost is recorded,
// so the next session acquires it again.
func (c *Side) Purge(ctx context.Context, cfg config.Changes, o *observe.Observer) (changes.PurgeResult, error) {
	p, ok := c.store.(changes.Purger)
	if !ok {
		return changes.PurgeResult{}, errors.New("purge: the store cannot purge")
	}
	res, err := changes.RunPurge(ctx, &countedPurger{Purger: p, side: c}, c.owner, PurgeOptions(cfg), c.log, o.ChangesPurged)
	if err != nil && errors.Is(err, changes.ErrLeaseLost) {
		c.Lost()
	}
	return res, err
}

// countedPurger tells the lease renewal that a write transaction is open
// while a purge step runs.
type countedPurger struct {
	changes.Purger
	side *Side
}

func (c *countedPurger) PurgeBatch(ctx context.Context, owner string, o changes.PurgeOptions) (changes.PurgeBatchResult, error) {
	defer c.side.busy()()
	return c.Purger.PurgeBatch(ctx, owner, o)
}

func (c *countedPurger) PurgeGenerations(ctx context.Context, owner string, limit time.Duration) (int, error) {
	defer c.side.busy()()
	return c.Purger.PurgeGenerations(ctx, owner, limit)
}

// Housekeeping runs the purge loop for the life of a feed session: a
// pass at once when none ran in the last interval (a reconnect does not
// purge again), then one every changes.purgeIntervalMinutes. It runs
// under the lease the session holds; its transactions queue on the lease
// row's lock like any feed transaction, so they run between the feed's.
// The returned function stops the loop and waits for the batch in
// progress. A store that cannot purge has no loop.
func (c *Side) Housekeeping(ctx context.Context, cfg config.Changes, o *observe.Observer) (stop func()) {
	if _, ok := c.store.(changes.Purger); !ok {
		return func() {}
	}
	hctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		interval := cfg.PurgeInterval()
		wait := time.Until(c.LastPurged().Add(interval))
		for {
			// Checked on every turn, not only while waiting: with no
			// interval set (zero) the loop never waits, and a cancelled pass
			// returns at once, so without this it would spin for ever and
			// the session could never end.
			if hctx.Err() != nil {
				return
			}
			if wait > 0 {
				select {
				case <-hctx.Done():
					return
				case <-time.After(wait):
				}
			}
			c.Purged(time.Now())
			if _, err := c.Purge(hctx, cfg, o); err != nil && hctx.Err() == nil {
				// The next pass tries again; a lost lease ends the
				// session through the renewal.
				c.log.Warn("purge failed; trying again at the next interval", "err", c.Redact(err))
			}
			wait = interval
		}
	}()
	return func() {
		cancel()
		wg.Wait()
	}
}
