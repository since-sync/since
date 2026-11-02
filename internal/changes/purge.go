package changes

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// ErrBatchTooSlow is returned by Purger.PurgeBatch when the batch did not
// finish within the transaction limit. Nothing was deleted. The caller
// tries a smaller batch.
var ErrBatchTooSlow = errors.New("changes: a purge batch ran longer than the transaction limit")

// PurgeOptions say what a purge removes and how.
type PurgeOptions struct {
	// Retention is how long deleted entries are kept: those changed longer
	// ago than this (by the database's clock) are purged.
	Retention time.Duration
	// BatchRows is the most deleted entries one transaction removes.
	BatchRows int
	// TxLimit is the longest one purge transaction may run
	// (changes.transactionSeconds).
	TxLimit time.Duration
	// BatchPause is how long the pass sleeps after a batch that removed
	// rows, before the next one, outside any transaction
	// (changes.purgeBatchPauseMillis). Zero means no pause.
	BatchPause time.Duration
}

// PurgeBatchResult is what one purge transaction did.
type PurgeBatchResult struct {
	// Rows is how many deleted entries it removed; 0 means none were left
	// to remove.
	Rows int64
	// Horizon is the purge horizon after the batch.
	Horizon int64
}

// Purger is a store that can purge (design section 11). Every method is
// one short transaction fenced by the writer lease, like a feed write.
type Purger interface {
	// PurgeBatch removes the lowest-positioned deleted entries older than
	// the retention, at most BatchRows of them (a batch never ends in the
	// middle of a position), and moves the purge horizon to the highest
	// position it removed, in the same transaction. Live entries and
	// bookkeeping rows are never touched. It returns ErrBatchTooSlow when
	// the transaction limit cut it off.
	PurgeBatch(ctx context.Context, owner string, o PurgeOptions) (PurgeBatchResult, error)

	// PurgeGenerations removes the oldest generation rows whose whole
	// range lies below the purge horizon, as a prefix, and never the
	// newest. It returns how many it removed.
	PurgeGenerations(ctx context.Context, owner string, txLimit time.Duration) (int, error)
}

// PurgeResult is what a purge pass did.
type PurgeResult struct {
	// Rows is the deleted entries removed, Batches the transactions that
	// removed them, Generations the generation rows removed.
	Rows        int64
	Batches     int
	Generations int
	// Horizon is the purge horizon at the end.
	Horizon int64
	Took    time.Duration
}

// minPurgeBatch is the smallest batch a pass shrinks to when the
// transaction limit keeps cutting its batches off.
const minPurgeBatch = 100

// RunPurge runs one purge pass: batches until no deleted entry older than
// the retention is left, then the generation rows below the horizon. Each
// batch is one transaction, so the feed's own transactions run between
// them. Progress is reported to report (may be nil) after every batch with
// the rows it removed and the horizon, and the start and the end go to log.
// A pass stops at the first error, or when ctx ends; what it removed
// stands, and the horizon covers exactly that.
func RunPurge(ctx context.Context, p Purger, owner string, o PurgeOptions, log *slog.Logger, report func(rows, horizon int64)) (PurgeResult, error) {
	if o.BatchRows < 1 {
		return PurgeResult{}, fmt.Errorf("changes: purge batch of %d rows", o.BatchRows)
	}
	began := time.Now()
	if log != nil {
		log.Info("purge starting", "retention days", int(o.Retention/(24*time.Hour)), "batch rows", o.BatchRows)
	}
	var res PurgeResult
	finish := func(err error) (PurgeResult, error) {
		res.Took = time.Since(began)
		if log != nil {
			if err != nil {
				log.Warn("purge stopped", "rows", res.Rows, "horizon", res.Horizon, "took", res.Took.Round(time.Millisecond), "err", err)
			} else {
				log.Info("purge finished", "rows", res.Rows, "batches", res.Batches, "generations", res.Generations, "horizon", res.Horizon, "took", res.Took.Round(time.Millisecond))
			}
		}
		return res, err
	}
	batch := o.BatchRows
	for {
		if err := ctx.Err(); err != nil {
			return finish(err)
		}
		bo := o
		bo.BatchRows = batch
		b, err := p.PurgeBatch(ctx, owner, bo)
		if errors.Is(err, ErrBatchTooSlow) && batch > minPurgeBatch && ctx.Err() == nil {
			batch = max(minPurgeBatch, batch/2)
			if log != nil {
				log.Warn("a purge batch ran longer than changes.transactionSeconds; trying smaller batches", "batch rows", batch)
			}
			continue
		}
		if err != nil {
			return finish(err)
		}
		res.Horizon = b.Horizon
		if b.Rows == 0 {
			break
		}
		res.Rows += b.Rows
		res.Batches++
		if report != nil {
			report(b.Rows, b.Horizon)
		}
		if o.BatchPause > 0 {
			t := time.NewTimer(o.BatchPause)
			select {
			case <-ctx.Done():
				t.Stop()
				return finish(ctx.Err())
			case <-t.C:
			}
		}
	}
	n, err := p.PurgeGenerations(ctx, owner, o.TxLimit)
	res.Generations = n
	if err != nil {
		return finish(err)
	}
	if report != nil {
		report(0, res.Horizon)
	}
	return finish(nil)
}
