package mongodb

// Housekeeping on MongoDB (docs/design/mongodb.md 9.1): the purge of
// deleted entries and of old generation documents, each step one fenced
// write transaction whose every statement, the commit included, carries
// maxTimeMS = the transaction limit.

import (
	"context"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
)

var _ changes.Purger = (*Store)(nil)

// retentionDaysCap keeps the cutoff inside the range of a date: a longer
// retention is read as this many days (about 2700 years).
const retentionDaysCap = 1_000_000

// purgeTx begins the fenced transaction of one purge step under a context
// that ends after limit: the driver sends what is left of it as maxTimeMS
// with every statement.
func (s *Store) purgeTx(ctx context.Context, owner string, limit time.Duration) (*writeTx, context.Context, context.CancelFunc, error) {
	tctx, cancel := context.WithTimeout(ctx, max(limit, time.Millisecond))
	tx, err := s.Begin(tctx, owner)
	if err != nil {
		err = tooSlow(ctx, tctx, err)
		cancel()
		return nil, nil, nil, err
	}
	return tx.(*writeTx), tctx, cancel, nil
}

// tooSlow turns a statement cut off by the purge's own time limit into
// ErrBatchTooSlow: MaxTimeMSExpired from the server, or the limit's
// deadline passing on the client while ctx itself is still live.
func tooSlow(ctx, tctx context.Context, err error) error {
	if err == nil || ctx.Err() != nil || errors.Is(err, changes.ErrLeaseLost) || errors.Is(err, changes.ErrNotSetUp) || errors.Is(err, changes.ErrRestored) {
		return err
	}
	if codeOf(err) == codeMaxTimeMSExpired || errors.Is(err, context.DeadlineExceeded) || errors.Is(tctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%w (%v)", changes.ErrBatchTooSlow, err)
	}
	return err
}

// purgeFilter is the deleted entries above horizon changed longer ago than
// retention, by the server's clock, on since_changes_position_idx (the
// position range and order).
func purgeFilter(horizon int64, retention time.Duration) bson.D {
	ms := retention.Milliseconds()
	if retention/(24*time.Hour) >= retentionDaysCap {
		ms = int64(retentionDaysCap) * 24 * 3600 * 1000
	}
	return bson.D{
		{Key: "position", Value: bson.D{{Key: "$gt", Value: horizon}}},
		{Key: "deleted", Value: true},
		{Key: "source_table", Value: bson.D{{Key: "$ne", Value: changes.Bookkeeping}}},
		{Key: "changed_at", Value: bson.D{{Key: "$type", Value: "date"}}},
		{Key: "$expr", Value: bson.D{{Key: "$lt", Value: bson.A{"$changed_at", bson.D{{Key: "$subtract", Value: bson.A{"$$NOW", ms}}}}}}},
	}
}

var purgeSort = bson.D{{Key: "position", Value: 1}}

// PurgeBatch implements changes.Purger. It finds the BatchRows
// lowest-positioned deleted entries past the horizon that are older than
// the retention, cuts them back so no position is split (the entries at a
// position the batch would split are left for the next batch, unless they
// are the whole batch, when every entry of that position is taken), deletes them
// by _id and moves the horizon to the highest position deleted, in one
// fenced transaction. The time limit cutting it off is ErrBatchTooSlow,
// and nothing is deleted.
func (s *Store) PurgeBatch(ctx context.Context, owner string, o changes.PurgeOptions) (changes.PurgeBatchResult, error) {
	if o.BatchRows < 1 {
		return changes.PurgeBatchResult{}, fmt.Errorf("changes: purge batch of %d rows", o.BatchRows)
	}
	var res changes.PurgeBatchResult
	err := s.retryConflict(ctx, func() error {
		w, tctx, cancel, err := s.purgeTx(ctx, owner, o.TxLimit)
		if err != nil {
			return err
		}
		defer cancel()
		defer w.Rollback(ctx)
		r, err := s.purgeBatch(tctx, w, o)
		if err == nil {
			res = r
		}
		return tooSlow(ctx, tctx, err)
	})
	return res, err
}

// retryConflict runs one purge step again, with a growing pause, while it
// fails with WriteConflict (another transaction, such as a writer's, held a
// document it needed). Each attempt is a whole fenced transaction that either
// commits entirely or changes nothing, so the horizon only moves for what
// was removed. A conflict that a later attempt gets past is not an error and
// is logged at debug.
func (s *Store) retryConflict(ctx context.Context, step func() error) error {
	wait := 10 * time.Millisecond
	for attempt := 1; ; attempt++ {
		err := step()
		if !isConflict(err) || attempt >= purgeConflictAttempts || ctx.Err() != nil {
			return err
		}
		s.log().Debug("a purge step conflicted with a writer; trying again", "attempt", attempt, "in", wait.String())
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait/2 + time.Duration(mrand.Int64N(int64(wait)))/2):
		}
		wait = min(2*wait, time.Second)
	}
}

// purgeConflictAttempts bounds the retries of one purge step.
const purgeConflictAttempts = 30

func (s *Store) purgeBatch(ctx context.Context, w *writeTx, o changes.PurgeOptions) (changes.PurgeBatchResult, error) {
	coll := s.wc()
	sctx := w.ctx(ctx)
	horizon, err := counter(sctx, coll, changes.DocPurgeHorizon)
	if err != nil {
		return changes.PurgeBatchResult{}, w.readFail(ctx, err)
	}
	type hit struct {
		ID       bson.ObjectID `bson:"_id"`
		Position int64         `bson:"position"`
	}
	find := func(filter bson.D, limit int64) ([]hit, error) {
		opts := options.Find().SetSort(purgeSort).SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "position", Value: 1}})
		if limit > 0 {
			opts.SetLimit(limit)
		}
		cur, err := coll.Find(sctx, filter, opts)
		if err != nil {
			return nil, err
		}
		var out []hit
		err = cur.All(sctx, &out)
		return out, err
	}
	// One entry past the batch tells whether the batch ends inside a
	// position: then the entries at that position are left for the next
	// batch, unless they are the whole batch, when all of them are taken.
	hits, err := find(purgeFilter(horizon, o.Retention), int64(o.BatchRows)+1)
	if err != nil {
		return changes.PurgeBatchResult{}, w.fail(ctx, err)
	}
	if len(hits) == 0 {
		if err := w.Commit(ctx); err != nil {
			return changes.PurgeBatchResult{}, err
		}
		return changes.PurgeBatchResult{Horizon: horizon}, nil
	}
	if len(hits) > o.BatchRows {
		top := hits[o.BatchRows-1].Position
		split := hits[o.BatchRows].Position == top
		hits = hits[:o.BatchRows]
		if split {
			cut := len(hits)
			for cut > 0 && hits[cut-1].Position == top {
				cut--
			}
			if cut > 0 {
				hits = hits[:cut]
			} else {
				f := purgeFilter(horizon, o.Retention)
				f[0] = bson.E{Key: "position", Value: top}
				if hits, err = find(f, 0); err != nil {
					return changes.PurgeBatchResult{}, w.fail(ctx, err)
				}
			}
		}
	}
	top := hits[len(hits)-1].Position
	ids := make(bson.A, len(hits))
	for i, h := range hits {
		ids[i] = h.ID
	}
	del, err := coll.DeleteMany(sctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
	if err != nil {
		return changes.PurgeBatchResult{}, w.fail(ctx, err)
	}
	if _, err := coll.UpdateOne(sctx, bk(changes.DocPurgeHorizon), bson.D{{Key: "$set", Value: bson.D{{Key: "data.n", Value: top}}}}); err != nil {
		return changes.PurgeBatchResult{}, w.fail(ctx, err)
	}
	if err := w.Commit(ctx); err != nil {
		return changes.PurgeBatchResult{}, err
	}
	return changes.PurgeBatchResult{Rows: del.DeletedCount, Horizon: top}, nil
}

// PurgeGenerations implements changes.Purger: the oldest generation
// documents whose whole range (to the lowest start of every later one,
// minus one, as Vouch reads it) lies below the horizon, as a prefix. The
// newest is never removed.
func (s *Store) PurgeGenerations(ctx context.Context, owner string, limit time.Duration) (int, error) {
	var n int
	err := s.retryConflict(ctx, func() error {
		w, tctx, cancel, err := s.purgeTx(ctx, owner, limit)
		if err != nil {
			return err
		}
		defer cancel()
		defer w.Rollback(ctx)
		k, err := s.purgeGenerations(tctx, w)
		if err == nil {
			n = k
		}
		return tooSlow(ctx, tctx, err)
	})
	return n, err
}

func (s *Store) purgeGenerations(ctx context.Context, w *writeTx) (int, error) {
	coll := s.wc()
	sctx := w.ctx(ctx)
	horizon, err := counter(sctx, coll, changes.DocPurgeHorizon)
	if err != nil {
		return 0, w.readFail(ctx, err)
	}
	gens, err := readGenerations(sctx, coll)
	if err != nil {
		return 0, w.readFail(ctx, err)
	}
	var drop []string
	for i := range gens {
		later, ok := int64(0), false
		for _, g := range gens[i+1:] {
			if !ok || g.Start < later {
				later, ok = g.Start, true
			}
		}
		if !ok || later-1 >= horizon {
			break
		}
		drop = append(drop, changes.GenerationDoc(gens[i].Number))
	}
	if len(drop) == 0 {
		return 0, nil
	}
	filter := append(generationDocs()[:1], bson.E{Key: "doc_id", Value: bson.D{{Key: "$in", Value: drop}}}, bson.E{Key: "scope", Value: ""})
	if _, err := coll.DeleteMany(sctx, filter); err != nil {
		return 0, w.fail(ctx, err)
	}
	if err := w.Commit(ctx); err != nil {
		return 0, err
	}
	return len(drop), nil
}
