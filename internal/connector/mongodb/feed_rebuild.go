package mongodb

// This file is the MongoDB side of the rebuild (package rebuild,
// docs/design/mongodb.md section 5): the scanner, which reads every page
// as a snapshot at T0, the stream position the rebuild resumes from, and
// the feed running a rebuild or a purge under its lease, on its own or
// for `since rebuild` and `since purge`.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/feedcore"
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
)

var _ rebuild.Scanner = (*scanner)(nil)

// scanner reads the synced collections for a rebuild. Every page is a
// snapshot read at at (T0): the database as of the stream position the
// rebuild resumes from, so scan and replay meet exactly. Once the rebuild
// outlasts the snapshot history window, pages are read at the current
// majority point instead (late); the replay from T0 still covers every
// change after it.
type scanner struct {
	f    *Feed
	at   bson.Timestamp
	late bool
}

// session starts the snapshot session a page is read in.
func (s *scanner) session() (*mongo.Session, error) {
	so := options.Session().SetSnapshot(true)
	if !s.late && !s.at.IsZero() {
		so.SetSnapshotTime(s.at)
	}
	return s.f.db.Client().StartSession(so)
}

// read runs fn in a page's snapshot session, falling back to the current
// majority point once T0 has left the history window (logged once).
func (s *scanner) read(ctx context.Context, fn func(ctx context.Context) error) error {
	for {
		sess, err := s.session()
		if err != nil {
			return err
		}
		err = fn(mongo.NewSessionContext(ctx, sess))
		sess.EndSession(context.WithoutCancel(ctx))
		if err == nil || s.late || !snapshotGone(err) {
			return err
		}
		s.late = true
		s.f.snapshotWarning("the rebuild outlasted the server's snapshot history window: its pages are read at the current majority point from now on, and the stream still resumes from where the rebuild started",
			"from", fmt.Sprint(s.at))
	}
}

// ScanTable implements rebuild.Scanner: one page of the collection in _id
// order after the key after points at, as a snapshot read at T0. On the
// first page it checks, with the lowest and the highest _id, that every
// document has the collection's _id type (decision 6): BSON orders types
// apart, so both ends of one type mean no other type is there.
func (s *scanner) ScanTable(ctx context.Context, table string, after *string, limit int) ([]rebuild.Row, string, bool, error) {
	f := s.f
	if f.beforePage != nil {
		f.beforePage()
	}
	idType := f.ids[table]
	filter := bson.D{}
	if after != nil {
		id, err := bsonval.ParseKey(idType, *after)
		if err != nil {
			return nil, "", false, fmt.Errorf("collection %s: resume key %q: %w", table, *after, err)
		}
		filter = bson.D{{Key: "_id", Value: bson.D{{Key: "$gt", Value: id}}}}
	}
	coll := f.db.Collection(table)
	var rows []rebuild.Row
	var last string
	err := s.read(ctx, func(ctx context.Context) error {
		rows, last = nil, ""
		if after == nil {
			for _, dir := range []int{1, -1} {
				raw, err := coll.FindOne(ctx, bson.D{}, options.FindOne().SetSort(bson.D{{Key: "_id", Value: dir}}).SetProjection(bson.D{{Key: "_id", Value: 1}})).Raw()
				if errors.Is(err, mongo.ErrNoDocuments) {
					return nil
				}
				if err != nil {
					return err
				}
				if got := raw.Lookup("_id").Type; got != idBSONType(idType) {
					return fmt.Errorf("collection %s: a document's _id is of type %s, the collection's is %s; one _id type per collection is supported", table, got, idType)
				}
			}
		}
		opts := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(limit))
		if p := f.projection(table); len(p) > 0 {
			opts.SetProjection(p)
		}
		cur, err := coll.Find(ctx, filter, opts)
		if err != nil {
			return err
		}
		defer cur.Close(context.WithoutCancel(ctx))
		for cur.Next(ctx) {
			doc := make(bson.Raw, len(cur.Current))
			copy(doc, cur.Current)
			id := doc.Lookup("_id")
			if id.Type != idBSONType(idType) {
				return fmt.Errorf("collection %s: a document's _id is of type %s, the collection's is %s; one _id type per collection is supported", table, id.Type, idType)
			}
			key, err := bsonval.KeyText(id)
			if err != nil {
				return fmt.Errorf("collection %s: %w", table, err)
			}
			rows = append(rows, rebuild.Row{Key: key, Values: f.rowOf(table, doc)})
			last = key
		}
		return cur.Err()
	})
	if err != nil {
		return nil, "", false, err
	}
	return rows, last, len(rows) == limit, nil
}

// Exists implements rebuild.Scanner: one query for the keys, reading only
// _id, at the current majority point. A key that does not convert to the
// collection's _id type does not exist.
func (s *scanner) Exists(ctx context.Context, table string, keys []string) (map[string]bool, error) {
	f := s.f
	out := make(map[string]bool, len(keys))
	ids := bson.A{}
	for _, k := range keys {
		if id, err := bsonval.ParseKey(f.ids[table], k); err == nil {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return out, nil
	}
	cur, err := f.db.Collection(table).Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}, options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, err
	}
	defer cur.Close(context.WithoutCancel(ctx))
	for cur.Next(ctx) {
		if key, err := bsonval.KeyText(cur.Current.Lookup("_id")); err == nil {
			out[key] = true
		}
	}
	return out, cur.Err()
}

// rebuilder is the rebuild over this feed's scanner and applier,
// reporting its writes to the feed's progress.
func (f *Feed) rebuilder() *rebuild.Rebuilder {
	return rebuild.New(f.cfg, f.cat.tables, f.applier, f.scan, rebuild.Options{
		BatchRows:     f.cfg.Changes.BatchRows,
		ProbeRows:     f.cfg.Changes.ProbeRows,
		RemovedTables: f.cfg.Changes.RemovedTables,
		Log:           f.log,
		Written:       f.progress.RebuildWrote,
	})
}

// runRebuild rebuilds since_changes under the lease the feed holds, with
// reason when no rebuild is marked. T0 is the cluster time of the mark's
// feed position (the position the stream resumes from); with none (`since
// rebuild` with no mark), a new stream's post-batch token: the recorded
// feed position is at or before it, so the replay covers what follows.
func (f *Feed) runRebuild(ctx context.Context, reason string) (rebuild.Result, error) {
	f.scan = &scanner{f: f}
	mark, err := rebuild.ReadMark(ctx, f.side)
	if err != nil {
		return rebuild.Result{}, err
	}
	from := ""
	if mark != nil {
		from = mark.From
	}
	if from == "" {
		if from, err = f.freshToken(ctx); err != nil {
			return rebuild.Result{}, err
		}
	}
	if f.scan.at, err = tokenTime(from); err != nil {
		return rebuild.Result{}, err
	}
	f.progress.RebuildStarted(time.Now())
	res, err := f.rebuilder().Run(ctx, f.side, reason, f.cfg.Hash(f.cat.tables))
	f.progress.RebuildEnded(res)
	return res, err
}

// lastRebuild is what the last rebuild of this process did.
func (f *Feed) lastRebuild() rebuild.Result { return f.progress.LastRebuild() }

// Rebuild reports the rebuild of since_changes for the metrics: running,
// its start, and the entries every rebuild of this process wrote.
func (f *Feed) Rebuild() (running bool, startedAt time.Time, written int64) {
	return f.progress.Rebuild()
}

// holdForCommand takes the lease for `since rebuild` or `since purge`,
// keeps it renewed while fn runs, and releases it after. cause is the
// cause the new generation is logged with ("" for none). waiting is
// returned when ctx ends while the lease is still awaited; nil returns
// the wait's own error.
func (f *Feed) holdForCommand(ctx context.Context, cause string, waiting error, fn func(ctx context.Context) error) error {
	if f.side == nil {
		return errors.New("the feed does not write since_changes")
	}
	if f.db == nil {
		return errors.New("the MongoDB catalog has no connection")
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	f.side.NextCause(cause)
	if err := f.side.Hold(ctx); err != nil {
		if ctx.Err() != nil && waiting != nil {
			return waiting
		}
		return err
	}
	defer f.side.Release()
	kctx, stopKeep := context.WithCancel(ctx)
	defer stopKeep()
	f.side.Attach(stop)
	defer f.side.Attach(nil)
	go f.side.Keep(kctx)
	err := fn(ctx)
	if cause := context.Cause(ctx); errors.Is(cause, changes.ErrLeaseLost) {
		err = cause
	}
	return err
}

// RebuildNow is `since rebuild`: it takes the writer lease (waiting while
// another instance holds it), rebuilds since_changes and releases it.
func (f *Feed) RebuildNow(ctx context.Context) (rebuild.Result, error) {
	var res rebuild.Result
	err := f.holdForCommand(ctx, feedcore.CauseOperatorRebuild, rebuild.ErrInterruptedWaitingForLease, func(ctx context.Context) error {
		var err error
		res, err = f.runRebuild(ctx, changes.RebuildOnDemand)
		return err
	})
	return res, err
}

// PurgeNow is `since purge`: one purge pass under the writer lease.
func (f *Feed) PurgeNow(ctx context.Context) (changes.PurgeResult, error) {
	var res changes.PurgeResult
	err := f.holdForCommand(ctx, feedcore.CauseOperatorPurge, nil, func(ctx context.Context) error {
		var err error
		res, err = f.side.Purge(ctx, f.cfg.Changes, f.Observe)
		return err
	})
	return res, err
}

// feed is a feed over the connector's catalog writing through store.
func (c *Connector) feed(store changes.Store, owner string, log *slog.Logger) (*Feed, error) {
	if c.conn == nil {
		return nil, errors.New("the MongoDB catalog has no connection")
	}
	f := NewFeed(c.Catalog, c.conn.cfg, log)
	f.WriteChanges(store, owner)
	return f, nil
}

// RebuildChanges runs `since rebuild` on this connector's database.
func (c *Connector) RebuildChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (rebuild.Result, error) {
	f, err := c.feed(store, owner, log)
	if err != nil {
		return rebuild.Result{}, err
	}
	return f.RebuildNow(ctx)
}

// PurgeChanges runs `since purge` on this connector's database.
func (c *Connector) PurgeChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (changes.PurgeResult, error) {
	f, err := c.feed(store, owner, log)
	if err != nil {
		return changes.PurgeResult{}, err
	}
	return f.PurgeNow(ctx)
}

// ConfigChanges says what the next start of serve rebuilds because of the
// configuration (feedcore.ConfigChanges); it changes nothing.
func (c *Connector) ConfigChanges(ctx context.Context) ([]string, error) {
	if c.conn == nil {
		return nil, errors.New("the MongoDB catalog has no connection")
	}
	cfg := c.conn.cfg
	return feedcore.ConfigChanges(ctx, c.ChangeStore(cfg.Changes.Lease()), cfg, cfg.Hash(c.tables))
}
