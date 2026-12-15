package sqlserver

// The SQL Server side of the rebuild (package rebuild,
// docs/design/sqlserver.md section 5): the scanner, which reads every page
// in a short snapshot of its own, and the feed running a rebuild or a purge
// under its lease, on its own or for `since rebuild` and `since purge`.

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/feedcore"
	"github.com/since-sync/since/internal/changes/rebuild"
)

var _ rebuild.Scanner = ctScanner{}

// ctScanner reads the synced tables for a rebuild. Pages follow SQL
// Server's key order, which for uniqueidentifier is not the text order;
// the rebuild only hands the last key back, never compares it.
type ctScanner struct{ f *Feed }

// ScanTable implements rebuild.Scanner: one page in key order after the
// key after points at, in a SNAPSHOT transaction of its own, so the scan
// never blocks application writers or is blocked by them.
func (s ctScanner) ScanTable(ctx context.Context, table string, after *string, limit int) ([]rebuild.Row, string, bool, error) {
	if s.f.beforePage != nil {
		s.f.beforePage()
	}
	rows, err := s.f.src.scan(ctx, table, after, limit)
	if err != nil || len(rows) == 0 {
		return nil, "", false, err
	}
	return rows, rows[len(rows)-1].Key, len(rows) == limit, nil
}

// Exists implements rebuild.Scanner.
func (s ctScanner) Exists(ctx context.Context, table string, keys []string) (map[string]bool, error) {
	return s.f.src.exists(ctx, table, keys)
}

// rebuilder is the rebuild over this feed's scanner and applier,
// reporting its writes to the feed's progress.
func (f *Feed) rebuilder() *rebuild.Rebuilder {
	return rebuild.New(f.cfg, f.tables, f.applier, ctScanner{f}, rebuild.Options{
		BatchRows:     f.cfg.Changes.BatchRows,
		ProbeRows:     f.cfg.Changes.ProbeRows,
		RemovedTables: f.cfg.Changes.RemovedTables,
		Log:           f.log,
		WarnReason:    historyLostReason,
		Written:       f.progress.RebuildWrote,
	})
}

// runRebuild rebuilds since_changes under the lease the feed holds, with
// reason when no rebuild is marked. The current version is read first
// (design 5, step 1): every row the scan reads is in a state at least that
// new, so once the rebuild has finished, each table it rebuilt is read
// from its own minimum valid version when that is past the poll's start
// but not past this version (Feed.floors). The polls resume from the
// recorded position, and the overlap writes nothing for equal rows.
func (f *Feed) runRebuild(ctx context.Context, reason string) (rebuild.Result, error) {
	t0, _, ok, err := f.src.current(ctx)
	if err != nil {
		return rebuild.Result{}, err
	}
	if !ok {
		return rebuild.Result{}, &feedcore.SetupError{Err: errChangeTrackingOff}
	}
	mark, err := rebuild.ReadMark(ctx, f.side)
	if err != nil {
		return rebuild.Result{}, err
	}
	tables := f.order
	if mark != nil && len(mark.Tables) > 0 {
		tables = mark.Tables
	}
	// The minimum valid versions as the scan starts: a TRUNCATE before
	// this point is covered by the scan, one after it moves them again,
	// which the polls see (Feed.minSeen).
	seen, err := f.minValids(ctx, tables)
	if err != nil {
		return rebuild.Result{}, err
	}
	f.progress.RebuildStarted(time.Now())
	res, err := f.rebuilder().Run(ctx, f.side, reason, f.cfg.Hash(f.tables))
	f.progress.RebuildEnded(res)
	if err == nil {
		for _, t := range tables {
			if _, ok := f.cfg.Tables[t]; ok {
				f.floors[t] = max(f.floors[t], t0)
			}
		}
		maps.Copy(f.minSeen, seen)
	}
	return res, err
}

// minValids reads, in one snapshot, the minimum valid version of each of
// tables that Change Tracking tracks.
func (f *Feed) minValids(ctx context.Context, tables []string) (map[string]int64, error) {
	snap, err := f.src.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer snap.rollback()
	out := map[string]int64{}
	for _, t := range tables {
		if _, ok := f.cfg.Tables[t]; !ok {
			continue
		}
		mv, ok, err := snap.minValid(ctx, t)
		if err != nil {
			return nil, err
		}
		if ok {
			out[t] = mv
		}
	}
	return out, snap.commit()
}

// Rebuild reports the rebuild of since_changes for the metrics: running,
// its start, and the entries every rebuild of this process wrote.
func (f *Feed) Rebuild() (running bool, startedAt time.Time, written int64) {
	return f.progress.Rebuild()
}

// holdForCommand takes the lease for `since rebuild` or `since purge`,
// keeps it renewed while fn runs, and releases it after. cause is the
// cause the new generation is logged with. waiting is returned when ctx
// ends while the lease is still awaited; nil returns the wait's own error.
func (f *Feed) holdForCommand(ctx context.Context, cause string, waiting error, fn func(ctx context.Context) error) error {
	if f.side == nil {
		return errors.New("the feed does not write since_changes")
	}
	if f.metaErr != nil {
		return f.metaErr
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

// feedFor is a feed on this connector's database writing since_changes
// through store as owner, for `since rebuild` and `since purge`: they take
// the writer lease as serve does, so the fence and the generation rules of
// every other write hold, and a running serve makes them wait.
func (c *Connector) feedFor(store changes.Store, owner string, log *slog.Logger) (*Feed, error) {
	if c.poll == nil {
		return nil, errors.New("the SQL Server connector has no connection")
	}
	f := NewFeed(c.poll, c.cfg, c.tables, log)
	f.WriteChanges(store, owner)
	return f, nil
}

// RebuildChanges runs `since rebuild` on this connector's database.
func (c *Connector) RebuildChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (rebuild.Result, error) {
	f, err := c.feedFor(store, owner, log)
	if err != nil {
		return rebuild.Result{}, err
	}
	return f.RebuildNow(ctx)
}

// PurgeChanges runs `since purge` on this connector's database.
func (c *Connector) PurgeChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (changes.PurgeResult, error) {
	f, err := c.feedFor(store, owner, log)
	if err != nil {
		return changes.PurgeResult{}, err
	}
	return f.PurgeNow(ctx)
}

// ConfigChanges says what the next start of serve rebuilds because of the
// configuration (feedcore.ConfigChanges); it changes nothing.
func (c *Connector) ConfigChanges(ctx context.Context) ([]string, error) {
	if c.store == nil {
		return nil, errors.New("the SQL Server connector has no connection")
	}
	return feedcore.ConfigChanges(ctx, c.ChangeStore(c.cfg.Changes.Lease()), c.cfg, c.cfg.Hash(c.tables))
}
