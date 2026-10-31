package postgres

// This file is the Postgres side of the rebuild (package rebuild,
// docs/design/since-changes.md section 6): the scanner on the reader, and
// the feed running a rebuild under its lease, before streaming resumes or
// on demand (`since rebuild`).

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
)

var _ rebuild.Scanner = (*Reader)(nil)

// ScanTable implements rebuild.Scanner: one keyset page of the whole
// table, in primary key order, with no scope filter (a scopeFk child is
// read whether or not its parent exists). Each page is a single statement
// on the pool, so under READ COMMITTED it holds its snapshot only while
// it runs; no transaction spans pages. Values come through pgtext, as the
// feed's do, so a row's version is the one the feed computes.
func (r *Reader) ScanTable(ctx context.Context, table string, after *string, limit int) ([]rebuild.Row, string, bool, error) {
	page, last, more, err := r.page(ctx, table, false, nil, nil, after, limit)
	if err != nil {
		return nil, "", false, err
	}
	out := make([]rebuild.Row, len(page))
	for i, row := range page {
		out[i] = rebuild.Row{Key: row.Key, Values: row.Values}
	}
	return out, last, more, nil
}

// Exists implements rebuild.Scanner. It reads only the key columns, in one
// statement for all of keys (the caller sizes the batch with
// changes.probeRows). A key that cannot belong to the table (another
// number of parts, or a value the key column's type refuses) does not
// exist.
func (r *Reader) Exists(ctx context.Context, table string, keys []string) (map[string]bool, error) {
	info, ok := r.tables[table]
	if !ok || len(info.PrimaryKey) == 0 {
		return nil, fmt.Errorf("table %q is not configured with a primary key", table)
	}
	out := make(map[string]bool, len(keys))
	var fit []string
	for _, k := range keys {
		if len(connector.SplitKey(k)) == len(info.PrimaryKey) {
			fit = append(fit, k)
		}
	}
	if len(fit) == 0 {
		return out, nil
	}
	if err := r.exists(ctx, table, fit, out); err != nil {
		return nil, err
	}
	return out, nil
}

// exists looks up a batch of keys and adds those found to out. A chunk
// with a key the column's type refuses is looked up a key at a time, so
// the others are still found.
func (r *Reader) exists(ctx context.Context, table string, keys []string, out map[string]bool) error {
	info := r.tables[table]
	where, args := keysWhere(info, keys)
	r.probeMu.Lock()
	if r.probed == nil {
		r.probed = map[string]int{}
	}
	r.probed[table]++
	r.probeMu.Unlock()
	rows, err := r.db.QueryContext(ctx, "SELECT "+r.textList(table, info.PrimaryKey, "")+" FROM "+r.qualified(table)+" WHERE "+where, args...)
	if keyCannotMatch(err) {
		if len(keys) == 1 {
			return nil
		}
		for _, k := range keys {
			if err := r.exists(ctx, table, []string{k}, out); err != nil {
				return err
			}
		}
		return nil
	}
	if err != nil {
		return redact(err)
	}
	defer rows.Close()
	dest := make([]any, len(info.PrimaryKey))
	ptrs := make([]any, len(dest))
	for i := range dest {
		ptrs[i] = &dest[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		parts := make([]string, len(dest))
		for i, col := range info.PrimaryKey {
			v, err := decodeScanned(dest[i], info.Columns[col])
			if err != nil {
				return fmt.Errorf("%s.%s: %w", table, col, err)
			}
			parts[i] = asText(v)
		}
		out[connector.JoinKey(parts)] = true
	}
	return rows.Err()
}

// rebuilder is the rebuild over this feed's reader and applier, reporting
// its writes to the feed's progress.
func (f *Feed) rebuilder() *rebuild.Rebuilder {
	return rebuild.New(f.cfg, f.cat.tables, f.applier, f.reader, rebuild.Options{
		BatchRows:     f.cfg.Changes.BatchRows,
		ProbeRows:     f.cfg.Changes.ProbeRows,
		RemovedTables: f.cfg.Changes.RemovedTables,
		Log:           f.log,
		Written:       f.progress.rebuildWrote,
	})
}

// runRebuild rebuilds since_changes under the lease the feed holds, with
// reason when no rebuild is marked. While it runs, the feed's progress
// says so (OldestUnapplied is its start).
func (f *Feed) runRebuild(ctx context.Context, reason string) (rebuild.Result, error) {
	f.progress.rebuildStarted(time.Now())
	res, err := f.rebuilder().Run(ctx, f.side, reason, f.cfg.Hash(f.cat.tables))
	f.progress.rebuildEnded(res)
	return res, err
}

// lastRebuild is what the last rebuild of this process did.
func (f *Feed) lastRebuild() rebuild.Result {
	f.progress.mu.Lock()
	defer f.progress.mu.Unlock()
	return f.progress.lastRebuild
}

// Rebuild reports the rebuild of since_changes: running is true while one
// runs, startedAt is when it started (zero when none runs), and written
// counts the entries every rebuild of this process has written, so it
// only grows. The metrics read it.
func (f *Feed) Rebuild() (running bool, startedAt time.Time, written int64) {
	f.progress.mu.Lock()
	defer f.progress.mu.Unlock()
	return !f.progress.rebuildFrom.IsZero(), f.progress.rebuildFrom, f.progress.rebuildWritten
}

// RebuildNow is `since rebuild`: it takes the writer lease (waiting, with
// a message, while another instance such as a running serve holds it),
// rebuilds since_changes and releases the lease. WriteChanges must have
// been called. A lease lost meanwhile ends it with changes.ErrLeaseLost;
// the progress recorded so far stands, and the next rebuild (or the next
// start of serve) finishes the job.
func (f *Feed) RebuildNow(ctx context.Context) (rebuild.Result, error) {
	if f.side == nil {
		return rebuild.Result{}, errors.New("rebuild: the feed does not write since_changes")
	}
	if err := checkPrimary(ctx, f.cat.db); err != nil {
		return rebuild.Result{}, err
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	if err := f.side.hold(ctx); err != nil {
		if ctx.Err() != nil {
			return rebuild.Result{}, rebuild.ErrInterruptedWaitingForLease
		}
		return rebuild.Result{}, err
	}
	defer f.side.release()
	// The renewal ends before the release, so it never finds the lease it
	// just gave up and reports it lost.
	kctx, stopKeep := context.WithCancel(ctx)
	defer stopKeep()
	f.side.attach(stop)
	defer f.side.attach(nil)
	go f.side.keep(kctx)
	res, err := f.runRebuild(ctx, changes.RebuildOnDemand)
	if cause := context.Cause(ctx); errors.Is(cause, changes.ErrLeaseLost) {
		err = cause
	}
	return res, err
}

// RebuildChanges runs `since rebuild` on this connector's database: the
// store keeps since_changes, owner names this process in the lease.
func (c *Connector) RebuildChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (rebuild.Result, error) {
	f := NewFeed(c.Catalog, c.cfg, c.db, c.Reader, nil, log)
	f.WriteChanges(store, owner)
	return f.RebuildNow(ctx)
}

// rebuildReason is the rebuild a session must run before it streams: the
// mark's reason, empty when none is marked. A configuration change has
// marked its own rebuild by the time this is asked (changesStart).
func rebuildReason(mark *rebuildMark) string {
	if mark != nil {
		return mark.Reason
	}
	return ""
}

// ConfigChanges says, in plain lines, what the next start of serve will
// rebuild in since_changes because of the configuration: tables added to
// it or changed in it (their rows are written at new positions, so every
// device receives them on its next pull), and tables no longer configured
// that still have entries (marked deleted when changes.removedTables is
// delete, left alone when it is keep). It reads since_changes and changes
// nothing; a database where since_changes is not set up yet has nothing to
// say.
func (c *Connector) ConfigChanges(ctx context.Context) ([]string, error) {
	store := c.ChangeStore(c.cfg.Changes.Lease())
	rtx, err := store.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer rtx.Rollback(context.WithoutCancel(ctx))
	var stored map[string]string
	haveStored := false
	if data, ok, err := rtx.Get(ctx, changes.DocConfigHash); errors.Is(err, changes.ErrNotSetUp) {
		return nil, nil
	} else if err != nil {
		return nil, err
	} else if ok {
		if stored, err = changes.DecodeConfigHash(data); err != nil {
			return nil, err
		}
		haveStored = true
	}
	live, err := rtx.LiveTables(ctx, c.cfg.TableNames())
	if err != nil {
		return nil, err
	}
	var lines []string
	if haveStored {
		now := c.cfg.Hash(c.Catalog.tables)
		changed, _ := config.ChangedTables(stored, now)
		for _, t := range changed {
			if _, had := stored[t]; !had && stored != nil {
				lines = append(lines, fmt.Sprintf("table %s is new in the configuration: the next start of serve rebuilds it, writing its rows to since_changes at new positions, so every device receives them on its next pull", t))
			} else if stored != nil {
				lines = append(lines, fmt.Sprintf("table %s has a different synced-column or scope configuration than since_changes was written under: the next start of serve rebuilds it, and devices receive what differs", t))
			}
		}
		if stored == nil {
			lines = append(lines, "since_changes was written before configuration hashes were kept: the next start of serve rebuilds every table, and devices receive only what differs")
		}
	}
	for _, t := range live {
		if t.Live == 0 {
			continue
		}
		if c.cfg.Changes.RemovedTables == config.RemovedTablesDelete {
			lines = append(lines, fmt.Sprintf("table %s is no longer configured and has %d live entries: changes.removedTables is %q, so the next start of serve marks them deleted and every device drops its rows of it", t.Table, t.Live, config.RemovedTablesDelete))
		} else {
			lines = append(lines, fmt.Sprintf("table %s is no longer configured and has %d live entries: changes.removedTables is %q, so they stay in since_changes and are not sent (set it to %q to have devices drop the rows)", t.Table, t.Live, config.RemovedTablesKeep, config.RemovedTablesDelete))
		}
	}
	return lines, nil
}
