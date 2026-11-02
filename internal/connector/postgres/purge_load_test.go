package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// timedPurger records how long every purge step took.
type timedPurger struct {
	changes.Purger
	mu    sync.Mutex
	steps []time.Duration
}

func (p *timedPurger) PurgeBatch(ctx context.Context, owner string, o changes.PurgeOptions) (changes.PurgeBatchResult, error) {
	began := time.Now()
	r, err := p.Purger.PurgeBatch(ctx, owner, o)
	p.mu.Lock()
	p.steps = append(p.steps, time.Since(began))
	p.mu.Unlock()
	return r, err
}

// lockWatch samples pg_stat_activity and reports the longest any backend
// whose statement names appTable (the application's) was seen waiting on a
// lock without a break.
type lockWatch struct {
	mu      sync.Mutex
	longest time.Duration
	culprit string
}

func (w *lockWatch) run(ctx context.Context, db *sql.DB, appTable string) {
	type key struct {
		pid   int
		start time.Time
	}
	since := map[key]time.Time{}
	for ctx.Err() == nil {
		rows, err := db.QueryContext(ctx, `SELECT pid, coalesce(query_start, now()), left(query, 80) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND datname = current_database() AND query LIKE '%' || $1 || '%'`, appTable)
		if err != nil {
			return
		}
		seen := map[key]bool{}
		now := time.Now()
		for rows.Next() {
			var k key
			var q string
			if rows.Scan(&k.pid, &k.start, &q) != nil {
				break
			}
			seen[k] = true
			first, ok := since[k]
			if !ok {
				first = now
				since[k] = now
			}
			w.mu.Lock()
			if d := now.Sub(first); d > w.longest {
				w.longest, w.culprit = d, q
			}
			w.mu.Unlock()
		}
		rows.Close()
		for k := range since {
			if !seen[k] {
				delete(since, k)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// 5M deleted entries are purged while the application writes and the feed
// streams. The application's writes never wait on a lock for as long as a
// second (they touch other tables than the purge, and the sampler would
// see a backend stuck on a lock), each purge transaction stays within
// changes.transactionSeconds, the feed keeps applying the application's
// changes while the purge runs, and when the purge ends the horizon covers
// all of it.
func TestPurgeFiveMillionUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("builds five million entries")
	}
	const (
		deleted = 5_000_000
		live    = 500_000
		chunk   = 500_000
	)
	e := newE2E(t)
	ctx := context.Background()
	counter, err := e.pg.Position(ctx)
	if err != nil {
		t.Fatal(err)
	}
	total := int64(deleted + live)
	// Reserve the positions first, so the feed carries on above them; the
	// rows follow in chunks. One in eleven of the entries is live, spread
	// over the whole range, as live rows of a table that never changes
	// are.
	if _, err := e.su.Exec(fmt.Sprintf(`UPDATE since.since_changes SET data = jsonb_set(data, '{n}', to_jsonb((data->>'n')::bigint + %d))
		WHERE source_table = '~since' AND doc_id IN ('position', 'applied_through')`, total)); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	for from := int64(1); from <= total; from += chunk {
		to := min(from+chunk-1, total)
		if _, err := e.su.Exec(fmt.Sprintf(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, changed_at, deleted)
			SELECT 'bulk', 'k' || g, 'tenant_id:9', 'h:aa', 1, %d + g, %d + g, now() - interval '120 days', g %% 11 <> 0
			FROM generate_series(%d, %d) g`, counter, counter, from, to)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.su.Exec(`ANALYZE since.since_changes`); err != nil {
		t.Fatal(err)
	}
	var nDeleted int
	e.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE deleted AND source_table = 'bulk'`).Scan(&nDeleted)
	t.Logf("built %d deleted and %d live entries in %v", nDeleted, total-int64(nDeleted), time.Since(began).Round(time.Second))

	// The application's churn: updates and inserts on shift_types in
	// short transactions of their own, timed.
	app, err := sql.Open("postgres", DSN(e.dbc))
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	app.SetMaxOpenConns(4)
	churnCtx, stopChurn := context.WithCancel(ctx)
	var (
		wg       sync.WaitGroup
		writes   atomic.Int64
		slowest  atomic.Int64
		churnErr atomic.Value
	)
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; churnCtx.Err() == nil; i++ {
				began := time.Now()
				id := 1000 + w*1_000_000 + i%500
				_, err := app.ExecContext(churnCtx, `INSERT INTO shift_types VALUES (u($1), 42, $2) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name`, id, fmt.Sprint(i))
				if err != nil {
					if churnCtx.Err() == nil {
						churnErr.Store(err)
					}
					return
				}
				writes.Add(1)
				if d := int64(time.Since(began)); d > slowest.Load() {
					slowest.Store(d)
				}
				time.Sleep(30 * time.Millisecond) // about 60 writes a second, well under what the feed applies
			}
		}(w)
	}
	watch := &lockWatch{}
	watchCtx, stopWatch := context.WithCancel(ctx)
	watchDone := make(chan struct{})
	go func() { defer close(watchDone); watch.run(watchCtx, e.su, "shift_types") }()

	// The feed's progress while the purge runs.
	appliedBefore, _ := e.pg.AppliedThrough(ctx)
	writesBefore := writes.Load()
	time.Sleep(500 * time.Millisecond) // the churn is under way

	p := &timedPurger{Purger: e.pg}
	began = time.Now()
	res, err := changes.RunPurge(ctx, p, "e2e", changes.PurgeOptions{Retention: 90 * 24 * time.Hour, BatchRows: 5000, TxLimit: 30 * time.Second}, nil, nil)
	took := time.Since(began)
	writesDuring := writes.Load() - writesBefore
	appliedDuring, _ := e.pg.AppliedThrough(ctx)
	stopChurn()
	wg.Wait()
	stopWatch()
	<-watchDone
	if err != nil {
		t.Fatal(err)
	}
	if v := churnErr.Load(); v != nil {
		t.Fatalf("the application's write failed: %v", v)
	}

	var worst, sum time.Duration
	for _, d := range p.steps {
		sum += d
		worst = max(worst, d)
	}
	t.Logf("purged %d rows in %d batches in %v (batch mean %v, worst %v); the application made %d writes meanwhile, the slowest took %v; the longest lock wait seen was %v; applied_through moved %d -> %d",
		res.Rows, res.Batches, took.Round(time.Second), (sum / time.Duration(len(p.steps))).Round(time.Millisecond), worst.Round(time.Millisecond),
		writesDuring, time.Duration(slowest.Load()).Round(time.Millisecond), watch.longest.Round(time.Millisecond), appliedBefore, appliedDuring)

	if res.Rows != int64(nDeleted) {
		t.Errorf("purged %d rows, want %d", res.Rows, nDeleted)
	}
	if n := entryCount(t, e.su, `source_table = 'bulk' AND deleted`); n != 0 {
		t.Errorf("%d deleted entries left", n)
	}
	if n := entryCount(t, e.su, `source_table = 'bulk' AND NOT deleted`); n != int(total)-nDeleted {
		t.Errorf("live entries: %d, want %d (never purged)", n, int(total)-nDeleted)
	}
	if watch.longest >= time.Second {
		t.Errorf("an application write waited %v on a lock (%s)", watch.longest, watch.culprit)
	}
	if worst >= 30*time.Second {
		t.Errorf("a purge transaction took %v, over the 30 s budget", worst)
	}
	if writesDuring == 0 {
		t.Error("the application made no write during the purge")
	}
	// The feed kept streaming: the application's changes were applied
	// during the purge, not after it.
	if moved := appliedDuring - appliedBefore; moved < writesDuring/2 {
		t.Errorf("applied_through moved %d positions during the purge for %d application writes: the feed stalled", moved, writesDuring)
	}
	if h, _ := e.pg.PurgeHorizon(ctx); h != res.Horizon || h < counter+total-int64(11) {
		t.Errorf("horizon = %d (result %d), want within the last live entries of %d", h, res.Horizon, counter+total)
	}
	e.settle()
}
