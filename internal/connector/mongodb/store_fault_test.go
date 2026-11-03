//go:build mongo

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// A writer that dies inside a write transaction holds the lease document
// until the server aborts the transaction, after
// transactionLifetimeLimitSeconds (design 3.5): a standby that may not end
// the session waits that long, however short the lease.
func TestStoreTakeoverWaitsForTheTransactionLifetime(t *testing.T) {
	admin := mongotest.Client(t, "")
	ctx := context.Background()
	adminDB := admin.Database("admin")
	var old struct {
		Limit int32 `bson:"transactionLifetimeLimitSeconds"`
	}
	if err := adminDB.RunCommand(ctx, bson.D{{Key: "getParameter", Value: 1}, {Key: "transactionLifetimeLimitSeconds", Value: 1}}).Decode(&old); err != nil {
		t.Fatal(err)
	}
	set := func(n int32) {
		if err := adminDB.RunCommand(context.Background(), bson.D{{Key: "setParameter", Value: 1}, {Key: "transactionLifetimeLimitSeconds", Value: n}}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	set(5)
	t.Cleanup(func() { set(old.Limit) })

	name := setUpDatabase(t, admin, true)
	const ttl = time.Second
	a, b := openStore(t, name, ttl), openStore(t, name, ttl)
	b.killIdle = false
	mustAcquire(t, a, "a", ttl)
	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	if _, _, err := tx.NextPositions(ctx, 3); err != nil {
		t.Fatal(err)
	}
	// a dies here: nothing more is sent on its transaction.
	var took time.Duration
	for {
		_, ok, err := b.Acquire(ctx, "b", ttl)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			took = time.Since(began)
			break
		}
		if time.Since(began) > 30*time.Second {
			t.Fatal("b never acquired the lease")
		}
		time.Sleep(200 * time.Millisecond)
	}
	if took < 4*time.Second {
		t.Errorf("b acquired after %v, before the transaction lifetime of 5 s", took)
	}
	t.Logf("takeover after %v with a lease of %v and a transaction lifetime of 5 s", took.Round(100*time.Millisecond), ttl)
	if err := tx.Commit(ctx); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("a's late commit = %v, want ErrLeaseLost", err)
	}
	if pos, err := b.Position(ctx); err != nil || pos != 0 {
		t.Errorf("position %d %v: a's positions never committed", pos, err)
	}
}

// The standby ends a dead writer's session only once its transaction has
// been idle for a whole lease, never a writer that keeps working.
func TestStoreTakeoverEndsOnlyAnIdleWriter(t *testing.T) {
	admin := mongotest.Client(t, "")
	ctx := context.Background()
	name := setUpDatabase(t, admin, true)
	const ttl = time.Second
	a, b := openStore(t, name, ttl), openStore(t, name, ttl)
	mustAcquire(t, a, "a", ttl)
	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// A live writer: it extends every 400 ms while the standby asks.
	for end := time.Now().Add(3 * ttl); time.Now().Before(end); {
		time.Sleep(400 * time.Millisecond)
		if err := tx.Extend(ctx); err != nil {
			t.Fatalf("extend: %v", err)
		}
		if _, ok, err := b.Acquire(ctx, "b", ttl); err != nil || ok {
			t.Fatalf("the standby acquired a working writer's lease: %v %v", ok, err)
		}
	}
	// Then it dies: within a lease and a little, the standby takes over.
	died := time.Now()
	for {
		if _, ok, err := b.Acquire(ctx, "b", ttl); err != nil {
			t.Fatal(err)
		} else if ok {
			break
		}
		if time.Since(died) > 10*time.Second {
			t.Fatal("the standby never took over")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if took := time.Since(died); took < ttl {
		t.Errorf("took over after %v, before the writer was idle for a lease", took)
	}
	if err := tx.Commit(ctx); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("the dead writer's late commit = %v, want ErrLeaseLost", err)
	}
}

// Two Since deployments on one cluster, each syncing its own database:
// a standby of one ends only its own deployment's dead writer, never the
// other's idle writer, however long that one has been idle.
func TestStoreTakeoverStaysInItsDatabase(t *testing.T) {
	admin := mongotest.Client(t, "")
	ctx := context.Background()
	other := setUpDatabase(t, admin, true)
	name := setUpDatabase(t, admin, true)
	// The other deployment's writer holds a long lease and sits idle in a
	// write transaction, as a live writer between statements does.
	o := openStore(t, other, time.Minute)
	mustAcquire(t, o, "o", time.Minute)
	otx, err := o.Begin(ctx, "o")
	if err != nil {
		t.Fatal(err)
	}
	defer otx.Rollback(ctx)
	if _, _, err := otx.NextPositions(ctx, 1); err != nil {
		t.Fatal(err)
	}

	const ttl = time.Second
	a, b := openStore(t, name, ttl), openStore(t, name, ttl)
	mustAcquire(t, a, "a", ttl)
	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// a dies here; b takes over once a has been idle for a lease.
	died := time.Now()
	for {
		if _, ok, err := b.Acquire(ctx, "b", ttl); err != nil {
			t.Fatal(err)
		} else if ok {
			break
		}
		if time.Since(died) > 10*time.Second {
			t.Fatal("the standby never took over")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := otx.Commit(ctx); err != nil {
		t.Errorf("the other deployment's idle writer was ended: commit = %v", err)
	}
}

// A TransientTransactionError on the counter increment fails the whole
// transaction; the replay takes the positions again from the counter as
// committed, so none is handed out twice and none is skipped.
func TestStoreTransientErrorOnTheCounter(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	admin := mongotest.Client(t, "")
	inTx(t, s, func(tx changes.WriteTx) error { _, _, err := tx.NextPositions(ctx, 3); return err })

	mongotest.FailPoint(t, admin, bson.D{{Key: "times", Value: 1}}, bson.D{
		{Key: "failCommands", Value: bson.A{"findAndModify"}},
		{Key: "errorCode", Value: codeWriteConflict},
		{Key: "errorLabels", Value: bson.A{"TransientTransactionError"}},
	})
	tx, err := s.Begin(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.NextPositions(ctx, 5); err == nil || errors.Is(err, changes.ErrLeaseLost) {
		t.Fatalf("NextPositions under the fail point = %v, want a failed batch", err)
	}
	if err := tx.Commit(ctx); err == nil {
		t.Fatal("the failed transaction committed")
	}
	var first, last int64
	inTx(t, s, func(tx changes.WriteTx) error {
		var err error
		first, last, err = tx.NextPositions(ctx, 5)
		return err
	})
	if first != 4 || last != 8 {
		t.Errorf("replay = %d..%d, want 4..8", first, last)
	}
	if pos, err := s.Position(ctx); err != nil || pos != 8 {
		t.Errorf("position %d %v, want 8", pos, err)
	}
}

// The single counter under load (design 11.1): write transactions per
// second, each reserving positions, writing their entries and moving
// applied_through and the feed position with w: majority, as the applier
// does, first from one writer, then from four goroutines sharing the lease
// (each failed batch is replayed, as the applier would). Every position is
// handed out exactly once.
func TestStoreCounterLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("load test")
	}
	s, _ := entryStore(t)
	ctx := context.Background()
	const rows = 5
	write := func(n int64) (first, last int64, err error) {
		tx, err := s.Begin(ctx, "w")
		if err != nil {
			return 0, 0, err
		}
		defer tx.Rollback(ctx)
		if first, last, err = tx.NextPositions(ctx, rows); err != nil {
			return 0, 0, err
		}
		list := make([]changes.Entry, rows)
		for i := range list {
			list[i] = changes.Entry{SourceTable: "t", DocID: fmt.Sprintf("d%d.%d", n, i), Scope: "*", Version: strp("h:00"),
				Edits: 1, Position: first + int64(i), Txn: first, ChangedAt: at}
		}
		if err = tx.Upsert(ctx, list); err != nil {
			return 0, 0, err
		}
		if err = tx.SetAppliedThrough(ctx, last); err != nil {
			return 0, 0, err
		}
		if err = tx.SetFeedPosition(ctx, testToken); err != nil {
			return 0, 0, err
		}
		return first, last, tx.Commit(ctx)
	}

	for _, workers := range []int{1, 4} {
		var (
			mu      sync.Mutex
			ranges  [][2]int64
			failed  int
			counter int64
		)
		const span = 3 * time.Second
		began := time.Now()
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Since(began) < span {
					mu.Lock()
					counter++
					n := counter
					mu.Unlock()
					first, last, err := write(n)
					mu.Lock()
					if err != nil {
						failed++
					} else {
						ranges = append(ranges, [2]int64{first, last})
					}
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		took := time.Since(began)
		rate := float64(len(ranges)) / took.Seconds()
		t.Logf("%d writer(s): %d transactions in %v, %.0f per second, %d failed batches (replayed)", workers, len(ranges), took.Round(time.Millisecond), rate, failed)
		sort.Slice(ranges, func(i, j int) bool { return ranges[i][0] < ranges[j][0] })
		for i := 1; i < len(ranges); i++ {
			if ranges[i][0] != ranges[i-1][1]+1 {
				t.Fatalf("positions %v then %v: a position was handed out twice or skipped", ranges[i-1], ranges[i])
			}
		}
		if pos, err := s.Position(ctx); err != nil || pos != ranges[len(ranges)-1][1] {
			t.Fatalf("counter %d %v, last committed %d", pos, err, ranges[len(ranges)-1][1])
		}
		if workers == 1 && rate < 50 {
			t.Errorf("%.0f write transactions per second; the Postgres applier does 125 to 250", rate)
		}
	}
}
