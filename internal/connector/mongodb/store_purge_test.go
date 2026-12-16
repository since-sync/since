package mongodb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// purgeStore is an entry store holding, at positions 1..10, deleted entries
// changed two days ago, except: position 3 live, position 5 deleted only an
// hour ago, positions 7 and 8 holding three deleted entries each.
func purgeStore(t *testing.T) *Store {
	t.Helper()
	s, _ := entryStore(t)
	ctx := context.Background()
	old, young := time.Now().Add(-48*time.Hour), time.Now().Add(-time.Hour)
	inTx(t, s, func(tx changes.WriteTx) error {
		if _, _, err := tx.NextPositions(ctx, 10); err != nil {
			return err
		}
		var list []changes.Entry
		for p := int64(1); p <= 10; p++ {
			copies := 1
			if p == 7 || p == 8 {
				copies = 3
			}
			for c := range copies {
				e := changes.Entry{SourceTable: "t", DocID: fmt.Sprintf("d%d.%d", p, c), Scope: "*", Edits: 1, Position: p, Txn: p, ChangedAt: old, Deleted: true}
				switch p {
				case 3:
					e.Deleted = false
				case 5:
					e.ChangedAt = young
				}
				list = append(list, e)
			}
		}
		return tx.Upsert(ctx, list)
	})
	return s
}

func remaining(t *testing.T, s *Store) string {
	t.Helper()
	list, err := s.EntriesAfter(context.Background(), 0, 100, 100)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range list {
		out = append(out, e.DocID)
	}
	return strings.Join(out, " ")
}

func TestStorePurgeBatch(t *testing.T) {
	s := purgeStore(t)
	ctx := context.Background()
	o := changes.PurgeOptions{Retention: 24 * time.Hour, BatchRows: 2, TxLimit: 10 * time.Second}
	batch := func(want changes.PurgeBatchResult) {
		t.Helper()
		got, err := s.PurgeBatch(ctx, "w", o)
		if err != nil || got != want {
			t.Fatalf("PurgeBatch = %+v %v, want %+v", got, err, want)
		}
		if h, err := s.PurgeHorizon(ctx); err != nil || h != want.Horizon {
			t.Fatalf("horizon %d %v, want %d", h, err, want.Horizon)
		}
	}
	batch(changes.PurgeBatchResult{Rows: 2, Horizon: 2})
	// 3 is live and 5 too young: 4, then 6 (the batch ends before 7, whose
	// entries it would split).
	batch(changes.PurgeBatchResult{Rows: 2, Horizon: 6})
	// Position 7 alone fills the batch: all three of it go.
	batch(changes.PurgeBatchResult{Rows: 3, Horizon: 7})
	o.BatchRows = 4
	// 8 (three entries) and 9; 10 would make five.
	batch(changes.PurgeBatchResult{Rows: 4, Horizon: 9})
	batch(changes.PurgeBatchResult{Rows: 1, Horizon: 10})
	batch(changes.PurgeBatchResult{Rows: 0, Horizon: 10})
	if got := remaining(t, s); got != "d3.0 d5.0" {
		t.Errorf("left %q, want the live entry and the young one", got)
	}
	if _, err := s.PurgeBatch(ctx, "intruder", o); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("a purge by a non-holder = %v, want ErrLeaseLost", err)
	}
}

// A batch cut off by the time limit is ErrBatchTooSlow and deletes nothing:
// the server's MaxTimeMSExpired, and the limit passing on the client while
// a statement waits. The pass halves the batch and goes on.
func TestStorePurgeTimeLimit(t *testing.T) {
	s := purgeStore(t)
	ctx := context.Background()
	admin := mongotest.Client(t, "")
	o := changes.PurgeOptions{Retention: 24 * time.Hour, BatchRows: 1000, TxLimit: 10 * time.Second}

	mongotest.FailPoint(t, admin, bson.D{{Key: "times", Value: 1}},
		bson.D{{Key: "failCommands", Value: bson.A{"delete"}}, {Key: "errorCode", Value: codeMaxTimeMSExpired}})
	if _, err := s.PurgeBatch(ctx, "w", o); !errors.Is(err, changes.ErrBatchTooSlow) {
		t.Fatalf("PurgeBatch under MaxTimeMSExpired = %v, want ErrBatchTooSlow", err)
	}
	if h, _ := s.PurgeHorizon(ctx); h != 0 || remaining(t, s) == "d3.0 d5.0" {
		t.Fatalf("a batch cut off moved the horizon to %d or deleted entries", h)
	}

	mongotest.FailPoint(t, admin, bson.D{{Key: "times", Value: 1}},
		bson.D{{Key: "failCommands", Value: bson.A{"delete"}}, {Key: "blockConnection", Value: true}, {Key: "blockTimeMS", Value: 1500}})
	o.TxLimit = 500 * time.Millisecond
	if _, err := s.PurgeBatch(ctx, "w", o); !errors.Is(err, changes.ErrBatchTooSlow) {
		t.Fatalf("PurgeBatch past its time limit = %v, want ErrBatchTooSlow", err)
	}
	if h, _ := s.PurgeHorizon(ctx); h != 0 {
		t.Fatalf("horizon %d after a batch cut off", h)
	}

	mongotest.FailPoint(t, admin, bson.D{{Key: "times", Value: 1}},
		bson.D{{Key: "failCommands", Value: bson.A{"delete"}}, {Key: "errorCode", Value: codeMaxTimeMSExpired}})
	o.TxLimit = 10 * time.Second
	var logs bytes.Buffer
	res, err := changes.RunPurge(ctx, s, "w", o, slog.New(slog.NewTextHandler(&logs, nil)), nil)
	if err != nil || res.Rows != 12 || res.Horizon != 10 {
		t.Fatalf("RunPurge = %+v %v", res, err)
	}
	if !strings.Contains(logs.String(), `"batch rows"=500`) {
		t.Errorf("the pass did not halve the batch:\n%s", logs.String())
	}
}

// PurgeGenerations removes the oldest generations whose whole range lies
// below the horizon, as a prefix, never the newest.
func TestStorePurgeGenerations(t *testing.T) {
	s, _ := entryStore(t) // generation 1 starts at 1
	ctx := context.Background()
	writes := func(n int) {
		inTx(t, s, func(tx changes.WriteTx) error { _, _, err := tx.NextPositions(ctx, n); return err })
	}
	writes(10)
	mustAcquire(t, s, "w", time.Minute) // generation 2 starts at 11
	writes(10)
	mustAcquire(t, s, "w", time.Minute) // generation 3 starts at 21
	setHorizon := func(n int64) {
		inTx(t, s, func(tx changes.WriteTx) error {
			return tx.Set(ctx, changes.DocPurgeHorizon, []byte(fmt.Sprintf(`{"n": %d}`, n)))
		})
	}
	for _, c := range []struct {
		horizon int64
		removed int
		left    string
	}{
		{9, 0, "[1 2 3]"},
		{10, 0, "[1 2 3]"},
		{11, 1, "[2 3]"},
		{40, 1, "[3]"},
		{40, 0, "[3]"},
	} {
		setHorizon(c.horizon)
		n, err := s.PurgeGenerations(ctx, "w", 10*time.Second)
		var nums []int64
		gens, _ := s.Generations(ctx)
		for _, g := range gens {
			nums = append(nums, g.Number)
		}
		if err != nil || n != c.removed || fmt.Sprint(nums) != c.left {
			t.Errorf("horizon %d: removed %d %v, left %v; want %d, %s", c.horizon, n, err, nums, c.removed, c.left)
		}
	}
}

// A purge that runs while a writer commits transactions without a pause
// (the feed under load) finishes: its fence conflicts with the writer's are
// retried, nothing is lost, and the horizon covers exactly what was removed.
func TestStorePurgeCompletesUnderContinuousWriters(t *testing.T) {
	s := purgeStore(t)
	ctx := context.Background()
	stop := make(chan struct{})
	done := make(chan error, 1)
	writes := 0
	go func() {
		var werr error
		defer func() { done <- werr }()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			tx, err := s.Begin(ctx, "w")
			if err != nil {
				werr = fmt.Errorf("writer Begin: %w", err)
				return
			}
			first, _, err := tx.NextPositions(ctx, 1)
			if err == nil {
				err = tx.Upsert(ctx, []changes.Entry{{SourceTable: "live", DocID: fmt.Sprintf("l%d", i), Scope: "*", Edits: 1, Position: first, Txn: first, ChangedAt: time.Now()}})
			}
			if err == nil {
				time.Sleep(5 * time.Millisecond) // a writer holds the fence while it works
				err = tx.Commit(ctx)
			} else {
				tx.Rollback(ctx)
			}
			if err != nil {
				werr = fmt.Errorf("writer: %w", err)
				return
			}
			writes++
		}
	}()
	var logs bytes.Buffer
	o := changes.PurgeOptions{Retention: 24 * time.Hour, BatchRows: 2, TxLimit: 10 * time.Second}
	res, err := changes.RunPurge(ctx, s, "w", o, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})), nil)
	close(stop)
	if werr := <-done; werr != nil {
		t.Fatalf("the writer failed: %v\n%s", werr, logs.String())
	}
	if err != nil {
		t.Fatalf("purge under writers: %v\n%s", err, logs.String())
	}
	if res.Rows != 12 || res.Horizon != 10 {
		t.Fatalf("purge removed %d rows, horizon %d, want 12 and 10", res.Rows, res.Horizon)
	}
	if h, _ := s.PurgeHorizon(ctx); h != 10 {
		t.Errorf("stored horizon %d", h)
	}
	if strings.Contains(logs.String(), "level=ERROR") || strings.Contains(logs.String(), "level=WARN") {
		t.Errorf("a retried conflict was logged as a problem:\n%s", logs.String())
	}
	if writes == 0 {
		t.Error("the writer never ran")
	}
}

// A transaction holds the lease document from its fence on, also when the
// fence lands in the same millisecond as the fence before it (the commit of
// the previous transaction). Then the expiry it sets is the value already
// stored, and only the write count makes the update a real one. Without it
// a second transaction passed its own fence beside the first, a few times
// in some hundred, and the two met later as a WriteConflict in the middle
// of a writer's transaction.
func TestStoreFenceHoldsTheLeaseWithinOneMillisecond(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	for i := 0; i < 400; i++ {
		inTx(t, s, func(changes.WriteTx) error { return nil })
		first, err := s.begin(ctx, "w")
		if err != nil {
			t.Fatalf("round %d: %v", i, err)
		}
		second, err := s.begin(ctx, "w")
		if err == nil {
			second.Rollback(ctx)
			first.Rollback(ctx)
			t.Fatalf("round %d: a second transaction passed the fence while the first held it", i)
		}
		first.Rollback(ctx)
		if !isConflict(err) {
			t.Fatalf("round %d: the second fence failed with %v, want a write conflict", i, err)
		}
	}
}
