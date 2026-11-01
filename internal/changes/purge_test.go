package changes

import (
	"context"
	"errors"
	"testing"
	"time"
)

// fakePurger holds `left` purgeable rows and refuses batches over `max`.
type fakePurger struct {
	left, max int64
	horizon   int64
	sizes     []int
	gens      int
	genErr    error
}

func (f *fakePurger) PurgeBatch(_ context.Context, _ string, o PurgeOptions) (PurgeBatchResult, error) {
	f.sizes = append(f.sizes, o.BatchRows)
	if f.max > 0 && int64(o.BatchRows) > f.max {
		return PurgeBatchResult{}, ErrBatchTooSlow
	}
	n := min(f.left, int64(o.BatchRows))
	f.left -= n
	f.horizon += n
	return PurgeBatchResult{Rows: n, Horizon: f.horizon}, nil
}

func (f *fakePurger) PurgeGenerations(context.Context, string, time.Duration) (int, error) {
	return f.gens, f.genErr
}

func TestRunPurgeBatchesUntilNothingIsLeft(t *testing.T) {
	f := &fakePurger{left: 1050, gens: 2}
	var reported, last int64
	res, err := RunPurge(context.Background(), f, "w", PurgeOptions{BatchRows: 400, Retention: time.Hour}, nil, func(rows, horizon int64) {
		reported += rows
		last = horizon
	})
	if err != nil || res.Rows != 1050 || res.Batches != 3 || res.Generations != 2 || res.Horizon != 1050 {
		t.Fatalf("result = %+v %v", res, err)
	}
	if reported != 1050 || last != 1050 {
		t.Errorf("reported %d rows, horizon %d", reported, last)
	}
}

func TestRunPurgeShrinksABatchThatIsTooSlow(t *testing.T) {
	f := &fakePurger{left: 5000, max: 1000}
	res, err := RunPurge(context.Background(), f, "w", PurgeOptions{BatchRows: 5000}, nil, nil)
	if err != nil || res.Rows != 5000 {
		t.Fatalf("result = %+v %v", res, err)
	}
	// 5000 and 2500 were too slow, 1250 too; 625 passes, and stays.
	if want := []int{5000, 2500, 1250, 625}; len(f.sizes) < 4 || f.sizes[0] != want[0] || f.sizes[1] != want[1] || f.sizes[2] != want[2] || f.sizes[3] != want[3] {
		t.Errorf("batch sizes tried = %v", f.sizes)
	}
	// Never below the floor: a purger that refuses everything stops.
	g := &fakePurger{left: 10, max: 1}
	if _, err := RunPurge(context.Background(), g, "w", PurgeOptions{BatchRows: 5000}, nil, nil); !errors.Is(err, ErrBatchTooSlow) {
		t.Errorf("err = %v, want ErrBatchTooSlow", err)
	}
	if last := g.sizes[len(g.sizes)-1]; last != minPurgeBatch {
		t.Errorf("smallest batch tried = %d, want %d", last, minPurgeBatch)
	}
}

func TestRunPurgeStopsOnErrorAndCancel(t *testing.T) {
	f := &fakePurger{left: 100, genErr: ErrLeaseLost}
	res, err := RunPurge(context.Background(), f, "w", PurgeOptions{BatchRows: 10}, nil, nil)
	if !errors.Is(err, ErrLeaseLost) || res.Rows != 100 {
		t.Errorf("generation error: %+v %v", res, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := RunPurge(ctx, &fakePurger{left: 100}, "w", PurgeOptions{BatchRows: 10}, nil, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
	if _, err := RunPurge(context.Background(), f, "w", PurgeOptions{}, nil, nil); err == nil {
		t.Error("a batch of no rows was accepted")
	}
}

// The pause sits between batches: three batches with a 50 ms pause take at
// least 100 ms longer than the same pass with none, and a cancelled
// context ends the sleep at once.
func TestRunPurgePausesBetweenBatches(t *testing.T) {
	run := func(pause time.Duration) time.Duration {
		f := &fakePurger{left: 300}
		began := time.Now()
		res, err := RunPurge(context.Background(), f, "w", PurgeOptions{BatchRows: 100, BatchPause: pause}, nil, nil)
		if err != nil || res.Batches != 3 {
			t.Fatalf("result = %+v %v", res, err)
		}
		return time.Since(began)
	}
	fast, slow := run(0), run(50*time.Millisecond)
	if slow-fast < 100*time.Millisecond {
		t.Errorf("with a 50 ms pause the pass took %v, without %v; want at least 100 ms more", slow, fast)
	}

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	began := time.Now()
	_, err := RunPurge(ctx, &fakePurger{left: 300}, "w", PurgeOptions{BatchRows: 100, BatchPause: time.Hour}, nil, nil)
	if !errors.Is(err, context.Canceled) || time.Since(began) > 5*time.Second {
		t.Errorf("a pause did not end with its context: %v after %v", err, time.Since(began))
	}
}
