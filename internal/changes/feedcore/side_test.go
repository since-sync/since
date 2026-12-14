package feedcore

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

// Unit tests of the lease keeper, without a database.

// leaseStore is a changes.Store that counts renewals and hands out write
// transactions that count extensions. Methods the tests do not reach
// panic through the nil embedded interfaces.
type leaseStore struct {
	changes.Store
	mu       sync.Mutex
	renews   int
	extends  int
	renewOK  bool
	acquired int
	free     bool
}

func (s *leaseStore) Acquire(context.Context, string, time.Duration) (changes.Lease, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acquired++
	return changes.Lease{Owner: "me", Generation: 1}, s.free, nil
}

func (s *leaseStore) Renew(context.Context, string, time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renews++
	return s.renewOK, nil
}

func (s *leaseStore) Release(context.Context, string) error { return nil }

func (s *leaseStore) count() (renews, extends int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.renews, s.extends
}

func (s *leaseStore) Begin(context.Context, string) (changes.WriteTx, error) {
	return &countingTx{s: s}, nil
}

type countingTx struct {
	changes.WriteTx
	s *leaseStore
}

func (t *countingTx) Extend(context.Context) error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	t.s.extends++
	return nil
}
func (t *countingTx) NextPositions(context.Context, int) (int64, int64, error) { return 1, 1, nil }
func (t *countingTx) Commit(context.Context) error                             { return nil }
func (t *countingTx) Rollback(context.Context) error                           { return nil }

// The renewal never runs while a write transaction is open (Renew would
// queue behind its lock on the lease row); it resumes once it ends.
func TestLeaseRenewalSkippedWhileWriteTransactionOpen(t *testing.T) {
	st := &leaseStore{renewOK: true}
	side := &Side{store: st, owner: "me", lease: time.Hour, renew: 5 * time.Millisecond, txLimit: time.Hour, log: quietLog(), held: true}
	ctx, stop := context.WithCancelCause(context.Background())
	defer stop(nil)
	tx, err := side.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go side.Keep(ctx)
	time.Sleep(60 * time.Millisecond)
	if r, _ := st.count(); r != 0 {
		t.Fatalf("%d renewals while a write transaction was open", r)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx.Rollback(ctx) // after Commit: harmless, and must not count twice
	if side.open.Load() != 0 {
		t.Fatalf("open = %d after commit", side.open.Load())
	}
	deadline := time.Now().Add(5 * time.Second)
	for r, _ := st.count(); r == 0; r, _ = st.count() {
		if time.Now().After(deadline) {
			t.Fatal("no renewal after the transaction ended")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A renewal that finds the lease gone ends the session with ErrLeaseLost
// and marks the lease as not held, so the next session acquires it again;
// the renewal itself lives on with the process.
func TestLeaseLostEndsSession(t *testing.T) {
	st := &leaseStore{renewOK: false}
	side := &Side{store: st, owner: "me", lease: time.Hour, renew: 5 * time.Millisecond, txLimit: time.Hour, log: quietLog(), held: true}
	process, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx, stop := context.WithCancelCause(process)
	side.Attach(stop)
	go side.Keep(process)
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("session not ended")
	}
	if !errors.Is(context.Cause(ctx), changes.ErrLeaseLost) {
		t.Errorf("cause = %v", context.Cause(ctx))
	}
	if side.Holding() {
		t.Error("the lease is still marked held")
	}
	// Not held: no more renewals until it is acquired again.
	time.Sleep(20 * time.Millisecond)
	r, _ := st.count()
	time.Sleep(50 * time.Millisecond)
	if r2, _ := st.count(); r2 != r {
		t.Errorf("%d renewals of a lease not held", r2-r)
	}
}

// nodeStore is a store over a lease row that a failover can move to
// another node: Begin checks owner and expiry against the row the current
// node holds, as the Postgres fence does.
type nodeStore struct {
	changes.Store
	mu       sync.Mutex
	node     *leaseRow
	acquires int
}

type leaseRow struct {
	owner      string
	expires    time.Time
	generation int64
}

func (s *nodeStore) Acquire(_ context.Context, owner string, ttl time.Duration) (changes.Lease, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.node
	if row.owner != owner && row.expires.After(time.Now()) {
		return changes.Lease{}, false, nil
	}
	s.acquires++
	row.owner, row.expires = owner, time.Now().Add(ttl)
	row.generation++
	return changes.Lease{Owner: owner, Generation: row.generation, Expires: row.expires}, true, nil
}

func (s *nodeStore) Renew(_ context.Context, owner string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.node.owner != owner || !s.node.expires.After(time.Now()) {
		return false, nil
	}
	s.node.expires = time.Now().Add(ttl)
	return true, nil
}

func (s *nodeStore) Release(context.Context, string) error { return nil }

func (s *nodeStore) Begin(_ context.Context, owner string) (changes.WriteTx, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.node.owner != owner || !s.node.expires.After(time.Now()) {
		return nil, changes.ErrLeaseLost
	}
	return &countingTx{s: &leaseStore{}}, nil
}

// failover moves the store to another node holding a copy of the lease
// row, as replication left it.
func (s *nodeStore) failover() *leaseRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := *s.node
	s.node = &copied
	return s.node
}

// The lease is acquired once per process: a session that reconnects, to
// the same node or to another node after a failover (owner unchanged,
// expiry valid), keeps it, and the fence still holds there. Only a lease
// found lost is acquired again, as a new generation.
func TestLeaseHeldAcrossReconnects(t *testing.T) {
	st := &nodeStore{node: &leaseRow{}}
	side := &Side{store: st, owner: "me", lease: time.Minute, renew: time.Hour, txLimit: time.Hour, log: quietLog()}
	ctx := context.Background()
	begin := func() error {
		tx, err := side.Begin(ctx)
		if err == nil {
			tx.Rollback(ctx)
		}
		return err
	}
	if err := side.Hold(ctx); err != nil {
		t.Fatal(err)
	}
	if err := begin(); err != nil {
		t.Fatalf("first session: %v", err)
	}
	// Three reconnects, the last after a failover to another node.
	for i := range 3 {
		if i == 2 {
			st.failover()
		}
		if err := side.Hold(ctx); err != nil {
			t.Fatal(err)
		}
		if err := begin(); err != nil {
			t.Fatalf("reconnect %d: %v", i+1, err)
		}
	}
	if st.acquires != 1 || st.node.generation != 1 {
		t.Fatalf("%d acquisitions, generation %d, after reconnects; want 1 and 1", st.acquires, st.node.generation)
	}
	// Another instance takes the lease on the new node: the fence refuses
	// this one, which acquires again once the lease is free.
	st.mu.Lock()
	st.node.owner, st.node.expires = "other", time.Now().Add(-time.Second)
	st.mu.Unlock()
	if err := begin(); !errors.Is(err, changes.ErrLeaseLost) {
		t.Fatalf("Begin under another owner = %v, want ErrLeaseLost", err)
	}
	side.Lost()
	if err := side.Hold(ctx); err != nil {
		t.Fatal(err)
	}
	if err := begin(); err != nil {
		t.Fatalf("after acquiring again: %v", err)
	}
	if st.acquires != 2 || st.node.generation != 2 {
		t.Fatalf("%d acquisitions, generation %d; want 2 and 2", st.acquires, st.node.generation)
	}
}

// A write transaction that runs for half a lease extends the lease by
// itself before its next statement.
func TestWriteTransactionExtendsAtHalfLease(t *testing.T) {
	st := &leaseStore{}
	side := &Side{store: st, owner: "me", lease: 40 * time.Millisecond, renew: time.Hour, txLimit: time.Hour, log: quietLog()}
	ctx := context.Background()
	tx, err := side.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	tx.NextPositions(ctx, 1)
	if _, e := st.count(); e != 0 {
		t.Fatalf("extended %d times on a fresh transaction", e)
	}
	time.Sleep(25 * time.Millisecond)
	tx.NextPositions(ctx, 1)
	tx.NextPositions(ctx, 1)
	if _, e := st.count(); e != 1 {
		t.Errorf("extended %d times after half a lease, want 1", e)
	}
}

// A standby waits for the lease without failing, and takes it when free.
func TestAcquireWaitsForTheLease(t *testing.T) {
	st := &leaseStore{}
	side := &Side{store: st, owner: "me", lease: time.Hour, renew: 5 * time.Millisecond, txLimit: time.Hour, log: quietLog()}
	go func() {
		time.Sleep(30 * time.Millisecond)
		st.mu.Lock()
		st.free = true
		st.mu.Unlock()
	}()
	if _, err := side.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st.acquired < 2 {
		t.Errorf("acquired on attempt %d; it should have waited", st.acquired)
	}
}

// purgeStore is a leaseStore that can purge; every batch finds nothing.
type purgeStore struct {
	leaseStore
	mu      sync.Mutex
	batches int
}

func (s *purgeStore) PurgeBatch(ctx context.Context, _ string, _ changes.PurgeOptions) (changes.PurgeBatchResult, error) {
	s.mu.Lock()
	s.batches++
	s.mu.Unlock()
	return changes.PurgeBatchResult{}, ctx.Err()
}

func (s *purgeStore) PurgeGenerations(ctx context.Context, _ string, _ time.Duration) (int, error) {
	return 0, ctx.Err()
}

// With no purge interval set the loop never waits between passes; stopping
// it must still end it rather than leave it spinning, which would keep the
// session (and Feed.Run) from returning.
func TestHousekeepingStopsWithZeroInterval(t *testing.T) {
	st := &purgeStore{}
	side := &Side{store: st, owner: "me", lease: time.Hour, renew: time.Hour, txLimit: time.Hour, log: quietLog(), held: true}
	stop := side.Housekeeping(context.Background(), config.Changes{BatchRows: 10}, nil)
	time.Sleep(20 * time.Millisecond)
	done := make(chan struct{})
	go func() {
		stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the purge loop did not stop")
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.batches == 0 {
		t.Error("no purge pass ran")
	}
}
