package mongodb

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// setParameter sets a server parameter for the test and restores it after.
func setParameter(t *testing.T, admin *mongo.Client, name string, v int32) {
	t.Helper()
	ctx := context.Background()
	var old bson.M
	if err := admin.Database("admin").RunCommand(ctx, bson.D{{Key: "getParameter", Value: 1}, {Key: name, Value: 1}}).Decode(&old); err != nil {
		t.Fatal(err)
	}
	set := func(v any) {
		if err := admin.Database("admin").RunCommand(context.Background(), bson.D{{Key: "setParameter", Value: 1}, {Key: name, Value: v}}).Err(); err != nil {
			t.Errorf("setParameter %s: %v", name, err)
		}
	}
	set(v)
	t.Cleanup(func() { set(old[name]) })
}

// bulkInsert inserts n employees from id base in one application
// transaction.
func (r *feedRun) bulkInsert(base, n int, name string) {
	r.t.Helper()
	docs := make([]any, n)
	for i := range docs {
		docs[i] = bson.D{{Key: "_id", Value: oid(base + i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: name}}
	}
	r.inTxn(func(ctx context.Context) error {
		_, err := r.db.Collection("employees").InsertMany(ctx, docs)
		return err
	})
}

// A primary stepdown in the middle of a feed write: the write fails, the
// feed retries until the node is primary again and resumes from the token
// it recorded. No position is handed out twice, nothing is lost, and the
// writer keeps its generation (no device sees a restore).
func TestFeedPrimaryStepdown(t *testing.T) {
	mongotest.Disruptive(t)
	r := newFeedRun(t, `"batchRows": 500`)
	r.start()
	r.settle()
	gens, _ := r.store.Generations(context.Background())
	var once sync.Once
	r.fault.mu.Lock()
	begins := 0
	r.fault.hold = func() {
		begins++
		if begins == 3 {
			once.Do(func() {
				err := r.admin.Database("admin").RunCommand(context.Background(), bson.D{
					{Key: "replSetStepDown", Value: 2}, {Key: "secondaryCatchUpPeriodSecs", Value: 1}, {Key: "force", Value: true}}).Err()
				t.Logf("stepdown: %v", err)
			})
		}
	}
	r.fault.mu.Unlock()
	before, _ := r.counters()
	r.bulkInsert(10000, 5000, "stepdown")
	r.waitFor("the transaction after the stepdown", func() bool {
		_, applied := r.counters()
		return applied >= before+5000
	})
	r.fault.mu.Lock()
	r.fault.hold = nil
	r.fault.mu.Unlock()
	r.settle()
	r.checkEqualsSource()
	r.checkInvariants()
	if again, _ := r.store.Generations(context.Background()); len(again) != len(gens) {
		t.Errorf("%d generations, then %d: a failover that loses nothing keeps the generation", len(gens), len(again))
	}
}

// A feed process killed between two batches of a large transaction: the
// next process replays it from the recorded token, writing only what did
// not commit, at contiguous positions.
func TestFeedKilledProcess(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 1000`)
	r.start()
	r.settle()
	before, _ := r.counters()
	r.fault.killAfter(2, r.cancel)
	r.bulkInsert(20000, 5000, "killed")
	r.waitFor("the kill", func() bool { return !r.feed.streaming() })
	r.stop()
	if _, applied := r.counters(); applied != before {
		t.Fatalf("applied_through moved to %d before the transaction finished", applied)
	}
	r.fault.killAfter(0, nil)
	r.start()
	r.waitFor("the replay", func() bool { _, applied := r.counters(); return applied >= before+5000 })
	r.settle()
	r.checkEqualsSource()
	r.checkInvariants()
}

// freezer makes the next write transaction stop inside the transaction,
// as a process frozen or killed there leaves it: its statements stop and
// it neither commits nor aborts.
type freezer struct {
	changes.Store
	mu     sync.Mutex
	armed  bool
	frozen chan struct{}
	thaw   chan struct{}
}

func (s *freezer) Begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	tx, err := s.Store.Begin(ctx, owner)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.armed {
		s.armed = false
		return &frozenTx{WriteTx: tx, s: s}, nil
	}
	return tx, nil
}

type frozenTx struct {
	changes.WriteTx
	s *freezer
}

func (t *frozenTx) NextPositions(ctx context.Context, n int) (int64, int64, error) {
	first, last, err := t.WriteTx.NextPositions(ctx, n)
	close(t.s.frozen)
	<-t.s.thaw
	return first, last, err
}

// A Since writer killed inside a write transaction: a standby takes the
// lease over once the dead writer's transaction is gone, by ending its
// session after it has been idle for a lease (killSessions), or without
// that privilege once the server aborts it after
// transactionLifetimeLimitSeconds. The standby applies everything; the
// dead writer's late commit fails.
func TestFeedKilledWriter(t *testing.T) {
	for _, kill := range []bool{true, false} {
		t.Run(fmt.Sprintf("killSessions %v", kill), func(t *testing.T) {
			admin := mongotest.Client(t, "")
			if !kill {
				setParameter(t, admin, "transactionLifetimeLimitSeconds", 5)
			}
			r := newFeedRun(t, `"batchRows": 1000, "leaseSeconds": 2`)
			fz := &freezer{Store: r.store, frozen: make(chan struct{}), thaw: make(chan struct{})}
			ctx, cancel := context.WithCancel(context.Background())
			a := NewFeed(r.cat, r.cfg, quietLog())
			a.MinBackoff, a.MaxBackoff, a.MaxAwait = 10*time.Millisecond, 50*time.Millisecond, 100*time.Millisecond
			a.WriteChanges(fz, "a")
			aDone := make(chan error, 1)
			go func() { aDone <- a.Run(ctx) }()
			r.waitFor("a streaming", a.streaming)
			r.settle()

			fz.mu.Lock()
			fz.armed = true
			fz.mu.Unlock()
			before, _ := r.counters()
			r.bulkInsert(30000, 3000, "takeover")
			<-fz.frozen
			died := time.Now()

			// The standby, an instance of its own.
			bStore := openStore(t, r.name, r.cfg.Changes.Lease())
			bStore.Log = quietLog()
			bStore.killIdle = kill
			r.fault = &faultStore{Store: bStore}
			r.store = bStore
			r.owner = "b"
			r.start()
			r.waitFor("the standby's catch-up", func() bool { _, applied := r.counters(); return applied >= before+3000 })
			took := time.Since(died)
			t.Logf("takeover and catch-up %v after the writer froze", took.Round(100*time.Millisecond))
			if !kill && took < 4*time.Second {
				t.Errorf("took over after %v, before transactionLifetimeLimitSeconds", took)
			}
			close(fz.thaw)
			cancel()
			if err := <-aDone; err != nil {
				t.Errorf("a returned %v", err)
			}
			r.settle()
			r.checkEqualsSource()
			r.checkInvariants()
		})
	}
}

// A feed behind the snapshot history window reads documents at their
// current state (the coalescing fallback), warns with event
// snapshot-window, and returns to exact reads by itself; since_changes
// ends equal to the source.
func TestFeedPastTheSnapshotWindow(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	setParameter(t, r.admin, "minSnapshotHistoryWindowInSeconds", 1)
	var logs syncBuffer
	r.log = slog.New(slog.NewTextHandler(&logs, nil))
	r.start()
	r.settle()

	// The feed is held for 3 s at its next write; meanwhile the source
	// moves on, so the following groups' commits leave the window.
	release, held := make(chan struct{}), make(chan struct{})
	var once sync.Once
	r.fault.mu.Lock()
	r.fault.hold = func() {
		once.Do(func() {
			close(held)
			<-release
		})
	}
	r.fault.mu.Unlock()
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(900)}, {Key: "tenant_id", Value: int32(42)}})
	for done := false; !done; {
		select {
		case <-held:
			done = true
		case <-time.After(50 * time.Millisecond):
			r.nudge()
		}
	}
	for i := 0; i < 20; i++ {
		r.update("employees", oid(1), bson.D{{Key: "title", Value: fmt.Sprint("t", i)}})
		r.insert("training_records", bson.D{{Key: "_id", Value: oid(910 + i)}, {Key: "employee_id", Value: oid(1)}})
	}
	// Other writes move the server's oldest timestamp on meanwhile.
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		r.nudge()
		time.Sleep(100 * time.Millisecond)
	}
	close(release)
	// Nothing synced is written until those groups are applied: a later
	// group merged into their run would be read at its own, recent time.
	r.waitFor("the held writes", func() bool { _, ok := r.entry("training_records", uid(929)); return ok })
	r.settle()
	if !strings.Contains(logs.String(), "event=snapshot-window") || !strings.Contains(logs.String(), "behind the server's snapshot history window") {
		t.Errorf("no snapshot-window event for the fallback in\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "reads documents at their commit again") {
		t.Error("the feed did not return to exact reads")
	}
	r.checkEqualsSource()
	r.checkInvariants()
}

// A rebuild that outlasts the snapshot history window reads its later
// pages at the current majority point, says so once, and still ends with
// since_changes equal to the source.
func TestRebuildPastTheSnapshotWindow(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 2`)
	setParameter(t, r.admin, "minSnapshotHistoryWindowInSeconds", 1)
	var logs syncBuffer
	r.log = slog.New(slog.NewTextHandler(&logs, nil))
	pages := 0
	r.tune = func(f *Feed) {
		f.beforePage = func() {
			pages++
			if pages == 2 {
				time.Sleep(3 * time.Second)
			}
		}
	}
	r.start()
	if res := r.feed.lastRebuild(); !res.FirstSetup {
		t.Fatalf("rebuild %+v", res)
	}
	if n := strings.Count(logs.String(), "the rebuild outlasted the server's snapshot history window"); n != 1 {
		t.Errorf("the fallback was logged %d times, want once\n%s", n, logs.String())
	}
	r.settle()
	r.checkEqualsSource()
	r.checkInvariants()
}

// The oplog rolls over while the feed is stopped: the recorded token is
// gone (ChangeStreamHistoryLost), which the next start treats as a
// possible restore: a new generation and a rebuild.
func TestFeedOplogRollover(t *testing.T) {
	mongotest.Disruptive(t)
	if testing.Short() {
		t.Skip("writes more than the minimum oplog size")
	}
	r := newFeedRun(t, `"batchRows": 5000`)
	ctx := context.Background()
	stats := func() (maxMB float64) {
		var s struct {
			MaxSize float64 `bson:"maxSize"`
		}
		r.admin.Database("local").RunCommand(ctx, bson.D{{Key: "collStats", Value: "oplog.rs"}}).Decode(&s)
		return s.MaxSize / 1024 / 1024
	}
	old := stats()
	resize := func(mb float64) {
		if err := r.admin.Database("admin").RunCommand(context.Background(), bson.D{{Key: "replSetResizeOplog", Value: 1}, {Key: "size", Value: mb}}).Err(); err != nil {
			t.Fatalf("replSetResizeOplog: %v", err)
		}
	}
	resize(990)
	t.Cleanup(func() { resize(old) })

	r.start()
	r.settle()
	r.stop()
	gens, _ := r.store.Generations(ctx)
	recorded, _, _ := r.feedState()
	at, _ := tokenTime(recorded)
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(1000)}, {Key: "tenant_id", Value: int32(42)}})

	// A burst on another database pushes the recorded position out.
	burst := r.admin.Database(mongotest.TempDB(t, r.admin)).Collection("burst")
	pad := strings.Repeat("x", 1<<20)
	for i := 0; ; i++ {
		docs := make([]any, 16)
		for j := range docs {
			docs[j] = bson.D{{Key: "pad", Value: pad}}
		}
		if _, err := burst.InsertMany(ctx, docs); err != nil {
			t.Fatal(err)
		}
		if i%8 == 0 {
			// The server drops old oplog only up to its last checkpoint,
			// and it takes one a minute on its own. Ask for one now, or
			// the burst can outrun the limit below before any is taken.
			if err := r.admin.Database("admin").RunCommand(ctx, bson.D{{Key: "fsync", Value: 1}}).Err(); err != nil {
				t.Fatalf("fsync: %v", err)
			}
			var first struct {
				TS bson.Timestamp `bson:"ts"`
			}
			if err := r.admin.Database("local").Collection("oplog.rs").FindOne(ctx, bson.D{}).Decode(&first); err != nil {
				t.Fatal(err)
			}
			if after(first.TS, at) {
				break
			}
			if i%40 == 0 {
				var cs, ss, rs bson.M
				r.admin.Database("local").RunCommand(ctx, bson.D{{Key: "collStats", Value: "oplog.rs"}}).Decode(&cs)
				r.admin.Database("admin").RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&ss)
				r.admin.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&rs)
				var hello bson.M
				r.admin.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
				t.Logf("TEMP i=%d first=%v at=%v size=%v max=%v trunc=%v stable=%v optimes=%v primary=%v", i, first.TS, at, cs["size"], cs["maxSize"], ss["oplogTruncation"], rs["lastStableRecoveryTimestamp"], rs["optimes"], hello["primary"])
			}
		}
		if i > 400 {
			t.Fatal("the oplog did not roll over")
		}
	}
	burst.Drop(ctx)

	r.start()
	res := r.feed.lastRebuild()
	if !strings.HasPrefix(res.Reason, historyLostReason) {
		t.Errorf("rebuild %+v, want the lost-history reason", res)
	}
	if again, _ := r.store.Generations(ctx); len(again) < len(gens)+2 {
		t.Errorf("%d generations, then %d: lost history starts a new one", len(gens), len(again))
	}
	if _, ok := r.entry("shift_types", uid(1000)); !ok {
		t.Error("the document written before the rollover has no entry")
	}
	r.settle()
	r.checkEqualsSource()
	r.checkInvariants()
}
