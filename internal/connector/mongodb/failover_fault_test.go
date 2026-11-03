//go:build mongo

package mongodb

// Failover fault injection on a three-member replica set (docs/design/
// mongodb.md 11.1): the primary's mongod killed with SIGKILL during a feed
// write and during a push, a stepdown during a push batch, the lease taken
// over when the writer's primary dies, and a feed process killed with
// SIGKILL in the middle of a group. They run only with
// SINCE_TEST_MONGO_FAULTS=1 and, but for the killed process, with
// SINCE_TEST_MONGO_MEMBERS=3 (dev/mongo/local.sh start3, or the CI
// fault-injection job), on their own: go test -tags mongo -p 1.

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
	"github.com/since-sync/since/internal/engine"
)

// atPositions wraps a store: the nth write transaction to take positions
// calls fn once it has them, inside the open transaction.
type atPositions struct {
	changes.Store
	mu   sync.Mutex
	n    int
	at   int
	fn   func()
	done bool
}

func (s *atPositions) Begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	tx, err := s.Store.Begin(ctx, owner)
	if err != nil {
		return nil, err
	}
	return &atPositionsTx{WriteTx: tx, s: s}, nil
}

type atPositionsTx struct {
	changes.WriteTx
	s *atPositions
}

func (t *atPositionsTx) NextPositions(ctx context.Context, n int) (int64, int64, error) {
	first, last, err := t.WriteTx.NextPositions(ctx, n)
	if err != nil {
		return first, last, err
	}
	s := t.s
	s.mu.Lock()
	s.n++
	run := !s.done && s.n == s.at
	if run {
		s.done = true
	}
	s.mu.Unlock()
	if run {
		s.fn()
	}
	return first, last, err
}

// arm makes the nth transaction from now run fn.
func (s *atPositions) arm(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n, s.at, s.done = 0, n, false
}

// oplogWrites counts the oplog entries that wrote the document, inside
// transactions or not: a push applied once writes it once.
func oplogWrites(t *testing.T, admin *mongo.Client, ns string, id any) int {
	t.Helper()
	ctx := context.Background()
	oplog := admin.Database("local").Collection("oplog.rs")
	plain, err := oplog.CountDocuments(ctx, bson.D{{Key: "ns", Value: ns}, {Key: "$or", Value: bson.A{
		bson.D{{Key: "o._id", Value: id}}, bson.D{{Key: "o2._id", Value: id}}}}})
	if err != nil {
		t.Fatal(err)
	}
	cur, err := oplog.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "op", Value: "c"}, {Key: "o.applyOps.ns", Value: ns}}}},
		{{Key: "$unwind", Value: "$o.applyOps"}},
		{{Key: "$match", Value: bson.D{{Key: "o.applyOps.ns", Value: ns}, {Key: "$or", Value: bson.A{
			bson.D{{Key: "o.applyOps.o._id", Value: id}}, bson.D{{Key: "o.applyOps.o2._id", Value: id}}}}}}},
		{{Key: "$count", Value: "n"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var in []struct {
		N int `bson:"n"`
	}
	if err := cur.All(ctx, &in); err != nil {
		t.Fatal(err)
	}
	n := int(plain)
	if len(in) == 1 {
		n += in[0].N
	}
	return n
}

// The primary's mongod is killed with SIGKILL inside a feed write
// transaction. Another member is elected; the feed fails the batch,
// retries until the new primary takes writes, and resumes the stream from
// the token it recorded: no rebuild, no new generation, nothing lost or
// written twice, no position handed out twice.
func TestFailoverKilledPrimaryDuringFeed(t *testing.T) {
	mongotest.ThreeMembers(t)
	r := newFeedRun(t, `"batchRows": 500`)
	var logs syncBuffer
	r.log = slog.New(slog.NewTextHandler(&logs, nil))
	var killed atomic.Value
	kill := &atPositions{Store: r.store, fn: func() {
		killed.Store(mongotest.KillPrimary(t, r.admin))
	}}
	r.fault = &faultStore{Store: kill}
	r.start()
	r.settle()
	ctx := context.Background()
	gens, _ := r.store.Generations(ctx)
	rebuilt := r.feed.lastRebuild()
	rebuilds := strings.Count(logs.String(), "event=rebuild-needed")
	before, _ := r.counters()
	kill.arm(3)
	r.bulkInsert(40000, 5000, "killed primary")
	r.waitFor("the kill", func() bool { return killed.Load() != nil })
	old := killed.Load().(string)
	now := mongotest.WaitNewPrimary(t, r.admin, old)
	t.Logf("killed %s, %s elected", old, now)
	r.waitFor("the transaction after the failover", func() bool {
		_, applied := r.counters()
		return applied >= before+5000
	})
	r.settle()
	r.checkEqualsSource()
	r.checkInvariants()
	if pos, _ := r.counters(); pos != before+5000+2 {
		// The settle marker's upsert and delete take two more.
		t.Errorf("counter %d after %d: the replay took positions twice", pos, before)
	}
	if again, _ := r.store.Generations(ctx); len(again) != len(gens) {
		t.Errorf("%d generations, then %d: a failover that loses nothing keeps the generation", len(gens), len(again))
	}
	if again := r.feed.lastRebuild(); again.Took != rebuilt.Took || again.Reason != rebuilt.Reason || strings.Count(logs.String(), "event=rebuild-needed") != rebuilds {
		t.Errorf("the feed rebuilt instead of resuming from its token: %+v\n%s", r.feed.lastRebuild(), logs.String())
	}
}

// heldApply calls after once a batch's writes are applied, before its
// commit.
type heldApply struct {
	*Connector
	after func()
}

func (h heldApply) BeginBatch(ctx context.Context) (connector.Batch, error) {
	b, err := h.Connector.BeginBatch(ctx)
	if err != nil {
		return nil, err
	}
	return heldApplyBatch{Batch: b, after: h.after}, nil
}

type heldApplyBatch struct {
	connector.Batch
	after func()
}

func (b heldApplyBatch) Apply(ctx context.Context, writes []connector.Write) ([]connector.WriteResult, error) {
	res, err := b.Batch.Apply(ctx, writes)
	if err == nil {
		b.after()
	}
	return res, err
}

// pushThroughFault sends the push with the fault armed, then sends it
// again, as a device does after a 503, until it is applied. The first
// answer is applied when want503 is false (the engine's rerun absorbed the
// fault), else the retryable class: unavailable or contended.
func pushThroughFault(t *testing.T, p *engine.Pusher, w *pushWorld, changes []engine.PushChange, want503 bool) []engine.Result {
	t.Helper()
	set := mustScope(t, "tenant_id:42", "site_id:7")
	res, err := p.Push(w.ctx, set, changes)
	t.Logf("push during the fault: %v", err)
	switch {
	case err == nil && want503:
		t.Errorf("push during the fault: %+v, want unavailable or contended (503)", res)
	case err != nil && !want503:
		t.Errorf("push during the fault: %v, want applied: the rerun on the new primary absorbs one fault", err)
	}
	if err != nil {
		var ce *engine.ContentionError
		if !errors.Is(err, engine.ErrUnavailable) && !errors.As(err, &ce) {
			t.Fatalf("push during the fault: %v, want unavailable or contended (503)", err)
		}
	}
	deadline := time.Now().Add(90 * time.Second)
	for err != nil && time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
		res, err = p.Push(w.ctx, set, changes)
	}
	if err != nil {
		t.Fatalf("push after the fault: %v", err)
	}
	for _, r := range res {
		if r.Status != engine.Applied {
			t.Errorf("push after the fault: %+v", r)
		}
	}
	return res
}

// The primary's mongod is killed with SIGKILL while a push holds its
// transaction open with its writes done. The commit the driver retries on
// the new primary finds no such transaction, which the engine reruns once
// (design 8.5): one fault alone is absorbed, and the push answers applied
// once the election is over. When the rerun meets a fault as well (the new
// primary steps down under it), the push answers the retryable 503 class.
// Either way the device's repeat applies the push once: each document is
// written by exactly one oplog entry.
func TestFailoverKilledPrimaryDuringPush(t *testing.T) {
	mongotest.ThreeMembers(t)
	for i, rerunToo := range []bool{false, true} {
		t.Run(fmt.Sprintf("fault in the rerun %v", rerunToo), func(t *testing.T) {
			w := newPushWorld(t, `"client"`)
			emp := oid(9200)
			w.insert("employees", bson.D{{Key: "_id", Value: emp}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "Parent"}})
			var mu sync.Mutex
			attempts := 0
			var killed string
			p := w.pusher(heldApply{Connector: w.conn, after: func() {
				mu.Lock()
				defer mu.Unlock()
				attempts++
				switch {
				case attempts == 1:
					killed = mongotest.KillPrimary(t, w.admin)
				case attempts == 2 && rerunToo:
					err := w.admin.Database("admin").RunCommand(context.Background(), bson.D{
						{Key: "replSetStepDown", Value: 10}, {Key: "secondaryCatchUpPeriodSecs", Value: 5}}).Err()
					t.Logf("stepdown of the new primary in the rerun: %v", err)
				}
			}})
			a, b := oid(9201+10*i), oid(9202+10*i)
			cs := []engine.PushChange{
				{Table: "training_records", Key: map[string]any{"_id": a.Hex()}, Values: map[string]any{"employee_id": emp.Hex(), "course": "Killed primary"}},
				{Table: "training_records", Key: map[string]any{"_id": b.Hex()}, Values: map[string]any{"employee_id": emp.Hex(), "course": "Killed primary 2"}},
			}
			start := time.Now()
			pushThroughFault(t, p, w, cs, rerunToo)
			t.Logf("killed %s; the push landed %v later, %d attempts", killed, time.Since(start).Round(100*time.Millisecond), attempts)
			if killed == "" {
				t.Fatal("the fault did not run")
			}
			for _, id := range []bson.ObjectID{a, b} {
				if n := oplogWrites(t, w.admin, w.name+".training_records", id); n != 1 {
					t.Errorf("%s written by %d oplog entries, want 1", id.Hex(), n)
				}
			}
		})
	}
}

// The primary steps down in the middle of a push batch (its writes done,
// not committed) of several changes on a three-member set, so another
// member takes over. The commit the driver retries on the new primary
// finds no such transaction, and the engine's rerun applies the batch
// there as a whole, each document once.
func TestFailoverStepdownDuringPushBatch(t *testing.T) {
	mongotest.ThreeMembers(t)
	w := newPushWorld(t, `"client"`)
	order := oid(9300)
	w.office(order, "open", "2026-01-01T00:00:00Z")
	var once sync.Once
	var old string
	p := w.pusher(heldApply{Connector: w.conn, after: func() {
		once.Do(func() {
			old = mongotest.Primary(t, w.admin)
			err := w.admin.Database("admin").RunCommand(context.Background(), bson.D{
				{Key: "replSetStepDown", Value: 10}, {Key: "secondaryCatchUpPeriodSecs", Value: 2}}).Err()
			t.Logf("stepdown of %s: %v", old, err)
		})
	}})
	cs := []engine.PushChange{
		{Table: "work_orders", Key: map[string]any{"_id": order.Hex()}, Values: map[string]any{"status": "done", "edited_at": "2026-02-01T00:00:00Z"}},
		{Table: "work_orders", Key: map[string]any{"_id": oid(9301).Hex()}, Values: map[string]any{"tenant_id": 42, "site_id": 7, "status": "new", "notes": "", "edited_at": "2026-02-01T00:00:00Z"}},
		{Table: "work_orders", Key: map[string]any{"_id": oid(9302).Hex()}, Values: map[string]any{"tenant_id": 42, "site_id": 7, "status": "new", "notes": "", "edited_at": "2026-02-01T00:00:00Z"}},
	}
	pushThroughFault(t, p, w, cs, false)
	if old == "" {
		t.Fatal("the fault did not run")
	}
	now := mongotest.WaitNewPrimary(t, w.admin, old)
	t.Logf("%s stepped down, %s primary", old, now)
	if v, _, _ := w.stored("work_orders", order.Hex()); v["status"] != "done" {
		t.Errorf("the update: %v", v)
	}
	// The office's insert and the push's update.
	if n := oplogWrites(t, w.admin, w.name+".work_orders", order); n != 2 {
		t.Errorf("the updated order written by %d oplog entries, want 2", n)
	}
	for _, id := range []bson.ObjectID{oid(9301), oid(9302)} {
		if n := oplogWrites(t, w.admin, w.name+".work_orders", id); n != 1 {
			t.Errorf("%s written by %d oplog entries, want 1", id.Hex(), n)
		}
	}
}

// The writer's primary dies while two feeds run, one holding the lease and
// one standing by, with a lease (2 s) shorter than the election (3 s
// timeout): the lease expires before any member takes writes. A writer
// takes it with a new generation, the old generation's transactions fail
// at the fence, and since_changes ends equal to the source with no
// position handed out twice.
func TestFailoverLeaseTakeover(t *testing.T) {
	mongotest.ThreeMembers(t)
	r := newFeedRun(t, `"batchRows": 200, "leaseSeconds": 2`)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := NewFeed(r.cat, r.cfg, quietLog())
	a.MinBackoff, a.MaxBackoff, a.MaxAwait = 10*time.Millisecond, 50*time.Millisecond, 100*time.Millisecond
	aStore := &faultStore{Store: r.store}
	a.WriteChanges(aStore, "a")
	aDone := make(chan error, 1)
	go func() { aDone <- a.Run(ctx) }()
	r.waitFor("a streaming", a.streaming)

	bStore := openStore(t, r.name, r.cfg.Changes.Lease())
	bStore.Log = quietLog()
	r.store, r.fault, r.owner = bStore, &faultStore{Store: bStore}, "b"
	bctx, bcancel := context.WithCancel(context.Background())
	r.cancel, r.done = bcancel, make(chan error, 1)
	r.begin(bctx)
	r.settle()
	gens, _ := r.store.Generations(context.Background())

	// The application keeps writing through the failover.
	stop := make(chan struct{})
	var wrote atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			wctx, wcancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := r.db.Collection("shift_types").InsertOne(wctx, bson.D{{Key: "_id", Value: oid(50000 + i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: fmt.Sprint("s", i)}})
			wcancel()
			if err == nil {
				wrote.Add(1)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	time.Sleep(500 * time.Millisecond)
	old := mongotest.KillPrimary(t, r.admin)
	now := mongotest.WaitNewPrimary(t, r.admin, old)
	t.Logf("killed %s, %s elected", old, now)
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	r.settle()
	t.Logf("%d application writes; a streaming %v, b streaming %v", wrote.Load(), a.streaming(), r.feed.streaming())
	if a.streaming() == r.feed.streaming() {
		t.Errorf("a streaming %v and b streaming %v: exactly one feeds", a.streaming(), r.feed.streaming())
	}
	again, _ := r.store.Generations(context.Background())
	if len(again) <= len(gens) {
		t.Errorf("%d generations, then %d: the lease expired during the election, so a new one starts", len(gens), len(again))
	}
	r.checkEqualsSource()
	r.checkInvariants()
	cancel()
	if err := <-aDone; err != nil {
		t.Errorf("a returned %v", err)
	}
}

// killedProcessCfg is the changes section of the killed feed process and
// its successor: a lease (2 s) shorter than the dead transaction's
// lifetime (5 s), so the lifetime is what the takeover waits for.
const killedProcessCfg = `"batchRows": 1000, "leaseSeconds": 2`

// feedChildEnv names the database a child test process feeds; the child
// runs TestFailoverFeedChild.
const feedChildEnv = "SINCE_TEST_FEED_CHILD"

// TestFailoverFeedChild is the feed process of TestFailoverKilledFeedProcess:
// it feeds the parent's database and freezes inside its third write
// transaction, printing "frozen", until the parent kills it.
func TestFailoverFeedChild(t *testing.T) {
	name := os.Getenv(feedChildEnv)
	if name == "" {
		t.Skip("run by TestFailoverKilledFeedProcess")
	}
	admin := mongotest.Client(t, "")
	r := &feedRun{t: t, admin: admin, name: name, db: admin.Database(name), section: killedProcessCfg, owner: "child"}
	r.configure(false)
	freeze := &atPositions{Store: r.store, fn: func() {
		fmt.Println("frozen")
		select {}
	}}
	r.fault = &faultStore{Store: freeze}
	r.start()
	r.settle()
	freeze.arm(3)
	fmt.Println("streaming")
	select {}
}

// A feed process killed with SIGKILL inside the third write transaction of
// a 5,000-document group: applied_through has not moved (pulls see
// nothing of the group), the dead process's transaction holds the lease
// document until the server aborts it after transactionLifetimeLimitSeconds,
// and the next process takes over, replays the group from the recorded
// token and ends equal to the source, with no position handed out twice.
func TestFailoverKilledFeedProcess(t *testing.T) {
	mongotest.Disruptive(t)
	admin := mongotest.Client(t, "")
	setParameter(t, admin, "transactionLifetimeLimitSeconds", 5)
	r := newFeedRun(t, killedProcessCfg)

	cmd := exec.Command(os.Args[0], "-test.run=^TestFailoverFeedChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), feedChildEnv+"="+r.name)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	lines := make(chan string, 16)
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			lines <- sc.Text()
		}
		close(lines)
	}()
	expect := func(want string) {
		t.Helper()
		timeout := time.After(90 * time.Second)
		for {
			select {
			case l, ok := <-lines:
				if !ok {
					t.Fatalf("the child ended before %q", want)
				}
				if l == want {
					return
				}
				t.Logf("child: %s", l)
			case <-timeout:
				t.Fatalf("the child did not print %q", want)
			case <-time.After(50 * time.Millisecond):
				r.nudge()
			}
		}
	}
	expect("streaming")
	before, _ := r.counters()
	r.bulkInsert(60000, 5000, "killed process")
	expect("frozen")
	if err := cmd.Process.Signal(os.Kill); err != nil {
		t.Fatal(err)
	}
	cmd.Wait()
	died := time.Now()
	pos, applied := r.counters()
	if applied != before {
		t.Fatalf("applied_through %d, was %d: part of the group is visible", applied, before)
	}
	if pos != before+2000 {
		t.Errorf("counter %d, want %d: two batches committed before the kill", pos, before+2000)
	}

	r.owner = "restarted"
	r.start()
	r.waitFor("the replay", func() bool { _, applied := r.counters(); return applied >= before+5000 })
	took := time.Since(died)
	t.Logf("took over and replayed %v after the kill", took.Round(100*time.Millisecond))
	if took < 4*time.Second {
		t.Errorf("took over %v after the kill, before transactionLifetimeLimitSeconds (5 s) ended the dead transaction", took)
	}
	r.settle()
	r.checkEqualsSource()
	r.checkInvariants()
}
