// Package storetest is the conformance suite of a changes.Store: the
// lease, the fence, the position counter, generations and Vouch, as every
// store must keep them. A store's own test file runs it with a Harness
// over a real database:
//
//	func TestStore(t *testing.T) { storetest.Run(t, harness{}) }
//
// The suite talks to the store only through changes.Store and
// changes.WriteTx. What it cannot do that way (cut a writer off, stall a
// transaction on the server, set the counter back as a restore would) the
// harness does by hand, the way that database does it.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// Setup is the state a test database starts in.
type Setup int

const (
	// SetUp is a database as `since setup` leaves it: the change table and
	// its seeded bookkeeping documents.
	SetUp Setup = iota
	// NoSetup is a database setup was never applied to.
	NoSetup
	// NoTable is a database where the place Since keeps its table exists
	// (the since schema on Postgres) but the table does not. A database
	// without that distinction gives the same as NoSetup.
	NoTable
)

// Harness is what a store gives the suite.
type Harness interface {
	// Database creates a database of its own for one test, in the given
	// state, and removes it when the test ends. A harness without a
	// database to test against skips t.
	Database(t *testing.T, s Setup) Database

	// FeedPosition is a feed position as this store's feed records it
	// (WriteTx.SetFeedPosition), and the document Get must return for
	// changes.DocFeedPosition once it is set, as JSON. The document's shape
	// is the store's own: an LSN on Postgres, a resume token and its
	// cluster time on MongoDB.
	FeedPosition() (position, doc string)
}

// Database is one test's database, and what the suite does to it by hand.
// Everything done by hand happens outside every fence, as an operator, a
// restore or a failure would do it.
type Database interface {
	// Open opens a store on a connection pool of its own, as a separate
	// instance of Since would.
	Open(t *testing.T, ttl time.Duration) changes.Store

	// SetCounter sets the position counter to n, as a restore to an
	// earlier point does.
	SetCounter(t *testing.T, n int64)

	// CutOff cuts tx's writer off: its connection ends on the server
	// side, as when the network or the process dies, and the open
	// transaction dies with it. tx is a write transaction of a store from
	// Open.
	CutOff(t *testing.T, tx changes.WriteTx)

	// KillIdle returns once the server has killed tx, a write transaction
	// its writer left idle (a hung process whose connection stays up),
	// with a lease of ttl. A harness whose server does that by itself
	// waits for it; one whose server does not kills it as an operator's
	// tool would.
	KillIdle(t *testing.T, tx changes.WriteTx, ttl time.Duration)

	// Stall keeps tx busy on the server for d, one long statement inside
	// the transaction, so the server sees it working, not idle.
	Stall(t *testing.T, tx changes.WriteTx, d time.Duration)

	// Doc reads a bookkeeping document by hand, as its documented JSON.
	Doc(t *testing.T, doc string) string

	// SetDoc replaces the data of a bookkeeping document by hand. A write
	// transaction holding the document makes it wait until that
	// transaction ends. It may run on another goroutine than the test's.
	SetDoc(doc string, data string) error

	// RemoveDocs deletes the bookkeeping documents named, or all of them
	// when none is named.
	RemoveDocs(t *testing.T, docs ...string)

	// Backup copies every bookkeeping document. restore puts the copy back
	// in place of every bookkeeping document there is then.
	Backup(t *testing.T) (restore func())
}

// Run runs the suite, one subtest per rule.
func Run(t *testing.T, h Harness) {
	for _, c := range []struct {
		name string
		run  func(*testing.T, Harness)
	}{
		{"HandoverAfterLeaderCutOff", handoverAfterLeaderCutOff},
		{"StalledWriterCannotCommit", stalledWriterCannotCommit},
		{"IdleWriterFreesTheLease", idleWriterFreesTheLease},
		{"GenerationPerAcquisition", generationPerAcquisition},
		{"Vouch", vouch},
		{"VouchAfterGenerationPurge", vouchAfterGenerationPurge},
		{"RenewByNonOwnerFails", renewByNonOwnerFails},
		{"AppliedThroughNeverMovesBack", appliedThroughNeverMovesBack},
		{"RollbackLeavesNoGap", rollbackLeavesNoGap},
		{"BookkeepingRows", bookkeepingRows},
		{"NotSetUp", notSetUp},
		{"RestoreScenario", restoreScenario},
		{"CounterSetBackUnderLiveLease", counterSetBackUnderLiveLease},
		{"ExtendKeepsALongTransaction", extendKeepsALongTransaction},
		{"ExtendAfterTakeoverFails", extendAfterTakeoverFails},
		{"AppliedThroughNeverPastTheCounter", appliedThroughNeverPastTheCounter},
	} {
		t.Run(c.name, func(t *testing.T) { c.run(t, h) })
	}
}

func mustAcquire(t *testing.T, s changes.Store, owner string, ttl time.Duration) changes.Lease {
	t.Helper()
	lease, ok, err := s.Acquire(context.Background(), owner, ttl)
	if err != nil || !ok {
		t.Fatalf("%s: acquire = %v %v", owner, ok, err)
	}
	return lease
}

// writePositions reserves n positions for owner in one committed transaction.
func writePositions(t *testing.T, s changes.Store, owner string, n int) (first, last int64) {
	t.Helper()
	ctx := context.Background()
	tx, err := s.Begin(ctx, owner)
	if err != nil {
		t.Fatalf("%s: begin: %v", owner, err)
	}
	defer tx.Rollback(ctx)
	first, last, err = tx.NextPositions(ctx, n)
	if err != nil {
		t.Fatalf("%s: next positions: %v", owner, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("%s: commit: %v", owner, err)
	}
	return first, last
}

// writeMany reserves n positions in transactions of at most 50.
func writeMany(t *testing.T, s changes.Store, owner string, n int) {
	t.Helper()
	for n > 0 {
		k := min(n, 50)
		writePositions(t, s, owner, k)
		n -= k
	}
}

func generations(t *testing.T, s changes.Store) []changes.Generation {
	t.Helper()
	gens, err := s.Generations(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return gens
}

// The leader is cut off mid-write: its connection dies with a write
// transaction open and its lease runs out. The standby takes over and
// continues the positions exactly where the last commit left them, and
// the old leader's late commit is refused as fenced.
func handoverAfterLeaderCutOff(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = time.Second
	a, b := db.Open(t, ttl), db.Open(t, ttl)

	if l := mustAcquire(t, a, "a", ttl); l.Generation != 1 || l.Owner != "a" {
		t.Fatalf("a's lease = %+v", l)
	}
	if first, last := writePositions(t, a, "a", 3); first != 1 || last != 3 {
		t.Fatalf("a's first write = %d..%d", first, last)
	}

	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if first, last, err := tx.NextPositions(ctx, 5); err != nil || first != 4 || last != 8 {
		t.Fatalf("a's open write = %d..%d %v", first, last, err)
	}
	db.CutOff(t, tx)

	// b may take over only once a's lease has run out.
	deadline := time.Now().Add(10 * time.Second)
	var lease changes.Lease
	for {
		l, ok, err := b.Acquire(ctx, "b", ttl)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			lease = l
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("b never acquired the lease")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if lease.Generation != 2 {
		t.Errorf("b's generation = %d, want 2", lease.Generation)
	}
	if first, last := writePositions(t, b, "b", 4); first != 4 || last != 7 {
		t.Errorf("b's write = %d..%d, want 4..7 (right after a's last commit)", first, last)
	}

	if err := tx.Commit(ctx); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("a's late commit = %v, want ErrLeaseLost", err)
	}
	if pos, err := a.Position(ctx); err != nil || pos != 7 {
		t.Errorf("position = %d %v, want 7", pos, err)
	}
	gens := generations(t, a)
	if len(gens) != 2 || gens[0].Start != 1 || gens[0].Owner != "a" || gens[1].Start != 4 || gens[1].Owner != "b" {
		t.Errorf("generations = %+v", gens)
	}
	if _, err := a.Begin(ctx, "a"); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("a's begin after handover = %v, want ErrLeaseLost", err)
	}
}

// A leader that stalls inside a write transaction past its lease keeps
// the standby out while the transaction runs (it holds the lease row),
// and cannot commit once it resumes: the commit-time check reads the
// database clock, not the transaction's start time.
func stalledWriterCannotCommit(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = time.Second
	a, b := db.Open(t, ttl), db.Open(t, ttl)
	mustAcquire(t, a, "a", ttl)

	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if first, last, err := tx.NextPositions(ctx, 2); err != nil || first != 1 || last != 2 {
		t.Fatalf("a's write = %d..%d %v", first, last, err)
	}

	standby := make(chan error, 1)
	go func() {
		time.Sleep(1200 * time.Millisecond) // past a's lease
		_, ok, err := b.Acquire(ctx, "b", ttl)
		if err == nil && ok {
			err = errors.New("b acquired the lease while a's write transaction was open")
		}
		standby <- err
	}()
	// Busy, not idle, so the server does not end the session.
	db.Stall(t, tx, 3*time.Second)
	if err := <-standby; err != nil {
		t.Error(err)
	}
	if err := tx.Commit(ctx); err != changes.ErrLeaseLost {
		t.Errorf("a's late commit = %v, want ErrLeaseLost from the lease check itself", err)
	}

	if l := mustAcquire(t, b, "b", ttl); l.Generation != 2 {
		t.Errorf("b's generation = %d", l.Generation)
	}
	if first, last := writePositions(t, b, "b", 1); first != 1 || last != 1 {
		t.Errorf("b's write = %d..%d, want 1..1 (a's positions never committed)", first, last)
	}
	if gens := generations(t, b); len(gens) != 2 || gens[1].Start != 1 {
		t.Errorf("generations = %+v", gens)
	}
}

// A leader that goes quiet inside a write transaction (a hung process
// whose connection stays up) does not lock the standby out for good: the
// server ends the idle transaction (on Postgres once the lease would have
// lapsed).
func idleWriterFreesTheLease(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = time.Second
	a, b := db.Open(t, ttl), db.Open(t, ttl)
	mustAcquire(t, a, "a", ttl)
	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.NextPositions(ctx, 4); err != nil {
		t.Fatal(err)
	}
	db.KillIdle(t, tx, ttl)
	if l, ok, err := b.Acquire(ctx, "b", ttl); err != nil || !ok || l.Generation != 2 {
		t.Fatalf("b's acquire = %+v %v %v", l, ok, err)
	}
	if first, _ := writePositions(t, b, "b", 1); first != 1 {
		t.Errorf("b's first position = %d, want 1", first)
	}
	if err := tx.Commit(ctx); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("a's late commit = %v, want ErrLeaseLost", err)
	}
}

// Every acquisition records one generation starting right after the last
// position handed out, including a holder reacquiring its own lease.
func generationPerAcquisition(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = 5 * time.Second
	a, b := db.Open(t, ttl), db.Open(t, ttl)

	before := time.Now().Add(-time.Minute)
	if l := mustAcquire(t, a, "a", ttl); l.Generation != 1 || time.Until(l.Expires) <= 0 || time.Until(l.Expires) > ttl+time.Minute {
		t.Errorf("first lease = %+v", l)
	}
	writePositions(t, a, "a", 3)
	if l := mustAcquire(t, a, "a", ttl); l.Generation != 2 {
		t.Errorf("reacquired generation = %d, want 2", l.Generation)
	}
	if ok, err := a.Renew(ctx, "a", ttl); err != nil || !ok {
		t.Fatalf("renew = %v %v", ok, err)
	}
	if err := a.Release(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if l := mustAcquire(t, b, "b", ttl); l.Generation != 3 {
		t.Errorf("b's generation = %d, want 3", l.Generation)
	}
	writePositions(t, b, "b", 2)

	gens := generations(t, b)
	want := []changes.Generation{{Number: 1, Start: 1, Owner: "a"}, {Number: 2, Start: 4, Owner: "a"}, {Number: 3, Start: 4, Owner: "b"}}
	if len(gens) != len(want) {
		t.Fatalf("generations = %+v", gens)
	}
	for i, g := range gens {
		if g.Number != want[i].Number || g.Start != want[i].Start || g.Owner != want[i].Owner || g.At.Before(before) {
			t.Errorf("generation %d = %+v, want %+v", i, g, want[i])
		}
	}

	// The documented JSON shapes.
	lease, gen := db.Doc(t, changes.DocLease), db.Doc(t, changes.GenerationDoc(3))
	var l struct {
		Owner      string    `json:"owner"`
		Expires    time.Time `json:"expires"`
		Generation int64     `json:"generation"`
	}
	var g struct {
		Start int64     `json:"start"`
		Owner string    `json:"owner"`
		At    time.Time `json:"at"`
	}
	if err := json.Unmarshal([]byte(lease), &l); err != nil || l.Owner != "b" || l.Generation != 3 || l.Expires.IsZero() {
		t.Errorf("lease row = %s %v", lease, err)
	}
	if err := json.Unmarshal([]byte(gen), &g); err != nil || g.Start != 4 || g.Owner != "b" || g.At.IsZero() {
		t.Errorf("generation row = %s %v", gen, err)
	}

	// A lease row reset by hand never makes a generation number repeat.
	if err := db.SetDoc(changes.DocLease, `{}`); err != nil {
		t.Fatal(err)
	}
	if l := mustAcquire(t, a, "a", ttl); l.Generation != 4 {
		t.Errorf("generation after a reset lease row = %d, want 4", l.Generation)
	}
}

func vouch(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = 5 * time.Second
	a, b := db.Open(t, ttl), db.Open(t, ttl)

	g1 := mustAcquire(t, a, "a", ttl).GenerationID // generation 1: 1..10
	writePositions(t, a, "a", 10)
	if err := a.Release(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	g2 := mustAcquire(t, b, "b", ttl).GenerationID // generation 2: 11..15
	writePositions(t, b, "b", 5)
	if len(g1) != changes.GenerationIDLength || len(g2) != changes.GenerationIDLength || g1 == g2 {
		t.Fatalf("generation ids %q and %q", g1, g2)
	}
	gens := generations(t, a)
	if len(gens) != 2 || gens[0].ID != g1 || gens[1].ID != g2 {
		t.Fatalf("generations = %+v", gens)
	}
	cluster, err := a.Identity(ctx)
	if err != nil || cluster == "" {
		t.Fatalf("identity = %q %v", cluster, err)
	}

	tx, err := b.Begin(ctx, "b")
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Set(ctx, changes.DocPurgeHorizon, json.RawMessage(`{"n": 5}`)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if h, err := b.PurgeHorizon(ctx); err != nil || h != 5 {
		t.Fatalf("purge horizon = %d %v", h, err)
	}

	check := func(gen string, pos int64, want string) {
		t.Helper()
		got, err := a.Vouch(ctx, cluster, gen, pos)
		if err != nil || got != want {
			t.Errorf("Vouch(%s, %d) = %q %v, want %q", gen, pos, got, err, want)
		}
	}
	check(g1, 4, changes.ReasonPurged)                    // below the horizon
	check(g2, 4, changes.ReasonPurged)                    // below the horizon, whatever the generation
	check(g1, 5, "")                                      // at the horizon
	check(g1, 10, "")                                     // the end of generation 1
	check(g1, 11, changes.ReasonRestored)                 // beyond generation 1
	check(g2, 11, "")                                     // inside generation 2
	check(g2, 15, "")                                     // the counter
	check(g2, 16, changes.ReasonRestored)                 // beyond the counter
	check("0123456789abcdef", 12, changes.ReasonRestored) // unknown generation
	check("", 12, changes.ReasonRestored)
	check(g2[:8], 12, changes.ReasonRestored)
	check("0123456789abcdef", 2, changes.ReasonRestored) // unknown, even below the horizon

	// Another cluster's cursor, whatever it says.
	for _, other := range []string{"", "1", cluster + "0"} {
		if got, err := a.Vouch(ctx, other, g2, 12); err != nil || got != changes.ReasonRestored {
			t.Errorf("Vouch from cluster %q = %q %v, want restored", other, got, err)
		}
	}

	// A restore to an earlier point brings the counter back: cursors from
	// the lost stretch now lie beyond their generation's range.
	db.SetCounter(t, 12)
	check(g2, 12, "")
	check(g2, 13, changes.ReasonRestored)
	check(g2, 15, changes.ReasonRestored)
	check(g1, 10, "")
}

// A generation row removed by the purge is not a restore: a cursor of a
// purged generation answers purged, a cursor of a generation the database
// never had (or lost to a restore) answers restored. Each Acquire is a
// server start.
func vouchAfterGenerationPurge(t *testing.T, h Harness) {
	const ttl = 5 * time.Second
	ctx := context.Background()
	type world struct {
		w       changes.Store
		p       changes.Purger
		cluster string
		db      Database
	}
	open := func(t *testing.T) world {
		db := h.Database(t, SetUp)
		w := db.Open(t, ttl)
		p, ok := w.(changes.Purger)
		if !ok {
			t.Skip("the store does not purge")
		}
		cluster, err := w.Identity(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return world{w, p, cluster, db}
	}
	// start is a server start: a new generation, then n positions.
	start := func(t *testing.T, x world, n int) string {
		t.Helper()
		g := mustAcquire(t, x.w, "w", ttl).GenerationID
		writeMany(t, x.w, "w", n)
		return g
	}
	// purge moves the horizon to n, as purged entries would, and purges
	// the generation rows; it returns how many went.
	purge := func(t *testing.T, x world, n int64) int {
		t.Helper()
		tx, err := x.w.Begin(ctx, "w")
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Set(ctx, changes.DocPurgeHorizon, json.RawMessage(fmt.Sprintf(`{"n": %d}`, n))); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		gone, err := x.p.PurgeGenerations(ctx, "w", ttl)
		if err != nil {
			t.Fatal(err)
		}
		return gone
	}
	check := func(t *testing.T, x world, gen string, pos int64, want string) {
		t.Helper()
		if got, err := x.w.Vouch(ctx, x.cluster, gen, pos); err != nil || got != want {
			t.Errorf("Vouch(%s, %d) = %q %v, want %q", gen, pos, got, err, want)
		}
	}
	const never = "0123456789abcdef"

	t.Run("restart then purge", func(t *testing.T) {
		x := open(t)
		g1 := start(t, x, 10) // 1..10, the device's cursor at 10
		g2 := start(t, x, 10) // 11..20
		if n := purge(t, x, 15); n != 1 {
			t.Fatalf("purged %d generations, want 1", n)
		}
		check(t, x, g1, 10, changes.ReasonPurged)
		check(t, x, g1, 3, changes.ReasonPurged)
		check(t, x, g2, 15, "")
		check(t, x, g2, 14, changes.ReasonPurged)
		check(t, x, g2, 21, changes.ReasonRestored)
		check(t, x, never, 18, changes.ReasonRestored) // inside a kept generation's range
		check(t, x, never, 21, changes.ReasonRestored) // past the counter
	})

	t.Run("several restarts then purge", func(t *testing.T) {
		x := open(t)
		g1 := start(t, x, 10) // 1..10
		g2 := start(t, x, 10) // 11..20
		g3 := start(t, x, 10) // 21..30
		g4 := start(t, x, 10) // 31..40
		if n := purge(t, x, 35); n != 3 {
			t.Fatalf("purged %d generations, want 3", n)
		}
		check(t, x, g1, 7, changes.ReasonPurged)
		check(t, x, g2, 15, changes.ReasonPurged)
		check(t, x, g3, 30, changes.ReasonPurged)
		check(t, x, g4, 34, changes.ReasonPurged)
		check(t, x, g4, 35, "")
		check(t, x, never, 31, changes.ReasonRestored)
	})

	t.Run("purge then restart", func(t *testing.T) {
		x := open(t)
		start(t, x, 10)       // 1..10
		g2 := start(t, x, 10) // 11..20, the device's cursor at 20
		if n := purge(t, x, 12); n != 1 {
			t.Fatalf("first purge: %d generations, want 1", n)
		}
		check(t, x, g2, 20, "")
		start(t, x, 10) // 21..30
		if n := purge(t, x, 25); n != 1 {
			t.Fatalf("second purge: %d generations, want 1", n)
		}
		check(t, x, g2, 20, changes.ReasonPurged)
		check(t, x, never, 20, changes.ReasonPurged) // indistinguishable from a purged one, and below the horizon
		check(t, x, never, 26, changes.ReasonRestored)
	})

	t.Run("the horizon set back below a purged generation", func(t *testing.T) {
		x := open(t)
		g1 := start(t, x, 10)
		start(t, x, 10)
		purge(t, x, 15)
		check(t, x, g1, 10, changes.ReasonPurged)
		// The horizon goes back by hand, as a restore of the purge_horizon
		// row alone would: the purge no longer explains the cursor.
		if err := x.db.SetDoc(changes.DocPurgeHorizon, `{"n": 0}`); err != nil {
			t.Fatal(err)
		}
		check(t, x, g1, 10, changes.ReasonRestored)
	})

	t.Run("a real restore after a purge", func(t *testing.T) {
		x := open(t)
		g1 := start(t, x, 10) // 1..10
		start(t, x, 10)       // 11..20
		purge(t, x, 15)       // generation 1 goes
		restore := x.db.Backup(t)
		g3 := start(t, x, 20) // 21..40, the device's cursor at 35
		check(t, x, g3, 35, "")
		restore()
		check(t, x, g3, 35, changes.ReasonRestored)
		check(t, x, g1, 10, changes.ReasonPurged) // still explained by the purge
		// The restored database writes the lost positions again, from a
		// fresh process (the old one's counter guard refuses).
		w := x.db.Open(t, ttl)
		g3b := mustAcquire(t, w, "w", ttl).GenerationID
		writeMany(t, w, "w", 20)
		check(t, x, g3, 35, changes.ReasonRestored)
		check(t, x, g3b, 35, "")
	})

	t.Run("a restore to before the device's generation existed", func(t *testing.T) {
		x := open(t)
		start(t, x, 10)       // 1..10
		g2 := start(t, x, 10) // 11..20
		purge(t, x, 15)       // generation 1 goes
		restore := x.db.Backup(t)
		g3 := start(t, x, 20) // 21..40
		if n := purge(t, x, 38); n != 1 {
			t.Fatalf("purged %d generations, want 1", n)
		}
		check(t, x, g3, 30, changes.ReasonPurged)
		check(t, x, g2, 18, changes.ReasonPurged)
		restore() // counter 20, horizon 15, only generation 2 recorded
		check(t, x, g3, 30, changes.ReasonRestored)
		check(t, x, g3, 21, changes.ReasonRestored)
		check(t, x, g2, 18, "")
		// The restored database starts again and purges generation 2: the
		// device's position lies inside the new generation, not below it.
		w := x.db.Open(t, ttl)
		mustAcquire(t, w, "w", ttl)
		writeMany(t, w, "w", 20) // 21..40 again
		p := w.(changes.Purger)
		tx, err := w.Begin(ctx, "w")
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Set(ctx, changes.DocPurgeHorizon, json.RawMessage(`{"n": 25}`)); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if n, err := p.PurgeGenerations(ctx, "w", ttl); err != nil || n != 1 {
			t.Fatalf("purge on the restored database: %d %v", n, err)
		}
		check(t, x, g3, 30, changes.ReasonRestored)
		check(t, x, g2, 18, changes.ReasonPurged)
	})
}

func renewByNonOwnerFails(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = 5 * time.Second
	a, b := db.Open(t, ttl), db.Open(t, ttl)
	mustAcquire(t, a, "a", ttl)

	if ok, err := b.Renew(ctx, "b", ttl); err != nil || ok {
		t.Errorf("renew by b = %v %v, want false", ok, err)
	}
	if _, ok, err := b.Acquire(ctx, "b", ttl); err != nil || ok {
		t.Errorf("acquire by b = %v %v, want false", ok, err)
	}
	if err := b.Release(ctx, "b"); err != nil {
		t.Errorf("release by b: %v", err)
	}
	if _, err := b.Begin(ctx, "b"); err != changes.ErrLeaseLost {
		t.Errorf("begin by b = %v, want ErrLeaseLost", err)
	}
	if ok, err := a.Renew(ctx, "a", ttl); err != nil || !ok {
		t.Errorf("renew by a = %v %v, want true (b's release must not free a's lease)", ok, err)
	}
	if err := a.Release(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if ok, err := a.Renew(ctx, "a", ttl); err != nil || ok {
		t.Errorf("renew after release = %v %v, want false", ok, err)
	}
	if gens := generations(t, a); len(gens) != 1 {
		t.Errorf("renew and release recorded generations: %+v", gens)
	}
}

func appliedThroughNeverMovesBack(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = 5 * time.Second
	s := db.Open(t, ttl)
	mustAcquire(t, s, "a", ttl)

	tx, err := s.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.NextPositions(ctx, 10); err != nil {
		t.Fatal(err)
	}
	for _, pos := range []int64{10, 10} {
		if err := tx.SetAppliedThrough(ctx, pos); err != nil {
			t.Fatalf("set %d: %v", pos, err)
		}
	}
	if err := tx.SetAppliedThrough(ctx, 9); err == nil {
		t.Error("moving back inside a transaction was allowed")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	tx, err = s.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.SetAppliedThrough(ctx, 3); err == nil {
		t.Error("moving back in a later transaction was allowed")
	}
	tx.Rollback(ctx)
	if n, err := s.AppliedThrough(ctx); err != nil || n != 10 {
		t.Errorf("applied through = %d %v, want 10", n, err)
	}
}

func rollbackLeavesNoGap(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = 5 * time.Second
	s := db.Open(t, ttl)
	mustAcquire(t, s, "a", ttl)

	tx, err := s.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if first, last, err := tx.NextPositions(ctx, 5); err != nil || first != 1 || last != 5 {
		t.Fatalf("reserved %d..%d %v", first, last, err)
	}
	if first, last, err := tx.NextPositions(ctx, 2); err != nil || first != 6 || last != 7 {
		t.Fatalf("second reservation %d..%d %v", first, last, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Errorf("second rollback: %v", err)
	}
	if first, last := writePositions(t, s, "a", 3); first != 1 || last != 3 {
		t.Errorf("after a rollback: %d..%d, want 1..3", first, last)
	}
	if pos, err := s.Position(ctx); err != nil || pos != 3 {
		t.Errorf("position = %d %v", pos, err)
	}
}

func bookkeepingRows(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = 5 * time.Second
	s := db.Open(t, ttl)
	mustAcquire(t, s, "a", ttl)

	tx, err := s.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, ok, err := tx.Get(ctx, changes.DocFeedPosition); err != nil || ok {
		t.Errorf("feed position before any write: %v %v", ok, err)
	}
	feedPos, feedDoc := h.FeedPosition()
	if err := tx.SetFeedPosition(ctx, feedPos); err != nil {
		t.Fatal(err)
	}
	if err := tx.Set(ctx, changes.DocConfigHash, json.RawMessage(`{"hash": "abc"}`)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Set(ctx, changes.DocConfigHash, json.RawMessage(`{"hash": "def"}`)); err != nil {
		t.Fatal(err)
	}
	for _, doc := range []string{changes.DocLease, changes.DocPosition, changes.DocAppliedThrough, changes.GenerationDoc(9), "generation:9"} {
		if err := tx.Set(ctx, doc, json.RawMessage(`{"n": 1}`)); err == nil {
			t.Errorf("Set(%s) was allowed", doc)
		}
	}
	for _, bad := range []string{`[1]`, `null`, `"x"`, `{`} {
		if err := tx.Set(ctx, changes.DocSetupEnd, json.RawMessage(bad)); err == nil {
			t.Errorf("Set(%s) was allowed", bad)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err == nil {
		t.Error("a second commit succeeded")
	}

	tx, err = s.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	data, ok, err := tx.Get(ctx, changes.DocFeedPosition)
	if err != nil || !ok || !sameJSON(data, feedDoc) {
		t.Errorf("Get(%s) = %s %v %v, want %s", changes.DocFeedPosition, data, ok, err, feedDoc)
	}
	data, ok, err = tx.Get(ctx, changes.DocConfigHash)
	var v map[string]string
	if err == nil && ok {
		err = json.Unmarshal(data, &v)
	}
	if err != nil || !ok || len(v) != 1 || v["hash"] != "def" {
		t.Errorf("Get(%s) = %s %v %v, want {\"hash\": \"def\"}", changes.DocConfigHash, data, ok, err)
	}
}

// sameJSON reports whether two JSON texts hold the same value.
func sameJSON(a []byte, b string) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

// Every method says ErrNotSetUp, rather than a raw database error, when
// setup was never applied or its rows are gone.
func notSetUp(t *testing.T, h Harness) {
	ctx := context.Background()
	const ttl = 5 * time.Second
	all := func(t *testing.T, s changes.Store) {
		t.Helper()
		if _, _, err := s.Acquire(ctx, "a", ttl); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("Acquire: %v", err)
		}
		if _, err := s.Renew(ctx, "a", ttl); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("Renew: %v", err)
		}
		if err := s.Release(ctx, "a"); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("Release: %v", err)
		}
		if _, err := s.Begin(ctx, "a"); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("Begin: %v", err)
		}
		if _, err := s.AppliedThrough(ctx); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("AppliedThrough: %v", err)
		}
		if _, err := s.Position(ctx); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("Position: %v", err)
		}
		if _, err := s.PurgeHorizon(ctx); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("PurgeHorizon: %v", err)
		}
		if _, err := s.Generations(ctx); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("Generations: %v", err)
		}
		if _, err := s.Vouch(ctx, "x", "0123456789abcdef", 1); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("Vouch: %v", err)
		}
	}

	t.Run("no schema", func(t *testing.T) {
		db := h.Database(t, NoSetup)
		all(t, db.Open(t, ttl))
	})
	t.Run("no table", func(t *testing.T) {
		db := h.Database(t, NoTable)
		all(t, db.Open(t, ttl))
	})
	t.Run("no rows", func(t *testing.T) {
		db := h.Database(t, SetUp)
		s := db.Open(t, ttl)
		mustAcquire(t, s, "a", ttl)
		// With the lease and position rows left, a write transaction
		// opens; applied_through is gone.
		db.RemoveDocs(t, changes.DocAppliedThrough)
		tx, err := s.Begin(ctx, "a")
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.SetAppliedThrough(ctx, 0); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("SetAppliedThrough: %v", err)
		}
		// Begin reads the position counter for its regression guard; a
		// counter that disappears after Begin is found by NextPositions.
		tx, err = s.Begin(ctx, "a")
		if err != nil {
			t.Fatal(err)
		}
		db.RemoveDocs(t, changes.DocPosition)
		if _, _, err := tx.NextPositions(ctx, 1); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("NextPositions: %v", err)
		}
		db.RemoveDocs(t, changes.DocPosition)
		if _, err := s.Begin(ctx, "a"); !errors.Is(err, changes.ErrNotSetUp) {
			t.Errorf("Begin without the position row: %v", err)
		}
		db.RemoveDocs(t)
		all(t, s)
	})
}

// The chaos tester's restore scenario. Generation 1 writes 1..100 and
// releases; generation 2 writes 101..300 and a device holds a cursor at
// 250. The bookkeeping is then restored to the point after generation 1
// (counter 100, only generation 1 recorded). The writer acquires again,
// which hands out generation number 2 a second time, and writes 200 more,
// so positions 101..300 exist again with other contents. The device's
// cursor must be answered restored throughout, by a writer that remembers
// the lost stretch and by a fresh one that does not.
func restoreScenario(t *testing.T, h Harness) {
	for _, fresh := range []bool{false, true} {
		name := "same store"
		if fresh {
			name = "fresh store"
		}
		t.Run(name, func(t *testing.T) {
			db := h.Database(t, SetUp)
			ctx := context.Background()
			const ttl = 5 * time.Second
			w := db.Open(t, ttl)
			puller := db.Open(t, ttl)

			mustAcquire(t, w, "w", ttl)
			writeMany(t, w, "w", 100)
			if err := w.Release(ctx, "w"); err != nil {
				t.Fatal(err)
			}
			// The backup: every bookkeeping row as it stands now.
			restore := db.Backup(t)

			g2 := mustAcquire(t, w, "w", ttl)
			writeMany(t, w, "w", 200)
			cluster, err := puller.Identity(ctx)
			if err != nil {
				t.Fatal(err)
			}
			vouch := func(gen string, pos int64, want string) {
				t.Helper()
				if got, err := puller.Vouch(ctx, cluster, gen, pos); err != nil || got != want {
					t.Fatalf("Vouch(%s, %d) = %q %v, want %q", gen, pos, got, err, want)
				}
			}
			vouch(g2.GenerationID, 250, "")

			restore()
			vouch(g2.GenerationID, 250, changes.ReasonRestored)
			// The restored lease row is the released one: the old writer
			// is fenced before its counter guard is even asked.
			if _, err := w.Begin(ctx, "w"); !errors.Is(err, changes.ErrLeaseLost) {
				t.Errorf("begin on the restored lease = %v, want ErrLeaseLost", err)
			}

			if fresh {
				w = db.Open(t, ttl)
			}
			g3 := mustAcquire(t, w, "w", ttl)
			if g3.Generation != g2.Generation || g3.GenerationID == g2.GenerationID {
				t.Fatalf("after the restore: generation %d %s, before it %d %s (the number repeats, the id must not)",
					g3.Generation, g3.GenerationID, g2.Generation, g2.GenerationID)
			}
			for range 4 {
				writePositions(t, w, "w", 50)
				vouch(g2.GenerationID, 250, changes.ReasonRestored)
			}
			if pos, err := w.Position(ctx); err != nil || pos != 300 {
				t.Fatalf("position = %d %v, want 300", pos, err)
			}
			vouch(g3.GenerationID, 250, "")
			vouch(g3.GenerationID, 301, changes.ReasonRestored)
			if gens := generations(t, puller); len(gens) != 2 || gens[1].ID != g3.GenerationID || gens[1].Start != 101 {
				t.Errorf("generations = %+v", gens)
			}
		})
	}
}

// The counter is set back under a live lease: the writer's own memory of
// what it committed refuses the next Begin, and a reservation in a
// transaction already open, with ErrRestored. Acquiring again starts a
// new generation after the counter as it now stands; no older generation
// vouches for the positions handed out again, not even one whose next
// generation started above them.
func counterSetBackUnderLiveLease(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = 5 * time.Second
	w := db.Open(t, ttl)
	g := mustAcquire(t, w, "w", ttl) // 1..200
	writeMany(t, w, "w", 200)
	gb := mustAcquire(t, w, "w", ttl) // 201..300
	writeMany(t, w, "w", 100)

	// Under an open transaction: Begin saw 300, the reservation sees 100.
	tx, err := w.Begin(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	db.SetCounter(t, 100)
	if _, _, err := tx.NextPositions(ctx, 1); !errors.Is(err, changes.ErrRestored) {
		t.Fatalf("next positions after the set-back = %v, want ErrRestored", err)
	}
	if err := tx.Commit(ctx); err == nil {
		t.Error("the refused transaction committed")
	}
	if _, err := w.Begin(ctx, "w"); !errors.Is(err, changes.ErrRestored) {
		t.Errorf("begin after the set-back = %v, want ErrRestored", err)
	}
	if pos, err := w.Position(ctx); err != nil || pos != 100 {
		t.Errorf("position = %d %v, want 100 (nothing written after the set-back)", pos, err)
	}

	// Acquiring again is how the writer accepts the counter.
	g2 := mustAcquire(t, w, "w", ttl)
	if first, _ := writePositions(t, w, "w", 200); first != 101 {
		t.Errorf("first position after re-acquiring = %d, want 101", first)
	}
	cluster, err := w.Identity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		gen  string
		pos  int64
		want string
	}{
		{g.GenerationID, 100, ""},
		{g.GenerationID, 150, changes.ReasonRestored}, // handed out again by g2, though gb started at 201
		{gb.GenerationID, 250, changes.ReasonRestored},
		{g2.GenerationID, 250, ""},
	} {
		if got, err := w.Vouch(ctx, cluster, c.gen, c.pos); err != nil || got != c.want {
			t.Errorf("Vouch(%s, %d) = %q %v, want %q", c.gen, c.pos, got, err, c.want)
		}
	}
}

// A write transaction longer than the lease stays the writer's when it
// extends the lease in time: a standby trying to acquire meanwhile is
// told no, and the batch commits.
func extendKeepsALongTransaction(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = time.Second
	a, b := db.Open(t, ttl), db.Open(t, ttl)
	mustAcquire(t, a, "a", ttl)

	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, _, err := tx.NextPositions(ctx, 2); err != nil {
		t.Fatal(err)
	}

	standby := make(chan error, 1)
	go func() {
		defer close(standby)
		time.Sleep(1200 * time.Millisecond) // past the lease Begin gave
		for range 2 {
			if _, ok, err := b.Acquire(ctx, "b", ttl); err != nil || ok {
				standby <- fmt.Errorf("standby's acquire during the transaction = %v %v, want false", ok, err)
				return
			}
		}
	}()
	// Idle between statements, as a feeder waiting on the change feed
	// is, for three leases; each Extend comes within half a lease.
	for end := time.Now().Add(3 * ttl); time.Now().Before(end); {
		time.Sleep(ttl / 2 * 4 / 5)
		if err := tx.Extend(ctx); err != nil {
			t.Fatalf("extend: %v", err)
		}
	}
	if err := <-standby; err != nil {
		t.Error(err)
	}
	if _, _, err := tx.NextPositions(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit after extending: %v", err)
	}
	if pos, err := b.Position(ctx); err != nil || pos != 3 {
		t.Errorf("position = %d %v, want 3", pos, err)
	}
}

// Extend after the lease was lost fails with ErrLeaseLost and the batch
// does not commit. The lease lapses while the transaction is busy, and
// someone takes the lease row over by hand; the hand-written update waits
// for the transaction's lock and lands once Extend has rolled it back.
func extendAfterTakeoverFails(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = time.Second
	a := db.Open(t, ttl)
	mustAcquire(t, a, "a", ttl)

	tx, err := a.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.NextPositions(ctx, 3); err != nil {
		t.Fatal(err)
	}
	// Busy, not idle, so the server does not end the session first.
	db.Stall(t, tx, 1500*time.Millisecond)
	takeover := make(chan error, 1)
	go func() {
		expires := time.Now().Add(time.Hour).UTC().Format("2006-01-02T15:04:05Z")
		takeover <- db.SetDoc(changes.DocLease, fmt.Sprintf(`{"owner": "hand", "expires": %q, "generation": 1}`, expires))
	}()
	time.Sleep(200 * time.Millisecond) // let the takeover queue on the lock
	if err := tx.Extend(ctx); !errors.Is(err, changes.ErrLeaseLost) {
		t.Fatalf("extend after the lease lapsed = %v, want ErrLeaseLost", err)
	}
	if err := <-takeover; err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err == nil {
		t.Error("the batch committed after Extend failed")
	}
	if pos, err := a.Position(ctx); err != nil || pos != 0 {
		t.Errorf("position = %d %v, want 0", pos, err)
	}
	if _, err := a.Begin(ctx, "a"); !errors.Is(err, changes.ErrLeaseLost) {
		t.Errorf("begin after the takeover = %v, want ErrLeaseLost", err)
	}
}

func appliedThroughNeverPastTheCounter(t *testing.T, h Harness) {
	db := h.Database(t, SetUp)
	ctx := context.Background()
	const ttl = 5 * time.Second
	s := db.Open(t, ttl)
	mustAcquire(t, s, "a", ttl)

	tx, err := s.Begin(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := tx.SetAppliedThrough(ctx, 1); err == nil {
		t.Error("applied_through moved past an empty counter")
	}
	if _, _, err := tx.NextPositions(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetAppliedThrough(ctx, 6); err == nil {
		t.Error("applied_through moved past the counter")
	}
	if err := tx.SetAppliedThrough(ctx, 5); err != nil {
		t.Errorf("applied_through to the counter: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := s.AppliedThrough(ctx); err != nil || n != 5 {
		t.Errorf("applied through = %d %v, want 5", n, err)
	}
}
