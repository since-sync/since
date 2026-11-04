package mongodb

import (
	"context"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// Every new generation, and every rebuild that is not a generation change,
// says why in a stable `cause` attribute: restore_detected, token_lost,
// operator_rebuild on the line that acquires the generation (with the
// generation it replaces), collection_dropped and collection_renamed on
// the line that marks the collection rebuild.

// causeLines are the log lines that carry cause=want.
func causeLines(logs, want string) []string {
	var out []string
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, "cause="+want+" ") || strings.HasSuffix(l, "cause="+want) {
			out = append(out, l)
		}
	}
	return out
}

var genAttr = regexp.MustCompile(`(?:^| )"?(generation|previous generation)"?=(\d+)`)

// generations reads the numbers of a lease line: the new generation and
// the one it replaces.
func lineGenerations(t *testing.T, line string) (prev, gen int64) {
	t.Helper()
	got := map[string]int64{}
	for _, m := range genAttr.FindAllStringSubmatch(line, -1) {
		n, _ := strconv.ParseInt(m[2], 10, 64)
		got[m[1]] = n
	}
	g, ok1 := got["generation"]
	p, ok2 := got["previous generation"]
	if !ok1 || !ok2 {
		t.Fatalf("no generation and previous generation in %q", line)
	}
	return p, g
}

func causeRun(t *testing.T) (*feedRun, *syncBuffer) {
	r := newFeedRun(t, `"batchRows": 5000`)
	logs := &syncBuffer{}
	r.log = slog.New(slog.NewTextHandler(logs, nil))
	return r, logs
}

func requireOne(t *testing.T, logs, cause, msg string) string {
	t.Helper()
	lines := causeLines(logs, cause)
	var hit []string
	for _, l := range lines {
		if strings.Contains(l, msg) {
			hit = append(hit, l)
		}
	}
	if len(hit) != 1 {
		t.Fatalf("%d lines %q with cause=%s, want 1:\n%s", len(hit), msg, cause, logs)
	}
	return hit[0]
}

func TestCauseRestoreDetected(t *testing.T) {
	r, logs := causeRun(t)
	r.start()
	r.settle()
	dump := r.dumpDatabase()
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(900)}, {Key: "tenant_id", Value: int32(42)}})
	r.settle()
	r.restoreDatabase(dump)
	r.fault.mu.Lock()
	r.fault.applied = nil
	r.fault.mu.Unlock()
	r.settle()
	// The restore replays two drops (since_changes and since_locks), each
	// a restore signal: at least one bump, every one with its cause.
	var line string
	for _, l := range causeLines(logs.String(), "restore_detected") {
		if strings.Contains(l, "writer lease acquired") {
			line = l
		}
	}
	if line == "" {
		t.Fatalf("no lease line with cause=restore_detected:\n%s", logs.String())
	}
	prev, gen := lineGenerations(t, line)
	if prev < 1 || gen <= prev {
		t.Errorf("previous generation %d, generation %d in %q", prev, gen, line)
	}
}

func TestCauseTokenLost(t *testing.T) {
	r, logs := causeRun(t)
	r.start()
	r.settle()
	r.stop()
	other := mongotest.TempDB(t, r.admin)
	ctx := context.Background()
	cs, err := r.admin.Database(other).Watch(ctx, mongo.Pipeline{})
	if err != nil {
		t.Fatal(err)
	}
	r.admin.Database(other).Collection("x").InsertOne(ctx, bson.D{})
	if !cs.Next(ctx) {
		t.Fatal(cs.Err())
	}
	foreign := tokenData(cs.ResumeToken())
	cs.Close(ctx)
	data, _ := feedPositionData(foreign)
	if _, err := r.db.Collection(changes.Table).UpdateOne(ctx, bk(changes.DocFeedPosition), bson.D{{Key: "$set", Value: bson.D{{Key: "data", Value: data}}}}); err != nil {
		t.Fatal(err)
	}
	r.start()
	r.settle()
	line := requireOne(t, logs.String(), "token_lost", "writer lease acquired")
	if prev, gen := lineGenerations(t, line); gen <= prev {
		t.Errorf("previous generation %d, generation %d in %q", prev, gen, line)
	}
	requireOne(t, logs.String(), "token_lost", "since_changes needs a rebuild")
}

func TestCauseOperatorRebuild(t *testing.T) {
	r, logs := causeRun(t)
	r.start()
	r.settle()
	r.stop()
	if _, err := r.feed.RebuildNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	line := requireOne(t, logs.String(), "operator_rebuild", "writer lease acquired")
	if prev, gen := lineGenerations(t, line); gen <= prev {
		t.Errorf("previous generation %d, generation %d in %q", prev, gen, line)
	}
}

func TestCauseCollectionDropped(t *testing.T) {
	r, logs := causeRun(t)
	r.start()
	r.settle()
	if err := r.db.Collection("shift_types").Drop(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.waitFor("the drop", func() bool { return r.live("shift_types") == 0 })
	requireOne(t, logs.String(), "collection_dropped", "a synced collection was dropped or renamed")
	if n := len(causeLines(logs.String(), "collection_renamed")); n != 0 {
		t.Errorf("a drop logged as a rename:\n%s", logs.String())
	}
}

func TestCauseCollectionRenamed(t *testing.T) {
	r, logs := causeRun(t)
	r.start()
	r.settle()
	err := r.admin.Database("admin").RunCommand(context.Background(), bson.D{{Key: "renameCollection", Value: r.name + ".training_records"}, {Key: "to", Value: r.name + ".tr_old"}}).Err()
	if err != nil {
		t.Fatal(err)
	}
	r.waitFor("the rename away", func() bool { return r.live("training_records") == 0 })
	requireOne(t, logs.String(), "collection_renamed", "a synced collection was dropped or renamed")
}

func TestCauseFirstAcquire(t *testing.T) {
	r, logs := causeRun(t)
	r.start()
	r.settle()
	line := requireOne(t, logs.String(), "first_acquire", "writer lease acquired")
	if prev, gen := lineGenerations(t, line); prev != 0 || gen < 1 {
		t.Errorf("previous generation %d, generation %d in %q", prev, gen, line)
	}
	if n := len(causeLines(logs.String(), "first_acquire")); n != 1 {
		t.Errorf("%d lines with cause=first_acquire, want 1:\n%s", n, logs.String())
	}
}

func TestCauseLeaseExpired(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000, "leaseSeconds": 4, "leaseRenewSeconds": 1`)
	logs := &syncBuffer{}
	r.log = slog.New(slog.NewTextHandler(logs, nil))
	r.start()
	r.settle()
	// Another instance takes the lease over (its own lapsed, as far as the
	// feed can tell) and then lets it run out: the feed's renewal finds the
	// lease gone and it acquires again.
	set := bson.D{{Key: "$set", Value: bson.D{
		{Key: "data.owner", Value: "thief"},
		{Key: "data.expires", Value: time.Now().Add(2 * time.Second)},
	}}}
	if _, err := r.db.Collection(changes.Table).UpdateOne(context.Background(), bk(changes.DocLease), set); err != nil {
		t.Fatal(err)
	}
	r.waitFor("the lease taken again", func() bool { return len(causeLines(logs.String(), "lease_expired")) > 0 })
	line := requireOne(t, logs.String(), "lease_expired", "writer lease acquired")
	if prev, gen := lineGenerations(t, line); prev < 1 || gen <= prev {
		t.Errorf("previous generation %d, generation %d in %q", prev, gen, line)
	}
}

func TestCauseOperatorPurge(t *testing.T) {
	r, logs := causeRun(t)
	r.start()
	r.settle()
	r.stop()
	// The fault wrapper hides the purge methods of the store: purge through
	// a feed over the store itself, as `since purge` does.
	f := NewFeed(r.cat, r.cfg, r.log)
	f.WriteChanges(r.store, r.owner)
	if _, err := f.PurgeNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	line := requireOne(t, logs.String(), "operator_purge", "writer lease acquired")
	if prev, gen := lineGenerations(t, line); gen <= prev {
		t.Errorf("previous generation %d, generation %d in %q", prev, gen, line)
	}
}
