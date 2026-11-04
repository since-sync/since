package mongodb

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
)

// fixtureBatch is one batch of a recorded change stream: the events a
// getMore returned (none for an idle one) and its post-batch resume token.
type fixtureBatch struct {
	events []bson.Raw
	pbrt   string
}

// loadEvents reads a fixture of testdata/events, recorded from a 7.0
// server through the feed's pipeline (TestCaptureEvents). Its first batch
// is the stream's opening one.
func loadEvents(t *testing.T, name string) []fixtureBatch {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "events", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var raw []struct {
		Events []json.RawMessage `json:"events"`
		PBRT   string            `json:"pbrt"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	out := make([]fixtureBatch, len(raw))
	for i, b := range raw {
		out[i].pbrt = b.PBRT
		for _, e := range b.Events {
			var doc bson.Raw
			if err := bson.UnmarshalExtJSON(e, true, &doc); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			out[i].events = append(out[i].events, doc)
		}
	}
	return out
}

// replay feeds a fixture to a grouper as the feed does: every event, then
// the end of its batch with the post-batch token. It returns the
// completed groups as lists of event numbers (counted over the whole
// fixture), in the order they completed, with what was complete after
// each batch, and the events of the group still open at the end.
func replay(t *testing.T, name string) (done [][]int, afterBatch [][][]int, open []int, events []event) {
	t.Helper()
	var g grouper
	index := map[string]int{}
	numbers := func(gs []group) [][]int {
		var out [][]int
		for _, gr := range gs {
			var ns []int
			for _, e := range gr.events {
				ns = append(ns, index[e.token])
			}
			out = append(out, ns)
		}
		return out
	}
	for _, b := range loadEvents(t, name) {
		for _, raw := range b.events {
			ev, err := decodeEvent(raw)
			if err != nil {
				t.Fatalf("%s: event %d: %v", name, len(events), err)
			}
			index[ev.token] = len(events)
			events = append(events, ev)
			if err := g.add(ev); err != nil {
				t.Fatalf("%s: event %d: %v", name, len(events)-1, err)
			}
		}
		if err := g.batchEnd(b.pbrt); err != nil {
			t.Fatalf("%s: post-batch token %s: %v", name, b.pbrt, err)
		}
		var ready []group
		for r := g.take(len(events) + 1); len(r) > 0; r = g.take(len(events) + 1) {
			ready = append(ready, r...)
		}
		done = append(done, numbers(ready)...)
		afterBatch = append(afterBatch, numbers(ready))
	}
	if o := g.pending(); o != nil {
		open = numbers([]group{*o})[0]
	}
	return done, afterBatch, open, events
}

func seq(from, to int) []int {
	var out []int
	for i := from; i <= to; i++ {
		out = append(out, i)
	}
	return out
}

func showGroups(gs [][]int) string { return fmt.Sprint(gs) }

// Writes outside a transaction are a group each, even the documents of
// one updateMany; the last one stays open while the post-batch token
// equals its own cluster time.
func TestGroupsNonTransactional(t *testing.T) {
	done, _, open, events := replay(t, "nontxn")
	var want [][]int
	for i := 0; i < 8; i++ {
		want = append(want, []int{i})
	}
	if showGroups(done) != showGroups(want) || !slices.Equal(open, []int{8}) {
		t.Errorf("groups %v, open %v; want %v, open [8]", done, open, want)
	}
	ops := []string{}
	for _, e := range events {
		ops = append(ops, e.op)
		if e.inTxn || e.coll != "a" || e.id.Type == 0 || e.wall.IsZero() || e.at.T == 0 {
			t.Errorf("event %+v", e)
		}
	}
	if got := strings.Join(ops, " "); got != "insert update replace insert insert update update update delete" {
		t.Errorf("ops %s", got)
	}
}

// A transaction is one group, across collections, closed by the next
// event of another group; two transactions in a row are two groups.
func TestGroupsTransactions(t *testing.T) {
	done, _, open, events := replay(t, "txn")
	if want := [][]int{{0}, {1, 2, 3}, {4}}; showGroups(done) != showGroups(want) || !slices.Equal(open, []int{5}) {
		t.Errorf("groups %v, open %v; want %v, open [5]", done, open, want)
	}
	if !events[1].inTxn || events[1].lsid == "" || events[1].lsid != events[4].lsid || events[1].txn == events[4].txn {
		t.Errorf("transaction identity: %+v %+v", events[1], events[4])
	}
}

// A transaction written as several applyOps oplog entries comes back as
// one run of events over several getMore batches: it is never closed at a
// batch boundary, only by the next event of another group.
func TestGroupsSplitOverApplyOps(t *testing.T) {
	done, after, open, _ := replay(t, "applyops")
	if want := [][]int{seq(0, 23)}; showGroups(done) != showGroups(want) || !slices.Equal(open, []int{24}) {
		t.Errorf("groups %v, open %v; want one group of the 24 inserts, open [24]", done, open)
	}
	batches := 0
	for i, b := range after[:len(after)-2] {
		if len(b) > 0 {
			t.Errorf("a group completed at the end of batch %d: %v", i, b)
		}
		batches++
	}
	if batches < 4 {
		t.Errorf("the fixture spans %d batches before the next event, want several", batches)
	}
}

// The last group before an idle period completes when an idle getMore's
// post-batch token passes its cluster time, and not before.
func TestGroupsIdleTokenClosesTheLastGroup(t *testing.T) {
	done, after, open, _ := replay(t, "idle")
	if want := [][]int{{0, 1}}; showGroups(done) != showGroups(want) || open != nil {
		t.Errorf("groups %v, open %v; want the transaction closed by the idle token", done, open)
	}
	if last := after[len(after)-1]; showGroups(last) != "[[0 1]]" {
		t.Errorf("the group completed before the token passed it: %v", after)
	}
}

// Since's own writes (entries, bookkeeping, the lease and the counter in
// since_changes, the lock buckets) never reach the feed: the $match on the
// server drops them, in and out of transactions.
func TestStreamDropsOwnWrites(t *testing.T) {
	_, _, _, events := replay(t, "self")
	var colls []string
	for _, e := range events {
		colls = append(colls, e.coll)
	}
	if !slices.Equal(colls, []string{"a", "b"}) {
		t.Errorf("events on %v, want only the synced writes on a and b", colls)
	}
	p := streamPipeline([]string{"a", "b"})
	ej, err := bson.MarshalExtJSON(bson.D{{Key: "p", Value: p}}, false, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`{"ns.coll":{"$in":["a","b"]}}`, `{"to.coll":{"$in":["a","b"]}}`,
		`{"ns.coll":{"$in":["since_changes","since_locks"]},"operationType":{"$in":["drop","rename"]}}`,
		`{"operationType":{"$in":["dropDatabase","invalidate"]}}`,
		`{"$project":{"fullDocument":0,"updateDescription":0,"fullDocumentBeforeChange":0}}`,
	} {
		if !strings.Contains(string(ej), want) {
			t.Errorf("the pipeline %s lacks %s", ej, want)
		}
	}
}

// The events that are not document changes (design 4.7): each is a group
// of its own, complete at once, and says what the feed does.
func TestControlEvents(t *testing.T) {
	done, _, open, events := replay(t, "ddl")
	var want [][]int
	for i := 0; i <= 10; i++ {
		want = append(want, []int{i})
	}
	if showGroups(done) != showGroups(want) || open != nil {
		t.Errorf("groups %v, open %v, want each event its own group", done, open)
	}
	configured := []string{"a", "b"}
	var got []string
	for _, e := range events {
		c := controlOf(e, configured)
		got = append(got, fmt.Sprintf("%s:%s%v", e.op, c.kind, c.tables))
	}
	wantText := "insert:data[] drop:rebuild[a] insert:data[] rename:rebuild[b] rename:rebuild[a] insert:data[] " +
		"drop:not-set-up[] drop:rebuild[a] drop:not-set-up[] dropDatabase:ignore[] invalidate:rebuild[]"
	if strings.Join(got, " ") != wantText {
		t.Errorf("control actions\n got %s\nwant %s", strings.Join(got, " "), wantText)
	}
}

// Consecutive complete groups merge into one source transaction of up to
// batchRows documents, never splitting a group and never past a control
// event; the merged run is read at its last group's cluster time.
func TestMergeRuns(t *testing.T) {
	var g grouper
	var events []event
	for _, b := range loadEvents(t, "nontxn") {
		for _, raw := range b.events {
			ev, err := decodeEvent(raw)
			if err != nil {
				t.Fatal(err)
			}
			events = append(events, ev)
			if err := g.add(ev); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Events 0 to 7 are complete: documents 1, 1, 1, 2, 3, 1, 2, 3.
	first := g.take(2)
	if len(first) != 4 {
		t.Fatalf("first run of %d groups, want 4 (documents 1 and 2)", len(first))
	}
	r := newRun(first)
	if r.at != events[3].at || r.last.token != events[3].token || len(r.docs) != 2 {
		t.Errorf("run at %v, last %s, %d documents", r.at, r.last.token, len(r.docs))
	}
	if second := g.take(2); len(second) != 2 {
		t.Errorf("second run of %d groups, want 2 (documents 3 and 1)", len(second))
	}
	if third := g.take(2); len(third) != 2 {
		t.Errorf("third run of %d groups, want the last two complete ones (documents 2 and 3)", len(third))
	}
	if more := g.take(2); len(more) != 0 {
		t.Errorf("an open group was taken: %v", more)
	}

	// A group larger than batchRows is taken whole.
	var big grouper
	for _, b := range loadEvents(t, "applyops") {
		for _, raw := range b.events {
			ev, _ := decodeEvent(raw)
			big.add(ev)
		}
	}
	if run := big.take(5); len(run) != 1 || len(newRun(run).docs) != 24 {
		t.Errorf("the 24-document transaction was split: %d groups", len(run))
	}

	// A control event stands alone.
	var ddl grouper
	for _, b := range loadEvents(t, "ddl") {
		for _, raw := range b.events {
			ev, _ := decodeEvent(raw)
			ddl.add(ev)
		}
	}
	if run := ddl.take(100); len(run) != 1 || run[0].control {
		t.Errorf("first run %v, want the insert before the drop alone", run)
	}
	if run := ddl.take(100); len(run) != 1 || !run[0].control {
		t.Errorf("second run %v, want the drop alone", run)
	}
}

// The source transaction a run becomes: the documents present at the
// commit are upserts, the ones absent deletes, in the order of their last
// event; the commit time and the feed position are the last event's.
func TestRunTxn(t *testing.T) {
	var g grouper
	for _, b := range loadEvents(t, "txn") {
		for _, raw := range b.events {
			ev, _ := decodeEvent(raw)
			g.add(ev)
		}
	}
	g.take(1) // the insert before the transaction
	r := newRun(g.take(1))
	if len(r.docs) != 3 {
		t.Fatalf("documents %+v", r.docs)
	}
	images := map[docRef]bson.Raw{}
	for _, d := range r.docs {
		if d.coll == "b" {
			raw, _ := bson.Marshal(bson.D{{Key: "_id", Value: int32(2)}, {Key: "v", Value: "x"}})
			images[d.ref()] = raw
		}
	}
	rowOf := func(coll string, doc bson.Raw) map[string]any {
		v, _ := doc.Lookup("v").StringValueOK()
		return map[string]any{"v": v}
	}
	txn := r.txn(images, rowOf)
	var got []string
	for _, c := range txn.Changes {
		got = append(got, fmt.Sprintf("%s %s %s %v", c.Op, c.Table, either(c.Key, c.OldKey), c.Values))
	}
	if want := "delete a 2 map[], insert b 2 map[v:x], delete a 1 map[]"; strings.Join(got, ", ") != want {
		// a/2 was inserted in the transaction and is absent from the
		// images (deleted later): a delete, which writes nothing for a
		// document with no entry.
		t.Errorf("changes %s, want %s", strings.Join(got, ", "), want)
	}
	if txn.FeedPosition != r.last.token || txn.CommitAt != r.last.wall || txn.XID != "" || txn.CommitAt.Location() != time.UTC {
		t.Errorf("txn %+v", txn)
	}
	var _ apply.Txn = txn
}

func either(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// A resume token's cluster time is read from its _data.
func TestTokenTime(t *testing.T) {
	ts, err := tokenTime("826AE93FF70000000C2B0429296E1404")
	if err != nil || ts != (bson.Timestamp{T: 0x6AE93FF7, I: 12}) {
		t.Errorf("tokenTime = %v %v", ts, err)
	}
	if _, err := tokenTime("zz"); err == nil {
		t.Error("a token that is not hex was read")
	}
	if !after(bson.Timestamp{T: 2, I: 1}, bson.Timestamp{T: 1, I: 9}) || after(bson.Timestamp{T: 1, I: 2}, bson.Timestamp{T: 1, I: 2}) {
		t.Error("after")
	}
	var _ = changes.Table
}

// Events of one transaction with different cluster times are refused:
// the grouping depends on their being equal.
func TestGroupClusterTimeAssertion(t *testing.T) {
	var events []event
	for _, b := range loadEvents(t, "txn") {
		for _, raw := range b.events {
			ev, _ := decodeEvent(raw)
			events = append(events, ev)
		}
	}
	var g grouper
	g.add(events[1])
	bad := events[2]
	bad.at.I++
	if err := g.add(bad); err == nil {
		t.Error("a transaction's events with different cluster times were grouped")
	}
}
