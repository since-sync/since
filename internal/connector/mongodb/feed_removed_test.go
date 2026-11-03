//go:build mongo

package mongodb

// The removedTables keep and delete rules and the rewrite scan of a table
// configured again (build log steps 5, 12 and 13), as
// internal/connector/postgres/rebuild_test.go runs them on Postgres. Pull
// is not built for MongoDB yet, so what a device receives is read from
// since_changes directly: a device whose cursor is at position c receives
// every entry of its scope past c, the live ones as upserts and the
// deleted ones as deletes.

import (
	"context"
	"maps"
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/changes"
)

// received is what a device of tenant 42 with its cursor at position c
// receives of table: per key, "upsert" or "delete", and the entry's
// version.
func (r *feedRun) received(table string, c int64) map[string][2]string {
	r.t.Helper()
	cur, err := r.db.Collection(changes.Table).Find(context.Background(), bson.D{
		{Key: "source_table", Value: table}, {Key: "scope", Value: "tenant_id:42"}, {Key: "position", Value: bson.D{{Key: "$gt", Value: c}}}})
	if err != nil {
		r.t.Fatal(err)
	}
	var docs []entryDoc
	if err := cur.All(context.Background(), &docs); err != nil {
		r.t.Fatal(err)
	}
	out := map[string][2]string{}
	for _, d := range docs {
		e := d.entry()
		op, v := "upsert", ""
		if e.Deleted {
			op = "delete"
		}
		if e.Version != nil {
			v = *e.Version
		}
		out[e.DocID] = [2]string{op, v}
	}
	return out
}

// positions are the positions of every live entry, by table and key.
func (r *feedRun) positions() map[string]int64 {
	r.t.Helper()
	cur, err := r.db.Collection(changes.Table).Find(context.Background(), bson.D{
		{Key: "source_table", Value: bson.D{{Key: "$ne", Value: changes.Bookkeeping}}}, {Key: "deleted", Value: false}})
	if err != nil {
		r.t.Fatal(err)
	}
	var docs []entryDoc
	cur.All(context.Background(), &docs)
	out := map[string]int64{}
	for _, d := range docs {
		out[d.SourceTable+"/"+d.DocID] = d.Position
	}
	return out
}

// restartTables restarts the feed with training_records configured or not
// and gadgets configured or not.
func (r *feedRun) restartTables(training, gadgets bool) {
	r.t.Helper()
	r.noTraining = !training
	r.restart(gadgets)
}

// A table that left the configuration keeps its entries ("keep", the
// default) or has them marked deleted ("delete").
func TestRebuildRemovedTable(t *testing.T) {
	for _, mode := range []string{"keep", "delete", ""} {
		t.Run("removedTables "+mode, func(t *testing.T) {
			section := `"batchRows": 5000`
			if mode != "" {
				section += `, "removedTables": "` + mode + `"`
			}
			r := newFeedRun(t, section)
			r.start()
			r.settle()
			live := r.live("training_records")
			if live == 0 {
				t.Fatal("the fixture has no training_records entries")
			}
			before := r.positions()
			r.restartTables(false, false)
			res := r.feed.lastRebuild()
			if res.Reason != changes.RebuildConfigChanged || len(res.Tables) != 0 {
				t.Fatalf("rebuild %+v, want a config-changed rebuild of the removed table alone", res)
			}
			left := r.live("training_records")
			gone := r.count(bson.D{{Key: "source_table", Value: "training_records"}, {Key: "deleted", Value: true}})
			after := r.positions()
			for k, p := range before {
				if k[:len("training_records/")] != "training_records/" && after[k] != p {
					t.Errorf("%s moved from %d to %d", k, p, after[k])
				}
			}
			if mode == "delete" {
				if left != 0 || gone != live || res.Deleted != int64(live) {
					t.Errorf("delete: %d live, %d deleted, rebuild %+v, want all %d marked deleted", left, gone, res, live)
				}
			} else if left != live || res.Deleted != 0 || res.Written != 0 {
				t.Errorf("keep: %d live of %d, rebuild %+v, want them left alone", left, live, res)
			}
			if _, why, _ := r.feedState(); why != "" {
				t.Errorf("the rebuild mark is still set: %q", why)
			}
			if h := r.storedHashes(); h["training_records"] != "" || len(h) != 2 {
				t.Errorf("stored hashes %v: the removed table must be gone", h)
			}
			r.restartTables(false, false)
			if again := r.feed.lastRebuild(); again.Reason != "" {
				t.Errorf("a rebuild ran again: %+v", again)
			}
			r.checkInvariants()
		})
	}
}

// A table removed while changes.removedTables was keep leaves no trace in
// the stored hashes; switching the setting to delete must still mark its
// entries deleted at the next start, because the entries are asked.
func TestRemovedTableKeptThenDeleted(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	r.settle()
	live := r.live("training_records")
	if live == 0 {
		t.Fatal("the fixture has no training_records entries")
	}
	r.restartTables(false, false)
	if left := r.live("training_records"); left != live {
		t.Fatalf("keep: %d live entries of %d", left, live)
	}
	if h := r.storedHashes(); h["training_records"] != "" {
		t.Fatalf("stored hashes %v still know the removed table", h)
	}
	r.section = `"batchRows": 5000, "removedTables": "delete"`
	r.restartTables(false, false)
	res := r.feed.lastRebuild()
	if res.Reason != changes.RebuildConfigChanged || res.Deleted != int64(live) {
		t.Fatalf("rebuild %+v, want a config-changed rebuild that marks all %d entries deleted", res, live)
	}
	if left := r.live("training_records"); left != 0 {
		t.Errorf("%d live entries of the removed table remain", left)
	}
	r.restartTables(false, false)
	if again := r.feed.lastRebuild(); again.Reason != "" {
		t.Errorf("a rebuild ran again: %+v", again)
	}
	r.checkInvariants()
}

// A table added to the configuration is rebuilt at the next start: its
// documents get entries at new positions, past every cursor.
func TestAddedTableIsRebuiltAtNewPositions(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	r.settle()
	if n := r.count(bson.D{{Key: "source_table", Value: "gadgets"}}); n != 0 {
		t.Fatalf("%d entries of a collection that was never configured", n)
	}
	_, applied := r.counters()
	r.restart(true)
	res := r.feed.lastRebuild()
	if res.Reason != changes.RebuildConfigChanged || !slices.Equal(res.Tables, []string{"gadgets"}) {
		t.Fatalf("rebuild %+v, want a config-changed rebuild of gadgets alone", res)
	}
	got := r.received("gadgets", applied)
	if len(got) != 3 {
		t.Errorf("gadgets past the old cursor: %v, want the 3 documents", got)
	}
	r.checkEqualsSource()
}

// A table removed and configured again is rescanned: a device whose cursor
// predates the removal receives what changed while it was not configured,
// the inserts and the deletes, whatever changes.removedTables says.
func TestRemovedTableConfiguredAgain(t *testing.T) {
	for _, mode := range []string{"keep", "delete"} {
		t.Run("removedTables "+mode, func(t *testing.T) {
			r := newFeedRun(t, `"batchRows": 5000, "removedTables": "`+mode+`"`)
			r.configure(true)
			r.start()
			r.settle()
			_, cursor := r.counters()
			if n := r.live("gadgets"); n != 3 {
				t.Fatalf("%d live gadgets entries, want 3", n)
			}
			r.restart(false)
			r.settle()
			if _, ok := r.storedHashes()["gadgets"]; ok {
				t.Fatal("the stored hashes still know the removed table")
			}
			r.update("gadgets", oid(1), bson.D{{Key: "qty", Value: int32(100)}})
			r.insert("gadgets", bson.D{{Key: "_id", Value: oid(10)}, {Key: "tenant_id", Value: int32(42)}, {Key: "qty", Value: int32(10)}})
			r.remove("gadgets", oid(2))
			r.settle()

			r.restart(true)
			if res := r.feed.lastRebuild(); !slices.Equal(res.Tables, []string{"gadgets"}) {
				t.Fatalf("rebuild %+v, want a rebuild of gadgets", res)
			}
			r.settle()
			got := r.received("gadgets", cursor)
			for _, n := range []int{1, 10} {
				if c := got[uid(n)]; c[0] != "upsert" || c[1] != r.version("gadgets", oid(n)) {
					t.Errorf("gadget %d: received %v, want an upsert with the document's version", n, c)
				}
			}
			if c := got[uid(2)]; c[0] != "delete" {
				t.Errorf("gadget 2: received %v, want a delete", c)
			}
			r.checkEqualsSource()
			r.checkInvariants()
		})
	}
}

// A table removed and configured again, with none of its documents
// changed in between, is sent in full to a device installed while it was
// not configured: the kept entries need new positions.
func TestRemovedTableConfiguredAgainReachesNewDevice(t *testing.T) {
	for _, mode := range []string{"keep", "delete"} {
		t.Run("removedTables "+mode, func(t *testing.T) {
			r := newFeedRun(t, `"batchRows": 5000, "removedTables": "`+mode+`"`)
			r.start()
			r.settle()
			r.restart(true) // gadgets is synced, with entries
			r.settle()
			r.restart(false)
			r.settle()
			_, c2 := r.counters() // a device installed now

			r.restart(true)
			if res := r.feed.lastRebuild(); !slices.Equal(res.Tables, []string{"gadgets"}) {
				t.Fatalf("rebuild %+v, want a rebuild of gadgets", res)
			}
			r.settle()
			got := r.received("gadgets", c2)
			for n := 1; n <= 3; n++ {
				if c := got[uid(n)]; c[0] != "upsert" {
					t.Errorf("gadget %d: received %v, want an upsert", n, c)
				}
			}
			before := r.positions()
			r.restart(true)
			if again := r.feed.lastRebuild(); again.Reason != "" {
				t.Errorf("a rebuild ran again: %+v", again)
			}
			if after := r.positions(); !maps.Equal(before, after) {
				t.Error("entries moved at a start with an unchanged configuration")
			}
			r.checkEqualsSource()
			r.checkInvariants()
		})
	}
}

// With removedTables delete, a process killed part way through marking a
// removed table's entries deleted leaves the rest live at their old
// positions. A device installed in that window has a cursor past them, so
// when the table is configured again its documents must be rewritten at
// new positions: the stored hash must not survive the start of the
// removal.
func TestRemovedTableKilledMidDeleteConfiguredAgain(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5, "removedTables": "delete"`)
	r.start()
	r.settle()
	for i := 100; i < 130; i++ {
		r.insert("gadgets", bson.D{{Key: "_id", Value: oid(i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "qty", Value: int32(i)}})
	}
	r.restart(true)
	r.settle()
	live := r.live("gadgets")
	if live < 20 {
		t.Fatalf("%d live gadgets entries, want many", live)
	}

	// The process is killed after the first batch of the removal.
	r.stop()
	r.configure(false)
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.done = cancel, make(chan error, 1)
	r.fault.killAfter(1, cancel)
	r.begin(ctx)
	r.waitFor("the kill", func() bool { return ctx.Err() != nil })
	r.stop()
	left := r.live("gadgets")
	gone := r.count(bson.D{{Key: "source_table", Value: "gadgets"}, {Key: "deleted", Value: true}})
	if gone == 0 || left == 0 {
		t.Fatalf("the kill left %d live and %d deleted gadgets entries, want a removal part way", left, gone)
	}
	t.Logf("killed with %d of %d entries marked deleted", gone, live)
	_, c2 := r.counters() // a device installed in the window

	r.restart(true)
	r.settle()
	got := r.received("gadgets", c2)
	cur, err := r.db.Collection("gadgets").Find(context.Background(), bson.D{{Key: "tenant_id", Value: int32(42)}})
	if err != nil {
		t.Fatal(err)
	}
	want := 0
	for cur.Next(context.Background()) {
		id, _ := cur.Current.Lookup("_id").ObjectIDOK()
		want++
		if c := got[id.Hex()]; c[0] != "upsert" {
			t.Errorf("gadget %s: received %v, want an upsert", id.Hex(), c)
		}
	}
	if want < 20 {
		t.Fatalf("%d gadgets of tenant 42, want many", want)
	}
	r.checkEqualsSource()
	r.checkInvariants()
}
