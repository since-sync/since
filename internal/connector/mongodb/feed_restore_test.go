package mongodb

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/engine"
)

// dumpedColl is one collection of a database dump: its options, its
// secondary indexes and its documents.
type dumpedColl struct {
	options bson.Raw
	indexes []bson.Raw
	docs    []bson.Raw
}

// dumpDatabase reads every collection of the fixture database, as
// mongodump does, since_changes and since_locks included.
func (r *feedRun) dumpDatabase() map[string]dumpedColl {
	r.t.Helper()
	ctx := context.Background()
	specs, err := r.db.ListCollectionSpecifications(ctx, bson.D{})
	if err != nil {
		r.t.Fatal(err)
	}
	out := map[string]dumpedColl{}
	for _, s := range specs {
		if strings.HasPrefix(s.Name, "system.") || s.Type != "collection" {
			continue
		}
		d := dumpedColl{options: s.Options}
		cur, err := r.db.Collection(s.Name).Indexes().List(ctx)
		if err != nil {
			r.t.Fatal(err)
		}
		for cur.Next(ctx) {
			if name, _ := cur.Current.Lookup("name").StringValueOK(); name != "_id_" {
				d.indexes = append(d.indexes, append(bson.Raw(nil), cur.Current...))
			}
		}
		cur.Close(ctx)
		cur, err = r.db.Collection(s.Name).Find(ctx, bson.D{})
		if err != nil {
			r.t.Fatal(err)
		}
		for cur.Next(ctx) {
			d.docs = append(d.docs, append(bson.Raw(nil), cur.Current...))
		}
		cur.Close(ctx)
		out[s.Name] = d
	}
	return out
}

// restoreDatabase does what mongorestore --drop does with a dump of the
// whole database: each collection in turn is dropped, created again with
// its options, refilled and indexed.
func (r *feedRun) restoreDatabase(dump map[string]dumpedColl) {
	r.t.Helper()
	ctx := context.Background()
	names := make([]string, 0, len(dump))
	for n := range dump {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		d := dump[n]
		if err := r.db.Collection(n).Drop(ctx); err != nil {
			r.t.Fatal(err)
		}
		opts := options.CreateCollection()
		if v, ok := d.options.Lookup("validator").DocumentOK(); ok {
			opts.SetValidator(v)
		}
		if err := r.db.CreateCollection(ctx, n, opts); err != nil {
			r.t.Fatal(err)
		}
		if len(d.docs) > 0 {
			docs := make([]any, len(d.docs))
			for i, doc := range d.docs {
				docs[i] = doc
			}
			if _, err := r.db.Collection(n).InsertMany(ctx, docs); err != nil {
				r.t.Fatal(err)
			}
		}
		if len(d.indexes) > 0 {
			var specs bson.A
			for _, ix := range d.indexes {
				var spec bson.D
				if err := bson.Unmarshal(ix, &spec); err != nil {
					r.t.Fatal(err)
				}
				var keep bson.D
				for _, e := range spec {
					if e.Key != "v" && e.Key != "ns" {
						keep = append(keep, e)
					}
				}
				specs = append(specs, keep)
			}
			if err := r.db.RunCommand(ctx, bson.D{{Key: "createIndexes", Value: n}, {Key: "indexes", Value: specs}}).Err(); err != nil {
				r.t.Fatal(err)
			}
		}
	}
}

// A dump of the whole database, since_changes included, restored over it
// with every collection dropped and refilled: the feed replays the
// restore's own drops of since_changes and since_locks from the restored,
// older feed position, takes them as a restore rather than as a missing
// setup, rebuilds and streams on; a device whose cursor is past the
// restore point answers 409 restored.
func TestFeedWholeDatabaseRestore(t *testing.T) {
	for _, stopped := range []bool{true, false} {
		name := "running"
		if stopped {
			name = "stopped"
		}
		t.Run(name, func(t *testing.T) {
			r := newFeedRun(t, `"batchRows": 5000`)
			r.start()
			r.settle()
			dump := r.dumpDatabase()

			// Changes after the dump, and a device that pulls them.
			for i := 0; i < 5; i++ {
				r.insert("shift_types", bson.D{{Key: "_id", Value: oid(900 + i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "late"}})
			}
			r.settle()
			p := newPullSide(r)
			set := mustScope(t, "tenant_id:42", "site_id:7")
			pages := p.pages(t, set, "", 0)
			ahead := pages[len(pages)-1].Cursor

			if stopped {
				r.stop()
			}
			r.restoreDatabase(dump)
			// The restore sets applied_through back, as it must: only
			// the moves after it have to go forward.
			r.fault.mu.Lock()
			r.fault.applied = nil
			r.fault.mu.Unlock()
			if stopped {
				r.start()
			}
			r.settle()
			if res := r.feed.lastRebuild(); res.Reason == "" {
				t.Errorf("no rebuild after the restore: %+v", res)
			}
			_, err := p.puller.Pull(context.Background(), set, ahead, 0)
			var ce *engine.CursorError
			if !errors.As(err, &ce) || ce.Reason != changes.ReasonRestored {
				t.Errorf("a cursor past the restore point: %v, want 409 restored", err)
			}
			r.checkEqualsSource()
			r.checkInvariants()
		})
	}
}

// TestFeedCounterBehindEntries: a live mongodump of since_changes without
// --oplog scans documents one by one, so its restore can hold entries and
// an applied_through above the position counter. The guard trips and the
// new generation must start above every entry and applied_through: no
// position is handed out twice, and a device that pulled before, and
// starts over if it is turned away, gets the later deletes.
func TestFeedCounterBehindEntries(t *testing.T) {
	for _, restart := range []bool{true, false} {
		name := "running"
		if restart {
			name = "restarted"
		}
		t.Run(name, func(t *testing.T) { counterBehindEntries(t, restart) })
	}
}

func counterBehindEntries(t *testing.T, restart bool) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	for i := 0; i < 20; i++ {
		r.insert("shift_types", bson.D{{Key: "_id", Value: oid(900 + i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "late"}})
	}
	r.settle()
	p := newPullSide(r)
	set := mustScope(t, "tenant_id:42", "site_id:7")
	pages := p.pages(t, set, "", 0)
	cursor := pages[len(pages)-1].Cursor
	top, applied := r.counters()

	// The counter as the dump took it, before the last entries.
	ctx := context.Background()
	if _, err := r.db.Collection(changes.Table).UpdateOne(ctx, bk(changes.DocPosition), bson.D{{Key: "$set", Value: bson.D{{Key: "data.n", Value: top - 15}}}}); err != nil {
		t.Fatal(err)
	}
	r.fault.mu.Lock()
	r.fault.applied = nil
	r.fault.mu.Unlock()
	if restart {
		r.restart(false)
	}
	for i := 0; i < 5; i++ {
		r.remove("shift_types", oid(900+i))
	}
	r.settle()
	n := r.count(bson.D{{Key: "source_table", Value: "shift_types"}, {Key: "deleted", Value: true}, {Key: "position", Value: bson.D{{Key: "$lte", Value: max(top, applied)}}}, {Key: "doc_id", Value: bson.D{{Key: "$in", Value: bson.A{uid(900), uid(901), uid(902), uid(903), uid(904)}}}}})
	if n != 0 {
		t.Errorf("%d deletes written at positions up to %d, at or below the entries already there", n, max(top, applied))
	}

	// The device: on, or over again after a 409.
	_, err := p.puller.Pull(ctx, set, cursor, 0)
	var ce *engine.CursorError
	switch {
	case errors.As(err, &ce) && ce.Reason == changes.ReasonRestored:
		pages = p.pages(t, set, "", 0)
	case err != nil:
		t.Fatalf("pull after the restore: %v", err)
	default:
		pages = p.pages(t, set, cursor, 0)
	}
	cursor = pages[len(pages)-1].Cursor
	for i := 5; i < 10; i++ {
		r.remove("shift_types", oid(900+i))
	}
	r.settle()
	got := collect(p.pages(t, set, cursor, 0))
	for i := 5; i < 10; i++ {
		if c := got["shift_types/"+uid(900+i)]; c.op != "delete" {
			t.Errorf("shift type %d deleted after the restore: pulled %+v, want a delete", 900+i, c)
		}
	}
	r.checkEqualsSource()
	r.checkInvariants()
}
