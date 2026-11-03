package mongodb

// This file is the part of the change feed that needs no server: the
// stream's pipeline, the decoding of its events, their grouping into
// source transactions, the merging of complete groups, and what an event
// that is not a document change makes the feed do (docs/design/mongodb.md,
// sections 4.2, 4.3 and 4.7).

import (
	"encoding/hex"
	"fmt"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
)

// streamPipeline is the change stream's pipeline on the application
// database (design 4.2). Its $match runs on the server: an event on
// since_changes or since_locks other than their drop or rename never
// reaches Since, so its own writes never feed back. The projection keeps
// events to keys and metadata.
func streamPipeline(collections []string) mongo.Pipeline {
	in := make(bson.A, len(collections))
	for i, c := range collections {
		in[i] = c
	}
	return mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "ns.coll", Value: bson.D{{Key: "$in", Value: in}}}},
			bson.D{{Key: "to.coll", Value: bson.D{{Key: "$in", Value: in}}}},
			bson.D{
				{Key: "ns.coll", Value: bson.D{{Key: "$in", Value: bson.A{changes.Table, changes.LocksCollection}}}},
				{Key: "operationType", Value: bson.D{{Key: "$in", Value: bson.A{"drop", "rename"}}}},
			},
			bson.D{{Key: "operationType", Value: bson.D{{Key: "$in", Value: bson.A{"dropDatabase", "invalidate"}}}}},
		}}}}},
		{{Key: "$project", Value: bson.D{
			{Key: "fullDocument", Value: 0},
			{Key: "updateDescription", Value: 0},
			{Key: "fullDocumentBeforeChange", Value: 0},
		}}},
	}
}

// event is one change stream event, reduced to what the feed reads.
type event struct {
	// token is the resume token's _data.
	token string
	op    string
	// coll is ns.coll; to is to.coll of a rename.
	coll, to string
	// id is documentKey._id of a document change, and key its key text.
	id  bson.RawValue
	key string
	// at is the cluster time, wall the commit's wall clock time (UTC).
	at   bson.Timestamp
	wall time.Time
	// lsid (the session id document, as hex) and txn identify the
	// transaction of an event inside one; inTxn is false outside.
	lsid  string
	txn   int64
	inTxn bool
}

// document reports a change to one document.
func (e event) document() bool {
	switch e.op {
	case "insert", "update", "replace", "delete":
		return true
	}
	return false
}

// isControl reports an event that is not a document change and that the
// feed acts on by itself (design 4.7).
func (e event) isControl() bool {
	switch e.op {
	case "drop", "rename", "dropDatabase", "invalidate":
		return true
	}
	return false
}

// keyTypeError is a document whose _id has a type key text cannot carry
// (design 7.1, decision 6): the feed must not move past it.
type keyTypeError struct {
	coll string
	err  error
}

func (e *keyTypeError) Error() string {
	return fmt.Sprintf("collection %s: a document's %v; fix the document or the collection's _id type, the feed does not move past it", e.coll, e.err)
}

// decodeEvent reads one event as the pipeline projects it.
func decodeEvent(raw bson.Raw) (event, error) {
	var e event
	var ok bool
	if e.token, ok = raw.Lookup("_id", "_data").StringValueOK(); !ok {
		return event{}, fmt.Errorf("change stream event without a resume token: %s", raw)
	}
	e.op, _ = raw.Lookup("operationType").StringValueOK()
	e.coll, _ = raw.Lookup("ns", "coll").StringValueOK()
	e.to, _ = raw.Lookup("to", "coll").StringValueOK()
	t, i, ok := raw.Lookup("clusterTime").TimestampOK()
	if !ok {
		return event{}, fmt.Errorf("change stream event %s without a cluster time", e.token)
	}
	e.at = bson.Timestamp{T: t, I: i}
	if w, ok := raw.Lookup("wallTime").DateTimeOK(); ok {
		e.wall = time.UnixMilli(w).UTC()
	} else {
		e.wall = time.Unix(int64(t), 0).UTC()
	}
	if l, ok := raw.Lookup("lsid").DocumentOK(); ok {
		e.lsid = hex.EncodeToString(l)
		if n, ok := raw.Lookup("txnNumber").Int64OK(); ok {
			e.txn, e.inTxn = n, true
		}
	}
	if e.document() {
		id, err := raw.LookupErr("documentKey", "_id")
		if err != nil {
			return event{}, fmt.Errorf("change stream %s event %s without documentKey._id", e.op, e.token)
		}
		e.id = id
		if e.key, err = bsonval.KeyText(id); err != nil {
			return event{}, &keyTypeError{coll: e.coll, err: err}
		}
	}
	return e, nil
}

// tokenTime is the cluster time a resume token's _data begins with: a
// KeyString whose first value is the type byte 0x82 (Timestamp), then
// the seconds and the increment, four bytes each, big-endian.
func tokenTime(data string) (bson.Timestamp, error) {
	raw, err := hex.DecodeString(data)
	if err != nil || len(raw) < 9 || raw[0] != 0x82 {
		return bson.Timestamp{}, fmt.Errorf("%q is not a change stream resume token", data)
	}
	t := uint32(raw[1])<<24 | uint32(raw[2])<<16 | uint32(raw[3])<<8 | uint32(raw[4])
	i := uint32(raw[5])<<24 | uint32(raw[6])<<16 | uint32(raw[7])<<8 | uint32(raw[8])
	return bson.Timestamp{T: t, I: i}, nil
}

// after reports whether cluster time a is later than b.
func after(a, b bson.Timestamp) bool { return a.After(b) }

// group is one source transaction as the stream returns it: the events of
// one multi-document transaction, or a single event outside one.
type group struct {
	events []event
	// at is the cluster time every event of the group carries.
	at bson.Timestamp
	// txn names the transaction (lsid and txnNumber); "" outside one.
	txn string
	// control is an event that is not a document change: a group of its
	// own, complete at once.
	control bool
}

func txnKey(e event) string {
	if !e.inTxn {
		return ""
	}
	return fmt.Sprintf("%s/%d", e.lsid, e.txn)
}

// grouper groups the stream's events (design 4.3). A group is complete
// when the next event belongs to another group, or when a post-batch
// resume token's cluster time has passed the group's; never at a batch
// boundary as such, since one transaction may span several batches.
type grouper struct {
	open  *group
	ready []group
}

// add takes the next event of the stream.
func (g *grouper) add(e event) error {
	if g.open != nil && e.inTxn && g.open.txn == txnKey(e) {
		if e.at != g.open.at {
			return fmt.Errorf("change stream: events of one transaction carry the cluster times %v and %v", g.open.at, e.at)
		}
		g.open.events = append(g.open.events, e)
		return nil
	}
	g.close()
	gr := group{events: []event{e}, at: e.at, txn: txnKey(e), control: e.isControl()}
	if gr.control {
		g.ready = append(g.ready, gr)
		return nil
	}
	g.open = &gr
	return nil
}

// close completes the open group.
func (g *grouper) close() {
	if g.open != nil {
		g.ready = append(g.ready, *g.open)
		g.open = nil
	}
}

// batchEnd takes the post-batch resume token of a batch the stream has
// returned in full: the open group is complete once the token's cluster
// time has passed the group's.
func (g *grouper) batchEnd(pbrt string) error {
	if g.open == nil || pbrt == "" {
		return nil
	}
	ts, err := tokenTime(pbrt)
	if err != nil {
		return err
	}
	if after(ts, g.open.at) {
		g.close()
	}
	return nil
}

// pending is the group still open, nil when there is none.
func (g *grouper) pending() *group { return g.open }

// idle reports that nothing is open or waiting to be applied.
func (g *grouper) idle() bool { return g.open == nil && len(g.ready) == 0 }

// readyDocs counts the document events of the complete groups.
func (g *grouper) readyDocs() int {
	n := 0
	for _, gr := range g.ready {
		n += len(gr.events)
	}
	return n
}

// docRef names one document of a collection by its key text.
type docRef struct{ coll, key string }

// take removes and returns the next run of complete groups to apply as
// one source transaction (design 4.3, decision 5): a control event alone,
// or consecutive groups up to maxDocs distinct documents, the first one
// whole whatever its size. Nothing open is ever taken.
func (g *grouper) take(maxDocs int) []group {
	if len(g.ready) == 0 {
		return nil
	}
	if g.ready[0].control {
		out := g.ready[:1:1]
		g.ready = g.ready[1:]
		return out
	}
	seen := map[docRef]bool{}
	n := 0
	for n < len(g.ready) && !g.ready[n].control {
		add := 0
		for _, e := range g.ready[n].events {
			if r := (docRef{e.coll, e.key}); e.document() && !seen[r] {
				seen[r] = true
				add++
			}
		}
		if n > 0 && len(seen) > maxDocs {
			break
		}
		n++
	}
	out := slices.Clone(g.ready[:n])
	g.ready = g.ready[n:]
	return out
}

// runDoc is one document a run changes.
type runDoc struct {
	coll, key string
	id        bson.RawValue
	// first and firstWall are the cluster time and wall time of the
	// document's first event in the run, and firstGroup the index of its
	// group; firstDelete says that event is a delete, and multi that the
	// document's events span more than one group.
	first       bson.Timestamp
	firstWall   time.Time
	firstGroup  int
	firstDelete bool
	multi       bool
}

func (d runDoc) ref() docRef { return docRef{d.coll, d.key} }

// run is the merged groups applied as one source transaction.
type run struct {
	groups []group
	// docs are the distinct documents changed, in the order of their last
	// event.
	docs []runDoc
	// at is the last group's cluster time, which every document is read
	// at; last is the last event.
	at   bson.Timestamp
	last event
}

func newRun(gs []group) run {
	r := run{groups: gs}
	if len(gs) == 0 {
		return r
	}
	lastGroup := gs[len(gs)-1]
	r.at, r.last = lastGroup.at, lastGroup.events[len(lastGroup.events)-1]
	pos := map[docRef]int{}
	for gi, gr := range gs {
		for _, e := range gr.events {
			if !e.document() {
				continue
			}
			ref := docRef{e.coll, e.key}
			d := runDoc{coll: e.coll, key: e.key, id: e.id, first: e.at, firstWall: e.wall, firstGroup: gi, firstDelete: e.op == "delete"}
			if i, ok := pos[ref]; ok {
				old := r.docs[i]
				d.first, d.firstWall, d.firstGroup, d.firstDelete = old.first, old.firstWall, old.firstGroup, old.firstDelete
				d.multi = old.multi || old.firstGroup != gi
				r.docs = slices.Delete(r.docs, i, i+1)
				for k, v := range pos {
					if v > i {
						pos[k] = v - 1
					}
				}
			}
			pos[ref] = len(r.docs)
			r.docs = append(r.docs, d)
		}
	}
	return r
}

// txn is the source transaction of the run: each document present in
// images (read at the run's cluster time) is an upsert with the values
// rowOf gives, each absent one a delete. The commit time is the last
// event's wall time, the feed position its token; there is no
// visibility wait (design 4.5), so XID stays empty.
func (r run) txn(images map[docRef]bson.Raw, rowOf func(coll string, doc bson.Raw) map[string]any) apply.Txn {
	t := apply.Txn{CommitAt: r.last.wall, FeedPosition: r.last.token}
	for _, d := range r.docs {
		if doc, ok := images[d.ref()]; ok {
			t.Changes = append(t.Changes, apply.Change{Table: d.coll, Op: apply.Insert, Key: d.key, Values: rowOf(d.coll, doc)})
		} else {
			t.Changes = append(t.Changes, apply.Change{Table: d.coll, Op: apply.Delete, OldKey: d.key})
		}
	}
	return t
}

// controlKind is what an event makes the feed do.
type controlKind string

const (
	// ctlData: a document change, applied in its group.
	ctlData controlKind = "data"
	// ctlRebuild: the groups before it are applied, the rebuild mark is
	// set from its token for the tables named (none: every table), and
	// the stream resumes after it once the rebuild ran.
	ctlRebuild controlKind = "rebuild"
	// ctlNotSetUp: since_changes or since_locks was dropped or renamed;
	// the session ends with changes.ErrNotSetUp.
	ctlNotSetUp controlKind = "not-set-up"
	// ctlIgnore: nothing to do (dropDatabase is followed by invalidate,
	// which rebuilds; a collection that is not configured).
	ctlIgnore controlKind = "ignore"
)

// control is what the feed does with an event.
type control struct {
	kind   controlKind
	tables []string
}

// controlOf is the event table of design 4.7.
func controlOf(e event, configured []string) control {
	own := func(c string) bool { return c == changes.Table || c == changes.LocksCollection }
	switch e.op {
	case "insert", "update", "replace", "delete":
		return control{kind: ctlData}
	case "drop", "rename":
		if own(e.coll) || own(e.to) {
			return control{kind: ctlNotSetUp}
		}
		var tables []string
		for _, c := range []string{e.coll, e.to} {
			if c != "" && slices.Contains(configured, c) && !slices.Contains(tables, c) {
				tables = append(tables, c)
			}
		}
		if len(tables) == 0 {
			return control{kind: ctlIgnore}
		}
		slices.Sort(tables)
		return control{kind: ctlRebuild, tables: tables}
	case "invalidate":
		return control{kind: ctlRebuild}
	}
	return control{kind: ctlIgnore}
}
