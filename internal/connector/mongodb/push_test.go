package mongodb

// Push on MongoDB (docs/design/mongodb.md section 8): the decision table of
// the Postgres engine tests on both push paths, two pushes racing on one
// parent (the lock buckets of 8.3), and refusals inside a batch (the rerun
// of 8.4). Entries are written by the tests themselves, on a database of
// their own with no feed running, so each state the feed can leave behind
// is set up exactly.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/scope"
)

const pushTestCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": {
    "work_orders": { "scopes": { "tenant_id": true, "site_id": true }, "conflictResolution": %s },
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"],
                   "conflictResolution": "client" },
    "training_records": { "scopeFk": { "employee_id": "employees" }, "exclude": ["private"], "conflictResolution": "client" }
  }
}`

const scope7 = "site_id:7,tenant_id:42"

// pushWorld is a database of its own with the push fixture collections, a
// connector on a client of its own (its appName lets a fail point hit this
// test's commands only), its pushers on both paths, and an admin client
// that plays the office and the feed.
type pushWorld struct {
	t       *testing.T
	ctx     context.Context
	admin   *mongo.Client
	app     string
	name    string
	db      *mongo.Database
	cfg     *config.Config
	conn    *Connector
	pushers map[string]*engine.Pusher
	pos     int64
}

func newPushWorld(t *testing.T, resolution string) *pushWorld {
	t.Helper()
	admin := mongotest.Client(t, "")
	name := setUpDatabase(t, admin, true)
	w := &pushWorld{t: t, ctx: context.Background(), admin: admin, name: name, db: admin.Database(name), pos: 1000,
		app: mongotest.Name("since-push-")}
	w.fixture()
	cfg, err := config.Parse([]byte(fmt.Sprintf(pushTestCfg, resolution)), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	client := mongotest.Client(t, w.app)
	cat, err := Load(w.ctx, &driverSource{client: client, db: client.Database(name)}, name, "", cfg)
	if err != nil {
		t.Fatal(err)
	}
	cat.conn = &catalogConn{client: client, uri: mongotest.URI(t), cfg: cfg}
	t.Cleanup(cat.conn.close)
	w.cfg = cfg
	w.conn = &Connector{Catalog: cat, close: func() error { return nil }}
	w.pushers = map[string]*engine.Pusher{
		"batched":    w.pusher(w.conn),
		"sequential": w.pusher(sequentialOnly{w.conn}),
	}
	return w
}

func (w *pushWorld) pusher(wr connector.Writer) *engine.Pusher {
	p := engine.NewPusher(w.cfg, w.conn.Tables(), wr, w.conn)
	p.RetryDelay = func() time.Duration { return 10 * time.Millisecond }
	return p
}

// sequentialOnly hides the batch writer, so the engine takes its
// transaction-per-change path.
type sequentialOnly struct{ c *Connector }

func (s sequentialOnly) Begin(ctx context.Context) (connector.Tx, error) { return s.c.Begin(ctx) }

// fixture creates the collections: work_orders and employees with a
// validator, work_orders with a unique code; training_records without one.
func (w *pushWorld) fixture() {
	w.t.Helper()
	orders := bson.D{{Key: "$jsonSchema", Value: bson.D{
		{Key: "bsonType", Value: "object"},
		{Key: "properties", Value: bson.D{
			{Key: "tenant_id", Value: bson.D{{Key: "bsonType", Value: "int"}}},
			{Key: "site_id", Value: bson.D{{Key: "bsonType", Value: "int"}}},
			{Key: "status", Value: bson.D{{Key: "bsonType", Value: "string"}}},
			{Key: "notes", Value: bson.D{{Key: "bsonType", Value: "string"}, {Key: "maxLength", Value: 20}}},
			{Key: "code", Value: bson.D{{Key: "bsonType", Value: "string"}}},
			{Key: "edited_at", Value: bson.D{{Key: "bsonType", Value: "date"}}},
		}},
	}}}
	if err := w.db.CreateCollection(w.ctx, "work_orders", options.CreateCollection().SetValidator(orders)); err != nil {
		w.t.Fatal(err)
	}
	if _, err := w.db.Collection("work_orders").Indexes().CreateOne(w.ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "code", Value: 1}},
		Options: options.Index().SetName("work_orders_code").SetUnique(true).SetPartialFilterExpression(bson.D{{Key: "code", Value: bson.D{{Key: "$exists", Value: true}}}}),
	}); err != nil {
		w.t.Fatal(err)
	}
	employees := bson.D{{Key: "$jsonSchema", Value: bson.D{
		{Key: "bsonType", Value: "object"},
		{Key: "properties", Value: bson.D{
			{Key: "tenant_id", Value: bson.D{{Key: "bsonType", Value: "int"}}},
			{Key: "site_id", Value: bson.D{{Key: "bsonType", Value: "int"}}},
			{Key: "first_name", Value: bson.D{{Key: "bsonType", Value: "string"}}},
			{Key: "password_hash", Value: bson.D{{Key: "bsonType", Value: "string"}}},
		}},
	}}}
	if err := w.db.CreateCollection(w.ctx, "employees", options.CreateCollection().SetValidator(employees)); err != nil {
		w.t.Fatal(err)
	}
	if err := w.db.CreateCollection(w.ctx, "training_records"); err != nil {
		w.t.Fatal(err)
	}
}

func (w *pushWorld) insert(coll string, doc bson.D) {
	w.t.Helper()
	if _, err := w.db.Collection(coll).InsertOne(w.ctx, doc); err != nil {
		w.t.Fatalf("insert into %s: %v", coll, err)
	}
}

func (w *pushWorld) update(coll string, id any, set bson.D) {
	w.t.Helper()
	if _, err := w.db.Collection(coll).UpdateOne(w.ctx, bson.D{{Key: "_id", Value: id}}, bson.D{{Key: "$set", Value: set}}); err != nil {
		w.t.Fatalf("update %s: %v", coll, err)
	}
}

// office writes a work order as the back office would.
func (w *pushWorld) office(id bson.ObjectID, status, at string) {
	w.t.Helper()
	ts, err := time.Parse(time.RFC3339, at)
	if err != nil {
		w.t.Fatal(err)
	}
	w.insert("work_orders", bson.D{{Key: "_id", Value: id}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)},
		{Key: "status", Value: status}, {Key: "notes", Value: ""}, {Key: "edited_at", Value: bson.NewDateTimeFromTime(ts)}})
}

// entry writes the document's entry as the feed would: live or deleted, at
// the next position, under scope.
func (w *pushWorld) entry(table, key, scopeKey, version string, deleted bool) {
	w.t.Helper()
	w.pos++
	at := time.Now().UTC()
	d := entryDoc{SourceTable: table, DocID: key, Scope: scopeKey, Edits: 1, Position: w.pos, Txn: w.pos, ChangedAt: &at, Deleted: deleted}
	if version != "" {
		d.Version = &version
	}
	if _, err := w.db.Collection(changes.Table).InsertOne(w.ctx, d); err != nil {
		w.t.Fatal(err)
	}
}

// stored returns the document as the connector reads it, with its
// version, or false when there is none.
func (w *pushWorld) stored(table, key string) (map[string]any, string, bool) {
	w.t.Helper()
	rows, err := w.conn.Fetch(w.ctx, table, []string{key})
	if err != nil {
		w.t.Fatal(err)
	}
	if len(rows) == 0 {
		return nil, "", false
	}
	return rows[0].Values, rows[0].Version, true
}

// raw is the document as stored, for type checks.
func (w *pushWorld) raw(table string, id any) bson.Raw {
	w.t.Helper()
	raw, err := w.db.Collection(table).FindOne(w.ctx, bson.D{{Key: "_id", Value: id}}).Raw()
	if err != nil {
		w.t.Fatalf("%s %v: %v", table, id, err)
	}
	return raw
}

func (w *pushWorld) push(path string, set scope.Set, cs ...engine.PushChange) []engine.Result {
	w.t.Helper()
	res, err := w.pushers[path].Push(w.ctx, set, cs)
	if err != nil {
		w.t.Fatalf("push: %v", err)
	}
	return res
}

// wireRoundTrip is a row as a device sends it back: the JSON a result
// carried, decoded with UseNumber.
func wireRoundTrip(t *testing.T, row engine.Wire) map[string]any {
	t.Helper()
	b, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func mustScope(t *testing.T, claims ...string) scope.Set {
	t.Helper()
	s, err := scope.Parse(claims)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestPushDecisionTable runs every row of the design's table under every
// strategy, on both push paths, as the Postgres test of the same name does.
func TestPushDecisionTable(t *testing.T) {
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	site8 := mustScope(t, "tenant_id:42", "site_id:8")
	strategies := []struct {
		name, resolution     string
		liveWins, officeWins bool
	}{
		{"client", `"client"`, true, false},
		{"latest", `{ "strategy": "latest", "timestamp": "edited_at" }`, true, true},
		{"create-only", `"create-only"`, false, true},
	}
	n := 5000
	for _, s := range strategies {
		w := newPushWorld(t, s.resolution)
		for _, path := range []string{"batched", "sequential"} {
			t.Run(s.name+"/"+path, func(t *testing.T) {
				w.t = t
				next := func() bson.ObjectID { n++; return oid(n) }
				device := func(id bson.ObjectID, status, version string) engine.PushChange {
					return engine.PushChange{Table: "work_orders", Key: map[string]any{"_id": id.Hex()}, Version: version,
						Values: map[string]any{"tenant_id": 42, "site_id": 7, "status": status, "notes": "", "edited_at": "2026-02-01T00:00:00Z"}}
				}

				// A live document with its entry: the strategy decides.
				live := next()
				w.office(live, "open", "2026-01-01T00:00:00Z")
				_, v, _ := w.stored("work_orders", live.Hex())
				w.entry("work_orders", live.Hex(), scope7, v, false)
				res := w.push(path, site7, device(live, "done", v))[0]
				row, stored, _ := w.stored("work_orders", live.Hex())
				if s.liveWins {
					if res.Status != engine.Applied || row["status"] != "done" {
						t.Errorf("live row: %+v, row %v", res, row)
					}
				} else if res.Status != engine.Conflict || row["status"] != "open" {
					t.Errorf("live row: %+v, row %v", res, row)
				}
				if res.Version != stored {
					t.Errorf("live row: result version %s, stored row %s", res.Version, stored)
				}
				// The stored types are kept: int32 stays int32, the date a
				// date.
				if raw := w.raw("work_orders", live); raw.Lookup("tenant_id").Type != bson.TypeInt32 || raw.Lookup("edited_at").Type != bson.TypeDateTime {
					t.Errorf("live row: stored types changed: %v", raw)
				}

				// The same row sent back as it stands: applied, nothing
				// written, under every strategy.
				asStored, _, _ := w.stored("work_orders", live.Hex())
				res = w.push(path, site7, engine.PushChange{Table: "work_orders", Key: map[string]any{"_id": live.Hex()}, Version: stored,
					Values: wireRoundTrip(t, engine.Wire(asStored))})[0]
				if res.Status != engine.Applied || len(res.Applied) != 0 || res.Version != stored {
					t.Errorf("row sent back unchanged: %+v", res)
				}

				// A deleted document (deleted entry, document missing),
				// with and without version: gone, nothing written.
				for _, version := range []string{"", v} {
					id := next()
					w.entry("work_orders", id.Hex(), scope7, v, true)
					if res := w.push(path, site7, device(id, "done", version))[0]; res.Status != engine.Gone {
						t.Errorf("deleted row, version %q: %+v", version, res)
					}
					if _, _, ok := w.stored("work_orders", id.Hex()); ok {
						t.Errorf("deleted row, version %q: brought back", version)
					}
				}

				// A purged document (no entry, missing) with version: gone.
				id := next()
				if res := w.push(path, site7, device(id, "done", v))[0]; res.Status != engine.Gone {
					t.Errorf("purged row with version: %+v", res)
				}
				if _, _, ok := w.stored("work_orders", id.Hex()); ok {
					t.Error("purged row with version: brought back")
				}

				// No entry and no version: a new document, inserted after
				// the scope check, under every strategy, with the declared
				// types.
				id = next()
				res = w.push(path, site7, device(id, "new", ""))[0]
				row, stored, ok := w.stored("work_orders", id.Hex())
				if res.Status != engine.Applied || !ok || row["status"] != "new" || res.Version != stored {
					t.Errorf("new row: %+v, row %v", res, row)
				}
				if ok {
					raw := w.raw("work_orders", id)
					if raw.Lookup("_id").Type != bson.TypeObjectID || raw.Lookup("site_id").Type != bson.TypeInt32 || raw.Lookup("edited_at").Type != bson.TypeDateTime {
						t.Errorf("new row: stored types %v", raw)
					}
				}
				if res := w.push(path, site8, device(next(), "new", ""))[0]; res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
					t.Errorf("new row outside the token's scope: %+v", res)
				}

				// The feed has not recorded a hard delete: the entry is
				// live, the document missing. Gone, even without version.
				id = next()
				w.entry("work_orders", id.Hex(), scope7, v, false)
				if res := w.push(path, site7, device(id, "done", ""))[0]; res.Status != engine.Gone {
					t.Errorf("row deleted, feed behind: %+v", res)
				}
				if _, _, ok := w.stored("work_orders", id.Hex()); ok {
					t.Error("row deleted, feed behind: brought back")
				}

				// A back-office edit the feed has not recorded: the
				// strategy decides against the live document.
				id = next()
				w.office(id, "open", "2026-01-01T00:00:00Z")
				_, old, _ := w.stored("work_orders", id.Hex())
				w.entry("work_orders", id.Hex(), scope7, old, false)
				w.update("work_orders", id, bson.D{{Key: "status", Value: "office"}, {Key: "edited_at", Value: bson.NewDateTimeFromTime(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))}})
				res = w.push(path, site7, device(id, "device", old))[0]
				row, stored, _ = w.stored("work_orders", id.Hex())
				if s.officeWins {
					if res.Status != engine.Conflict || res.Current["status"] != "office" || row["status"] != "office" {
						t.Errorf("unrecorded office edit: %+v, row %v", res, row)
					}
				} else if res.Status != engine.Applied || row["status"] != "device" {
					t.Errorf("unrecorded office edit: %+v, row %v", res, row)
				}
				if res.Version != stored || res.Version == old {
					t.Errorf("unrecorded office edit: result version %s, stored row %s, entry %s", res.Version, stored, old)
				}

				// Scope refusals on a live document: a document outside the
				// token's scope, and a scope field changed by the device.
				if res := w.push(path, site8, device(live, "x", v))[0]; res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
					t.Errorf("row outside the token's scope: %+v", res)
				}
				if s.liveWins {
					moved := device(live, "moved", v)
					moved.Values["site_id"] = 8
					moved.Values["edited_at"] = "2026-04-01T00:00:00Z"
					if res := w.push(path, site7, moved)[0]; res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
						t.Errorf("scope field changed: %+v", res)
					}
				}
				// A value that does not fit the declared type is malformed.
				bad := device(next(), "x", "")
				bad.Values["site_id"] = "seven"
				if res := w.push(path, site7, bad)[0]; res.Status != engine.Rejected || res.Reason != engine.ReasonMalformed {
					t.Errorf("value of the wrong type: %+v", res)
				}
			})
		}
	}
}

// TestPushScopeFkParents: a scopeFk child is checked against its parent's
// live document, read in the push's transaction: a parent moved by the
// office before the feed recorded it, a parent created in the same push,
// and a missing parent.
func TestPushScopeFkParents(t *testing.T) {
	w := newPushWorld(t, `"client"`)
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	site8 := mustScope(t, "tenant_id:42", "site_id:8")
	n := 6000
	for _, path := range []string{"batched", "sequential"} {
		t.Run(path, func(t *testing.T) {
			w.t = t
			n += 10
			emp, child := oid(n), oid(n+1)
			w.insert("employees", bson.D{{Key: "_id", Value: emp}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "Mover"}})
			w.insert("training_records", bson.D{{Key: "_id", Value: child}, {Key: "employee_id", Value: emp}, {Key: "course", Value: "Old"}, {Key: "score", Value: int32(50)}})
			w.entry("employees", emp.Hex(), scope7, "", false)
			w.entry("training_records", child.Hex(), scope7, "", false)
			w.update("employees", emp, bson.D{{Key: "site_id", Value: int32(8)}})

			newChild := func(id bson.ObjectID, parent string) engine.PushChange {
				return engine.PushChange{Table: "training_records", Key: map[string]any{"_id": id.Hex()},
					Values: map[string]any{"employee_id": parent, "course": "New", "score": 60}}
			}
			edited := engine.PushChange{Table: "training_records", Key: map[string]any{"_id": child.Hex()},
				Values: map[string]any{"employee_id": emp.Hex(), "course": "Edited", "score": 60}}
			for name, c := range map[string]engine.PushChange{"new child": newChild(oid(n+2), emp.Hex()), "existing child": edited} {
				if res := w.push(path, site7, c)[0]; res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
					t.Errorf("%s under the old scope: %+v", name, res)
				}
			}
			if row, _, _ := w.stored("training_records", child.Hex()); row["course"] != "Old" {
				t.Errorf("existing child written under the old scope: %v", row)
			}
			// Under the parent's live scope the same pushes land, and the
			// existing child keeps its parent as an ObjectId (the stored
			// type) while its score stays an int32.
			if res := w.push(path, site8, newChild(oid(n+2), emp.Hex()))[0]; res.Status != engine.Applied {
				t.Errorf("new child under the live scope: %+v", res)
			}
			if res := w.push(path, site8, edited)[0]; res.Status != engine.Applied || strings.Join(res.Applied, ",") != "course,score" {
				t.Errorf("existing child under the live scope: %+v", res)
			}
			raw := w.raw("training_records", child)
			if raw.Lookup("employee_id").Type != bson.TypeObjectID || raw.Lookup("score").Type != bson.TypeInt32 {
				t.Errorf("existing child: stored types changed: %v", raw)
			}

			// A parent and its child created in one push, child first in
			// the request: the parent is decided first and the child sees
			// it.
			parent, kid := oid(n+3), oid(n+4)
			res := w.push(path, site7, newChild(kid, parent.Hex()), engine.PushChange{Table: "employees", Key: map[string]any{"_id": parent.Hex()},
				Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "New"}})
			if res[0].Status != engine.Applied || res[1].Status != engine.Applied {
				t.Errorf("parent and child in one push: %+v", res)
			}
			// A child of a parent that does not exist.
			if res := w.push(path, site7, newChild(oid(n+5), oid(n+6).Hex()))[0]; res.Status != engine.Rejected || res.Reason != engine.ReasonScope {
				t.Errorf("child of a missing parent: %+v", res)
			}
		})
	}
}

// heldShare is the connector with a hook after a batch reads parents.
type heldShare struct {
	*Connector
	after func()
}

func (h heldShare) BeginBatch(ctx context.Context) (connector.Batch, error) {
	b, err := h.Connector.BeginBatch(ctx)
	if err != nil {
		return nil, err
	}
	return heldBatch{Batch: b, after: h.after}, nil
}

type heldBatch struct {
	connector.Batch
	after func()
}

func (b heldBatch) Share(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	rows, err := b.Batch.Share(ctx, table, keys)
	if err == nil {
		b.after()
	}
	return rows, err
}

// TestPushesRacingOnOneParent: a push that checks a parent and a push that
// writes it conflict (design 8.3). Snapshot isolation alone lets both
// commit, since one only reads the parent; the lock bucket both write makes
// the second one lose: it is retried, and while the first still holds the
// bucket it is turned away as contended. Once the first has committed the
// second lands.
func TestPushesRacingOnOneParent(t *testing.T) {
	w := newPushWorld(t, `"client"`)
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	emp := oid(7000)
	w.insert("employees", bson.D{{Key: "_id", Value: emp}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "Parent"}})
	w.entry("employees", emp.Hex(), scope7, "", false)

	holding, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	child := w.pusher(heldShare{Connector: w.conn, after: func() {
		once.Do(func() {
			close(holding)
			<-release
		})
	}})
	type outcome struct {
		res []engine.Result
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := child.Push(w.ctx, site7, []engine.PushChange{{Table: "training_records", Key: map[string]any{"_id": oid(7001).Hex()},
			Values: map[string]any{"employee_id": emp.Hex(), "course": "Under the parent"}}})
		done <- outcome{res, err}
	}()
	select {
	case <-holding:
	case o := <-done:
		t.Fatalf("the child push read no parent: %+v %v", o.res, o.err)
	case <-time.After(30 * time.Second):
		t.Fatal("the child push did not reach its parent check")
	}
	edit := []engine.PushChange{{Table: "employees", Key: map[string]any{"_id": emp.Hex()},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "Renamed"}}}
	_, err := w.pushers["batched"].Push(w.ctx, site7, edit)
	var ce *engine.ContentionError
	if !errors.As(err, &ce) || ce.Detail != engine.DetailContended {
		t.Errorf("the parent's edit while a push checks it: %v, want contended", err)
	}
	close(release)
	o := <-done
	if o.err != nil || o.res[0].Status != engine.Applied {
		t.Fatalf("the child push: %+v %v", o.res, o.err)
	}
	if res := w.push("batched", site7, edit...)[0]; res.Status != engine.Applied {
		t.Errorf("the parent's edit after the child push: %+v", res)
	}
	if row, _, _ := w.stored("employees", emp.Hex()); row["first_name"] != "Renamed" {
		t.Errorf("parent: %v", row)
	}
}

// countingWriter counts the transactions a push opens.
type countingWriter struct {
	*Connector
	batches, txs atomic.Int32
}

func (c *countingWriter) BeginBatch(ctx context.Context) (connector.Batch, error) {
	c.batches.Add(1)
	return c.Connector.BeginBatch(ctx)
}

func (c *countingWriter) Begin(ctx context.Context) (connector.Tx, error) {
	c.txs.Add(1)
	return c.Connector.Begin(ctx)
}

// TestPushRefusalInsideABatch: a duplicate key or a validator failure
// aborts the whole MongoDB transaction; the refused change is rejected
// with the database's reason and the push runs again without it. An insert
// refused on a duplicate key is first decided once more (another push may
// have saved the same row a moment earlier), so a duplicate key costs one
// more batch than a validator failure. Three refusals: after the second
// abort the rest run one transaction each (design 8.4).
func TestPushRefusalInsideABatch(t *testing.T) {
	w := newPushWorld(t, `"client"`)
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	w.insert("work_orders", bson.D{{Key: "_id", Value: oid(8000)}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "code", Value: "TAKEN"}})
	order := func(n int, code, notes string) engine.PushChange {
		v := map[string]any{"tenant_id": 42, "site_id": 7, "status": "new", "notes": notes}
		if code != "" {
			v["code"] = code
		}
		return engine.PushChange{Table: "work_orders", Key: map[string]any{"_id": oid(n).Hex()}, Values: v}
	}
	cw := &countingWriter{Connector: w.conn}
	p := w.pusher(cw)

	res, err := p.Push(w.ctx, site7, []engine.PushChange{order(8001, "A1", ""), order(8002, "TAKEN", ""), order(8003, "A3", "")})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Status != engine.Applied || res[2].Status != engine.Applied {
		t.Errorf("the others: %+v, %+v", res[0], res[2])
	}
	if res[1].Status != engine.Rejected || res[1].Reason != engine.ReasonConstraint || strings.Contains(res[1].LogDetail, "TAKEN") ||
		!strings.Contains(res[1].LogDetail, "work_orders_code") {
		t.Errorf("duplicate key: %+v", res[1])
	}
	if b, x := cw.batches.Load(), cw.txs.Load(); b != 3 || x != 0 {
		t.Errorf("duplicate key: %d batches, %d single transactions; want 3, 0", b, x)
	}
	for _, n := range []int{8001, 8003} {
		if _, _, ok := w.stored("work_orders", oid(n).Hex()); !ok {
			t.Errorf("%d not written", n)
		}
	}
	if _, _, ok := w.stored("work_orders", oid(8002).Hex()); ok {
		t.Error("the refused change was written")
	}

	cw.batches.Store(0)
	long := strings.Repeat("x", 30)
	res, err = p.Push(w.ctx, site7, []engine.PushChange{order(8011, "", long), order(8012, "B2", ""), order(8013, "TAKEN", ""),
		order(8014, "", long), order(8015, "B5", "")})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []engine.Status{engine.Rejected, engine.Applied, engine.Rejected, engine.Rejected, engine.Applied} {
		if res[i].Status != want {
			t.Errorf("change %d: %+v, want %s", i, res[i], want)
		}
	}
	if res[0].Reason != engine.ReasonConstraint || !strings.Contains(res[0].Detail, "validation") || strings.Contains(res[0].LogDetail, long) {
		t.Errorf("validator refusal: %+v", res[0])
	}
	if b, x := cw.batches.Load(), cw.txs.Load(); b != 3 || x != 3 {
		t.Errorf("three refusals: %d batches, %d single transactions; want 3, 3", b, x)
	}
	for n, want := range map[int]bool{8011: false, 8012: true, 8013: false, 8014: false, 8015: true} {
		if _, _, ok := w.stored("work_orders", oid(n).Hex()); ok != want {
			t.Errorf("%d stored %v, want %v", n, ok, want)
		}
	}
}

// A collection with a $jsonSchema validator that does not forbid other
// fields: a document holding a field the validator does not declare is
// pulled with it, so the row the device sends back with it, and a new
// undeclared field, are pushed as they are (the validator is the last
// word), not refused as malformed.
func TestPushUndeclaredFieldWithValidator(t *testing.T) {
	w := newPushWorld(t, `"client"`)
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	for _, path := range []string{"batched", "sequential"} {
		t.Run(path, func(t *testing.T) {
			w.t = t
			id := oid(7100)
			if path == "sequential" {
				id = oid(7101)
			}
			w.insert("employees", bson.D{{Key: "_id", Value: id}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)},
				{Key: "first_name", Value: "Ann"}, {Key: "extra_tag", Value: "x1"}})
			row, v, _ := w.stored("employees", id.Hex())
			if row["extra_tag"] != "x1" {
				t.Fatalf("the pulled row %v lacks the undeclared field", row)
			}
			w.entry("employees", id.Hex(), scope7, v, false)
			values := wireRoundTrip(t, engine.Wire(row))
			values["first_name"] = "Anna"
			values["badge"] = "b7"
			res := w.push(path, site7, engine.PushChange{Table: "employees", Key: map[string]any{"_id": id.Hex()}, Version: v, Values: values})[0]
			if res.Status != engine.Applied {
				t.Fatalf("push of the pulled row with an undeclared field: %+v", res)
			}
			raw := w.raw("employees", id)
			if s, _ := raw.Lookup("extra_tag").StringValueOK(); s != "x1" {
				t.Errorf("extra_tag %v", raw)
			}
			if s, _ := raw.Lookup("badge").StringValueOK(); s != "b7" {
				t.Errorf("badge %v", raw)
			}
		})
	}
}

// A pushed field name MongoDB reads as a path or an operator (a dot, a
// leading dollar sign) or an empty one is refused before the write is
// built: private.flag would $set inside the excluded private, a dotted
// name on an insert would make a nested document. The change is rejected
// as a constraint, nothing is written, and the push goes on.
func TestPushRefusesPathFieldNames(t *testing.T) {
	w := newPushWorld(t, `"client"`)
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	emp := oid(7200)
	w.insert("employees", bson.D{{Key: "_id", Value: emp}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "Ann"}})
	_, ev, _ := w.stored("employees", emp.Hex())
	w.entry("employees", emp.Hex(), scope7, ev, false)
	n := 7200
	for _, path := range []string{"batched", "sequential"} {
		for _, name := range []string{"private.flag", "course.y", "$where", ""} {
			t.Run(path+"/"+name, func(t *testing.T) {
				w.t = t
				n += 3
				id, fresh, other := oid(n), oid(n+1), oid(n+2)
				w.insert("training_records", bson.D{{Key: "_id", Value: id}, {Key: "employee_id", Value: emp}, {Key: "course", Value: "c1"},
					{Key: "private", Value: bson.D{{Key: "flag", Value: false}}}})
				row, v, _ := w.stored("training_records", id.Hex())
				if _, leaked := row["private"]; leaked {
					t.Fatalf("the excluded field was read: %v", row)
				}
				w.entry("training_records", id.Hex(), scope7, v, false)
				values := wireRoundTrip(t, engine.Wire(row))
				values["course"] = "c2"
				values[name] = true
				res := w.push(path, site7,
					engine.PushChange{Table: "training_records", Key: map[string]any{"_id": id.Hex()}, Version: v, Values: values},
					engine.PushChange{Table: "training_records", Key: map[string]any{"_id": fresh.Hex()},
						Values: map[string]any{"employee_id": emp.Hex(), "course": "c3", name: true}},
					engine.PushChange{Table: "training_records", Key: map[string]any{"_id": other.Hex()},
						Values: map[string]any{"employee_id": emp.Hex(), "course": "c4"}})
				for i, r := range res[:2] {
					if r.Status != engine.Rejected || r.Reason != engine.ReasonConstraint {
						t.Errorf("change %d with field %q: %+v, want rejected as a constraint", i, name, r)
					}
				}
				if res[2].Status != engine.Applied {
					t.Errorf("the change after them: %+v", res[2])
				}
				raw := w.raw("training_records", id)
				if b, ok := raw.Lookup("private", "flag").BooleanOK(); !ok || b {
					t.Errorf("private is %v", raw.Lookup("private"))
				}
				if s, _ := raw.Lookup("course").StringValueOK(); s != "c1" {
					t.Errorf("the refused update was written: %v", raw)
				}
				if err := w.db.Collection("training_records").FindOne(w.ctx, bson.D{{Key: "_id", Value: fresh}}).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
					t.Errorf("the refused insert was written: %v", err)
				}
			})
		}
	}
}

// A push into a synced collection that was dropped meanwhile fails as a
// whole with an error naming it, and does not create the collection: a
// collection created by an insert would come back without its validator
// and indexes.
func TestPushIntoDroppedCollection(t *testing.T) {
	w := newPushWorld(t, `"client"`)
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	if err := w.db.Collection("work_orders").Drop(w.ctx); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"batched", "sequential"} {
		t.Run(path, func(t *testing.T) {
			w.t = t
			res, err := w.pushers[path].Push(w.ctx, site7, []engine.PushChange{{Table: "work_orders", Key: map[string]any{"_id": oid(7200).Hex()},
				Values: map[string]any{"tenant_id": 42, "site_id": 7, "status": "new", "notes": "", "edited_at": "2026-02-01T00:00:00Z"}}})
			if err == nil || !errors.Is(err, engine.ErrUnavailable) || !strings.Contains(err.Error(), "work_orders") {
				t.Errorf("push into the dropped collection: %+v %v, want unavailable naming it", res, err)
			}
			names, err := w.db.ListCollectionNames(w.ctx, bson.D{{Key: "name", Value: "work_orders"}})
			if err != nil {
				t.Fatal(err)
			}
			if len(names) != 0 {
				t.Error("the push created the dropped collection")
			}
		})
	}
}

// A push of an edit to a document whose collection was renamed away fails
// as a whole (unavailable) naming the collection, never gone: gone makes
// the device drop its copy, and no pull brings it back once the
// collection is renamed back, since no entry moves. Once it is back the
// same push applies.
func TestPushIntoRenamedAwayCollection(t *testing.T) {
	w := newPushWorld(t, `"client"`)
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	for i, path := range []string{"batched", "sequential"} {
		t.Run(path, func(t *testing.T) {
			w.t = t
			id := oid(7300 + i)
			w.office(id, "open", "2026-01-01T00:00:00Z")
			_, v, _ := w.stored("work_orders", id.Hex())
			w.entry("work_orders", id.Hex(), scope7, v, false)
			edit := engine.PushChange{Table: "work_orders", Key: map[string]any{"_id": id.Hex()}, Version: v,
				Values: map[string]any{"tenant_id": 42, "site_id": 7, "status": "done", "notes": "", "edited_at": "2026-02-01T00:00:00Z"}}
			rename := func(from, to string) {
				t.Helper()
				cmd := bson.D{{Key: "renameCollection", Value: w.name + "." + from}, {Key: "to", Value: w.name + "." + to}}
				if err := w.admin.Database("admin").RunCommand(w.ctx, cmd).Err(); err != nil {
					t.Fatal(err)
				}
			}
			rename("work_orders", "work_orders_away")
			res, err := w.pushers[path].Push(w.ctx, site7, []engine.PushChange{edit})
			if err == nil || !errors.Is(err, engine.ErrUnavailable) || !strings.Contains(err.Error(), "work_orders") {
				t.Errorf("push while the collection is renamed away: %+v %v, want unavailable naming it", res, err)
			}
			rename("work_orders_away", "work_orders")
			if res := w.push(path, site7, edit)[0]; res.Status != engine.Applied {
				t.Errorf("push once the collection is back: %+v", res)
			}
		})
	}
}
