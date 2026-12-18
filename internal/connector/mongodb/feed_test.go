package mongodb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// feedCfg is the fixture configuration: the collections of
// dev/mongo/init.js, with training_records a scopeFk child of employees.
// gadgets is added, and training_records removed, by the tests of removed
// tables.
const feedCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "changes": { %s },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"],
                   "conflictResolution": "client" },
    %s"shift_types": { "scopes": { "tenant_id": true }, "writable": false }%s
  }
}`

const trainingCfg = `"training_records": { "scopeFk": { "employee_id": "employees" }, "conflictResolution": "client" },
    `

const gadgetsCfg = `,
    "gadgets": { "scopes": { "tenant_id": true }, "conflictResolution": "client" }`

// oid is a fixed ObjectId for test document n, and uid its key text.
func oid(n int) bson.ObjectID {
	id, err := bson.ObjectIDFromHex(fmt.Sprintf("%024x", n))
	if err != nil {
		panic(err)
	}
	return id
}

func uid(n int) string { return oid(n).Hex() }

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// feedRun is one feed writing since_changes in a fixture database of its
// own.
type feedRun struct {
	t     *testing.T
	admin *mongo.Client
	name  string
	db    *mongo.Database
	// section is the changes section of the configuration; gadgets and
	// noTraining say whether gadgets is configured and training_records
	// is not.
	section    string
	gadgets    bool
	noTraining bool
	cfg        *config.Config
	cat        *Catalog
	store      *Store
	fault      *faultStore
	feed       *Feed
	owner      string
	cancel     context.CancelFunc
	done       chan error
	log        *slog.Logger
	// tune adjusts a feed before it runs.
	tune func(*Feed)
}

func newFeedRun(t *testing.T, section string) *feedRun {
	t.Helper()
	admin := mongotest.Client(t, "")
	name := setUpDatabase(t, admin, true)
	// The run reads what the store reads: data a majority has committed.
	// A plain read sees a commit a moment before the store's own reads
	// do, and a check made in that moment finds an entry "beyond" a
	// counter that the same commit moved.
	db := admin.Database(name, options.Database().SetReadConcern(readconcern.Majority()))
	r := &feedRun{t: t, admin: admin, name: name, db: db, section: section, owner: "feed-test"}
	r.fixture()
	r.configure(false)
	return r
}

// fixture creates the collections of dev/mongo/init.js and seeds them:
// two employees, a training record of the first, a shift type, and
// gadgets of tenant 42.
func (r *feedRun) fixture() {
	r.t.Helper()
	ctx := context.Background()
	validator := bson.D{{Key: "$jsonSchema", Value: bson.D{
		{Key: "bsonType", Value: "object"},
		{Key: "required", Value: bson.A{"tenant_id", "site_id"}},
		{Key: "properties", Value: bson.D{
			{Key: "tenant_id", Value: bson.D{{Key: "bsonType", Value: "int"}}},
			{Key: "site_id", Value: bson.D{{Key: "bsonType", Value: "int"}}},
			{Key: "first_name", Value: bson.D{{Key: "bsonType", Value: "string"}}},
			{Key: "title", Value: bson.D{{Key: "bsonType", Value: "string"}}},
			{Key: "password_hash", Value: bson.D{{Key: "bsonType", Value: "string"}}},
		}},
	}}}
	if err := r.db.CreateCollection(ctx, "employees", options.CreateCollection().SetValidator(validator)); err != nil {
		r.t.Fatal(err)
	}
	for _, c := range []string{"training_records", "shift_types", "gadgets"} {
		if err := r.db.CreateCollection(ctx, c); err != nil {
			r.t.Fatal(err)
		}
	}
	r.insert("employees", bson.D{{Key: "_id", Value: oid(1)}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "Ann"}, {Key: "password_hash", Value: "x"}})
	r.insert("employees", bson.D{{Key: "_id", Value: oid(2)}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(8)}, {Key: "first_name", Value: "Bob"}})
	r.insert("training_records", bson.D{{Key: "_id", Value: oid(1)}, {Key: "employee_id", Value: oid(1)}, {Key: "course", Value: "Rigging"}})
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(1)}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "Early"}})
	for i := 1; i <= 3; i++ {
		r.insert("gadgets", bson.D{{Key: "_id", Value: oid(i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "qty", Value: int32(i)}})
	}
}

// configure loads the configuration, with gadgets or without, and the
// catalog of the fixture database.
func (r *feedRun) configure(gadgets bool) {
	r.t.Helper()
	extra, training := "", trainingCfg
	if gadgets {
		extra = gadgetsCfg
	}
	if r.noTraining {
		training = ""
	}
	cfg, err := config.Parse([]byte(fmt.Sprintf(feedCfg, r.section, training, extra)), config.Resolver{})
	if err != nil {
		r.t.Fatal(err)
	}
	ctx := context.Background()
	cat, err := Load(ctx, &driverSource{client: r.admin, db: r.db}, r.name, "", cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	cat.conn = &catalogConn{client: r.admin, uri: mongotest.URI(r.t), cfg: cfg}
	r.t.Cleanup(cat.conn.close)
	r.cfg, r.cat, r.gadgets = cfg, cat, gadgets
	r.store = openStore(r.t, r.name, cfg.Changes.Lease())
	r.store.Log = quietLog()
	r.fault = &faultStore{Store: r.store}
}

// start runs the feed and waits until it streams.
func (r *feedRun) start() {
	r.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.done = make(chan error, 1)
	r.begin(ctx)
	r.waitFor("streaming", func() bool { return r.feed.streaming() })
}

// begin starts the feed without waiting for it to stream.
func (r *feedRun) begin(ctx context.Context) {
	log := r.log
	if log == nil {
		log = quietLog()
	}
	f := NewFeed(r.cat, r.cfg, log)
	f.StatusInterval = 200 * time.Millisecond
	f.MinBackoff = 10 * time.Millisecond
	f.MaxBackoff = 50 * time.Millisecond
	f.MaxAwait = 100 * time.Millisecond
	if r.tune != nil {
		r.tune(f)
	}
	f.WriteChanges(r.fault, r.owner)
	r.feed = f
	done := r.done
	go func() { done <- f.Run(ctx) }()
	r.t.Cleanup(r.stop)
}

func (r *feedRun) stop() {
	if r.cancel == nil {
		return
	}
	r.cancel()
	select {
	case err := <-r.done:
		if err != nil {
			r.t.Errorf("feed returned %v", err)
		}
	case <-time.After(20 * time.Second):
		r.t.Error("feed did not stop")
	}
	r.cancel = nil
}

// restart stops the feed and starts it again, with gadgets configured or
// not.
func (r *feedRun) restart(gadgets bool) {
	r.t.Helper()
	r.stop()
	r.configure(gadgets)
	r.start()
}

// nudge writes to a collection the feed does not watch: the oplog moves
// on, so the post-batch token passes the last group at once instead of at
// the server's next periodic no-op write.
func (r *feedRun) nudge() {
	r.admin.Database(r.name).Collection("zz_nudge").InsertOne(context.Background(), bson.D{})
}

func (r *feedRun) waitFor(what string, cond func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		r.nudge()
		time.Sleep(50 * time.Millisecond)
	}
	r.dump()
	r.t.Fatalf("%s: not reached in time", what)
}

func (r *feedRun) dump() {
	cur, err := r.db.Collection(changes.Table).Find(context.Background(), bson.D{}, options.Find().SetSort(bson.D{{Key: "position", Value: 1}}).SetLimit(200))
	if err != nil {
		r.t.Log(err)
		return
	}
	var docs []bson.M
	cur.All(context.Background(), &docs)
	for _, d := range docs {
		r.t.Logf("%v %v %q %v %v %v", d["source_table"], d["doc_id"], d["scope"], d["position"], d["deleted"], d["data"])
	}
}

func (r *feedRun) insert(coll string, doc bson.D) {
	r.t.Helper()
	if _, err := r.db.Collection(coll).InsertOne(context.Background(), doc); err != nil {
		r.t.Fatalf("insert into %s: %v", coll, err)
	}
}

func (r *feedRun) update(coll string, id any, set bson.D) {
	r.t.Helper()
	if _, err := r.db.Collection(coll).UpdateOne(context.Background(), bson.D{{Key: "_id", Value: id}}, bson.D{{Key: "$set", Value: set}}); err != nil {
		r.t.Fatalf("update %s: %v", coll, err)
	}
}

func (r *feedRun) remove(coll string, id any) {
	r.t.Helper()
	if _, err := r.db.Collection(coll).DeleteOne(context.Background(), bson.D{{Key: "_id", Value: id}}); err != nil {
		r.t.Fatalf("delete from %s: %v", coll, err)
	}
}

// inTxn runs fn in one application transaction.
func (r *feedRun) inTxn(fn func(ctx context.Context) error) {
	r.t.Helper()
	sess, err := r.admin.StartSession()
	if err != nil {
		r.t.Fatal(err)
	}
	defer sess.EndSession(context.Background())
	if _, err := sess.WithTransaction(context.Background(), func(ctx context.Context) (any, error) { return nil, fn(ctx) }); err != nil {
		r.t.Fatal(err)
	}
}

// settle waits until everything written so far is applied: a marker
// document's entry appears and goes.
func (r *feedRun) settle() {
	r.t.Helper()
	id := bson.NewObjectID()
	r.insert("shift_types", bson.D{{Key: "_id", Value: id}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "marker"}})
	r.waitFor("the marker", func() bool { _, ok := r.entry("shift_types", id.Hex()); return ok })
	r.remove("shift_types", id)
	r.waitFor("the marker delete", func() bool { _, ok := r.entry("shift_types", id.Hex()); return !ok })
}

type liveEntry struct {
	scope, version, parent string
	position, txn, edits   int64
}

func (r *feedRun) entry(table, doc string) (liveEntry, bool) {
	var d entryDoc
	err := r.db.Collection(changes.Table).FindOne(context.Background(), bson.D{{Key: "source_table", Value: table}, {Key: "doc_id", Value: doc}, {Key: "deleted", Value: false}}).Decode(&d)
	if err != nil {
		return liveEntry{}, false
	}
	e := d.entry()
	le := liveEntry{scope: e.Scope, position: e.Position, txn: e.Txn, edits: e.Edits}
	if e.Version != nil {
		le.version = *e.Version
	}
	if e.Parent != nil {
		le.parent = *e.Parent
	}
	return le, true
}

func (r *feedRun) deletedIn(table, doc, scope string) bool {
	n, _ := r.db.Collection(changes.Table).CountDocuments(context.Background(), bson.D{{Key: "source_table", Value: table}, {Key: "doc_id", Value: doc}, {Key: "scope", Value: scope}, {Key: "deleted", Value: true}})
	return n == 1
}

func (r *feedRun) count(filter bson.D) int {
	n, err := r.db.Collection(changes.Table).CountDocuments(context.Background(), filter)
	if err != nil {
		r.t.Fatal(err)
	}
	return int(n)
}

func (r *feedRun) live(table string) int {
	return r.count(bson.D{{Key: "source_table", Value: table}, {Key: "deleted", Value: false}})
}

func (r *feedRun) counters() (position, applied int64) {
	r.t.Helper()
	ctx := context.Background()
	p, err := r.store.Position(ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	a, err := r.store.AppliedThrough(ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	return p, a
}

// feedState reads the recorded feed position and the rebuild mark.
func (r *feedRun) feedState() (token, rebuild string, ok bool) {
	var fp struct {
		Data struct {
			Token string `bson:"token"`
		} `bson:"data"`
	}
	if err := r.db.Collection(changes.Table).FindOne(context.Background(), bk(changes.DocFeedPosition)).Decode(&fp); err != nil {
		return "", "", false
	}
	var rb struct {
		Data struct {
			Reason string `bson:"reason"`
		} `bson:"data"`
	}
	r.db.Collection(changes.Table).FindOne(context.Background(), bk(changes.DocRebuild)).Decode(&rb)
	return fp.Data.Token, rb.Data.Reason, true
}

func (r *feedRun) storedHashes() map[string]string {
	r.t.Helper()
	data, ok, err := getDoc(context.Background(), r.db.Collection(changes.Table), changes.DocConfigHash)
	if err != nil || !ok {
		return nil
	}
	h, err := changes.DecodeConfigHash(data)
	if err != nil {
		r.t.Fatal(err)
	}
	return h
}

// version is the version of a document as it stands, computed the way the
// feed computes it.
func (r *feedRun) version(table string, id bson.ObjectID) string {
	r.t.Helper()
	raw, err := r.db.Collection(table).FindOne(context.Background(), bson.D{{Key: "_id", Value: id}}).Raw()
	if err != nil {
		r.t.Fatalf("%s/%s: %v", table, id.Hex(), err)
	}
	return docVersion(r.cfg, r.cat, table, raw)
}

// checkEqualsSource asserts that the live entries of every configured
// collection are exactly its documents, with their versions.
func (r *feedRun) checkEqualsSource() int {
	r.t.Helper()
	ctx := context.Background()
	n := 0
	for _, table := range r.cfg.TableNames() {
		cur, err := r.db.Collection(table).Find(ctx, bson.D{})
		if err != nil {
			r.t.Fatal(err)
		}
		want := map[string]string{}
		for cur.Next(ctx) {
			id, _ := cur.Current.Lookup("_id").ObjectIDOK()
			want[id.Hex()] = docVersion(r.cfg, r.cat, table, cur.Current)
		}
		cur.Close(ctx)
		got := map[string]string{}
		ec, err := r.db.Collection(changes.Table).Find(ctx, bson.D{{Key: "source_table", Value: table}, {Key: "deleted", Value: false}})
		if err != nil {
			r.t.Fatal(err)
		}
		var docs []entryDoc
		ec.All(ctx, &docs)
		for _, d := range docs {
			e := d.entry()
			if e.Version != nil {
				got[e.DocID] = *e.Version
			}
		}
		if !maps.Equal(got, want) {
			r.t.Errorf("%s: entries %v, documents %v", table, got, want)
		}
		n += len(want)
	}
	return n
}

// checkInvariants: every entry has its own position, none beyond the
// counter, and applied_through equals the counter once the feed is idle
// and has only ever moved forward.
func (r *feedRun) checkInvariants() {
	r.t.Helper()
	ctx := context.Background()
	coll := r.db.Collection(changes.Table)
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "source_table", Value: bson.D{{Key: "$ne", Value: changes.Bookkeeping}}}}}},
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$position"}, {Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}}}}},
		{{Key: "$match", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$gt", Value: 1}}}}}},
	})
	if err != nil {
		r.t.Fatal(err)
	}
	var dups []bson.M
	cur.All(ctx, &dups)
	pos, applied := r.counters()
	beyond := r.count(bson.D{{Key: "source_table", Value: bson.D{{Key: "$ne", Value: changes.Bookkeeping}}}, {Key: "position", Value: bson.D{{Key: "$gt", Value: pos}}}})
	if len(dups) != 0 || beyond != 0 {
		r.t.Errorf("%d positions shared, %d entries beyond the counter %d", len(dups), beyond, pos)
	}
	if applied != pos {
		r.t.Errorf("applied_through %d, counter %d: an idle feed has applied everything", applied, pos)
	}
	moves := r.fault.appliedMoves()
	for i := 1; i < len(moves); i++ {
		if moves[i] < moves[i-1] {
			r.t.Errorf("applied_through went back: %v", moves)
			break
		}
	}
}

// faultStore wraps the store: it records every applied_through move,
// fails chosen commits as a crash would, and can call a function after
// the nth commit that wrote entries (a process killed between batches).
type faultStore struct {
	changes.Store
	mu                      sync.Mutex
	commits, failAt, failed int
	failFinal               bool
	applied                 []int64
	sinceFinal, lastBatches int
	stopAfter, stopped      int
	onStop                  func()
	// hold, when set, is called at every Begin before the transaction
	// starts: a test pauses the feed there.
	hold func()
}

var errInjected = errors.New("injected commit failure")

func (s *faultStore) killAfter(n int, stop func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopAfter, s.stopped, s.onStop = n, 0, stop
}

func (s *faultStore) arm(at int, final bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commits, s.failAt, s.failFinal = 0, at, final
}

func (s *faultStore) appliedMoves() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.applied...)
}

// BeginFeedRead keeps the store's feed read (feedcore.FeedReader).
func (s *faultStore) BeginFeedRead(ctx context.Context) (changes.ReadTx, error) {
	return s.Store.BeginRead(ctx)
}

func (s *faultStore) Begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	s.mu.Lock()
	hold := s.hold
	s.mu.Unlock()
	if hold != nil {
		hold()
	}
	tx, err := s.Store.Begin(ctx, owner)
	if err != nil {
		return nil, err
	}
	return &faultTx{WriteTx: tx, s: s}, nil
}

type faultTx struct {
	changes.WriteTx
	s       *faultStore
	wrote   bool
	applied int64
}

func (t *faultTx) Upsert(ctx context.Context, e []changes.Entry) error {
	t.wrote = true
	return t.WriteTx.Upsert(ctx, e)
}

func (t *faultTx) MarkDeleted(ctx context.Context, table, doc, scope string, pos, txn int64, at time.Time) error {
	t.wrote = true
	return t.WriteTx.MarkDeleted(ctx, table, doc, scope, pos, txn, at)
}

func (t *faultTx) MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (int, int64, int64, error) {
	t.wrote = true
	return t.WriteTx.MarkTableDeleted(ctx, table, txn, at, limit)
}

func (t *faultTx) SetAppliedThrough(ctx context.Context, pos int64) error {
	t.applied = pos
	return t.WriteTx.SetAppliedThrough(ctx, pos)
}

func (t *faultTx) Commit(ctx context.Context) error {
	s := t.s
	s.mu.Lock()
	if t.wrote || t.applied > 0 {
		s.commits++
		if (s.failAt > 0 && s.commits == s.failAt) || (s.failFinal && t.applied > 0) {
			s.failAt, s.failFinal = 0, false
			s.failed++
			s.mu.Unlock()
			t.WriteTx.Rollback(ctx)
			return errInjected
		}
	}
	s.mu.Unlock()
	if err := t.WriteTx.Commit(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.wrote {
		s.sinceFinal++
		if s.stopAfter > 0 {
			if s.stopped++; s.stopped == s.stopAfter {
				s.onStop()
			}
		}
	}
	if t.applied > 0 {
		s.applied = append(s.applied, t.applied)
		s.lastBatches, s.sinceFinal = s.sinceFinal, 0
	}
	return nil
}

const empScope7, empScope8 = "site_id:7,tenant_id:42", "site_id:8,tenant_id:42"

// The rules of design section 5 on the fixture database.
func TestFeedRules(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	// A first start is a first setup: the rebuild fills since_changes
	// with the documents already there before the feed streams.
	if res := r.feed.lastRebuild(); res.Reason != changes.RebuildNeverFed || !res.FirstSetup || res.Written == 0 {
		t.Errorf("first start rebuild %+v", res)
	}
	if _, why, _ := r.feedState(); why != "" {
		t.Errorf("the rebuild mark is still set after the first setup: %q", why)
	}
	if e, ok := r.entry("employees", uid(1)); !ok || e.scope != empScope7 || e.version != r.version("employees", oid(1)) {
		t.Errorf("a seeded document after the first setup: %+v %v", e, ok)
	}
	if e, ok := r.entry("training_records", uid(1)); !ok || e.scope != empScope7 || e.parent != uid(1) {
		t.Errorf("a seeded child after the first setup: %+v %v", e, ok)
	}
	if hashes := r.storedHashes(); !maps.Equal(hashes, r.cfg.Hash(r.cat.tables)) {
		t.Errorf("config hashes = %v", hashes)
	}

	// A child inserted before its parent in one transaction: the parent
	// is written first and the child takes its scope.
	r.inTxn(func(ctx context.Context) error {
		if _, err := r.db.Collection("training_records").InsertOne(ctx, bson.D{{Key: "_id", Value: oid(100)}, {Key: "employee_id", Value: oid(100)}, {Key: "course", Value: "Hoist"}}); err != nil {
			return err
		}
		_, err := r.db.Collection("employees").InsertOne(ctx, bson.D{{Key: "_id", Value: oid(100)}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "Eve"}, {Key: "password_hash", Value: "secret"}})
		return err
	})
	r.waitFor("the new employee", func() bool { _, ok := r.entry("training_records", uid(100)); return ok })
	emp, _ := r.entry("employees", uid(100))
	rec, _ := r.entry("training_records", uid(100))
	if emp.scope != empScope7 || emp.version != r.version("employees", oid(100)) || emp.edits != 1 {
		t.Errorf("employee entry = %+v", emp)
	}
	if rec.scope != empScope7 || rec.parent != uid(100) || rec.version != r.version("training_records", oid(100)) {
		t.Errorf("child entry = %+v", rec)
	}
	if !(emp.position < rec.position) || emp.txn != rec.txn || emp.txn != emp.position {
		t.Errorf("parent at %d, child at %d, txn %d/%d: the parent goes first and both share the txn", emp.position, rec.position, emp.txn, rec.txn)
	}

	// An excluded field changes nothing.
	r.update("employees", oid(100), bson.D{{Key: "password_hash", Value: "other"}})
	r.settle()
	if again, _ := r.entry("employees", uid(100)); again.position != emp.position {
		t.Errorf("an excluded field moved the entry: %+v", again)
	}

	// A scope move: the old scope's entry is deleted, the live one moves,
	// and the child follows its parent.
	r.update("employees", oid(100), bson.D{{Key: "site_id", Value: int32(8)}})
	r.waitFor("the move", func() bool { e, _ := r.entry("employees", uid(100)); return e.scope == empScope8 })
	if !r.deletedIn("employees", uid(100), empScope7) || !r.deletedIn("training_records", uid(100), empScope7) {
		t.Error("the old scope's entries are not marked deleted")
	}
	if c, _ := r.entry("training_records", uid(100)); c.scope != empScope8 {
		t.Errorf("child after the parent's move = %+v", c)
	}

	// A delete carries only the _id, which is enough; the deleted entry
	// keeps its scope.
	r.remove("training_records", oid(100))
	r.waitFor("the child delete", func() bool { _, ok := r.entry("training_records", uid(100)); return !ok })
	if !r.deletedIn("training_records", uid(100), empScope8) {
		t.Error("the deleted child keeps its scope")
	}

	// A document inserted and deleted inside one transaction leaves
	// nothing behind.
	before, _ := r.counters()
	r.inTxn(func(ctx context.Context) error {
		c := r.db.Collection("shift_types")
		if _, err := c.InsertOne(ctx, bson.D{{Key: "_id", Value: oid(300)}, {Key: "tenant_id", Value: int32(42)}}); err != nil {
			return err
		}
		_, err := c.DeleteOne(ctx, bson.D{{Key: "_id", Value: oid(300)}})
		return err
	})
	r.settle()
	if n := r.count(bson.D{{Key: "source_table", Value: "shift_types"}, {Key: "doc_id", Value: uid(300)}}); n != 0 {
		t.Errorf("%d entries for a document inserted and deleted in one transaction", n)
	}
	if after, _ := r.counters(); after != before+2 {
		t.Errorf("counter moved from %d to %d, want only the marker's two positions", before, after)
	}

	// deleteMany is ordinary deletes.
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(200)}, {Key: "tenant_id", Value: int32(42)}})
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(201)}, {Key: "tenant_id", Value: int32(43)}})
	r.waitFor("the shift types", func() bool { _, ok := r.entry("shift_types", uid(201)); return ok })
	if _, err := r.db.Collection("shift_types").DeleteMany(context.Background(), bson.D{}); err != nil {
		t.Fatal(err)
	}
	r.waitFor("deleteMany", func() bool { return r.live("shift_types") == 0 })
	if !r.deletedIn("shift_types", uid(200), "tenant_id:42") || !r.deletedIn("shift_types", uid(201), "tenant_id:43") {
		t.Error("deleted documents are not marked deleted under their scopes")
	}

	r.settle()
	r.checkInvariants()
	r.checkEqualsSource()

	// Idle again: the feed is caught up with nothing unapplied, and Since's
	// own writes never come back: the counter stays where it is.
	r.waitFor("caught up", r.feed.CaughtUp)
	if at, ok := r.feed.OldestUnapplied(); ok {
		t.Errorf("caught up with a transaction unapplied since %v", at)
	}
	if commit, applied := r.feed.LastApplied(); commit.IsZero() || applied.Before(commit) {
		t.Errorf("last applied commit %v at %v", commit, applied)
	}
	still, _ := r.counters()
	time.Sleep(time.Second)
	if now, _ := r.counters(); now != still {
		t.Errorf("the counter moved from %d to %d with no source write: the feed reads its own writes", still, now)
	}
}

// Since's own writes, to since_changes (entries, bookkeeping, lease and
// counter) and to since_locks, while the stream is open, produce no event.
func TestFeedNoEventFromOwnWrites(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	r.settle()
	ctx := context.Background()
	cs, err := r.db.Watch(ctx, streamPipeline(r.cfg.TableNames()), options.ChangeStream().SetMaxAwaitTime(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close(ctx)
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(500)}, {Key: "tenant_id", Value: int32(42)}})
	r.waitFor("the entry", func() bool { _, ok := r.entry("shift_types", uid(500)); return ok })
	if _, err := r.db.Collection(changes.LocksCollection).UpdateOne(ctx, bson.D{{Key: "_id", Value: 7}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: 1}}}}); err != nil {
		t.Fatal(err)
	}
	var seen []string
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); {
		if cs.TryNext(ctx) {
			ns, _ := cs.Current.Lookup("ns", "coll").StringValueOK()
			seen = append(seen, ns)
		}
	}
	if strings.Join(seen, " ") != "shift_types" {
		t.Errorf("events on %v, want the one synced insert: the feed's writes and the lock bucket made events", seen)
	}
}

// A feed stopped and started again resumes after the token it recorded,
// with no rebuild, and applies what was written while it was down.
func TestFeedResumesAfterRestart(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	r.settle()
	gens, _ := r.store.Generations(context.Background())
	r.stop()
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(400)}, {Key: "tenant_id", Value: int32(42)}})
	r.update("employees", oid(2), bson.D{{Key: "title", Value: "Lead"}})
	r.start()
	if res := r.feed.lastRebuild(); res.Reason != "" {
		t.Errorf("a restart rebuilt: %+v", res)
	}
	r.waitFor("the write made while down", func() bool { _, ok := r.entry("shift_types", uid(400)); return ok })
	r.settle()
	if e, _ := r.entry("employees", uid(2)); e.version != r.version("employees", oid(2)) {
		t.Errorf("the update made while down: %+v", e)
	}
	r.checkEqualsSource()
	r.checkInvariants()
	if again, _ := r.store.Generations(context.Background()); len(again) != len(gens)+1 {
		t.Errorf("%d generations, then %d: a restart of the process starts one more", len(gens), len(again))
	}
}

// A drop of a synced collection marks its entries deleted through a
// rebuild of that collection alone, and the feed resumes after the drop;
// the collection created again is picked up. A rename from a synced name
// is the same; a rename onto one rebuilds it with the documents it brings.
func TestFeedDropAndRename(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	r.settle()
	if r.live("shift_types") == 0 {
		t.Fatal("no shift_types entries")
	}
	ctx := context.Background()
	empBefore, _ := r.entry("employees", uid(1))
	if err := r.db.Collection("shift_types").Drop(ctx); err != nil {
		t.Fatal(err)
	}
	r.waitFor("the drop", func() bool { return r.live("shift_types") == 0 })
	// The feed records the rebuild a moment after the rebuild's last write.
	r.waitFor("the rebuild recorded", func() bool { return strings.HasPrefix(r.feed.lastRebuild().Reason, collectionGoneReason) })
	if res := r.feed.lastRebuild(); !strings.HasPrefix(res.Reason, collectionGoneReason) || len(res.Tables) != 1 || res.Tables[0] != "shift_types" {
		t.Errorf("rebuild %+v, want a rebuild of shift_types alone", res)
	}
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(600)}, {Key: "tenant_id", Value: int32(42)}})
	r.waitFor("the collection created again", func() bool { _, ok := r.entry("shift_types", uid(600)); return ok })
	if e, _ := r.entry("employees", uid(1)); e.position != empBefore.position {
		t.Errorf("an employee entry moved: %+v", e)
	}

	// training_records renamed away: its entries are deleted.
	admin := r.admin.Database("admin")
	rename := func(from, to string) {
		t.Helper()
		if err := admin.RunCommand(ctx, bson.D{{Key: "renameCollection", Value: r.name + "." + from}, {Key: "to", Value: r.name + "." + to}}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	rename("training_records", "tr_old")
	r.waitFor("the rename away", func() bool { return r.live("training_records") == 0 })
	// And a collection renamed onto the synced name brings its documents.
	r.insert("tr_new", bson.D{{Key: "_id", Value: oid(700)}, {Key: "employee_id", Value: oid(2)}})
	rename("tr_new", "training_records")
	r.waitFor("the rename onto", func() bool { e, ok := r.entry("training_records", uid(700)); return ok && e.scope == empScope8 })
	r.settle()
	r.checkEqualsSource()
	r.checkInvariants()
}

// A dropped database takes since_changes with it: the session ends as not
// set up and the feed waits; set up again, it starts over with a first
// setup.
func TestFeedDropDatabase(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	r.settle()
	if err := r.db.Drop(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.waitFor("the session to end", func() bool { return !r.feed.streaming() })
	time.Sleep(500 * time.Millisecond)
	if r.feed.streaming() {
		t.Fatal("the feed streams without since_changes")
	}
	mongotest.RunScript(t, changes.MongoSetupScript(r.name, "", nil))
	r.fixture()
	r.waitFor("a first setup", func() bool {
		res := r.feed.lastRebuild()
		return res.FirstSetup && r.feed.streaming()
	})
	r.settle()
	r.checkEqualsSource()
}

// A recorded token that no longer resumes (one of another deployment, as
// a restore of another database's since_changes leaves) is treated as a
// possible restore: a new generation and a rebuild, at WARN with
// event=rebuild-needed, and the feed streams on.
func TestFeedLostHistory(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	var logs syncBuffer
	r.log = slog.New(slog.NewTextHandler(&logs, nil))
	r.start()
	r.settle()
	r.stop()
	gens, _ := r.store.Generations(context.Background())

	// A resume token of an event in another database.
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
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(800)}, {Key: "tenant_id", Value: int32(42)}})

	r.start()
	res := r.feed.lastRebuild()
	if !strings.HasPrefix(res.Reason, historyLostReason) || res.FirstSetup {
		t.Errorf("rebuild %+v, want the lost-history reason", res)
	}
	if _, ok := r.entry("shift_types", uid(800)); !ok {
		t.Error("the document written meanwhile has no entry")
	}
	if again, _ := r.store.Generations(context.Background()); len(again) < len(gens)+2 {
		t.Errorf("%d generations, then %d: the lost history starts a new one after the restart's", len(gens), len(again))
	}
	if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "event=rebuild-needed") {
		t.Errorf("no rebuild-needed warning in\n%s", logs.String())
	}
	r.settle()
	r.checkEqualsSource()
	r.checkInvariants()
}

// syncBuffer is a log destination tests read while the feed writes.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// A source transaction larger than a batch: applied in several commits
// with applied_through moving once. Failed commits (the third, and the
// final one) replay it without duplicating what committed.
func TestFeedBatchesAndCrashes(t *testing.T) {
	const docs, batch = 20000, 1000
	r := newFeedRun(t, fmt.Sprintf(`"batchRows": %d`, batch))
	bulk := make([]any, docs)
	for i := range bulk {
		bulk[i] = bson.D{{Key: "_id", Value: oid(100000 + i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "bulk"}}
	}
	if _, err := r.db.Collection("employees").InsertMany(context.Background(), bulk); err != nil {
		t.Fatal(err)
	}
	r.start()
	r.settle()
	check := func(label string, before int64) {
		t.Helper()
		cur, err := r.db.Collection(changes.Table).Aggregate(context.Background(), mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "source_table", Value: "employees"}, {Key: "deleted", Value: false}, {Key: "position", Value: bson.D{{Key: "$gt", Value: before}}}}}},
			{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}}, {Key: "lo", Value: bson.D{{Key: "$min", Value: "$position"}}}, {Key: "hi", Value: bson.D{{Key: "$max", Value: "$position"}}}}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var res []struct{ N, Lo, Hi int64 }
		cur.All(context.Background(), &res)
		if len(res) != 1 || res[0].N != docs || res[0].Hi-res[0].Lo+1 != docs {
			t.Errorf("%s: %v; want %d documents written at contiguous positions", label, res, docs)
		}
		r.checkInvariants()
	}
	update := func(label, title string) {
		t.Helper()
		before, _ := r.counters()
		r.inTxn(func(ctx context.Context) error {
			_, err := r.db.Collection("employees").UpdateMany(ctx, bson.D{{Key: "first_name", Value: "bulk"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "title", Value: title}}}})
			return err
		})
		r.waitFor(label, func() bool { _, applied := r.counters(); return applied >= before+docs })
		r.settle()
		check(label, before)
	}
	// The fault store counts a move just after its commit, so a commit can be
	// visible a moment before it is counted. Wait until the last one is
	// counted before reading the count, and again before comparing; without
	// that the settle before this point was sometimes counted late, as a
	// fourth move.
	counted := func() {
		t.Helper()
		r.waitFor("the last move to be counted", func() bool {
			moves := r.fault.appliedMoves()
			_, applied := r.counters()
			return len(moves) > 0 && moves[len(moves)-1] >= applied
		})
	}
	counted()
	moves := len(r.fault.appliedMoves())
	update("plain", "one")
	counted()
	// settle added two marker transactions after the update.
	if got := len(r.fault.appliedMoves()) - moves; got != 3 {
		t.Errorf("applied_through moved %d times for the update and two markers, want 3", got)
	}
	r.fault.mu.Lock()
	failed := r.fault.failed
	r.fault.mu.Unlock()
	r.fault.arm(3, false)
	update("mid-batch crash", "two")
	r.fault.arm(0, true)
	update("final commit crash", "three")
	r.fault.mu.Lock()
	if r.fault.failed-failed != 2 {
		t.Errorf("%d injected failures happened, want 2", r.fault.failed-failed)
	}
	r.fault.mu.Unlock()
}

// A non-transactional updateMany is one group per document; the groups
// already received merge into source transactions of up to batchRows
// documents, so it is applied in a few hundred applier transactions, not
// one per document.
func TestFeedMergesNonTransactionalWrites(t *testing.T) {
	const docs, batch = 100000, 1000
	r := newFeedRun(t, fmt.Sprintf(`"batchRows": %d`, batch))
	bulk := make([]any, docs)
	for i := range bulk {
		bulk[i] = bson.D{{Key: "_id", Value: oid(200000 + i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "many"}}
	}
	if _, err := r.db.Collection("employees").InsertMany(context.Background(), bulk); err != nil {
		t.Fatal(err)
	}
	r.start()
	r.settle()
	moves := len(r.fault.appliedMoves())
	before, _ := r.counters()
	began := time.Now()
	if _, err := r.db.Collection("employees").UpdateMany(context.Background(), bson.D{{Key: "first_name", Value: "many"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "title", Value: "x"}}}}); err != nil {
		t.Fatal(err)
	}
	r.waitFor("the updateMany", func() bool { _, applied := r.counters(); return applied >= before+docs })
	took := time.Since(began)
	txns := len(r.fault.appliedMoves()) - moves
	t.Logf("%d documents in %d source transactions, %v (%.0f documents/s)", docs, txns, took.Round(time.Millisecond), float64(docs)/took.Seconds())
	if txns > docs/batch*5 {
		t.Errorf("%d applier transactions for %d documents in batches of %d: the groups were not merged", txns, docs, batch)
	}
	if rate := float64(docs) / took.Seconds(); rate < 1000 {
		t.Errorf("%.0f documents per second, want well above the unmerged applier ceiling", rate)
	}
	r.settle()
	r.checkInvariants()
}

// An idle stream's post-batch token is recorded as the feed position, so
// the next restart resumes from there and not from an older token the
// oplog may have dropped.
func TestFeedRecordsTheIdleToken(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	r.settle()
	before, _, _ := r.feedState()
	// Other traffic on the cluster: the oplog moves while the synced
	// collections are quiet.
	r.waitFor("the idle token", func() bool {
		tok, _, _ := r.feedState()
		return tok > before
	})
	tok, _, _ := r.feedState()
	at, _ := tokenTime(tok)
	was, _ := tokenTime(before)
	if !after(at, was) {
		t.Errorf("feed position %v, was %v", at, was)
	}
}

// The rebuild scans a snapshot at T0, the stream position it resumes
// from: documents written while it scans are not in its pages (they come
// through the replay after T0), and since_changes still ends equal to the
// source.
func TestRebuildScansAtT0(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	pages := 0
	r.tune = func(f *Feed) {
		f.beforePage = func() {
			if pages++; pages == 1 {
				for i := 0; i < 5; i++ {
					r.insert("employees", bson.D{{Key: "_id", Value: oid(1100 + i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}})
				}
				r.remove("shift_types", oid(1))
			}
		}
	}
	r.start()
	if res := r.feed.lastRebuild(); !res.FirstSetup || res.Scanned != 4 {
		t.Errorf("rebuild %+v, want the 4 documents there at T0 scanned", res)
	}
	r.waitFor("the replay", func() bool { _, ok := r.entry("employees", uid(1104)); return ok })
	r.settle()
	if _, ok := r.entry("shift_types", uid(1)); ok {
		t.Error("the shift type deleted during the scan is live")
	}
	r.checkEqualsSource()
	r.checkInvariants()
}

// On a quiet replica set the last change before an idle period reaches
// since_changes within about the max await, not at the server's next
// periodic no-op write (10 s): while a group is pending the feed makes a
// tiny write of its own that moves the cluster time (design 4.3). Nothing
// here writes to the database but the changes under test: no nudge.
func TestFeedIdleLatency(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	r.settle()
	var worst time.Duration
	for i := 0; i < 4; i++ {
		time.Sleep(700 * time.Millisecond)
		id := bson.NewObjectID()
		start := time.Now()
		r.insert("shift_types", bson.D{{Key: "_id", Value: id}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "quiet"}})
		for {
			if _, ok := r.entry("shift_types", id.Hex()); ok {
				break
			}
			if time.Since(start) > 2*time.Second {
				t.Fatalf("change %d not in since_changes after %v on a quiet replica set", i, time.Since(start))
			}
			time.Sleep(20 * time.Millisecond)
		}
		if d := time.Since(start); d > worst {
			worst = d
		}
	}
	t.Logf("worst latency %v with a max await of %v", worst.Round(time.Millisecond), r.feed.MaxAwait)
}
