package mongodb

// Pull on MongoDB (docs/design/mongodb.md section 6): the engine's pull
// code over the MongoDB store and Reader, against a feed writing
// since_changes from a fixture database.

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/scope"
)

// pullSide is what serve builds for pulls: a catalog on a client of its
// own (named app, so a fail point can single it out), its connector as the
// Reader and its change store.
type pullSide struct {
	app    string
	client *mongo.Client
	conn   *Connector
	store  changes.Store
	puller *engine.Puller
}

func newPullSide(r *feedRun) *pullSide {
	r.t.Helper()
	app := mongotest.Name("since-pull-")
	opts := options.Client().ApplyURI(mongotest.URI(r.t)).SetAppName(app)
	client, err := mongo.Connect(ReadClientOptions(opts))
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { client.Disconnect(context.Background()) })
	cat, err := Load(context.Background(), &driverSource{client: client, db: client.Database(r.name)}, r.name, "", r.cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	cat.conn = &catalogConn{client: client, uri: mongotest.URI(r.t), cfg: r.cfg, readGate: true}
	r.t.Cleanup(cat.conn.close)
	conn := &Connector{Catalog: cat, close: func() error { return nil }}
	store := cat.ChangeStore(r.cfg.Changes.Lease())
	return &pullSide{app: app, client: client, conn: conn, store: store, puller: engine.NewPuller(r.cfg, cat.tables, conn, store, nil)}
}

// pages pulls from cursor until more is false, limit rows a page, and
// returns the pages.
func (p *pullSide) pages(t *testing.T, set scope.Set, cursor string, limit int) []*engine.PullResult {
	t.Helper()
	var out []*engine.PullResult
	deadline := time.Now().Add(60 * time.Second)
	for len(out) < 100 && time.Now().Before(deadline) {
		res, err := p.puller.Pull(context.Background(), set, cursor, limit)
		if err != nil {
			t.Fatalf("pull: %v", err)
		}
		// A waiting page (nothing, the same cursor, more) asks the device
		// to come back shortly; it is not one of the pages counted here.
		if res.More && len(res.Changes) == 0 && res.Cursor == cursor {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		out = append(out, res)
		cursor = res.Cursor
		if !res.More {
			return out
		}
	}
	t.Fatal("the pull did not end")
	return nil
}

type pulled struct {
	op, version string
	row         engine.Wire
}

// collect is the last operation per table and key of the pages.
func collect(pages []*engine.PullResult) map[string]pulled {
	out := map[string]pulled{}
	for _, p := range pages {
		for _, c := range p.Changes {
			out[c.Table+"/"+c.Key["_id"].(string)] = pulled{c.Op, c.Version, c.Row}
		}
	}
	return out
}

// TestPullPages: a first sync in pages of one, with totalPages on its first
// page, then an incremental pull of an update, an insert and a delete; the
// rows are the documents with their versions, excluded fields left out.
func TestPullPages(t *testing.T) {
	r := newFeedRun(t, "")
	r.start()
	r.settle()
	p := newPullSide(r)
	set := mustScope(t, "tenant_id:42", "site_id:7")

	first := p.pages(t, set, "", 1)
	if first[0].TotalPages == nil || *first[0].TotalPages != 3 || first[0].TotalPagesCapped {
		t.Errorf("totalPages %v, want 3", first[0].TotalPages)
	}
	for _, pg := range first[1:] {
		if pg.TotalPages != nil {
			t.Error("totalPages on a later page")
		}
	}
	got := collect(first)
	want := map[string]string{
		"employees/" + uid(1):        r.version("employees", oid(1)),
		"training_records/" + uid(1): r.version("training_records", oid(1)),
		"shift_types/" + uid(1):      r.version("shift_types", oid(1)),
	}
	if len(got) != len(want) {
		t.Errorf("first sync: %v", got)
	}
	for k, v := range want {
		if got[k].op != "upsert" || got[k].version != v {
			t.Errorf("first sync %s: %+v, want version %s", k, got[k], v)
		}
	}
	emp := got["employees/"+uid(1)].row
	if emp["first_name"] != "Ann" || emp["_id"] != uid(1) || emp["tenant_id"] != int64(42) {
		t.Errorf("employee row %v", emp)
	}
	if _, ok := emp["password_hash"]; ok {
		t.Error("an excluded field was pulled")
	}
	last := first[len(first)-1]
	if last.OpenGroup {
		t.Error("the last page of the first sync ends inside a group")
	}

	// Incremental.
	r.update("employees", oid(1), bson.D{{Key: "title", Value: "Lead"}})
	r.insert("training_records", bson.D{{Key: "_id", Value: oid(2)}, {Key: "employee_id", Value: oid(1)}, {Key: "course", Value: "Welding"}})
	r.remove("shift_types", oid(1))
	r.settle()
	inc := collect(p.pages(t, set, last.Cursor, 0))
	if c := inc["employees/"+uid(1)]; c.op != "upsert" || c.row["title"] != "Lead" || c.version != r.version("employees", oid(1)) {
		t.Errorf("updated employee: %+v", c)
	}
	if c := inc["training_records/"+uid(2)]; c.op != "upsert" || c.row["course"] != "Welding" {
		t.Errorf("new training record: %+v", c)
	}
	if c := inc["shift_types/"+uid(1)]; c.op != "delete" {
		t.Errorf("deleted shift type: %+v", c)
	}
	if _, ok := inc["employees/"+uid(2)]; ok {
		t.Error("a document of another scope was pulled")
	}
}

// TestPullOpenGroup: a source transaction split over pages of one keeps
// openGroup true until its last document.
func TestPullOpenGroup(t *testing.T) {
	r := newFeedRun(t, "")
	r.start()
	r.settle()
	p := newPullSide(r)
	set := mustScope(t, "tenant_id:42", "site_id:7")
	cursor := p.pages(t, set, "", 0)[0].Cursor
	r.inTxn(func(ctx context.Context) error {
		for i := 0; i < 3; i++ {
			if _, err := r.db.Collection("employees").InsertOne(ctx, bson.D{{Key: "_id", Value: oid(100 + i)}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "Group"}}); err != nil {
				return err
			}
		}
		return nil
	})
	r.settle()
	var flags []bool
	for _, pg := range p.pages(t, set, cursor, 1) {
		if len(pg.Changes) == 1 && pg.Changes[0].Table == "employees" {
			flags = append(flags, pg.OpenGroup)
		}
	}
	if len(flags) != 3 || !flags[0] || !flags[1] || flags[2] {
		t.Errorf("openGroup over the transaction's pages: %v, want [true true false]", flags)
	}
}

// TestPullRefusals: every 409 reason, on MongoDB's vouching.
func TestPullRefusals(t *testing.T) {
	r := newFeedRun(t, "")
	r.start()
	r.settle()
	p := newPullSide(r)
	ctx := context.Background()
	set := mustScope(t, "tenant_id:42", "site_id:7")
	done := p.pages(t, set, "", 0)
	cursor := done[len(done)-1].Cursor

	reason := func(set scope.Set, cursor string) string {
		t.Helper()
		_, err := p.puller.Pull(ctx, set, cursor, 0)
		var ce *engine.CursorError
		if !errors.As(err, &ce) {
			t.Fatalf("pull with cursor %q: %v, want a refusal", cursor, err)
		}
		return ce.Reason
	}
	if got := reason(set, "not a cursor"); got != changes.ReasonMalformed {
		t.Errorf("malformed: %s", got)
	}
	if got := reason(mustScope(t, "tenant_id:42", "site_id:8"), cursor); got != changes.ReasonScope {
		t.Errorf("another scope: %s", got)
	}
	c, err := changes.DecodeCursor(cursor)
	if err != nil {
		t.Fatal(err)
	}
	other := c
	other.Identity = "rs9:0000000000000000"
	if got := reason(set, changes.EncodeCursor(other)); got != changes.ReasonRestored {
		t.Errorf("another identity: %s", got)
	}
	ahead := c
	ahead.Pos = c.Pos + 1000
	if got := reason(set, changes.EncodeCursor(ahead)); got != changes.ReasonRestored {
		t.Errorf("a cursor past the counter: %s", got)
	}
	// A purge horizon past the cursor.
	r.update("employees", oid(1), bson.D{{Key: "title", Value: "Moved on"}})
	r.settle()
	_, applied := r.counters()
	if _, err := r.db.Collection(changes.Table).UpdateOne(ctx, bk(changes.DocPurgeHorizon), bson.D{{Key: "$set", Value: bson.D{{Key: "data.n", Value: applied}}}}); err != nil {
		t.Fatal(err)
	}
	if got := reason(set, cursor); got != changes.ReasonPurged {
		t.Errorf("below the purge horizon: %s", got)
	}
}

// TestPullTotalPagesTimeout: a count that runs past its time leaves
// totalPages out and the page as it would be.
func TestPullTotalPagesTimeout(t *testing.T) {
	r := newFeedRun(t, "")
	r.start()
	r.settle()
	p := newPullSide(r)
	set := mustScope(t, "tenant_id:42", "site_id:7")
	before, err := p.puller.Pull(context.Background(), set, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if before.TotalPages == nil || *before.TotalPages != 2 {
		t.Fatalf("totalPages %v, want 2", before.TotalPages)
	}
	mongotest.FailPoint(t, r.admin, "alwaysOn", bson.D{{Key: "failCommands", Value: bson.A{"aggregate"}},
		{Key: "blockConnection", Value: true}, {Key: "blockTimeMS", Value: 3000}, {Key: "appName", Value: p.app}})
	old := engine.EstimateTimeout
	engine.EstimateTimeout = 300 * time.Millisecond
	defer func() { engine.EstimateTimeout = old }()
	after, err := p.puller.Pull(context.Background(), set, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if after.TotalPages != nil {
		t.Errorf("totalPages %d after a count past its time", *after.TotalPages)
	}
	if len(after.Changes) != len(before.Changes) || after.More != before.More {
		t.Errorf("the page changed: %+v, before %+v", after, before)
	}
}

// TestPullBusyWhenEveryConnectionIsHeld: a pull that waits longer than its
// acquire wait for a pool connection is turned away with
// connector.ErrBusy (design 6.1).
func TestPullBusyWhenEveryConnectionIsHeld(t *testing.T) {
	r := newFeedRun(t, "")
	ctx := context.Background()
	opts := options.Client().ApplyURI(mongotest.URI(t)).SetMaxPoolSize(1)
	client, err := mongo.Connect(ReadClientOptions(opts))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(ctx)
	db := storeDatabase(client, r.name)
	s := NewStore(db, db, time.Minute)
	s.AcquireWait = 500 * time.Millisecond
	s.gate = true

	// Hold the only connection with a slow command.
	held := make(chan error, 1)
	go func() {
		where := bson.D{{Key: "$where", Value: "sleep(3000) || true"}}
		held <- db.Collection("shift_types").FindOne(ctx, where).Err()
	}()
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	_, err = s.BeginRead(ctx)
	if !errors.Is(err, connector.ErrBusy) {
		t.Errorf("BeginRead with every connection held: %v, want ErrBusy", err)
	}
	if took := time.Since(start); took > 2500*time.Millisecond {
		t.Errorf("BeginRead waited %v", took)
	}
	if err := <-held; err != nil {
		t.Fatal(err)
	}
	// With the connection free again, a read runs as long as it needs:
	// the wait bounds the checkout, never the read.
	tx, err := s.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, _, err := tx.Get(ctx, changes.DocAppliedThrough); err != nil {
		t.Fatal(err)
	}
}

// TestPullPastTheSnapshotWindow: a pull whose snapshot fell out of the
// server's history window is answered as a waiting page with the same
// cursor (design 6.1). It lowers minSnapshotHistoryWindowInSeconds for the
// whole server.
func TestPullPastTheSnapshotWindow(t *testing.T) {
	mongotest.Disruptive(t)
	r := newFeedRun(t, "")
	r.start()
	r.settle()
	p := newPullSide(r)
	ctx := context.Background()
	admin := r.admin.Database("admin")
	var prev struct {
		W int `bson:"minSnapshotHistoryWindowInSeconds"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "getParameter", Value: 1}, {Key: "minSnapshotHistoryWindowInSeconds", Value: 1}}).Decode(&prev); err != nil {
		t.Fatal(err)
	}
	set := func(n int) {
		if err := admin.RunCommand(ctx, bson.D{{Key: "setParameter", Value: 1}, {Key: "minSnapshotHistoryWindowInSeconds", Value: n}}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	set(1)
	defer set(prev.W)

	tx, err := p.store.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, _, err := tx.Get(ctx, changes.DocAppliedThrough); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		r.update("employees", oid(1), bson.D{{Key: "title", Value: time.Now().String()}})
		time.Sleep(100 * time.Millisecond)
	}
	_, _, err = tx.Get(ctx, changes.DocAppliedThrough)
	if !errors.Is(err, changes.ErrSnapshotTooOld) {
		t.Fatalf("a read past the window: %v, want ErrSnapshotTooOld", err)
	}
	ctx = changes.WithReadTx(ctx, tx)
	if _, err := p.conn.Fetch(ctx, "employees", []string{uid(1)}); !errors.Is(err, changes.ErrSnapshotTooOld) {
		t.Errorf("a fetch past the window: %v", err)
	}
}
