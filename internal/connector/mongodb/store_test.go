//go:build mongo

package mongodb

import (
	"context"
	"strconv"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/storetest"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// TestStore runs the store conformance suite against MongoDB.
func TestStore(t *testing.T) { storetest.Run(t, mongoHarness{}) }

// mongoHarness gives the suite a database of its own per test, set up by
// the setup script itself, applied with mongosh.
type mongoHarness struct{}

// testToken is a resume token as a 7.0 change stream returns it: its
// _data, which begins with the cluster time Timestamp(1710277281, 2).
const testToken = "8265F0C2A1000000022B022C0100296E5A10046B1BB9E1E4B54D3BA0F7A1A5E0C3D84846645F696400646500000000000000000000000004"

// FeedPosition is a resume token, recorded with its cluster time.
func (mongoHarness) FeedPosition() (position, doc string) {
	return testToken, `{"token": "` + testToken + `", "at": {"t": 1710277281, "i": 2}}`
}

func (mongoHarness) Database(t *testing.T, s storetest.Setup) storetest.Database {
	t.Helper()
	admin := mongotest.Client(t, "")
	name := setUpDatabase(t, admin, s == storetest.SetUp)
	return &mongoDatabase{admin: admin, name: name, coll: admin.Database(name).Collection(changes.Table)}
}

// setUpDatabase creates a database of its own for t, dropped when t ends,
// with the setup script applied when setup is true.
func setUpDatabase(t *testing.T, admin *mongo.Client, setup bool) string {
	t.Helper()
	name := mongotest.TempDB(t, admin)
	if setup {
		mongotest.RunScript(t, changes.MongoSetupScript(name, "", nil))
	}
	return name
}

// openStore opens a store on a client of its own, as a separate instance
// of Since would, with the feed's appName.
func openStore(t *testing.T, name string, ttl time.Duration) *Store {
	t.Helper()
	db := storeDatabase(mongotest.Client(t, feedAppName(name)), name)
	return NewStore(db, db, ttl)
}

// mongoDatabase is one test's database; admin is a client of its own that
// does what the suite does by hand.
type mongoDatabase struct {
	admin *mongo.Client
	name  string
	coll  *mongo.Collection
}

func (m *mongoDatabase) Open(t *testing.T, ttl time.Duration) changes.Store {
	t.Helper()
	return openStore(t, m.name, ttl)
}

func bkDoc(doc string) bson.D {
	return bson.D{{Key: "source_table", Value: changes.Bookkeeping}, {Key: "doc_id", Value: doc}, {Key: "scope", Value: ""}}
}

func (m *mongoDatabase) SetCounter(t *testing.T, n int64) {
	t.Helper()
	if _, err := m.coll.UpdateOne(context.Background(), bkDoc(changes.DocPosition), bson.D{{Key: "$set", Value: bson.D{{Key: "data.n", Value: n}}}}); err != nil {
		t.Fatal(err)
	}
}

// CutOff closes a connection of the writer's client on the server side.
// The transaction does not die with it: on MongoDB a transaction belongs
// to its session, not to a connection, and stays open on the server,
// holding the lease document, until the standby ends it (design 3.5) or
// transactionLifetimeLimitSeconds passes.
func (m *mongoDatabase) CutOff(t *testing.T, tx changes.WriteTx) {
	t.Helper()
	mongotest.FailPoint(t, m.admin, bson.D{{Key: "times", Value: 1}},
		bson.D{{Key: "failCommands", Value: bson.A{"ping"}}, {Key: "closeConnection", Value: true}})
	if err := tx.(*writeTx).sess.Client().Ping(context.Background(), nil); err == nil {
		t.Fatal("the connection was not closed")
	}
}

// KillIdle ends the idle transaction as an operator's killSessions would,
// once the lease has lapsed: MongoDB ends it by itself only after
// transactionLifetimeLimitSeconds (60 s by default).
func (m *mongoDatabase) KillIdle(t *testing.T, tx changes.WriteTx, ttl time.Duration) {
	t.Helper()
	time.Sleep(ttl + ttl/2)
	lsid := tx.(*writeTx).sess.ID()
	if err := m.admin.Database("admin").RunCommand(context.Background(), bson.D{{Key: "killSessions", Value: bson.A{lsid}}}).Err(); err != nil {
		t.Fatal(err)
	}
}

// Stall runs one long find inside the transaction: server-side JavaScript
// that sleeps.
func (m *mongoDatabase) Stall(t *testing.T, tx changes.WriteTx, d time.Duration) {
	t.Helper()
	w := tx.(*writeTx)
	ctx := mongo.NewSessionContext(context.Background(), w.sess)
	where := bson.D{{Key: "$where", Value: "sleep(" + strconv.FormatInt(d.Milliseconds(), 10) + ") || true"}}
	if err := w.s.write.Collection(changes.Table).FindOne(ctx, append(bkDoc(changes.DocLease), where...)).Err(); err != nil {
		t.Fatal(err)
	}
}

func (m *mongoDatabase) Doc(t *testing.T, doc string) string {
	t.Helper()
	var d struct {
		Data bson.Raw `bson:"data"`
	}
	if err := m.coll.FindOne(context.Background(), bkDoc(doc)).Decode(&d); err != nil {
		t.Fatalf("%s: %v", doc, err)
	}
	return string(dataJSON(d.Data))
}

func (m *mongoDatabase) SetDoc(doc, data string) error {
	d, err := bookkeepingData(doc, []byte(data))
	if err != nil {
		return err
	}
	_, err = m.coll.UpdateOne(context.Background(), bkDoc(doc), bson.D{{Key: "$set", Value: bson.D{{Key: "data", Value: d}}}})
	return err
}

func (m *mongoDatabase) RemoveDocs(t *testing.T, docs ...string) {
	t.Helper()
	filter := bson.D{{Key: "source_table", Value: changes.Bookkeeping}}
	if len(docs) > 0 {
		filter = append(filter, bson.E{Key: "doc_id", Value: bson.D{{Key: "$in", Value: docs}}})
	}
	if _, err := m.coll.DeleteMany(context.Background(), filter); err != nil {
		t.Fatal(err)
	}
}

func (m *mongoDatabase) Backup(t *testing.T) (restore func()) {
	t.Helper()
	ctx := context.Background()
	filter := bson.D{{Key: "source_table", Value: changes.Bookkeeping}}
	cur, err := m.coll.Find(ctx, filter)
	if err != nil {
		t.Fatal(err)
	}
	var saved []bson.Raw
	if err := cur.All(ctx, &saved); err != nil {
		t.Fatal(err)
	}
	return func() {
		if _, err := m.coll.DeleteMany(ctx, filter); err != nil {
			t.Fatal(err)
		}
		docs := make([]any, len(saved))
		for i, d := range saved {
			docs[i] = d
		}
		if _, err := m.coll.InsertMany(ctx, docs, options.InsertMany().SetOrdered(true)); err != nil {
			t.Fatal(err)
		}
	}
}
