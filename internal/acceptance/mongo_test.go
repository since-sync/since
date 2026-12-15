package acceptance

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

const mongoRole = "since_acc"
const mongoPassword = "since-acc-pw"

type mongoFixture struct {
	hostport, name string
	admin          *mongo.Client
	db             *mongo.Database
}

func newMongo(t *testing.T) fixture {
	t.Helper()
	admin := mongotest.Client(t, "since-acceptance")
	name := mongotest.TempDB(t, admin)
	f := &mongoFixture{hostport: os.Getenv(mongotest.Env), name: name, admin: admin, db: admin.Database(name)}
	ctx := context.Background()

	obj := func(kv ...any) bson.D {
		d := bson.D{}
		for i := 0; i < len(kv); i += 2 {
			d = append(d, bson.E{Key: kv[i].(string), Value: kv[i+1]})
		}
		return d
	}
	schema := func(required bson.A, props bson.D) *options.CreateCollectionOptionsBuilder {
		return options.CreateCollection().SetValidator(obj("$jsonSchema", obj(
			"bsonType", "object", "required", required, "properties", props)))
	}
	mk := func(name string, o *options.CreateCollectionOptionsBuilder) {
		if err := f.db.CreateCollection(ctx, name, o); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	mk("sites", schema(bson.A{"tenant_id", "name", "updated_at"}, obj(
		"tenant_id", obj("bsonType", "string"), "name", obj("bsonType", "string"), "updated_at", obj("bsonType", "date"))))
	mk("tasks", schema(bson.A{"site_id", "title", "updated_at"}, obj(
		"site_id", obj("bsonType", "objectId"),
		"title", obj("bsonType", "string", "maxLength", maxTitle),
		"done", obj("bsonType", "bool"),
		"updated_at", obj("bsonType", "date"))))
	mk("priorities", schema(bson.A{"label"}, obj("_id", obj("bsonType", "int"), "label", obj("bsonType", "string"))))
	for coll, key := range map[string]string{"sites": "tenant_id", "tasks": "site_id"} {
		if _, err := f.db.Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{Keys: obj(key, 1)}); err != nil {
			t.Fatalf("index %s: %v", coll, err)
		}
	}
	// The user Since connects as, made before the setup script grants its role.
	err := admin.Database("admin").RunCommand(ctx, obj("createUser", mongoRole, "pwd", mongoPassword, "roles", bson.A{})).Err()
	if err != nil && !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("create user: %v", err)
	}
	return f
}

func (f *mongoFixture) Kind() string { return "mongodb" }
func (f *mongoFixture) NewID() string {
	return bson.NewObjectID().Hex()
}
func (f *mongoFixture) Role() string { return mongoRole }
func (f *mongoFixture) ServeEnv() []string {
	return []string{fmt.Sprintf("DATABASE_URL=mongodb://%s:%s@%s/%s?authSource=admin&tls=false", mongoRole, mongoPassword, f.hostport, f.name)}
}
func (f *mongoFixture) SetupEnv() []string {
	return []string{"SYNC_DB_TYPE=mongodb", "SYNC_DB_HOST=" + strings.Split(f.hostport, ":")[0], "SYNC_DB_NAME=" + f.name,
		"SYNC_DB_USER=" + mongoRole, "SYNC_DB_PASSWORD=" + mongoPassword}
}
func (f *mongoFixture) FeedSettings() string { return `{}` }

func (f *mongoFixture) ApplySetup(t *testing.T, script string) {
	t.Helper()
	mongotest.RunScript(t, script)
}

func oid(t *testing.T, s string) bson.ObjectID {
	t.Helper()
	id, err := bson.ObjectIDFromHex(s)
	if err != nil {
		t.Fatalf("object id %q: %v", s, err)
	}
	return id
}

func (f *mongoFixture) AddSite(t *testing.T, id, tenant, name string, at time.Time) {
	t.Helper()
	_, err := f.db.Collection("sites").InsertOne(context.Background(), bson.D{
		{Key: "_id", Value: oid(t, id)}, {Key: "tenant_id", Value: tenant}, {Key: "name", Value: name},
		{Key: "updated_at", Value: bson.NewDateTimeFromTime(at)}})
	if err != nil {
		t.Fatal(err)
	}
}

func (f *mongoFixture) AddTasks(t *testing.T, rows []rec) {
	t.Helper()
	for len(rows) > 0 {
		n := min(len(rows), 1000)
		var docs []any
		for _, r := range rows[:n] {
			at, _ := parseStamp(r["updated_at"])
			docs = append(docs, bson.D{{Key: "_id", Value: oid(t, r["id"])}, {Key: "site_id", Value: oid(t, r["site_id"])},
				{Key: "title", Value: r["title"]}, {Key: "done", Value: r["done"] == "true"}, {Key: "updated_at", Value: bson.NewDateTimeFromTime(at)}})
		}
		if _, err := f.db.Collection("tasks").InsertMany(context.Background(), docs); err != nil {
			t.Fatal(err)
		}
		rows = rows[n:]
	}
}

func (f *mongoFixture) SetTask(t *testing.T, id, title string, done bool, at time.Time) {
	t.Helper()
	_, err := f.db.Collection("tasks").UpdateOne(context.Background(), bson.D{{Key: "_id", Value: oid(t, id)}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "title", Value: title}, {Key: "done", Value: done}, {Key: "updated_at", Value: bson.NewDateTimeFromTime(at)}}}})
	if err != nil {
		t.Fatal(err)
	}
}

func (f *mongoFixture) DeleteTask(t *testing.T, id string) {
	t.Helper()
	if _, err := f.db.Collection("tasks").DeleteOne(context.Background(), bson.D{{Key: "_id", Value: oid(t, id)}}); err != nil {
		t.Fatal(err)
	}
}

func (f *mongoFixture) AddPriority(t *testing.T, id int, label string) {
	t.Helper()
	if _, err := f.db.Collection("priorities").InsertOne(context.Background(), bson.D{{Key: "_id", Value: int32(id)}, {Key: "label", Value: label}}); err != nil {
		t.Fatal(err)
	}
}

func (f *mongoFixture) Rows(t *testing.T, table string) []rec {
	t.Helper()
	cur, err := f.db.Collection(table).Find(context.Background(), bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	var docs []bson.M
	if err := cur.All(context.Background(), &docs); err != nil {
		t.Fatal(err)
	}
	var out []rec
	for _, d := range docs {
		r := rec{}
		for k, v := range d {
			name := k
			if k == "_id" {
				name = "id"
			}
			switch x := v.(type) {
			case bson.ObjectID:
				r[name] = x.Hex()
			case bson.DateTime:
				r[name] = stamp(x.Time())
			case bool:
				r[name] = fmt.Sprint(x)
			case string:
				r[name] = x
			default:
				r[name] = fmt.Sprint(x)
			}
		}
		out = append(out, r)
	}
	return out
}

func (f *mongoFixture) AgeDeleted(t *testing.T, days int) {
	t.Helper()
	old := time.Now().Add(-time.Duration(days) * 24 * time.Hour)
	_, err := f.db.Collection("since_changes").UpdateMany(context.Background(),
		bson.D{{Key: "deleted", Value: true}}, bson.D{{Key: "$set", Value: bson.D{{Key: "changed_at", Value: bson.NewDateTimeFromTime(old)}}}})
	if err != nil {
		t.Fatal(err)
	}
}

func (f *mongoFixture) Count(t *testing.T, table string) int {
	t.Helper()
	n, err := f.db.Collection(table).CountDocuments(context.Background(), bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	return int(n)
}
