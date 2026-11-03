//go:build mongo

package changes

import (
	"context"
	"regexp"
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// The setup script applied twice to a throwaway database: the first run
// creates everything, the second changes nothing (the counter moved in
// between stays where it is, the identity keeps its id).
func TestMongoSetupScriptIdempotent(t *testing.T) {
	c := mongotest.Client(t, "")
	ctx := context.Background()
	name := mongotest.TempDB(t, c)
	user := mongotest.Name("since_setup_")
	admin := c.Database("admin")
	if err := admin.RunCommand(ctx, bson.D{{Key: "createUser", Value: user}, {Key: "pwd", Value: "x"}, {Key: "roles", Value: bson.A{}}}).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.RunCommand(context.Background(), bson.D{{Key: "dropUser", Value: user}})
		c.Database(name).RunCommand(context.Background(), bson.D{{Key: "dropRole", Value: MongoRole}})
	})
	script := MongoSetupScript(name, user, []string{"orders", "sites"})
	app := c.Database(name)
	changes := app.Collection(Table)

	mongotest.RunScript(t, script)
	state := func() (string, int64) {
		t.Helper()
		var doc struct {
			Data struct {
				ID string `bson:"id"`
				N  any    `bson:"n"`
			} `bson:"data"`
		}
		if err := changes.FindOne(ctx, bson.D{{Key: "source_table", Value: Bookkeeping}, {Key: "doc_id", Value: DocIdentity}, {Key: "scope", Value: ""}}).Decode(&doc); err != nil {
			t.Fatal(err)
		}
		id := doc.Data.ID
		if err := changes.FindOne(ctx, bson.D{{Key: "source_table", Value: Bookkeeping}, {Key: "doc_id", Value: DocPosition}, {Key: "scope", Value: ""}}).Decode(&doc); err != nil {
			t.Fatal(err)
		}
		n, ok := doc.Data.N.(int64)
		if !ok {
			t.Fatalf("position n is %T, want int64", doc.Data.N)
		}
		return id, n
	}
	id, n := state()
	if !regexp.MustCompile(`^[0-9a-f]{16}$`).MatchString(id) || n != 0 {
		t.Fatalf("seeded identity %q, counter %d", id, n)
	}
	if _, err := changes.UpdateOne(ctx, bson.D{{Key: "source_table", Value: Bookkeeping}, {Key: "doc_id", Value: DocPosition}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "data.n", Value: int64(5)}}}}); err != nil {
		t.Fatal(err)
	}

	mongotest.RunScript(t, script)
	if id2, n2 := state(); id2 != id || n2 != 5 {
		t.Errorf("after the second run: identity %q (was %q), counter %d (was 5)", id2, id, n2)
	}

	// The collections, with the simple collation.
	for _, coll := range []string{Table, LocksCollection} {
		specs, err := app.ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: coll}})
		if err != nil || len(specs) != 1 {
			t.Fatalf("%s: %v %v", coll, specs, err)
		}
		if loc, err := specs[0].Options.LookupErr("collation", "locale"); err == nil && loc.StringValue() != "simple" {
			t.Errorf("%s collation %s", coll, loc)
		}
		if _, err := specs[0].Options.LookupErr("validator"); err == nil {
			t.Errorf("%s has a validator", coll)
		}
	}

	// The five indexes, by name, keys and options.
	cur, err := changes.Indexes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var idx []bson.M
	if err := cur.All(ctx, &idx); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, ix := range idx {
		ext, _ := bson.MarshalExtJSON(bson.D{{Key: "key", Value: ix["key"]}, {Key: "partial", Value: ix["partialFilterExpression"]}, {Key: "unique", Value: ix["unique"]}}, false, false)
		got[ix["name"].(string)] = string(ext)
	}
	want := map[string]string{
		"_id_":             `{"key":{"_id":1},"partial":null,"unique":null}`,
		IndexPrimaryKey:    `{"key":{"source_table":1,"doc_id":1,"scope":1},"partial":null,"unique":true}`,
		IndexLive:          `{"key":{"source_table":1,"doc_id":1},"partial":{"deleted":false},"unique":true}`,
		IndexScopePosition: `{"key":{"scope":1,"position":1,"doc_id":1,"deleted":1},"partial":null,"unique":null}`,
		IndexPosition:      `{"key":{"position":1,"scope":1,"doc_id":1},"partial":null,"unique":null}`,
		IndexParent:        `{"key":{"source_table":1,"parent":1},"partial":{"parent":{"$exists":true}},"unique":null}`,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("index %s = %s, want %s", k, got[k], v)
		}
	}
	if len(got) != len(want) {
		t.Errorf("indexes = %v", got)
	}

	// Every seed, once; the buckets, once each, with int32 ids.
	for _, doc := range MongoSeedDocs {
		if n, err := changes.CountDocuments(ctx, bson.D{{Key: "source_table", Value: Bookkeeping}, {Key: "doc_id", Value: doc}, {Key: "scope", Value: ""}}); err != nil || n != 1 {
			t.Errorf("seed %s: %d %v", doc, n, err)
		}
	}
	if n, err := changes.CountDocuments(ctx, bson.D{}); err != nil || n != int64(len(MongoSeedDocs)) {
		t.Errorf("since_changes holds %d documents %v", n, err)
	}
	locks := app.Collection(LocksCollection)
	if n, err := locks.CountDocuments(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "int"}, {Key: "$gte", Value: 0}, {Key: "$lt", Value: LockBuckets}}}, {Key: "n", Value: bson.D{{Key: "$type", Value: "long"}}}}); err != nil || n != LockBuckets {
		t.Errorf("lock buckets: %d %v", n, err)
	}
	if n, err := locks.CountDocuments(ctx, bson.D{}); err != nil || n != LockBuckets {
		t.Errorf("since_locks holds %d documents %v", n, err)
	}

	// The role and its grant.
	var roles struct {
		Roles []struct {
			Privileges []struct {
				Resource struct {
					DB         string `bson:"db"`
					Collection string `bson:"collection"`
				} `bson:"resource"`
				Actions []string `bson:"actions"`
			} `bson:"privileges"`
		} `bson:"roles"`
	}
	if err := app.RunCommand(ctx, bson.D{{Key: "rolesInfo", Value: MongoRole}, {Key: "showPrivileges", Value: true}}).Decode(&roles); err != nil || len(roles.Roles) != 1 {
		t.Fatalf("rolesInfo: %+v %v", roles, err)
	}
	privs := map[string][]string{}
	for _, p := range roles.Roles[0].Privileges {
		if p.Resource.DB != name {
			t.Errorf("privilege on %s", p.Resource.DB)
		}
		a := slices.Clone(p.Actions)
		slices.Sort(a)
		privs[p.Resource.Collection] = a
	}
	wantPrivs := map[string][]string{
		"":              {"changeStream", "find", "listCollections", "listIndexes"},
		"orders":        {"insert", "update"},
		"sites":         {"insert", "update"},
		Table:           {"find", "insert", "remove", "update"},
		LocksCollection: {"find", "insert", "update"},
	}
	if len(privs) != len(wantPrivs) {
		t.Errorf("privileges = %v", privs)
	}
	for coll, actions := range wantPrivs {
		if !slices.Equal(privs[coll], actions) {
			t.Errorf("privileges on %q = %v, want %v", coll, privs[coll], actions)
		}
	}
	var users struct {
		Users []struct {
			Roles []struct {
				Role string `bson:"role"`
				DB   string `bson:"db"`
			} `bson:"roles"`
		} `bson:"users"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "usersInfo", Value: user}}).Decode(&users); err != nil || len(users.Users) != 1 {
		t.Fatalf("usersInfo: %v", err)
	}
	if r := users.Users[0].Roles; len(r) != 1 || r[0].Role != MongoRole || r[0].DB != name {
		t.Errorf("user roles = %+v", r)
	}
}
