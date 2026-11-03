//go:build mongo

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// TestCaptureEvents records the change stream fixtures of
// testdata/events from a 7.0 server, through the feed's own pipeline.
// It runs only with SINCE_CAPTURE_EVENTS=1; the grouping unit tests read
// what it wrote.
func TestCaptureEvents(t *testing.T) {
	if os.Getenv("SINCE_CAPTURE_EVENTS") == "" {
		t.Skip("SINCE_CAPTURE_EVENTS not set")
	}
	c := mongotest.Client(t, "")
	ctx := context.Background()
	type batch struct {
		Events []json.RawMessage `json:"events"`
		PBRT   string            `json:"pbrt"`
	}
	capture := func(t *testing.T, file string, batchSize int32, idle time.Duration, write func(db *mongo.Database)) {
		name := mongotest.TempDB(t, c)
		db := c.Database(name)
		for _, n := range []string{"a", "b", "z", changes.Table, "since_locks"} {
			if err := db.CreateCollection(ctx, n); err != nil {
				t.Fatal(err)
			}
		}
		opts := options.ChangeStream().SetMaxAwaitTime(300 * time.Millisecond)
		if batchSize > 0 {
			opts.SetBatchSize(batchSize)
		}
		cs, err := db.Watch(ctx, streamPipeline([]string{"a", "b"}), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer cs.Close(ctx)
		write(db)
		var out []batch
		cur := batch{}
		quiet := time.Time{}
		for {
			if cs.TryNext(ctx) {
				var b bytes.Buffer
				ej, err := bson.MarshalExtJSON(cs.Current, true, false)
				if err != nil {
					t.Fatal(err)
				}
				json.Indent(&b, ej, "", "")
				cur.Events = append(cur.Events, json.RawMessage(strings.ReplaceAll(b.String(), "\n", "")))
				if cs.RemainingBatchLength() == 0 {
					cur.PBRT = tokenData(cs.ResumeToken())
					out = append(out, cur)
					cur = batch{}
				}
				quiet = time.Time{}
				continue
			}
			if err := cs.Err(); err != nil {
				out = append(out, batch{PBRT: "error: " + err.Error()})
				break
			}
			p := tokenData(cs.ResumeToken())
			if len(out) == 0 || out[len(out)-1].PBRT != p || len(out[len(out)-1].Events) > 0 {
				out = append(out, batch{PBRT: p})
			}
			if quiet.IsZero() {
				quiet = time.Now()
			}
			if time.Since(quiet) > idle {
				break
			}
		}
		data, err := json.MarshalIndent(out, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join("testdata", "events", file), append(data, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	txn := func(db *mongo.Database, fn func(sc context.Context) error) {
		sess, err := c.StartSession()
		if err != nil {
			t.Fatal(err)
		}
		defer sess.EndSession(ctx)
		if _, err := sess.WithTransaction(ctx, func(sc context.Context) (any, error) { return nil, fn(sc) }); err != nil {
			t.Fatal(err)
		}
	}
	os.MkdirAll(filepath.Join("testdata", "events"), 0o755)

	t.Run("nontxn", func(t *testing.T) {
		capture(t, "nontxn.json", 0, 2*time.Second, func(db *mongo.Database) {
			a := db.Collection("a")
			a.InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "x", Value: 1}})
			a.UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: 2}}}})
			a.ReplaceOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "x", Value: 3}})
			a.InsertMany(ctx, []any{bson.D{{Key: "_id", Value: 2}}, bson.D{{Key: "_id", Value: 3}}})
			a.UpdateMany(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "y", Value: true}}}})
			db.Collection("z").InsertOne(ctx, bson.D{{Key: "_id", Value: 9}})
			a.DeleteOne(ctx, bson.D{{Key: "_id", Value: 1}})
		})
	})
	t.Run("txn", func(t *testing.T) {
		capture(t, "txn.json", 0, 2*time.Second, func(db *mongo.Database) {
			db.Collection("a").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
			txn(db, func(sc context.Context) error {
				db.Collection("a").InsertOne(sc, bson.D{{Key: "_id", Value: 2}})
				db.Collection("z").InsertOne(sc, bson.D{{Key: "_id", Value: 2}})
				db.Collection("b").InsertOne(sc, bson.D{{Key: "_id", Value: 2}})
				db.Collection("a").DeleteOne(sc, bson.D{{Key: "_id", Value: 1}})
				return nil
			})
			txn(db, func(sc context.Context) error {
				db.Collection("b").UpdateOne(sc, bson.D{{Key: "_id", Value: 2}}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: 1}}}})
				return nil
			})
			db.Collection("b").InsertOne(ctx, bson.D{{Key: "_id", Value: 3}})
		})
	})
	t.Run("applyops", func(t *testing.T) {
		// 24 documents of 1 MB in one transaction: more than one 16 MB
		// applyOps oplog entry, returned in batches of 5 events.
		big := strings.Repeat("x", 1<<20)
		capture(t, "applyops.json", 5, 2*time.Second, func(db *mongo.Database) {
			txn(db, func(sc context.Context) error {
				for i := range 24 {
					if _, err := db.Collection("a").InsertOne(sc, bson.D{{Key: "_id", Value: i}, {Key: "pad", Value: big}}); err != nil {
						return err
					}
				}
				return nil
			})
			db.Collection("b").InsertOne(ctx, bson.D{{Key: "_id", Value: 100}})
		})
	})
	t.Run("idle", func(t *testing.T) {
		// The last transaction before an idle period: only the periodic
		// no-op write moves the post-batch token past it.
		capture(t, "idle.json", 0, 12*time.Second, func(db *mongo.Database) {
			txn(db, func(sc context.Context) error {
				db.Collection("a").InsertOne(sc, bson.D{{Key: "_id", Value: 1}})
				db.Collection("b").InsertOne(sc, bson.D{{Key: "_id", Value: 1}})
				return nil
			})
		})
	})
	t.Run("ddl", func(t *testing.T) {
		capture(t, "ddl.json", 0, 2*time.Second, func(db *mongo.Database) {
			db.Collection("a").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
			db.Collection("a").Drop(ctx)
			db.Collection("b").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
			admin := c.Database("admin")
			admin.RunCommand(ctx, bson.D{{Key: "renameCollection", Value: db.Name() + ".b"}, {Key: "to", Value: db.Name() + ".y"}})
			admin.RunCommand(ctx, bson.D{{Key: "renameCollection", Value: db.Name() + ".z"}, {Key: "to", Value: db.Name() + ".a"}})
			db.Collection("a").InsertOne(ctx, bson.D{{Key: "_id", Value: 2}})
			db.Drop(ctx)
		})
	})
	t.Run("self", func(t *testing.T) {
		capture(t, "self.json", 0, 2*time.Second, func(db *mongo.Database) {
			sc := db.Collection(changes.Table)
			sc.InsertOne(ctx, bson.D{{Key: "source_table", Value: "~since"}, {Key: "doc_id", Value: "lease"}, {Key: "scope", Value: ""}})
			sc.InsertOne(ctx, bson.D{{Key: "source_table", Value: "~since"}, {Key: "doc_id", Value: "position"}, {Key: "scope", Value: ""}, {Key: "data", Value: bson.D{{Key: "n", Value: 0}}}})
			txn(db, func(s context.Context) error {
				sc.UpdateOne(s, bson.D{{Key: "doc_id", Value: "lease"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "data.owner", Value: "x"}}}})
				sc.UpdateOne(s, bson.D{{Key: "doc_id", Value: "position"}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "data.n", Value: 1}}}})
				sc.InsertOne(s, bson.D{{Key: "source_table", Value: "a"}, {Key: "doc_id", Value: "1"}, {Key: "scope", Value: "*"}})
				db.Collection("since_locks").UpdateOne(s, bson.D{{Key: "_id", Value: 7}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: 1}}}}, options.UpdateOne().SetUpsert(true))
				return nil
			})
			db.Collection("a").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
			sc.DeleteMany(ctx, bson.D{})
			db.Collection("b").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
		})
	})
}

// tokenData is the _data of a resume token document.
func tokenData(tok bson.Raw) string {
	s, _ := tok.Lookup("_data").StringValueOK()
	return s
}
