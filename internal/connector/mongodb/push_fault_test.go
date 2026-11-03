//go:build mongo

package mongodb

// Push fault injection (docs/design/mongodb.md 8.5 and 11.1): each class of
// server error injected with the failCommand fail point, for this test's
// client only (its appName), comes out as the same 503 class as on
// Postgres; and a primary stepdown in the middle of a push loses no
// acknowledged push.

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
	"github.com/since-sync/since/internal/engine"
)

func TestPushErrorClasses(t *testing.T) {
	w := newPushWorld(t, `"client"`)
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	id := oid(9000)
	w.office(id, "open", "2026-01-01T00:00:00Z")
	edit := func(status string) []engine.PushChange {
		return []engine.PushChange{{Table: "work_orders", Key: map[string]any{"_id": id.Hex()},
			Values: map[string]any{"status": status, "edited_at": "2026-02-01T00:00:00Z"}}}
	}
	cases := []struct {
		name     string
		command  string
		code     int
		labels   []string
		detail   string // the ContentionError detail; "" for unavailable
		attempts int    // batches the push opens
	}{
		{"WriteConflict", "findAndModify", 112, []string{"TransientTransactionError"}, engine.DetailContended, 2},
		{"TransientTransactionError", "find", 6, []string{"TransientTransactionError"}, engine.DetailContended, 2},
		{"LockTimeout", "findAndModify", 24, nil, engine.DetailLocked, 1},
		{"LockBusy", "find", 46, nil, engine.DetailLocked, 1},
		{"MaxTimeMSExpired", "findAndModify", 50, nil, engine.DetailLocked, 1},
		{"ExceededTimeLimit", "find", 262, nil, engine.DetailLocked, 1},
		{"TransactionExceededLifetimeLimitSeconds", "findAndModify", 290, nil, engine.DetailLocked, 1},
		{"NotWritablePrimary", "findAndModify", 10107, nil, "", 1},
		{"PrimarySteppedDown", "find", 189, nil, "", 1},
		{"ShutdownInProgress", "findAndModify", 91, nil, "", 1},
		{"UnknownTransactionCommitResult", "commitTransaction", 64, []string{"UnknownTransactionCommitResult"}, "", 1},
	}
	for _, path := range []string{"batched", "sequential"} {
		for _, c := range cases {
			t.Run(path+"/"+c.name, func(t *testing.T) {
				w.t = t
				data := bson.D{{Key: "failCommands", Value: bson.A{c.command}}, {Key: "appName", Value: w.app}}
				switch {
				case c.command == "commitTransaction":
					// The commit runs and its write concern fails: the
					// outcome is unknown to the client, and no transaction
					// is left open on the server.
					data = append(data, bson.E{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: c.code},
						{Key: "codeName", Value: "WriteConcernFailed"}, {Key: "errmsg", Value: "injected"}, {Key: "errorLabels", Value: c.labels}}})
				case c.labels != nil:
					data = append(data, bson.E{Key: "errorCode", Value: c.code}, bson.E{Key: "errorLabels", Value: c.labels})
				default:
					data = append(data, bson.E{Key: "errorCode", Value: c.code})
				}
				mongotest.FailPoint(t, w.admin, "alwaysOn", data)
				_, err := w.pushers[path].Push(w.ctx, site7, edit("fault"))
				var ce *engine.ContentionError
				switch {
				case c.detail != "":
					if !errors.As(err, &ce) || ce.Detail != c.detail {
						t.Errorf("%v, want %s", err, c.detail)
					}
				default:
					if !errors.Is(err, engine.ErrUnavailable) || errors.As(err, &ce) {
						t.Errorf("%v, want unavailable", err)
					}
				}
				off := bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}
				if err := w.admin.Database("admin").RunCommand(context.Background(), off).Err(); err != nil {
					t.Fatal(err)
				}
				if res := w.push(path, site7, edit(c.name)...)[0]; res.Status != engine.Applied {
					t.Errorf("after the fault: %+v", res)
				}
			})
		}
	}
	// The push's own time limit (push.transactionSeconds) is locked.
	t.Run("transactionSeconds", func(t *testing.T) {
		w.t = t
		w.cfg.Push.TransactionSeconds = 1
		defer func() { w.cfg.Push.TransactionSeconds = 0 }()
		mongotest.FailPoint(t, w.admin, "alwaysOn", bson.D{{Key: "failCommands", Value: bson.A{"find"}},
			{Key: "blockConnection", Value: true}, {Key: "blockTimeMS", Value: 2500}, {Key: "appName", Value: w.app}})
		_, err := w.pushers["batched"].Push(w.ctx, site7, edit("slow"))
		var ce *engine.ContentionError
		if !errors.As(err, &ce) || ce.Detail != engine.DetailLocked {
			t.Errorf("%v, want locked", err)
		}
	})
}

// TestPushPrimaryStepdown: the primary steps down while a push holds its
// transaction open. The push either fails as a whole (unavailable or
// contended: the device sends it again) or answers applied; an applied
// answer is in the database, and the push sent again until it lands
// writes the document once.
func TestPushPrimaryStepdown(t *testing.T) {
	mongotest.Disruptive(t)
	w := newPushWorld(t, `"client"`)
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	emp := oid(9100)
	w.insert("employees", bson.D{{Key: "_id", Value: emp}, {Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "first_name", Value: "Parent"}})
	var once sync.Once
	p := w.pusher(heldShare{Connector: w.conn, after: func() {
		once.Do(func() {
			err := w.admin.Database("admin").RunCommand(context.Background(), bson.D{
				{Key: "replSetStepDown", Value: 2}, {Key: "secondaryCatchUpPeriodSecs", Value: 1}, {Key: "force", Value: true}}).Err()
			t.Logf("stepdown: %v", err)
		})
	}})
	child := []engine.PushChange{{Table: "training_records", Key: map[string]any{"_id": oid(9101).Hex()},
		Values: map[string]any{"employee_id": emp.Hex(), "course": "During the stepdown"}}}
	res, err := p.Push(w.ctx, site7, child)
	t.Logf("push during the stepdown: %+v %v", res, err)
	if err != nil {
		var ce *engine.ContentionError
		if !errors.Is(err, engine.ErrUnavailable) && !errors.As(err, &ce) {
			t.Errorf("push during the stepdown: %v, want unavailable or contended", err)
		}
	}
	deadline := time.Now().Add(60 * time.Second)
	for err != nil && time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
		res, err = p.Push(w.ctx, site7, child)
	}
	if err != nil || res[0].Status != engine.Applied {
		t.Fatalf("push after the stepdown: %+v %v", res, err)
	}
	n, err := w.db.Collection("training_records").CountDocuments(w.ctx, bson.D{{Key: "_id", Value: oid(9101)}})
	if err != nil || n != 1 {
		t.Errorf("the child: %d documents, %v", n, err)
	}
}

// A commit whose outcome the client cannot know (UnknownTransactionCommitResult
// on every commitTransaction retry) after the transaction did commit: the
// push answers unavailable, never a refusal, and the device's resend of the
// same push lands as applied without writing again, under every strategy,
// for a new document and for an edit.
func TestPushAmbiguousCommitThatLanded(t *testing.T) {
	site7 := mustScope(t, "tenant_id:42", "site_id:7")
	n := 9500
	for _, s := range []struct{ name, resolution string }{
		{"client", `"client"`},
		{"latest", `{ "strategy": "latest", "timestamp": "edited_at" }`},
		{"create-only", `"create-only"`},
	} {
		w := newPushWorld(t, s.resolution)
		for _, path := range []string{"batched", "sequential"} {
			t.Run(s.name+"/"+path, func(t *testing.T) {
				w.t = t
				n++
				created := oid(n)
				n++
				edited := oid(n)
				w.office(edited, "open", "2026-01-01T00:00:00Z")
				_, v, _ := w.stored("work_orders", edited.Hex())
				w.entry("work_orders", edited.Hex(), scope7, v, false)
				changes := []engine.PushChange{
					{Table: "work_orders", Key: map[string]any{"_id": created.Hex()},
						Values: map[string]any{"tenant_id": 42, "site_id": 7, "status": "new", "notes": "", "edited_at": "2026-02-01T00:00:00Z"}},
					{Table: "work_orders", Key: map[string]any{"_id": edited.Hex()}, Version: v,
						Values: map[string]any{"tenant_id": 42, "site_id": 7, "status": "done", "notes": "", "edited_at": "2026-02-01T00:00:00Z"}},
				}
				if s.name == "create-only" {
					changes = changes[:1]
				}
				mongotest.FailPoint(t, w.admin, "alwaysOn", bson.D{{Key: "failCommands", Value: bson.A{"commitTransaction"}}, {Key: "appName", Value: w.app},
					{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 64}, {Key: "codeName", Value: "WriteConcernFailed"},
						{Key: "errmsg", Value: "injected"}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}}})
				res, err := w.pushers[path].Push(w.ctx, site7, changes)
				if !errors.Is(err, engine.ErrUnavailable) {
					t.Fatalf("push with an unknown commit outcome: %+v %v, want unavailable", res, err)
				}
				off := bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}
				if err := w.admin.Database("admin").RunCommand(context.Background(), off).Err(); err != nil {
					t.Fatal(err)
				}
				// The first commit landed (the sequential path stops
				// there; the batched one commits every change in it).
				before := map[string]bson.Raw{}
				for i, c := range changes {
					id, _ := bson.ObjectIDFromHex(c.Key["_id"].(string))
					raw, err := w.db.Collection("work_orders").FindOne(w.ctx, bson.D{{Key: "_id", Value: id}}).Raw()
					st, _ := raw.Lookup("status").StringValueOK()
					switch {
					case err == nil && st == c.Values["status"]:
						before[id.Hex()] = raw
					case i == 0 || path == "batched":
						t.Fatalf("%s: %v %q, want the push's %q: the commit landed", c.Key["_id"], err, st, c.Values["status"])
					}
				}
				for i, r := range w.push(path, site7, changes...) {
					_, landed := before[changes[i].Key["_id"].(string)]
					if r.Status != engine.Applied || (landed && len(r.Applied) != 0) {
						t.Errorf("resend of change %d (landed %v): %+v, want applied, with nothing written for what landed", i, landed, r)
					}
				}
				for k, b := range before {
					id, _ := bson.ObjectIDFromHex(k)
					if after := w.raw("work_orders", id); !bytes.Equal(after, b) {
						t.Errorf("%s written again: %v, then %v", k, b, after)
					}
				}
			})
		}
	}
}
