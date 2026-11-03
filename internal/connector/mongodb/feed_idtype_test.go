//go:build mongo

package mongodb

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// A document whose _id is not of the collection's type, written while the
// feed runs: the feed stops before it, loudly (an error naming the
// collection and both types, again at every reconnect), and neither skips
// it nor applies anything written after it.
func TestFeedMixedIDTypeAtRuntime(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	var logs syncBuffer
	r.log = slog.New(slog.NewTextHandler(&logs, nil))
	r.start()
	r.settle()
	r.insert("shift_types", bson.D{{Key: "_id", Value: "not-an-objectid"}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "odd"}})
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(990)}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "after"}})
	want := []string{"level=ERROR", "shift_types", "_id is of type string", "objectId", "does not move past it"}
	r.waitFor("the error", func() bool {
		s := logs.String()
		for _, w := range want {
			if !strings.Contains(s, w) {
				return false
			}
		}
		return strings.Count(s, "_id is of type string") >= 2
	})
	time.Sleep(time.Second)
	if _, ok := r.entry("shift_types", oid(990).Hex()); ok {
		t.Error("a document written after the bad one was applied: the bad one was skipped")
	}
	if _, ok := r.entry("shift_types", "not-an-objectid"); ok {
		t.Error("the document with the wrong _id type has an entry")
	}
	if pos, applied := r.counters(); applied != pos {
		t.Errorf("applied_through %d, counter %d", applied, pos)
	}
}
