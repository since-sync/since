//go:build mongo

package mongodb

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Documents created and then deleted or moved away while the feed was
// down: the feed merges the groups and reads the final state, yet each
// must still leave a delete in the scope it was created in, as the
// Postgres feed (which applies the source transactions one by one) does.
// The device that created such a row by push otherwise keeps it for good.
func TestFeedCreatedThenGoneWhileDown(t *testing.T) {
	r := newFeedRun(t, `"batchRows": 5000`)
	r.start()
	r.settle()
	r.stop()

	// Created, then deleted.
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(950)}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "gone"}})
	r.remove("shift_types", oid(950))
	// Created, then moved to another tenant.
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(951)}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "moved"}})
	r.update("shift_types", oid(951), bson.D{{Key: "tenant_id", Value: int32(43)}})
	// A scopeFk child created, then deleted.
	r.insert("training_records", bson.D{{Key: "_id", Value: oid(952)}, {Key: "employee_id", Value: oid(1)}, {Key: "course", Value: "Knots"}})
	r.remove("training_records", oid(952))
	// Created and updated in place: no extra delete.
	r.insert("shift_types", bson.D{{Key: "_id", Value: oid(953)}, {Key: "tenant_id", Value: int32(42)}, {Key: "name", Value: "a"}})
	r.update("shift_types", oid(953), bson.D{{Key: "name", Value: "b"}})

	r.start()
	r.settle()
	if !r.deletedIn("shift_types", uid(950), "tenant_id:42") {
		t.Error("the document created and deleted while the feed was down left no delete in its scope")
	}
	if !r.deletedIn("shift_types", uid(951), "tenant_id:42") {
		t.Error("the document created and moved while the feed was down left no delete in its old scope")
	}
	if e, ok := r.entry("shift_types", uid(951)); !ok || e.scope != "tenant_id:43" {
		t.Errorf("the moved document: %+v %v, want a live entry in tenant_id:43", e, ok)
	}
	if !r.deletedIn("training_records", uid(952), empScope7) {
		t.Error("the child created and deleted while the feed was down left no delete in its scope")
	}
	if n := r.count(bson.D{{Key: "source_table", Value: "shift_types"}, {Key: "doc_id", Value: uid(953)}}); n != 1 {
		t.Errorf("the document created and updated in place has %d entries, want 1", n)
	}
	if e, _ := r.entry("shift_types", uid(953)); e.version != r.version("shift_types", oid(953)) {
		t.Errorf("the document updated in place: %+v", e)
	}
	r.checkEqualsSource()
	r.checkInvariants()
}
