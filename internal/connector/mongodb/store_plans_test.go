package mongodb

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/since-sync/since/internal/changes"
)

// plan is what a winning plan does: its stages and the indexes it scans.
type plan struct {
	stages  []string
	indexes []string
}

func (p plan) has(stage string) bool { return slices.Contains(p.stages, stage) }

func (p plan) String() string {
	return fmt.Sprintf("stages %v, indexes %v", p.stages, p.indexes)
}

// winningPlan walks an explain document's winning plans (never the
// rejected ones, nor the slot-based engine's own plan text).
func winningPlan(doc bson.Raw) plan {
	var p plan
	var walk func(v bson.RawValue, inWinning bool)
	walk = func(v bson.RawValue, inWinning bool) {
		switch v.Type {
		case bson.TypeEmbeddedDocument:
			elems, _ := v.Document().Elements()
			for _, e := range elems {
				switch e.Key() {
				case "rejectedPlans", "slotBasedPlan", "allPlansExecution":
					continue
				case "winningPlan":
					walk(e.Value(), true)
					continue
				}
				if inWinning {
					if e.Key() == "stage" && e.Value().Type == bson.TypeString {
						p.stages = append(p.stages, e.Value().StringValue())
					}
					if e.Key() == "indexName" && e.Value().Type == bson.TypeString {
						p.indexes = append(p.indexes, e.Value().StringValue())
					}
				}
				walk(e.Value(), inWinning)
			}
		case bson.TypeArray:
			vals, _ := v.Array().Values()
			for _, x := range vals {
				walk(x, inWinning)
			}
		}
	}
	walk(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: doc}, false)
	return p
}

func explain(t *testing.T, db *mongo.Database, cmd bson.D) plan {
	t.Helper()
	raw, err := db.RunCommand(context.Background(), bson.D{{Key: "explain", Value: cmd}, {Key: "verbosity", Value: "queryPlanner"}}).Raw()
	if err != nil {
		t.Fatalf("explain %v: %v", cmd, err)
	}
	return winningPlan(raw)
}

// The queries of the store use the indexes of design 2.3, on a
// since_changes of realistic shape: many scopes, deleted entries, children.
func TestStorePlans(t *testing.T) {
	s, _ := entryStore(t)
	ctx := context.Background()
	const n = 3000
	inTx(t, s, func(tx changes.WriteTx) error {
		first, _, err := tx.NextPositions(ctx, n)
		if err != nil {
			return err
		}
		var list []changes.Entry
		for i := range n {
			e := changes.Entry{SourceTable: []string{"sites", "employees", "visits"}[i%3], DocID: fmt.Sprintf("d%05d", i),
				Scope: fmt.Sprintf("tenant_id:%d", i%40), Version: strp("h:00"), Edits: 1, Position: first + int64(i), Txn: first,
				ChangedAt: time.Now().Add(-48 * time.Hour), Deleted: i%4 == 0}
			if e.SourceTable != "sites" {
				e.Parent = strp(fmt.Sprintf("d%05d", i-i%3))
			}
			list = append(list, e)
		}
		if err := tx.Upsert(ctx, list); err != nil {
			return err
		}
		return tx.SetAppliedThrough(ctx, first+n-1)
	})
	db := s.read
	coll := changes.Table
	find := func(filter, sort any, limit int64, proj any) bson.D {
		cmd := bson.D{{Key: "find", Value: coll}, {Key: "filter", Value: filter}}
		if sort != nil {
			cmd = append(cmd, bson.E{Key: "sort", Value: sort})
		}
		if limit > 0 {
			cmd = append(cmd, bson.E{Key: "limit", Value: limit})
		}
		if proj != nil {
			cmd = append(cmd, bson.E{Key: "projection", Value: proj})
		}
		return cmd
	}
	after := changes.Position{Pos: 1500, Scope: "tenant_id:7", DocID: "d01500"}
	for _, c := range []struct {
		name    string
		cmd     bson.D
		index   string
		noSort  bool
		covered bool
	}{
		{"page, the cursor's own key", find(pageFilter("tenant_id:7", after, n), pageSort, 100, nil), changes.IndexScopePosition, true, false},
		{"page, a key after the cursor's", find(pageFilter("tenant_id:8", after, n), pageSort, 100, nil), changes.IndexScopePosition, true, false},
		{"page, a key before the cursor's", find(pageFilter("tenant_id:6", after, n), pageSort, 100, nil), changes.IndexScopePosition, true, false},
		{"page, live only", find(append(pageFilter("tenant_id:7", after, n), bson.E{Key: "deleted", Value: false}), pageSort, 100, nil), changes.IndexScopePosition, true, false},
		{"has changes", find(pageFilter("tenant_id:7", after, n), nil, 1, bson.D{{Key: "_id", Value: 1}}), changes.IndexScopePosition, false, false},
		{"lookup", find(lookupFilter("employees", []string{"d00001", "d00004"}), nil, 0, nil), changes.IndexLive, false, false},
		{"entry any", find(entryAnyFilter("employees", "d00004"), entryAnySort, 1, nil), changes.IndexPrimaryKey, false, false},
		{"children", find(childrenFilter("employees", []string{"d00000", "d00003"}), nil, 0, nil), changes.IndexParent, false, false},
		{"live keys", find(liveKeysFilter("employees", strp("d01000")), bson.D{{Key: "doc_id", Value: 1}}, 100, bson.D{{Key: "_id", Value: 0}, {Key: "doc_id", Value: 1}}), changes.IndexLive, true, true},
		{"entries after", find(entriesAfterFilter(1000, 2000), entriesAfterSort, 500, nil), changes.IndexPosition, true, false},
		{"purge", find(purgeFilter(1000, 24*time.Hour), purgeSort, 500, bson.D{{Key: "_id", Value: 1}, {Key: "position", Value: 1}}), changes.IndexPosition, true, false},
		{"top entry", find(topEntryFilter(1000), topEntrySort, 1, bson.D{{Key: "_id", Value: 0}, {Key: "position", Value: 1}}), changes.IndexPosition, true, false},
		{"bookkeeping document", find(bk(changes.DocPosition), nil, 1, nil), changes.IndexPrimaryKey, false, false},
		{"generations", find(generationDocs(), bson.D{{Key: "doc_id", Value: 1}}, 0, nil), changes.IndexPrimaryKey, true, false},
	} {
		p := explain(t, db, c.cmd)
		t.Logf("%s: %s", c.name, p)
		if len(p.indexes) == 0 || slices.ContainsFunc(p.indexes, func(ix string) bool { return ix != c.index }) {
			t.Errorf("%s: %s, want only %s", c.name, p, c.index)
		}
		if p.has("COLLSCAN") || (c.noSort && p.has("SORT")) || (c.covered && p.has("FETCH")) {
			t.Errorf("%s: %s", c.name, p)
		}
	}

	// The first-sync count reads index keys only (design 9.4).
	keys := []string{"tenant_id:1", "tenant_id:2", "tenant_id:3"}
	count := bson.D{{Key: "aggregate", Value: coll}, {Key: "pipeline", Value: bson.A{
		bson.D{{Key: "$match", Value: countFilter(keys, n)}},
		bson.D{{Key: "$limit", Value: int64(1001)}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: 1}, {Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}}}}},
	}}, {Key: "cursor", Value: bson.D{}}}
	if p := explain(t, db, count); fmt.Sprint(p.indexes) != "["+changes.IndexScopePosition+"]" || p.has("FETCH") || p.has("COLLSCAN") {
		t.Errorf("count: %s, want a covered scan of %s", p, changes.IndexScopePosition)
	}
}
