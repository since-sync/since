package mongodb

// The reads check-config makes beyond the catalog: the server settings, the
// state of since_changes and since_locks, the _id type probe and the
// missing-parent count (docs/design/mongodb.md 10.4).

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
)

// probeTime bounds each query of the checks that read documents.
const probeTime = 5 * time.Second

// numeric reads a number of any BSON numeric type.
func numeric(v any) (float64, bool) {
	switch n := v.(type) {
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case float64:
		return n, true
	}
	return 0, false
}

func unauthorized(err error) bool {
	var ce mongo.CommandError
	return errors.As(err, &ce) && (ce.Code == 13 || ce.Name == "Unauthorized")
}

// Settings reads the settings with getParameter and the oplog window, which
// both need clusterMonitor. A role without it gets Readable false.
func (s *driverSource) Settings(ctx context.Context) (Settings, error) {
	out := Settings{ChangesShare: -1}
	var params bson.M
	cmd := bson.D{{Key: "getParameter", Value: 1}, {Key: "transactionLifetimeLimitSeconds", Value: 1},
		{Key: "minSnapshotHistoryWindowInSeconds", Value: 1}, {Key: "featureCompatibilityVersion", Value: 1}}
	if err := s.client.Database("admin").RunCommand(ctx, cmd).Decode(&params); err != nil {
		if unauthorized(err) {
			return out, nil
		}
		return out, err
	}
	out.Readable = true
	if n, ok := numeric(params["transactionLifetimeLimitSeconds"]); ok {
		out.TransactionLifetimeSeconds = int(n)
	}
	if n, ok := numeric(params["minSnapshotHistoryWindowInSeconds"]); ok {
		out.SnapshotWindowSeconds = int(n)
	}
	if fcv, ok := params["featureCompatibilityVersion"].(bson.M); ok {
		out.FCV, _ = fcv["version"].(string)
	}
	oplog := s.client.Database("local").Collection("oplog.rs")
	edge := func(order int) (uint32, bool) {
		var doc struct {
			TS bson.Timestamp `bson:"ts"`
		}
		err := oplog.FindOne(ctx, bson.D{}, options.FindOne().SetSort(bson.D{{Key: "$natural", Value: order}}).SetProjection(bson.D{{Key: "ts", Value: 1}})).Decode(&doc)
		return doc.TS.T, err == nil
	}
	if first, ok := edge(1); ok {
		if last, ok := edge(-1); ok && last >= first {
			out.OplogHours = float64(last-first) / 3600
		}
	}
	// The share of the latest oplog entries that are since_changes writes.
	cur, err := oplog.Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "$natural", Value: -1}}).
		SetLimit(20000).SetProjection(bson.D{{Key: "ns", Value: 1}}))
	if err == nil {
		var total, mine float64
		ns := s.db.Name() + "." + changes.Table
		for cur.Next(ctx) {
			var e struct {
				NS string `bson:"ns"`
			}
			if cur.Decode(&e) == nil {
				total++
				if e.NS == ns {
					mine++
				}
			}
		}
		cur.Close(ctx)
		if total > 0 {
			out.ChangesShare = mine / total
		}
	}
	return out, nil
}

// Since reads the indexes of since_changes, which bookkeeping documents it
// holds and how many lock buckets since_locks has.
func (s *driverSource) Since(ctx context.Context) (SinceInfo, error) {
	var out SinceInfo
	cur, err := s.db.Collection(changes.Table).Indexes().List(ctx)
	if err != nil {
		return out, err
	}
	for cur.Next(ctx) {
		var spec struct {
			Name      string   `bson:"name"`
			Key       bson.D   `bson:"key"`
			Unique    bool     `bson:"unique"`
			Partial   bson.Raw `bson:"partialFilterExpression"`
			Collation struct {
				Locale string `bson:"locale"`
			} `bson:"collation"`
		}
		if err := cur.Decode(&spec); err != nil {
			cur.Close(ctx)
			return out, err
		}
		is := IndexSpec{Name: spec.Name, Unique: spec.Unique, Collation: spec.Collation.Locale}
		for _, e := range spec.Key {
			if n, ok := numeric(e.Value); ok && n == 1 {
				is.Keys = append(is.Keys, e.Key)
			} else {
				is.Keys = append(is.Keys, fmt.Sprintf("%s:%v", e.Key, e.Value))
			}
		}
		if len(spec.Partial) > 0 {
			if text, err := bson.MarshalExtJSON(spec.Partial, false, false); err == nil {
				is.Partial = string(text)
			}
		}
		out.Indexes = append(out.Indexes, is)
	}
	cur.Close(ctx)
	if err := cur.Err(); err != nil {
		return out, err
	}

	docs, err := s.db.Collection(changes.Table).Find(ctx, bson.D{{Key: "source_table", Value: changes.Bookkeeping}},
		options.Find().SetProjection(bson.D{{Key: "doc_id", Value: 1}}))
	if err != nil {
		return out, err
	}
	for docs.Next(ctx) {
		var d struct {
			DocID string `bson:"doc_id"`
		}
		if docs.Decode(&d) == nil {
			out.Seeds = append(out.Seeds, d.DocID)
		}
	}
	docs.Close(ctx)
	if err := docs.Err(); err != nil {
		return out, err
	}
	if out.Buckets, err = s.db.Collection(changes.LocksCollection).CountDocuments(ctx, bson.D{}); err != nil {
		// since_locks missing is reported by the collection list.
		out.Buckets = 0
	}
	return out, nil
}

// typeAlias is the $type alias of a BSON type.
func typeAlias(t bson.Type) string {
	switch t {
	case bson.TypeDouble:
		return "double"
	case bson.TypeString:
		return "string"
	case bson.TypeEmbeddedDocument:
		return "object"
	case bson.TypeArray:
		return "array"
	case bson.TypeBinary:
		return "binData"
	case bson.TypeUndefined:
		return "undefined"
	case bson.TypeObjectID:
		return "objectId"
	case bson.TypeBoolean:
		return "bool"
	case bson.TypeDateTime:
		return "date"
	case bson.TypeNull:
		return "null"
	case bson.TypeRegex:
		return "regex"
	case bson.TypeInt32:
		return "int"
	case bson.TypeTimestamp:
		return "timestamp"
	case bson.TypeInt64:
		return "long"
	case bson.TypeDecimal128:
		return "decimal"
	}
	return t.String()
}

// idAlias is the $type alias of a declared _id type.
func idAlias(t bsonval.IDType) string {
	switch t {
	case bsonval.IDUUID:
		return "binData"
	case bsonval.IDString:
		return "string"
	case bsonval.IDInt32:
		return "int"
	case bsonval.IDInt64:
		return "long"
	}
	return "objectId"
}

// OtherIDType looks for one document whose _id is not of the declared type
// (design 7.1): {_id: {$not: {$type: <declared>}}}, limit 1, covered by the
// _id index, bounded in time.
func (s *driverSource) OtherIDType(ctx context.Context, collection string, declared bsonval.IDType) (string, error) {
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$type", Value: idAlias(declared)}}}}}}
	var doc bson.Raw
	ctx, cancel := context.WithTimeout(ctx, probeTime)
	defer cancel()
	err := s.db.Collection(collection).FindOne(ctx, filter, options.FindOne().
		SetProjection(bson.D{{Key: "_id", Value: 1}}).SetHint(bson.D{{Key: "_id", Value: 1}})).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	id, err := doc.LookupErr("_id")
	if err != nil {
		return "", err
	}
	return typeAlias(id.Type), nil
}

// IsEmpty implements Source.
func (s *driverSource) IsEmpty(ctx context.Context, collection string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTime)
	defer cancel()
	err := s.db.Collection(collection).FindOne(ctx, bson.D{}, options.FindOne().
		SetProjection(bson.D{{Key: "_id", Value: 1}}).SetHint(bson.D{{Key: "_id", Value: 1}})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return true, nil
	}
	return false, err
}

// MissingParents counts the documents of child, among the first limit with
// the field set, whose value names no document of parent. The distinct
// values are grouped on the server and looked up in batches, so a value is
// read once however many documents hold it.
func (s *driverSource) MissingParents(ctx context.Context, child, field, parent string, parentID bsonval.IDType, limit int64) (MissingResult, error) {
	var res MissingResult
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	cur, err := s.db.Collection(child).Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: field, Value: bson.D{{Key: "$ne", Value: nil}}}}}},
		{{Key: "$limit", Value: limit}},
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$" + field}, {Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}}}}},
	})
	if err != nil {
		return res, err
	}
	defer cur.Close(ctx)
	counts := map[string]int64{} // key text -> documents
	typed := map[string]any{}    // key text -> typed _id to look up
	unreadable := int64(0)       // values that are no key of the parent's type
	for cur.Next(ctx) {
		var g struct {
			Value bson.RawValue `bson:"_id"`
			N     int64         `bson:"n"`
		}
		if err := cur.Decode(&g); err != nil {
			return res, err
		}
		res.Checked += g.N
		text, err := bsonval.KeyText(g.Value)
		if err != nil {
			unreadable += g.N
			continue
		}
		id, err := bsonval.ParseKey(parentID, text)
		if err != nil {
			unreadable += g.N
			continue
		}
		counts[text] += g.N
		typed[text] = id
	}
	if err := cur.Err(); err != nil {
		return res, err
	}
	res.Missing = unreadable
	texts := make([]string, 0, len(typed))
	for t := range typed {
		texts = append(texts, t)
	}
	const batch = 1000
	found := map[string]bool{}
	for i := 0; i < len(texts); i += batch {
		chunk := texts[i:min(i+batch, len(texts))]
		ids := make(bson.A, len(chunk))
		for j, t := range chunk {
			ids[j] = typed[t]
		}
		pc, err := s.db.Collection(parent).Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}},
			options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}))
		if err != nil {
			return res, err
		}
		for pc.Next(ctx) {
			var d struct {
				ID bson.RawValue `bson:"_id"`
			}
			if pc.Decode(&d) == nil {
				if text, err := bsonval.KeyText(d.ID); err == nil {
					found[text] = true
				}
			}
		}
		pc.Close(ctx)
		if err := pc.Err(); err != nil {
			return res, err
		}
	}
	for text, n := range counts {
		if !found[text] {
			res.Missing += n
		}
	}
	return res, nil
}

// serviceOf names a wire-compatible service from the text of the hello and
// buildInfo replies. It is a best effort: those services differ in what
// they report, and one that reports nothing recognizable passes here and
// fails on its first change stream or transaction.
func serviceOf(replies ...bson.Raw) string {
	var text strings.Builder
	for _, r := range replies {
		if j, err := bson.MarshalExtJSON(r, false, false); err == nil {
			text.WriteString(strings.ToLower(string(j)))
		}
	}
	switch s := text.String(); {
	case strings.Contains(s, "documentdb"):
		return "Amazon DocumentDB"
	case strings.Contains(s, "cosmos"):
		return "Azure Cosmos DB for MongoDB"
	}
	return ""
}
