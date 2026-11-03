package mongodb

// This file is the part of the change feed that needs no server: the
// stream's pipeline, the decoding of its events, and their grouping into
// source transactions (docs/design/mongodb.md, sections 4.2 and 4.3).

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/since-sync/since/internal/changes"
)

// locksCollection holds the push lock buckets (design 8.3).
const locksCollection = "since_locks"

// streamPipeline is the change stream's pipeline on the application
// database (design 4.2). Its $match runs on the server: an event on
// since_changes or since_locks other than their drop or rename never
// reaches Since, so its own writes never feed back. The projection keeps
// events to keys and metadata.
func streamPipeline(collections []string) mongo.Pipeline {
	in := make(bson.A, len(collections))
	for i, c := range collections {
		in[i] = c
	}
	return mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "ns.coll", Value: bson.D{{Key: "$in", Value: in}}}},
			bson.D{{Key: "to.coll", Value: bson.D{{Key: "$in", Value: in}}}},
			bson.D{
				{Key: "ns.coll", Value: bson.D{{Key: "$in", Value: bson.A{changes.Table, locksCollection}}}},
				{Key: "operationType", Value: bson.D{{Key: "$in", Value: bson.A{"drop", "rename"}}}},
			},
			bson.D{{Key: "operationType", Value: bson.D{{Key: "$in", Value: bson.A{"dropDatabase", "invalidate"}}}}},
		}}}}},
		{{Key: "$project", Value: bson.D{
			{Key: "fullDocument", Value: 0},
			{Key: "updateDescription", Value: 0},
			{Key: "fullDocumentBeforeChange", Value: 0},
		}}},
	}
}
