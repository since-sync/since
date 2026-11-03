package mongodb

// Pull's reads of the synced collections (docs/design/mongodb.md 6.3) and
// the one way a document becomes a connector.Row, shared with push: its
// row as internal/version hashes it (bsonval.Row, section 7.2), its key
// text and its version, with the stored document kept for the type rules
// of push (7.4).

import (
	"context"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
	"github.com/since-sync/since/internal/version"
)

// fetchBatch is how many keys one find of Fetch asks for.
const fetchBatch = 500

// shapes is what reading and writing a configured collection needs: the
// fields that make up its row, its _id type, and whether some scopeFk
// points at it.
type shapes struct {
	cfg     *config.Config
	fields  map[string]bsonval.Fields
	ids     map[string]bsonval.IDType
	parents map[string]bool
	idErr   map[string]error
}

func (c *Connector) shapes() *shapes {
	c.shapeOnce.Do(func() {
		var cfg *config.Config
		if c.conn != nil {
			cfg = c.conn.cfg
		}
		sh := &shapes{cfg: cfg, fields: map[string]bsonval.Fields{}, ids: map[string]bsonval.IDType{},
			parents: map[string]bool{}, idErr: map[string]error{}}
		if cfg != nil {
			for _, name := range cfg.TableNames() {
				info := c.tables[name]
				var declared []string
				if !info.ColumnsUnknown {
					for col := range info.Columns {
						declared = append(declared, col)
					}
				}
				sh.fields[name] = bsonval.Fields{Declared: declared, Exclude: cfg.Tables[name].Exclude}
				t, err := bsonval.IDTypeOf(info.Columns["_id"].Type)
				if err != nil {
					sh.idErr[name] = fmt.Errorf("collection %s: %w", name, err)
				}
				sh.ids[name] = t
				if _, parent, ok := cfg.Tables[name].Fk(); ok {
					sh.parents[parent] = true
				}
			}
		}
		c.shape = sh
	})
	return c.shape
}

// row is a stored document of table as a connector.Row: the synced fields
// as the version hashes them (the forms pull sends), its key text, its
// version, and the document itself as Native.
func (sh *shapes) row(table string, doc bson.Raw) (connector.Row, error) {
	key, err := bsonval.KeyText(doc.Lookup("_id"))
	if err != nil {
		return connector.Row{}, fmt.Errorf("collection %s: %w", table, err)
	}
	values := bsonval.Row(doc, sh.fields[table])
	t := sh.cfg.Tables[table]
	for k := range values {
		if t.Excluded(k) {
			delete(values, k)
		}
	}
	own := make(bson.Raw, len(doc))
	copy(own, doc)
	return connector.Row{Table: table, Key: key, Values: values, Version: version.Of(values), Native: own}, nil
}

// projection leaves out the top-level fields a collection excludes.
func (sh *shapes) projection(table string) bson.D {
	var p bson.D
	for _, name := range sh.cfg.Tables[table].Exclude {
		if name != "_id" && !strings.Contains(name, ".") {
			p = append(p, bson.E{Key: name, Value: 0})
		}
	}
	return p
}

// ids turns key texts into typed _ids. A key that does not convert to the
// collection's _id type cannot match a document and is left out
// (Postgres's keyCannotMatch).
func (sh *shapes) typedIDs(table string, keys []string) (bson.A, map[string]bool) {
	ids := make(bson.A, 0, len(keys))
	seen := make(map[string]bool, len(keys))
	for _, k := range keys {
		if seen[k] {
			continue
		}
		seen[k] = true
		id, err := bsonval.ParseKey(sh.ids[table], k)
		if err == nil {
			ids = append(ids, id)
		}
	}
	return ids, seen
}

// find reads the documents of ids in coll, as rows of table, on ctx (which
// may carry a session).
func (sh *shapes) find(ctx context.Context, coll *mongo.Collection, table string, ids bson.A) ([]connector.Row, error) {
	opts := options.Find()
	if p := sh.projection(table); len(p) > 0 {
		opts.SetProjection(p)
	}
	cur, err := coll.Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}, opts)
	if err != nil {
		return nil, err
	}
	defer cur.Close(context.WithoutCancel(ctx))
	var out []connector.Row
	for cur.Next(ctx) {
		r, err := sh.row(table, cur.Current)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, cur.Err()
}

// Fetch implements connector.Reader: find({_id: {$in}}) in batches of 500,
// in the pull's snapshot session when ctx carries the pull's read
// transaction (design 6.3), so the documents are read at the cluster time
// of the entries; otherwise at the majority commit point on the primary.
func (c *Connector) Fetch(ctx context.Context, table string, keys []string) ([]connector.Row, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if c.conn == nil {
		return nil, fmt.Errorf("the MongoDB catalog has no connection")
	}
	sh := c.shapes()
	if err := sh.idErr[table]; err != nil {
		return nil, err
	}
	ids, _ := sh.typedIDs(table, keys)
	coll := storeDatabase(c.conn.client, c.db).Collection(table)
	sess := snapshotSession(ctx, c.conn.client)
	var out []connector.Row
	for i := 0; i < len(ids); i += fetchBatch {
		chunk := ids[i:min(i+fetchBatch, len(ids))]
		err := snapshotRead(ctx, sess, c.conn.readGate, readAcquireWait, func(ctx context.Context) error {
			rows, err := sh.find(ctx, coll, table, chunk)
			out = append(out, rows...)
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
