package mongodb

// Push on MongoDB (docs/design/mongodb.md section 8). A push is one
// multi-document transaction on the primary with snapshot reads and a
// majority commit, every operation under the deadline of
// push.transactionSeconds (sent as maxTimeMS, the commit's included).
//
// No document is locked: a concurrent write to a document this push writes
// makes one of the two writes fail with WriteConflict, which is the effect
// FOR UPDATE has on Postgres. A parent the push only reads for a scope
// check would not conflict with anything (write skew), so the push writes a
// Since-owned lock document instead (8.3): for every parent or grandparent
// read for a scope check, and for every document read for writing in a
// collection some scopeFk points at, it increments the since_locks bucket
// of that document, in ascending bucket order. Two pushes that touch the
// same parent write the same bucket and conflict, so one is retried and
// decides against the other's committed result.
//
// A write the database refuses aborts the whole transaction (there are no
// savepoints): Apply stops at it with connector.WriteAbortedError and the
// engine runs the push again without it (8.4).

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
)

var (
	_ connector.BatchWriter       = (*Connector)(nil)
	_ connector.StoredWireDecoder = (*Connector)(nil)
)

// FromWire implements connector.WireDecoder: the value a pushed JSON value
// is written as when nothing is stored yet (design 7.4, rules 1 and 3).
// Push asks FromWireAs instead.
func (c *Connector) FromWire(v any, col config.Column) (any, error) {
	return bsonval.FromWire(v, col, nil)
}

// FromWireAs implements connector.StoredWireDecoder with bsonval.FromWire:
// the declared type, else the type of the field in the stored document,
// else the default. The value to write is a driver value; the compared one
// is the same value as a read gives it (bsonval.HashValue), so a field sent
// back as pulled compares equal and writes nothing.
func (c *Connector) FromWireAs(v any, name string, col config.Column, stored *connector.Row) (write, read any, err error) {
	var rv *bson.RawValue
	if stored != nil {
		if doc, ok := stored.Native.(bson.Raw); ok {
			if x, err := doc.LookupErr(name); err == nil {
				rv = &x
			}
		}
	}
	w, err := bsonval.FromWire(v, col, rv)
	if err != nil {
		return nil, nil, err
	}
	return w, bsonval.HashValue(w), nil
}

// bucketOf is the since_locks bucket of a document: the first 12 bits of
// the SHA-256 of its collection and key text.
func bucketOf(table, key string) int32 {
	h := sha256.Sum256([]byte(table + "\x00" + key))
	return int32(binary.BigEndian.Uint16(h[:2]) >> 4)
}

// pushTx is one push's transaction.
type pushTx struct {
	c        *Connector
	sh       *shapes
	sess     *mongo.Session
	db       *mongo.Database
	deadline time.Time
	// base is the context Begin was called with, without its
	// cancellation, for Tx.Commit and Tx.Rollback, which take none.
	base context.Context
	// locked are the buckets this transaction has written.
	locked map[int32]bool
	// present are the collections this push found to exist before its
	// first insert into them.
	present map[string]bool
	done    bool
	// failed is set once an operation has failed: the transaction may be
	// left open on the server (an operation the client gave up on can
	// still start it there), so rollback ends the session too.
	failed bool
}

// fail notes a failed operation and classifies its error (design 8.5).
func (t *pushTx) fail(err error) error {
	t.failed = true
	return classify(err)
}

func (c *Connector) startPush(ctx context.Context) (*pushTx, error) {
	if c.conn == nil {
		return nil, errors.New("the MongoDB catalog has no connection")
	}
	limit := c.conn.cfg.Push.Transaction()
	if limit <= 0 {
		limit = config.DefaultPushTransactionSeconds * time.Second
	}
	sess, err := c.conn.client.StartSession()
	if err != nil {
		return nil, classify(err)
	}
	if err := sess.StartTransaction(txnOptions()); err != nil {
		sess.EndSession(context.Background())
		return nil, classify(err)
	}
	return &pushTx{c: c, sh: c.shapes(), sess: sess, db: c.conn.client.Database(c.db), deadline: time.Now().Add(limit),
		base: context.WithoutCancel(ctx), locked: map[int32]bool{}, present: map[string]bool{}}, nil
}

// op is ctx in the transaction, under the push's deadline.
func (t *pushTx) op(ctx context.Context) (context.Context, context.CancelFunc) {
	octx, cancel := context.WithDeadline(ctx, t.deadline)
	return mongo.NewSessionContext(octx, t.sess), cancel
}

// lock writes the buckets of keys of table that this transaction has not
// written yet, in ascending order, in one round trip.
func (t *pushTx) lock(ctx context.Context, table string, keys []string) error {
	var buckets []int32
	for _, k := range keys {
		if b := bucketOf(table, k); !t.locked[b] {
			t.locked[b] = true
			buckets = append(buckets, b)
		}
	}
	if len(buckets) == 0 {
		return nil
	}
	slices.Sort(buckets)
	models := make([]mongo.WriteModel, len(buckets))
	for i, b := range buckets {
		models[i] = mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "_id", Value: b}}).SetUpdate(bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(1)}}}})
	}
	res, err := t.db.Collection(changes.LocksCollection).BulkWrite(ctx, models, options.BulkWrite().SetOrdered(true))
	if err != nil {
		return t.fail(err)
	}
	if res.MatchedCount != int64(len(buckets)) {
		return errNotSetUp
	}
	return nil
}

// read reads the documents of keys of table in the transaction; share or
// a collection some scopeFk points at writes their buckets too.
func (t *pushTx) read(ctx context.Context, table string, keys []string, share bool) (map[string]connector.Row, error) {
	if err := t.sh.idErr[table]; err != nil {
		return nil, err
	}
	octx, cancel := t.op(ctx)
	defer cancel()
	sorted := append([]string(nil), keys...)
	sort.Strings(sorted)
	if share || t.sh.parents[table] {
		if err := t.lock(octx, table, sorted); err != nil {
			return nil, err
		}
	}
	out := make(map[string]connector.Row, len(keys))
	ids, _ := t.sh.typedIDs(table, sorted)
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := t.sh.find(octx, t.db.Collection(table), table, ids)
	if err != nil {
		return nil, t.fail(err)
	}
	for _, r := range rows {
		out[r.Key] = r
	}
	if len(rows) < len(ids) {
		// A document not found is gone only if its collection exists: a
		// find in a missing collection finds nothing.
		if err := t.mustExist(ctx, table); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// entries reads the entries of keys in the transaction: per key the live
// entry, else the newest deleted one.
func (t *pushTx) entries(ctx context.Context, table string, keys []string) (map[string]changes.Entry, error) {
	out := make(map[string]changes.Entry, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	octx, cancel := t.op(ctx)
	defer cancel()
	filter := bson.D{{Key: "source_table", Value: table}, {Key: "doc_id", Value: bson.D{{Key: "$in", Value: keys}}}}
	list, err := findEntries(octx, t.db.Collection(changes.Table), filter, options.Find().SetSort(entryAnySort))
	if err != nil {
		return nil, t.fail(err)
	}
	for _, e := range list {
		if _, seen := out[e.DocID]; !seen {
			out[e.DocID] = e
		}
	}
	return out, nil
}

// errSkipped is a write that matched no document.
var errSkipped = errors.New("the write matched no document")

// write performs one insert or update and returns the document as stored.
// A refusal of the database is classified; a key that cannot be the
// collection's _id is a ConstraintError the database never saw.
func (t *pushTx) write(ctx context.Context, w connector.Write) (connector.Row, error) {
	if err := t.sh.idErr[w.Table]; err != nil {
		return connector.Row{}, err
	}
	id, err := bsonval.ParseKey(t.sh.ids[w.Table], w.Key)
	if err != nil {
		return connector.Row{}, errBadKey{&connector.ConstraintError{Constraint: "_id", Detail: err.Error(), LogDetail: err.Error()}}
	}
	names := make([]string, 0, len(w.Values))
	for k := range w.Values {
		if k != "_id" {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	for _, k := range names {
		if err := fieldName(k); err != nil {
			return connector.Row{}, errBadKey{err}
		}
	}
	octx, cancel := t.op(ctx)
	defer cancel()
	coll := t.db.Collection(w.Table)
	fields := make(bson.D, 0, len(names)+1)
	for _, k := range names {
		fields = append(fields, bson.E{Key: k, Value: w.Values[k]})
	}
	var doc bson.Raw
	if w.Insert {
		if err := t.mustExist(ctx, w.Table); err != nil {
			return connector.Row{}, err
		}
		if _, err := coll.InsertOne(octx, append(bson.D{{Key: "_id", Value: id}}, fields...)); err != nil {
			return connector.Row{}, t.fail(err)
		}
		doc, err = coll.FindOne(octx, bson.D{{Key: "_id", Value: id}}).Raw()
	} else {
		doc, err = coll.FindOneAndUpdate(octx, bson.D{{Key: "_id", Value: id}}, bson.D{{Key: "$set", Value: fields}},
			options.FindOneAndUpdate().SetReturnDocument(options.After)).Raw()
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		if err := t.mustExist(ctx, w.Table); err != nil {
			return connector.Row{}, err
		}
		return connector.Row{}, errSkipped
	}
	if err != nil {
		return connector.Row{}, t.fail(err)
	}
	return t.sh.row(w.Table, doc)
}

// mustExist makes sure table exists before the push's first insert into
// it, and before it takes a document it did not find for absent: an
// insert creates a missing collection, and a synced collection dropped
// meanwhile would come back without its validator and indexes; a find or
// update in a collection renamed away matches nothing, and answering gone
// would make the device drop a row that is back once the collection is,
// with no entry moving to deliver it again. The push then fails as a
// whole (unavailable), naming the collection, and the device sends it
// again once the collection is there. The check runs outside the
// transaction, which cannot list collections; a drop or rename in the
// moment between the check and the write is not caught.
func (t *pushTx) mustExist(ctx context.Context, table string) error {
	if t.present[table] {
		return nil
	}
	octx, cancel := context.WithDeadline(ctx, t.deadline)
	defer cancel()
	names, err := t.db.ListCollectionNames(octx, bson.D{{Key: "name", Value: table}}, options.ListCollections().SetAuthorizedCollections(true))
	if err != nil {
		return t.fail(err)
	}
	if len(names) == 0 {
		t.failed = true
		return &dbError{"", fmt.Errorf("collection %s does not exist (dropped or renamed?); a push neither creates it (it would lack its validator and indexes) nor reports its documents gone. Rename it back or create it again as it was, then devices resend", table)}
	}
	t.present[table] = true
	return nil
}

// fieldName refuses a pushed field name MongoDB would not take as one
// top-level field: a dot makes it a path into another field (a.b sets
// inside a, which may be excluded from sync), a leading dollar sign an
// operator, and an empty name is no field. It is a ConstraintError the
// database never saw.
func fieldName(name string) error {
	var why string
	switch {
	case name == "":
		why = "a field name must not be empty"
	case strings.HasPrefix(name, "$"):
		why = "a field name must not start with $"
	case strings.Contains(name, "."):
		why = "a field name must not contain a dot"
	default:
		return nil
	}
	return &connector.ConstraintError{Constraint: "field name", Detail: why, LogDetail: fmt.Sprintf("%s: %q", why, name)}
}

// errBadKey is a refusal decided before the database was asked: the
// transaction still stands.
type errBadKey struct{ err error }

func (e errBadKey) Error() string { return e.err.Error() }
func (e errBadKey) Unwrap() error { return e.err }

// refusal reports an error that refuses the change itself.
func refusal(err error) bool {
	var ce *connector.ConstraintError
	var pe *connector.PermissionError
	return errors.As(err, &ce) || errors.As(err, &pe)
}

func (t *pushTx) commit(ctx context.Context) error {
	if t.done {
		return errors.New("the push transaction has ended")
	}
	t.done = true
	defer t.sess.EndSession(context.WithoutCancel(ctx))
	cctx, cancel := context.WithDeadline(ctx, t.deadline)
	defer cancel()
	if err := commitTxn(cctx, t.sess); err != nil {
		return classify(err)
	}
	return nil
}

// rollback aborts the transaction. After a failed operation the session is
// killed as well: the driver ignores a failed abort, and an operation the
// client gave up on (its deadline passed while the server still ran it)
// can start the transaction on the server after the abort. Left open, it
// would hold its documents and lock buckets until
// transactionLifetimeLimitSeconds and turn every push touching them away
// as contended meanwhile. Ending one's own session needs no privilege.
func (t *pushTx) rollback() error {
	if t.done {
		return nil
	}
	t.done = true
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := t.sess.AbortTransaction(ctx); err != nil || t.failed {
		kill := bson.D{{Key: "killSessions", Value: bson.A{t.sess.ID()}}}
		t.c.conn.client.Database("admin").RunCommand(ctx, kill)
	}
	t.sess.EndSession(ctx)
	return nil
}

// BeginBatch implements connector.BatchWriter.
func (c *Connector) BeginBatch(ctx context.Context) (connector.Batch, error) {
	t, err := c.startPush(ctx)
	if err != nil {
		return nil, err
	}
	return &pushBatch{t}, nil
}

type pushBatch struct{ t *pushTx }

// Lock implements connector.Batch: the documents read in the transaction,
// with their buckets written when some scopeFk points at the collection.
func (b *pushBatch) Lock(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	return b.t.read(ctx, table, keys, false)
}

// Share implements connector.Batch: the documents read in the transaction
// with their buckets written (design 8.3).
func (b *pushBatch) Share(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	return b.t.read(ctx, table, keys, true)
}

// Entries implements connector.Batch.
func (b *pushBatch) Entries(ctx context.Context, table string, keys []string) (map[string]changes.Entry, error) {
	return b.t.entries(ctx, table, keys)
}

// Apply implements connector.Batch: the writes in order. The first one the
// database refuses aborted the transaction: Apply stops there with
// connector.WriteAbortedError.
func (b *pushBatch) Apply(ctx context.Context, writes []connector.Write) ([]connector.WriteResult, error) {
	out := make([]connector.WriteResult, len(writes))
	for i, w := range writes {
		row, err := b.t.write(ctx, w)
		var bad errBadKey
		switch {
		case err == nil:
			out[i].Row = row
		case errors.Is(err, errSkipped):
			out[i].Err = connector.SkippedError
		case errors.As(err, &bad):
			out[i].Err = bad.err
		case refusal(err):
			return nil, &connector.WriteAbortedError{Index: i, Err: err}
		default:
			return nil, err
		}
	}
	return out, nil
}

// Commit implements connector.Batch, retrying an unknown commit result
// (design 3.2); still unknown, it is the unavailable answer, safe to send
// again.
func (b *pushBatch) Commit(ctx context.Context) error { return b.t.commit(ctx) }

// Rollback implements connector.Batch.
func (b *pushBatch) Rollback(context.Context) error { return b.t.rollback() }

// Begin implements connector.Writer: a transaction for one change.
func (c *Connector) Begin(ctx context.Context) (connector.Tx, error) {
	t, err := c.startPush(ctx)
	if err != nil {
		return nil, err
	}
	return &pushOne{t}, nil
}

type pushOne struct{ t *pushTx }

func (p *pushOne) one(ctx context.Context, table, key string, share bool) (connector.Row, bool, error) {
	rows, err := p.t.read(ctx, table, []string{key}, share)
	if err != nil {
		return connector.Row{}, false, err
	}
	r, ok := rows[key]
	return r, ok, nil
}

// Get implements connector.Tx.
func (p *pushOne) Get(ctx context.Context, table, key string) (connector.Row, bool, error) {
	return p.one(ctx, table, key, false)
}

// Share implements connector.Tx, writing the document's bucket.
func (p *pushOne) Share(ctx context.Context, table, key string) (connector.Row, bool, error) {
	return p.one(ctx, table, key, true)
}

// EntryAny implements connector.Tx.
func (p *pushOne) EntryAny(ctx context.Context, table, key string) (changes.Entry, bool, error) {
	got, err := p.t.entries(ctx, table, []string{key})
	if err != nil {
		return changes.Entry{}, false, err
	}
	e, ok := got[key]
	return e, ok, nil
}

func (p *pushOne) apply(ctx context.Context, w connector.Write) (connector.Row, error) {
	row, err := p.t.write(ctx, w)
	var bad errBadKey
	switch {
	case errors.Is(err, errSkipped):
		return connector.Row{}, connector.SkippedError
	case errors.As(err, &bad):
		return connector.Row{}, bad.err
	}
	return row, err
}

// Insert implements connector.Tx. values carries the key as _id.
func (p *pushOne) Insert(ctx context.Context, table string, values map[string]any) (connector.Row, error) {
	key, _ := values["_id"].(string)
	return p.apply(ctx, connector.Write{Table: table, Key: key, Insert: true, Values: values})
}

// Update implements connector.Tx.
func (p *pushOne) Update(ctx context.Context, table, key string, set map[string]any) (connector.Row, error) {
	return p.apply(ctx, connector.Write{Table: table, Key: key, Values: set})
}

// Commit implements connector.Tx.
func (p *pushOne) Commit() error { return p.t.commit(p.t.base) }

// Rollback implements connector.Tx.
func (p *pushOne) Rollback() error { return p.t.rollback() }
