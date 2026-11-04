package mongodb

// Entries of since_changes: the reads a plan and a pull make, the writes
// of the applier, page selection (changes.PageSource), the first-sync
// count (changes.EntryCounter) and the stream the local journal copies
// (local.Origin). Each query names the index of design 2.3 it is meant to
// use; store_plans_test.go asserts the plans.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
)

var (
	_ changes.PageSource   = (*Store)(nil)
	_ changes.PageSource   = (*readTx)(nil)
	_ changes.EntryCounter = (*readTx)(nil)
)

// argumentError is a call the store refuses before asking the database; it
// leaves a transaction open.
type argumentError struct{ msg string }

func (e argumentError) Error() string { return e.msg }

func refuse(format string, args ...any) error { return argumentError{fmt.Sprintf(format, args...)} }

// entryDoc is an entry as stored. version, changed_at and parent are absent
// rather than null when unset (design 2.2).
type entryDoc struct {
	SourceTable string     `bson:"source_table"`
	DocID       string     `bson:"doc_id"`
	Scope       string     `bson:"scope"`
	Version     *string    `bson:"version,omitempty"`
	Edits       int64      `bson:"edits"`
	Position    int64      `bson:"position"`
	Txn         int64      `bson:"txn"`
	ChangedAt   *time.Time `bson:"changed_at,omitempty"`
	Parent      *string    `bson:"parent,omitempty"`
	Deleted     bool       `bson:"deleted"`
}

func (d entryDoc) entry() changes.Entry {
	e := changes.Entry{SourceTable: d.SourceTable, DocID: d.DocID, Scope: d.Scope, Version: d.Version, Edits: d.Edits,
		Position: d.Position, Txn: d.Txn, Parent: d.Parent, Deleted: d.Deleted}
	if d.ChangedAt != nil {
		e.ChangedAt = d.ChangedAt.UTC()
	}
	return e
}

func docOf(e changes.Entry) entryDoc {
	d := entryDoc{SourceTable: e.SourceTable, DocID: e.DocID, Scope: e.Scope, Version: e.Version, Edits: e.Edits,
		Position: e.Position, Txn: e.Txn, Parent: e.Parent, Deleted: e.Deleted}
	if !e.ChangedAt.IsZero() {
		at := e.ChangedAt.UTC()
		d.ChangedAt = &at
	}
	return d
}

// findEntries runs a find and decodes entries.
func findEntries(ctx context.Context, coll *mongo.Collection, filter any, opts ...options.Lister[options.FindOptions]) ([]changes.Entry, error) {
	cur, err := coll.Find(ctx, filter, opts...)
	if err != nil {
		return nil, storeErr(err)
	}
	var docs []entryDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, storeErr(err)
	}
	out := make([]changes.Entry, len(docs))
	for i, d := range docs {
		out[i] = d.entry()
	}
	return out, nil
}

// lookupFilter is the live entries of docIDs: since_changes_live_idx.
func lookupFilter(table string, docIDs []string) bson.D {
	return bson.D{{Key: "source_table", Value: table}, {Key: "doc_id", Value: bson.D{{Key: "$in", Value: docIDs}}}, {Key: "deleted", Value: false}}
}

func lookupEntries(ctx context.Context, coll *mongo.Collection, table string, docIDs []string) (map[string]changes.Entry, error) {
	if table == changes.Bookkeeping {
		return nil, refuse("changes: Lookup reads entries, not bookkeeping documents")
	}
	out := make(map[string]changes.Entry, len(docIDs))
	if len(docIDs) == 0 {
		return out, nil
	}
	list, err := findEntries(ctx, coll, lookupFilter(table, docIDs))
	if err != nil {
		return nil, err
	}
	for _, e := range list {
		out[e.DocID] = e
	}
	return out, nil
}

// entryAnyFilter is every entry of one document: since_changes_pk.
func entryAnyFilter(table, docID string) bson.D {
	return bson.D{{Key: "source_table", Value: table}, {Key: "doc_id", Value: docID}}
}

// entryAnySort puts the live entry first, then the newest deleted one.
var entryAnySort = bson.D{{Key: "deleted", Value: 1}, {Key: "position", Value: -1}}

func entryAny(ctx context.Context, coll *mongo.Collection, table, docID string) (changes.Entry, bool, error) {
	if table == changes.Bookkeeping {
		return changes.Entry{}, false, refuse("changes: EntryAny reads entries, not bookkeeping documents")
	}
	list, err := findEntries(ctx, coll, entryAnyFilter(table, docID), options.Find().SetSort(entryAnySort).SetLimit(1))
	if err != nil || len(list) == 0 {
		return changes.Entry{}, false, err
	}
	return list[0], true, nil
}

// childrenFilter is every entry of the children of parentKeys:
// since_changes_parent_idx.
func childrenFilter(childTable string, parentKeys []string) bson.D {
	return bson.D{{Key: "source_table", Value: childTable}, {Key: "parent", Value: bson.D{{Key: "$in", Value: parentKeys}}}}
}

// childEntries returns, per child document of parentKeys, its live entry,
// else its newest deleted entry when that lies above applied_through and
// the document has no live entry at all (under any parent): what the
// Postgres store's one query returns. The entries come from the parent
// index; the documents left with a deleted entry are checked for a live
// one on the live index.
func childEntries(ctx context.Context, coll *mongo.Collection, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if childTable == changes.Bookkeeping {
		return nil, refuse("changes: Children reads entries, not bookkeeping documents")
	}
	if len(parentKeys) == 0 {
		return nil, nil
	}
	applied, err := counter(ctx, coll, changes.DocAppliedThrough)
	if errors.Is(err, changes.ErrNotSetUp) {
		applied = 1<<63 - 1 // as on Postgres: no deleted entry qualifies
	} else if err != nil {
		return nil, err
	}
	all, err := findEntries(ctx, coll, childrenFilter(childTable, parentKeys))
	if err != nil {
		return nil, err
	}
	slices.SortFunc(all, func(a, b changes.Entry) int {
		if c := strings.Compare(a.DocID, b.DocID); c != 0 {
			return c
		}
		if a.Deleted != b.Deleted {
			if !a.Deleted {
				return -1
			}
			return 1
		}
		return compareInt(b.Position, a.Position)
	})
	var out []changes.Entry
	var stranded []string
	for _, e := range all {
		if !e.Deleted || e.Position > applied {
			if len(out) > 0 && out[len(out)-1].DocID == e.DocID {
				continue
			}
			out = append(out, e)
			if e.Deleted {
				stranded = append(stranded, e.DocID)
			}
		}
	}
	if len(stranded) == 0 {
		return out, nil
	}
	live, err := lookupEntries(ctx, coll, childTable, stranded)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(out, func(e changes.Entry) bool {
		_, ok := live[e.DocID]
		return e.Deleted && ok
	}), nil
}

func compareInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// liveKeysFilter pages a table's live entries by doc id:
// since_changes_live_idx, covered.
func liveKeysFilter(table string, after *string) bson.D {
	f := bson.D{{Key: "source_table", Value: table}, {Key: "deleted", Value: false}}
	if after != nil {
		f = append(f, bson.E{Key: "doc_id", Value: bson.D{{Key: "$gt", Value: *after}}})
	}
	return f
}

func liveKeys(ctx context.Context, coll *mongo.Collection, table string, after *string, limit int) ([]string, error) {
	if table == changes.Bookkeeping {
		return nil, refuse("changes: LiveKeys reads entries, not bookkeeping documents")
	}
	if limit < 1 {
		return nil, refuse("changes: LiveKeys limit %d", limit)
	}
	cur, err := coll.Find(ctx, liveKeysFilter(table, after), options.Find().
		SetSort(bson.D{{Key: "doc_id", Value: 1}}).SetLimit(int64(limit)).
		SetProjection(bson.D{{Key: "_id", Value: 0}, {Key: "doc_id", Value: 1}}))
	if err != nil {
		return nil, storeErr(err)
	}
	var docs []struct {
		DocID string `bson:"doc_id"`
	}
	if err := cur.All(ctx, &docs); err != nil {
		return nil, storeErr(err)
	}
	out := make([]string, len(docs))
	for i, d := range docs {
		out[i] = d.DocID
	}
	return out, nil
}

// liveTables counts the live entries of the tables outside except, never
// the bookkeeping documents.
func liveTables(ctx context.Context, coll *mongo.Collection, except []string) ([]changes.LiveTable, error) {
	skip := append(slices.Clone(except), changes.Bookkeeping)
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "deleted", Value: false}, {Key: "source_table", Value: bson.D{{Key: "$nin", Value: skip}}}}}},
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$source_table"}, {Key: "live", Value: bson.D{{Key: "$sum", Value: 1}}},
			{Key: "parented", Value: bson.D{{Key: "$sum", Value: bson.D{{Key: "$cond", Value: bson.A{
				bson.D{{Key: "$eq", Value: bson.A{bson.D{{Key: "$type", Value: "$parent"}}, "missing"}}}, 0, 1}}}}}}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
	})
	if err != nil {
		return nil, storeErr(err)
	}
	var rows []struct {
		Table    string `bson:"_id"`
		Live     int64  `bson:"live"`
		Parented int64  `bson:"parented"`
	}
	if err := cur.All(ctx, &rows); err != nil {
		return nil, storeErr(err)
	}
	out := make([]changes.LiveTable, len(rows))
	for i, r := range rows {
		out[i] = changes.LiveTable{Table: r.Table, Live: r.Live, Parented: r.Parented}
	}
	return out, nil
}

// ScopedChildren implements changes.WriteTx.
func (w *writeTx) ScopedChildren(ctx context.Context, childTable string, limit int) ([]changes.Entry, error) {
	if limit < 1 {
		return nil, fmt.Errorf("changes: ScopedChildren limit %d", limit)
	}
	if childTable == changes.Bookkeeping {
		return nil, errors.New("changes: ScopedChildren reads entries, not bookkeeping documents")
	}
	if w.done {
		return nil, errTxDone
	}
	filter := bson.D{{Key: "source_table", Value: childTable}, {Key: "deleted", Value: false},
		{Key: "parent", Value: bson.D{{Key: "$exists", Value: true}}}, {Key: "scope", Value: bson.D{{Key: "$ne", Value: ""}}}}
	out, err := findEntries(w.ctx(ctx), w.s.wc(), filter, options.Find().SetSort(bson.D{{Key: "doc_id", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// pkFilter is one entry's since_changes_pk key.
func pkFilter(table, docID, scope string) bson.D {
	return bson.D{{Key: "source_table", Value: table}, {Key: "doc_id", Value: docID}, {Key: "scope", Value: scope}}
}

// Upsert implements changes.WriteTx: one ordered bulk write of
// replacements by key, in slice order.
func (w *writeTx) Upsert(ctx context.Context, entries []changes.Entry) error {
	if w.done {
		return errTxDone
	}
	if len(entries) == 0 {
		return nil
	}
	models := make([]mongo.WriteModel, len(entries))
	for i, e := range entries {
		if e.SourceTable == changes.Bookkeeping || e.SourceTable == "" {
			return fmt.Errorf("changes: Upsert of an entry with source_table %q", e.SourceTable)
		}
		models[i] = mongo.NewReplaceOneModel().SetFilter(pkFilter(e.SourceTable, e.DocID, e.Scope)).SetReplacement(docOf(e)).SetUpsert(true)
	}
	if _, err := w.s.wc().BulkWrite(w.ctx(ctx), models, options.BulkWrite().SetOrdered(true)); err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// MarkDeleted implements changes.WriteTx.
func (w *writeTx) MarkDeleted(ctx context.Context, table, docID, scope string, position, txn int64, at time.Time) error {
	if w.done {
		return errTxDone
	}
	if table == changes.Bookkeeping {
		return errors.New("changes: MarkDeleted of a bookkeeping document")
	}
	filter := append(pkFilter(table, docID, scope), bson.E{Key: "deleted", Value: false})
	if _, err := w.s.wc().UpdateOne(w.ctx(ctx), filter, deleteUpdate(position, txn, at)); err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

func deleteUpdate(position, txn int64, at time.Time) bson.D {
	return bson.D{
		{Key: "$set", Value: bson.D{{Key: "deleted", Value: true}, {Key: "position", Value: position}, {Key: "txn", Value: txn}, {Key: "changed_at", Value: at.UTC()}}},
		{Key: "$inc", Value: bson.D{{Key: "edits", Value: int64(1)}}},
	}
}

// MarkTableDeleted implements changes.WriteTx. The entries are picked on
// the live index first, so the reservation is exactly as large as the
// entries marked and the counter keeps no gap.
func (w *writeTx) MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (n int, first, last int64, err error) {
	if w.done {
		return 0, 0, 0, errTxDone
	}
	if limit < 1 {
		return 0, 0, 0, fmt.Errorf("changes: MarkTableDeleted limit %d", limit)
	}
	if table == changes.Bookkeeping {
		return 0, 0, 0, errors.New("changes: MarkTableDeleted of the bookkeeping documents")
	}
	cur, err := w.s.wc().Find(w.ctx(ctx), bson.D{{Key: "source_table", Value: table}, {Key: "deleted", Value: false}}, options.Find().
		SetSort(bson.D{{Key: "doc_id", Value: 1}}).SetLimit(int64(limit)).SetProjection(bson.D{{Key: "doc_id", Value: 1}, {Key: "scope", Value: 1}}))
	if err != nil {
		return 0, 0, 0, w.fail(ctx, err)
	}
	var docs []struct {
		ID    bson.ObjectID `bson:"_id"`
		DocID string        `bson:"doc_id"`
		Scope string        `bson:"scope"`
	}
	if err := cur.All(w.ctx(ctx), &docs); err != nil {
		return 0, 0, 0, w.fail(ctx, err)
	}
	if len(docs) == 0 {
		return 0, 0, 0, nil
	}
	first, last, err = w.NextPositions(ctx, len(docs))
	if err != nil {
		return 0, 0, 0, err
	}
	if txn <= 0 {
		txn = first
	}
	models := make([]mongo.WriteModel, len(docs))
	for i, d := range docs {
		models[i] = mongo.NewUpdateOneModel().SetFilter(pkFilter(table, d.DocID, d.Scope)).SetUpdate(deleteUpdate(first+int64(i), txn, at))
	}
	if _, err := w.s.wc().BulkWrite(w.ctx(ctx), models, options.BulkWrite().SetOrdered(true)); err != nil {
		return 0, 0, 0, w.fail(ctx, err)
	}
	return len(docs), first, last, nil
}

// pageKeys drops ScopeNone (no device holds it, and it is the scope of the
// bookkeeping documents) and repeats, and sorts what is left.
func pageKeys(scopes []string) []string {
	keys := make([]string, 0, len(scopes))
	for _, k := range scopes {
		if k != changes.ScopeNone {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// pageFilter is "the entries of scope key after `after`, up to upTo", on
// since_changes_scope_position_idx (design 6.2). The key's comparison with
// after.Scope is made here; the doc_id tiebreak applies only to the
// cursor's own key. doc_id compares byte by byte (the simple collation),
// as changes.ComparePositions does.
func pageFilter(key string, after changes.Position, upTo int64) bson.D {
	f := bson.D{{Key: "scope", Value: key}}
	switch c := strings.Compare(key, after.Scope); {
	case c > 0:
		return append(f, bson.E{Key: "position", Value: bson.D{{Key: "$gte", Value: after.Pos}, {Key: "$lte", Value: upTo}}})
	case c < 0:
		return append(f, bson.E{Key: "position", Value: bson.D{{Key: "$gt", Value: after.Pos}, {Key: "$lte", Value: upTo}}})
	}
	return append(f,
		bson.E{Key: "position", Value: bson.D{{Key: "$gte", Value: after.Pos}, {Key: "$lte", Value: upTo}}},
		bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "position", Value: bson.D{{Key: "$gt", Value: after.Pos}}}},
			bson.D{{Key: "doc_id", Value: bson.D{{Key: "$gt", Value: after.DocID}}}},
		}})
}

// pageSort is the order of one key's entries, from the scope index.
var pageSort = bson.D{{Key: "position", Value: 1}, {Key: "doc_id", Value: 1}}

// pageEntries reads each key's next entries in position order, at most
// limit each, and merges them by (position, scope, doc_id), cut to limit.
func pageEntries(ctx context.Context, coll *mongo.Collection, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	keys := pageKeys(scopes)
	if len(keys) == 0 || limit < 1 || upTo <= after.Pos && after.Scope == changes.ScopeAfterAll {
		return nil, nil
	}
	var out []changes.Entry
	for _, k := range keys {
		f := pageFilter(k, after, upTo)
		if skipDeleted {
			f = append(f, bson.E{Key: "deleted", Value: false})
		}
		list, err := findEntries(ctx, coll, f, options.Find().SetSort(pageSort).SetLimit(int64(limit)))
		if err != nil {
			return nil, err
		}
		out = append(out, list...)
	}
	slices.SortFunc(out, func(a, b changes.Entry) int {
		return changes.ComparePositions(changes.Position{Pos: a.Position, Scope: a.Scope, DocID: a.DocID},
			changes.Position{Pos: b.Position, Scope: b.Scope, DocID: b.DocID})
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// hasChanges asks, per scope key, for one entry after `after` up to upTo.
func hasChanges(ctx context.Context, coll *mongo.Collection, scopes []string, after changes.Position, upTo int64) (bool, error) {
	keys := pageKeys(scopes)
	if len(keys) == 0 || upTo < after.Pos {
		return false, nil
	}
	for _, k := range keys {
		err := coll.FindOne(ctx, pageFilter(k, after, upTo), options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return false, storeErr(err)
		}
	}
	return false, nil
}

// Page implements changes.PageSource.
func (s *Store) Page(ctx context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	return pageEntries(ctx, s.rc(), scopes, after, upTo, limit, skipDeleted)
}

// HasChanges implements changes.PageSource.
func (s *Store) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	return hasChanges(ctx, s.rc(), scopes, after, upTo)
}

// Page implements changes.PageSource in the snapshot.
func (r *readTx) Page(ctx context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	var out []changes.Entry
	err := r.read(ctx, func(ctx context.Context) (err error) {
		out, err = pageEntries(ctx, r.s.rc(), scopes, after, upTo, limit, skipDeleted)
		return err
	})
	return out, err
}

// HasChanges implements changes.PageSource in the snapshot.
func (r *readTx) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	if r.done {
		return false, errTxDone
	}
	var ok bool
	err := r.read(ctx, func(ctx context.Context) (err error) {
		ok, err = hasChanges(ctx, r.s.rc(), scopes, after, upTo)
		return err
	})
	return ok, err
}

// countFilter is the live entries of keys up to upTo, read from the keys
// of since_changes_scope_position_idx alone (design 9.4).
func countFilter(keys []string, upTo int64) bson.D {
	return bson.D{{Key: "scope", Value: bson.D{{Key: "$in", Value: keys}}}, {Key: "position", Value: bson.D{{Key: "$lte", Value: upTo}}}, {Key: "deleted", Value: false}}
}

// CountLive implements changes.EntryCounter in the snapshot, with the
// timeout sent as maxTimeMS. No transaction is involved, so a failure
// leaves the session usable.
func (r *readTx) CountLive(ctx context.Context, scopes []string, upTo int64, limit int, timeout time.Duration) (int64, error) {
	if r.done {
		return 0, errTxDone
	}
	keys := pageKeys(scopes)
	if len(keys) == 0 || limit < 0 {
		return 0, nil
	}
	cctx, cancel := context.WithTimeout(ctx, max(timeout, time.Millisecond))
	defer cancel()
	var n int64
	err := r.read(cctx, func(ctx context.Context) (err error) {
		n, err = r.s.rc().CountDocuments(ctx, countFilter(keys, upTo), options.Count().SetLimit(int64(limit)+1))
		return err
	})
	if err != nil {
		return 0, storeErr(err)
	}
	return n, nil
}

// entriesAfterFilter is the stream of every scope's entries in (after,
// upTo]: since_changes_position_idx, which also gives the order.
func entriesAfterFilter(after, upTo int64) bson.D {
	return bson.D{{Key: "position", Value: bson.D{{Key: "$gt", Value: after}, {Key: "$lte", Value: upTo}}},
		{Key: "source_table", Value: bson.D{{Key: "$ne", Value: changes.Bookkeeping}}}}
}

var entriesAfterSort = bson.D{{Key: "position", Value: 1}, {Key: "scope", Value: 1}, {Key: "doc_id", Value: 1}}

// EntriesAfter implements local.Origin: at most limit entries with a
// position in (after, upTo], ordered by position, scope and doc_id
// (bytes), of every scope and deleted ones too.
func (s *Store) EntriesAfter(ctx context.Context, after, upTo int64, limit int) ([]changes.Entry, error) {
	if limit < 1 || upTo <= after {
		return nil, nil
	}
	return findEntries(ctx, s.rc(), entriesAfterFilter(after, upTo), options.Find().SetSort(entriesAfterSort).SetLimit(int64(limit)))
}
