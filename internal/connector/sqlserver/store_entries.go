package sqlserver

// The entry side of since_changes: the reads of a plan (Lookup, EntryAny,
// Children, LiveKeys, LiveTables), the writes of the applier (Upsert,
// MarkDeleted, MarkTableDeleted, ScopedChildren), and the reads of pull
// (Page, HasChanges, CountLive) and of the local journal (EntriesAfter).
//
// Text columns are varbinary holding UTF-8 (design 2.2): Go strings go in
// as []byte parameters and come back with string(b), so nothing above the
// store sees bytes, and every comparison is byte by byte. Lists of keys go
// in as one JSON array of hex strings, turned back into varbinary by
// CONVERT(varbinary, value, 2) over OPENJSON: one parameter for any number
// of keys, and a varbinary comparison that seeks the index.

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
)

var (
	_ changes.PageSource   = (*Store)(nil)
	_ changes.PageSource   = (*readTx)(nil)
	_ changes.EntryCounter = (*readTx)(nil)
	_ changes.RangeReader  = (*readTx)(nil)
)

// rawColumns are the columns of an entry as stored.
const rawColumns = "source_table, doc_id, scope, version, edits, position, txn, changed_at, parent, deleted"

// entryColumns are the columns of an entry, in the order scanEntries reads.
const entryColumns = "source_table, doc_id, scope, version, ISNULL(edits, 0), ISNULL(position, 0), ISNULL(txn, 0), changed_at, parent, deleted"

// notBookkeeping is the condition every entry read adds.
var notBookkeeping = "source_table <> " + bookkeepingLit

// hexList is a JSON array of the hex of each string's UTF-8 bytes.
func hexList(ss []string) string {
	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = hex.EncodeToString([]byte(s))
	}
	b, _ := json.Marshal(out)
	return string(b)
}

// keyRows is the distinct varbinary values of a hexList parameter as a
// derived table k with one column d, to join since_changes to.
//
// Queries that find entries by a list of keys join k to since_changes with
// FORCESEEK and OPTION (LOOP JOIN, FORCE ORDER): for each key, one seek.
// Left to itself the optimizer cannot know how many keys the JSON holds or,
// for a table whose rows were all written a moment ago, how many entries
// source_table = @t has; it then sometimes walks every entry of the table
// once per key, and a plan made while since_changes was small is reused when
// it is large. On a first copy that turned one second per table into two
// minutes.
func keyRows(param string, size int) string {
	return fmt.Sprintf("(SELECT DISTINCT CONVERT(varbinary(%d), value, 2) AS d FROM OPENJSON(%s)) AS k", size, param)
}

// seekByKey is the hint that goes with keyRows, at the end of the statement.
const seekByKey = " OPTION (LOOP JOIN, FORCE ORDER)"

// inList is the varbinary values of a hexList parameter, as a subquery. It
// is for short lists compared with a column that is not a key of an entry.
func inList(param string, size int) string {
	return fmt.Sprintf("(SELECT CONVERT(varbinary(%d), value, 2) FROM OPENJSON(%s))", size, param)
}

// scanEntries reads rows selected with entryColumns.
func scanEntries(rows *sql.Rows) ([]changes.Entry, error) {
	defer rows.Close()
	var out []changes.Entry
	for rows.Next() {
		var (
			e                 changes.Entry
			table, doc, scope []byte
			version           sql.NullString
			parent            []byte
			at                sql.NullTime
		)
		if err := rows.Scan(&table, &doc, &scope, &version, &e.Edits, &e.Position, &e.Txn, &at, &parent, &e.Deleted); err != nil {
			return nil, err
		}
		e.SourceTable, e.DocID, e.Scope = string(table), string(doc), string(scope)
		if version.Valid {
			v := strings.TrimRight(version.String, " ")
			e.Version = &v
		}
		if parent != nil {
			p := string(parent)
			e.Parent = &p
		}
		if at.Valid {
			t := at.Time
			e.ChangedAt = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func queryEntries(ctx context.Context, q querier, query string, args ...any) ([]changes.Entry, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return scanEntries(rows)
}

func entriesOnly(method, table string) error {
	if table == changes.Bookkeeping {
		return fmt.Errorf("changes: %s reads entries, not bookkeeping rows", method)
	}
	return nil
}

// lookupEntries reads live entries by doc id, on the filtered unique index
// of live rows.
func lookupEntries(ctx context.Context, q querier, table string, docIDs []string) (map[string]changes.Entry, error) {
	out := make(map[string]changes.Entry, len(docIDs))
	if len(docIDs) == 0 {
		return out, nil
	}
	list, err := queryEntries(ctx, q, "SELECT "+entryColumns+" FROM "+keyRows("@ids", sqlval.MaxKeyBytes)+
		" JOIN "+qualifiedTable+" AS c WITH (FORCESEEK) ON c.source_table = @t AND c.doc_id = k.d"+
		" WHERE c.deleted = 0"+seekByKey,
		sql.Named("t", vb(table)), sql.Named("ids", hexList(docIDs)))
	if err != nil {
		return nil, err
	}
	for _, e := range list {
		out[e.DocID] = e
	}
	return out, nil
}

// entryAny reads one document's entry whatever its deleted flag: the live
// one, else the newest deleted one.
func entryAny(ctx context.Context, q querier, table, docID string) (changes.Entry, bool, error) {
	list, err := queryEntries(ctx, q, "SELECT TOP (1) "+entryColumns+" FROM "+qualifiedTable+
		" WHERE source_table = @t AND doc_id = @d ORDER BY deleted, position DESC",
		sql.Named("t", vb(table)), sql.Named("d", vb(docID)))
	if err != nil || len(list) == 0 {
		return changes.Entry{}, false, err
	}
	return list[0], true, nil
}

// childEntries reads the children of many parents in one query, on the
// (source_table, parent) index. Per document it returns the live row, else
// the newest deleted row when that lies above applied_through and the
// document has no live row at all (a move an interrupted attempt left half
// done).
func childEntries(ctx context.Context, q querier, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if len(parentKeys) == 0 {
		return nil, nil
	}
	cols := make([]string, 0, 10)
	for _, c := range strings.Split(rawColumns, ", ") {
		cols = append(cols, "c."+c)
	}
	return queryEntries(ctx, q, "WITH ch AS (\n"+
		"  SELECT "+strings.Join(cols, ", ")+", ROW_NUMBER() OVER (PARTITION BY c.doc_id ORDER BY c.deleted, c.position DESC) AS rn\n"+
		"    FROM "+keyRows("@keys", sqlval.MaxKeyBytes)+"\n"+
		"    JOIN "+qualifiedTable+" AS c WITH (FORCESEEK) ON c.source_table = @t AND c.parent = k.d\n"+
		"   WHERE c.parent IS NOT NULL\n"+
		"     AND (c.deleted = 0 OR (c.position > "+counterOf(changes.DocAppliedThrough)+"\n"+
		"          AND NOT EXISTS (SELECT 1 FROM "+qualifiedTable+" AS l WHERE l.source_table = c.source_table AND l.doc_id = c.doc_id AND l.deleted = 0))))\n"+
		"SELECT "+entryColumns+" FROM ch WHERE rn = 1 ORDER BY doc_id"+seekByKey,
		sql.Named("t", vb(childTable)), sql.Named("keys", hexList(parentKeys)))
}

func liveKeysAllowed(table string, limit int) error {
	if err := entriesOnly("LiveKeys", table); err != nil {
		return err
	}
	if limit < 1 {
		return fmt.Errorf("changes: LiveKeys limit %d", limit)
	}
	return nil
}

// liveKeys pages the live entries of a table by doc id, in byte order, on
// the filtered unique index of live rows.
func liveKeys(ctx context.Context, q querier, table string, after *string, limit int) ([]string, error) {
	query := "SELECT TOP (@n) doc_id FROM " + qualifiedTable + " WHERE source_table = @t AND deleted = 0"
	args := []any{sql.Named("t", vb(table)), sql.Named("n", int64(limit))}
	if after != nil {
		query += " AND doc_id > @after"
		args = append(args, sql.Named("after", vb(*after)))
	}
	rows, err := q.QueryContext(ctx, query+" ORDER BY doc_id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]string, 0, limit)
	for rows.Next() {
		var id []byte
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, string(id))
	}
	return out, rows.Err()
}

// liveTables counts the live entries of the tables outside except.
func liveTables(ctx context.Context, q querier, except []string) ([]changes.LiveTable, error) {
	rows, err := q.QueryContext(ctx, "SELECT source_table, COUNT_BIG(*), COUNT_BIG(parent) FROM "+qualifiedTable+
		" WHERE deleted = 0 AND "+notBookkeeping+" AND source_table NOT IN "+inList("@ex", sqlval.MaxTableBytes)+
		" GROUP BY source_table ORDER BY source_table", sql.Named("ex", hexList(except)))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []changes.LiveTable
	for rows.Next() {
		var (
			lt    changes.LiveTable
			table []byte
		)
		if err := rows.Scan(&table, &lt.Live, &lt.Parented); err != nil {
			return nil, err
		}
		lt.Table = string(table)
		out = append(out, lt)
	}
	return out, rows.Err()
}

// The plan reads on a read transaction.

// Lookup implements changes.Reader.
func (r *readTx) Lookup(ctx context.Context, table string, docIDs []string) (map[string]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	if err := entriesOnly("Lookup", table); err != nil {
		return nil, err
	}
	out, err := lookupEntries(ctx, r.tx, table, docIDs)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// EntryAny implements changes.Reader.
func (r *readTx) EntryAny(ctx context.Context, table, docID string) (changes.Entry, bool, error) {
	if r.done {
		return changes.Entry{}, false, errTxDone
	}
	if err := entriesOnly("EntryAny", table); err != nil {
		return changes.Entry{}, false, err
	}
	e, ok, err := entryAny(ctx, r.tx, table, docID)
	if err != nil {
		return changes.Entry{}, false, r.fail(err)
	}
	return e, ok, nil
}

// Children implements changes.Reader.
func (r *readTx) Children(ctx context.Context, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	if err := entriesOnly("Children", childTable); err != nil {
		return nil, err
	}
	out, err := childEntries(ctx, r.tx, childTable, parentKeys)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// LiveKeys implements changes.Reader.
func (r *readTx) LiveKeys(ctx context.Context, table string, after *string, limit int) ([]string, error) {
	if r.done {
		return nil, errTxDone
	}
	if err := liveKeysAllowed(table, limit); err != nil {
		return nil, err
	}
	out, err := liveKeys(ctx, r.tx, table, after, limit)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// LiveTables implements changes.Reader.
func (r *readTx) LiveTables(ctx context.Context, except []string) ([]changes.LiveTable, error) {
	if r.done {
		return nil, errTxDone
	}
	out, err := liveTables(ctx, r.tx, except)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// The same reads inside a write transaction: they see its own writes.

// queryEntries runs a select of entryColumns in the transaction.
func (w *writeTx) queryEntries(ctx context.Context, query string, args ...any) ([]changes.Entry, error) {
	if w.done {
		return nil, errTxDone
	}
	out, err := queryEntries(ctx, w.tx, query, args...)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// Lookup implements changes.Reader.
func (w *writeTx) Lookup(ctx context.Context, table string, docIDs []string) (map[string]changes.Entry, error) {
	if w.done {
		return nil, errTxDone
	}
	if err := entriesOnly("Lookup", table); err != nil {
		return nil, err
	}
	out, err := lookupEntries(ctx, w.tx, table, docIDs)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// EntryAny implements changes.Reader.
func (w *writeTx) EntryAny(ctx context.Context, table, docID string) (changes.Entry, bool, error) {
	if w.done {
		return changes.Entry{}, false, errTxDone
	}
	if err := entriesOnly("EntryAny", table); err != nil {
		return changes.Entry{}, false, err
	}
	e, ok, err := entryAny(ctx, w.tx, table, docID)
	if err != nil {
		return changes.Entry{}, false, w.fail(ctx, err)
	}
	return e, ok, nil
}

// Children implements changes.Reader.
func (w *writeTx) Children(ctx context.Context, childTable string, parentKeys []string) ([]changes.Entry, error) {
	if w.done {
		return nil, errTxDone
	}
	if err := entriesOnly("Children", childTable); err != nil {
		return nil, err
	}
	out, err := childEntries(ctx, w.tx, childTable, parentKeys)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// LiveKeys implements changes.Reader.
func (w *writeTx) LiveKeys(ctx context.Context, table string, after *string, limit int) ([]string, error) {
	if w.done {
		return nil, errTxDone
	}
	if err := liveKeysAllowed(table, limit); err != nil {
		return nil, err
	}
	out, err := liveKeys(ctx, w.tx, table, after, limit)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// LiveTables implements changes.Reader.
func (w *writeTx) LiveTables(ctx context.Context, except []string) ([]changes.LiveTable, error) {
	if w.done {
		return nil, errTxDone
	}
	out, err := liveTables(ctx, w.tx, except)
	if err != nil {
		return nil, w.fail(ctx, err)
	}
	return out, nil
}

// ScopedChildren implements changes.WriteTx.
func (w *writeTx) ScopedChildren(ctx context.Context, childTable string, limit int) ([]changes.Entry, error) {
	if limit < 1 {
		return nil, fmt.Errorf("changes: ScopedChildren limit %d", limit)
	}
	if err := entriesOnly("ScopedChildren", childTable); err != nil {
		return nil, err
	}
	return w.queryEntries(ctx, "SELECT TOP (@n) "+entryColumns+" FROM "+qualifiedTable+
		" WHERE source_table = @t AND parent IS NOT NULL AND scope <> 0x AND deleted = 0 ORDER BY doc_id",
		sql.Named("t", vb(childTable)), sql.Named("n", int64(limit)))
}

// entryRow is an entry as the JSON Upsert sends: text columns as the hex
// of their UTF-8 bytes, so a batch of any size is one parameter.
type entryRow struct {
	SourceTable string  `json:"s"`
	DocID       string  `json:"d"`
	Scope       string  `json:"sc"`
	Version     *string `json:"v"`
	Edits       int64   `json:"e"`
	Position    int64   `json:"p"`
	Txn         int64   `json:"t"`
	ChangedAt   *string `json:"ca"`
	Parent      *string `json:"pa"`
	Deleted     bool    `json:"del"`
	Ord         int     `json:"o"`
}

// entrySource is the rows of the @rows parameter as typed columns.
const entrySource = `SELECT CONVERT(varbinary(128), j.s, 2) AS s, CONVERT(varbinary(1000), j.d, 2) AS d, CONVERT(varbinary(500), j.sc, 2) AS sc,
         j.v, j.e, j.p, j.t, j.ca, CONVERT(varbinary(1000), j.pa, 2) AS pa, j.del, j.o
    FROM OPENJSON(@rows) WITH (s varchar(256) '$.s', d varchar(2000) '$.d', sc varchar(1000) '$.sc', v char(34) '$.v',
         e int '$.e', p bigint '$.p', t bigint '$.t', ca datetime2(6) '$.ca', pa varchar(2000) '$.pa', del bit '$.del', o int '$.o') AS j`

// checkEntry refuses an entry since_changes cannot hold (design section
// 1): the feed stops before the poll on such a key, so this is the last
// line.
func checkEntry(e changes.Entry) error {
	if e.SourceTable == changes.Bookkeeping || e.SourceTable == "" {
		return fmt.Errorf("changes: Upsert of an entry with source_table %q", e.SourceTable)
	}
	if err := sqlval.TableFits(e.SourceTable); err != nil {
		return fmt.Errorf("changes: %w", err)
	}
	if err := sqlval.KeyFits(e.DocID); err != nil {
		return fmt.Errorf("changes: %s: %w", e.SourceTable, err)
	}
	if e.Parent != nil {
		if err := sqlval.KeyFits(*e.Parent); err != nil {
			return fmt.Errorf("changes: %s parent: %w", e.SourceTable, err)
		}
	}
	if err := sqlval.ScopeFits(e.Scope); err != nil {
		return fmt.Errorf("changes: %s: %w", e.SourceTable, err)
	}
	return nil
}

// Upsert implements changes.WriteTx. Entries are sent in runs without a
// repeated primary key; each run is one UPDATE of the rows that exist,
// then one INSERT of the others in the caller's order. The UPDATE goes
// first, so the old-scope row of a move the caller marked deleted in the
// same run is no longer live when its new live row is inserted.
func (w *writeTx) Upsert(ctx context.Context, entries []changes.Entry) error {
	for len(entries) > 0 {
		n := distinctRun(entries)
		if err := w.upsertRun(ctx, entries[:n]); err != nil {
			return err
		}
		entries = entries[n:]
	}
	return nil
}

// distinctRun is the length of the longest prefix of entries with no
// primary key twice.
func distinctRun(entries []changes.Entry) int {
	type pk struct{ table, doc, scope string }
	seen := make(map[pk]bool, len(entries))
	for i, e := range entries {
		k := pk{e.SourceTable, e.DocID, e.Scope}
		if seen[k] {
			return i
		}
		seen[k] = true
	}
	return len(entries)
}

func (w *writeTx) upsertRun(ctx context.Context, entries []changes.Entry) error {
	if w.done {
		return errTxDone
	}
	rows := make([]entryRow, len(entries))
	for i, e := range entries {
		if err := checkEntry(e); err != nil {
			return err
		}
		r := entryRow{SourceTable: hex.EncodeToString([]byte(e.SourceTable)), DocID: hex.EncodeToString([]byte(e.DocID)),
			Scope: hex.EncodeToString([]byte(e.Scope)), Version: e.Version, Edits: e.Edits,
			Position: e.Position, Txn: e.Txn, Deleted: e.Deleted, Ord: i}
		if e.Parent != nil {
			p := hex.EncodeToString([]byte(*e.Parent))
			r.Parent = &p
		}
		if !e.ChangedAt.IsZero() {
			at := e.ChangedAt.UTC().Format("2006-01-02T15:04:05.999999")
			r.ChangedAt = &at
		}
		rows[i] = r
	}
	data, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	_, err = w.tx.ExecContext(ctx, "UPDATE c SET version = x.v, edits = x.e, position = x.p, txn = x.t, changed_at = x.ca, parent = x.pa, deleted = x.del\n"+
		"  FROM "+qualifiedTable+" AS c JOIN ("+entrySource+") AS x ON c.source_table = x.s AND c.doc_id = x.d AND c.scope = x.sc;\n"+
		"INSERT INTO "+qualifiedTable+" ("+rawColumns+")\n"+
		"  SELECT x.s, x.d, x.sc, x.v, x.e, x.p, x.t, x.ca, x.pa, x.del FROM ("+entrySource+") AS x\n"+
		"   WHERE NOT EXISTS (SELECT 1 FROM "+qualifiedTable+" AS c WHERE c.source_table = x.s AND c.doc_id = x.d AND c.scope = x.sc)\n"+
		"   ORDER BY x.o;", sql.Named("rows", string(data)))
	if err != nil {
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
		return errors.New("changes: MarkDeleted of a bookkeeping row")
	}
	_, err := w.tx.ExecContext(ctx, "UPDATE "+qualifiedTable+" SET deleted = 1, position = @p, txn = @x, changed_at = @at, edits = ISNULL(edits, 0) + 1"+
		" WHERE source_table = @t AND doc_id = @d AND scope = @s AND deleted = 0",
		sql.Named("t", vb(table)), sql.Named("d", vb(docID)), sql.Named("s", vb(scope)),
		sql.Named("p", position), sql.Named("x", txn), sql.Named("at", at.UTC()))
	if err != nil {
		return w.fail(ctx, err)
	}
	return nil
}

// MarkTableDeleted implements changes.WriteTx. The rows are picked and
// locked first, so the reservation is exactly as large as the rows marked
// and the counter keeps no gap.
func (w *writeTx) MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (n int, first, last int64, err error) {
	if w.done {
		return 0, 0, 0, errTxDone
	}
	if limit < 1 {
		return 0, 0, 0, fmt.Errorf("changes: MarkTableDeleted limit %d", limit)
	}
	if table == changes.Bookkeeping {
		return 0, 0, 0, errors.New("changes: MarkTableDeleted of the bookkeeping rows")
	}
	rows, err := w.tx.QueryContext(ctx, "SELECT TOP (@n) doc_id, scope FROM "+qualifiedTable+" WITH (UPDLOCK, ROWLOCK)"+
		" WHERE source_table = @t AND deleted = 0 ORDER BY doc_id", sql.Named("t", vb(table)), sql.Named("n", int64(limit)))
	if err != nil {
		return 0, 0, 0, w.fail(ctx, err)
	}
	type key struct {
		D string `json:"d"`
		S string `json:"s"`
		I int    `json:"i"`
	}
	var keys []key
	for rows.Next() {
		var d, s []byte
		if err := rows.Scan(&d, &s); err != nil {
			rows.Close()
			return 0, 0, 0, w.fail(ctx, err)
		}
		keys = append(keys, key{hex.EncodeToString(d), hex.EncodeToString(s), len(keys) + 1})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, 0, 0, w.fail(ctx, err)
	}
	if len(keys) == 0 {
		return 0, 0, 0, nil
	}
	first, last, err = w.NextPositions(ctx, len(keys))
	if err != nil {
		return 0, 0, 0, err
	}
	if txn <= 0 {
		txn = first
	}
	list, err := json.Marshal(keys)
	if err != nil {
		return 0, 0, 0, w.abort(err)
	}
	_, err = w.tx.ExecContext(ctx, "UPDATE c SET deleted = 1, position = @first + k.i - 1, txn = @x, changed_at = @at, edits = ISNULL(c.edits, 0) + 1\n"+
		"  FROM OPENJSON(@keys) WITH (d varchar(2000) '$.d', s varchar(1000) '$.s', i int '$.i') AS k\n"+
		"  JOIN "+qualifiedTable+" AS c WITH (FORCESEEK)\n"+
		"    ON c.source_table = @t AND c.doc_id = CONVERT(varbinary(1000), k.d, 2) AND c.scope = CONVERT(varbinary(500), k.s, 2)"+seekByKey,
		sql.Named("t", vb(table)), sql.Named("first", first), sql.Named("x", txn), sql.Named("at", at.UTC()), sql.Named("keys", string(list)))
	if err != nil {
		return 0, 0, 0, w.fail(ctx, err)
	}
	return len(keys), first, last, nil
}

// The read side of pull: Page and HasChanges (changes.PageSource), in a
// snapshot of their own for the Store and inside the pull's snapshot for a
// readTx.

// Page implements changes.PageSource.
func (s *Store) Page(ctx context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	var out []changes.Entry
	err := s.snap(ctx, func(q querier) error {
		var err error
		out, err = pageEntries(ctx, q, scopes, after, upTo, limit, skipDeleted)
		return err
	})
	return out, err
}

// HasChanges implements changes.PageSource.
func (s *Store) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	var ok bool
	err := s.snap(ctx, func(q querier) error {
		var err error
		ok, err = hasChanges(ctx, q, scopes, after, upTo)
		return err
	})
	return ok, err
}

// Page implements changes.PageSource in the read transaction's snapshot.
func (r *readTx) Page(ctx context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	out, err := pageEntries(ctx, r.tx, scopes, after, upTo, limit, skipDeleted)
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}

// HasChanges implements changes.PageSource in the read transaction's
// snapshot.
func (r *readTx) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	if r.done {
		return false, errTxDone
	}
	ok, err := hasChanges(ctx, r.tx, scopes, after, upTo)
	if err != nil {
		return false, r.fail(err)
	}
	return ok, nil
}

// pageKeys drops ScopeNone (no device holds it, and it is the scope of the
// bookkeeping rows) and repeats, and sorts what is left.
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

// afterCondition is the condition "after `after`" for the entries of one
// scope key. The scope key is the same for every row of the branch, so its
// comparison with after.Scope is made here, byte by byte as
// changes.ComparePositions does; what is left keeps position as the
// leading condition, which the (scope, position, doc_id) index answers.
func afterCondition(key string, after changes.Position) string {
	switch c := strings.Compare(key, after.Scope); {
	case c > 0:
		return "position >= @apos"
	case c < 0:
		return "position > @apos"
	}
	return "position >= @apos AND (position > @apos OR doc_id > @adoc)"
}

// pageEntries is one query: a branch per scope key, each reading its key's
// next entries in position order on the (scope, position, doc_id) index
// and stopping at limit, merged and cut to limit by (position, scope,
// doc_id) (design 6.2).
func pageEntries(ctx context.Context, q querier, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	keys := pageKeys(scopes)
	if len(keys) == 0 || limit < 1 || upTo <= after.Pos && after.Scope == changes.ScopeAfterAll {
		return nil, nil
	}
	args := []any{sql.Named("apos", after.Pos), sql.Named("upto", upTo), sql.Named("lim", int64(limit)), sql.Named("adoc", vb(after.DocID))}
	live := ""
	if skipDeleted {
		live = " AND deleted = 0"
	}
	branches := make([]string, len(keys))
	for i, k := range keys {
		name := fmt.Sprintf("k%d", i)
		args = append(args, sql.Named(name, vb(k)))
		branches[i] = fmt.Sprintf("SELECT * FROM (SELECT TOP (@lim) %s FROM %s WHERE scope = @%s AND %s AND position <= @upto%s ORDER BY position, doc_id) AS b%d",
			rawColumns, qualifiedTable, name, afterCondition(k, after), live, i)
	}
	query := "SELECT TOP (@lim) " + entryColumns + " FROM (" + strings.Join(branches, " UNION ALL ") + ") AS x ORDER BY position, scope, doc_id"
	return queryEntries(ctx, q, query, args...)
}

// hasChanges asks, per scope key, whether one entry lies after `after` and
// up to upTo: an index probe each, in one statement.
func hasChanges(ctx context.Context, q querier, scopes []string, after changes.Position, upTo int64) (bool, error) {
	keys := pageKeys(scopes)
	if len(keys) == 0 || upTo < after.Pos {
		return false, nil
	}
	args := []any{sql.Named("apos", after.Pos), sql.Named("upto", upTo), sql.Named("adoc", vb(after.DocID))}
	probes := make([]string, len(keys))
	for i, k := range keys {
		name := fmt.Sprintf("k%d", i)
		args = append(args, sql.Named(name, vb(k)))
		probes[i] = fmt.Sprintf("EXISTS (SELECT 1 FROM %s WHERE scope = @%s AND %s AND position <= @upto)", qualifiedTable, name, afterCondition(k, after))
	}
	var n int
	err := q.QueryRowContext(ctx, "SELECT CASE WHEN "+strings.Join(probes, " OR ")+" THEN 1 ELSE 0 END", args...).Scan(&n)
	return n == 1, err
}

// CountLive implements changes.EntryCounter in the snapshot, on the
// connection the transaction holds (design 9.3). SQL Server has no
// statement timeout setting: the timeout is a context deadline, which the
// driver turns into an attention that cancels the statement. The read
// transaction runs with XACT_ABORT OFF, so a cancelled count leaves it
// open and usable.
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
	err := r.tx.QueryRowContext(cctx, "SELECT COUNT_BIG(*) FROM (SELECT TOP (@cap) 1 AS x FROM "+qualifiedTable+
		" WHERE scope IN "+inList("@scopes", sqlval.MaxScopeBytes)+" AND deleted = 0 AND position <= @upto AND "+notBookkeeping+") AS c",
		sql.Named("cap", int64(limit)+1), sql.Named("scopes", hexList(keys)), sql.Named("upto", upTo)).Scan(&n)
	if err != nil {
		return 0, storeErr(err)
	}
	return n, nil
}

// entriesAfterQuery reads the stream a local copy of since_changes tails,
// on the position index.
var entriesAfterQuery = "SELECT TOP (@lim) " + entryColumns + " FROM " + qualifiedTable +
	" WHERE position > @a AND position <= @b AND " + notBookkeeping + " ORDER BY position, scope, doc_id"

// EntriesAfter returns at most limit entries with a position in (after,
// upTo], in position order, of every scope and deleted ones too
// (local.Origin).
func (s *Store) EntriesAfter(ctx context.Context, after, upTo int64, limit int) ([]changes.Entry, error) {
	if limit < 1 || upTo <= after {
		return nil, nil
	}
	var out []changes.Entry
	err := s.snap(ctx, func(q querier) error {
		var err error
		out, err = queryEntries(ctx, q, entriesAfterQuery, sql.Named("lim", int64(limit)), sql.Named("a", after), sql.Named("b", upTo))
		return err
	})
	return out, err
}

// EntriesAfter implements changes.RangeReader in the transaction's
// snapshot.
func (r *readTx) EntriesAfter(ctx context.Context, after, upTo int64, limit int) ([]changes.Entry, error) {
	if r.done {
		return nil, errTxDone
	}
	if limit < 1 || upTo <= after {
		return nil, nil
	}
	out, err := queryEntries(ctx, r.tx, entriesAfterQuery, sql.Named("lim", int64(limit)), sql.Named("a", after), sql.Named("b", upTo))
	if err != nil {
		return nil, r.fail(err)
	}
	return out, nil
}
