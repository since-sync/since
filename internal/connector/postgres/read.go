package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
	"github.com/since-sync/since/internal/version"
)

// Reader implements connector.Reader for PostgreSQL. It is built from a
// loaded Catalog so it knows each table's columns, primary key, and the
// scope path, and it never issues a query the catalog has not validated.
type Reader struct {
	cat    *Catalog
	db     *sql.DB
	schema string
	cfg    *config.Config
	tables map[string]config.TableInfo

	parentMu    sync.Mutex
	parentCache map[string]parentEntry
	// ParentTTL bounds how long a parent's scope is cached. Default 5m.
	ParentTTL time.Duration

	// probes counts the existence queries the rebuild's delete phase has
	// made (Exists), so a test can compare batch sizes.
	probeMu sync.Mutex
	probed  map[string]int
}

// probes is the number of existence queries made for table.
func (r *Reader) probes(table string) int {
	r.probeMu.Lock()
	defer r.probeMu.Unlock()
	return r.probed[table]
}

type parentEntry struct {
	scope map[string]string
	at    time.Time
}

// NewReader builds a Reader over the catalog's connection.
func NewReader(cat *Catalog, cfg *config.Config) *Reader {
	return &Reader{cat: cat, db: cat.db, schema: cat.schema, cfg: cfg, tables: cat.tables,
		parentCache: map[string]parentEntry{}, ParentTTL: 5 * time.Minute}
}

// Columns returns the synced columns of a table in catalog order: every
// column except those excluded. Exposed so the engine can build the
// column list a client receives.
func (r *Reader) Columns(table string) []string {
	t := r.cfg.Tables[table]
	info := r.tables[table]
	names := make([]string, 0, len(info.Columns))
	for name := range info.Columns {
		if !t.Excluded(name) {
			names = append(names, name)
		}
	}
	sortStrings(names)
	return names
}

func (r *Reader) qualified(table string) string {
	return pq.QuoteIdentifier(r.schema) + "." + pq.QuoteIdentifier(table)
}

func quoteAll(cols []string, prefix string) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = prefix + pq.QuoteIdentifier(c)
	}
	return out
}

// Snapshot implements connector.Reader.
func (r *Reader) Snapshot(ctx context.Context, table string, scopeCols, scopeVals []string, after *string, limit int) ([]connector.Row, string, bool, error) {
	return r.page(ctx, table, true, scopeCols, scopeVals, after, limit)
}

// page is Snapshot. Unscoped, it reads every row of the table with no
// scope filter and no join to a scopeFk parent, so a child whose parent
// is missing is read too: the rebuild's scan.
func (r *Reader) page(ctx context.Context, table string, scoped bool, scopeCols, scopeVals []string, after *string, limit int) ([]connector.Row, string, bool, error) {
	t, ok := r.cfg.Tables[table]
	if !ok {
		return nil, "", false, fmt.Errorf("table %q is not configured", table)
	}
	info := r.tables[table]
	cols := r.Columns(table)
	pk := info.PrimaryKey
	if len(pk) == 0 {
		return nil, "", false, fmt.Errorf("table %q has no primary key", table)
	}

	var sb strings.Builder
	args := []any{}
	sb.WriteString("SELECT " + r.textList(table, cols, "t.") + " FROM " + r.qualified(table) + " t")

	// Scope: on this table, or on the parent through the foreign key.
	var where []string
	fkCol, parent, isFk := t.Fk()
	switch {
	case !scoped:
		// The rebuild reads the whole table.
	case isFk:
		pinfo := r.tables[parent]
		ptarget := pinfo.PrimaryKey
		for _, fk := range info.ForeignKeys {
			if len(fk.Columns) == 1 && fk.Columns[0] == fkCol && len(fk.TargetColumns) == 1 {
				ptarget = fk.TargetColumns
			}
		}
		sb.WriteString(" JOIN " + r.qualified(parent) + " p ON p." + pq.QuoteIdentifier(ptarget[0]) + " = t." + pq.QuoteIdentifier(fkCol))
		for i, c := range scopeCols {
			args = append(args, scopeVals[i])
			where = append(where, fmt.Sprintf("%s = $%d", scopeExpr("p.", c), len(args)))
		}
	default:
		for i, c := range scopeCols {
			args = append(args, scopeVals[i])
			where = append(where, fmt.Sprintf("%s = $%d", scopeExpr("t.", c), len(args)))
		}
	}

	// Keyset pagination on the primary key, composite keys via row comparison.
	if after != nil {
		parts := connector.SplitKey(*after)
		if len(parts) != len(pk) {
			return nil, "", false, fmt.Errorf("after has %d parts, primary key has %d", len(parts), len(pk))
		}
		ph := make([]string, len(parts))
		for i, p := range parts {
			args = append(args, p)
			ph[i] = fmt.Sprintf("$%d", len(args))
		}
		where = append(where, "("+strings.Join(quoteAll(pk, "t."), ", ")+") > ("+strings.Join(ph, ", ")+")")
	}
	if len(where) > 0 {
		sb.WriteString(" WHERE " + strings.Join(where, " AND "))
	}
	sb.WriteString(" ORDER BY " + strings.Join(quoteAll(pk, "t."), ", "))
	args = append(args, limit+1)
	sb.WriteString(fmt.Sprintf(" LIMIT $%d", len(args)))

	rows, err := r.db.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, "", false, redact(err)
	}
	defer rows.Close()

	out, err := r.scanRows(rows, table, cols, info, limit)
	if err != nil {
		return nil, "", false, err
	}
	more := len(out) > limit
	if more {
		out = out[:limit]
	}
	last := ""
	if len(out) > 0 {
		last = out[len(out)-1].Key
	}
	return out, last, more, nil
}

// Fetch implements connector.Reader. Under a context carrying a read
// transaction of a change store on the same pool (changes.WithReadTx), the
// rows are read in that transaction's snapshot.
func (r *Reader) Fetch(ctx context.Context, table string, keys []string) ([]connector.Row, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	info := r.tables[table]
	cols := r.Columns(table)
	pk := info.PrimaryKey
	if len(pk) == 0 {
		return nil, fmt.Errorf("table %q has no primary key", table)
	}

	var out []connector.Row
	const batch = 500
	snap := snapshotTx(ctx, r.db)
	for start := 0; start < len(keys); start += batch {
		end := min(start+batch, len(keys))
		chunk := keys[start:end]

		where, args := keysWhere(info, chunk)
		q := "SELECT " + r.textList(table, cols, "") + " FROM " + r.qualified(table) + " WHERE " + where
		var got []connector.Row
		read := func(rows *sql.Rows) (err error) {
			got, err = r.scanRows(rows, table, cols, info, len(chunk))
			return err
		}
		var err error
		if snap != nil {
			err = snap.guarded(ctx, q, args, read)
		} else {
			var rows *sql.Rows
			if rows, err = r.db.QueryContext(ctx, q, args...); err == nil {
				err = read(rows)
				rows.Close()
			}
		}
		if keyCannotMatch(err) && len(chunk) == 1 {
			continue
		}
		if keyCannotMatch(err) {
			// One key in the batch does not fit the column; look each up
			// alone so the others are still found.
			for _, k := range chunk {
				one, err := r.Fetch(ctx, table, []string{k})
				if err != nil {
					return nil, err
				}
				out = append(out, one...)
			}
			continue
		}
		if err != nil {
			return nil, redact(err)
		}
		out = append(out, got...)
	}
	return out, nil
}

// keysWhere is the condition that selects the rows with the given keys,
// and its arguments.
func keysWhere(info config.TableInfo, keys []string) (string, []any) {
	pk := info.PrimaryKey
	if len(pk) == 1 {
		// The keys arrive as text and are cast to the column's type, so
		// the comparison uses the primary key index.
		return fmt.Sprintf("%s = ANY($1::text[]::%s[])", pq.QuoteIdentifier(pk[0]), colType(info, pk[0])), []any{pq.Array(keys)}
	}
	// One text array per key part, cast to the column's type and zipped by
	// unnest: a single statement however many keys, and no parameter per
	// key part.
	parts := make([][]string, len(pk))
	for _, k := range keys {
		for j, p := range connector.SplitKey(k) {
			parts[min(j, len(pk)-1)] = append(parts[min(j, len(pk)-1)], p)
		}
	}
	args := make([]any, len(pk))
	arrays := make([]string, len(pk))
	for j := range pk {
		args[j] = pq.Array(parts[j])
		arrays[j] = fmt.Sprintf("$%d::text[]::%s[]", j+1, colType(info, pk[j]))
	}
	return "(" + strings.Join(quoteAll(pk, ""), ", ") + ") IN (SELECT * FROM unnest(" + strings.Join(arrays, ", ") + "))", args
}

// childPage bounds how many child rows revocation holds in memory at once.
const childPage = 1000

// ChildRows calls each with every synced row of table whose fkCol holds
// parentKey, for access revocation when a parent moves or is deleted. Rows
// come a page at a time in primary key order, so a work order with tens of
// thousands of checklist items never sits in memory whole. The key is
// cast to fkCol's type, so an index on fkCol serves the lookup.
func (r *Reader) ChildRows(ctx context.Context, table, fkCol, parentKey string, each func([]connector.Row) error) error {
	info := r.tables[table]
	cols := r.Columns(table)
	pk := info.PrimaryKey[0]
	base := "SELECT " + r.textList(table, cols, "") + " FROM " + r.qualified(table) +
		" WHERE " + pq.QuoteIdentifier(fkCol) + " = $1::" + colType(info, fkCol)
	after := ""
	for {
		q, args := base, []any{parentKey}
		if after != "" {
			q += " AND " + pq.QuoteIdentifier(pk) + " > $2::" + colType(info, pk)
			args = append(args, after)
		}
		q += fmt.Sprintf(" ORDER BY %s LIMIT %d", pq.QuoteIdentifier(pk), childPage)
		rows, err := r.db.QueryContext(ctx, q, args...)
		if err != nil {
			return redact(err)
		}
		page, err := r.scanRows(rows, table, cols, info, childPage)
		rows.Close()
		if err != nil {
			return err
		}
		if len(page) > 0 {
			if err := each(page); err != nil {
				return err
			}
			after = page[len(page)-1].Key
		}
		if len(page) < childPage {
			return nil
		}
	}
}

// ParentScope implements connector.Reader with a small TTL cache, since the
// same parent is looked up for every one of its children's changes.
func (r *Reader) ParentScope(table, key string) (map[string]string, bool, error) {
	ck := table + "\x00" + key
	r.parentMu.Lock()
	if e, ok := r.parentCache[ck]; ok && time.Since(e.at) < r.ParentTTL {
		r.parentMu.Unlock()
		return e.scope, e.scope != nil, nil
	}
	r.parentMu.Unlock()

	t := r.cfg.Tables[table]
	info := r.tables[table]
	cols := t.ScopeColumns()
	if len(cols) == 0 || len(info.PrimaryKey) == 0 {
		return nil, false, fmt.Errorf("table %q is not a scoped table with a primary key", table)
	}
	parts := connector.SplitKey(key)
	if len(parts) != len(info.PrimaryKey) {
		return nil, false, nil
	}
	where := make([]string, len(parts))
	args := make([]any, len(parts))
	for i, p := range parts {
		where[i] = fmt.Sprintf("%s = $%d::%s", pq.QuoteIdentifier(info.PrimaryKey[i]), i+1, colType(info, info.PrimaryKey[i]))
		args[i] = p
	}
	exprs := make([]string, len(cols))
	for i, c := range cols {
		exprs[i] = scopeExpr("", c)
	}
	q := "SELECT " + strings.Join(exprs, ", ") + " FROM " + r.qualified(table) + " WHERE " + strings.Join(where, " AND ")
	dest := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range dest {
		ptrs[i] = &dest[i]
	}
	err := r.db.QueryRow(q, args...).Scan(ptrs...)
	var scope map[string]string
	switch {
	case err == sql.ErrNoRows, keyCannotMatch(err):
		scope = nil
	case err != nil:
		return nil, false, redact(err)
	default:
		scope = map[string]string{}
		for i, c := range cols {
			if dest[i] == nil {
				scope = nil // a NULL scope column: never deliverable
				break
			}
			scope[c] = asText(dest[i])
		}
	}
	// Only found parents are cached: a parent missing now may be written
	// a moment later, and its child must not be refused until the feed
	// catches up.
	if scope != nil {
		r.parentMu.Lock()
		r.parentCache[ck] = parentEntry{scope: scope, at: time.Now()}
		r.parentMu.Unlock()
	}
	return scope, scope != nil, nil
}

// Invalidate drops a parent from the cache; the feed calls it when a
// scoped table's row changes.
func (r *Reader) Invalidate(table, key string) {
	r.parentMu.Lock()
	delete(r.parentCache, table+"\x00"+key)
	r.parentMu.Unlock()
}

// textList is the select list for cols: each column through its type's
// output function, so the row arrives as the text Postgres prints for it,
// exactly what pgoutput sends the feed. lib/pq would otherwise parse
// booleans, integers, floats and the date and time types into Go values,
// a second conversion that would have to agree with pgtext's. The output
// functions return cstring, which lib/pq hands over as raw bytes.
func (r *Reader) textList(table string, cols []string, prefix string) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = r.textExpr(table, c, prefix)
	}
	return strings.Join(out, ", ")
}

func (r *Reader) textExpr(table, col, prefix string) string {
	ref := prefix + pq.QuoteIdentifier(col)
	if fn := r.cat.output[table][col]; fn != "" {
		return fn + "(" + ref + ")"
	}
	// Every synced column is loaded with its output function. One that
	// was not is selected bare: a cast to text is not the output text for
	// every type (a boolean casts to "true", a char(n) loses its padding),
	// so rather than hash the wrong text, a value lib/pq parses fails
	// decodeScanned.
	return ref
}

// scanRows reads rows selected with textList and decodes every value with
// pgtext, the decoder the feed and push use.
func (r *Reader) scanRows(rows *sql.Rows, table string, cols []string, info config.TableInfo, capHint int) ([]connector.Row, error) {
	out := make([]connector.Row, 0, capHint)
	dest := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range dest {
		ptrs[i] = &dest[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		vals := make(version.Row, len(cols))
		for i, c := range cols {
			v, err := decodeScanned(dest[i], info.Columns[c])
			if err != nil {
				return nil, fmt.Errorf("%s.%s: %w", table, c, err)
			}
			vals[c] = v
		}
		keyParts := make([]string, len(info.PrimaryKey))
		for i, pkc := range info.PrimaryKey {
			keyParts[i] = asText(vals[pkc])
		}
		out = append(out, connector.Row{Table: table, Key: connector.JoinKey(keyParts), Values: vals, Version: version.Of(vals)})
	}
	return out, rows.Err()
}

// decodeScanned hands one scanned text value to pgtext. lib/pq returns a
// cstring as bytes and a text as a string; NULL is nil.
func decodeScanned(v any, col config.Column) (any, error) {
	switch x := v.(type) {
	case nil:
		return pgtext.Decode(nil, true, col), nil
	case []byte:
		return pgtext.Decode(x, false, col), nil
	case string:
		return pgtext.Decode([]byte(x), false, col), nil
	}
	// The driver parsed the value itself: the select list was not built
	// with textList, and decoding its Go value would be a second
	// conversion.
	return nil, fmt.Errorf("read as %T, not as text", v)
}

func asText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return string(x)
	case []byte:
		return string(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprint(v)
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// colType is a column's type as Postgres prints it (format_type), for
// casting a text parameter so the comparison happens in the column's own
// type and can use its index. A column the catalog does not know compares
// as text.
func colType(info config.TableInfo, col string) string {
	if c, ok := info.Columns[col]; ok && c.Type != "" {
		return c.Type
	}
	return "text"
}

// LiveColumns returns the table's columns as the database has them now,
// leaving out dropped and generated columns as the catalog does.
func (r *Reader) LiveColumns(table string) ([]string, error) {
	rows, err := r.db.Query(`
	    SELECT a.attname FROM pg_attribute a
	    JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
	    WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''`,
		r.cat.schema, table)
	if err != nil {
		return nil, redact(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// keyCannotMatch reports a lookup whose key does not fit the key column's
// type (an integer key of 2.5, or one out of range): no row can have it,
// so the lookup finds nothing rather than failing.
func keyCannotMatch(err error) bool {
	var pe *pq.Error
	return errors.As(err, &pe) && pe.Code.Class() == "22"
}
