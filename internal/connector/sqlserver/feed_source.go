package sqlserver

// The reads the change feed makes on the application's tables
// (docs/design/sqlserver.md, sections 4.2 and 5): the Change Tracking
// version, the minimum valid version of each table, the change list of a
// table joined to its live rows through the primary key, and the rebuild's
// scan and existence probes. The feed reaches them through ctSource, so its
// logic can be tested without a server.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/since-sync/since/internal/changes/feedcore"
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
)

// ctSource is what the feed reads from the application database.
type ctSource interface {
	// current reads CHANGE_TRACKING_CURRENT_VERSION() and SYSUTCDATETIME()
	// in one statement, outside any snapshot. ok is false when Change
	// Tracking is off on the database.
	current(ctx context.Context) (version int64, at time.Time, ok bool, err error)
	// snapshot begins a SNAPSHOT read transaction: every read in it sees
	// the database as of its first read.
	snapshot(ctx context.Context) (ctSnapshot, error)
	// scan reads up to limit live rows of table in primary key order after
	// the key text after points at (nil: from the start), in a short
	// snapshot of its own.
	scan(ctx context.Context, table string, after *string, limit int) ([]rebuild.Row, error)
	// exists reports which of keys are rows of table now. A key that does
	// not fit the key columns' types is absent.
	exists(ctx context.Context, table string, keys []string) (map[string]bool, error)
	// minValidAll reads CHANGE_TRACKING_MIN_VALID_VERSION of each of
	// tables in one statement, outside any snapshot. A table whose version
	// is NULL (not tracked, or gone) is absent.
	minValidAll(ctx context.Context, tables []string) (map[string]int64, error)
}

// ctSnapshot is one snapshot transaction of a poll.
type ctSnapshot interface {
	// minValid is CHANGE_TRACKING_MIN_VALID_VERSION of table; ok is false
	// when it is NULL (Change Tracking off on the table, or no table).
	minValid(ctx context.Context, table string) (version int64, ok bool, err error)
	// changes reads up to limit rows of CHANGETABLE(CHANGES table, from),
	// in key order after the key text after points at, each joined to the
	// live row with the same key.
	changes(ctx context.Context, table string, from int64, after *string, limit int) ([]ctRow, error)
	commit() error
	rollback()
}

// ctRow is one row of a table's change list.
type ctRow struct {
	// table is the configured table; the poll sets it.
	table string
	// version is SYS_CHANGE_VERSION, op SYS_CHANGE_OPERATION (I, U or D).
	// The poll never trusts op alone (design 4.2, step 6).
	version int64
	op      string
	// key is the key text of the change row's key columns.
	key string
	// present is true when the live row is there in the snapshot; values
	// are then its synced columns, reduced by sqlval.
	present bool
	values  map[string]any
}

// ctIdent quotes an identifier.
func ctIdent(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }

// tableMeta is what the feed knows of one synced table.
type tableMeta struct {
	name string
	// ident is the quoted schema and table.
	ident string
	// keys are the primary key columns in key order, keyTypes their
	// declared types and keyColls their collations ("" for a type
	// without one).
	keys     []string
	keyTypes []string
	keyColls []string
	// cols are the synced columns read from the live row, sorted; types
	// holds each one's declared type.
	cols  []string
	types map[string]string
}

// keyTypeAllowed lists the key column types key text exists for (design
// 7.1).
func keyTypeAllowed(typ string) bool {
	switch sqlval.TypeName(typ) {
	case "tinyint", "smallint", "int", "bigint", "uniqueidentifier",
		"char", "varchar", "nchar", "nvarchar", "sysname", "decimal", "numeric":
		return true
	}
	return false
}

// newTableMeta describes a configured table from the catalog. A table
// without a primary key is refused: Change Tracking needs one, and the
// change rows are joined to the live rows through it (design section 1).
func newTableMeta(schema, name string, t config.Table, info config.TableInfo) (*tableMeta, error) {
	if len(info.PrimaryKey) == 0 {
		return nil, fmt.Errorf("table %s has no primary key: Change Tracking cannot track it and the feed cannot join its changes to its rows; give it a primary key or remove it from the configuration", name)
	}
	m := &tableMeta{name: name, ident: ctIdent(schema) + "." + ctIdent(name), types: map[string]string{}}
	for _, k := range info.PrimaryKey {
		col, ok := info.Columns[k]
		if !ok {
			return nil, fmt.Errorf("table %s: the key column %s is not in the catalog", name, k)
		}
		if !keyTypeAllowed(col.Type) {
			return nil, fmt.Errorf("table %s: the key column %s is of type %s, which has no key text (design 7.1)", name, k, col.Type)
		}
		m.keys = append(m.keys, k)
		m.keyTypes = append(m.keyTypes, col.Type)
		m.keyColls = append(m.keyColls, col.Collation)
	}
	for c, col := range info.Columns {
		if t.Excluded(c) || sqlval.Excluded(col.Type) {
			continue
		}
		if err := sqlval.Supported(col.Type); err != nil {
			return nil, fmt.Errorf("table %s: column %s: %w", name, c, err)
		}
		m.cols = append(m.cols, c)
		m.types[c] = col.Type
	}
	slices.Sort(m.cols)
	return m, nil
}

// keyArg is the parameter p compared with key column i: every statement
// on the application's tables compares a key through it (sqlval.KeyExpr),
// so a string key reaches the server as nvarchar and is converted there
// to the column's own type and collation. The comparison then seeks the
// key's index, and a resume predicate orders as the ORDER BY on the
// column does.
func (m *tableMeta) keyArg(i int, p string) string {
	return sqlval.KeyExpr(p, m.keyTypes[i], m.keyColls[i])
}

// afterCondition is the row comparison "key > @a0, @a1, ..." written out
// for the key columns of alias (SQL Server has no row value comparison).
func (m *tableMeta) afterCondition(alias string) string {
	var or []string
	for i := range m.keys {
		var and []string
		for j := 0; j < i; j++ {
			and = append(and, alias+ctIdent(m.keys[j])+" = "+m.keyArg(j, "@a"+strconv.Itoa(j)))
		}
		and = append(and, alias+ctIdent(m.keys[i])+" > "+m.keyArg(i, "@a"+strconv.Itoa(i)))
		or = append(or, "("+strings.Join(and, " AND ")+")")
	}
	return "(" + strings.Join(or, " OR ") + ")"
}

// orderBy orders by the key columns of alias.
func (m *tableMeta) orderBy(alias string) string {
	parts := make([]string, len(m.keys))
	for i, k := range m.keys {
		parts[i] = alias + ctIdent(k)
	}
	return strings.Join(parts, ", ")
}

// afterArgs are the parameters of afterCondition for the key text after.
func (m *tableMeta) afterArgs(after string) ([]any, error) {
	vals, err := sqlval.SplitKey(after, m.keyTypes)
	if err != nil {
		return nil, fmt.Errorf("table %s: resume key: %w", m.name, err)
	}
	args := make([]any, len(vals))
	for i, v := range vals {
		args[i] = sql.Named("a"+strconv.Itoa(i), v)
	}
	return args, nil
}

// changesQuery is the change list of the table since @from joined to its
// live rows (design 4.2, step 5). Rows changed after the poll's @to are
// returned too and left to the next poll by the caller, which counts them
// (design 12.1). A live row is told apart by its first key column, which
// is never NULL in a row that is there.
func (m *tableMeta) changesQuery(after bool) string {
	var b strings.Builder
	b.WriteString("SELECT TOP (@n) ct.SYS_CHANGE_VERSION, ct.SYS_CHANGE_OPERATION")
	for _, k := range m.keys {
		b.WriteString(", ct." + ctIdent(k))
	}
	b.WriteString(", CASE WHEN t." + ctIdent(m.keys[0]) + " IS NULL THEN 0 ELSE 1 END")
	for _, c := range m.cols {
		b.WriteString(", t." + ctIdent(c))
	}
	b.WriteString(" FROM CHANGETABLE(CHANGES " + m.ident + ", @from) AS ct LEFT JOIN " + m.ident + " AS t ON ")
	for i, k := range m.keys {
		if i > 0 {
			b.WriteString(" AND ")
		}
		b.WriteString("t." + ctIdent(k) + " = ct." + ctIdent(k))
	}
	if after {
		b.WriteString(" WHERE " + m.afterCondition("ct."))
	}
	b.WriteString(" ORDER BY " + m.orderBy("ct."))
	return b.String()
}

// scanQuery is one page of the table's rows in key order (design 5,
// step 2).
func (m *tableMeta) scanQuery(after bool) string {
	var b strings.Builder
	b.WriteString("SELECT TOP (@n) ")
	b.WriteString(m.orderBy("t."))
	for _, c := range m.cols {
		b.WriteString(", t." + ctIdent(c))
	}
	b.WriteString(" FROM " + m.ident + " AS t")
	if after {
		b.WriteString(" WHERE " + m.afterCondition("t."))
	}
	b.WriteString(" ORDER BY " + m.orderBy("t."))
	return b.String()
}

// existsQuery finds which of n keys are rows: the keys arrive as a VALUES
// list of parameters joined on the key columns.
func (m *tableMeta) existsQuery(n int) string {
	var b strings.Builder
	b.WriteString("SELECT " + m.orderBy("t.") + " FROM " + m.ident + " AS t JOIN (VALUES ")
	p := 0
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("(")
		for j := range m.keys {
			if j > 0 {
				b.WriteString(", ")
			}
			b.WriteString(m.keyArg(j, "@p"+strconv.Itoa(p)))
			p++
		}
		b.WriteString(")")
	}
	b.WriteString(") AS v(")
	for j := range m.keys {
		if j > 0 {
			b.WriteString(", ")
		}
		b.WriteString("c" + strconv.Itoa(j))
	}
	b.WriteString(") ON ")
	for j, k := range m.keys {
		if j > 0 {
			b.WriteString(" AND ")
		}
		b.WriteString("t." + ctIdent(k) + " = v.c" + strconv.Itoa(j))
	}
	return b.String()
}

// row turns the key values and synced values of one result row into key
// text and the reduced row.
func (m *tableMeta) row(keyVals, colVals []any) (string, map[string]any, error) {
	key, err := sqlval.JoinKey(keyVals, m.keyTypes)
	if err != nil {
		return "", nil, fmt.Errorf("table %s: %w", m.name, err)
	}
	if colVals == nil {
		return key, nil, nil
	}
	raw := make(map[string]any, len(m.cols))
	for i, c := range m.cols {
		raw[c] = colVals[i]
	}
	values, err := sqlval.Row(raw, m.types)
	if err != nil {
		// The value itself is never quoted: it may be personal data.
		return "", nil, fmt.Errorf("table %s: a row's value cannot be read: %w", m.name, err)
	}
	return key, map[string]any(values), nil
}

// maxParams keeps a statement under SQL Server's 2,100 parameters.
const maxParams = 2000

// sqlSource is ctSource on the application database.
type sqlSource struct {
	db    *sql.DB
	metas map[string]*tableMeta
}

// errChangeTrackingOff is a database without Change Tracking.
var errChangeTrackingOff = errors.New("Change Tracking is off on the database: run `ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON);` " +
	"as a database owner, or apply the output of `since setup` again")

// srcErr says what a failed read of the application's tables means: a
// database without snapshot isolation is a setup error, anything else is
// redacted and ends the session.
func srcErr(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errorNumber(err) == errSnapshotNotAllowd {
		return &feedcore.SetupError{Err: errNoSnapshot}
	}
	return fmt.Errorf("change tracking: %w", classify(err))
}

func (s *sqlSource) meta(table string) (*tableMeta, error) {
	m, ok := s.metas[table]
	if !ok {
		return nil, fmt.Errorf("table %s is not configured", table)
	}
	return m, nil
}

func (s *sqlSource) current(ctx context.Context) (int64, time.Time, bool, error) {
	var (
		v  sql.NullInt64
		at time.Time
	)
	if err := s.db.QueryRowContext(ctx, "SELECT CHANGE_TRACKING_CURRENT_VERSION(), SYSUTCDATETIME()").Scan(&v, &at); err != nil {
		return 0, time.Time{}, false, srcErr(err)
	}
	return v.Int64, at.UTC(), v.Valid, nil
}

func (s *sqlSource) snapshot(ctx context.Context) (ctSnapshot, error) {
	tx, err := beginTx(ctx, s.db, sql.LevelSnapshot, readLockWait, false)
	if err != nil {
		return nil, srcErr(err)
	}
	return &sqlSnapshot{s: s, tx: tx}, nil
}

// inSnapshot runs fn in a short snapshot transaction of its own.
func (s *sqlSource) inSnapshot(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := beginTx(ctx, s.db, sql.LevelSnapshot, readLockWait, false)
	if err != nil {
		return srcErr(err)
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return srcErr(tx.Commit())
}

func (s *sqlSource) scan(ctx context.Context, table string, after *string, limit int) ([]rebuild.Row, error) {
	m, err := s.meta(table)
	if err != nil {
		return nil, err
	}
	args := []any{sql.Named("n", limit)}
	if after != nil {
		more, err := m.afterArgs(*after)
		if err != nil {
			return nil, err
		}
		args = append(args, more...)
	}
	var out []rebuild.Row
	err = s.inSnapshot(ctx, func(tx *sql.Tx) error {
		out = nil
		rows, err := tx.QueryContext(ctx, m.scanQuery(after != nil), args...)
		if err != nil {
			return srcErr(err)
		}
		defer rows.Close()
		keyVals := make([]any, len(m.keys))
		colVals := make([]any, len(m.cols))
		dest := make([]any, 0, len(keyVals)+len(colVals))
		for i := range keyVals {
			dest = append(dest, &keyVals[i])
		}
		for i := range colVals {
			dest = append(dest, &colVals[i])
		}
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				return srcErr(err)
			}
			key, values, err := m.row(keyVals, colVals)
			if err != nil {
				return err
			}
			if err := sqlval.KeyFits(key); err != nil {
				return fmt.Errorf("table %s: %w", table, err)
			}
			out = append(out, rebuild.Row{Key: key, Values: values})
		}
		return srcErr(rows.Err())
	})
	return out, err
}

func (s *sqlSource) exists(ctx context.Context, table string, keys []string) (map[string]bool, error) {
	m, err := s.meta(table)
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(keys))
	var params [][]any
	for _, k := range keys {
		if vals, err := sqlval.SplitKey(k, m.keyTypes); err == nil {
			params = append(params, vals)
		}
	}
	chunk := max(maxParams/len(m.keys), 1)
	err = s.inSnapshot(ctx, func(tx *sql.Tx) error {
		for i := 0; i < len(params); i += chunk {
			part := params[i:min(i+chunk, len(params))]
			var args []any
			for _, vals := range part {
				for _, v := range vals {
					args = append(args, sql.Named("p"+strconv.Itoa(len(args)), v))
				}
			}
			rows, err := tx.QueryContext(ctx, m.existsQuery(len(part)), args...)
			if err != nil {
				return srcErr(err)
			}
			keyVals := make([]any, len(m.keys))
			dest := make([]any, len(keyVals))
			for j := range keyVals {
				dest[j] = &keyVals[j]
			}
			for rows.Next() {
				if err := rows.Scan(dest...); err != nil {
					rows.Close()
					return srcErr(err)
				}
				if key, _, err := m.row(keyVals, nil); err == nil {
					out[key] = true
				}
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return srcErr(err)
			}
		}
		return nil
	})
	return out, err
}

func (s *sqlSource) minValidAll(ctx context.Context, tables []string) (map[string]int64, error) {
	out := make(map[string]int64, len(tables))
	for i := 0; i < len(tables); i += maxParams {
		part := tables[i:min(i+maxParams, len(tables))]
		var b strings.Builder
		b.WriteString("SELECT v.i, CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(v.t)) FROM (VALUES ")
		args := make([]any, len(part))
		for j, t := range part {
			m, err := s.meta(t)
			if err != nil {
				return nil, err
			}
			if j > 0 {
				b.WriteString(", ")
			}
			b.WriteString("(" + strconv.Itoa(j) + ", @t" + strconv.Itoa(j) + ")")
			args[j] = sql.Named("t"+strconv.Itoa(j), m.ident)
		}
		b.WriteString(") AS v(i, t)")
		rows, err := s.db.QueryContext(ctx, b.String(), args...)
		if err != nil {
			return nil, srcErr(err)
		}
		for rows.Next() {
			var (
				j int
				v sql.NullInt64
			)
			if err := rows.Scan(&j, &v); err != nil {
				rows.Close()
				return nil, srcErr(err)
			}
			if v.Valid && j >= 0 && j < len(part) {
				out[part[j]] = v.Int64
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, srcErr(err)
		}
	}
	return out, nil
}

// sqlSnapshot is a poll's snapshot transaction.
type sqlSnapshot struct {
	s  *sqlSource
	tx *sql.Tx
}

func (p *sqlSnapshot) minValid(ctx context.Context, table string) (int64, bool, error) {
	m, err := p.s.meta(table)
	if err != nil {
		return 0, false, err
	}
	var v sql.NullInt64
	if err := p.tx.QueryRowContext(ctx, "SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(@t))", sql.Named("t", m.ident)).Scan(&v); err != nil {
		return 0, false, srcErr(err)
	}
	return v.Int64, v.Valid, nil
}

func (p *sqlSnapshot) changes(ctx context.Context, table string, from int64, after *string, limit int) ([]ctRow, error) {
	m, err := p.s.meta(table)
	if err != nil {
		return nil, err
	}
	args := []any{sql.Named("n", limit), sql.Named("from", from)}
	if after != nil {
		more, err := m.afterArgs(*after)
		if err != nil {
			return nil, err
		}
		args = append(args, more...)
	}
	rows, err := p.tx.QueryContext(ctx, m.changesQuery(after != nil), args...)
	if err != nil {
		return nil, srcErr(err)
	}
	defer rows.Close()
	var (
		version, present int64
		op               string
		keyVals          = make([]any, len(m.keys))
		colVals          = make([]any, len(m.cols))
	)
	dest := []any{&version, &op}
	for i := range keyVals {
		dest = append(dest, &keyVals[i])
	}
	dest = append(dest, &present)
	for i := range colVals {
		dest = append(dest, &colVals[i])
	}
	var out []ctRow
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, srcErr(err)
		}
		r := ctRow{version: version, op: strings.TrimSpace(op), present: present == 1}
		cols := colVals
		if !r.present {
			cols = nil
		}
		if r.key, r.values, err = m.row(keyVals, cols); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, srcErr(rows.Err())
}

func (p *sqlSnapshot) commit() error { return srcErr(p.tx.Commit()) }
func (p *sqlSnapshot) rollback()     { p.tx.Rollback() }
