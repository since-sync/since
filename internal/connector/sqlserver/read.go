package sqlserver

// Pull's reads of the synced tables (docs/design/sqlserver.md 6.2) and the
// one way a row becomes a connector.Row, shared with push: its synced
// columns as the version hashes them (sqlval.Row), its key text and its
// version.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
	"github.com/since-sync/since/internal/version"
)

// fetchBatch is how many keys one SELECT of Fetch asks for.
const fetchBatch = 500

// FromWire implements connector.WireDecoder with sqlval.FromWire: the
// inverse of the decoding every read path uses (design 7.3).
func (c *Connector) FromWire(v any, col config.Column) (any, error) {
	return sqlval.FromWire(v, col)
}

// rowOf is one result row as a connector.Row.
func (m *tableMeta) rowOf(keyVals, colVals []any) (connector.Row, error) {
	key, values, err := m.row(keyVals, colVals)
	if err != nil {
		return connector.Row{}, err
	}
	return connector.Row{Table: m.name, Key: key, Values: version.Row(values), Version: version.Of(version.Row(values))}, nil
}

// selectList is the key columns then the synced columns of alias, in the
// order scanRows reads them.
func (m *tableMeta) selectList(alias string) string {
	var parts []string
	for _, k := range m.keys {
		parts = append(parts, alias+ctIdent(k))
	}
	for _, c := range m.cols {
		parts = append(parts, alias+ctIdent(c))
	}
	return strings.Join(parts, ", ")
}

// keysQuery selects the rows with the n keys that the parameters @p0, @p1,
// ... name (len(keys) parameters for each key), in key order. hint is a
// table hint such as "UPDLOCK, HOLDLOCK, ROWLOCK", or empty for none. The
// predicate is written as plain comparisons on the key columns so the
// engine seeks the primary key (and, under HOLDLOCK, locks the key range
// of a key that is not there): a join against a list of values could be
// planned as a scan, which would lock every row it passes.
func (m *tableMeta) keysQuery(n int, hint string) string {
	var b strings.Builder
	b.WriteString("SELECT " + m.selectList("t.") + " FROM " + m.ident + " AS t")
	if hint != "" {
		b.WriteString(" WITH (" + hint + ")")
	}
	b.WriteString(" WHERE ")
	p := 0
	if len(m.keys) == 1 {
		b.WriteString("t." + ctIdent(m.keys[0]) + " IN (")
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(m.keyArg(0, "@p"+strconv.Itoa(p)))
			p++
		}
		b.WriteString(")")
	} else {
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteString(" OR ")
			}
			b.WriteString("(")
			for j, k := range m.keys {
				if j > 0 {
					b.WriteString(" AND ")
				}
				b.WriteString("t." + ctIdent(k) + " = " + m.keyArg(j, "@p"+strconv.Itoa(p)))
				p++
			}
			b.WriteString(")")
		}
	}
	b.WriteString(" ORDER BY " + m.orderBy("t."))
	return b.String()
}

// keyParams turns key texts into the typed parameters of keysQuery. A key
// that is not a key of the table's key types names no row and is left out
// (Postgres's keyCannotMatch). Keys come back sorted and without
// duplicates, so two pushes lock in the same order.
func (m *tableMeta) keyParams(keys []string) ([][]any, error) {
	seen := make(map[string]bool, len(keys))
	sorted := slices.Clone(keys)
	slices.Sort(sorted)
	var out [][]any
	for _, k := range sorted {
		if seen[k] {
			continue
		}
		seen[k] = true
		vals, err := sqlval.SplitKey(k, m.keyTypes)
		if err != nil {
			continue
		}
		out = append(out, vals)
	}
	return out, nil
}

// selectKeys reads the rows of keys on q, in batches. hint is the table
// hint of keysQuery.
func (m *tableMeta) selectKeys(ctx context.Context, q querier, keys []string, hint string) ([]connector.Row, error) {
	params, err := m.keyParams(keys)
	if err != nil {
		return nil, err
	}
	chunk := min(fetchBatch, max(maxParams/len(m.keys), 1))
	var out []connector.Row
	for i := 0; i < len(params); i += chunk {
		part := params[i:min(i+chunk, len(params))]
		args := make([]any, 0, len(part)*len(m.keys))
		for _, vals := range part {
			for _, v := range vals {
				args = append(args, sql.Named("p"+strconv.Itoa(len(args)), v))
			}
		}
		rows, err := q.QueryContext(ctx, m.keysQuery(len(part), hint), args...)
		if err != nil {
			return nil, err
		}
		got, err := m.scanRows(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
	}
	return out, nil
}

// scanRows reads rows selected with selectList and closes them.
func (m *tableMeta) scanRows(rows *sql.Rows) ([]connector.Row, error) {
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
	var out []connector.Row
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		r, err := m.rowOf(keyVals, colVals)
		if err != nil {
			return nil, &readError{err}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// readError is a row the codec could not read: not a database failure, so
// it is passed on as it is.
type readError struct{ err error }

func (e *readError) Error() string { return e.err.Error() }
func (e *readError) Unwrap() error { return e.err }

// Fetch implements connector.Reader: the rows of keys, in the pull's
// snapshot when ctx carries the pull's read transaction (design 6.1), so
// the rows are read at the moment the entries were; otherwise in a short
// snapshot of its own. Keys that are not rows are absent.
func (c *Connector) Fetch(ctx context.Context, table string, keys []string) ([]connector.Row, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	m, err := c.meta(table)
	if err != nil {
		return nil, err
	}
	if rt := snapshotTx(ctx, c.store); rt != nil {
		rows, err := m.selectKeys(ctx, rt.tx, keys, "")
		if err != nil {
			return nil, c.readFail(rt, err)
		}
		return rows, nil
	}
	tx, err := beginTx(ctx, c.store, sql.LevelSnapshot, readLockWait, false)
	if err != nil {
		return nil, storeErr(err)
	}
	defer tx.Rollback()
	rows, err := m.selectKeys(ctx, tx, keys, "")
	if err != nil {
		return nil, c.readFail(nil, err)
	}
	return rows, nil
}

// readFail ends the pull's snapshot after a failed read, if there is one,
// and says what the failure means for the pull.
func (c *Connector) readFail(rt *readTx, err error) error {
	var re *readError
	if errors.As(err, &re) {
		return fmt.Errorf("reading rows: %w", re.err)
	}
	if rt != nil {
		return rt.fail(err)
	}
	return storeErr(err)
}
