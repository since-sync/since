package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
	"github.com/since-sync/since/internal/version"
)

// Begin implements connector.Writer.
func (r *Reader) Begin(ctx context.Context) (connector.Tx, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, redact(err)
	}
	lock, transaction := r.pushLimits()
	if _, err := tx.ExecContext(ctx, strings.TrimPrefix(pushBeginSQL(lock, transaction, 0), "BEGIN; ")); err != nil {
		tx.Rollback()
		return nil, redact(err)
	}
	if a, ok := connector.ActorFrom(ctx); ok {
		if _, err := tx.ExecContext(ctx, actorSQL, a.Subject, a.Device, a.DeviceSource); err != nil {
			tx.Rollback()
			return nil, redact(err)
		}
	}
	return &pgTx{r: r, tx: tx}, nil
}

type pgTx struct {
	r  *Reader
	tx *sql.Tx
}

func (t *pgTx) Commit() error   { return t.tx.Commit() }
func (t *pgTx) Rollback() error { return t.tx.Rollback() }

func (t *pgTx) keyWhere(info config.TableInfo, key string, argOffset int) (string, []any, error) {
	parts := connector.SplitKey(key)
	if len(parts) != len(info.PrimaryKey) {
		return "", nil, fmt.Errorf("key %q has %d parts, primary key has %d", key, len(parts), len(info.PrimaryKey))
	}
	where := make([]string, len(parts))
	args := make([]any, len(parts))
	for i, p := range parts {
		where[i] = fmt.Sprintf("%s = $%d::%s", pq.QuoteIdentifier(info.PrimaryKey[i]), argOffset+i+1, colType(info, info.PrimaryKey[i]))
		args[i] = p
	}
	return strings.Join(where, " AND "), args, nil
}

// Get implements connector.Tx with SELECT ... FOR UPDATE, so the row stays
// locked until the mutation commits or rolls back.
func (t *pgTx) Get(ctx context.Context, table, key string) (connector.Row, bool, error) {
	return t.read(ctx, table, key, "FOR UPDATE")
}

// Share implements connector.Tx with SELECT ... FOR SHARE: a concurrent
// change to the row (its scope moving) waits for this transaction.
func (t *pgTx) Share(ctx context.Context, table, key string) (connector.Row, bool, error) {
	return t.read(ctx, table, key, "FOR SHARE")
}

func (t *pgTx) read(ctx context.Context, table, key, lock string) (connector.Row, bool, error) {
	info := t.r.tables[table]
	cols := t.r.Columns(table)
	where, args, err := t.keyWhere(info, key, 0)
	if err != nil {
		return connector.Row{}, false, err
	}
	q := "SELECT " + t.r.textList(table, cols, "") + " FROM " + t.r.qualified(table) + " WHERE " + where + " " + lock
	rows, err := t.tx.QueryContext(ctx, q, args...)
	if err != nil {
		return connector.Row{}, false, redact(err)
	}
	got, err := t.r.scanRows(rows, table, cols, info, 1)
	rows.Close()
	if err != nil || len(got) == 0 {
		return connector.Row{}, false, err
	}
	return got[0], true, nil
}

// EntryAny implements connector.Tx: the row's entry in since_changes, read
// in this transaction.
func (t *pgTx) EntryAny(ctx context.Context, table, key string) (changes.Entry, bool, error) {
	e, ok, err := entryAny(ctx, t.tx, table, key)
	if err != nil {
		return changes.Entry{}, false, storeErr(err)
	}
	return e, ok, nil
}

// Insert implements connector.Tx.
func (t *pgTx) Insert(ctx context.Context, table string, values map[string]any) (connector.Row, error) {
	info := t.r.tables[table]
	cols := t.r.Columns(table)
	names := make([]string, 0, len(values))
	for c := range values {
		names = append(names, c)
	}
	sortStrings(names)
	ph := make([]string, len(names))
	args := make([]any, len(names))
	for i, c := range names {
		ph[i] = fmt.Sprintf("$%d", i+1)
		args[i] = toParam(values[c], info.Columns[c])
	}
	q := "INSERT INTO " + t.r.qualified(table) + " (" + strings.Join(quoteAll(names, ""), ", ") + ") VALUES (" +
		strings.Join(ph, ", ") + ") RETURNING " + t.r.textList(table, cols, "")
	return t.returning(ctx, q, args, table, cols, info)
}

// Update implements connector.Tx.
func (t *pgTx) Update(ctx context.Context, table, key string, set map[string]any) (connector.Row, error) {
	info := t.r.tables[table]
	cols := t.r.Columns(table)
	names := make([]string, 0, len(set))
	for c := range set {
		names = append(names, c)
	}
	sortStrings(names)
	assigns := make([]string, len(names))
	args := make([]any, 0, len(names)+len(info.PrimaryKey))
	for i, c := range names {
		args = append(args, toParam(set[c], info.Columns[c]))
		assigns[i] = fmt.Sprintf("%s = $%d", pq.QuoteIdentifier(c), len(args))
	}
	where, kargs, err := t.keyWhere(info, key, len(args))
	if err != nil {
		return connector.Row{}, err
	}
	args = append(args, kargs...)
	q := "UPDATE " + t.r.qualified(table) + " SET " + strings.Join(assigns, ", ") + " WHERE " + where +
		" RETURNING " + t.r.textList(table, cols, "")
	return t.returning(ctx, q, args, table, cols, info)
}

func (t *pgTx) returning(ctx context.Context, q string, args []any, table string, cols []string, info config.TableInfo) (connector.Row, error) {
	rows, err := t.tx.QueryContext(ctx, q, args...)
	if err != nil {
		return connector.Row{}, classify(err)
	}
	got, err := t.r.scanRows(rows, table, cols, info, 1)
	rows.Close()
	if err != nil {
		return connector.Row{}, classify(err)
	}
	if len(got) == 0 {
		return connector.Row{}, connector.SkippedError
	}
	return got[0], nil
}

// toParam turns a JSON-decoded client value into a driver parameter for
// the column. JSON objects and arrays go to json/jsonb as text; times are
// passed through; everything else lib/pq handles.
func toParam(v any, col config.Column) any {
	switch x := v.(type) {
	case nil:
		return nil
	case map[string]any, []any:
		b, _ := json.Marshal(x)
		return string(b)
	case json.Number:
		return string(x)
	case float64:
		// lib/pq would print an infinity as "+Inf", which Postgres
		// does not read.
		return pgtext.FloatText(x)
	case version.Date:
		return x.String()
	case time.Time:
		return x
	case []byte:
		return x
	case string:
		return x
	}
	return v
}

// classify turns a Postgres integrity violation into ConstraintError and
// redacts anything else.
func classify(err error) error {
	if err == nil {
		return nil
	}
	var pe *pq.Error
	if errors.As(err, &pe) {
		if r := pgRefusal(string(pe.Code), pe.Message, pe.Constraint, pe.Where); r != nil {
			return r
		}
	}
	return redact(err)
}

var _ connector.Writer = (*Reader)(nil)
var _ = version.Of
