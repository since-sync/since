package sqlserver

// Push's transactions (docs/design/sqlserver.md section 8): one
// READ COMMITTED transaction per push, with explicit locks where it
// matters, a savepoint around each write, and the connector's error
// classes (errors.go) on everything the database says.
//
//   - Lock reads the rows with UPDLOCK, HOLDLOCK: an update lock on each
//     row found, held to the end, and a key-range lock on each key not
//     found, so a concurrent insert of that key waits (8.2).
//   - Share reads with HOLDLOCK: shared locks held to the end, so an
//     application transaction that moves or deletes a parent waits for the
//     push (8.3).
//   - Apply runs each write after SAVE TRANSACTION, and rolls back to it
//     when the database refuses the write, so the others stand. A refusal
//     that dooms the transaction (XACT_STATE() is -1) is a
//     connector.WriteAbortedError, which the engine handles as it does for
//     MongoDB.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
)

const (
	lockHint  = "UPDLOCK, HOLDLOCK, ROWLOCK"
	shareHint = "HOLDLOCK, ROWLOCK"
)

// errSkipped is a write that changed no row.
var errSkipped = errors.New("the write changed no row")

// badKey is a key text the database never saw: one that cannot be a key of
// the table. It is a refusal of the change.
type badKey struct{ err error }

func (e badKey) Error() string { return e.err.Error() }
func (e badKey) Unwrap() error { return e.err }

// doomed is a refusal after which the transaction cannot go on.
type doomed struct{ err error }

func (e doomed) Error() string { return e.err.Error() }
func (e doomed) Unwrap() error { return e.err }

// pushTx is one push's transaction.
type pushTx struct {
	c        *Connector
	tx       *sql.Tx
	deadline time.Time
	// base is the context Begin was called with, without its
	// cancellation, for Tx.Commit and Tx.Rollback, which take none.
	base  context.Context
	saves int
	done  bool
}

func (c *Connector) startPush(ctx context.Context) (*pushTx, error) {
	limit := c.cfg.Push.Transaction()
	if limit <= 0 {
		limit = config.DefaultPushTransactionSeconds * time.Second
	}
	lockWait := ms(c.cfg.Push.LockTimeout())
	if c.cfg.Push.LockTimeoutSeconds <= 0 {
		lockWait = ms(config.DefaultPushLockTimeoutSeconds * time.Second)
	}
	deadline := time.Now().Add(limit)
	dctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	// XACT_ABORT stays off: a refused write rolls back to its savepoint
	// and the transaction goes on. A push is the victim of any deadlock
	// with the application, since it is retried and the application's
	// transaction may not be (design 8.1).
	tx, err := beginTx(dctx, c.app, sql.LevelReadCommitted, lockWait, false)
	if err != nil {
		return nil, classify(err)
	}
	if _, err := tx.ExecContext(dctx, "SET DEADLOCK_PRIORITY LOW;"); err != nil {
		tx.Rollback()
		return nil, classify(err)
	}
	return &pushTx{c: c, tx: tx, deadline: deadline, base: context.WithoutCancel(ctx)}, nil
}

// op is ctx under the push's deadline.
func (t *pushTx) op(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, t.deadline)
}

// read reads the rows of keys under hint, by key.
func (t *pushTx) read(ctx context.Context, table string, keys []string, hint string) (map[string]connector.Row, error) {
	m, err := t.c.meta(table)
	if err != nil {
		return nil, err
	}
	out := make(map[string]connector.Row, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	octx, cancel := t.op(ctx)
	defer cancel()
	rows, err := m.selectKeys(octx, t.tx, keys, hint)
	if err != nil {
		var re *readError
		if errors.As(err, &re) {
			return nil, fmt.Errorf("reading rows: %w", re.err)
		}
		return nil, classify(err)
	}
	for _, r := range rows {
		out[r.Key] = r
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
	list, err := queryEntries(octx, t.tx, "WITH e AS (SELECT "+rawColumns+
		", ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY deleted, position DESC) AS rn FROM "+keyRows("@ids", sqlval.MaxKeyBytes)+
		" JOIN "+qualifiedTable+" AS c WITH (FORCESEEK) ON c.source_table = @t AND c.doc_id = k.d"+
		") SELECT "+entryColumns+" FROM e WHERE rn = 1"+seekByKey,
		sqlNamed("t", vb(table)), sqlNamed("ids", hexList(keys)))
	if err != nil {
		return nil, classify(err)
	}
	for _, e := range list {
		out[e.DocID] = e
	}
	return out, nil
}

func sqlNamed(name string, v any) sql.NamedArg { return sql.Named(name, v) }

// errUnrepresentable is the error a write raises, before it changes
// anything, when a pushed text has a character its code page column cannot
// hold. Its message is the index of the column in the write's columns.
const errUnrepresentable = 50601

// columnParams renders the assignments of values as sqlval.ValueExpr
// expressions, in column order, with their parameters starting at @p0.
// guard is the statement that must run before the write in the same batch:
// it raises errUnrepresentable for the first text value its code page
// column cannot hold exactly, which SQL Server would otherwise store with
// '?' or a look-alike in its place (design 7.3).
func (m *tableMeta) columnParams(info config.TableInfo, values map[string]any) (cols, exprs []string, args []any, guard string, err error) {
	cols = make([]string, 0, len(values))
	for name := range values {
		cols = append(cols, name)
	}
	slices.Sort(cols)
	var g strings.Builder
	for i, name := range cols {
		col, ok := info.Columns[name]
		if !ok {
			return nil, nil, nil, "", badKey{&connector.ConstraintError{Constraint: "column", Detail: fmt.Sprintf("column %s does not exist", name), LogDetail: "an unknown column"}}
		}
		p, err := sqlval.Param(values[name], col)
		if err != nil {
			return nil, nil, nil, "", badKey{&connector.ConstraintError{Constraint: "22P02", Detail: fmt.Sprintf("column %s: %v", name, err), LogDetail: "a value that does not convert to " + col.Type}}
		}
		ref := "@p" + strconv.Itoa(i)
		if _, text := p.(string); text && sqlval.CodePage(col.Type) {
			g.WriteString("IF NOT (" + sqlval.Fits(ref, "varchar(max)", col.Collation) + ") THROW " +
				strconv.Itoa(errUnrepresentable) + ", N'" + strconv.Itoa(i) + "', 1;\n")
		}
		exprs = append(exprs, sqlval.ValueExpr(ref, col.Type, col.Collation))
		args = append(args, sql.Named("p"+strconv.Itoa(i), p))
	}
	return cols, exprs, args, g.String(), nil
}

// unrepresentable is the refusal of a write whose guard raised
// errUnrepresentable: it names the column and its collation, never the
// value.
func unrepresentable(err error, cols []string, info config.TableInfo) error {
	var me mssql.Error
	if !errors.As(err, &me) {
		return err
	}
	name := "a text column"
	coll := ""
	if i, perr := strconv.Atoi(me.Message); perr == nil && i >= 0 && i < len(cols) {
		name = "column " + cols[i]
		coll = info.Columns[cols[i]].Collation
	}
	detail := fmt.Sprintf("%s: the text has a character the column's code page (collation %s) cannot hold; SQL Server would store it changed, so the change is refused. Store such text in an nvarchar column or a UTF-8 collation", name, coll)
	return &dbError{state: "22P02", msg: "SQL Server: " + name + " cannot hold a pushed character in its code page", err: &connector.ConstraintError{
		Constraint: "22P02", Detail: detail, LogDetail: name + ": a character the column's code page cannot hold"}}
}

// keyWhere is the condition that names the row of key, with its parameters
// @k0, @k1, ...
func (m *tableMeta) keyWhere(key string) (string, []any, error) {
	vals, err := sqlval.SplitKey(key, m.keyTypes)
	if err != nil {
		return "", nil, badKey{&connector.ConstraintError{Constraint: "key", Detail: "the key does not fit the table's key columns", LogDetail: "a key that does not fit the key columns"}}
	}
	var parts []string
	var args []any
	for i, k := range m.keys {
		parts = append(parts, ctIdent(k)+" = "+m.keyArg(i, "@k"+strconv.Itoa(i)))
		args = append(args, sql.Named("k"+strconv.Itoa(i), vals[i]))
	}
	return strings.Join(parts, " AND "), args, nil
}

// refusal reports an error that says something about the change itself,
// not about the database's state: the push goes on without that change.
func refusal(err error) bool {
	var ce *connector.ConstraintError
	var pe *connector.PermissionError
	var po *connector.PolicyError
	return errors.As(err, &ce) || errors.As(err, &pe) || errors.As(err, &po)
}

// write performs one insert or update and returns the row as stored.
func (t *pushTx) write(ctx context.Context, w connector.Write) (connector.Row, error) {
	if err := sqlval.TableFits(w.Table); err != nil {
		return connector.Row{}, badKey{&connector.ConstraintError{Constraint: "malformed", Detail: err.Error(), LogDetail: "a table name since_changes cannot hold"}}
	}
	m, err := t.c.meta(w.Table)
	if err != nil {
		return connector.Row{}, err
	}
	info := t.c.tables[w.Table]
	if err := sqlval.WritableKey(w.Key); err != nil {
		return connector.Row{}, badKey{&connector.ConstraintError{Constraint: "malformed", Detail: err.Error(), LogDetail: "a key the table cannot hold"}}
	}
	cols, exprs, args, guard, err := m.columnParams(info, w.Values)
	if err != nil {
		return connector.Row{}, err
	}
	var stmt string
	if w.Insert {
		if len(cols) == 0 {
			stmt = "INSERT INTO " + m.ident + " DEFAULT VALUES"
		} else {
			quoted := make([]string, len(cols))
			for i, c := range cols {
				quoted[i] = ctIdent(c)
			}
			stmt = "INSERT INTO " + m.ident + " (" + strings.Join(quoted, ", ") + ") VALUES (" + strings.Join(exprs, ", ") + ")"
		}
	} else if len(cols) > 0 {
		where, kargs, err := m.keyWhere(w.Key)
		if err != nil {
			return connector.Row{}, err
		}
		sets := make([]string, len(cols))
		for i, c := range cols {
			sets[i] = ctIdent(c) + " = " + exprs[i]
		}
		stmt = "UPDATE " + m.ident + " SET " + strings.Join(sets, ", ") + " WHERE " + where
		args = append(args, kargs...)
	}

	octx, cancel := t.op(ctx)
	defer cancel()
	t.saves++
	save := "w" + strconv.Itoa(t.saves)
	if _, err := t.tx.ExecContext(octx, "SAVE TRANSACTION "+save+";"); err != nil {
		return connector.Row{}, classify(err)
	}
	if stmt != "" {
		res, err := t.tx.ExecContext(octx, guard+stmt, args...)
		if err != nil {
			if errorNumber(err) == errUnrepresentable {
				return connector.Row{}, t.refused(octx, save, unrepresentable(err, cols, info))
			}
			return connector.Row{}, t.refused(octx, save, classify(err))
		}
		if n, err := res.RowsAffected(); err == nil && n == 0 {
			// An INSTEAD OF trigger or a row-level security filter
			// predicate swallowed it.
			return connector.Row{}, errSkipped
		}
	}
	rows, err := m.selectKeys(octx, t.tx, []string{w.Key}, "")
	if err != nil {
		var re *readError
		if errors.As(err, &re) {
			return connector.Row{}, fmt.Errorf("reading the row back: %w", re.err)
		}
		return connector.Row{}, t.refused(octx, save, classify(err))
	}
	if len(rows) == 0 {
		return connector.Row{}, errSkipped
	}
	return rows[0], nil
}

// refused is what a failed write means. A refusal rolls back to the
// write's savepoint, which leaves the transaction usable; when the
// refusal doomed the transaction there is nothing to roll back to.
func (t *pushTx) refused(ctx context.Context, save string, err error) error {
	if !refusal(err) {
		return err
	}
	var state int
	if t.tx.QueryRowContext(ctx, "SELECT XACT_STATE()").Scan(&state) != nil || state != 1 {
		return doomed{err}
	}
	if _, rerr := t.tx.ExecContext(ctx, "ROLLBACK TRANSACTION "+save+";"); rerr != nil {
		return doomed{err}
	}
	return err
}

// commit ends the transaction. A lost connection during the commit leaves
// the outcome unknown; the error carries no SQLSTATE, and the engine
// answers it as unavailable, which the device sends again safely.
func (t *pushTx) commit() error {
	if t.done {
		return errors.New("the push transaction has ended")
	}
	t.done = true
	if err := t.tx.Commit(); err != nil {
		return classify(err)
	}
	t.c.wake()
	return nil
}

func (t *pushTx) rollback() error {
	if t.done {
		return nil
	}
	t.done = true
	if err := t.tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return classify(err)
	}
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

// Lock implements connector.Batch.
func (b *pushBatch) Lock(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	return b.t.read(ctx, table, keys, lockHint)
}

// Share implements connector.Batch.
func (b *pushBatch) Share(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	return b.t.read(ctx, table, keys, shareHint)
}

// Entries implements connector.Batch.
func (b *pushBatch) Entries(ctx context.Context, table string, keys []string) (map[string]changes.Entry, error) {
	return b.t.entries(ctx, table, keys)
}

// Apply implements connector.Batch: the writes in order, each in its own
// savepoint.
func (b *pushBatch) Apply(ctx context.Context, writes []connector.Write) ([]connector.WriteResult, error) {
	out := make([]connector.WriteResult, len(writes))
	for i, w := range writes {
		row, err := b.t.write(ctx, w)
		var (
			bad badKey
			dm  doomed
		)
		switch {
		case err == nil:
			out[i].Row = row
		case errors.Is(err, errSkipped):
			out[i].Err = connector.SkippedError
		case errors.As(err, &bad):
			out[i].Err = bad.err
		case errors.As(err, &dm):
			return nil, &connector.WriteAbortedError{Index: i, Err: dm.err}
		case refusal(err):
			out[i].Err = err
		default:
			return nil, err
		}
	}
	return out, nil
}

// Commit implements connector.Batch.
func (b *pushBatch) Commit(context.Context) error { return b.t.commit() }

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

func (p *pushOne) one(ctx context.Context, table, key, hint string) (connector.Row, bool, error) {
	rows, err := p.t.read(ctx, table, []string{key}, hint)
	if err != nil {
		return connector.Row{}, false, err
	}
	r, ok := rows[key]
	return r, ok, nil
}

// Get implements connector.Tx.
func (p *pushOne) Get(ctx context.Context, table, key string) (connector.Row, bool, error) {
	return p.one(ctx, table, key, lockHint)
}

// Share implements connector.Tx.
func (p *pushOne) Share(ctx context.Context, table, key string) (connector.Row, bool, error) {
	return p.one(ctx, table, key, shareHint)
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
	var (
		bad badKey
		dm  doomed
	)
	switch {
	case errors.Is(err, errSkipped):
		return connector.Row{}, connector.SkippedError
	case errors.As(err, &bad):
		return connector.Row{}, bad.err
	case errors.As(err, &dm):
		return connector.Row{}, dm.err
	}
	return row, err
}

// Insert implements connector.Tx. values carries the key columns; the key
// text is made from them.
func (p *pushOne) Insert(ctx context.Context, table string, values map[string]any) (connector.Row, error) {
	m, err := p.t.c.meta(table)
	if err != nil {
		return connector.Row{}, err
	}
	keyVals := make([]any, len(m.keys))
	for i, k := range m.keys {
		keyVals[i] = values[k]
	}
	key, err := sqlval.JoinKey(keyVals, m.keyTypes)
	if err != nil {
		return connector.Row{}, &connector.ConstraintError{Constraint: "key", Detail: "the key columns do not make a key of the table", LogDetail: "a key that does not fit the key columns"}
	}
	return p.apply(ctx, connector.Write{Table: table, Key: key, Insert: true, Values: values})
}

// Update implements connector.Tx.
func (p *pushOne) Update(ctx context.Context, table, key string, set map[string]any) (connector.Row, error) {
	return p.apply(ctx, connector.Write{Table: table, Key: key, Values: set})
}

// Commit implements connector.Tx.
func (p *pushOne) Commit() error { return p.t.commit() }

// Rollback implements connector.Tx.
func (p *pushOne) Rollback() error { return p.t.rollback() }
