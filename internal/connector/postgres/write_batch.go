package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
	"github.com/since-sync/since/internal/version"
)

// A push runs on one pgconn connection in one transaction. Rows are read
// and returned in text format and decoded with pgtext, as the feed and
// pull decode them, so a row's version is byte for byte the version pull
// and the feed compute.

// BeginBatch implements connector.BatchWriter.
func (r *Reader) BeginBatch(ctx context.Context) (connector.Batch, error) {
	pc, err := r.cat.pushConn(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := pc.Exec(ctx, r.beginSQL(pushServerMajor(pc))).ReadAll(); err != nil {
		r.cat.releasePush(pc, false)
		return nil, redact(err)
	}
	if a, ok := connector.ActorFrom(ctx); ok {
		rr := pc.ExecParams(ctx, actorSQL, [][]byte{[]byte(a.Subject), []byte(a.Device), []byte(a.DeviceSource)}, nil, nil, nil).Read()
		if rr.Err != nil {
			pc.Exec(ctx, "ROLLBACK").ReadAll()
			r.cat.releasePush(pc, false)
			return nil, redact(rr.Err)
		}
	}
	return &pgBatch{r: r, pc: pc}, nil
}

// beginSQL opens the push transaction with its limits (push.lockTimeoutSeconds
// as lock_timeout, push.transactionSeconds as statement_timeout, and, on
// Postgres 17 and later, as transaction_timeout too). SET LOCAL: they end
// with the transaction, and a connection returned to the pool carries
// nothing over. One round trip.
func (r *Reader) beginSQL(major int) string {
	lock, transaction := r.pushLimits()
	return pushBeginSQL(lock, transaction, major)
}

// pushLimits are the lock wait and the transaction time the push
// transaction is held to.
func (r *Reader) pushLimits() (lock, transaction time.Duration) {
	p := config.Push{}
	if r.cat != nil && r.cat.cfg != nil {
		p = r.cat.cfg.Push
	} else if r.cfg != nil {
		p = r.cfg.Push
	}
	lock, transaction = p.LockTimeout(), p.Transaction()
	if lock <= 0 {
		lock = config.DefaultPushLockTimeoutSeconds * time.Second
	}
	if transaction <= 0 {
		transaction = config.DefaultPushTransactionSeconds * time.Second
	}
	return lock, transaction
}

func pushBeginSQL(lock, transaction time.Duration, major int) string {
	q := fmt.Sprintf("BEGIN; SET LOCAL lock_timeout = %d; SET LOCAL statement_timeout = %d", lock.Milliseconds(), transaction.Milliseconds())
	if major >= 17 {
		q += fmt.Sprintf("; SET LOCAL transaction_timeout = %d", transaction.Milliseconds())
	}
	return q
}

// pushServerMajor is the major version of the server a connection talks
// to, 0 when it did not say.
func pushServerMajor(pc *pgconn.PgConn) int {
	v := pc.ParameterStatus("server_version")
	n := 0
	for _, c := range v {
		if c < '0' || c > '9' {
			break
		}
		n = n*10 + int(c-'0')
	}
	return n
}

// actorSQL makes the push's actor visible to triggers for the rest of the
// transaction only (is_local true): current_setting('since.sub', true),
// 'since.device' and 'since.device_source'. A connection returned to the
// pool carries nothing over.
const actorSQL = `SELECT set_config('since.sub', $1, true), set_config('since.device', $2, true), set_config('since.device_source', $3, true)`

type pgBatch struct {
	r    *Reader
	pc   *pgconn.PgConn
	done bool
	bad  bool
}

func (b *pgBatch) Commit(ctx context.Context) error {
	if b.done {
		return errors.New("batch already finished")
	}
	b.done = true
	_, err := b.pc.Exec(ctx, "COMMIT").ReadAll()
	b.r.cat.releasePush(b.pc, err == nil && !b.bad)
	return redact(err)
}

func (b *pgBatch) Rollback(ctx context.Context) error {
	if b.done {
		return nil
	}
	b.done = true
	_, err := b.pc.Exec(ctx, "ROLLBACK").ReadAll()
	b.r.cat.releasePush(b.pc, err == nil && !b.bad)
	return redact(err)
}

// failed notes a statement error. A refusal the server answered as an ERROR
// (a lock timeout, a deadlock, a cancelled statement) leaves the connection
// healthy once the transaction is rolled back, so it goes back to the pool;
// any other failure (the connection itself, a FATAL) closes it.
func (b *pgBatch) failed(err error) {
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || (pe.SeverityUnlocalized != "ERROR" && pe.Severity != "ERROR") {
		b.bad = true
	}
}

// Lock implements connector.Batch: one SELECT ... FOR UPDATE for every key
// of the table, in key order.
func (b *pgBatch) Lock(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	return b.read(ctx, table, keys, "FOR UPDATE")
}

// Share implements connector.Batch with FOR SHARE: a concurrent change to
// the row (its scope moving) waits for this push to finish, and pushes
// sharing a parent do not wait for each other.
func (b *pgBatch) Share(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	return b.read(ctx, table, keys, "FOR SHARE")
}

func (b *pgBatch) read(ctx context.Context, table string, keys []string, lock string) (map[string]connector.Row, error) {
	info := b.r.tables[table]
	cols := b.r.Columns(table)
	pk := pq.QuoteIdentifier(info.PrimaryKey[0])
	keyType := info.Columns[info.PrimaryKey[0]].Type
	if keyType == "" {
		keyType = "uuid"
	}
	sorted := append([]string(nil), keys...)
	sort.Strings(sorted)
	q := "SELECT " + strings.Join(quoteAll(cols, ""), ", ") + " FROM " + b.r.qualified(table) +
		" WHERE " + pk + " = ANY($1::" + keyType + "[]) ORDER BY " + pk + " " + lock
	quoted := make([]string, len(sorted))
	for i, k := range sorted {
		quoted[i] = `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(k) + `"`
	}
	arr := []byte("{" + strings.Join(quoted, ",") + "}")
	res := b.pc.ExecParams(ctx, q, [][]byte{arr}, nil, nil, nil).Read()
	if res.Err != nil {
		b.failed(res.Err)
		return nil, redact(res.Err)
	}
	out := make(map[string]connector.Row, len(res.Rows))
	for _, raw := range res.Rows {
		row := b.decodeRow(table, cols, info, raw)
		out[row.Key] = row
	}
	return out, nil
}

// Entries implements connector.Batch: one read of since_changes for every
// key, in this transaction, with the store's own query (entryAnyQuery)
// except that changed_at comes as microseconds since the epoch, which reads
// the same whatever the session's DateStyle.
func (b *pgBatch) Entries(ctx context.Context, table string, keys []string) (map[string]changes.Entry, error) {
	out := make(map[string]changes.Entry, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	arr, err := pq.StringArray(keys).Value()
	if err != nil {
		return nil, err
	}
	res := b.pc.ExecParams(ctx, entriesTextQuery, [][]byte{[]byte(table), []byte(arr.(string))}, nil, nil, nil).Read()
	if res.Err != nil {
		b.bad = true
		var pe *pgconn.PgError
		if errors.As(res.Err, &pe) && (pe.Code == "42P01" || pe.Code == "3F000") {
			return nil, changes.ErrNotSetUp
		}
		return nil, redact(res.Err)
	}
	for _, raw := range res.Rows {
		e, err := textEntry(raw)
		if err != nil {
			b.bad = true
			return nil, err
		}
		out[e.DocID] = e
	}
	return out, nil
}

var entriesTextQuery = `SELECT DISTINCT ON (doc_id) source_table, doc_id, scope, version, coalesce(edits, 0), coalesce(position, 0), coalesce(txn, 0),
	(extract(epoch FROM changed_at) * 1000000)::bigint, parent, deleted` + entryAnyFrom

// textEntry reads a row of entriesTextQuery in text format.
func textEntry(raw [][]byte) (changes.Entry, error) {
	if len(raw) != 10 {
		return changes.Entry{}, fmt.Errorf("since_changes entry has %d columns, want 10", len(raw))
	}
	e := changes.Entry{SourceTable: string(raw[0]), DocID: string(raw[1]), Scope: string(raw[2]), Deleted: string(raw[9]) == "t"}
	if raw[3] != nil {
		v := string(raw[3])
		e.Version = &v
	}
	var err error
	for i, dst := range []*int64{&e.Edits, &e.Position, &e.Txn} {
		if *dst, err = strconv.ParseInt(string(raw[4+i]), 10, 64); err != nil {
			return changes.Entry{}, fmt.Errorf("since_changes entry: %w", err)
		}
	}
	if raw[7] != nil {
		us, err := strconv.ParseInt(string(raw[7]), 10, 64)
		if err != nil {
			return changes.Entry{}, fmt.Errorf("since_changes entry: %w", err)
		}
		e.ChangedAt = time.UnixMicro(us).UTC()
	}
	if raw[8] != nil {
		p := string(raw[8])
		e.Parent = &p
	}
	return e, nil
}

// Apply implements connector.Batch. The writes go to the server as one
// pipeline: SAVEPOINT, the write, RELEASE, for each. When the database
// refuses a write it skips the rest of the pipeline, so the failed write
// is rolled back to its savepoint, recorded, and the remaining writes are
// sent again. The common case, no failure, is one round trip.
func (b *pgBatch) Apply(ctx context.Context, writes []connector.Write) ([]connector.WriteResult, error) {
	results := make([]connector.WriteResult, len(writes))
	start := 0
	for start < len(writes) {
		batch := &pgconn.Batch{}
		for _, w := range writes[start:] {
			q, params := b.writeSQL(w)
			batch.ExecParams("SAVEPOINT since_w", nil, nil, nil, nil)
			batch.ExecParams(q, params, nil, nil, nil)
			batch.ExecParams("RELEASE SAVEPOINT since_w", nil, nil, nil, nil)
		}
		mrr := b.pc.ExecBatch(ctx, batch)
		n := 0
		var stmtErr error
		for mrr.NextResult() {
			res := mrr.ResultReader().Read()
			if res.Err != nil {
				stmtErr = res.Err
				break
			}
			if n%3 == 1 {
				i := start + n/3
				w := writes[i]
				if len(res.Rows) != 1 {
					results[i].Err = connector.SkippedError
				} else {
					results[i].Row = b.decodeRow(w.Table, b.r.Columns(w.Table), b.r.tables[w.Table], res.Rows[0])
				}
			}
			n++
		}
		closeErr := mrr.Close()
		if stmtErr == nil {
			stmtErr = closeErr
		}
		if stmtErr == nil {
			return results, nil
		}
		var pe *pgconn.PgError
		if !errors.As(stmtErr, &pe) || n%3 != 1 {
			// Not a refusal of one write: the connection or the
			// transaction itself is broken.
			b.bad = true
			return nil, redact(stmtErr)
		}
		failed := start + n/3
		results[failed].Err = classifyPg(pe)
		if _, err := b.pc.Exec(ctx, "ROLLBACK TO SAVEPOINT since_w").ReadAll(); err != nil {
			b.bad = true
			return nil, redact(err)
		}
		start = failed + 1
	}
	return results, nil
}

// writeSQL renders one write with text parameters.
func (b *pgBatch) writeSQL(w connector.Write) (string, [][]byte) {
	info := b.r.tables[w.Table]
	cols := b.r.Columns(w.Table)
	names := make([]string, 0, len(w.Values))
	for c := range w.Values {
		names = append(names, c)
	}
	sort.Strings(names)
	params := make([][]byte, 0, len(names)+1)
	returning := " RETURNING " + strings.Join(quoteAll(cols, ""), ", ")
	if w.Insert {
		ph := make([]string, len(names))
		for i, c := range names {
			params = append(params, textParam(w.Values[c], info.Columns[c]))
			ph[i] = fmt.Sprintf("$%d", i+1)
		}
		return "INSERT INTO " + b.r.qualified(w.Table) + " (" + strings.Join(quoteAll(names, ""), ", ") +
			") VALUES (" + strings.Join(ph, ", ") + ")" + returning, params
	}
	assigns := make([]string, len(names))
	for i, c := range names {
		params = append(params, textParam(w.Values[c], info.Columns[c]))
		assigns[i] = fmt.Sprintf("%s = $%d", pq.QuoteIdentifier(c), i+1)
	}
	params = append(params, []byte(w.Key))
	return "UPDATE " + b.r.qualified(w.Table) + " SET " + strings.Join(assigns, ", ") +
		fmt.Sprintf(" WHERE %s = $%d", pq.QuoteIdentifier(info.PrimaryKey[0]), len(params)) + returning, params
}

func (b *pgBatch) decodeRow(table string, cols []string, info config.TableInfo, raw [][]byte) connector.Row {
	vals := make(version.Row, len(cols))
	for i, c := range cols {
		vals[c] = pgtext.Decode(raw[i], raw[i] == nil, info.Columns[c])
	}
	return connector.Row{Table: table, Key: asText(vals[info.PrimaryKey[0]]), Values: vals, Version: version.Of(vals)}
}

// textParam renders a JSON-decoded client value in Postgres text input
// form for its column; nil is SQL NULL.
func textParam(v any, col config.Column) []byte {
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		return []byte(x)
	case json.Number:
		return []byte(string(x))
	case bool:
		return []byte(strconv.FormatBool(x))
	case float64:
		return []byte(pgtext.FloatText(x))
	case int:
		return []byte(strconv.Itoa(x))
	case int64:
		return []byte(strconv.FormatInt(x, 10))
	case time.Time:
		return []byte(x.Format(time.RFC3339Nano))
	case []byte:
		return []byte(`\x` + hex.EncodeToString(x))
	case map[string]any, []any:
		j, _ := json.Marshal(x)
		return j
	}
	return []byte(fmt.Sprint(v))
}

// classifyPg turns a refused write into a ConstraintError, redacting the
// value a unique violation would otherwise echo.
func classifyPg(pe *pgconn.PgError) error {
	if err := pgRefusal(pe.Code, pe.Message, pe.ConstraintName, pe.Where); err != nil {
		return err
	}
	return redact(pe)
}

var _ connector.BatchWriter = (*Reader)(nil)
