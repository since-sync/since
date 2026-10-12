// Package engine ties feed consumption, the journal, scope matching, and
// push processing together. It is database-agnostic and talks to the
// source only through a connector.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// Mutation is one client change, as the push contract defines it.
type Mutation struct {
	ID    string         `json:"id"`
	Table string         `json:"table"`
	Op    string         `json:"op"`
	Key   map[string]any `json:"key"`
	Base  *string        `json:"base"`
	// Set holds the changed columns and their new values.
	Set map[string]any `json:"set,omitempty"`
	// Prev holds, for each column in Set, the value the client saw before
	// its change. It is what makes field-level merge exact: a column whose
	// current value still equals Prev was changed only by the client.
	// A column in Set without a Prev entry is treated as a collision.
	Prev map[string]any `json:"prev,omitempty"`
}

// Status is a per-mutation outcome.
type Status string

const (
	Applied  Status = "applied"
	Merged   Status = "merged"
	Conflict Status = "conflict"
	Rejected Status = "rejected"
	Gone     Status = "gone"
)

// Reason explains a rejection.
type Reason string

const (
	ReasonScope      Reason = "scope"
	ReasonReadOnly   Reason = "read-only"
	ReasonConstraint Reason = "constraint"
	ReasonExcluded   Reason = "excluded"
	ReasonMalformed  Reason = "malformed"
	ReasonTooMany    Reason = "too-many"
)

// FieldOutcome reports what happened to one colliding field.
type FieldOutcome struct {
	Field   string `json:"field"`
	Yours   any    `json:"yours"`
	Current any    `json:"current"`
	Rule    string `json:"rule,omitempty"`
}

// Result is a per-mutation result.
type Result struct {
	ID         string         `json:"id"`
	Status     Status         `json:"status"`
	Version    string         `json:"version,omitempty"`
	Applied    []string       `json:"applied,omitempty"`
	Overridden []FieldOutcome `json:"overridden,omitempty"`
	Current    map[string]any `json:"current,omitempty"`
	Diff       []FieldOutcome `json:"diff,omitempty"`
	Reason     Reason         `json:"reason,omitempty"`
	Detail     string         `json:"detail,omitempty"`
	// Missed lists the journal sequences for this row after the client's
	// cursor, so a client can see it was behind before it even pulls.
	Missed []uint64 `json:"missed,omitempty"`
}

// Pusher applies mutations.
type Pusher struct {
	cfg     *config.Config
	tables  map[string]config.TableInfo
	writer  connector.Writer
	reader  connector.Reader
	journal journal.Store
	// MaxMutations caps one request. Default 500.
	MaxMutations int

	retryMu sync.Mutex
	retries map[string]retryEntry
	// RetryTTL bounds how long a mutation's result is remembered. Default 10m.
	RetryTTL time.Duration
}

type retryEntry struct {
	result Result
	at     time.Time
}

// NewPusher builds a Pusher. tables is the catalog's view, for primary keys
// and column types.
func NewPusher(cfg *config.Config, tables map[string]config.TableInfo, w connector.Writer, r connector.Reader, j journal.Store) *Pusher {
	return &Pusher{cfg: cfg, tables: tables, writer: w, reader: r, journal: j,
		MaxMutations: 500, retries: map[string]retryEntry{}, RetryTTL: 10 * time.Minute}
}

// Push applies the mutations in order, each in its own transaction, and
// returns one Result per mutation. client identifies the caller for retry
// detection (the token subject plus a device id, say); cursor is the
// client's pull cursor.
func (p *Pusher) Push(ctx context.Context, client string, set scope.Set, cursor uint64, muts []Mutation) []Result {
	out := make([]Result, 0, len(muts))
	for i, m := range muts {
		if i >= p.MaxMutations {
			out = append(out, Result{ID: m.ID, Status: Rejected, Reason: ReasonTooMany,
				Detail: fmt.Sprintf("over the limit of %d mutations per request", p.MaxMutations)})
			continue
		}
		out = append(out, p.one(ctx, client, set, cursor, m))
	}
	return out
}

func (p *Pusher) one(ctx context.Context, client string, set scope.Set, cursor uint64, m Mutation) Result {
	res := Result{ID: m.ID}

	// 1. Shape.
	t, ok := p.cfg.Tables[m.Table]
	if !ok {
		return reject(res, ReasonMalformed, fmt.Sprintf("table %q is not configured", m.Table))
	}
	info := p.tables[m.Table]
	if m.Op != "insert" && m.Op != "update" && m.Op != "delete" {
		return reject(res, ReasonMalformed, fmt.Sprintf("op %q is not insert, update or delete", m.Op))
	}
	key, err := keyString(info, m.Key)
	if err != nil {
		return reject(res, ReasonMalformed, err.Error())
	}
	if m.Op != "delete" && len(m.Set) == 0 {
		return reject(res, ReasonMalformed, "set is required and must not be empty")
	}
	if m.Base == nil && m.Op != "insert" {
		return reject(res, ReasonMalformed, "base is required; pull the row again if it was lost")
	}
	for col := range m.Set {
		if _, exists := info.Columns[col]; !exists && !info.ColumnsUnknown {
			return reject(res, ReasonMalformed, fmt.Sprintf("column %q does not exist", col))
		}
		if t.Excluded(col) {
			return reject(res, ReasonExcluded, fmt.Sprintf("column %q is excluded from sync", col))
		}
	}

	// 2. Writable.
	if !p.cfg.PushEnabled() || !t.IsWritable() {
		return reject(res, ReasonReadOnly, "table does not accept client writes")
	}

	// 3. Scope on the request.
	if m.Op == "insert" {
		if err := p.insertScope(t, set, m.Set); err != nil {
			return reject(res, ReasonScope, err.Error())
		}
	} else {
		for col := range m.Set {
			if t.UsesScopeColumn(col) {
				return reject(res, ReasonScope, fmt.Sprintf("scope column %q cannot be changed by a client", col))
			}
		}
		if fkCol, _, isFk := t.Fk(); isFk {
			if _, touched := m.Set[fkCol]; touched {
				return reject(res, ReasonScope, fmt.Sprintf("%q carries this row's scope and cannot be changed by a client", fkCol))
			}
		}
	}

	// 4. Retry.
	if r, ok := p.recall(client, m.ID); ok {
		return r
	}

	// 5. Journal staleness: what did this client miss on this row?
	if p.journal != nil {
		if entries, err := p.journal.Since(ctx, m.Table, key, cursor); err == nil {
			for _, e := range entries {
				res.Missed = append(res.Missed, e.Seq)
			}
		}
	}

	// 6–8. Transaction.
	result := p.apply(ctx, t, info, set, m, key, res)
	p.remember(client, m.ID, result)
	return result
}

func (p *Pusher) apply(ctx context.Context, t config.Table, info config.TableInfo, set scope.Set, m Mutation, key string, res Result) Result {
	tx, err := p.writer.Begin(ctx)
	if err != nil {
		return reject(res, ReasonConstraint, "database unavailable: "+err.Error())
	}
	defer tx.Rollback()

	current, exists, err := tx.Get(ctx, m.Table, key)
	if err != nil {
		return reject(res, ReasonConstraint, err.Error())
	}

	// The existing row's scope must match the token too; outside its scope
	// a row is indistinguishable from one that does not exist.
	if exists {
		inScope, err := p.rowInScope(t, set, current)
		if err != nil {
			return reject(res, ReasonConstraint, err.Error())
		}
		if !inScope {
			return reject(res, ReasonScope, "row is outside the token's scope")
		}
	}

	switch m.Op {
	case "insert":
		if exists {
			// The client's own earlier insert landed if the stored row has
			// the same content; anything else is someone else's row.
			if sameContent(current.Values, m.Set) {
				res.Status, res.Version = Applied, current.Version
				return res
			}
			return conflictResult(res, current, m, diffFields(current.Values, m.Set))
		}
		row, err := tx.Insert(ctx, m.Table, m.Set)
		if err != nil {
			return writeError(res, err)
		}
		if err := tx.Commit(); err != nil {
			return writeError(res, err)
		}
		res.Status, res.Version = Applied, row.Version
		return res

	case "delete":
		if !exists {
			res.Status = Gone
			return res
		}
		if !version.Equal(current.Version, *m.Base) && t.Resolution.OnDelete == config.UpdateWins {
			return conflictResult(res, current, m, nil)
		}
		if err := tx.Delete(ctx, m.Table, key); err != nil {
			return writeError(res, err)
		}
		if err := tx.Commit(); err != nil {
			return writeError(res, err)
		}
		res.Status = Applied
		return res
	}

	// update
	if !exists {
		res.Status = Gone
		return res
	}
	if version.Equal(current.Version, *m.Base) {
		row, err := tx.Update(ctx, m.Table, key, m.Set)
		if err != nil {
			return writeError(res, err)
		}
		if err := tx.Commit(); err != nil {
			return writeError(res, err)
		}
		res.Status, res.Version = Applied, row.Version
		res.Applied = sortedKeys(m.Set)
		return res
	}

	// The row moved. Merge column by column. Under the latest strategy the
	// side whose timestamp is later takes every column without a rule of
	// its own; the comparison happens once, here.
	clientNewer, strategyNote := false, ""
	if t.Resolution.Strategy == config.StrategyLatest {
		clientNewer, strategyNote = latest(t.Resolution.Timestamp, current.Values, m.Set)
	}
	write := map[string]any{}
	var applied []string
	var overridden, rejected []FieldOutcome
	for _, col := range sortedKeys(m.Set) {
		yours := m.Set[col]
		cur := current.Values[col]
		prev, hasPrev := m.Prev[col]
		if hasPrev && sameValue(cur, prev) {
			// Only the client changed this column.
			write[col] = yours
			applied = append(applied, col)
			continue
		}
		rule := t.RuleForWith(col, clientNewer)
		switch rule.Rule {
		case config.RuleClient:
			write[col] = yours
			applied = append(applied, col)
		case config.RuleServer:
			why := string(rule.Rule)
			if strategyNote != "" {
				why = strategyNote
			}
			overridden = append(overridden, FieldOutcome{Field: col, Yours: yours, Current: cur, Rule: why})
		case config.RuleAppend:
			sep := rule.Sep
			if sep == "" {
				sep = config.DefaultAppendSep
			}
			merged := strings.TrimRight(asString(cur), "\n") + sep + asString(yours)
			if asString(cur) == "" {
				merged = asString(yours)
			}
			write[col] = merged
			applied = append(applied, col)
		case config.RuleMax, config.RuleMin:
			winner, ok := pick(cur, yours, rule.Rule == config.RuleMax)
			if !ok {
				overridden = append(overridden, FieldOutcome{Field: col, Yours: yours, Current: cur, Rule: string(rule.Rule)})
				continue
			}
			if sameValue(winner, cur) {
				overridden = append(overridden, FieldOutcome{Field: col, Yours: yours, Current: cur, Rule: string(rule.Rule)})
			} else {
				write[col] = winner
				applied = append(applied, col)
			}
		case config.RuleSum:
			if !hasPrev {
				overridden = append(overridden, FieldOutcome{Field: col, Yours: yours, Current: cur, Rule: "sum (no prev)"})
				continue
			}
			sum, ok := addDelta(cur, yours, prev)
			if !ok {
				overridden = append(overridden, FieldOutcome{Field: col, Yours: yours, Current: cur, Rule: string(rule.Rule)})
				continue
			}
			write[col] = sum
			applied = append(applied, col)
		case config.RuleReject:
			rejected = append(rejected, FieldOutcome{Field: col, Yours: yours, Current: cur})
		}
	}
	if len(rejected) > 0 {
		return conflictResult(res, current, m, rejected)
	}
	if len(write) == 0 {
		// Every field went to the server; nothing to write, but the client
		// learns the current version and what it lost.
		res.Status, res.Version, res.Overridden = Merged, current.Version, overridden
		return res
	}
	row, err := tx.Update(ctx, m.Table, key, write)
	if err != nil {
		return writeError(res, err)
	}
	if err := tx.Commit(); err != nil {
		return writeError(res, err)
	}
	res.Status, res.Version, res.Applied, res.Overridden = Merged, row.Version, applied, overridden
	return res
}

// ---- helpers ----

// latest compares the timestamp column on the stored row and in the push.
// It returns whether the client's side is newer and, when the server keeps
// the row for a reason the client should see, a short note naming it.
// A missing or unreadable timestamp on either side keeps the server's row:
// the strategy trusts the column, and without it there is nothing to trust.
func latest(column string, current, set map[string]any) (clientNewer bool, note string) {
	cur, curOK := scope.Value(current, column)
	yours, yoursOK := scope.Value(set, column)
	if !yoursOK {
		return false, "latest (push carries no " + column + ")"
	}
	if !curOK {
		// The server row has no edit time; the client's is the only one.
		return true, ""
	}
	if after, ok := laterThan(yours, cur); ok {
		if after {
			return true, ""
		}
		return false, "latest (server " + column + " is later)"
	}
	return false, "latest (" + column + " is not comparable)"
}

// laterThan reports whether a is later than b, reading both as RFC 3339
// times or as numbers. Equal values are not later: the server keeps the row.
func laterThan(a, b string) (after bool, ok bool) {
	ta, errA := time.Parse(time.RFC3339Nano, a)
	tb, errB := time.Parse(time.RFC3339Nano, b)
	if errA == nil && errB == nil {
		return ta.After(tb), true
	}
	fa, okA := toFloat(a)
	fb, okB := toFloat(b)
	if okA && okB {
		return fa > fb, true
	}
	return false, false
}

func (p *Pusher) insertScope(t config.Table, set scope.Set, values map[string]any) error {
	if fkCol, parent, isFk := t.Fk(); isFk {
		v, ok := values[fkCol]
		if !ok || v == nil {
			return fmt.Errorf("%q is required: it carries the row's scope", fkCol)
		}
		ps, found, err := p.reader.ParentScope(parent, asString(v))
		if err != nil {
			return err
		}
		if !found || !scope.Matches(p.cfg.Tables[parent], set, scope.Row(ps)) {
			return fmt.Errorf("%s=%v is outside the token's scope", fkCol, v)
		}
		return nil
	}
	sr := scope.RowFrom(t, values)
	for _, col := range t.ScopeColumns() {
		v, ok := sr[col]
		if !ok {
			return fmt.Errorf("scope column %q is required on insert", col)
		}
		if v != set[col] {
			return fmt.Errorf("%s=%v is outside the token's scope", col, v)
		}
	}
	return nil
}

func (p *Pusher) rowInScope(t config.Table, set scope.Set, row connector.Row) (bool, error) {
	if fkCol, parent, isFk := t.Fk(); isFk {
		ps, found, err := p.reader.ParentScope(parent, asString(row.Values[fkCol]))
		if err != nil || !found {
			return false, err
		}
		return scope.Matches(p.cfg.Tables[parent], set, scope.Row(ps)), nil
	}
	return scope.Matches(t, set, scope.RowFrom(t, map[string]any(row.Values))), nil
}

func (p *Pusher) recall(client, id string) (Result, bool) {
	p.retryMu.Lock()
	defer p.retryMu.Unlock()
	e, ok := p.retries[client+"\x00"+id]
	if !ok || time.Since(e.at) > p.RetryTTL {
		return Result{}, false
	}
	return e.result, true
}

func (p *Pusher) remember(client, id string, r Result) {
	p.retryMu.Lock()
	defer p.retryMu.Unlock()
	now := time.Now()
	if len(p.retries) > 10000 {
		for k, e := range p.retries {
			if now.Sub(e.at) > p.RetryTTL {
				delete(p.retries, k)
			}
		}
	}
	p.retries[client+"\x00"+id] = retryEntry{result: r, at: now}
}

func keyString(info config.TableInfo, key map[string]any) (string, error) {
	if len(info.PrimaryKey) == 0 {
		return "", errors.New("table has no primary key")
	}
	parts := make([]string, len(info.PrimaryKey))
	for i, col := range info.PrimaryKey {
		v, ok := key[col]
		if !ok || v == nil {
			return "", fmt.Errorf("key is missing primary key column %q", col)
		}
		s := asString(v)
		if c, ok := info.Columns[col]; ok && c.Kind == config.KindUUID {
			canon, err := canonicalID(c.Type, s)
			if err != nil {
				return "", fmt.Errorf("primary key %q: %w", col, err)
			}
			s = canon
		}
		parts[i] = s
	}
	return connector.JoinKey(parts), nil
}

// canonicalID writes a client's identifier the way the database returns
// it, so the same row is the same key however the client spelled it: a
// UUID as lowercase 8-4-4-4-12 (braces, missing dashes and capitals
// accepted), an ObjectId as 24 lowercase hex digits.
func canonicalID(typ, s string) (string, error) {
	t := strings.ToLower(strings.TrimSpace(s))
	if typ == "objectId" {
		if len(t) != 24 || !isHex(t) {
			return "", fmt.Errorf("%q is not an ObjectId", s)
		}
		return t, nil
	}
	t = strings.TrimSuffix(strings.TrimPrefix(t, "{"), "}")
	t = strings.ReplaceAll(t, "-", "")
	if len(t) != 32 || !isHex(t) {
		return "", fmt.Errorf("%q is not a UUID", s)
	}
	return t[0:8] + "-" + t[8:12] + "-" + t[12:16] + "-" + t[16:20] + "-" + t[20:32], nil
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func reject(r Result, reason Reason, detail string) Result {
	r.Status, r.Reason, r.Detail = Rejected, reason, detail
	return r
}

func writeError(r Result, err error) Result {
	var ce *connector.ConstraintError
	if errors.As(err, &ce) {
		return reject(r, ReasonConstraint, ce.Detail)
	}
	return reject(r, ReasonConstraint, err.Error())
}

func conflictResult(r Result, current connector.Row, m Mutation, diff []FieldOutcome) Result {
	r.Status, r.Version, r.Current, r.Diff = Conflict, current.Version, map[string]any(current.Values), diff
	return r
}

func diffFields(current version.Row, set map[string]any) []FieldOutcome {
	var out []FieldOutcome
	for _, col := range sortedKeys(set) {
		if !sameValue(current[col], set[col]) {
			out = append(out, FieldOutcome{Field: col, Yours: set[col], Current: current[col]})
		}
	}
	return out
}

func sameContent(current version.Row, set map[string]any) bool {
	for col, v := range set {
		if !sameValue(current[col], v) {
			return false
		}
	}
	return true
}

func sameValue(a, b any) bool {
	return len(version.Diff(version.Row{"v": a}, version.Row{"v": b})) == 0
}

func asString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return string(x)
	case float64:
		if x == float64(int64(x)) {
			return fmt.Sprintf("%d", int64(x))
		}
		return fmt.Sprint(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprint(v)
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case string:
		var f float64
		_, err := fmt.Sscan(x, &f)
		return f, err == nil
	}
	return 0, false
}

func pick(cur, yours any, max bool) (any, bool) {
	if tc, ok := cur.(time.Time); ok {
		ty, err := time.Parse(time.RFC3339Nano, asString(yours))
		if err != nil {
			return nil, false
		}
		if (max && ty.After(tc)) || (!max && ty.Before(tc)) {
			return ty, true
		}
		return tc, true
	}
	fc, ok1 := toFloat(cur)
	fy, ok2 := toFloat(yours)
	if !ok1 || !ok2 {
		return nil, false
	}
	if (max && fy > fc) || (!max && fy < fc) {
		return yours, true
	}
	return cur, true
}

func addDelta(cur, yours, prev any) (any, bool) {
	fc, ok1 := toFloat(cur)
	fy, ok2 := toFloat(yours)
	fp, ok3 := toFloat(prev)
	if !ok1 || !ok2 || !ok3 {
		return nil, false
	}
	sum := fc + (fy - fp)
	if sum == float64(int64(sum)) {
		return json.Number(fmt.Sprintf("%d", int64(sum))), true
	}
	return json.Number(fmt.Sprint(sum)), true
}

func sortedKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}
