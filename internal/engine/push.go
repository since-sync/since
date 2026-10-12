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
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// PushChange is one row a device sends: the row's key and its values as the
// device has them, plus what the device last pulled. There is no
// operation and no client-made id. The server decides from the row and the
// journal whether this is a new row, an edit, a retry, or a row deleted on
// the server. Devices never delete through push: a row removed locally is
// local eviction, and a row meant to go away everywhere is soft-deleted,
// which syncs as an edit.
type PushChange struct {
	Table string         `json:"table"`
	Key   map[string]any `json:"key"`
	// Values holds the columns the device sends, often the whole row.
	// Columns whose value already equals the server's are no-ops.
	Values map[string]any `json:"values"`
	// Base is the version the device last pulled for this row. Absent for
	// a row the device created.
	Base *string `json:"base,omitempty"`
	// Prev holds the values the device last pulled, per column. It makes
	// column-level merge exact: a column whose current value still equals
	// Prev was changed only by the device. Without it, every column that
	// differs counts as changed on both sides.
	Prev map[string]any `json:"prev,omitempty"`
}

// Status is a per-change outcome.
type Status string

const (
	// Applied: the row now holds the device's values. Also returned when
	// nothing needed writing because the row already matched, which makes
	// a retried push harmless.
	Applied Status = "applied"
	// Merged: the row had moved; some of the device's values were written
	// and some resolved to the server's, listed in Overridden.
	Merged Status = "merged"
	// Conflict: nothing was written. Current and Diff say what the row
	// holds; the device rebases onto Version and decides.
	Conflict Status = "conflict"
	// Rejected: the change is not allowed; Reason says why.
	Rejected Status = "rejected"
	// Gone: the row was deleted on the server. The device drops its copy.
	Gone Status = "gone"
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

// FieldOutcome reports what happened to one colliding column.
type FieldOutcome struct {
	Field   string `json:"field"`
	Yours   any    `json:"yours"`
	Current any    `json:"current"`
	Rule    string `json:"rule,omitempty"`
}

// Result is the outcome of one change. Results come back in the order the
// changes were sent, and carry the table and key so they read on their own.
type Result struct {
	Table      string         `json:"table"`
	Key        map[string]any `json:"key"`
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

// Pusher applies changes.
type Pusher struct {
	cfg     *config.Config
	tables  map[string]config.TableInfo
	writer  connector.Writer
	reader  connector.Reader
	journal journal.Store
	// MaxChanges caps one request. Default 500.
	MaxChanges int
}

// NewPusher builds a Pusher. tables is the catalog's view, for primary keys
// and column types.
func NewPusher(cfg *config.Config, tables map[string]config.TableInfo, w connector.Writer, r connector.Reader, j journal.Store) *Pusher {
	return &Pusher{cfg: cfg, tables: tables, writer: w, reader: r, journal: j, MaxChanges: 500}
}

// Push applies the changes in order, each in its own transaction, and
// returns one Result per change. cursor is the client's pull cursor.
func (p *Pusher) Push(ctx context.Context, set scope.Set, cursor uint64, changes []PushChange) []Result {
	out := make([]Result, 0, len(changes))
	for i, c := range changes {
		if i >= p.MaxChanges {
			out = append(out, Result{Table: c.Table, Key: c.Key, Status: Rejected, Reason: ReasonTooMany,
				Detail: fmt.Sprintf("over the limit of %d changes per request", p.MaxChanges)})
			continue
		}
		out = append(out, p.one(ctx, set, cursor, c))
	}
	return out
}

func (p *Pusher) one(ctx context.Context, set scope.Set, cursor uint64, c PushChange) Result {
	res := Result{Table: c.Table, Key: c.Key}

	// 1. Shape.
	t, ok := p.cfg.Tables[c.Table]
	if !ok {
		return reject(res, ReasonMalformed, fmt.Sprintf("table %q is not configured", c.Table))
	}
	info := p.tables[c.Table]
	key, err := keyString(info, c.Key)
	if err != nil {
		return reject(res, ReasonMalformed, err.Error())
	}
	pk := info.PrimaryKey[0]
	res.Key = map[string]any{pk: key}
	if len(c.Values) == 0 {
		return reject(res, ReasonMalformed, "values is required and must not be empty")
	}
	values := make(map[string]any, len(c.Values))
	for col, v := range c.Values {
		if _, exists := info.Columns[col]; !exists && !info.ColumnsUnknown {
			return reject(res, ReasonMalformed, fmt.Sprintf("column %q does not exist", col))
		}
		if t.Excluded(col) {
			return reject(res, ReasonExcluded, fmt.Sprintf("column %q is excluded from sync", col))
		}
		if col == pk {
			// The key in values, if sent, must be the same row.
			if k, err := keyString(info, map[string]any{pk: v}); err != nil || k != key {
				return reject(res, ReasonMalformed, fmt.Sprintf("values.%s does not match key", pk))
			}
			continue
		}
		values[col] = v
	}

	// 2. Writable.
	if !p.cfg.PushEnabled() || !t.IsWritable() {
		return reject(res, ReasonReadOnly, "table does not accept client writes")
	}

	// 3. What the device missed on this row, from the journal alone.
	if p.journal != nil {
		if entries, err := p.journal.Since(ctx, c.Table, key, cursor); err == nil {
			for _, e := range entries {
				res.Missed = append(res.Missed, e.Seq)
			}
		}
	}

	// 4. Transaction.
	return p.apply(ctx, t, set, c, key, values, res)
}

func (p *Pusher) apply(ctx context.Context, t config.Table, set scope.Set, c PushChange, key string, values map[string]any, res Result) Result {
	info := p.tables[c.Table]
	pk := info.PrimaryKey[0]
	tx, err := p.writer.Begin(ctx)
	if err != nil {
		return reject(res, ReasonConstraint, "database unavailable: "+err.Error())
	}
	defer tx.Rollback()

	current, exists, err := tx.Get(ctx, c.Table, key)
	if err != nil {
		return reject(res, ReasonConstraint, err.Error())
	}

	if !exists {
		// Deleted on the server since the device saw it, or a new row?
		// The journal remembers deletes for the retention window; a row
		// it saw deleted is never brought back by a device's edit.
		if p.deletedOnServer(ctx, c.Table, key) {
			res.Status = Gone
			return res
		}
		if err := p.insertScope(t, set, values); err != nil {
			return reject(res, ReasonScope, err.Error())
		}
		row := make(map[string]any, len(values)+1)
		for col, v := range values {
			row[col] = v
		}
		row[pk] = key
		inserted, err := tx.Insert(ctx, c.Table, row)
		if err != nil {
			return writeError(res, err)
		}
		if err := tx.Commit(); err != nil {
			return writeError(res, err)
		}
		res.Status, res.Version = Applied, inserted.Version
		res.Applied = sortedKeys(values)
		return res
	}

	// The row exists. Outside the token's scope it is indistinguishable
	// from a row the device may not touch.
	inScope, err := p.rowInScope(t, set, current)
	if err != nil {
		return reject(res, ReasonConstraint, err.Error())
	}
	if !inScope {
		return reject(res, ReasonScope, "row is outside the token's scope")
	}

	// Columns that already hold the device's value need nothing. What
	// remains is what the device would change.
	changed := map[string]any{}
	for col, v := range values {
		if !sameValue(current.Values[col], v) {
			changed[col] = v
		}
	}
	// Scope is the server's: a device may send the scope columns (it often
	// sends the whole row) but never change them.
	for col := range changed {
		if t.UsesScopeColumn(col) {
			return reject(res, ReasonScope, fmt.Sprintf("scope column %q cannot be changed by a client", col))
		}
		if fkCol, _, isFk := t.Fk(); isFk && col == fkCol {
			return reject(res, ReasonScope, fmt.Sprintf("%q carries this row's scope and cannot be changed by a client", fkCol))
		}
	}
	if len(changed) == 0 {
		// Already there: a retry of a push that landed, or a device
		// sending a row it never edited.
		res.Status, res.Version = Applied, current.Version
		return res
	}

	switch {
	case c.Base == nil:
		// The device never pulled this row, yet it exists and differs: the
		// device's own insert that has since moved, or a device that lost
		// its base. Nothing is written blind; it rebases on Current.
		return conflictResult(res, current, diffFields(current.Values, changed))

	case version.Equal(current.Version, *c.Base):
		row, err := tx.Update(ctx, c.Table, key, changed)
		if err != nil {
			return writeError(res, err)
		}
		if err := tx.Commit(); err != nil {
			return writeError(res, err)
		}
		res.Status, res.Version = Applied, row.Version
		res.Applied = sortedKeys(changed)
		return res
	}

	return p.merge(ctx, tx, t, c, key, current, changed, res)
}

// merge resolves a change against a row that moved since the device's
// base, column by column.
func (p *Pusher) merge(ctx context.Context, tx connector.Tx, t config.Table, c PushChange, key string, current connector.Row, changed map[string]any, res Result) Result {
	// Under the latest strategy the side whose timestamp is later takes
	// every column without a rule of its own; the comparison happens once.
	clientNewer, strategyNote := false, ""
	if t.Resolution.Strategy == config.StrategyLatest {
		clientNewer, strategyNote = latest(t.Resolution.Timestamp, current.Values, c.Values)
	}
	write := map[string]any{}
	var applied []string
	var overridden, rejected []FieldOutcome
	for _, col := range sortedKeys(changed) {
		yours := changed[col]
		cur := current.Values[col]
		prev, hasPrev := c.Prev[col]
		if hasPrev && sameValue(cur, prev) {
			// Only the device changed this column.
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
			if !ok || sameValue(winner, cur) {
				overridden = append(overridden, FieldOutcome{Field: col, Yours: yours, Current: cur, Rule: string(rule.Rule)})
				continue
			}
			write[col] = winner
			applied = append(applied, col)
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
		return conflictResult(res, current, rejected)
	}
	if len(write) == 0 {
		// Every column went to the server; nothing to write, but the
		// device learns the current version and what it lost.
		res.Status, res.Version, res.Overridden = Merged, current.Version, overridden
		return res
	}
	row, err := tx.Update(ctx, c.Table, key, write)
	if err != nil {
		return writeError(res, err)
	}
	if err := tx.Commit(); err != nil {
		return writeError(res, err)
	}
	res.Status, res.Version, res.Applied, res.Overridden = Merged, row.Version, applied, overridden
	return res
}

// deletedOnServer reports whether the journal's newest entry for the row
// is a delete. Beyond the retention window the journal no longer knows;
// a device that old was already sent to bootstrap by its cursor.
func (p *Pusher) deletedOnServer(ctx context.Context, table, key string) bool {
	if p.journal == nil {
		return false
	}
	entries, err := p.journal.Since(ctx, table, key, 0)
	if err != nil || len(entries) == 0 {
		return false
	}
	return entries[len(entries)-1].Op == journal.Delete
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

func conflictResult(r Result, current connector.Row, diff []FieldOutcome) Result {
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
