// Package engine ties feed consumption, the journal, scope matching, and
// push processing together. It is database-agnostic and talks to the
// source only through a connector.
package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strconv"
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
	Table   string         `json:"table"`
	Key     map[string]any `json:"key"`
	Status  Status         `json:"status"`
	Version string         `json:"version,omitempty"`
	// Row is the row as it now stands, every synced column, on applied
	// and merged: the same values a pull of this version delivers, so the
	// device holds the full row without waiting for the echo.
	Row        map[string]any `json:"row,omitempty"`
	Applied    []string       `json:"applied,omitempty"`
	Overridden []FieldOutcome `json:"overridden,omitempty"`
	Current    map[string]any `json:"current,omitempty"`
	Diff       []FieldOutcome `json:"diff,omitempty"`
	Reason     Reason         `json:"reason,omitempty"`
	Detail     string         `json:"detail,omitempty"`
	// LogDetail, when set, replaces Detail in logs and operator reports:
	// Detail may quote values the device sent, LogDetail never does.
	LogDetail string `json:"-"`
	// Missed lists the journal sequences for this row after the client's
	// cursor, so a client can see it was behind before it even pulls.
	Missed []uint64 `json:"missed,omitempty"`
}

// NoCursor is the push cursor of a device whose cursor is too old to say
// what it missed: its changes are decided as usual, without a missed list.
const NoCursor = ^uint64(0)

// Pusher applies changes.
type Pusher struct {
	cfg     *config.Config
	tables  map[string]config.TableInfo
	writer  connector.Writer
	reader  connector.Reader
	journal journal.Store
	// MaxChanges caps one request. Default 500.
	MaxChanges int
	// rank orders tables parents first along their foreign keys, so a
	// push that creates a work order and its checklist works in any order.
	rank map[string]int
}

// NewPusher builds a Pusher. tables is the catalog's view, for primary keys
// and column types.
func NewPusher(cfg *config.Config, tables map[string]config.TableInfo, w connector.Writer, r connector.Reader, j journal.Store) *Pusher {
	return &Pusher{cfg: cfg, tables: tables, writer: w, reader: r, journal: j, MaxChanges: 500, rank: cfg.FKRanks(tables)}
}

// order returns the indexes of changes in the order they are decided:
// parent tables before the tables that reference them, and the request's
// own order among changes to the same table or tables of equal depth.
func (p *Pusher) order(changes []PushChange) []int {
	idx := make([]int, len(changes))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		return p.rank[changes[idx[a]].Table] < p.rank[changes[idx[b]].Table]
	})
	return idx
}

// ErrUnavailable is a push the source database could not take: a lost
// connection, a failed lock, a commit that may or may not have landed. It
// is never a per-change result, because a device treats those as final;
// the whole request fails and the device sends it again, which is safe.
var ErrUnavailable = errors.New("source database unavailable")

type unavailableError struct{ err error }

func (e unavailableError) Error() string        { return "source database unavailable: " + e.err.Error() }
func (e unavailableError) Is(target error) bool { return target == ErrUnavailable }
func (e unavailableError) Unwrap() error        { return e.err }

func unavailable(err error) error {
	if err == nil || errors.Is(err, ErrUnavailable) {
		return err
	}
	return unavailableError{err}
}

// Push applies the changes in order and returns one Result per change.
// cursor is the client's pull cursor. A connector that can batch gets the
// whole push in one transaction; otherwise each change has its own.
//
// An error means the request as a whole could not be processed (see
// ErrUnavailable). With a batching connector nothing was written, or the
// commit's outcome is unknown; without one, changes before the failure
// were committed. Either way the device sends the same request again and
// gets the results it would have had.
func (p *Pusher) Push(ctx context.Context, set scope.Set, cursor uint64, changes []PushChange) ([]Result, error) {
	if bw, ok := p.writer.(connector.BatchWriter); ok {
		return p.pushBatch(ctx, bw, set, cursor, changes)
	}
	out := make([]Result, len(changes))
	for _, i := range p.order(changes) {
		c := changes[i]
		if i >= p.MaxChanges {
			out[i] = Result{Table: c.Table, Key: c.Key, Status: Rejected, Reason: ReasonTooMany,
				Detail: fmt.Sprintf("over the limit of %d changes per request", p.MaxChanges)}
			continue
		}
		r, err := p.one(ctx, set, cursor, c)
		if err != nil {
			return nil, err
		}
		out[i] = r
	}
	return out, nil
}

// pushBatch applies a push in one transaction: every change is checked,
// the rows it touches are read and locked with one query per table, each
// change is decided in memory in order, and the writes go to the database
// together. A change to a row an earlier change in the same push already
// wrote is decided after that write lands, against the row it produced.
func (p *Pusher) pushBatch(ctx context.Context, bw connector.BatchWriter, set scope.Set, cursor uint64, changes []PushChange) ([]Result, error) {
	out := make([]Result, len(changes))
	var todo []prepared
	for i, c := range changes {
		if i >= p.MaxChanges {
			out[i] = Result{Table: c.Table, Key: c.Key, Status: Rejected, Reason: ReasonTooMany,
				Detail: fmt.Sprintf("over the limit of %d changes per request", p.MaxChanges)}
			continue
		}
		pr, done := p.prepare(ctx, cursor, c)
		if done != nil {
			out[i] = *done
			continue
		}
		pr.idx = i
		todo = append(todo, pr)
	}
	if len(todo) == 0 {
		return out, nil
	}
	// Parents first, so a child is decided after a parent it references
	// in the same push.
	sort.SliceStable(todo, func(a, b int) bool {
		return p.rank[todo[a].c.Table] < p.rank[todo[b].c.Table]
	})
	b, err := bw.BeginBatch(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	defer b.Rollback(ctx)

	// One locked read per table.
	keys := map[string][]string{}
	seen := map[string]bool{}
	for _, pr := range todo {
		if id := pr.c.Table + "\x00" + pr.key; !seen[id] {
			seen[id] = true
			keys[pr.c.Table] = append(keys[pr.c.Table], pr.key)
		}
	}
	rows := map[string]map[string]connector.Row{}
	for _, table := range sortedTableNames(keys) {
		got, err := b.Lock(ctx, table, keys[table])
		if err != nil {
			return nil, unavailable(err)
		}
		rows[table] = got
	}

	// Decide in order, queueing writes. A second change to a row with a
	// queued write flushes the queue first, so it sees the written row.
	type queued struct {
		idx int
		res Result
	}
	var writes []connector.Write
	var pending []queued
	dirty := map[string]bool{}
	flush := func() error {
		if len(writes) == 0 {
			return nil
		}
		results, err := b.Apply(ctx, writes)
		if err != nil {
			return err
		}
		for i, q := range pending {
			r := results[i]
			if r.Err != nil {
				res, final := writeError(q.res, r.Err)
				if !final {
					return r.Err
				}
				out[q.idx] = res
				continue
			}
			q.res.Version, q.res.Row = r.Row.Version, map[string]any(r.Row.Values)
			out[q.idx] = q.res
			rows[writes[i].Table][writes[i].Key] = r.Row
		}
		writes, pending, dirty = nil, nil, map[string]bool{}
		return nil
	}
	// A parent written earlier in this push is not committed yet, so it is
	// invisible outside this transaction: a child's scope is read from it
	// here instead.
	local := func(table, key string) (connector.Row, bool) {
		r, ok := rows[table][key]
		return r, ok
	}
	for _, pr := range todo {
		id := pr.c.Table + "\x00" + pr.key
		mustFlush := dirty[id]
		for _, parentID := range p.parentIDs(pr) {
			mustFlush = mustFlush || dirty[parentID]
		}
		if mustFlush {
			if err := flush(); err != nil {
				return nil, unavailable(err)
			}
		}
		current, exists := rows[pr.c.Table][pr.key]
		res, w, err := p.decide(ctx, set, pr, current, exists, local)
		if err != nil {
			return nil, unavailable(err)
		}
		if w == nil {
			out[pr.idx] = res
			continue
		}
		writes = append(writes, *w)
		pending = append(pending, queued{idx: pr.idx, res: res})
		dirty[id] = true
	}
	if err := flush(); err != nil {
		return nil, unavailable(err)
	}
	if err := b.Commit(ctx); err != nil {
		// The commit may or may not have landed. Either way the device
		// sends the push again: whatever did land comes back applied with
		// nothing written.
		return nil, unavailable(err)
	}
	return out, nil
}

func sortedTableNames(m map[string][]string) []string {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// prepared is a change that passed the checks needing no row: shape and
// writability. It carries what decide needs.
type prepared struct {
	idx    int
	t      config.Table
	c      PushChange
	key    string
	values map[string]any
	res    Result
}

// prepare checks a change against the config and the catalog alone. It
// returns the change ready to decide, or its final result.
func (p *Pusher) prepare(ctx context.Context, cursor uint64, c PushChange) (prepared, *Result) {
	res := Result{Table: c.Table, Key: c.Key}
	fail := func(r Result) (prepared, *Result) { return prepared{}, &r }

	// 1. Shape.
	t, ok := p.cfg.Tables[c.Table]
	if !ok {
		return fail(reject(res, ReasonMalformed, fmt.Sprintf("table %q is not configured", c.Table)))
	}
	info := p.tables[c.Table]
	key, err := keyString(info, c.Key)
	if err != nil {
		return fail(reject(res, ReasonMalformed, err.Error()))
	}
	pk := info.PrimaryKey[0]
	res.Key = map[string]any{pk: key}
	if len(c.Values) == 0 {
		return fail(reject(res, ReasonMalformed, "values is required and must not be empty"))
	}
	values := make(map[string]any, len(c.Values))
	for col, v := range c.Values {
		if _, exists := info.Columns[col]; !exists && !info.ColumnsUnknown {
			return fail(reject(res, ReasonMalformed, fmt.Sprintf("column %q does not exist", col)))
		}
		if t.Excluded(col) {
			return fail(reject(res, ReasonExcluded, fmt.Sprintf("column %q is excluded from sync", col)))
		}
		if col == pk {
			// The key in values, if sent, must be the same row.
			if k, err := keyString(info, map[string]any{pk: v}); err != nil || k != key {
				return fail(reject(res, ReasonMalformed, fmt.Sprintf("values.%s does not match key", pk)))
			}
			continue
		}
		if v, err = wireValue(info, col, v); err != nil {
			return fail(reject(res, ReasonMalformed, err.Error()))
		}
		values[col] = v
	}
	if len(c.Prev) > 0 {
		prev := make(map[string]any, len(c.Prev))
		for col, v := range c.Prev {
			if v, err = wireValue(info, col, v); err != nil {
				return fail(reject(res, ReasonMalformed, "prev: "+err.Error()))
			}
			prev[col] = v
		}
		c.Prev = prev
	}

	// 2. Writable.
	if !p.cfg.PushEnabled() || !t.IsWritable() {
		return fail(reject(res, ReasonReadOnly, "table does not accept client writes"))
	}

	// 3. What the device missed on this row, from the journal alone.
	if p.journal != nil && cursor != NoCursor {
		if entries, err := p.journal.Since(ctx, c.Table, key, cursor); err == nil {
			for _, e := range entries {
				res.Missed = append(res.Missed, e.Seq)
			}
		}
	}
	return prepared{t: t, c: c, key: key, values: values, res: res}, nil
}

// one applies a single change in its own transaction, for connectors that
// cannot batch.
func (p *Pusher) one(ctx context.Context, set scope.Set, cursor uint64, c PushChange) (Result, error) {
	pr, done := p.prepare(ctx, cursor, c)
	if done != nil {
		return *done, nil
	}
	tx, err := p.writer.Begin(ctx)
	if err != nil {
		return Result{}, unavailable(err)
	}
	defer tx.Rollback()
	current, exists, err := tx.Get(ctx, c.Table, pr.key)
	if err != nil {
		return Result{}, unavailable(err)
	}
	res, w, err := p.decide(ctx, set, pr, current, exists, nil)
	if err != nil {
		return Result{}, unavailable(err)
	}
	if w == nil {
		return res, nil
	}
	var row connector.Row
	if w.Insert {
		row, err = tx.Insert(ctx, w.Table, w.Values)
	} else {
		row, err = tx.Update(ctx, w.Table, w.Key, w.Values)
	}
	if err != nil {
		res, final := writeError(res, err)
		if !final {
			return Result{}, unavailable(err)
		}
		return res, nil
	}
	if err := tx.Commit(); err != nil {
		return Result{}, unavailable(err)
	}
	res.Version, res.Row = row.Version, map[string]any(row.Values)
	return res, nil
}

// decide makes every choice for one change from the row as it stands,
// and returns either the final result or the write to perform with the
// result it will have once written (its Version filled in then).
//
// local, when set, finds rows this push has already read or written, so a
// new child can be checked against a parent created earlier in the push.
func (p *Pusher) decide(ctx context.Context, set scope.Set, pr prepared, current connector.Row, exists bool, local func(table, key string) (connector.Row, bool)) (Result, *connector.Write, error) {
	t, c, key, values, res := pr.t, pr.c, pr.key, pr.values, pr.res
	info := p.tables[c.Table]
	pk := info.PrimaryKey[0]

	if !exists {
		// A base proves the device pulled this row, and keys are UUIDs that
		// are never reused: the row was deleted on the server. This needs
		// no journal, so neither a lost journal nor an expired retention
		// window can bring a deleted row back.
		if c.Base != nil {
			// Locking for update found nothing. A row the role can still
			// read is not gone: an update policy hides it, and answering
			// gone would make the device delete a row the server keeps
			// serving.
			if rows, err := p.reader.Fetch(ctx, c.Table, []string{key}); err != nil {
				return res, nil, unavailable(err)
			} else if len(rows) > 0 {
				return reject(res, ReasonScope, "a row-level security policy hides this row from updates by Since's database role"), nil, nil
			}
			res.Status = Gone
			return res, nil, nil
		}
		// No base: a new row, or a create the device is retrying after
		// the server deleted it. The journal remembers deletes for the
		// retention window.
		deleted, err := p.deletedOnServer(ctx, c.Table, key)
		if err != nil {
			return res, nil, err
		}
		if deleted {
			res.Status = Gone
			return res, nil, nil
		}
		if err := p.insertScope(ctx, t, set, values, local); err != nil {
			if errors.Is(err, ErrUnavailable) {
				return res, nil, err
			}
			return reject(res, ReasonScope, err.Error()), nil, nil
		}
		if err := p.parentsInScope(ctx, c.Table, set, values, local); err != nil {
			if errors.Is(err, ErrUnavailable) {
				return res, nil, err
			}
			return reject(res, ReasonScope, err.Error()), nil, nil
		}
		// A column the database role may not insert is left to its default
		// when the device sends it empty, and refused otherwise.
		var protected []string
		for col, v := range values {
			if info.Columns[col].NoInsert {
				if v == nil {
					delete(values, col)
					continue
				}
				protected = append(protected, col)
			}
		}
		if len(protected) > 0 {
			return reject(res, ReasonReadOnly, readOnlyDetail(protected)), nil, nil
		}
		row := make(map[string]any, len(values)+1)
		for col, v := range values {
			row[col] = v
		}
		row[pk] = key
		res.Status, res.Applied = Applied, sortedKeys(values)
		return res, &connector.Write{Table: c.Table, Key: key, Insert: true, Values: row}, nil
	}

	// The row exists. Outside the token's scope it is indistinguishable
	// from a row the device may not touch.
	inScope, err := p.rowInScope(ctx, t, set, current)
	if err != nil {
		return res, nil, unavailable(err)
	}
	if !inScope {
		return reject(res, ReasonScope, "row is outside the token's scope"), nil, nil
	}

	// Columns that already hold the device's value need nothing. What
	// remains is what the device would change.
	//
	// A column whose value equals the device's own prev was not edited by
	// the device: it is the row as the device last saw it, sent along with
	// the whole row. Whatever the server holds now stands; it is neither
	// written, merged, nor checked as a write.
	changed := map[string]any{}
	for col, v := range values {
		if sameValue(current.Values[col], v) {
			continue
		}
		if prev, ok := c.Prev[col]; ok && c.Base != nil && sameValue(prev, v) {
			continue
		}
		changed[col] = v
	}
	if len(changed) > 0 && c.Base == nil {
		// The device never pulled this row, yet it exists and differs: the
		// device's own insert that has since moved (or that the database
		// rewrote on the way in), or a device that lost its base. Nothing
		// is written blind; it rebases on Current.
		return conflictResult(res, current, diffFields(current.Values, changed)), nil, nil
	}
	// A column the device may never write (scope, a read-only grant) that
	// differs only because the row moved since the device's base, with no
	// prev to say the device edited it, is the device's stale copy of the
	// server's value, not an edit: the server's value stands and the device
	// learns it, rather than the whole change being refused.
	var stale []FieldOutcome
	if c.Base != nil && !version.Equal(current.Version, *c.Base) {
		fkCol, _, isFk := t.Fk()
		for _, col := range sortedKeys(changed) {
			if _, hasPrev := c.Prev[col]; hasPrev {
				continue
			}
			rule := ""
			switch {
			case t.UsesScopeColumn(col), isFk && col == fkCol:
				rule = "server (scope)"
			case info.Columns[col].NoUpdate:
				rule = "server (read-only)"
			default:
				continue
			}
			stale = append(stale, FieldOutcome{Field: col, Yours: changed[col], Current: current.Values[col], Rule: rule})
			delete(changed, col)
		}
	}
	// Scope is the server's: a device may send the scope columns (it often
	// sends the whole row) but never change them.
	for col := range changed {
		if t.UsesScopeColumn(col) {
			return reject(res, ReasonScope, fmt.Sprintf("scope column %q cannot be changed by a client", col)), nil, nil
		}
		if fkCol, _, isFk := t.Fk(); isFk && col == fkCol {
			return reject(res, ReasonScope, fmt.Sprintf("%q carries this row's scope and cannot be changed by a client", fkCol)), nil, nil
		}
	}
	var protected []string
	for col := range changed {
		if info.Columns[col].NoUpdate {
			protected = append(protected, col)
		}
	}
	if len(protected) > 0 {
		return reject(res, ReasonReadOnly, readOnlyDetail(protected)), nil, nil
	}
	if err := p.parentsInScope(ctx, c.Table, set, changed, local); err != nil {
		if errors.Is(err, ErrUnavailable) {
			return res, nil, err
		}
		return reject(res, ReasonScope, err.Error()), nil, nil
	}
	if len(changed) == 0 {
		// Already there: a retry of a push that landed, or a device
		// sending a row it never edited.
		res.Status, res.Version, res.Row = Applied, current.Version, map[string]any(current.Values)
		if len(stale) > 0 {
			res.Status, res.Overridden = Merged, stale
		}
		return res, nil, nil
	}

	if version.Equal(current.Version, *c.Base) {
		res.Status, res.Applied = Applied, sortedKeys(changed)
		return res, &connector.Write{Table: c.Table, Key: key, Values: changed}, nil
	}
	res, w := p.merge(t, c, key, current, changed, res)
	if len(stale) > 0 && res.Status == Merged {
		res.Overridden = append(stale, res.Overridden...)
	}
	return res, w, nil
}

// merge resolves a change against a row that moved since the device's
// base, column by column.
func (p *Pusher) merge(t config.Table, c PushChange, key string, current connector.Row, changed map[string]any, res Result) (Result, *connector.Write) {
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
		case config.RuleReject:
			rejected = append(rejected, FieldOutcome{Field: col, Yours: yours, Current: cur})
		}
	}
	if len(rejected) > 0 {
		return conflictResult(res, current, rejected), nil
	}
	res.Status, res.Overridden = Merged, overridden
	if len(write) == 0 {
		// Every column went to the server; nothing to write, but the
		// device learns the current version and what it lost.
		res.Version, res.Row = current.Version, map[string]any(current.Values)
		return res, nil
	}
	res.Applied = applied
	return res, &connector.Write{Table: c.Table, Key: key, Values: write}
}

// deletedOnServer reports whether the row was deleted on the server. The
// journal remembers a deleted key for journal.deletedKeyDays, long after
// the entries themselves are pruned, so a create a device retries after a
// week offline is still recognized. A journal that was lost forgets.
func (p *Pusher) deletedOnServer(ctx context.Context, table, key string) (bool, error) {
	if p.journal == nil {
		return false, nil
	}
	deleted, err := p.journal.WasDeleted(ctx, table, key)
	if err != nil {
		// Unknown is not "not deleted": writing the row could bring back
		// one the server deleted.
		return false, unavailable(fmt.Errorf("journal: %w", err))
	}
	return deleted, nil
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
	ta, okA := parseTime(a)
	tb, okB := parseTime(b)
	if okA && okB {
		return ta.After(tb), true
	}
	if okA || okB {
		// One side is a time and the other is not: not comparable.
		return false, false
	}
	fa, okA := toFloat(a)
	fb, okB := toFloat(b)
	if okA && okB {
		return fa > fb, true
	}
	return false, false
}

// timeLayouts are the spellings of a moment that brownfield columns and
// devices use: RFC 3339 with or without a zone, with a space instead of the
// T, and a bare date. A time without a zone is read as UTC.
var timeLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02",
}

func parseTime(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	for _, l := range timeLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func (p *Pusher) insertScope(ctx context.Context, t config.Table, set scope.Set, values map[string]any, local func(table, key string) (connector.Row, bool)) error {
	if fkCol, parent, isFk := t.Fk(); isFk {
		v, ok := values[fkCol]
		if !ok || v == nil {
			return fmt.Errorf("%q is required: it carries the row's scope", fkCol)
		}
		key, err := keyString(p.tables[parent], map[string]any{p.tables[parent].PrimaryKey[0]: v})
		if err != nil {
			return fmt.Errorf("%s: %w", fkCol, err)
		}
		ok, err = p.parentVisible(ctx, parent, key, set, local, 0)
		if err != nil {
			return err
		}
		if !ok {
			return parentError(fkCol, v, parent)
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

// parentVisible reports whether the row of table with key exists and is in
// the token's scope: through its own scope columns, or, for a scopeFk
// table, through its parent. A row created earlier in the same push counts
// (local). A lookup that failed is ErrUnavailable.
func (p *Pusher) parentVisible(ctx context.Context, table, key string, set scope.Set, local func(table, key string) (connector.Row, bool), depth int) (bool, error) {
	if depth > len(p.cfg.Tables) {
		return false, nil
	}
	pt, configured := p.cfg.Tables[table]
	if !configured {
		return false, nil
	}
	var vals map[string]any
	if local != nil {
		if row, ok := local(table, key); ok {
			vals = map[string]any(row.Values)
		}
	}
	if fkCol, grand, isFk := pt.Fk(); isFk {
		if vals == nil {
			rows, err := p.reader.Fetch(ctx, table, []string{key})
			if err != nil {
				return false, unavailable(err)
			}
			if len(rows) == 0 {
				return false, nil
			}
			vals = map[string]any(rows[0].Values)
		}
		v, ok := vals[fkCol]
		if !ok || v == nil {
			return false, nil
		}
		gk, err := keyString(p.tables[grand], map[string]any{p.tables[grand].PrimaryKey[0]: v})
		if err != nil {
			return false, nil
		}
		return p.parentVisible(ctx, grand, gk, set, local, depth+1)
	}
	if len(pt.ScopeColumns()) == 0 {
		return true, nil
	}
	var ps scope.Row
	if vals != nil {
		ps = scope.RowFrom(pt, vals)
	} else {
		m, ok, err := p.reader.ParentScope(table, key)
		if err != nil {
			return false, unavailable(err)
		}
		if !ok {
			return false, nil
		}
		ps = scope.Row(m)
	}
	return scope.Matches(pt, set, ps), nil
}

// parentsInScope checks every parent a change references through a foreign
// key the database declares, beyond scopeFk: a row may not point at a
// parent the token cannot see, such as another tenant's. A parent scoped
// through scopeFk is checked through its own parent. Only single-column
// keys to the parent's primary key are checked; values holds the columns
// the change writes.
func (p *Pusher) parentsInScope(ctx context.Context, table string, set scope.Set, values map[string]any, local func(table, key string) (connector.Row, bool)) error {
	scopeFkCol, _, _ := p.cfg.Tables[table].Fk()
	for _, fk := range p.tables[table].ForeignKeys {
		if len(fk.Columns) != 1 || fk.Columns[0] == scopeFkCol {
			continue
		}
		col, parent := fk.Columns[0], fk.TargetTable
		pt, configured := p.cfg.Tables[parent]
		pinfo := p.tables[parent]
		_, _, parentFk := pt.Fk()
		if !configured || (len(pt.ScopeColumns()) == 0 && !parentFk) || len(pinfo.PrimaryKey) != 1 || fk.TargetColumns[0] != pinfo.PrimaryKey[0] {
			continue
		}
		v, ok := values[col]
		if !ok || v == nil {
			continue
		}
		key, err := keyString(pinfo, map[string]any{pinfo.PrimaryKey[0]: v})
		if err != nil {
			return fmt.Errorf("%s: %w", col, err)
		}
		ok, err = p.parentVisible(ctx, parent, key, set, local, 0)
		if err != nil {
			return err
		}
		if !ok {
			return parentError(col, v, parent)
		}
	}
	return nil
}

// parentError names a parent the change cannot use. A missing parent and
// one outside the token's scope read the same, so the answer does not
// reveal which rows exist elsewhere.
func parentError(col string, v any, parent string) error {
	return fmt.Errorf("%s=%v: no such %s row in the token's scope (deleted, or never visible to this token)", col, v, parent)
}

// readOnlyDetail names the columns a change wrote that the server's
// database role may not write.
func readOnlyDetail(cols []string) string {
	sort.Strings(cols)
	if len(cols) == 1 {
		return fmt.Sprintf("column %q is read-only to devices", cols[0])
	}
	return fmt.Sprintf("columns %s are read-only to devices", strings.Join(cols, ", "))
}

// parentIDs lists the rows a change references in other configured
// tables, through scopeFk or a declared foreign key, as table and key
// joined by a NUL. A child is decided after any of them written earlier in
// the same push has reached the database.
func (p *Pusher) parentIDs(pr prepared) []string {
	var ids []string
	add := func(col, parent string) {
		v, ok := pr.values[col]
		pinfo, configured := p.tables[parent]
		if !ok || v == nil || !configured || len(pinfo.PrimaryKey) != 1 {
			return
		}
		if key, err := keyString(pinfo, map[string]any{pinfo.PrimaryKey[0]: v}); err == nil {
			ids = append(ids, parent+"\x00"+key)
		}
	}
	if fkCol, parent, isFk := pr.t.Fk(); isFk {
		add(fkCol, parent)
	}
	for _, fk := range p.tables[pr.c.Table].ForeignKeys {
		if len(fk.Columns) == 1 {
			add(fk.Columns[0], fk.TargetTable)
		}
	}
	return ids
}

func (p *Pusher) rowInScope(ctx context.Context, t config.Table, set scope.Set, row connector.Row) (bool, error) {
	if fkCol, parent, isFk := t.Fk(); isFk {
		v := row.Values[fkCol]
		if v == nil {
			return false, nil
		}
		key, err := keyString(p.tables[parent], map[string]any{p.tables[parent].PrimaryKey[0]: v})
		if err != nil {
			return false, nil
		}
		return p.parentVisible(ctx, parent, key, set, nil, 0)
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

// reject turns a result into a refusal. Anything decided before the
// refusal (columns to apply, values overridden) is dropped: nothing from
// this change was written.
func reject(r Result, reason Reason, detail string) Result {
	r.Status, r.Reason, r.Detail = Rejected, reason, detail
	r.Applied, r.Overridden, r.Row = nil, nil, nil
	return r
}

func writeError(r Result, err error) (Result, bool) {
	var ce *connector.ConstraintError
	if errors.As(err, &ce) {
		res := reject(r, ReasonConstraint, ce.Detail)
		res.LogDetail = ce.LogDetail
		return res, true
	}
	var po *connector.PolicyError
	if errors.As(err, &po) {
		return reject(r, ReasonScope, "a row-level security policy refused this write: "+po.Detail), true
	}
	// A column the database role may not write (a column-level grant
	// leaves it out) is read-only to devices. Push checks the grants it
	// read at startup first; this catches one granted away since.
	var pe *connector.PermissionError
	if errors.As(err, &pe) {
		return reject(r, ReasonReadOnly, fmt.Sprintf("%s; this change writes %s", pe.Detail, strings.Join(r.Applied, ", "))), true
	}
	// Anything else (a dropped connection, a deadlock, a serialization
	// failure) says nothing about the change itself: the request fails as
	// a whole and is retried.
	return r, false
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

// wireValue turns a value as JSON carries it back into the form pull read
// it in, so push compares, hashes and writes what pull sent: binary columns
// arrive as standard base64 (encoding/json's form for bytes), and time
// columns as text. A time that does not parse is left as text for the
// database to judge.
func wireValue(info config.TableInfo, col string, v any) (any, error) {
	if err := kindFits(info.Columns[col], col, v); err != nil {
		return nil, err
	}
	s, ok := v.(string)
	if !ok {
		return v, nil
	}
	switch info.Columns[col].Kind {
	case config.KindBinary:
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return nil, fmt.Errorf("column %q is binary and takes base64", col)
		}
		return b, nil
	case config.KindNumber:
		if t := strings.TrimSpace(s); isJSONNumber(t) {
			// A number sent as a string compares and hashes like the same
			// number sent bare, so a retry of it is recognized.
			return json.Number(t), nil
		}
	case config.KindTime:
		t := strings.TrimSpace(s)
		if t == "infinity" || t == "-infinity" {
			return v, nil
		}
		if info.Columns[col].Type == "date" {
			// A date is a calendar day, not a moment: a full timestamp
			// would be cut to its UTC day, a day early or late for a user
			// far from UTC.
			d, err := time.Parse("2006-01-02", t)
			if err != nil {
				return nil, fmt.Errorf("column %q is a date and takes YYYY-MM-DD, not %q", col, s)
			}
			return d, nil
		}
		if tm, ok := parseTime(t); ok {
			return tm, nil
		}
		if strings.HasPrefix(info.Columns[col].Type, "timestamp") {
			// Not a time Since can read: the database would take words
			// such as "yesterday" and store a moment nobody sent.
			return nil, fmt.Errorf("column %q is %s and takes an RFC 3339 time such as 2026-10-24T09:30:00Z, not %q", col, info.Columns[col].Type, s)
		}
	}
	return v, nil
}

// isJSONNumber reports whether s is a number as JSON writes it.
func isJSONNumber(s string) bool {
	if s == "" {
		return false
	}
	var n json.Number
	return json.Unmarshal([]byte(s), &n) == nil && string(n) == s
}

// kindFits refuses a JSON value that cannot be a value of the column, so
// true or 123 is never stored as the text "true" or "123" by accident.
// Null fits any column; json columns and columns of unknown type take any
// value, and the database has the last word on the rest.
func kindFits(c config.Column, col string, v any) error {
	bad := false
	switch x := v.(type) {
	case bool:
		bad = c.Kind != config.KindBool && c.Kind != config.KindJSON && c.Kind != config.KindUnknown
	case json.Number, float64:
		switch c.Kind {
		case config.KindString, config.KindUUID, config.KindBinary, config.KindBool:
			bad = true
		}
	case string:
		switch c.Kind {
		case config.KindBool:
			bad = true
		case config.KindNumber:
			_, ok := new(big.Rat).SetString(strings.TrimSpace(x))
			bad = !ok
		}
	case map[string]any, []any:
		bad = c.Kind != config.KindJSON && c.Kind != config.KindUnknown
	}
	if bad {
		return fmt.Errorf("column %q is %s; %s is not one of its values", col, c.Type, jsonKind(v))
	}
	return nil
}

func jsonKind(v any) string {
	switch v.(type) {
	case string:
		return "a string"
	case bool:
		return "a boolean"
	case json.Number, float64:
		return "a number"
	case map[string]any:
		return "an object"
	case []any:
		return "an array"
	}
	return fmt.Sprintf("%T", v)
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
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	}
	return 0, false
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
