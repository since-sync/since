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
	"strings"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// PushChange is one row a device sends: its key and its values as the
// device holds them, the whole row. There is no operation, no version and
// no client-made id: the device tracks nothing. The server decides from the
// database row and the table's strategy whether the row is written. Devices
// never delete through push: a row removed locally is local eviction, and a
// row meant to go away everywhere is soft-deleted, which syncs as a row.
type PushChange struct {
	Table string         `json:"table"`
	Key   map[string]any `json:"key"`
	// Values is the row as the device holds it. Columns whose value
	// already equals the database's are not written.
	Values map[string]any `json:"values"`
}

// Status is a per-change outcome.
type Status string

const (
	// Applied: the row now holds the device's values. Also returned when
	// nothing needed writing because the row already matched, which makes
	// a retried push harmless.
	Applied Status = "applied"
	// Conflict: the strategy kept the database's row; nothing was written.
	// Current is that row, which the device takes in place of its own.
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

// Result is the outcome of one change. Results come back in the order the
// changes were sent, and carry the table and key so they read on their own.
type Result struct {
	Table   string         `json:"table"`
	Key     map[string]any `json:"key"`
	Status  Status         `json:"status"`
	Version string         `json:"version,omitempty"`
	// Row is the row as it now stands, every synced column, on applied:
	// the same values a pull of this version delivers, so the device holds
	// the full row without waiting for the echo.
	Row Wire `json:"row,omitempty"`
	// Applied lists the columns written.
	Applied []string `json:"applied,omitempty"`
	// Current is the database's row on conflict.
	Current Wire   `json:"current,omitempty"`
	Reason  Reason `json:"reason,omitempty"`
	Detail  string `json:"detail,omitempty"`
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
			q.res.Version, q.res.Row = r.Row.Version, Wire(r.Row.Values)
			out[q.idx] = q.res
			rows[writes[i].Table][writes[i].Key] = r.Row
		}
		writes, pending, dirty = nil, nil, map[string]bool{}
		return nil
	}
	// A scopeFk child's scope is its parent's, read here in the push's own
	// transaction under a share lock: a parent written earlier in this push
	// is visible, and a parent's scope cannot move between the check and
	// the commit. A cached or committed-elsewhere read could let a token
	// write a child under a parent that has just left its scope.
	parentKeys := map[string][]string{}
	for _, pr := range todo {
		fkCol, parent, isFk := pr.t.Fk()
		if !isFk {
			continue
		}
		vals := []map[string]any{pr.values}
		if cur, ok := rows[pr.c.Table][pr.key]; ok {
			vals = append(vals, map[string]any(cur.Values))
		}
		pinfo := p.tables[parent]
		for _, v := range vals {
			fv, ok := v[fkCol]
			if !ok || fv == nil || len(pinfo.PrimaryKey) != 1 {
				continue
			}
			k, err := keyString(pinfo, map[string]any{pinfo.PrimaryKey[0]: fv})
			if err != nil {
				continue
			}
			if _, locked := rows[parent][k]; !locked && !seen[parent+"\x00"+k] {
				seen[parent+"\x00"+k] = true
				parentKeys[parent] = append(parentKeys[parent], k)
			}
		}
	}
	shared := map[string]map[string]connector.Row{}
	for _, table := range sortedTableNames(parentKeys) {
		got, err := b.Share(ctx, table, parentKeys[table])
		if err != nil {
			return nil, unavailable(err)
		}
		shared[table] = got
	}
	local := func(table, key string) (connector.Row, bool, bool) {
		if r, ok := rows[table][key]; ok {
			return r, true, true
		}
		if r, ok := shared[table][key]; ok {
			return r, true, true
		}
		// Locked or share-read in this transaction and not there.
		return connector.Row{}, false, seen[table+"\x00"+key]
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
	res.Version, res.Row = row.Version, Wire(row.Values)
	return res, nil
}

// decide makes every choice for one change from the row as it stands,
// and returns either the final result or the write to perform with the
// result it will have once written (its Version filled in then).
//
// local, when set, finds rows this push has already read or written, so a
// new child can be checked against a parent created earlier in the push.
func (p *Pusher) decide(ctx context.Context, set scope.Set, pr prepared, current connector.Row, exists bool, local lookup) (Result, *connector.Write, error) {
	t, c, key, values, res := pr.t, pr.c, pr.key, pr.values, pr.res
	info := p.tables[c.Table]
	pk := info.PrimaryKey[0]

	if !exists {
		// A new row, or a create the device is retrying after the server
		// deleted it. The journal remembers deleted keys, so a row the
		// server deleted is not brought back.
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
	inScope, err := p.rowInScope(ctx, t, set, current, local)
	if err != nil {
		return res, nil, unavailable(err)
	}
	if !inScope {
		return reject(res, ReasonScope, "row is outside the token's scope"), nil, nil
	}

	// Columns that already hold the device's value need nothing.
	changed := map[string]any{}
	for col, v := range values {
		if !sameValue(current.Values[col], v) {
			changed[col] = v
		}
	}
	if len(changed) == 0 {
		// Already there: a retry of a push that landed, or a row the
		// device never changed. Applied under every strategy.
		res.Status, res.Version, res.Row = Applied, current.Version, Wire(current.Values)
		return res, nil, nil
	}

	// The strategy decides whether the incoming row replaces this one.
	switch t.Resolution.Strategy {
	case config.StrategyCreateOnly:
		return conflictResult(res, current), nil, nil
	case config.StrategyLatest:
		ts := t.Resolution.Timestamp
		incoming, ok := timeAt(values, ts)
		if !ok {
			return reject(res, ReasonMalformed, fmt.Sprintf("the row carries no readable %s; the latest strategy compares it", ts)), nil, nil
		}
		stored, ok := timeAt(map[string]any(current.Values), ts)
		if !ok || incoming.Before(stored) {
			// The database's row is later, or has no time to compare: it
			// stays.
			return conflictResult(res, current), nil, nil
		}
	}

	// Scope is the server's: a device may send the scope columns but never
	// change them.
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
	res.Status, res.Applied = Applied, sortedKeys(changed)
	return res, &connector.Write{Table: c.Table, Key: key, Values: changed}, nil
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

// timeAt reads the time a row carries in column, or column.key inside a
// json column. ok is false when it is missing or not a time.
func timeAt(row map[string]any, column string) (time.Time, bool) {
	base, key, isPath := config.SplitScope(column)
	v, present := row[base]
	if !present || v == nil {
		return time.Time{}, false
	}
	if isPath {
		doc, ok := v.(map[string]any)
		if !ok {
			return time.Time{}, false
		}
		v = doc[key]
	}
	switch x := v.(type) {
	case time.Time:
		return x, true
	case version.Date:
		return time.Time(x), true
	case string:
		return parseTime(x)
	}
	return time.Time{}, false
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

func (p *Pusher) insertScope(ctx context.Context, t config.Table, set scope.Set, values map[string]any, local lookup) error {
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
func (p *Pusher) parentVisible(ctx context.Context, table, key string, set scope.Set, local lookup, depth int) (bool, error) {
	if depth > len(p.cfg.Tables) {
		return false, nil
	}
	pt, configured := p.cfg.Tables[table]
	if !configured {
		return false, nil
	}
	var vals map[string]any
	if local != nil {
		row, ok, known := local(table, key)
		switch {
		case ok:
			vals = map[string]any(row.Values)
		case known:
			// Read in this push's transaction and not there.
			return false, nil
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

// lookup returns a row read in the push's transaction: exists says
// whether it is there, known whether it was read at all.
type lookup func(table, key string) (row connector.Row, exists, known bool)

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

func (p *Pusher) rowInScope(ctx context.Context, t config.Table, set scope.Set, row connector.Row, local lookup) (bool, error) {
	if fkCol, parent, isFk := t.Fk(); isFk {
		v := row.Values[fkCol]
		if v == nil {
			return false, nil
		}
		key, err := keyString(p.tables[parent], map[string]any{p.tables[parent].PrimaryKey[0]: v})
		if err != nil {
			return false, nil
		}
		return p.parentVisible(ctx, parent, key, set, local, 0)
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
// refusal is dropped: nothing from this change was written.
func reject(r Result, reason Reason, detail string) Result {
	r.Status, r.Reason, r.Detail = Rejected, reason, detail
	r.Applied, r.Row = nil, nil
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

func conflictResult(r Result, current connector.Row) Result {
	r.Status, r.Version, r.Current = Conflict, current.Version, Wire(current.Values)
	return r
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
			// A number as text, or NaN and the infinities as pull delivers
			// them, so a row sent back unchanged is accepted.
			_, ok := new(big.Rat).SetString(strings.TrimSpace(x))
			bad = !ok && !nonFinite(x)
		}
	case map[string]any, []any:
		bad = c.Kind != config.KindJSON && c.Kind != config.KindUnknown
	}
	if bad {
		return fmt.Errorf("column %q is %s; %s is not one of its values", col, c.Type, jsonKind(v))
	}
	return nil
}

// nonFinite reports whether s is NaN or an infinity as pull spells them.
func nonFinite(s string) bool {
	switch s {
	case "NaN", "Infinity", "-Infinity":
		return true
	}
	return false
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
