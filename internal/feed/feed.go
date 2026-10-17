// Package feed turns a database's row changes into journal entries. It is
// the same for every connector: a connector reads its own change stream
// (Postgres logical replication, MongoDB change streams) and hands each
// transaction here as plain events, and answers a few queries through
// Source. Everything else happens once, here: stamping each row with its
// scopes (through the parent for a scopeFk child), access revocation when a
// parent moves or is deleted, cascade deletes, late child deletes after a
// lagging move, and ordering each transaction for foreign keys.
package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/observe"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// Source is the queries the mapper asks of the connector's database.
type Source = connector.Source

// Change is one row change, as a connector decodes it from its stream.
type Change struct {
	Table string
	Op    journal.Op
	// Old is the row before the change, nil when the stream carries none
	// (an insert, or a database not configured to log it).
	Old map[string]any
	// New is the row after the change, nil for a delete.
	New map[string]any
	// Missing names columns the stream left out of New because they did
	// not change and are stored out of line (Postgres TOAST). If one is
	// synced, the row is fetched to compute its version.
	Missing []string
}

type childRef struct {
	table string
	fkCol string
}

// Mapper keeps the transaction in progress. A connector calls Begin, then
// Apply for each change, then Commit, which returns the entries to journal.
type Mapper struct {
	cfg    *config.Config
	tables map[string]config.TableInfo
	src    Source
	log    *slog.Logger
	// History is the journal, read to find the scopes a parent held before.
	// Nil in tests that do not need it.
	History journal.Store
	// Obs receives critical events and warnings. Optional.
	Obs *observe.Observer

	parents  map[string]bool
	children map[string][]childRef
	rank     map[string]int
	// gone holds the scope of every parent row deleted in the transaction
	// in progress: a cascade deletes the children after the parent, when
	// the parent can no longer be looked up.
	gone map[string]scope.Row
	// heldBefore caches parentScopes for the transaction in progress.
	heldBefore map[string][][]string
	// seen holds the scope of every parent row the stream has carried,
	// newest last. The stream is the authority on a parent's scope at the
	// point a child's change was committed: a live lookup can miss a parent
	// written in the same transaction, or in one the database has decoded
	// but not yet made visible to other sessions.
	seen map[string]scope.Row
	// orphans holds scopeFk children that left a parent (deleted, or moved
	// to another parent) when that parent's scope could not be resolved:
	// gone from the database, with no history in the journal. The parent's
	// own delete or move, later in the stream, names the scope it had, and
	// the children are deleted under it then.
	orphans     map[string][]orphan
	orphanCount int
	pending     []journal.Entry
	inTx        bool
	warned      map[string]bool
}

// New builds a Mapper for the configured tables as the catalog describes
// them.
func New(cfg *config.Config, tables map[string]config.TableInfo, src Source, log *slog.Logger) *Mapper {
	if log == nil {
		log = slog.Default()
	}
	m := &Mapper{cfg: cfg, tables: tables, src: src, log: log,
		parents: map[string]bool{}, children: map[string][]childRef{}, warned: map[string]bool{},
		gone: map[string]scope.Row{}, seen: map[string]scope.Row{}, orphans: map[string][]orphan{}, rank: cfg.FKRanks(tables)}
	for _, name := range cfg.TableNames() {
		if fkCol, parent, ok := cfg.Tables[name].Fk(); ok {
			m.parents[parent] = true
			m.children[parent] = append(m.children[parent], childRef{table: name, fkCol: fkCol})
		}
	}
	return m
}

// Configured reports whether table is synced.
func (m *Mapper) Configured(table string) bool {
	_, ok := m.cfg.Tables[table]
	return ok
}

// InTx reports whether a transaction is in progress. A connector may only
// acknowledge positions between transactions.
func (m *Mapper) InTx() bool { return m.inTx }

// Pending returns the entries of the transaction in progress.
func (m *Mapper) Pending() []journal.Entry { return m.pending }

// Begin starts a transaction.
func (m *Mapper) Begin() {
	m.pending, m.inTx, m.gone, m.heldBefore = nil, true, map[string]scope.Row{}, map[string][][]string{}
}

// Commit ends the transaction and returns its entries in the order a
// device can apply them under foreign keys (a cascade's children deleted
// before their parent), so no page boundary can split them the wrong way.
func (m *Mapper) Commit() []journal.Entry {
	sort.SliceStable(m.pending, func(a, b int) bool {
		ea, eb := m.pending[a], m.pending[b]
		return config.ApplyBefore(ea.Op == journal.Delete, m.rank[ea.Table], eb.Op == journal.Delete, m.rank[eb.Table])
	})
	entries := m.pending
	m.pending, m.inTx, m.gone, m.heldBefore = nil, false, map[string]scope.Row{}, nil
	return entries
}

// MissingOldRow reports, once per table and operation, that the stream
// carries no old row for updates or deletes, so scope moves and deletes
// cannot be stamped.
func (m *Mapper) MissingOldRow(table string, op journal.Op, fix string) {
	key := string(op) + "-identity:" + table
	if !m.Configured(table) || m.warned[key] {
		return
	}
	m.warned[key] = true
	what := "scope moves"
	if op == journal.Delete {
		what = "deletes"
	}
	m.log.Error(string(op)+" carries no old row; "+fix+" so "+what+" can be stamped", "table", table)
	m.Obs.Warning("table " + table + ": " + what + " cannot be stamped; " + fix)
}

// Columns checks the columns a stream describes for a table against the
// catalog read at startup, and reports a change once per table. A
// description that differs only because it predates the catalog (old
// changes replayed after a migration and a restart) is not reported: the
// table must differ now from what the server loaded.
func (m *Mapper) Columns(table string, names []string) {
	info, ok := m.tables[table]
	if !ok || !m.Configured(table) {
		return
	}
	key := "schema:" + table
	if m.warned[key] || sameColumns(names, info) {
		return
	}
	if live, err := m.src.LiveColumns(table); err == nil && sameColumns(live, info) {
		return
	}
	m.warned[key] = true
	Critical(m.Obs, m.log, observe.SchemaChanged, "table columns changed since startup; versions may differ from the reader until restart", "table", table)
}

// Critical reports an event through the observer, or logs it when there is
// none.
func Critical(o *observe.Observer, log *slog.Logger, kind observe.Kind, msg string, attrs ...any) {
	if o != nil {
		o.Critical(kind, msg, attrs...)
		return
	}
	log.Error(msg, attrs...)
}

func sameColumns(names []string, info config.TableInfo) bool {
	if len(names) != len(info.Columns) {
		return false
	}
	for _, n := range names {
		if _, ok := info.Columns[n]; !ok {
			return false
		}
	}
	return true
}

// seenLimit bounds the parent scopes the stream remembers. Past it the map
// starts over and lookups fall back to the database.
const seenLimit = 200_000

// missRetry is how long a parent lookup that found nothing waits before
// asking once more, for a parent committed but not yet visible.
var missRetry = 100 * time.Millisecond

type resolver struct {
	src  Source
	gone map[string]scope.Row
	seen map[string]scope.Row
}

func (r resolver) ParentScope(table, key string) (scope.Row, bool, error) {
	ck := table + "\x00" + key
	if row, ok := r.gone[ck]; ok {
		return row, true, nil
	}
	if row, ok := r.seen[ck]; ok {
		return row, true, nil
	}
	ps, ok, err := r.src.ParentScope(table, key)
	if err == nil && !ok && missRetry > 0 {
		time.Sleep(missRetry)
		ps, ok, err = r.src.ParentScope(table, key)
	}
	return scope.Row(ps), ok, err
}

// remember records a parent row's scope as the stream carried it.
func (m *Mapper) remember(table, key string, vals map[string]any) {
	if len(m.seen) >= seenLimit {
		clear(m.seen)
	}
	m.seen[table+"\x00"+key] = scope.RowFrom(m.cfg.Tables[table], vals)
}

// Apply builds the entries for one row change and adds them to the
// transaction. An error means a lookup failed; the connector must not
// acknowledge the transaction, so it is retried rather than lost.
func (m *Mapper) Apply(ctx context.Context, c Change) error {
	if !m.Configured(c.Table) {
		return nil
	}
	table := c.Table
	t := m.cfg.Tables[table]
	info := m.tables[table]

	var oldKey string
	var oldScopes []string
	oldOK := false
	if c.Old != nil {
		oldKey = keyOf(info, c.Old)
		var err error
		oldScopes, oldOK, err = m.stamp(t, c.Old)
		if err != nil {
			return err
		}
	}

	if m.parents[table] && m.heldBefore != nil {
		// A parent's history is about to grow.
		clear(m.heldBefore)
	}
	if c.Op == journal.Delete {
		if c.Old == nil {
			return nil
		}
		if m.parents[table] {
			m.src.Invalidate(table, oldKey)
			delete(m.seen, table+"\x00"+oldKey)
			// Children deleted later in this transaction (a cascade) are
			// stamped with this scope.
			m.gone[table+"\x00"+oldKey] = scope.RowFrom(t, c.Old)
		}
		// A scopeFk child's delete also reaches every scope its parent held
		// recently. When the feed lags, a parent can move and a child be
		// deleted before either is processed; the move's revocation then no
		// longer finds the child, and devices of the old scope would keep it.
		if err := m.leaveParent(ctx, t, table, oldKey, c.Old, oldScopes, oldOK, nil); err != nil {
			return err
		}
		if oldOK {
			m.pending = append(m.pending, journal.Entry{Table: table, Key: oldKey, Op: journal.Delete, Scopes: oldScopes})
			// Children still in the database (no cascade, or no declared
			// foreign key) lose their parent and with it every device's
			// access.
			if err := m.revoke(ctx, table, oldKey, oldScopes, nil); err != nil {
				return err
			}
			m.adoptOrphans(table, oldKey, oldScopes)
		}
		return nil
	}

	key := keyOf(info, c.New)
	if m.parents[table] {
		m.src.Invalidate(table, key)
		if oldKey != "" && oldKey != key {
			m.src.Invalidate(table, oldKey)
			delete(m.seen, table+"\x00"+oldKey)
		}
		m.remember(table, key, c.New)
	}
	scopes, ok, err := m.stamp(t, c.New)
	if err != nil {
		return err
	}
	moved := oldOK && (!ok || oldKey != key || !sameStrings(oldScopes, scopes))
	if moved {
		m.pending = append(m.pending, journal.Entry{Table: table, Key: oldKey, Op: journal.Delete, Scopes: oldScopes})
	}
	if fkCol, _, isFk := t.Fk(); isFk && c.Old != nil {
		ov, _ := scope.Value(c.Old, fkCol)
		nv, _ := scope.Value(c.New, fkCol)
		if ov != nv || oldKey != key {
			// Moved to another parent: devices of every scope the old
			// parent held recently drop it, not only of the scope the old
			// parent has now (it may have moved first, and its move found
			// this row already gone).
			var keep []string
			if ok {
				keep = scopes
			}
			if err := m.leaveParent(ctx, t, table, oldKey, c.Old, oldScopes, oldOK, keep); err != nil {
				return err
			}
		}
	}
	if m.parents[table] && c.Old == nil && c.Op == journal.Insert && ok {
		// A parent inserted under a key it had before (deleted, then
		// restored, without its children cascading): the children still in
		// the database were revoked with the delete and are granted again.
		restored, err := m.restored(ctx, table, key)
		if err != nil {
			return err
		}
		if restored {
			if err := m.revoke(ctx, table, key, nil, scopes); err != nil {
				return err
			}
		}
	}
	if m.parents[table] && (moved || (c.Old != nil && !oldOK && ok)) {
		// The parent's scope changed: its scopeFk children follow it.
		// Devices that lost access drop them; devices that gained it
		// receive them.
		var gained, lost []string
		if ok {
			gained = scopes
		}
		if oldOK {
			lost = oldScopes
		}
		if err := m.revoke(ctx, table, key, lost, gained); err != nil {
			return err
		}
		if oldOK {
			m.adoptOrphans(table, oldKey, oldScopes)
		}
	}
	if !ok {
		if _, _, isFk := t.Fk(); isFk && !m.warned["orphan:"+table] {
			m.warned["orphan:"+table] = true
			m.log.Warn("a row whose parent is missing or unscoped is not journaled; it reaches devices when it next changes after its parent exists", "table", table)
		}
		return nil
	}
	ver, err := m.version(ctx, t, table, key, c.New, c.Missing)
	if err != nil {
		return err
	}
	m.pending = append(m.pending, journal.Entry{Table: table, Key: key, Op: c.Op, Scopes: scopes, Version: ver})
	return nil
}

// leaveParent journals a scopeFk child leaving its parent (deleted, or
// moved to another): a delete under each scope the parent held in the
// journal's retention, besides the one already stamped (held) and the one
// it moves to (keep). A child whose parent cannot be resolved at all is
// remembered until the parent's own delete or move names its scope.
func (m *Mapper) leaveParent(ctx context.Context, t config.Table, table, key string, old map[string]any, held []string, heldOK bool, keep []string) error {
	fkCol, parent, isFk := t.Fk()
	if !isFk {
		return nil
	}
	v, ok := scope.Value(old, fkCol)
	if !ok {
		return nil
	}
	earlier, err := m.parentScopes(ctx, parent, v)
	if err != nil {
		return err
	}
	for _, s := range earlier {
		if (heldOK && sameStrings(s, held)) || (keep != nil && sameStrings(s, keep)) {
			continue
		}
		m.pending = append(m.pending, journal.Entry{Table: table, Key: key, Op: journal.Delete, Scopes: s})
	}
	if !heldOK && len(earlier) == 0 {
		ck := parent + "\x00" + v
		if m.orphanCount >= orphanLimit {
			if !m.warned["orphans"] {
				m.warned["orphans"] = true
				m.log.Warn("too many rows left parents whose scope is unknown; the oldest are forgotten, and devices may keep them until their next first sync", "limit", orphanLimit)
			}
			clear(m.orphans)
			m.orphanCount = 0
		}
		m.orphans[ck] = append(m.orphans[ck], orphan{table: table, key: key})
		m.orphanCount++
	}
	return nil
}

// adoptOrphans deletes, under the scope a parent had, the children that
// left it while that scope was unknown.
func (m *Mapper) adoptOrphans(parent, key string, scopes []string) {
	ck := parent + "\x00" + key
	for _, o := range m.orphans[ck] {
		m.pending = append(m.pending, journal.Entry{Table: o.table, Key: o.key, Op: journal.Delete, Scopes: scopes})
	}
	m.orphanCount -= len(m.orphans[ck])
	delete(m.orphans, ck)
}

type orphan struct{ table, key string }

// orphanLimit bounds the children remembered for parents not yet seen.
const orphanLimit = 100000

// revoke is access revocation for the scopeFk children of one parent row:
// every child gets a delete under the scope the parent had (lost) and an
// upsert under the scope it has now (gained). Either may be nil. The
// entries join the parent's own in the same transaction, so a device never
// sees the parent move without its children.
func (m *Mapper) revoke(ctx context.Context, parent, key string, lost, gained []string) error {
	for _, c := range m.children[parent] {
		err := m.src.ChildRows(ctx, c.table, c.fkCol, key, func(rows []connector.Row) error {
			for _, row := range rows {
				if lost != nil {
					m.pending = append(m.pending, journal.Entry{Table: c.table, Key: row.Key, Op: journal.Delete, Scopes: lost})
				}
				if gained != nil {
					m.pending = append(m.pending, journal.Entry{Table: c.table, Key: row.Key, Op: journal.Update, Scopes: gained, Version: row.Version})
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("children of %s in %s: %w", parent, c.table, err)
		}
	}
	return nil
}

// restored reports whether a parent's key was deleted before, in this
// transaction or within the journal's memory of deleted keys.
func (m *Mapper) restored(ctx context.Context, table, key string) (bool, error) {
	if _, ok := m.gone[table+"\x00"+key]; ok {
		return true, nil
	}
	if m.History == nil {
		return false, nil
	}
	gone, err := m.History.WasDeleted(ctx, table, key)
	if err != nil {
		return false, fmt.Errorf("journal deleted keys of %s: %w", table, err)
	}
	return gone, nil
}

// parentScopes returns each distinct scope a parent row was journaled
// under, in this transaction or within the journal's retention.
func (m *Mapper) parentScopes(ctx context.Context, parent, key string) ([][]string, error) {
	ck := parent + "\x00" + key
	if s, ok := m.heldBefore[ck]; ok {
		return s, nil
	}
	seen := map[string]bool{}
	var out [][]string
	add := func(e journal.Entry) {
		if e.Table != parent || e.Key != key || len(e.Scopes) == 0 {
			return
		}
		if k := journal.ScopeKey(e.Scopes); !seen[k] {
			seen[k] = true
			out = append(out, e.Scopes)
		}
	}
	if m.History != nil {
		entries, err := m.History.Since(ctx, parent, key, 0)
		if err != nil {
			return nil, fmt.Errorf("journal history of %s: %w", parent, err)
		}
		for _, e := range entries {
			add(e)
		}
	}
	for _, e := range m.pending {
		add(e)
	}
	if m.heldBefore != nil {
		m.heldBefore[ck] = out
	}
	return out, nil
}

// stamp returns the scopes to record for a row, through the parent for a
// scopeFk table. An error means the lookup itself failed (a transient
// database problem). found is false only when the lookup succeeded and the
// row has no scope today.
func (m *Mapper) stamp(t config.Table, vals map[string]any) (stamped []string, found bool, err error) {
	if fkCol, parent, isFk := t.Fk(); isFk {
		row := scope.Row{}
		if v, ok := scope.Value(vals, fkCol); ok {
			row[fkCol] = v
		}
		stamped, found, err = scope.StampVia(m.cfg, t, row, resolver{src: m.src, gone: m.gone, seen: m.seen})
		if err != nil {
			return nil, false, fmt.Errorf("parent lookup for %s: %w", parent, err)
		}
		return stamped, found, nil
	}
	stamped, found = scope.Stamp(t, scope.RowFrom(t, vals))
	return stamped, found, nil
}

// version hashes the synced columns of the row. A synced column the stream
// left out forces a fetch; one excluded from sync cannot change the version
// anyway. A row already gone has no version.
func (m *Mapper) version(ctx context.Context, t config.Table, table, key string, vals map[string]any, missing []string) (string, error) {
	for _, c := range missing {
		if t.Excluded(c) {
			continue
		}
		rows, err := m.src.Fetch(ctx, table, []string{key})
		if err != nil {
			return "", err
		}
		if len(rows) == 1 {
			return rows[0].Version, nil
		}
		return "", nil
	}
	synced := make(version.Row, len(vals))
	for name, v := range vals {
		if !t.Excluded(name) {
			synced[name] = v
		}
	}
	return version.Of(synced), nil
}

// keyOf joins the primary key in the catalog's declared order, as text,
// the way readers render keys.
func keyOf(info config.TableInfo, vals map[string]any) string {
	parts := make([]string, len(info.PrimaryKey))
	for i, col := range info.PrimaryKey {
		parts[i] = text(vals[col])
	}
	return connector.JoinKey(parts)
}

func text(v any) string {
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

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
