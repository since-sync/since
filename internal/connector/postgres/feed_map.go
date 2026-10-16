package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"sort"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/observe"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// feedSource is what the mapper needs from the reader: the parent lookup
// for scopeFk children, cache invalidation when a parent changes, and a
// fetch for rows whose WAL tuple is incomplete. *Reader satisfies it.
type feedSource interface {
	ParentScope(table, key string) (map[string]string, bool, error)
	Invalidate(table, key string)
	Fetch(ctx context.Context, table string, keys []string) ([]connector.Row, error)
	// ChildRows calls each with the rows of table whose fkCol holds
	// parentKey, a page at a time.
	ChildRows(ctx context.Context, table, fkCol, parentKey string, each func([]connector.Row) error) error
	// LiveColumns returns the table's columns as the database has them
	// now (generated columns aside).
	LiveColumns(table string) ([]string, error)
}

// childRef is a scopeFk table and the column that points at its parent.
type childRef struct {
	table string
	fkCol string
}

// action tells the session what to do after a message.
type action int

const (
	actNone    action = iota
	actCommit         // append the returned entries with pos, then acknowledge pos
	actAdvance        // nothing changed; persist and acknowledge pos
	actRotate         // a configured table was truncated; rotate the epoch
)

// mapper turns pgoutput messages into journal entries. It keeps the
// relation cache and the entries of the transaction in progress and talks
// to no socket, so it is tested with messages built by hand.
type mapper struct {
	cfg     *config.Config
	schema  string
	tables  map[string]config.TableInfo
	src     feedSource
	log     *slog.Logger
	rels    map[uint32]*pglogrepl.RelationMessage
	parents map[string]bool // tables some scopeFk table points at
	// children lists, per parent table, the scopeFk tables beneath it.
	children map[string][]childRef
	// gone holds the scope of every parent row deleted in the transaction
	// in progress. A cascade deletes the children after the parent, when
	// the parent can no longer be looked up; their deletes are stamped
	// from here.
	gone map[string]scope.Row
	rank map[string]int
	// history is the journal, read to find the scopes a parent held
	// before; nil in tests that do not need it.
	history journal.Store
	// heldBefore caches parentScopes for the transaction in progress, so a
	// cascade of many children reads the parent's history once.
	heldBefore map[string][][]string
	pending    []journal.Entry
	inTx       bool
	warned     map[string]bool
	obs        *observe.Observer
}

func newMapper(cfg *config.Config, schema string, tables map[string]config.TableInfo, src feedSource, log *slog.Logger) *mapper {
	if log == nil {
		log = slog.Default()
	}
	m := &mapper{cfg: cfg, schema: schema, tables: tables, src: src, log: log,
		rels: map[uint32]*pglogrepl.RelationMessage{}, parents: map[string]bool{}, warned: map[string]bool{},
		children: map[string][]childRef{}, gone: map[string]scope.Row{}, rank: cfg.FKRanks(tables)}
	for _, name := range cfg.TableNames() {
		if fkCol, parent, ok := cfg.Tables[name].Fk(); ok {
			m.parents[parent] = true
			m.children[parent] = append(m.children[parent], childRef{table: name, fkCol: fkCol})
		}
	}
	return m
}

// resolver adapts the source to scope.Resolver, answering first from the
// parents deleted earlier in the same transaction.
type resolver struct {
	src  feedSource
	gone map[string]scope.Row
}

func (r resolver) ParentScope(table, key string) (scope.Row, bool, error) {
	if row, ok := r.gone[table+"\x00"+key]; ok {
		return row, true, nil
	}
	ps, ok, err := r.src.ParentScope(table, key)
	return scope.Row(ps), ok, err
}

// handle consumes one message. On a commit it returns the transaction's
// entries and the LSN to persist and acknowledge: the end of the
// transaction, so a restart never replays it.
func (m *mapper) handle(ctx context.Context, msg pglogrepl.Message) ([]journal.Entry, pglogrepl.LSN, action, error) {
	switch x := msg.(type) {
	case *pglogrepl.RelationMessage:
		m.rels[x.RelationID] = x
		m.checkSchema(x)
	case *pglogrepl.BeginMessage:
		m.pending, m.inTx, m.gone, m.heldBefore = nil, true, map[string]scope.Row{}, map[string][][]string{}
	case *pglogrepl.CommitMessage:
		// Journal a transaction's entries in the order a device can apply
		// them under foreign keys (a cascade's children deleted before
		// their parent), so no page boundary can split them the wrong way.
		sort.SliceStable(m.pending, func(a, b int) bool {
			ea, eb := m.pending[a], m.pending[b]
			return config.ApplyBefore(ea.Op == journal.Delete, m.rank[ea.Table], eb.Op == journal.Delete, m.rank[eb.Table])
		})
		entries := m.pending
		m.pending, m.inTx, m.gone, m.heldBefore = nil, false, map[string]scope.Row{}, nil
		return entries, x.TransactionEndLSN, actCommit, nil
	case *pglogrepl.InsertMessage:
		return nil, 0, actNone, m.change(ctx, x.RelationID, journal.Insert, nil, x.Tuple)
	case *pglogrepl.UpdateMessage:
		var old *pglogrepl.TupleData
		if x.OldTupleType == 'O' {
			old = x.OldTuple
		} else if r, ok := m.rels[x.RelationID]; ok && m.configured(r) && !m.warned["update-identity:"+r.RelationName] {
			m.warned["update-identity:"+r.RelationName] = true
			m.log.Error("update carries no old row; set REPLICA IDENTITY FULL so a scope move can be stamped", "table", r.RelationName)
			m.obs.Warning("table " + r.RelationName + " lacks REPLICA IDENTITY FULL: scope moves cannot be stamped")
		}
		return nil, 0, actNone, m.change(ctx, x.RelationID, journal.Update, old, x.NewTuple)
	case *pglogrepl.DeleteMessage:
		if x.OldTupleType != 'O' {
			if r, ok := m.rels[x.RelationID]; ok && m.configured(r) && !m.warned["delete-identity:"+r.RelationName] {
				m.warned["delete-identity:"+r.RelationName] = true
				m.log.Error("delete carries only the key; set REPLICA IDENTITY FULL so deletes can be stamped", "table", r.RelationName)
				m.obs.Warning("table " + r.RelationName + " lacks REPLICA IDENTITY FULL: deletes cannot be stamped")
			}
			return nil, 0, actNone, nil
		}
		return nil, 0, actNone, m.change(ctx, x.RelationID, journal.Delete, x.OldTuple, nil)
	case *pglogrepl.TruncateMessage:
		for _, id := range x.RelationIDs {
			if r, ok := m.rels[id]; ok && m.configured(r) {
				m.log.Warn("configured table truncated; every client will bootstrap", "table", r.RelationName)
				return nil, 0, actRotate, nil
			}
		}
	}
	return nil, 0, actNone, nil
}

// keepalive is called for a primary keepalive. Outside a transaction the
// server's WAL end is safe to persist and acknowledge: every transaction
// that touched the publication before it has already been delivered.
func (m *mapper) keepalive(serverWALEnd pglogrepl.LSN) (pglogrepl.LSN, action) {
	if m.inTx {
		return 0, actNone
	}
	return serverWALEnd, actAdvance
}

func (m *mapper) configured(r *pglogrepl.RelationMessage) bool {
	if r.Namespace != m.schema {
		return false
	}
	_, ok := m.cfg.Tables[r.RelationName]
	return ok
}

// checkSchema logs once per table when a RelationMessage's columns no
// longer match the catalog snapshot taken at startup, which means a
// column was added, removed or renamed since the feed started. It does
// not stop the feed: the mismatch only means the version this table hashes
// may differ from what the reader would hash until the feed restarts and
// reloads the catalog.
func (m *mapper) checkSchema(r *pglogrepl.RelationMessage) {
	if !m.configured(r) {
		return
	}
	info, ok := m.tables[r.RelationName]
	if !ok {
		return
	}
	key := "schema:" + r.RelationName
	if m.warned[key] {
		return
	}
	names := make([]string, len(r.Columns))
	for i, c := range r.Columns {
		names[i] = c.Name
	}
	if sameColumns(names, info) {
		return
	}
	// The message may describe the table as it was when old WAL was
	// written: a server stopped, the table migrated, the server started,
	// and the feed replays changes from before the migration. That is not
	// drift. Only a table that differs now from what the server loaded is.
	if live, err := m.src.LiveColumns(r.RelationName); err == nil && sameColumns(live, info) {
		return
	}
	m.warned[key] = true
	critical(m.obs, m.log, observe.SchemaChanged, "table columns changed since startup; versions may differ from the reader until restart", "table", r.RelationName)
}

// sameColumns reports whether names are exactly the catalog's columns.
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

// change builds the entries for one row change and appends them to the
// transaction. oldTup is the pre-image (REPLICA IDENTITY FULL), nil when
// the message carries none; newTup is nil for a delete.
func (m *mapper) change(ctx context.Context, relID uint32, op journal.Op, oldTup, newTup *pglogrepl.TupleData) error {
	r, ok := m.rels[relID]
	if !ok {
		return fmt.Errorf("feed: change for unknown relation %d", relID)
	}
	if !m.configured(r) {
		return nil
	}
	table := r.RelationName
	t := m.cfg.Tables[table]
	info := m.tables[table]

	var oldKey string
	var oldScopes []string
	var oldVals map[string]any
	oldOK := false
	if oldTup != nil {
		oldVals, _ = tupleValues(r, oldTup, info)
		oldKey = keyOf(info, oldVals)
		var err error
		oldScopes, oldOK, err = m.stamp(t, oldVals)
		if err != nil {
			return err
		}
	}

	if m.parents[table] && m.heldBefore != nil {
		// A parent's history is about to grow.
		clear(m.heldBefore)
	}
	if op == journal.Delete {
		if m.parents[table] {
			m.src.Invalidate(table, oldKey)
			// Children deleted later in this transaction (a cascade) are
			// stamped with this scope.
			m.gone[table+"\x00"+oldKey] = scope.RowFrom(t, oldVals)
		}
		// A scopeFk child's delete also reaches every scope its parent held
		// recently. When the feed lags, a parent can move and a child be
		// deleted before either is processed; the move's revocation then
		// no longer finds the child, and devices of the old scope would
		// keep it.
		if fkCol, parent, isFk := t.Fk(); isFk {
			if v, ok := scope.Value(oldVals, fkCol); ok {
				earlier, err := m.parentScopes(ctx, parent, v)
				if err != nil {
					return err
				}
				for _, s := range earlier {
					if !oldOK || !sameStrings(s, oldScopes) {
						m.pending = append(m.pending, journal.Entry{Table: table, Key: oldKey, Op: journal.Delete, Scopes: s})
					}
				}
			}
		}
		if oldOK {
			m.pending = append(m.pending, journal.Entry{Table: table, Key: oldKey, Op: journal.Delete, Scopes: oldScopes})
			// Children still in the database (no cascade, or no declared
			// foreign key) lose their parent and with it every device's
			// access.
			if err := m.revoke(ctx, table, oldKey, oldScopes, nil); err != nil {
				return err
			}
		}
		return nil
	}

	vals, toastedCols := tupleValues(r, newTup, info)
	key := keyOf(info, vals)
	if m.parents[table] {
		m.src.Invalidate(table, key)
		if oldKey != "" && oldKey != key {
			m.src.Invalidate(table, oldKey)
		}
	}
	scopes, ok, err := m.stamp(t, vals)
	if err != nil {
		return err
	}
	moved := oldOK && (!ok || oldKey != key || !sameStrings(oldScopes, scopes))
	if moved {
		m.pending = append(m.pending, journal.Entry{Table: table, Key: oldKey, Op: journal.Delete, Scopes: oldScopes})
	}
	if m.parents[table] && (moved || (oldTup != nil && !oldOK && ok)) {
		// The parent's scope changed: its scopeFk children follow it. Devices
		// that lost access drop them; devices that gained it receive them.
		var gained []string
		if ok {
			gained = scopes
		}
		var lost []string
		if oldOK {
			lost = oldScopes
		}
		if err := m.revoke(ctx, table, key, lost, gained); err != nil {
			return err
		}
	}
	if !ok {
		return nil
	}
	ver, err := m.version(ctx, t, table, key, vals, toastedCols)
	if err != nil {
		return err
	}
	m.pending = append(m.pending, journal.Entry{Table: table, Key: key, Op: op, Scopes: scopes, Version: ver})
	return nil
}

// revoke is access revocation for the scopeFk children of one parent row:
// every child gets a delete under the scope the parent had (lost) and an
// upsert under the scope it has now (gained). Either may be nil. The
// entries join the parent's own in the same transaction, so a device never
// sees the parent move without its children.
func (m *mapper) revoke(ctx context.Context, parent, key string, lost, gained []string) error {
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

// parentScopes returns each distinct scope a parent row was journaled
// under, in this transaction or within the journal's retention.
func (m *mapper) parentScopes(ctx context.Context, parent, key string) ([][]string, error) {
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
	if m.history != nil {
		entries, err := m.history.Since(ctx, parent, key, 0)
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
// database problem); the caller must propagate it so the transaction is
// retried rather than lost. found is false only when the parent lookup
// succeeded and found no entry, in which case the row has no scope today.
func (m *mapper) stamp(t config.Table, vals map[string]any) (stamped []string, found bool, err error) {
	if fkCol, parent, isFk := t.Fk(); isFk {
		row := scope.Row{}
		if v, ok := scope.Value(vals, fkCol); ok {
			row[fkCol] = v
		}
		stamped, found, err = scope.StampVia(m.cfg, t, row, resolver{src: m.src, gone: m.gone})
		if err != nil {
			return nil, false, fmt.Errorf("parent lookup for %s: %w", parent, err)
		}
		return stamped, found, nil
	}
	stamped, found = scope.Stamp(t, scope.RowFrom(t, vals))
	return stamped, found, nil
}

// version hashes the synced columns of the WAL tuple. toastedCols are the
// columns pgoutput left out as an unchanged TOAST value; only one that is
// actually synced (not excluded) forces a fetch, since a toasted column
// excluded from sync cannot change the version anyway. A row that is
// already gone has no version.
func (m *mapper) version(ctx context.Context, t config.Table, table, key string, vals map[string]any, toastedCols []string) (string, error) {
	toasted := false
	for _, c := range toastedCols {
		if !t.Excluded(c) {
			toasted = true
			break
		}
	}
	if toasted {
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
// the same way the reader renders keys.
func keyOf(info config.TableInfo, vals map[string]any) string {
	parts := make([]string, len(info.PrimaryKey))
	for i, col := range info.PrimaryKey {
		parts[i] = asText(vals[col])
	}
	return connector.JoinKey(parts)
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
