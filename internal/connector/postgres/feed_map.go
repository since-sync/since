package postgres

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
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
	pending []journal.Entry
	inTx    bool
	warned  map[string]bool
}

func newMapper(cfg *config.Config, schema string, tables map[string]config.TableInfo, src feedSource, log *slog.Logger) *mapper {
	if log == nil {
		log = slog.Default()
	}
	m := &mapper{cfg: cfg, schema: schema, tables: tables, src: src, log: log,
		rels: map[uint32]*pglogrepl.RelationMessage{}, parents: map[string]bool{}, warned: map[string]bool{}}
	for _, t := range cfg.Tables {
		if _, parent, ok := t.Fk(); ok {
			m.parents[parent] = true
		}
	}
	return m
}

// resolver adapts the source to scope.Resolver.
type resolver struct{ src feedSource }

func (r resolver) ParentScope(table, key string) (scope.Row, bool, error) {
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
	case *pglogrepl.BeginMessage:
		m.pending, m.inTx = nil, true
	case *pglogrepl.CommitMessage:
		entries := m.pending
		m.pending, m.inTx = nil, false
		return entries, x.TransactionEndLSN, actCommit, nil
	case *pglogrepl.InsertMessage:
		return nil, 0, actNone, m.change(ctx, x.RelationID, journal.Insert, nil, x.Tuple)
	case *pglogrepl.UpdateMessage:
		var old *pglogrepl.TupleData
		if x.OldTupleType == 'O' {
			old = x.OldTuple
		}
		return nil, 0, actNone, m.change(ctx, x.RelationID, journal.Update, old, x.NewTuple)
	case *pglogrepl.DeleteMessage:
		if x.OldTupleType != 'O' {
			if r, ok := m.rels[x.RelationID]; ok && m.configured(r) && !m.warned[r.RelationName] {
				m.warned[r.RelationName] = true
				m.log.Error("delete carries only the key; set REPLICA IDENTITY FULL so deletes can be stamped", "table", r.RelationName)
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
	oldOK := false
	if oldTup != nil {
		vals, _ := tupleValues(r, oldTup, info)
		oldKey = keyOf(info, vals)
		oldScopes, oldOK = m.stamp(t, vals)
	}

	if op == journal.Delete {
		if m.parents[table] {
			m.src.Invalidate(table, oldKey)
		}
		if oldOK {
			m.pending = append(m.pending, journal.Entry{Table: table, Key: oldKey, Op: journal.Delete, Scopes: oldScopes})
		}
		return nil
	}

	vals, toasted := tupleValues(r, newTup, info)
	key := keyOf(info, vals)
	if m.parents[table] {
		m.src.Invalidate(table, key)
		if oldKey != "" && oldKey != key {
			m.src.Invalidate(table, oldKey)
		}
	}
	scopes, ok := m.stamp(t, vals)
	if oldOK && (!ok || oldKey != key || !sameStrings(oldScopes, scopes)) {
		m.pending = append(m.pending, journal.Entry{Table: table, Key: oldKey, Op: journal.Delete, Scopes: oldScopes})
	}
	if !ok {
		return nil
	}
	ver, err := m.version(ctx, t, table, key, vals, toasted)
	if err != nil {
		return err
	}
	m.pending = append(m.pending, journal.Entry{Table: table, Key: key, Op: op, Scopes: scopes, Version: ver})
	return nil
}

// stamp returns the scopes to record for a row, through the parent for a
// scopeFk table.
func (m *mapper) stamp(t config.Table, vals map[string]any) ([]string, bool) {
	if fkCol, _, isFk := t.Fk(); isFk {
		row := scope.Row{}
		if v, ok := scope.Value(vals, fkCol); ok {
			row[fkCol] = v
		}
		stamped, ok, err := scope.StampVia(m.cfg, t, row, resolver{m.src})
		if err != nil {
			m.log.Error("parent lookup failed; change not journaled", "err", err)
			return nil, false
		}
		return stamped, ok
	}
	return scope.Stamp(t, scope.RowFrom(t, vals))
}

// version hashes the synced columns of the WAL tuple. When pgoutput left
// a TOAST column out, the row is fetched once instead; a row that is
// already gone has no version.
func (m *mapper) version(ctx context.Context, t config.Table, table, key string, vals map[string]any, toasted bool) (string, error) {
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
