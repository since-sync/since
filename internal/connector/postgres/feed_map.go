package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/feed"
	"github.com/since-sync/since/internal/journal"
)

// action tells the session what to do after a message.
type action int

const (
	actNone    action = iota
	actCommit         // append the returned entries with pos, then acknowledge pos
	actAdvance        // nothing changed; persist and acknowledge pos
	actRotate         // a configured table was truncated; rotate the epoch
)

// mapper decodes pgoutput messages into the connector-independent change
// events feed.Mapper turns into journal entries and, when collect is set,
// into the source transaction the applier writes to since_changes. Until
// pull reads since_changes (step 5) both are fed from the same messages.
// All it knows is Postgres's stream: relation messages, tuples, and LSNs.
// It talks to no socket, so it is tested with messages built by hand.
type mapper struct {
	*feed.Mapper
	cfg    *config.Config
	schema string
	tables map[string]config.TableInfo
	rels   map[uint32]*pglogrepl.RelationMessage
	// collect turns on the applier's side: txn gathers the transaction
	// in progress.
	collect bool
	txn     apply.Txn
	// rotate is set when the transaction in progress truncated a
	// configured table; the journal's epoch turns when it commits.
	rotate bool
}

func newMapper(cfg *config.Config, schema string, tables map[string]config.TableInfo, src connector.Source, log *slog.Logger) *mapper {
	return &mapper{Mapper: feed.New(cfg, tables, src, log), cfg: cfg, schema: schema, tables: tables,
		rels: map[uint32]*pglogrepl.RelationMessage{}}
}

// handle consumes one message. On a commit it returns the transaction's
// entries and the LSN to persist and acknowledge: the end of the
// transaction, so a restart never replays it.
func (m *mapper) handle(ctx context.Context, msg pglogrepl.Message) ([]journal.Entry, pglogrepl.LSN, action, error) {
	switch x := msg.(type) {
	case *pglogrepl.RelationMessage:
		m.rels[x.RelationID] = x
		if m.configured(x) {
			names := make([]string, len(x.Columns))
			for i, c := range x.Columns {
				names[i] = c.Name
			}
			m.Columns(x.RelationName, names)
		}
	case *pglogrepl.BeginMessage:
		m.Begin()
		m.txn, m.rotate = apply.Txn{XID: strconv.FormatUint(uint64(x.Xid), 10)}, false
	case *pglogrepl.CommitMessage:
		m.txn.CommitAt = x.CommitTime
		return m.Commit(), x.TransactionEndLSN, actCommit, nil
	case *pglogrepl.InsertMessage:
		m.collectChange(x.RelationID, apply.Insert, nil, x.Tuple)
		return nil, 0, actNone, m.apply(ctx, x.RelationID, journal.Insert, nil, x.Tuple)
	case *pglogrepl.UpdateMessage:
		// The applier needs only the old key, which REPLICA IDENTITY
		// DEFAULT sends when the key changed ('K'); the journal mapper
		// needs the whole old row ('O').
		var oldKey *pglogrepl.TupleData
		if x.OldTupleType == 'O' || x.OldTupleType == 'K' {
			oldKey = x.OldTuple
		}
		m.collectChange(x.RelationID, apply.Update, oldKey, x.NewTuple)
		var old *pglogrepl.TupleData
		if x.OldTupleType == 'O' {
			old = x.OldTuple
		} else if r, ok := m.rels[x.RelationID]; ok && m.configured(r) {
			m.MissingOldRow(r.RelationName, journal.Update, "set REPLICA IDENTITY FULL")
		}
		return nil, 0, actNone, m.apply(ctx, x.RelationID, journal.Update, old, x.NewTuple)
	case *pglogrepl.DeleteMessage:
		if x.OldTupleType == 'O' || x.OldTupleType == 'K' {
			m.collectChange(x.RelationID, apply.Delete, x.OldTuple, nil)
		}
		if x.OldTupleType != 'O' {
			if r, ok := m.rels[x.RelationID]; ok && m.configured(r) {
				m.MissingOldRow(r.RelationName, journal.Delete, "set REPLICA IDENTITY FULL")
			}
			return nil, 0, actNone, nil
		}
		return nil, 0, actNone, m.apply(ctx, x.RelationID, journal.Delete, x.OldTuple, nil)
	case *pglogrepl.TruncateMessage:
		act := actNone
		for _, id := range x.RelationIDs {
			if r, ok := m.rels[id]; ok && m.configured(r) {
				if m.collect {
					m.txn.Changes = append(m.txn.Changes, apply.Change{Table: r.RelationName, Op: apply.Truncate})
				}
				m.rotate, act = true, actRotate
			}
		}
		return nil, 0, act, nil
	}
	return nil, 0, actNone, nil
}

// collectChange adds one row change of a configured table to the
// transaction the applier will write.
func (m *mapper) collectChange(relID uint32, op apply.Op, oldTup, newTup *pglogrepl.TupleData) {
	if !m.collect {
		return
	}
	r, ok := m.rels[relID]
	if !ok || !m.configured(r) {
		return
	}
	m.txn.Changes = append(m.txn.Changes, changeOf(r, m.tables[r.RelationName], m.cfg.Tables[r.RelationName], op, oldTup, newTup))
}

// takeTxn returns the committed transaction for the applier and forgets
// it, with whether it truncated a configured table.
func (m *mapper) takeTxn() (apply.Txn, bool) {
	t, rotate := m.txn, m.rotate
	m.txn, m.rotate = apply.Txn{}, false
	return t, rotate
}

// keepalive is called for a primary keepalive. Outside a transaction the
// server's WAL end is safe to persist and acknowledge: every transaction
// that touched the publication before it has already been delivered.
func (m *mapper) keepalive(serverWALEnd pglogrepl.LSN) (pglogrepl.LSN, action) {
	if m.InTx() {
		return 0, actNone
	}
	return serverWALEnd, actAdvance
}

// configured reports whether a relation is a synced table. Since's own
// schema never is, whatever the configuration says: the publication
// lists the synced tables explicitly, and this is the defence should it
// ever carry since_changes, which the feed must never read back.
func (m *mapper) configured(r *pglogrepl.RelationMessage) bool {
	return r.Namespace != changes.Schema && r.Namespace == m.schema && m.Configured(r.RelationName)
}

// apply decodes one change's tuples and hands it to the feed mapper.
func (m *mapper) apply(ctx context.Context, relID uint32, op journal.Op, oldTup, newTup *pglogrepl.TupleData) error {
	r, ok := m.rels[relID]
	if !ok {
		return fmt.Errorf("feed: change for unknown relation %d", relID)
	}
	if !m.configured(r) {
		return nil
	}
	info := m.tables[r.RelationName]
	c := feed.Change{Table: r.RelationName, Op: op}
	if oldTup != nil {
		c.Old, _ = tupleValues(r, oldTup, info)
	}
	if newTup != nil {
		c.New, c.Missing = tupleValues(r, newTup, info)
	}
	return m.Apply(ctx, c)
}
