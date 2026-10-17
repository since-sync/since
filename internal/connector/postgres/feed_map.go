package postgres

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pglogrepl"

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
// events feed.Mapper turns into journal entries. All it knows is
// Postgres's stream: relation messages, tuples, and LSNs. It talks to no
// socket, so it is tested with messages built by hand.
type mapper struct {
	*feed.Mapper
	schema string
	tables map[string]config.TableInfo
	rels   map[uint32]*pglogrepl.RelationMessage
}

func newMapper(cfg *config.Config, schema string, tables map[string]config.TableInfo, src connector.Source, log *slog.Logger) *mapper {
	return &mapper{Mapper: feed.New(cfg, tables, src, log), schema: schema, tables: tables,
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
	case *pglogrepl.CommitMessage:
		return m.Commit(), x.TransactionEndLSN, actCommit, nil
	case *pglogrepl.InsertMessage:
		return nil, 0, actNone, m.apply(ctx, x.RelationID, journal.Insert, nil, x.Tuple)
	case *pglogrepl.UpdateMessage:
		var old *pglogrepl.TupleData
		if x.OldTupleType == 'O' {
			old = x.OldTuple
		} else if r, ok := m.rels[x.RelationID]; ok && m.configured(r) {
			m.MissingOldRow(r.RelationName, journal.Update, "set REPLICA IDENTITY FULL")
		}
		return nil, 0, actNone, m.apply(ctx, x.RelationID, journal.Update, old, x.NewTuple)
	case *pglogrepl.DeleteMessage:
		if x.OldTupleType != 'O' {
			if r, ok := m.rels[x.RelationID]; ok && m.configured(r) {
				m.MissingOldRow(r.RelationName, journal.Delete, "set REPLICA IDENTITY FULL")
			}
			return nil, 0, actNone, nil
		}
		return nil, 0, actNone, m.apply(ctx, x.RelationID, journal.Delete, x.OldTuple, nil)
	case *pglogrepl.TruncateMessage:
		for _, id := range x.RelationIDs {
			if r, ok := m.rels[id]; ok && m.configured(r) {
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
	if m.InTx() {
		return 0, actNone
	}
	return serverWALEnd, actAdvance
}

func (m *mapper) configured(r *pglogrepl.RelationMessage) bool {
	return r.Namespace == m.schema && m.Configured(r.RelationName)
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
