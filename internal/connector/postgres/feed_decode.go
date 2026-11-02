package postgres

import (
	"log/slog"
	"strconv"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
	"github.com/since-sync/since/internal/observe"
)

// action tells the session what to do after a message.
type action int

const (
	actNone    action = iota
	actCommit         // the transaction is complete: apply it, then acknowledge pos
	actAdvance        // nothing changed; persist and acknowledge pos
)

// decoder turns pgoutput messages into the source transactions the applier
// writes to since_changes. All it knows is Postgres's stream: relation
// messages, tuples, and LSNs. It talks to no socket, so it is tested with
// messages built by hand.
type decoder struct {
	cfg    *config.Config
	schema string
	tables map[string]config.TableInfo
	rels   map[uint32]*pglogrepl.RelationMessage
	log    *slog.Logger
	obs    *observe.Observer
	// live returns a table's columns as the database has them now, to tell
	// a real schema change from a description that predates the catalog.
	live func(table string) ([]string, error)

	inTx bool
	txn  apply.Txn
	// warned keeps each schema change to one report per table.
	warned map[string]bool
}

func newDecoder(cfg *config.Config, schema string, tables map[string]config.TableInfo, live func(string) ([]string, error), obs *observe.Observer, log *slog.Logger) *decoder {
	if log == nil {
		log = slog.Default()
	}
	return &decoder{cfg: cfg, schema: schema, tables: tables, live: live, obs: obs, log: log,
		rels: map[uint32]*pglogrepl.RelationMessage{}, warned: map[string]bool{}}
}

// handle consumes one message. On a commit it returns the transaction and
// the LSN to persist and acknowledge: the end of the transaction, so a
// restart never replays it.
func (d *decoder) handle(msg pglogrepl.Message) (apply.Txn, pglogrepl.LSN, action) {
	switch x := msg.(type) {
	case *pglogrepl.RelationMessage:
		d.rels[x.RelationID] = x
		if d.configured(x) {
			names := make([]string, len(x.Columns))
			for i, c := range x.Columns {
				names[i] = c.Name
			}
			d.checkColumns(x.RelationName, names)
		}
	case *pglogrepl.BeginMessage:
		d.inTx = true
		d.txn = apply.Txn{XID: strconv.FormatUint(uint64(x.Xid), 10)}
	case *pglogrepl.CommitMessage:
		t := d.txn
		t.CommitAt = x.CommitTime
		d.inTx, d.txn = false, apply.Txn{}
		return t, x.TransactionEndLSN, actCommit
	case *pglogrepl.InsertMessage:
		d.collect(x.RelationID, apply.Insert, nil, x.Tuple)
	case *pglogrepl.UpdateMessage:
		// REPLICA IDENTITY DEFAULT sends the old key ('K') when the key
		// changed; FULL sends the whole old row ('O'). The key is all the
		// applier needs of either.
		var oldKey *pglogrepl.TupleData
		if x.OldTupleType == 'O' || x.OldTupleType == 'K' {
			oldKey = x.OldTuple
		}
		d.collect(x.RelationID, apply.Update, oldKey, x.NewTuple)
	case *pglogrepl.DeleteMessage:
		if x.OldTupleType == 'O' || x.OldTupleType == 'K' {
			d.collect(x.RelationID, apply.Delete, x.OldTuple, nil)
		}
	case *pglogrepl.TruncateMessage:
		for _, id := range x.RelationIDs {
			if r, ok := d.rels[id]; ok && d.configured(r) {
				d.txn.Changes = append(d.txn.Changes, apply.Change{Table: r.RelationName, Op: apply.Truncate})
			}
		}
	}
	return apply.Txn{}, 0, actNone
}

// collect adds one row change of a configured table to the transaction in
// progress.
func (d *decoder) collect(relID uint32, op apply.Op, oldTup, newTup *pglogrepl.TupleData) {
	r, ok := d.rels[relID]
	if !ok || !d.configured(r) {
		return
	}
	d.txn.Changes = append(d.txn.Changes, changeOf(r, d.tables[r.RelationName], d.cfg.Tables[r.RelationName], op, oldTup, newTup))
}

// keepalive is called for a primary keepalive. Outside a transaction the
// server's WAL end is safe to persist and acknowledge: every transaction
// that touched the publication before it has already been delivered.
func (d *decoder) keepalive(serverWALEnd pglogrepl.LSN) (pglogrepl.LSN, action) {
	if d.inTx {
		return 0, actNone
	}
	return serverWALEnd, actAdvance
}

// configured reports whether a relation is a synced table. Since's own
// schema never is, whatever the configuration says: the publication
// lists the synced tables explicitly, and this is the defence should it
// ever carry since_changes, which the feed must never read back.
func (d *decoder) configured(r *pglogrepl.RelationMessage) bool {
	if r.Namespace == changes.Schema || r.Namespace != d.schema {
		return false
	}
	_, ok := d.cfg.Tables[r.RelationName]
	return ok
}

// checkColumns compares the columns a stream describes for a table with
// the catalog read at startup, and reports a change once per table. A
// description that differs only because it predates the catalog (old
// changes replayed after a migration and a restart) is not reported: the
// table must differ now from what the server loaded.
func (d *decoder) checkColumns(table string, names []string) {
	info, ok := d.tables[table]
	if !ok || d.warned[table] || sameColumns(names, info) {
		return
	}
	if d.live != nil {
		if live, err := d.live(table); err == nil && sameColumns(live, info) {
			return
		}
	}
	d.warned[table] = true
	critical(d.obs, d.log, observe.SchemaChanged, "table columns changed since startup; versions may differ from the reader until restart", "table", table)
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

// The feed decodes a pgoutput tuple with pgtext, the same decoder every
// other read path uses: pgoutput prints each value with the type's output
// function under the replication session's settings, which DSN pins, so a
// row hashes to the same version whether it came from the WAL or a SELECT.

// tupleValues decodes a tuple into values by column name, using the
// relation message for names and the catalog for types. toasted lists the
// columns that were an unchanged TOAST value, which pgoutput does not
// send: the map lacks those columns and they cannot be hashed from this
// tuple. The caller decides whether a toasted column actually matters,
// since one excluded from sync does not require a fetch.
func tupleValues(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData, info config.TableInfo) (values map[string]any, toasted []string) {
	values = make(map[string]any, len(tuple.Columns))
	for i, c := range tuple.Columns {
		if i >= len(rel.Columns) {
			break
		}
		name := rel.Columns[i].Name
		switch c.DataType {
		case 'n':
			values[name] = nil
		case 'u':
			toasted = append(toasted, name)
		case 't':
			values[name] = pgtext.Decode(c.Data, false, info.Columns[name])
		case 'b':
			values[name] = c.Data
		}
	}
	return values, toasted
}

// changeOf decodes one pgoutput change into the applier's form. oldTup is
// the old row or old key the stream carried (nil when none: an insert, or
// an update that kept its key under REPLICA IDENTITY DEFAULT); newTup is
// the new row (nil for a delete). Keys are rendered the way the reader
// renders them, so an entry's doc id matches what pull and push use.
// Values keeps only the synced columns, the input of the version; Unknown
// is set when one of them was an unchanged TOAST value the stream left out.
func changeOf(rel *pglogrepl.RelationMessage, info config.TableInfo, t config.Table, op apply.Op, oldTup, newTup *pglogrepl.TupleData) apply.Change {
	c := apply.Change{Table: rel.RelationName, Op: op}
	if oldTup != nil {
		old, _ := tupleValues(rel, oldTup, info)
		c.OldKey = keyText(info, old)
	}
	if newTup == nil {
		return c
	}
	vals, toasted := tupleValues(rel, newTup, info)
	c.Key = keyText(info, vals)
	for name := range vals {
		if t.Excluded(name) {
			delete(vals, name)
		}
	}
	for _, name := range toasted {
		if !t.Excluded(name) {
			c.Unknown = true
		}
	}
	c.Values = vals
	return c
}

// keyText joins the primary key columns' text in the catalog's declared
// order, as the reader does.
func keyText(info config.TableInfo, vals map[string]any) string {
	parts := make([]string, len(info.PrimaryKey))
	for i, col := range info.PrimaryKey {
		parts[i] = asText(vals[col])
	}
	return connector.JoinKey(parts)
}
