package postgres

import (
	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
)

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
