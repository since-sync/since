package postgres

import (
	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/config"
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
