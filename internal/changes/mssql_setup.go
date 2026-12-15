package changes

import (
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

// What Since owns in a SQL Server application database
// (docs/design/sqlserver.md, sections 2 and 10).
const (
	// SQLServerRole is the database role setup creates for Since (design
	// section 10.3).
	SQLServerRole = "since_sync"
	// DefaultChangeRetentionDays is the Change Tracking retention setup
	// turns on when the configuration names none (design 10.2).
	DefaultChangeRetentionDays = 2
)

// SQLServerSeedDocs lists the bookkeeping rows SQLServerSetupScript seeds,
// in the order it prints them. DocIdentity holds {"id": 32 hex}, drawn by
// NEWID() when the script first runs (design 3.4).
var SQLServerSeedDocs = []string{DocLease, DocPosition, DocAppliedThrough, DocPurgeHorizon, DocIdentity}

// SQLServerIndex is one index of since_changes as SQL Server holds it
// (design 2.3): setup creates it and check-config compares what the server
// has with it.
type SQLServerIndex struct {
	Name string
	// Keys are the key columns, all ascending, in order; Include the
	// included columns.
	Keys, Include []string
	Unique        bool
	// Filter is the filtered index's WHERE clause as the script writes it
	// ("" for none).
	Filter string
}

// SQLServerIndexes are the nonclustered indexes of since_changes (design
// 2.3), in the order the setup script prints them. The table itself is
// clustered on row_id.
var SQLServerIndexes = []SQLServerIndex{
	{Name: IndexPrimaryKey, Keys: []string{"source_table", "doc_id", "scope"}, Unique: true},
	{Name: IndexLive, Keys: []string{"source_table", "doc_id"}, Unique: true, Filter: "deleted = 0"},
	{Name: IndexScopePosition, Keys: []string{"scope", "position", "doc_id"}, Include: []string{"deleted"}},
	{Name: IndexPosition, Keys: []string{"position", "scope", "doc_id"}},
	{Name: IndexParent, Keys: []string{"source_table", "parent"}, Filter: "parent IS NOT NULL"},
}

// SQLServerSetup is what SQLServerSetupScript prepares.
type SQLServerSetup struct {
	// Schema is the schema of the synced tables; empty is dbo.
	Schema string
	// Role is the database user Since connects as. Empty prints no role
	// and no grants.
	Role string
	// Tables are the synced tables: Change Tracking is enabled on each,
	// and the role may read them. Writable are those pushes write, which
	// the role may also insert into and update. Both are sorted and
	// de-duplicated here, so the output depends only on the sets.
	Tables, Writable []string
	// RetentionDays is the Change Tracking retention turned on with the
	// database's Change Tracking; zero is DefaultChangeRetentionDays.
	RetentionDays int
}

// sqlIdent quotes a SQL Server identifier.
func sqlIdent(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }

// sqlString quotes a SQL Server Unicode string literal.
func sqlString(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

// sqlBytes is the varbinary literal of the UTF-8 bytes of s, which is how
// since_changes holds its text columns (design 2.2). A comment shows the
// text.
func sqlBytes(s string) string {
	return "0x" + strings.ToUpper(hex.EncodeToString([]byte(s))) + " /* '" + strings.ReplaceAll(s, "*/", "* /") + "' */"
}

// sortedSet sorts and de-duplicates names.
func sortedSet(names []string) []string {
	out := slices.Clone(names)
	slices.Sort(out)
	return slices.Compact(out)
}

// createSpec renders the index as the CREATE INDEX statement the script
// prints.
func (d SQLServerIndex) createSpec(table string) string {
	s := "CREATE "
	if d.Unique {
		s += "UNIQUE "
	}
	s += "NONCLUSTERED INDEX " + d.Name + " ON " + table + " (" + strings.Join(d.Keys, ", ") + ")"
	if len(d.Include) > 0 {
		s += " INCLUDE (" + strings.Join(d.Include, ", ") + ")"
	}
	if d.Filter != "" {
		s += " WHERE " + d.Filter
	}
	return s + ";"
}

// SQLServerSetupScript returns the T-SQL script that prepares a SQL Server
// database for Since (design 10.2): snapshot isolation and Change Tracking
// on the database, Change Tracking on each synced table, the since schema
// with since_changes, its indexes and seeded bookkeeping rows, and, when a
// role is given, the since_sync role with the least rights of design 10.3
// and the user added to it. It is the one place the SQL Server setup is
// written. Like SetupSQL it is read and applied by a database owner
// (sqlcmd -b -S server -d app -i since-setup.sql); Since never applies it.
//
// It never connects and only adds: every statement is guarded by a look at
// the catalog views, so running it again changes nothing that is in place,
// and it never drops, disables or alters anything that exists. Batches are
// separated by GO lines, as sqlcmd and SSMS read them (SplitBatches splits
// them for a tool that sends batches itself). The output has no timestamp
// and no random value: the identity's id is drawn by NEWID() when the
// script runs, and kept from then on, so the same inputs give the same
// bytes.
func SQLServerSetupScript(o SQLServerSetup) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	schema := o.Schema
	if schema == "" {
		schema = "dbo"
	}
	days := o.RetentionDays
	if days <= 0 {
		days = DefaultChangeRetentionDays
	}
	tables, writable := sortedSet(o.Tables), sortedSet(o.Writable)
	qt := sqlIdent(Schema) + "." + sqlIdent(Table)
	objName := sqlString(qt)
	table := func(t string) string { return sqlIdent(schema) + "." + sqlIdent(t) }

	w("-- Generated by `since setup`. Review it, then apply it as a database owner:\n")
	w("--   sqlcmd -b -S server -d app -i since-setup.sql\n")
	w("-- Running it again is safe: every statement first looks at the catalog and\n")
	w("-- only adds what is missing. It never drops, disables or alters anything\n")
	w("-- already there, and a re-run never resets the rows Since keeps. Since\n")
	w("-- itself updates the rows of since_changes constantly once it runs; the\n")
	w("-- script does not. Batches are separated by GO lines.\n\n")

	w("-- Filtered indexes need these options in the session that creates them\n")
	w("-- (sqlcmd turns QUOTED_IDENTIFIER off unless told otherwise).\n")
	w("SET ANSI_NULLS ON;\nSET ANSI_PADDING ON;\nSET ANSI_WARNINGS ON;\nSET ARITHABORT ON;\n")
	w("SET CONCAT_NULL_YIELDS_NULL ON;\nSET NUMERIC_ROUNDABORT OFF;\nSET QUOTED_IDENTIFIER ON;\n")
	w("SET XACT_ABORT ON;\nGO\n\n")

	if len(tables) > 0 {
		w("-- 0. Checked before anything changes. Change Tracking cannot follow a table\n")
		w("-- without a primary key, so a configured table that has none stops the\n")
		w("-- script here (sqlcmd -b ends at the first error), naming the table.\n")
		for _, t := range tables {
			w("IF OBJECT_ID(%s, N'U') IS NOT NULL AND NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(%s) AND type = N'PK')\n", sqlString(table(t)), sqlString(table(t)))
			w("  RAISERROR(N'since setup: table %%s has no primary key, and Change Tracking needs one. Add a primary key to it, or remove the table from the config, then run this script again. Nothing was changed.', 16, 1, %s);\n", sqlString(table(t)))
		}
		w("GO\n\n")
	}

	w("-- 1. Once per database; needs ALTER DATABASE (a database owner).\n")
	w("-- Snapshot isolation lets pulls and the feed's polls read one point in\n")
	w("-- time without taking locks. Turning it on waits for the transactions\n")
	w("-- open at that moment to finish. READ_COMMITTED_SNAPSHOT is not changed.\n")
	w("IF EXISTS (SELECT 1 FROM sys.databases WHERE database_id = DB_ID() AND snapshot_isolation_state = 0)\n")
	w("  ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON;\nGO\n\n")
	w("-- Change Tracking is what the feed polls. It is turned on with a retention\n")
	w("-- of %d day(s) only when it is off: a re-run never changes the retention of a\n", days)
	w("-- database where it is already on. To change it later:\n")
	w("--   ALTER DATABASE CURRENT SET CHANGE_TRACKING (CHANGE_RETENTION = %d DAYS);\n", days)
	w("IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_databases WHERE database_id = DB_ID())\n")
	w("  ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON (CHANGE_RETENTION = %d DAYS, AUTO_CLEANUP = ON);\nGO\n\n", days)

	// Change Tracking on the tables comes last: it is the one step that can
	// fail for a single table (no primary key, no ALTER right), and the
	// schema, the role and the grants must not wait behind it.
	enableTables := func() {
		if len(tables) == 0 {
			w("-- 4. No tables are configured, so Change Tracking is enabled on none.\n\n")
		} else {
			w("-- 4. Once per synced table; needs ALTER on the table. Enabling Change\n")
			w("-- Tracking takes a schema-modify lock on the table for a moment: run it in\n")
			w("-- a maintenance window. Column tracking stays off: Since reads whole rows.\n")
			w("-- One batch per table, so one table that fails does not skip the others.\n")
			w("-- A table where it is already on is left as it is.\n")
			for _, t := range tables {
				w("IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID(%s))\n", sqlString(table(t)))
				w("  ALTER TABLE %s ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF);\n", table(t))
				w("GO\n")
			}
			w("\n")
		}

	}

	w("-- 2. The schema and table Since owns. Nothing is added to your tables, and\n")
	w("-- Change Tracking is never enabled on this one. Text columns hold UTF-8\n")
	w("-- bytes so they compare byte by byte, with no collation involved.\n")
	w("IF SCHEMA_ID(%s) IS NULL\n", sqlString(Schema))
	w("  EXEC(N'CREATE SCHEMA %s AUTHORIZATION [dbo]');\nGO\n\n", sqlIdent(Schema))
	w("IF OBJECT_ID(%s, N'U') IS NULL\n", objName)
	w("BEGIN\n")
	w("  CREATE TABLE %s (\n", qt)
	w("    row_id       bigint IDENTITY(1,1) NOT NULL,\n")
	w("    source_table varbinary(128)  NOT NULL,   -- UTF-8; '%s' for Since's own bookkeeping rows\n", Bookkeeping)
	w("    doc_id       varbinary(1000) NOT NULL,   -- UTF-8 of the canonical key text\n")
	w("    scope        varbinary(500)  NOT NULL,   -- UTF-8 of the canonical scope key; '*' for scopes:false tables; '' when in no scope\n")
	w("    version      char(34)        NULL,       -- h:<32 hex>\n")
	w("    edits        int             NULL,       -- how many times it changed; server-internal\n")
	w("    position     bigint          NULL,       -- the cursor\n")
	w("    txn          bigint          NULL,       -- position of the first change of the same poll\n")
	w("    changed_at   datetime2(6)    NULL,       -- UTC\n")
	w("    parent       varbinary(1000) NULL,       -- UTF-8 of the scopeFk parent key, for children\n")
	w("    deleted      bit             NOT NULL CONSTRAINT since_changes_deleted_df DEFAULT 0,\n")
	w("    data         nvarchar(max)   NULL,       -- bookkeeping JSON on '%s' rows\n", Bookkeeping)
	w("    CONSTRAINT since_changes_row PRIMARY KEY CLUSTERED (row_id)\n")
	w("  );\n")
	w("  -- Purge touches thousands of rows at once; a table lock would block pushes.\n")
	w("  ALTER TABLE %s SET (LOCK_ESCALATION = DISABLE);\n", qt)
	w("END\nGO\n\n")

	w("-- The indexes of since_changes. An index of the same name is left as it is,\n")
	w("-- whatever its keys: check-config reports one that differs.\n")
	for _, idx := range SQLServerIndexes {
		w("IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(%s) AND name = %s)\n", objName, sqlString(idx.Name))
		w("  %s\n", idx.createSpec(qt))
	}
	w("GO\n\n")

	w("-- Bookkeeping rows, inserted only if missing: a re-run never resets the\n")
	w("-- live counters of a running Since, and never draws a new identity.\n")
	seedData := map[string]string{
		DocLease:          `N'{}'`,
		DocPosition:       `N'{"n": 0}'`,
		DocAppliedThrough: `N'{"n": 0}'`,
		DocPurgeHorizon:   `N'{"n": 0}'`,
		DocIdentity:       `N'{"id": "' + LOWER(REPLACE(CONVERT(char(36), NEWID()), '-', '')) + N'"}'`,
	}
	for _, doc := range SQLServerSeedDocs {
		where := fmt.Sprintf("source_table = %s AND doc_id = %s AND scope = 0x", sqlBytes(Bookkeeping), sqlBytes(doc))
		w("IF NOT EXISTS (SELECT 1 FROM %s WHERE %s)\n", qt, where)
		w("  INSERT INTO %s (source_table, doc_id, scope, data) VALUES (%s, %s, 0x, %s);\n",
			qt, sqlBytes(Bookkeeping), sqlBytes(doc), seedData[doc])
	}
	w("GO\n\n")

	if o.Role == "" {
		w("-- No role was given, so no role and no grants are printed. Run\n")
		w("-- `since setup -role NAME` for the database user Since connects as.\n\n")
		enableTables()
		return b.String()
	}
	role := sqlIdent(SQLServerRole)
	w("-- 3. The role Since connects with: the least rights it needs (no ALTER\n")
	w("-- DATABASE, no db_owner, no sysadmin). Grants that exist stay; nothing is\n")
	w("-- revoked.\n")
	w("IF DATABASE_PRINCIPAL_ID(%s) IS NULL\n", sqlString(SQLServerRole))
	w("  EXEC(N'CREATE ROLE %s');\nGO\n\n", role)
	for _, t := range tables {
		w("GRANT SELECT, VIEW CHANGE TRACKING, VIEW DEFINITION ON OBJECT::%s TO %s;\n", table(t), role)
	}
	for _, t := range writable {
		w("GRANT INSERT, UPDATE ON OBJECT::%s TO %s;  -- push; never DELETE\n", table(t), role)
	}
	w("GRANT SELECT, INSERT, UPDATE, DELETE ON SCHEMA::%s TO %s;\n", sqlIdent(Schema), role)
	w("IF NOT EXISTS (SELECT 1 FROM sys.database_role_members AS rm\n")
	w("                 JOIN sys.database_principals AS r ON r.principal_id = rm.role_principal_id\n")
	w("                 JOIN sys.database_principals AS m ON m.principal_id = rm.member_principal_id\n")
	w("                WHERE r.name = %s AND m.name = %s)\n", sqlString(SQLServerRole), sqlString(o.Role))
	w("  ALTER ROLE %s ADD MEMBER %s;\nGO\n\n", role, sqlIdent(o.Role))

	enableTables()

	w("-- Optional. Let check-config read the version store and log figures:\n")
	w("-- GRANT VIEW DATABASE STATE TO %s;\n", role)
	w("-- Optional, in master, for the login of that user. Let a standby end the\n")
	w("-- session of a writer that hangs inside a transaction (design 3.5);\n")
	w("-- without it Since names the session and the KILL line for you to run:\n")
	w("-- GRANT VIEW SERVER STATE, ALTER ANY CONNECTION TO [the login of %s];\n", strings.ReplaceAll(o.Role, "]", "]]"))
	return b.String()
}

// SplitBatches splits a script at its GO lines, as sqlcmd does, for a tool
// that sends the batches itself. Empty batches are dropped.
func SplitBatches(script string) []string {
	var out []string
	var cur strings.Builder
	flush := func() {
		if s := strings.TrimSpace(cur.String()); s != "" {
			out = append(out, cur.String())
		}
		cur.Reset()
	}
	for _, line := range strings.SplitAfter(script, "\n") {
		if strings.EqualFold(strings.TrimSpace(line), "GO") {
			flush()
			continue
		}
		cur.WriteString(line)
	}
	flush()
	return out
}
