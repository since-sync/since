package sqlserver

// check-config for SQL Server (docs/design/sqlserver.md section 10.4): the
// hooks the shared catalog check calls. Every problem names its fix, and a
// problem a database administrator will ask about carries the answer from
// design 10.6, so the person reading check-config can pass it on.

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
)

// setupFix is what to do about anything setup creates.
const setupFix = "run `since setup` and apply the script it prints (sqlcmd -b -S server -d app -i since-setup.sql) as a database owner"

// The answers to the questions a DBA asks (design 10.6), printed with the
// check that makes them ask.
const (
	hintSnapshot = "DBA question: what does ALLOW_SNAPSHOT_ISOLATION cost? " +
		"14 bytes per row version, and old row versions kept in tempdb; size tempdb for it. Since's own snapshots last seconds"
	hintEnableCT = "DBA question: is ENABLE CHANGE_TRACKING safe on a live table? " +
		"It takes a schema-modify lock on the table; run it in a maintenance window"
	hintBreaks = "DBA question: what breaks the feed? " +
		"A primary key change, or a nightly TRUNCATE and reload, costs a rebuild of that table each time; list such jobs before go-live"
	hintServerRights = "DBA question: does Since need server-level rights? " +
		"No. ALTER ANY CONNECTION and VIEW SERVER STATE are optional; without them the hung-writer alert carries the KILL line for you to run"
	hintRetention = "DBA question: what retention? " +
		"Raise CHANGE_RETENTION to 7 days if Since can be down over a long weekend; an outage longer than the retention costs a rebuild, never a device re-download"
)

// minMajor is the oldest SQL Server major version Since supports (13 is
// SQL Server 2016), and minCompat the lowest compatibility level (130).
const (
	minMajor  = 13
	minCompat = 130
)

var (
	_ config.Catalog      = (*Catalog)(nil)
	_ config.ChangeStore  = (*Catalog)(nil)
	_ config.TableChecker = (*Catalog)(nil)
	_ config.Phrases      = (*Catalog)(nil)
	_ config.Warner       = (*Catalog)(nil)
	_ config.ReadChecker  = (*Catalog)(nil)
	_ config.WriteChecker = (*Catalog)(nil)
)

// isAzure reports a server where the version number says nothing: Azure
// SQL Database and Managed Instance always run the newest engine.
func (s Server) isAzure() bool {
	return s.EngineEdition == engineAzureSQLDatabase || s.EngineEdition == engineManagedInstance
}

// with appends the answer a DBA will ask for to a problem.
func with(problem, hint string) string { return problem + " (" + hint + ")" }

// pollInterval is how often the feed polls.
func (c *Catalog) pollInterval() time.Duration {
	n := config.DefaultPollSeconds
	if c.cfg != nil && c.cfg.Feed.PollSeconds > 0 {
		n = c.cfg.Feed.PollSeconds
	}
	return time.Duration(n) * time.Second
}

// intentReadOnly reports a connection URL that asks for a readable
// secondary: Change Tracking functions and the pulls run on the primary.
func (c *Catalog) intentReadOnly() bool {
	for k, v := range c.params {
		if strings.EqualFold(k, "applicationintent") && strings.EqualFold(strings.TrimSpace(v), "readonly") {
			return true
		}
	}
	return false
}

// ChangeFeed implements config.Catalog: the server must be SQL Server 2016
// or later with snapshot isolation and Change Tracking on, on the primary,
// with a retention that fits the poll.
func (c *Catalog) ChangeFeed() error {
	var probs []string
	s := c.server
	if !s.isAzure() && s.Major > 0 && s.Major < minMajor {
		probs = append(probs, fmt.Sprintf("SQL Server %s is older than 2016, the oldest version Since supports; upgrade to SQL Server 2016 or later", s.Version))
	}
	if s.CompatLevel > 0 && s.CompatLevel < minCompat {
		probs = append(probs, fmt.Sprintf("the database compatibility level is %d; Since needs %d or later (OPENJSON and JSON_VALUE); run ALTER DATABASE %s SET COMPATIBILITY_LEVEL = %d; as a database owner",
			s.CompatLevel, minCompat, ctIdent(s.Database), minCompat))
	}
	if !s.SnapshotIsolation {
		probs = append(probs, with("snapshot isolation is off; pull and the feed read one point in time with it. Run ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON; as a database owner, or "+setupFix, hintSnapshot))
	}
	if !s.ChangeTracking {
		probs = append(probs, "Change Tracking is off on the database; the feed polls it. Run ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON); as a database owner, or "+setupFix)
	}
	if c.intentReadOnly() {
		probs = append(probs, "the connection sets ApplicationIntent=ReadOnly; Since reads and writes the primary (Change Tracking functions run there); remove the parameter")
	}
	if s.ChangeTracking && s.RetentionKnown {
		poll := c.pollInterval()
		if s.Retention < time.Hour || s.Retention < 10*poll {
			probs = append(probs, with(fmt.Sprintf("Change Tracking keeps changes for %s, shorter than one hour or ten polls (feed.pollSeconds %d); the feed could lose its place between two polls. Run ALTER DATABASE CURRENT SET CHANGE_TRACKING (CHANGE_RETENTION = 2 DAYS); as a database owner",
				s.Retention, int(poll/time.Second)), hintRetention))
		}
	}
	if len(probs) == 0 {
		return nil
	}
	return fmt.Errorf("%s", strings.Join(probs, "; "))
}

// grantTable renders the GRANT line for the rights a role lacks on a
// table.
func (c *Catalog) grantTable(table string, rights ...string) string {
	return fmt.Sprintf("GRANT %s ON OBJECT::%s TO %s;", strings.Join(rights, ", "), c.qualified(table), ctIdent(changes.SQLServerRole))
}

// CanWrite implements config.Catalog. Push inserts and updates and never
// deletes (design 10.3).
func (c *Catalog) CanWrite(table string) bool {
	def, ok := c.defs[table]
	if !ok {
		return false
	}
	insert, update := false, false
	for _, col := range def.Columns {
		insert = insert || col.CanInsert
		update = update || col.CanUpdate
	}
	return insert && update
}

// CannotWrite implements config.Phrases.
func (c *Catalog) CannotWrite(table string) string {
	return fmt.Sprintf("grant INSERT and UPDATE on the table (%s), or set writable: false", c.grantTable(table, "INSERT", "UPDATE"))
}

// NoTable implements config.Phrases.
func (c *Catalog) NoTable(string) string {
	return fmt.Sprintf("table does not exist in schema %s of database %s, or the login cannot see it (VIEW DEFINITION)", c.schema, c.server.Database)
}

// CanRead implements config.ReadChecker: SELECT on every synced column,
// and the two rights the feed and the catalog need on the table.
func (c *Catalog) CanRead(table string, columns []string) error {
	def, ok := c.defs[table]
	if !ok {
		return nil
	}
	var probs []string
	var denied []string
	for _, name := range columns {
		if col, ok := def.column(name); ok && !col.CanSelect {
			denied = append(denied, name)
		}
	}
	if len(denied) > 0 {
		probs = append(probs, fmt.Sprintf("the role cannot read column(s) %s; %s", strings.Join(denied, ", "), c.grantTable(table, "SELECT")))
	}
	var missing []string
	if !def.ViewChangeTracking {
		missing = append(missing, "VIEW CHANGE TRACKING")
	}
	if !def.ViewDefinition {
		missing = append(missing, "VIEW DEFINITION")
	}
	if len(missing) > 0 {
		probs = append(probs, fmt.Sprintf("the role lacks %s on the table; %s", strings.Join(missing, ", "), c.grantTable(table, missing...)))
	}
	if len(probs) == 0 {
		return nil
	}
	return fmt.Errorf("%s", strings.Join(probs, "; "))
}

// WriteProblems implements config.WriteChecker: what would make a create
// or an update of a writable table fail.
func (c *Catalog) WriteProblems(table string, mustInsert []string) []string {
	def, ok := c.defs[table]
	if !ok {
		return nil
	}
	var probs []string
	if !c.CanWrite(table) {
		return append(probs, fmt.Sprintf("the role cannot insert and update on this table; %s", c.CannotWrite(table)))
	}
	var denied []string
	for _, name := range mustInsert {
		if col, ok := def.column(name); ok && !col.CanInsert && !col.Identity && !col.Computed {
			denied = append(denied, name)
		}
	}
	if len(denied) > 0 {
		probs = append(probs, fmt.Sprintf("every create must write column(s) %s, which the role may not insert; grant INSERT on them or give them a default and leave them out of the device's rows", strings.Join(denied, ", ")))
	}
	return probs
}

// SinceTable implements config.ChangeStore: since.since_changes as setup
// leaves it, and the role's rights on it.
func (c *Catalog) SinceTable() error {
	s := c.since
	if !s.Exists {
		return fmt.Errorf("table %s.%s does not exist; %s", changes.Schema, changes.Table, setupFix)
	}
	var probs []string
	probs = append(probs, c.sinceColumnProblems()...)
	probs = append(probs, c.sinceIndexProblems()...)
	have := map[string]bool{}
	for _, d := range s.Seeds {
		have[d] = true
	}
	var gone []string
	for _, d := range changes.SQLServerSeedDocs {
		if !have[d] {
			gone = append(gone, d)
		}
	}
	if len(gone) > 0 {
		probs = append(probs, fmt.Sprintf("the bookkeeping row(s) %s are missing from %s.%s; %s", strings.Join(gone, ", "), changes.Schema, changes.Table, setupFix))
	}
	if s.Tracked {
		probs = append(probs, fmt.Sprintf("Change Tracking is on for %s.%s; the feed would follow its own writes. Run ALTER TABLE %s.%s DISABLE CHANGE_TRACKING;",
			changes.Schema, changes.Table, ctIdent(changes.Schema), ctIdent(changes.Table)))
	}
	var miss []string
	for _, r := range []struct {
		ok   bool
		name string
	}{{s.Select, "SELECT"}, {s.Insert, "INSERT"}, {s.Update, "UPDATE"}, {s.Delete, "DELETE"}} {
		if !r.ok {
			miss = append(miss, r.name)
		}
	}
	if len(miss) > 0 {
		probs = append(probs, fmt.Sprintf("the role lacks %s on %s.%s; GRANT %s ON SCHEMA::%s TO %s;",
			strings.Join(miss, ", "), changes.Schema, changes.Table, strings.Join(miss, ", "), ctIdent(changes.Schema), ctIdent(changes.SQLServerRole)))
	}
	if len(probs) == 0 {
		return nil
	}
	return fmt.Errorf("%s", strings.Join(probs, "; "))
}

// wantSinceColumns are the columns of since_changes as setup creates them
// (design 2.2): name, base type and length in bytes (-1 for max, 0 where
// the length is not part of the type).
var wantSinceColumns = []struct {
	name, typ string
	length    int
}{
	{"row_id", "bigint", 0}, {"source_table", "varbinary", 128}, {"doc_id", "varbinary", 1000},
	{"scope", "varbinary", 500}, {"version", "char", 34}, {"edits", "int", 0}, {"position", "bigint", 0},
	{"txn", "bigint", 0}, {"changed_at", "datetime2", 0}, {"parent", "varbinary", 1000},
	{"deleted", "bit", 0}, {"data", "nvarchar", -1},
}

func (c *Catalog) sinceColumnProblems() []string {
	have := map[string]SinceColumn{}
	for _, col := range c.since.Columns {
		have[col.Name] = col
	}
	var probs []string
	for _, w := range wantSinceColumns {
		got, ok := have[w.name]
		switch {
		case !ok:
			probs = append(probs, fmt.Sprintf("column %s is missing from %s.%s; %s", w.name, changes.Schema, changes.Table, setupFix))
		case !strings.EqualFold(got.Type, w.typ) || (w.length != 0 && got.Length != w.length && !(w.typ == "nvarchar" && got.Length == w.length)):
			want := w.typ
			if w.length > 0 {
				want += fmt.Sprintf("(%d)", w.length)
			}
			if w.length == -1 {
				want += "(max)"
			}
			probs = append(probs, fmt.Sprintf("column %s of %s.%s is %s (length %d) where Since needs %s; the table was not made by `since setup`: drop it and %s", w.name, changes.Schema, changes.Table, got.Type, got.Length, want, setupFix))
		}
	}
	return probs
}

func (c *Catalog) sinceIndexProblems() []string {
	byName := map[string]SinceIndex{}
	for _, ix := range c.since.Indexes {
		byName[ix.Name] = ix
	}
	var probs []string
	for _, d := range changes.SQLServerIndexes {
		s, ok := byName[d.Name]
		if !ok {
			probs = append(probs, fmt.Sprintf("index %s is missing; %s", d.Name, setupFix))
			continue
		}
		var diffs []string
		if want, got := strings.Join(d.Keys, ", "), strings.Join(s.Keys, ", "); want != got {
			diffs = append(diffs, fmt.Sprintf("it has the keys (%s) where Since needs (%s)", got, want))
		}
		if !sameSet(d.Include, s.Include) {
			diffs = append(diffs, fmt.Sprintf("it includes (%s) where Since needs (%s)", strings.Join(s.Include, ", "), strings.Join(d.Include, ", ")))
		}
		if d.Unique != s.Unique {
			if d.Unique {
				diffs = append(diffs, "it is not unique")
			} else {
				diffs = append(diffs, "it is unique")
			}
		}
		if (d.Filter != "") != s.Filtered {
			if d.Filter != "" {
				diffs = append(diffs, "it has no filter where Since needs WHERE "+d.Filter)
			} else {
				diffs = append(diffs, "it has a filter where Since needs none")
			}
		}
		if len(diffs) > 0 {
			probs = append(probs, fmt.Sprintf("index %s differs from what Since needs: %s; drop it with DROP INDEX %s ON %s.%s; and %s",
				d.Name, strings.Join(diffs, ", "), d.Name, ctIdent(changes.Schema), ctIdent(changes.Table), setupFix))
		}
	}
	return probs
}

func sameSet(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// keyKind says what a primary key column's type allows.
type keyKind int

const (
	keyNone     keyKind = iota // no key text exists for the type
	keyRead                    // read-only tables only
	keyWritable                // any table
	keyString                  // writable under a case and accent sensitive or binary collation
)

// keyKindOf is design 7.1, per type. identity says the column is an
// IDENTITY column.
func keyKindOf(typ string, identity bool) keyKind {
	switch sqlval.TypeName(typ) {
	case "tinyint", "smallint", "int", "bigint":
		if identity {
			return keyRead
		}
		return keyWritable
	case "uniqueidentifier":
		return keyWritable
	case "varchar", "nvarchar", "sysname":
		return keyString
	case "char", "nchar", "decimal", "numeric":
		return keyRead
	}
	return keyNone
}

// caseOrAccentInsensitive reports a collation that treats two key texts
// as one row: case-insensitive (_CI) or accent-insensitive (_AI) and not
// binary.
func caseOrAccentInsensitive(collation string) bool {
	u := strings.ToUpper(collation)
	if collation == "" || strings.Contains(u, "_BIN") {
		return false
	}
	for _, part := range strings.Split(u, "_") {
		if part == "CI" || part == "AI" {
			return true
		}
	}
	return false
}

// TableProblems implements config.TableChecker: what makes a configured
// table unusable.
func (c *Catalog) TableProblems(table string, t config.Table, writable bool) []string {
	def, ok := c.defs[table]
	if !ok {
		return nil
	}
	var probs []string
	if def.Kind != "" {
		probs = append(probs, fmt.Sprintf("is a %s; Change Tracking cannot follow it. Configure an ordinary table instead", def.Kind))
		return probs
	}
	if len(def.PrimaryKey) == 0 {
		probs = append(probs, with("has no primary key; Change Tracking cannot be enabled on a table without one (a unique index is not accepted). Add a primary key, or take the table out of the configuration", hintBreaks))
	}
	if !def.Tracked {
		probs = append(probs, with(fmt.Sprintf("Change Tracking is not enabled on this table. Run ALTER TABLE %s ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF); as a login with ALTER on it, or %s",
			c.qualified(table), setupFix), hintEnableCT))
	}
	for _, col := range def.Columns {
		if t.Excluded(col.Name) || sqlval.Excluded(col.Type) {
			continue
		}
		if err := sqlval.Supported(col.Type); err != nil {
			probs = append(probs, fmt.Sprintf("column %s is of type %s, which has no single canonical value; add it to exclude", col.Name, sqlval.TypeName(col.Type)))
		}
	}
	for _, k := range def.PrimaryKey {
		col, ok := def.column(k)
		if !ok {
			continue
		}
		switch keyKindOf(col.Type, col.Identity) {
		case keyNone:
			probs = append(probs, fmt.Sprintf("key column %s is of type %s, which has no key text; Since supports integer, uniqueidentifier, character and exact numeric keys", k, sqlval.TypeName(col.Type)))
		case keyRead:
			if writable {
				probs = append(probs, c.readOnlyKeyReason(k, col))
			}
		case keyString:
			if writable && caseOrAccentInsensitive(col.Collation) {
				probs = append(probs, fmt.Sprintf("key column %s uses the collation %s, which treats texts that differ in case or accents as one row; a device could create a second local row. Give the column a case- and accent-sensitive or binary collation, or set writable: false", k, col.Collation))
			}
		}
	}
	return probs
}

// readOnlyKeyReason explains why a key column allows only a read-only
// table.
func (c *Catalog) readOnlyKeyReason(name string, col ColumnDef) string {
	switch {
	case col.Identity:
		return fmt.Sprintf("key column %s is an IDENTITY column; a device supplies the key of a row it creates, and writing one needs ALTER on the table (IDENTITY_INSERT). Set writable: false, or use a key the device can mint", name)
	case sqlval.TypeName(col.Type) == "char" || sqlval.TypeName(col.Type) == "nchar":
		return fmt.Sprintf("key column %s is of type %s, which pads its text with spaces; two key texts could name one row. Set writable: false, or use varchar or nvarchar", name, sqlval.TypeName(col.Type))
	}
	return fmt.Sprintf("key column %s is of type %s, which a device cannot mint; set writable: false", name, col.Type)
}

// Warnings implements config.Warner.
func (c *Catalog) Warnings() []config.Warning {
	var ws []config.Warning
	s := c.server
	add := func(section, msg, fix string) {
		ws = append(ws, config.Warning{Section: section, Message: msg, Fix: fix})
	}
	if s.ChangeTracking && s.RetentionKnown && s.Retention >= time.Hour && s.Retention < 24*time.Hour {
		add("changes", fmt.Sprintf("Change Tracking keeps changes for %s; an outage or a rebuild longer than that costs a rebuild of the table", s.Retention),
			"ALTER DATABASE CURRENT SET CHANGE_TRACKING (CHANGE_RETENTION = 2 DAYS); -- "+hintRetention)
	}
	if s.ChangeTracking && s.RetentionKnown && !s.AutoCleanup {
		add("changes", "Change Tracking's AUTO_CLEANUP is off; its side tables grow without end",
			"ALTER DATABASE CURRENT SET CHANGE_TRACKING (AUTO_CLEANUP = ON);")
	}
	if s.RCSI {
		add("changes", "READ_COMMITTED_SNAPSHOT is on: application reads see row versions, and Since's pushes take explicit locks where it matters, so both work. Nothing to change", "")
	} else {
		add("changes", "READ_COMMITTED_SNAPSHOT is off (the SQL Server default): application readers take share locks. Since changes nothing here; turning it on is your choice", "")
	}
	switch s.EngineEdition {
	case engineExpress:
		msg := "this is SQL Server Express: Change Tracking and snapshot isolation work, with a 10 GB limit per database, since_changes included"
		if s.DatabaseBytes > 0 {
			msg += fmt.Sprintf("; the data files are %.1f GB now", float64(s.DatabaseBytes)/(1<<30))
			if c.since.Bytes > 0 {
				msg += fmt.Sprintf(", %.1f GB of it since_changes", float64(c.since.Bytes)/(1<<30))
			}
		}
		add("changes", msg, "")
	case engineAzureSQLDatabase:
		if c.pollInterval() <= time.Second {
			add("feed.pollSeconds", "on the Azure SQL Database serverless tier a poll every second keeps the database from auto-pausing, which costs money; on a provisioned tier there is nothing to do",
				`set "feed": { "pollSeconds": 5 } to let a serverless database pause`)
		}
	}
	if !s.ViewDatabaseState {
		add("changes", "the role lacks the optional VIEW DATABASE STATE; version store and log figures are not shown", "GRANT VIEW DATABASE STATE TO "+ctIdent(changes.SQLServerRole)+";")
	}
	if c.cfg != nil {
		for _, k := range []struct {
			set  bool
			name string
			why  string
		}{
			{c.cfg.Feed.PublicationSet, "feed.publication", "the feed polls Change Tracking, which has no publication"},
			{c.cfg.Feed.SlotSet, "feed.slot", "the feed polls Change Tracking, which has no slot"},
			{c.cfg.Feed.MaxAwaitSet, "feed.maxAwaitMillis", "the feed polls; set feed.pollSeconds for its pace"},
		} {
			if k.set {
				ws = append(ws, config.Warning{Section: k.name, Message: "is ignored on SQL Server: " + k.why})
			}
		}
		if c.cfg.Feed.KillHungWriter {
			ws = append(ws, config.Warning{Section: "feed.killHungWriter", Message: "needs VIEW SERVER STATE and ALTER ANY CONNECTION (VIEW DATABASE STATE on Azure SQL Database); without them Since only logs the KILL line. " + hintServerRights})
		}
	}
	names := make([]string, 0, len(c.defs))
	for n := range c.defs {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		def := c.defs[name]
		var rowversion, computed []string
		for _, col := range def.Columns {
			switch {
			case sqlval.Excluded(col.Type):
				rowversion = append(rowversion, col.Name)
			case col.Computed:
				computed = append(computed, col.Name)
			}
		}
		if len(rowversion) > 0 {
			ws = append(ws, config.Warning{Table: name, Message: fmt.Sprintf("rowversion column(s) %s are left out of the synced columns: they change on every write and cannot be written", strings.Join(rowversion, ", "))})
		}
		if len(computed) > 0 {
			ws = append(ws, config.Warning{Table: name, Message: fmt.Sprintf("computed column(s) %s are synced and read-only to devices", strings.Join(computed, ", "))})
		}
		readOnly := !c.cfg.PushEnabled() || !c.cfg.Tables[name].IsWritable()
		if readOnly {
			for _, k := range def.PrimaryKey {
				if col, ok := def.column(k); ok && keyKindOf(col.Type, col.Identity) == keyString && caseOrAccentInsensitive(col.Collation) {
					ws = append(ws, config.Warning{Table: name, Message: fmt.Sprintf("key column %s uses the case-insensitive collation %s: this table is read-only, so it works, but a table that devices write would need a case- and accent-sensitive key", k, col.Collation)})
				}
			}
		}
	}
	return ws
}
