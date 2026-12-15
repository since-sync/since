package config

import (
	"fmt"
	"sort"
	"strings"
)

// Catalog is what a connector knows about the database without reading any
// rows. ValidateCatalog checks the configuration against it (layer 2).
type Catalog interface {
	// Table returns metadata for a table in the configured schema, and
	// false when it does not exist.
	Table(name string) (TableInfo, bool)
	// ChangeFeed reports whether the database's change mechanism is enabled
	// and readable by the configured role. A non-nil error carries the
	// enablement steps for the operator.
	ChangeFeed() error
	// CanWrite reports whether the configured role may insert, update and
	// delete on the table. Only consulted in pull-push mode.
	CanWrite(table string) bool
	// DeclaresForeignKeys is false for databases without foreign-key
	// constraints (MongoDB). ScopeFk is then taken on the file's word.
	DeclaresForeignKeys() bool
}

// TableInfo is the catalog's view of one table.
type TableInfo struct {
	Columns map[string]Column
	// ColumnsUnknown is true when the database cannot enumerate columns (a
	// MongoDB collection without a $jsonSchema validator). Column existence
	// and rule-type checks are then skipped and the file is taken on its word.
	ColumnsUnknown bool
	// OpenColumns is true when a row may carry columns beyond Columns (a
	// MongoDB document holds fields its validator does not declare, and
	// pull sends them): a push may then write such a column, and the
	// database, its validator if any, stays the last word.
	OpenColumns bool
	PrimaryKey  []string
	ForeignKeys []ForeignKey
	// Indexes lists each index by its column names in order. The primary key
	// index is included.
	Indexes [][]string
}

// Column is one column's type, in the connector's own terms.
type Column struct {
	// Kind is the broad category a conflict rule is checked against.
	Kind Kind
	// Type is the database's own type name, for messages.
	Type string
	// Base is the type a domain column's values follow (the domain's
	// base type, through any domains it is defined over), in the same
	// spelling as Type. Empty for a column that is not of a domain type.
	Base string
	// NoInsert and NoUpdate mark a column the server's database role has
	// no privilege to insert or update (a column-level grant leaves it
	// out). Devices cannot write it that way: push refuses such a change
	// as read-only, naming the column, before it reaches the database.
	NoInsert, NoUpdate bool
	// Collation is the column's collation, for a database that keeps one
	// per text column (SQL Server); empty otherwise. It never enters the
	// configuration hash.
	Collation string
}

// Kind is the broad type category a conflict rule applies to.
type Kind string

const (
	KindString Kind = "string"
	KindNumber Kind = "number"
	KindTime   Kind = "time"
	KindBool   Kind = "bool"
	KindBinary Kind = "binary"
	KindJSON   Kind = "json"
	// KindUUID is a globally unique identifier a client can mint offline:
	// a Postgres uuid, a SQL Server uniqueidentifier, a MongoDB ObjectId.
	KindUUID    Kind = "uuid"
	KindUnknown Kind = "unknown"
)

// ForeignKey is one foreign-key constraint, possibly multi-column.
type ForeignKey struct {
	Columns       []string
	TargetTable   string
	TargetColumns []string
}

// MoneyNumbers is implemented by catalogs whose money columns travel as
// exact JSON numbers (SQL Server money and smallmoney: four fractional
// digits, the form of a numeric(19,4)), not as the database's money text
// (Postgres). Their money columns get no money warning: a device can
// compose an amount for them like any decimal.
type MoneyNumbers interface {
	MoneyNumbers() bool
}

// Warner is implemented by catalogs that have warnings of their own beyond
// the index checks, such as a collection with no schema validator.
type Warner interface {
	Warnings() []Warning
}

// Scanner is implemented by catalogs with findings that read whole tables,
// such as rows that reference rows in another scope. They can take a long
// time on a large database, so only ValidateCatalogScan asks for them
// (check-config); serve never does.
type Scanner interface {
	ScanWarnings() []Warning
}

// ReadChecker is implemented by catalogs that can tell whether the role
// may read a table's synced columns: schema usage, SELECT on each column,
// and no row-level security hiding every row. Without it the server would
// start and fail, or silently empty, every pull.
type ReadChecker interface {
	CanRead(table string, columns []string) error
}

// WriteChecker is implemented by catalogs that can tell, before any device
// pushes, that creates or updates of a writable table would fail: a
// read-only database, a sequence the role may not use, a column every
// create must write that the role may not insert. Each problem names its
// fix.
type WriteChecker interface {
	WriteProblems(table string, mustInsert []string) []string
}

// GeneratedColumn is implemented by catalogs that track database-generated
// columns, which are never synced and so never appear in TableInfo.Columns.
// ValidateCatalog consults it only to give a clearer message when such a
// column is named in exclude, where "does not exist" would otherwise be
// misleading.
type GeneratedColumn interface {
	IsGenerated(table, column string) bool
}

// ChangeStore is implemented by catalogs whose database holds Since's
// change table (the since schema). SinceTable reports everything missing or
// wrong with it as one error: the schema, the table, its columns and
// primary key, its indexes, and the role's grants. Every problem it names
// carries its fix, and a missing object names `since setup`. A catalog that
// does not implement it (a database without a change table yet) is not
// checked.
type ChangeStore interface {
	SinceTable() error
}

// TableChecker is implemented by catalogs with checks of their own on one
// configured table, beyond the ones every catalog gets: a MongoDB
// collection that is a view, a scope below the top level, a mixed _id type.
// Each problem is a phrase that follows "tables.NAME: ". writable is true
// for a table devices write in a pull-push server.
type TableChecker interface {
	TableProblems(table string, t Table, writable bool) []string
}

// Phrases is implemented by catalogs that word two shared messages in their
// own terms. An empty result keeps the shared wording.
type Phrases interface {
	// NoTable completes "tables.NAME: " for a configured table the
	// database does not have.
	NoTable(table string) string
	// CannotWrite completes "the database role cannot write to this table;
	// " with the fix.
	CannotWrite(table string) string
}

// Warning is a layer-2 finding that does not block startup.
type Warning struct {
	// Table is the configured table the finding is about. Empty when the
	// finding is about something else, named by Section.
	Table string
	// Section names the part of the configuration or database a finding is
	// about when it is not one table, such as "feed.publication" or
	// "changes". Ignored when Table is set.
	Section string
	Message string
	// Fix is a statement the operator can run as-is, when there is one.
	Fix string
}

func (w Warning) String() string {
	prefix := "tables." + w.Table
	if w.Table == "" && w.Section != "" {
		prefix = w.Section
	}
	s := prefix + ": " + w.Message
	if w.Fix != "" {
		s += "\n      " + w.Fix
	}
	return s
}

// IndexStatement builds the CREATE INDEX an operator can paste. Connectors
// override the dialect through IndexDialect.
type IndexDialect func(table string, columns []string) string

// ValidateCatalog is layer 2: the file against the database. It assumes
// Validate passed. Problems are returned as a ValidationError; warnings
// are returned separately and never block. It runs only checks that are
// quick on any database; ValidateCatalogScan adds the ones that read
// tables.
func (c *Config) ValidateCatalog(cat Catalog, dialect IndexDialect) ([]Warning, error) {
	return c.validateCatalog(cat, dialect, false)
}

// ValidateCatalogScan is ValidateCatalog plus the findings that read whole
// tables (a Scanner's). It is for check-config.
func (c *Config) ValidateCatalogScan(cat Catalog, dialect IndexDialect) ([]Warning, error) {
	return c.validateCatalog(cat, dialect, true)
}

func (c *Config) validateCatalog(cat Catalog, dialect IndexDialect, scan bool) ([]Warning, error) {
	var v ValidationError
	var warnings []Warning
	if dialect == nil {
		dialect = genericIndex
	}

	c.ResolveInherited(cat)

	if err := cat.ChangeFeed(); err != nil {
		v.addf("change feed: %v", err)
	}
	if cs, ok := cat.(ChangeStore); ok {
		if err := cs.SinceTable(); err != nil {
			v.addf("changes: %v", err)
		}
	}
	if w, ok := cat.(Warner); ok {
		warnings = append(warnings, w.Warnings()...)
	}
	if sc, ok := cat.(Scanner); ok && scan {
		warnings = append(warnings, sc.ScanWarnings()...)
	}

	for _, name := range c.TableNames() {
		t := c.Tables[name]
		p := "tables." + name
		info, ok := cat.Table(name)
		if !ok {
			msg := "table does not exist in the configured schema"
			if ph, ok := cat.(Phrases); ok {
				if m := ph.NoTable(name); m != "" {
					msg = m
				}
			}
			v.addf("%s: %s", p, msg)
			continue
		}
		if msg := keyProblem(info, c.PushEnabled() && c.Tables[name].IsWritable()); msg != "" {
			v.addf("%s: %s", p, msg)
			if len(info.PrimaryKey) == 0 {
				// Nothing else about a table without a key can be fixed
				// first; it is the one problem reported for it.
				continue
			}
		}
		if tc, ok := cat.(TableChecker); ok {
			for _, prob := range tc.TableProblems(name, t, c.PushEnabled() && t.IsWritable()) {
				v.addf("%s: %s", p, prob)
			}
		}

		// Columns the file names must exist, when the database can say.
		known := !info.ColumnsUnknown
		if mn, ok := cat.(MoneyNumbers); known && c.PushEnabled() && t.IsWritable() && !(ok && mn.MoneyNumbers()) {
			warnings = append(warnings, moneyWarnings(name, t, info)...)
		}
		exists := func(col string) bool {
			if !known {
				return true
			}
			_, ok := info.Columns[col]
			return ok
		}
		for _, col := range t.ScopeColumns() {
			base, _, isPath := SplitScope(col)
			if !exists(base) {
				if isPath {
					v.addf("%s.scopes.%s: column %q does not exist", p, col, base)
				} else {
					v.addf("%s.scopes.%s: column does not exist", p, col)
				}
				continue
			}
			if isPath && known && info.Columns[base].Kind != KindJSON {
				v.addf("%s.scopes.%s: column %q is %s, not json or jsonb; a path needs a json column", p, col, base, info.Columns[base].Type)
			}
		}
		for _, col := range t.Exclude {
			if !exists(col) {
				if g, ok := cat.(GeneratedColumn); ok && g.IsGenerated(name, col) {
					v.addf("%s.exclude: column %q is generated and never synced; remove it from exclude", p, col)
				} else {
					v.addf("%s.exclude: column %q does not exist; a misspelled exclusion would leak the column", p, col)
				}
			}
			if contains(info.PrimaryKey, col) {
				v.addf("%s.exclude: primary key column %q cannot be excluded", p, col)
			}
		}

		// The foreign key must be real and point where the file says.
		if col, target, ok := t.Fk(); ok {
			if !exists(col) {
				v.addf("%s.scopeFk.%s: column does not exist", p, col)
			} else if cat.DeclaresForeignKeys() {
				fk, found := findFK(info, col)
				switch {
				case !found:
					v.addf("%s.scopeFk.%s: column has no foreign-key constraint; add one to %s or use a table that declares it", p, col, target)
				case fk.TargetTable != target:
					v.addf("%s.scopeFk.%s: foreign key points at %q, not %q", p, col, fk.TargetTable, target)
				case len(fk.Columns) > 1:
					v.addf("%s.scopeFk.%s: foreign key is multi-column (%s); scopeFk needs a single-column key", p, col, strings.Join(fk.Columns, ", "))
				default:
					// Since resolves a child's scope by its parent's primary
					// key. A key that references another unique column (the
					// old integer id after a UUID migration) would match
					// nothing, and the children would silently stop syncing.
					if pinfo, ok := cat.Table(target); ok && len(pinfo.PrimaryKey) == 1 &&
						(len(fk.TargetColumns) != 1 || fk.TargetColumns[0] != pinfo.PrimaryKey[0]) {
						v.addf("%s.scopeFk.%s: foreign key references %s(%s), not its primary key %q; point it at %s(%s)",
							p, col, target, strings.Join(fk.TargetColumns, ", "), pinfo.PrimaryKey[0], target, pinfo.PrimaryKey[0])
					}
				}
			}
			if !hasIndexPrefix(info, []string{col}) {
				warnings = append(warnings, Warning{
					Table:   name,
					Message: fmt.Sprintf("scopeFk column %q is not indexed; the scope lookup on every change and the bootstrap join will scan", col),
					Fix:     dialect(name, []string{col}),
				})
			}
		}

		// Scope columns should be indexed together, in declared order.
		if cols := t.ScopeColumns(); len(cols) > 0 && (!known || allExist(info, cols)) && !hasIndexPrefix(info, cols) {
			warnings = append(warnings, Warning{
				Table:   name,
				Message: fmt.Sprintf("scope columns (%s) have no covering index; bootstrap will scan the table", strings.Join(cols, ", ")),
				Fix:     dialect(name, cols),
			})
		}

		// The timestamp column must exist and hold a date or a time. For a
		// path it must sit in a json column; the key's value has no
		// declared type, so it is checked at push time.
		// The timestamp is read only to decide latest on a writable table;
		// a read-only or create-only table never consults it, inherited or
		// not.
		compares := c.PushEnabled() && t.IsWritable() && t.Resolution.Strategy == StrategyLatest
		if ts := t.Resolution.Timestamp; ts != "" && compares && !known {
			warnings = append(warnings, Warning{
				Table:   name,
				Message: fmt.Sprintf("cannot verify that conflictResolution.timestamp %q holds a date: the collection declares no types. Each pushed row's value is checked instead", ts),
			})
		}
		if ts := t.Resolution.Timestamp; ts != "" && compares && known {
			tp := p + ".conflictResolution.timestamp"
			base, _, isPath := SplitScope(ts)
			ci, ok := info.Columns[base]
			switch {
			case !ok:
				v.addf("%s: column %q does not exist", tp, base)
			case isPath && ci.Kind != KindJSON:
				v.addf("%s: column %q is %s, not json or jsonb; a path needs a json column", tp, base, ci.Type)
			case !isPath && ci.Kind != KindTime:
				v.addf("%s: column %q is %s; the edit time must be a date or time column", tp, base, ci.Type)
			}
		}

		if rc, ok := cat.(ReadChecker); ok {
			synced := make([]string, 0, len(info.Columns))
			for col := range info.Columns {
				if !t.Excluded(col) {
					synced = append(synced, col)
				}
			}
			sort.Strings(synced)
			if err := rc.CanRead(name, synced); err != nil {
				v.addf("%s: %v", p, err)
				continue
			}
		}
		if c.PushEnabled() && t.IsWritable() && !cat.CanWrite(name) {
			fix := "grant INSERT, UPDATE or set writable: false"
			if ph, ok := cat.(Phrases); ok {
				if m := ph.CannotWrite(name); m != "" {
					fix = m
				}
			}
			v.addf("%s: the database role cannot write to this table; %s", p, fix)
		} else if wc, ok := cat.(WriteChecker); ok && c.PushEnabled() && t.IsWritable() {
			// Every create writes the key and the scope; a device cannot
			// create a row without them.
			must := append([]string(nil), info.PrimaryKey...)
			for _, sc := range t.ScopeColumns() {
				base, _, _ := SplitScope(sc)
				must = append(must, base)
			}
			if fkCol, _, isFk := t.Fk(); isFk {
				must = append(must, fkCol)
			}
			for _, prob := range wc.WriteProblems(name, must) {
				v.addf("%s: %s", p, prob)
			}
		}
	}

	return warnings, v.orNil()
}

// moneyWarnings flags each synced money column of a writable table, on a
// database whose money is text (Postgres; not a MoneyNumbers catalog).
// Pull delivers money as the database prints it ("$1,234.56", locale
// text, not a number), so a device can only send back that string unchanged and can
// never compose a new amount reliably; a numeric column syncs as a number.
func moneyWarnings(table string, t Table, info TableInfo) []Warning {
	names := make([]string, 0, len(info.Columns))
	for col, ci := range info.Columns {
		if !t.Excluded(col) && (ci.Type == "money" || ci.Base == "money") {
			names = append(names, col)
		}
	}
	sort.Strings(names)
	out := make([]Warning, len(names))
	for i, col := range names {
		out[i] = Warning{
			Table: table,
			Message: fmt.Sprintf("column %q is money: devices receive it as text such as \"$1,234.56\" and can only send that string back unchanged, "+
				"never an amount they composed; a numeric column syncs as a number", col),
			Fix: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s TYPE numeric(19,2) USING %s::numeric;", table, col, col),
		}
	}
	return out
}

// keyProblem enforces Since's one hard requirement on a table: a
// single-column primary key, a UUID wherever devices write. Devices create
// rows offline and must be able to mint their keys without asking the
// server, and a UUID key means a row has one identity everywhere, so
// nothing is ever renumbered. A table devices only read (writable false,
// or a pull-only server) may keep any single-column key: no device ever
// mints one.
func keyProblem(info TableInfo, writable bool) string {
	fix := "Since requires a single-column primary key on every synced table"
	if writable {
		fix = "Since requires a single-column UUID primary key on every table devices write; set writable: false if devices only read it"
	}
	switch {
	case len(info.PrimaryKey) == 0:
		return "table has no primary key; " + fix + ". Add a primary key to the table, or remove the table from the config"
	case len(info.PrimaryKey) > 1:
		return fmt.Sprintf("primary key is composite (%s); %s", strings.Join(info.PrimaryKey, ", "), fix)
	}
	col := info.PrimaryKey[0]
	c, known := info.Columns[col]
	if !known {
		if info.ColumnsUnknown {
			return ""
		}
		return fmt.Sprintf("primary key column %q is not readable; %s", col, fix)
	}
	if writable && c.Kind != KindUUID {
		return fmt.Sprintf("primary key %q is %s; %s", col, c.Type, fix)
	}
	return ""
}

func findFK(info TableInfo, col string) (ForeignKey, bool) {
	for _, fk := range info.ForeignKeys {
		if contains(fk.Columns, col) {
			return fk, true
		}
	}
	return ForeignKey{}, false
}

func allExist(info TableInfo, cols []string) bool {
	for _, c := range cols {
		if _, ok := info.Columns[ScopeBase(c)]; !ok {
			return false
		}
	}
	return true
}

// hasIndexPrefix reports whether some index starts with the given columns in
// any order. A composite index with the scope columns leading serves the
// bootstrap query whatever their order within the prefix.
func hasIndexPrefix(info TableInfo, cols []string) bool {
	want := append([]string(nil), cols...)
	sort.Strings(want)
	for _, idx := range info.Indexes {
		if len(idx) < len(want) {
			continue
		}
		prefix := append([]string(nil), idx[:len(want)]...)
		sort.Strings(prefix)
		if strings.Join(prefix, "\x00") == strings.Join(want, "\x00") {
			return true
		}
	}
	return false
}

func genericIndex(table string, cols []string) string {
	return fmt.Sprintf("CREATE INDEX %s_%s_idx ON %s (%s);", table, strings.Join(cols, "_"), table, strings.Join(cols, ", "))
}
