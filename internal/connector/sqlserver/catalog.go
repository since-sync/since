package sqlserver

// The catalog of a SQL Server application database: what check-config and
// the start of serve read before anything else (docs/design/sqlserver.md
// section 10.4). Catalog answers config.Catalog over a small Source
// interface, so every rule is tested without a server; catalog_driver.go
// supplies the real Source, which reads the system catalog views.

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
)

// Source is what the catalog needs from a SQL Server database.
type Source interface {
	// Server describes the server and the database settings Since depends
	// on.
	Server(ctx context.Context) (Server, error)
	// Table describes one table of the synced schema, with what the
	// connected login may do with it. A name that is not there comes back
	// with Exists false.
	Table(ctx context.Context, schema, name string) (TableDef, error)
	// Since describes since.since_changes as the server holds it. Called
	// for every catalog; Exists is false before setup has run.
	Since(ctx context.Context) (SinceInfo, error)
}

// Engine editions as SERVERPROPERTY('EngineEdition') numbers them.
const (
	engineExpress          = 4
	engineAzureSQLDatabase = 5
	engineManagedInstance  = 8
)

// Server is the part of the server and database settings check-config
// reads.
type Server struct {
	// Version is SERVERPROPERTY('ProductVersion'), Major its first number
	// (13 is SQL Server 2016). Edition is the edition text, EngineEdition
	// the number (4 Express, 5 Azure SQL Database, 8 Managed Instance).
	Version       string
	Major         int
	Edition       string
	EngineEdition int
	// Database is the name of the connected database, User the database
	// user the login maps to.
	Database, User string
	// CompatLevel is the database's compatibility level (130 is 2016).
	CompatLevel int
	// SnapshotIsolation is ALLOW_SNAPSHOT_ISOLATION, RCSI is
	// READ_COMMITTED_SNAPSHOT.
	SnapshotIsolation, RCSI bool
	// ChangeTracking is whether Change Tracking is on for the database.
	ChangeTracking bool
	// Retention is CHANGE_RETENTION; RetentionKnown is false when the
	// login could not read it. AutoCleanup is AUTO_CLEANUP.
	Retention      time.Duration
	RetentionKnown bool
	AutoCleanup    bool
	// ViewDatabaseState is whether the login holds the optional VIEW
	// DATABASE STATE.
	ViewDatabaseState bool
	// DatabaseBytes is the size of the data files, read on Express only
	// (0 when unknown).
	DatabaseBytes int64
}

// ColumnDef is one column of a table with the login's rights on it.
type ColumnDef struct {
	Name string
	// Type is the declared type with its modifiers, in the base type's
	// name: "nvarchar(50)", "decimal(9,2)", "datetime2(7)", "varchar(max)".
	Type      string
	Nullable  bool
	Identity  bool
	Computed  bool
	Collation string
	// CanSelect, CanInsert and CanUpdate are the login's effective rights
	// on the column (table-level and column-level grants alike).
	CanSelect, CanInsert, CanUpdate bool
}

// TableDef is one table as the catalog views describe it.
type TableDef struct {
	Name   string
	Exists bool
	// Kind is empty for an ordinary table, else what it is instead:
	// "view", "temporal history table", "memory-optimized table",
	// "external table", "graph table".
	Kind string
	// Tracked is whether Change Tracking is on for the table.
	Tracked bool
	Columns []ColumnDef
	// PrimaryKey lists the key columns in key order.
	PrimaryKey  []string
	ForeignKeys []config.ForeignKey
	// Indexes lists every index by its key columns, the primary key's
	// included.
	Indexes [][]string
	// ViewChangeTracking and ViewDefinition are the login's table-level
	// rights of the same names.
	ViewChangeTracking, ViewDefinition bool
}

func (t TableDef) column(name string) (ColumnDef, bool) {
	for _, c := range t.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return ColumnDef{}, false
}

// SinceColumn is one column of since.since_changes.
type SinceColumn struct {
	Name string
	// Type is the base type name; Length is max_length in bytes (-1 for
	// max), Scale the scale of a datetime2.
	Type          string
	Length, Scale int
	Nullable      bool
}

// SinceIndex is one index of since.since_changes as the server holds it.
type SinceIndex struct {
	Name          string
	Keys, Include []string
	Unique        bool
	// Filtered is whether the index has a WHERE clause.
	Filtered bool
}

// SinceInfo describes since.since_changes and the login's rights on it.
type SinceInfo struct {
	Exists  bool
	Columns []SinceColumn
	Indexes []SinceIndex
	// Seeds are the doc ids of the bookkeeping rows present.
	Seeds []string
	// Tracked is whether Change Tracking is on for since_changes, which
	// would make the feed follow its own writes.
	Tracked bool
	// Select, Insert, Update and Delete are the login's rights on it.
	Select, Insert, Update, Delete bool
	// Bytes is the space it uses (0 when unknown).
	Bytes int64
}

// Catalog answers config.Catalog for one database.
type Catalog struct {
	cfg    *config.Config
	schema string
	src    Source
	server Server
	since  SinceInfo
	// params are the query parameters of the connection URL.
	params map[string]string

	defs   map[string]TableDef
	tables map[string]config.TableInfo
}

// Load introspects the configured tables through src. schema is the
// schema of the synced tables; params are the connection URL's query
// parameters (the catalog reads ApplicationIntent from them).
func Load(ctx context.Context, src Source, cfg *config.Config, schema string, params map[string]string) (*Catalog, error) {
	c := &Catalog{cfg: cfg, schema: schema, src: src, params: params,
		defs: map[string]TableDef{}, tables: map[string]config.TableInfo{}}
	var err error
	if c.server, err = src.Server(ctx); err != nil {
		return nil, fmt.Errorf("reading the server settings: %w", err)
	}
	for _, name := range cfg.TableNames() {
		def, err := src.Table(ctx, schema, name)
		if err != nil {
			return nil, fmt.Errorf("reading table %s: %w", name, err)
		}
		if !def.Exists {
			continue
		}
		c.defs[name] = def
		c.tables[name] = tableInfo(def)
	}
	if c.since, err = src.Since(ctx); err != nil {
		return nil, fmt.Errorf("reading since_changes: %w", err)
	}
	return c, nil
}

// tableInfo turns a table definition into what the shared catalog check
// reads.
func tableInfo(def TableDef) config.TableInfo {
	info := config.TableInfo{
		Columns:     make(map[string]config.Column, len(def.Columns)),
		PrimaryKey:  def.PrimaryKey,
		ForeignKeys: def.ForeignKeys,
		Indexes:     def.Indexes,
	}
	for _, c := range def.Columns {
		// A column push can never write: an identity column, a computed
		// column, a rowversion; and one the login has no right on.
		never := c.Identity || c.Computed || sqlval.Excluded(c.Type)
		info.Columns[c.Name] = config.Column{
			Kind: kindOf(c.Type), Type: c.Type, Collation: c.Collation,
			NoInsert: never || !c.CanInsert, NoUpdate: never || !c.CanUpdate,
		}
	}
	return info
}

// kindOf is the broad category of a SQL Server type, for the conflict
// rules.
func kindOf(typ string) config.Kind {
	switch sqlval.TypeName(typ) {
	case "tinyint", "smallint", "int", "bigint", "decimal", "numeric", "money", "smallmoney", "real", "float":
		return config.KindNumber
	case "char", "varchar", "nchar", "nvarchar", "text", "ntext", "xml", "sysname":
		return config.KindString
	case "uniqueidentifier":
		return config.KindUUID
	case "bit":
		return config.KindBool
	case "date", "time", "datetime2", "datetime", "smalldatetime", "datetimeoffset":
		return config.KindTime
	case "binary", "varbinary", "image":
		return config.KindBinary
	case "json":
		return config.KindJSON
	}
	return config.KindUnknown
}

// Table implements config.Catalog.
func (c *Catalog) Table(name string) (config.TableInfo, bool) {
	t, ok := c.tables[name]
	return t, ok
}

// DeclaresForeignKeys implements config.Catalog.
func (c *Catalog) DeclaresForeignKeys() bool { return true }

// MoneyNumbers implements config.MoneyNumbers: money and smallmoney travel
// as exact JSON numbers with four fractional digits (design 7.2, 7.3).
func (c *Catalog) MoneyNumbers() bool { return true }

// qualified is the quoted schema and name of a synced table.
func (c *Catalog) qualified(table string) string {
	return ctIdent(c.schema) + "." + ctIdent(table)
}

// IndexStatement implements connector.Connector: the CREATE INDEX an
// operator can paste.
func (c *Catalog) IndexStatement(table string, columns []string) string {
	return indexStatement(c.schema, table, columns)
}

func indexStatement(schema, table string, columns []string) string {
	quoted := make([]string, len(columns))
	for i, col := range columns {
		quoted[i] = ctIdent(col)
	}
	name := "ix_" + table + "_" + strings.Join(columns, "_")
	return fmt.Sprintf("CREATE INDEX %s ON %s.%s (%s);", ctIdent(name), ctIdent(schema), ctIdent(table), strings.Join(quoted, ", "))
}
