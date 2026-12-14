package sqlserver

// The real Source: it reads the system catalog views of the application
// database on a pool of its own. Every read is a plain statement of one
// round trip, with the rights the since_sync role holds; a statement the
// role may not run (the optional VIEW DATABASE STATE) leaves its figure out
// instead of failing check-config.

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

type driverSource struct {
	db *sql.DB
}

var _ Source = (*driverSource)(nil)

// declaredType renders a column's type as the DDL spells it.
func declaredType(name string, maxLen, precision, scale int) string {
	switch strings.ToLower(name) {
	case "char", "varchar", "binary", "varbinary":
		if maxLen < 0 {
			return name + "(max)"
		}
		return fmt.Sprintf("%s(%d)", name, maxLen)
	case "nchar", "nvarchar":
		if maxLen < 0 {
			return name + "(max)"
		}
		return fmt.Sprintf("%s(%d)", name, maxLen/2)
	case "decimal", "numeric":
		return fmt.Sprintf("%s(%d,%d)", name, precision, scale)
	case "datetime2", "datetimeoffset", "time":
		return fmt.Sprintf("%s(%d)", name, scale)
	}
	return name
}

// editionText names the SQL Server major version from its version string
// ("16.0.4135.4" is 16).
func majorOf(version string) int {
	major := 0
	for _, r := range version {
		if r < '0' || r > '9' {
			break
		}
		major = major*10 + int(r-'0')
	}
	return major
}

func (s *driverSource) Server(ctx context.Context) (Server, error) {
	var (
		out                          Server
		snapshot                     int
		rcsi, ct, viewState          bool
		engine                       sql.NullInt64
		edition, version, dbn, usern sql.NullString
	)
	err := s.db.QueryRowContext(ctx, `SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(64)),
		CAST(SERVERPROPERTY('Edition') AS nvarchar(128)), CAST(SERVERPROPERTY('EngineEdition') AS int),
		DB_NAME(), USER_NAME(), d.compatibility_level, d.snapshot_isolation_state, d.is_read_committed_snapshot_on,
		CASE WHEN CHANGE_TRACKING_CURRENT_VERSION() IS NULL THEN 0 ELSE 1 END,
		ISNULL(HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'VIEW DATABASE STATE'), 0)
		FROM sys.databases AS d WHERE d.database_id = DB_ID()`).
		Scan(&version, &edition, &engine, &dbn, &usern, &out.CompatLevel, &snapshot, &rcsi, &ct, &viewState)
	if err != nil {
		return Server{}, classify(err)
	}
	out.Version, out.Edition, out.EngineEdition = version.String, edition.String, int(engine.Int64)
	out.Major = majorOf(out.Version)
	out.Database, out.User = dbn.String, usern.String
	out.SnapshotIsolation, out.RCSI, out.ChangeTracking, out.ViewDatabaseState = snapshot == 1, rcsi, ct, viewState

	// The retention settings are in a view the role may not see: leave
	// them unknown rather than fail.
	if ct {
		var (
			period  int64
			units   string
			cleanup bool
		)
		err := s.db.QueryRowContext(ctx, `SELECT retention_period, retention_period_units_desc, is_auto_cleanup_on
			FROM sys.change_tracking_databases WHERE database_id = DB_ID()`).Scan(&period, &units, &cleanup)
		if err == nil {
			unit := time.Hour * 24
			switch strings.ToUpper(strings.TrimSpace(units)) {
			case "MINUTES":
				unit = time.Minute
			case "HOURS":
				unit = time.Hour
			}
			out.Retention, out.RetentionKnown, out.AutoCleanup = time.Duration(period)*unit, true, cleanup
		}
	}
	if out.EngineEdition == engineExpress {
		var bytes sql.NullInt64
		if s.db.QueryRowContext(ctx, "SELECT SUM(CAST(size AS bigint)) * 8192 FROM sys.database_files WHERE type = 0").Scan(&bytes) == nil {
			out.DatabaseBytes = bytes.Int64
		}
	}
	return out, nil
}

func (s *driverSource) Table(ctx context.Context, schema, name string) (TableDef, error) {
	def := TableDef{Name: name}
	full := ctIdent(schema) + "." + ctIdent(name)
	var (
		oid                   int64
		kind                  string
		temporal, mem, ext    int
		tracked               int
		viewCT, viewDef       bool
		graph                 int
		objID                 sql.NullInt64
		objType               sql.NullString
		temporalN, memN, extN sql.NullInt64
	)
	err := s.db.QueryRowContext(ctx, `SELECT o.object_id, o.type, CAST(ISNULL(t.temporal_type, 0) AS int),
		CAST(ISNULL(t.is_memory_optimized, 0) AS int), CAST(ISNULL(t.is_external, 0) AS int),
		CASE WHEN EXISTS (SELECT 1 FROM sys.change_tracking_tables AS ct WHERE ct.object_id = o.object_id) THEN 1 ELSE 0 END
		FROM sys.objects AS o LEFT JOIN sys.tables AS t ON t.object_id = o.object_id
		WHERE o.object_id = OBJECT_ID(@full) AND o.type IN ('U', 'V')`, sql.Named("full", full)).
		Scan(&objID, &objType, &temporalN, &memN, &extN, &tracked)
	if err == sql.ErrNoRows {
		return def, nil
	}
	if err != nil {
		return def, classify(err)
	}
	oid, temporal, mem, ext = objID.Int64, int(temporalN.Int64), int(memN.Int64), int(extN.Int64)
	def.Exists = true
	def.Tracked = tracked == 1
	// Graph tables only exist from SQL Server 2017: ask only where the
	// catalog has the column.
	if err := s.db.QueryRowContext(ctx, `DECLARE @g int = 0;
		IF COL_LENGTH('sys.tables', 'is_node') IS NOT NULL
		  EXEC sp_executesql N'SELECT @g = CASE WHEN is_node = 1 OR is_edge = 1 THEN 1 ELSE 0 END FROM sys.tables WHERE object_id = @oid',
		       N'@g int OUTPUT, @oid int', @g OUTPUT, @oid = @o;
		SELECT @g;`, sql.Named("o", oid)).Scan(&graph); err != nil {
		return def, classify(err)
	}
	switch {
	case strings.TrimSpace(objType.String) == "V":
		kind = "view"
	case temporal == 1:
		kind = "temporal history table"
	case mem == 1:
		kind = "memory-optimized table"
	case ext == 1:
		kind = "external table"
	case graph == 1:
		kind = "graph table"
	}
	def.Kind = kind

	if err := s.db.QueryRowContext(ctx, `SELECT ISNULL(HAS_PERMS_BY_NAME(@full, 'OBJECT', 'VIEW CHANGE TRACKING'), 0),
		ISNULL(HAS_PERMS_BY_NAME(@full, 'OBJECT', 'VIEW DEFINITION'), 0)`, sql.Named("full", full)).Scan(&viewCT, &viewDef); err != nil {
		return def, classify(err)
	}
	def.ViewChangeTracking, def.ViewDefinition = viewCT, viewDef

	// SELECT and UPDATE can be granted or denied per column, so they are
	// asked per column. INSERT cannot: SQL Server has no column-level INSERT
	// permission and HAS_PERMS_BY_NAME answers NULL when asked for one, so it
	// is asked on the table and holds for every column.
	rows, err := s.db.QueryContext(ctx, `SELECT c.name, ISNULL(CASE WHEN ty.is_assembly_type = 1 THEN ty.name ELSE bt.name END, ty.name),
		c.max_length, c.precision, c.scale, c.is_nullable, c.is_identity, c.is_computed, c.collation_name,
		ISNULL(HAS_PERMS_BY_NAME(@full, 'OBJECT', 'SELECT', c.name, 'COLUMN'), 0),
		ISNULL(HAS_PERMS_BY_NAME(@full, 'OBJECT', 'INSERT'), 0),
		ISNULL(HAS_PERMS_BY_NAME(@full, 'OBJECT', 'UPDATE', c.name, 'COLUMN'), 0)
		FROM sys.columns AS c
		JOIN sys.types AS ty ON ty.user_type_id = c.user_type_id
		LEFT JOIN sys.types AS bt ON bt.user_type_id = c.system_type_id
		WHERE c.object_id = @oid ORDER BY c.column_id`, sql.Named("full", full), sql.Named("oid", oid))
	if err != nil {
		return def, classify(err)
	}
	for rows.Next() {
		var (
			c                   ColumnDef
			typ                 string
			maxLen, prec, scale int
			collation           sql.NullString
		)
		if err := rows.Scan(&c.Name, &typ, &maxLen, &prec, &scale, &c.Nullable, &c.Identity, &c.Computed, &collation,
			&c.CanSelect, &c.CanInsert, &c.CanUpdate); err != nil {
			rows.Close()
			return def, classify(err)
		}
		c.Type, c.Collation = declaredType(typ, maxLen, prec, scale), collation.String
		def.Columns = append(def.Columns, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return def, classify(err)
	}
	rows.Close()

	// Indexes by their key columns; the primary key is the one that says so.
	rows, err = s.db.QueryContext(ctx, `SELECT i.index_id, i.is_primary_key, c.name
		FROM sys.indexes AS i
		JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 0 AND ic.key_ordinal > 0
		JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
		WHERE i.object_id = @oid AND i.index_id > 0 AND i.type IN (1, 2) AND i.has_filter = 0
		ORDER BY i.index_id, ic.key_ordinal`, sql.Named("oid", oid))
	if err != nil {
		return def, classify(err)
	}
	byIndex := map[int][]string{}
	var order []int
	for rows.Next() {
		var (
			id      int
			primary bool
			col     string
		)
		if err := rows.Scan(&id, &primary, &col); err != nil {
			rows.Close()
			return def, classify(err)
		}
		if _, seen := byIndex[id]; !seen {
			order = append(order, id)
		}
		byIndex[id] = append(byIndex[id], col)
		if primary {
			def.PrimaryKey = byIndex[id]
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return def, classify(err)
	}
	rows.Close()
	for _, id := range order {
		def.Indexes = append(def.Indexes, byIndex[id])
	}

	rows, err = s.db.QueryContext(ctx, `SELECT fk.object_id, pc.name, rs.name, rt.name, rc.name
		FROM sys.foreign_keys AS fk
		JOIN sys.foreign_key_columns AS fkc ON fkc.constraint_object_id = fk.object_id
		JOIN sys.columns AS pc ON pc.object_id = fkc.parent_object_id AND pc.column_id = fkc.parent_column_id
		JOIN sys.tables AS rt ON rt.object_id = fkc.referenced_object_id
		JOIN sys.schemas AS rs ON rs.schema_id = rt.schema_id
		JOIN sys.columns AS rc ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id
		WHERE fk.parent_object_id = @oid ORDER BY fk.object_id, fkc.constraint_column_id`, sql.Named("oid", oid))
	if err != nil {
		return def, classify(err)
	}
	fks := map[int64]*config.ForeignKey{}
	var fkOrder []int64
	for rows.Next() {
		var (
			id                              int64
			col, targetSchema, target, tcol string
		)
		if err := rows.Scan(&id, &col, &targetSchema, &target, &tcol); err != nil {
			rows.Close()
			return def, classify(err)
		}
		fk, ok := fks[id]
		if !ok {
			if !strings.EqualFold(targetSchema, schema) {
				target = targetSchema + "." + target
			}
			fk = &config.ForeignKey{TargetTable: target}
			fks[id] = fk
			fkOrder = append(fkOrder, id)
		}
		fk.Columns = append(fk.Columns, col)
		fk.TargetColumns = append(fk.TargetColumns, tcol)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return def, classify(err)
	}
	rows.Close()
	for _, id := range fkOrder {
		def.ForeignKeys = append(def.ForeignKeys, *fks[id])
	}
	return def, nil
}

func (s *driverSource) Since(ctx context.Context) (SinceInfo, error) {
	var out SinceInfo
	qt := ctIdent(changes.Schema) + "." + ctIdent(changes.Table)
	var oid sql.NullInt64
	if err := s.db.QueryRowContext(ctx, "SELECT OBJECT_ID(@t, N'U')", sql.Named("t", qt)).Scan(&oid); err != nil {
		return out, classify(err)
	}
	if !oid.Valid {
		return out, nil
	}
	out.Exists = true

	var tracked bool
	if err := s.db.QueryRowContext(ctx, `SELECT CASE WHEN EXISTS (SELECT 1 FROM sys.change_tracking_tables WHERE object_id = @oid) THEN 1 ELSE 0 END,
		ISNULL(HAS_PERMS_BY_NAME(@t, 'OBJECT', 'SELECT'), 0), ISNULL(HAS_PERMS_BY_NAME(@t, 'OBJECT', 'INSERT'), 0),
		ISNULL(HAS_PERMS_BY_NAME(@t, 'OBJECT', 'UPDATE'), 0), ISNULL(HAS_PERMS_BY_NAME(@t, 'OBJECT', 'DELETE'), 0)`,
		sql.Named("oid", oid.Int64), sql.Named("t", qt)).Scan(&tracked, &out.Select, &out.Insert, &out.Update, &out.Delete); err != nil {
		return out, classify(err)
	}
	out.Tracked = tracked

	rows, err := s.db.QueryContext(ctx, `SELECT c.name, ISNULL(bt.name, ty.name), c.max_length, c.scale, c.is_nullable
		FROM sys.columns AS c JOIN sys.types AS ty ON ty.user_type_id = c.user_type_id
		LEFT JOIN sys.types AS bt ON bt.user_type_id = c.system_type_id
		WHERE c.object_id = @oid ORDER BY c.column_id`, sql.Named("oid", oid.Int64))
	if err != nil {
		return out, classify(err)
	}
	for rows.Next() {
		var c SinceColumn
		if err := rows.Scan(&c.Name, &c.Type, &c.Length, &c.Scale, &c.Nullable); err != nil {
			rows.Close()
			return out, classify(err)
		}
		out.Columns = append(out.Columns, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return out, classify(err)
	}
	rows.Close()

	rows, err = s.db.QueryContext(ctx, `SELECT i.name, i.is_unique, i.has_filter, ic.is_included_column, c.name
		FROM sys.indexes AS i
		JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
		JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
		WHERE i.object_id = @oid AND i.type = 2
		ORDER BY i.name, ic.is_included_column, ic.key_ordinal, c.column_id`, sql.Named("oid", oid.Int64))
	if err != nil {
		return out, classify(err)
	}
	byName := map[string]*SinceIndex{}
	var names []string
	for rows.Next() {
		var (
			name             string
			unique, filtered bool
			included         bool
			col              string
		)
		if err := rows.Scan(&name, &unique, &filtered, &included, &col); err != nil {
			rows.Close()
			return out, classify(err)
		}
		ix, ok := byName[name]
		if !ok {
			ix = &SinceIndex{Name: name, Unique: unique, Filtered: filtered}
			byName[name] = ix
			names = append(names, name)
		}
		if included {
			ix.Include = append(ix.Include, col)
		} else {
			ix.Keys = append(ix.Keys, col)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return out, classify(err)
	}
	rows.Close()
	for _, n := range names {
		out.Indexes = append(out.Indexes, *byName[n])
	}

	if out.Select {
		rows, err = s.db.QueryContext(ctx, "SELECT doc_id FROM "+qt+" WHERE source_table = @b AND scope = 0x",
			sql.Named("b", []byte(changes.Bookkeeping)))
		if err != nil {
			return out, classify(err)
		}
		for rows.Next() {
			var doc []byte
			if err := rows.Scan(&doc); err != nil {
				rows.Close()
				return out, classify(err)
			}
			out.Seeds = append(out.Seeds, string(doc))
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return out, classify(err)
		}
		rows.Close()
	} else {
		// Without SELECT the rows cannot be read; the missing right is
		// reported on its own, so do not add a second, misleading problem.
		out.Seeds = append(out.Seeds, changes.SQLServerSeedDocs...)
	}

	var bytes sql.NullInt64
	if s.db.QueryRowContext(ctx, "SELECT SUM(used_page_count) * 8192 FROM sys.dm_db_partition_stats WHERE object_id = @oid", sql.Named("oid", oid.Int64)).Scan(&bytes) == nil {
		out.Bytes = bytes.Int64
	}
	return out, nil
}
