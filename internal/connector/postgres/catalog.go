// Package postgres is the PostgreSQL connector, built on logical replication
// with the pgoutput plugin. The replication slot's LSN is the feed position.
//
// This file implements config.Catalog: what the connector knows about the
// database from its system catalogs, without reading any rows.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
)

// Catalog answers config.Catalog from pg_catalog and information_schema.
// It is built once per validation run and caches nothing across runs, so a
// reload always sees the live schema.
type Catalog struct {
	db     *sql.DB
	schema string
	// Publication is the logical-replication publication the feed reads,
	// from the config's feed section.
	Publication string
	// Slot is the replication slot the feed uses, from the config.
	Slot   string
	tables map[string]config.TableInfo
	role        string
	// generated names the generated columns of each table, by table then
	// column. They are never in tables[name].Columns (Postgres never puts
	// them in the WAL before version 18, so Since never syncs them), but
	// they are tracked here so a misconfigured exclude naming one gets a
	// clearer message than "does not exist".
	generated map[string]map[string]bool

	// dsn and push serve the push path: idle pgconn connections, opened
	// on first use, so a push can pipeline its writes in one round trip.
	// Pull-only servers never open one.
	dsn  string
	push chan *pgconn.PgConn
	once sync.Once
}

// DSN builds a lib/pq connection string from the environment connection.
// The password is URL-escaped; nothing here is ever logged.
func DSN(d *config.Database) string {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(d.User, d.Password),
		Host:   fmt.Sprintf("%s:%d", d.Host, d.Port),
		Path:   "/" + d.Name,
	}
	q := url.Values{}
	if d.TLS {
		q.Set("sslmode", "require")
	} else {
		q.Set("sslmode", "disable")
	}
	for k, v := range d.Params {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// Open connects with the given connection and loads the catalog for the
// configured schema. Only the tables named in cfg are introspected.
func Open(ctx context.Context, d *config.Database, cfg *config.Config) (*Catalog, error) {
	db, err := sql.Open("postgres", DSN(d))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, redact(err)
	}
	c := &Catalog{db: db, schema: cfg.SchemaOr(d.Schema), role: d.User, tables: map[string]config.TableInfo{}, generated: map[string]map[string]bool{}, dsn: DSN(d)}
	c.Publication = cfg.Feed.Publication
	c.Slot = cfg.Feed.Slot
	if err := c.load(ctx, cfg.TableNames()); err != nil {
		db.Close()
		return nil, err
	}
	return c, nil
}

// Schema returns the namespace every configured table lives in.
func (c *Catalog) Schema() string { return c.schema }

// qualified renders schema.table, both quoted, so a statement pastes
// correctly whatever the operator's search_path.
func (c *Catalog) qualified(table string) string {
	return pq.QuoteIdentifier(c.schema) + "." + pq.QuoteIdentifier(table)
}

// Close releases the connection.
func (c *Catalog) Close() error {
	c.once.Do(func() { c.push = make(chan *pgconn.PgConn, pushIdle) })
	for {
		select {
		case pc := <-c.push:
			pc.Close(context.Background())
			continue
		default:
		}
		break
	}
	return c.db.Close()
}

// pushIdle is how many idle push connections are kept.
const pushIdle = 8

// pushConn returns an idle push connection or opens one.
func (c *Catalog) pushConn(ctx context.Context) (*pgconn.PgConn, error) {
	c.once.Do(func() { c.push = make(chan *pgconn.PgConn, pushIdle) })
	for {
		select {
		case pc := <-c.push:
			if pc.IsClosed() {
				continue
			}
			return pc, nil
		default:
		}
		pc, err := pgconn.Connect(ctx, c.dsn)
		if err != nil {
			return nil, redact(err)
		}
		return pc, nil
	}
}

// releasePush returns a healthy connection to the idle set, or closes it.
func (c *Catalog) releasePush(pc *pgconn.PgConn, healthy bool) {
	if healthy && !pc.IsClosed() {
		select {
		case c.push <- pc:
			return
		default:
		}
	}
	pc.Close(context.Background())
}

// Tables returns every introspected table, for the engine.
func (c *Catalog) Tables() map[string]config.TableInfo { return c.tables }

// Table implements config.Catalog.
func (c *Catalog) Table(name string) (config.TableInfo, bool) {
	t, ok := c.tables[name]
	return t, ok
}

// DeclaresForeignKeys implements config.Catalog.
func (c *Catalog) DeclaresForeignKeys() bool { return true }

// IsGenerated implements config.GeneratedColumn: it reports whether a
// column is a Postgres GENERATED ALWAYS ... STORED column, which is
// absent from the table's Columns because it is never synced.
func (c *Catalog) IsGenerated(table, column string) bool {
	return c.generated[table][column]
}

// CanRead implements config.ReadChecker: the role needs USAGE on the
// schema and SELECT on the table, or every pull of it fails.
func (c *Catalog) CanRead(table string) error {
	var usage bool
	if err := c.db.QueryRow(`SELECT has_schema_privilege($1, $2, 'USAGE')`, c.role, c.schema).Scan(&usage); err != nil {
		return redact(err)
	}
	if !usage {
		return fmt.Errorf("the database role cannot use schema %q; run GRANT USAGE ON SCHEMA %s TO %s", c.schema, pq.QuoteIdentifier(c.schema), pq.QuoteIdentifier(c.role))
	}
	var sel bool
	if err := c.db.QueryRow(`SELECT has_table_privilege($1, $2, 'SELECT')`, c.role, c.qualified(table)).Scan(&sel); err != nil {
		return redact(err)
	}
	if !sel {
		return fmt.Errorf("the database role cannot read this table; run GRANT SELECT ON %s TO %s", c.qualified(table), pq.QuoteIdentifier(c.role))
	}
	return nil
}

// CanWrite implements config.Catalog.
func (c *Catalog) CanWrite(table string) bool {
	var ok bool
	// Push inserts and updates; it never deletes, so DELETE is not asked
	// for. Column-level grants count: a role that may update only some
	// columns can write the table, and the columns left out are read-only
	// to devices.
	q := `SELECT has_any_column_privilege($1, $2, 'INSERT')
	         AND has_any_column_privilege($1, $2, 'UPDATE')`
	if err := c.db.QueryRow(q, c.role, c.qualified(table)).Scan(&ok); err != nil {
		return false
	}
	return ok
}

// ChangeFeed implements config.Catalog. It checks wal_level, the role's
// REPLICATION attribute, that the configured publication exists and
// publishes insert, update and delete, that no configured table is
// partitioned, that the publication includes every configured table with
// every column and no row filter, and that every configured table has
// REPLICA IDENTITY FULL. Each failure names the statement that fixes it.
func (c *Catalog) ChangeFeed() error {
	var walLevel string
	if err := c.db.QueryRow(`SHOW wal_level`).Scan(&walLevel); err != nil {
		return redact(err)
	}
	if walLevel != "logical" {
		return fmt.Errorf("wal_level is %q; set wal_level = logical in postgresql.conf and restart the server", walLevel)
	}

	var canRepl bool
	// Amazon RDS and Aurora grant replication through membership in the
	// rds_replication role rather than the REPLICATION attribute.
	if err := c.db.QueryRow(`SELECT rolreplication OR rolsuper
	         OR EXISTS (SELECT 1 FROM pg_roles r WHERE r.rolname = 'rds_replication'
	                    AND pg_has_role(current_user, r.oid, 'member'))
	       FROM pg_roles WHERE rolname = current_user`).Scan(&canRepl); err != nil {
		return redact(err)
	}
	if !canRepl {
		return fmt.Errorf("role %q cannot open a replication connection; run ALTER ROLE %s REPLICATION (on Amazon RDS or Aurora: GRANT rds_replication TO %s)", c.role, pq.QuoteIdentifier(c.role), pq.QuoteIdentifier(c.role))
	}

	names := make([]string, 0, len(c.tables))
	for name := range c.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = c.qualified(n)
	}

	var pubInsert, pubUpdate, pubDelete, pubTruncate bool
	err := c.db.QueryRow(`SELECT pubinsert, pubupdate, pubdelete, pubtruncate FROM pg_publication WHERE pubname = $1`, c.Publication).
		Scan(&pubInsert, &pubUpdate, &pubDelete, &pubTruncate)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return fmt.Errorf("publication %q does not exist; run CREATE PUBLICATION %s FOR TABLE %s", c.Publication, c.Publication, strings.Join(quoted, ", "))
	case err != nil:
		return redact(err)
	case !pubInsert || !pubUpdate || !pubDelete || !pubTruncate:
		// Truncate too: without it a TRUNCATE never reaches the feed and
		// devices keep rows the table no longer has.
		return fmt.Errorf("publication %q must publish insert, update, delete and truncate; run ALTER PUBLICATION %s SET (publish = 'insert, update, delete, truncate')", c.Publication, c.Publication)
	}

	// A slot of the same name in another database belongs to something
	// else: two servers would fight over it.
	if c.Slot != "" {
		var slotDB, plugin sql.NullString
		err := c.db.QueryRow(`SELECT database, plugin FROM pg_replication_slots WHERE slot_name = $1`, c.Slot).Scan(&slotDB, &plugin)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return redact(err)
		default:
			var here string
			if err := c.db.QueryRow(`SELECT current_database()`).Scan(&here); err != nil {
				return redact(err)
			}
			if slotDB.String != here {
				return fmt.Errorf("replication slot %q belongs to database %q, not %q; set feed.slot to a name of its own", c.Slot, slotDB.String, here)
			}
			if plugin.String != "pgoutput" {
				return fmt.Errorf("replication slot %q uses plugin %q, not pgoutput; set feed.slot to a name of its own", c.Slot, plugin.String)
			}
		}
	}

	// A partitioned table is checked before publication membership: by
	// default pgoutput (and so pg_publication_tables) names the leaf
	// partitions, not the partitioned table itself, so looking the
	// configured name up in the publication first would misreport this
	// as the table simply missing from the publication.
	var partitioned []string
	for _, name := range names {
		var relkind string
		if err := c.db.QueryRow(`SELECT c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2`,
			c.schema, name).Scan(&relkind); err != nil {
			return redact(err)
		}
		if relkind == "p" {
			partitioned = append(partitioned, c.qualified(name))
		}
	}
	if len(partitioned) > 0 {
		return fmt.Errorf("partitioned table(s) %s are not supported by the feed yet: pgoutput reports changes under the partitions' own names, not the partitioned table's; configure the partitions individually in the publication instead, or wait for partitioned-table support",
			strings.Join(partitioned, ", "))
	}

	// pg_publication_tables.attnames and .rowfilter exist only from
	// Postgres 15 on; guard the reference so the extra checks below run
	// on 16 and 17 (what Since is tested against) and are skipped,
	// rather than failing, against an older server.
	var serverVersion int
	if err := c.db.QueryRow(`SELECT current_setting('server_version_num')::int`).Scan(&serverVersion); err != nil {
		return redact(err)
	}
	checkMembership := serverVersion >= 150000

	var missing, filtered []string
	var incomplete []string
	for _, name := range names {
		var in bool
		if !checkMembership {
			if err := c.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname = $1 AND schemaname = $2 AND tablename = $3)`,
				c.Publication, c.schema, name).Scan(&in); err != nil {
				return redact(err)
			}
			if !in {
				missing = append(missing, pq.QuoteIdentifier(name))
			}
			continue
		}
		var attnames []string
		var rowfilter sql.NullString
		err := c.db.QueryRow(`SELECT attnames, rowfilter FROM pg_publication_tables WHERE pubname = $1 AND schemaname = $2 AND tablename = $3`,
			c.Publication, c.schema, name).Scan(pq.Array(&attnames), &rowfilter)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			missing = append(missing, c.qualified(name))
			continue
		case err != nil:
			return redact(err)
		}
		if rowfilter.Valid {
			filtered = append(filtered, name)
		}
		have := make(map[string]bool, len(attnames))
		for _, a := range attnames {
			have[a] = true
		}
		var missingCols []string
		for col := range c.tables[name].Columns {
			if !have[col] {
				missingCols = append(missingCols, col)
			}
		}
		if len(missingCols) > 0 {
			sort.Strings(missingCols)
			incomplete = append(incomplete, fmt.Sprintf("%s (missing %s)", c.qualified(name), strings.Join(missingCols, ", ")))
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("publication %q does not include %s; run ALTER PUBLICATION %s ADD TABLE %s", c.Publication, strings.Join(missing, ", "), c.Publication, strings.Join(missing, ", "))
	}
	if len(filtered) > 0 {
		quoted := make([]string, len(filtered))
		for i, n := range filtered {
			quoted[i] = c.qualified(n)
		}
		return fmt.Errorf("publication %q filters rows of %s; Since needs every row, not a filtered subset; run ALTER PUBLICATION %s SET TABLE %s without a WHERE clause for each",
			c.Publication, strings.Join(quoted, ", "), c.Publication, strings.Join(quoted, ", "))
	}
	if len(incomplete) > 0 {
		return fmt.Errorf("publication %q does not publish every column of %s; run ALTER PUBLICATION %s SET TABLE \"<table>\" for each, with no column list, so every column is published",
			c.Publication, strings.Join(incomplete, ", "), c.Publication)
	}

	var notFull []string
	for _, name := range names {
		var ident string
		if err := c.db.QueryRow(`SELECT c.relreplident FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2`,
			c.schema, name).Scan(&ident); err != nil {
			return redact(err)
		}
		if ident != "f" {
			notFull = append(notFull, fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL;", c.qualified(name)))
		}
	}
	if len(notFull) > 0 {
		return fmt.Errorf("deletes and scope changes can only be stamped from the old row, which needs REPLICA IDENTITY FULL; run %s", strings.Join(notFull, " "))
	}
	return nil
}

// IndexStatement renders CREATE INDEX in Postgres syntax, CONCURRENTLY so
// it can be pasted against a live database, with the table qualified by
// the configured schema. A path scope becomes an expression column.
func (c *Catalog) IndexStatement(table string, cols []string) string {
	exprs := make([]string, len(cols))
	for i, col := range cols {
		exprs[i] = indexExpr(col)
	}
	name := table + "_" + strings.ReplaceAll(strings.Join(cols, "_"), ".", "_") + "_idx"
	return fmt.Sprintf("CREATE INDEX CONCURRENTLY %s ON %s (%s);", pq.QuoteIdentifier(name), c.qualified(table), strings.Join(exprs, ", "))
}

func (c *Catalog) load(ctx context.Context, names []string) error {
	for _, name := range names {
		info, ok, err := c.loadTable(ctx, name)
		if err != nil {
			return fmt.Errorf("introspecting %s.%s: %w", c.schema, name, redact(err))
		}
		if ok {
			c.tables[name] = info
		}
	}
	return nil
}

func (c *Catalog) loadTable(ctx context.Context, name string) (config.TableInfo, bool, error) {
	info := config.TableInfo{Columns: map[string]config.Column{}}

	var oid uint32
	err := c.db.QueryRowContext(ctx, `
	    SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
	    WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r','p')`, c.schema, name).Scan(&oid)
	if errors.Is(err, sql.ErrNoRows) {
		return info, false, nil
	}
	if err != nil {
		return info, false, err
	}

	// GENERATED ALWAYS ... STORED columns are excluded here (attgenerated
	// <> ''): before Postgres 18, pgoutput never sends them and
	// pg_publication_tables.attnames never lists them, so Since cannot
	// sync them and must not expect them in the WAL or the publication.
	rows, err := c.db.QueryContext(ctx, `
	    SELECT a.attname, format_type(a.atttypid, a.atttypmod), t.typcategory,
	           has_column_privilege(a.attrelid, a.attnum, 'INSERT'),
	           has_column_privilege(a.attrelid, a.attnum, 'UPDATE')
	    FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
	    WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
	    ORDER BY a.attnum`, oid)
	if err != nil {
		return info, false, err
	}
	for rows.Next() {
		var col, typ, cat string
		var ins, upd bool
		if err := rows.Scan(&col, &typ, &cat, &ins, &upd); err != nil {
			rows.Close()
			return info, false, err
		}
		info.Columns[col] = config.Column{Kind: kindOf(cat, typ), Type: typ, NoInsert: !ins, NoUpdate: !upd}
	}
	rows.Close()

	// Generated column names, tracked separately (not in info.Columns,
	// since they are never synced) so a misconfigured exclude naming one
	// can be given a clearer message than "does not exist".
	genRows, err := c.db.QueryContext(ctx, `
	    SELECT a.attname FROM pg_attribute a
	    WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated <> ''`, oid)
	if err != nil {
		return info, false, err
	}
	gen := map[string]bool{}
	for genRows.Next() {
		var col string
		if err := genRows.Scan(&col); err != nil {
			genRows.Close()
			return info, false, err
		}
		gen[col] = true
	}
	genRows.Close()
	c.generated[name] = gen

	// Constraints: primary key and foreign keys, with column names in order.
	rows, err = c.db.QueryContext(ctx, `
	    SELECT con.contype,
	           ARRAY(SELECT a.attname FROM unnest(con.conkey) WITH ORDINALITY k(attnum, ord)
	                 JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum ORDER BY k.ord),
	           COALESCE(fc.relname, ''),
	           ARRAY(SELECT a.attname FROM unnest(con.confkey) WITH ORDINALITY k(attnum, ord)
	                 JOIN pg_attribute a ON a.attrelid = con.confrelid AND a.attnum = k.attnum ORDER BY k.ord)
	    FROM pg_constraint con LEFT JOIN pg_class fc ON fc.oid = con.confrelid
	    WHERE con.conrelid = $1 AND con.contype IN ('p','f')`, oid)
	if err != nil {
		return info, false, err
	}
	for rows.Next() {
		var typ, target string
		var cols, tcols []string
		if err := rows.Scan(&typ, pq.Array(&cols), &target, pq.Array(&tcols)); err != nil {
			rows.Close()
			return info, false, err
		}
		switch typ {
		case "p":
			info.PrimaryKey = cols
		case "f":
			info.ForeignKeys = append(info.ForeignKeys, config.ForeignKey{Columns: cols, TargetTable: target, TargetColumns: tcols})
		}
	}
	rows.Close()

	// Indexes, as ordered column lists. An expression position is rendered
	// by pg_get_indexdef and recognized when it is a jsonb path; any other
	// expression keeps its SQL text and matches nothing.
	rows, err = c.db.QueryContext(ctx, `
	    SELECT ARRAY(SELECT CASE WHEN k.attnum = 0 THEN pg_get_indexdef(i.indexrelid, k.ord::int, true)
	                             ELSE a.attname END
	                 FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ord)
	                 LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum ORDER BY k.ord)
	    FROM pg_index i WHERE i.indrelid = $1 AND i.indisvalid`, oid)
	if err != nil {
		return info, false, err
	}
	for rows.Next() {
		var cols []string
		if err := rows.Scan(pq.Array(&cols)); err != nil {
			rows.Close()
			return info, false, err
		}
		for j := range cols {
			cols[j] = indexColumnName(cols[j])
		}
		info.Indexes = append(info.Indexes, cols)
	}
	rows.Close()

	return info, true, nil
}

// kindOf maps a Postgres type category to the broad kind conflict rules
// are checked against. Categories: N numeric, S string, D date/time,
// B boolean, U user-defined (bytea, uuid, json live here).
func kindOf(category, typ string) config.Kind {
	switch category {
	case "N":
		return config.KindNumber
	case "S":
		return config.KindString
	case "D":
		return config.KindTime
	case "B":
		return config.KindBool
	}
	switch {
	case typ == "uuid":
		return config.KindUUID
	case typ == "bytea":
		return config.KindBinary
	case typ == "json", typ == "jsonb":
		return config.KindJSON
	case typ == "text", strings.HasPrefix(typ, "character"), typ == "citext":
		return config.KindString
	}
	return config.KindUnknown
}

// pgURLPassword matches the userinfo password in a postgres:// or
// postgresql:// connection URL, so redact can strip it the same way it
// strips a keyword/value "password=" pair.
var pgURLPassword = regexp.MustCompile(`(postgres(?:ql)?://[^:/?#@]*:)[^@]*(@)`)

// redact strips anything that could carry a password from a driver error,
// in either connection-string form: keyword/value ("password=...") and
// the postgres://user:password@host URL form.
func redact(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if i := strings.Index(msg, "password="); i >= 0 {
		msg = msg[:i] + "password=<redacted>"
	}
	msg = pgURLPassword.ReplaceAllString(msg, "${1}<redacted>${2}")
	return errors.New(msg)
}
