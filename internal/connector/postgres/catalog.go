// Package postgres is the PostgreSQL connector, built on logical replication
// with the pgoutput plugin. The replication slot's LSN is the feed position.
//
// This file implements config.Catalog: what the connector knows about the
// database from its system catalogs, without reading any rows.
package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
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
	Slot string
	// cfg is the configuration the catalog was opened for. Warnings reads
	// the tables' scopes from it; nil (a catalog built by hand) skips the
	// checks that need it.
	cfg    *config.Config
	tables map[string]config.TableInfo
	role   string
	// dbName is the database the catalog is connected to, for the
	// statements it prints.
	dbName string
	// generated names the generated columns of each table, by table then
	// column. They are never in tables[name].Columns (Postgres never puts
	// them in the WAL before version 18, so Since never syncs them), but
	// they are tracked here so a misconfigured exclude naming one gets a
	// clearer message than "does not exist".
	generated map[string]map[string]bool
	// output names each column's output function, by table then column,
	// for textExpr.
	output map[string]map[string]string

	// dsn and push serve the push path: idle pgconn connections, opened
	// on first use, so a push can pipeline its writes in one round trip.
	// Pull-only servers never open one.
	dsn   string
	push  chan idleConn
	slots chan struct{}
	once  sync.Once
	// writeCap caps open push connections.
	writeCap int
	// roChecked is set once WriteProblems has checked for a read-only
	// database, so it is reported once rather than for every table.
	roChecked bool
	// extra are pools opened for others (the change store's lease
	// connection), closed with the catalog.
	extra []*sql.DB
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
	// Named, so a DBA can tell Since's sessions apart in pg_stat_activity;
	// a connection parameter of the same name overrides it.
	q.Set("application_name", "since")
	for k, v := range d.Params {
		q.Set(k, v)
	}
	// The session settings row versions depend on go in options, which
	// both drivers pass to the server in the startup packet, so every
	// pooled, push and replication connection has them from its first
	// statement. They come after any options of the operator's own, so a
	// repeated -c cannot undo them.
	opts := pgtext.Options()
	if own := strings.TrimSpace(q.Get("options")); own != "" {
		opts = own + " " + opts
	}
	q.Set("options", opts)
	// lib/pq sends extra_float_digits=2 as a startup parameter of its own
	// unless the connection string names one, and a startup parameter
	// outranks options. Name it, with the value options sets.
	q.Set("extra_float_digits", "3")
	u.RawQuery = q.Encode()
	return u.String()
}

// checkSession reads the session settings back on one connection and
// fails, naming each one, if any did not take. query runs one statement
// and returns its single row as text.
func checkSession(query func(sql string) ([]string, error)) error {
	got, err := query(pgtext.CheckQuery())
	if err != nil {
		return fmt.Errorf("read session settings: %w", redact(err))
	}
	return pgtext.Check(got)
}

// checkSQLSession runs checkSession over the database/sql pool.
func checkSQLSession(ctx context.Context, db *sql.DB) error {
	return checkSession(func(q string) ([]string, error) {
		got := make([]string, len(pgtext.Session))
		ptrs := make([]any, len(got))
		for i := range got {
			ptrs[i] = &got[i]
		}
		return got, db.QueryRowContext(ctx, q).Scan(ptrs...)
	})
}

// checkConnSession runs checkSession over one pgconn connection, a push
// or a replication connection.
func checkConnSession(ctx context.Context, pc *pgconn.PgConn) error {
	return checkSession(func(q string) ([]string, error) {
		res, err := pc.Exec(ctx, q).ReadAll()
		if err != nil {
			return nil, err
		}
		if len(res) != 1 || len(res[0].Rows) != 1 {
			return nil, errors.New("no row")
		}
		row := res[0].Rows[0]
		got := make([]string, len(row))
		for i, v := range row {
			got[i] = string(v)
		}
		return got, nil
	})
}

// Open connects with the given connection and loads the catalog for the
// configured schema. Only the tables named in cfg are introspected.
func Open(ctx context.Context, d *config.Database, cfg *config.Config) (*Catalog, error) {
	db, err := sql.Open("postgres", readDSN(d))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(cfg.Connections.ReadOr())
	db.SetMaxIdleConns(cfg.Connections.ReadOr())
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, connectError(err)
	}
	if err := checkSQLSession(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	c := &Catalog{db: db, schema: cfg.SchemaOr(d.Schema), role: d.User, dbName: d.Name, tables: map[string]config.TableInfo{}, generated: map[string]map[string]bool{}, output: map[string]map[string]string{}, dsn: DSN(d), writeCap: cfg.Connections.WriteOr()}
	c.cfg = cfg
	c.Publication = cfg.Feed.Publication
	c.Slot = cfg.Feed.Slot
	if err := c.load(ctx, cfg.TableNames()); err != nil {
		db.Close()
		return nil, err
	}
	return c, nil
}

// readIdleTxTimeout ends a read session that sits idle inside a
// transaction (a stuck client, a lost network), so it cannot hold back
// vacuum or a lock for long.
const readIdleTxTimeout = "60000"

// readDSN is DSN with idle_in_transaction_session_timeout set to 60 seconds.
// Only the read pool uses it; the push, feed and replication connections
// keep their own settings.
func readDSN(d *config.Database) string {
	u, err := url.Parse(DSN(d))
	if err != nil {
		return DSN(d)
	}
	q := u.Query()
	q.Set("options", strings.TrimSpace(q.Get("options")+" -c idle_in_transaction_session_timeout="+readIdleTxTimeout))
	u.RawQuery = q.Encode()
	return u.String()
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
	c.initPush()
	for {
		select {
		case ic := <-c.push:
			ic.pc.Close(context.Background())
			continue
		default:
		}
		break
	}
	for _, db := range c.extra {
		db.Close()
	}
	return c.db.Close()
}

type idleConn struct {
	pc *pgconn.PgConn
	at time.Time
}

// pingAfter is how long a push connection may sit idle before it is
// checked on reuse: a database restarted meanwhile leaves it dead, and the
// first push after the restart would otherwise fail with 503.
const pingAfter = 15 * time.Second

func (c *Catalog) initPush() {
	c.once.Do(func() {
		n := c.writeCap
		if n <= 0 {
			n = config.DefaultWriteConnections
		}
		c.push = make(chan idleConn, n)
		c.slots = make(chan struct{}, n)
	})
}

// pushConn returns an idle push connection or opens one. At most the write
// cap are open at once; past it a push waits for one to be released.
func (c *Catalog) pushConn(ctx context.Context) (*pgconn.PgConn, error) {
	c.initPush()
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	for {
		select {
		case ic := <-c.push:
			if ic.pc.IsClosed() {
				continue
			}
			if time.Since(ic.at) > pingAfter {
				pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := ic.pc.Ping(pctx)
				cancel()
				if err != nil {
					ic.pc.Close(context.Background())
					continue
				}
			}
			return ic.pc, nil
		default:
		}
		pc, err := pgconn.Connect(ctx, c.dsn)
		if err != nil {
			<-c.slots
			return nil, redact(err)
		}
		// A push reads back the rows it writes and hashes them, so its
		// connection is checked like the pool's.
		if err := checkConnSession(ctx, pc); err != nil {
			pc.Close(context.Background())
			<-c.slots
			return nil, err
		}
		return pc, nil
	}
}

// releasePush returns a healthy connection to the idle set, or closes it.
func (c *Catalog) releasePush(pc *pgconn.PgConn, healthy bool) {
	defer func() { <-c.slots }()
	if healthy && !pc.IsClosed() {
		select {
		case c.push <- idleConn{pc: pc, at: time.Now()}:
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
// schema and SELECT on every synced column (a column-level grant that
// leaves out only excluded columns is enough), and row-level security must
// not hide every row from it.
func (c *Catalog) CanRead(table string, columns []string) error {
	var usage bool
	if err := c.db.QueryRow(`SELECT has_schema_privilege($1, $2, 'USAGE')`, c.role, c.schema).Scan(&usage); err != nil {
		return redact(err)
	}
	if !usage {
		return fmt.Errorf("the database role cannot use schema %q; run GRANT USAGE ON SCHEMA %s TO %s", c.schema, pq.QuoteIdentifier(c.schema), pq.QuoteIdentifier(c.role))
	}
	var missing []string
	for _, col := range columns {
		var sel bool
		if err := c.db.QueryRow(`SELECT has_column_privilege($1, $2, $3, 'SELECT')`, c.role, c.qualified(table), col).Scan(&sel); err != nil {
			return redact(err)
		}
		if !sel {
			missing = append(missing, pq.QuoteIdentifier(col))
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("the database role cannot read synced column(s) %s; run GRANT SELECT (%s) ON %s TO %s, or exclude them",
			strings.Join(missing, ", "), strings.Join(missing, ", "), c.qualified(table), pq.QuoteIdentifier(c.role))
	}
	return c.rlsHidesAll(table)
}

// rlsHidesAll reports row-level security that applies to the role with no
// policy letting it read: every pull of the table would be empty, the feed
// would stamp nothing, and every edit would answer gone.
func (c *Catalog) rlsHidesAll(table string) error {
	var applies bool
	err := c.db.QueryRow(`
	    SELECT cl.relrowsecurity
	           AND NOT (r.rolsuper OR r.rolbypassrls)
	           AND (cl.relforcerowsecurity OR NOT pg_has_role(r.oid, cl.relowner, 'USAGE'))
	    FROM pg_class cl JOIN pg_namespace n ON n.oid = cl.relnamespace, pg_roles r
	    WHERE n.nspname = $1 AND cl.relname = $2 AND r.rolname = $3`, c.schema, table, c.role).Scan(&applies)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return redact(err)
	}
	if !applies {
		return nil
	}
	var policies int
	if err := c.db.QueryRow(`
	    SELECT count(*) FROM pg_policies p
	    WHERE p.schemaname = $1 AND p.tablename = $2 AND p.cmd IN ('ALL', 'SELECT')
	      AND (p.roles @> ARRAY['public']::name[]
	           OR EXISTS (SELECT 1 FROM unnest(p.roles) g JOIN pg_roles pr ON pr.rolname = g
	                      WHERE pg_has_role($3, pr.oid, 'MEMBER')))`, c.schema, table, c.role).Scan(&policies); err != nil {
		return redact(err)
	}
	if policies == 0 {
		return fmt.Errorf("row-level security is on and no policy lets the database role read, so devices would receive nothing and every edit would come back gone; run ALTER ROLE %s BYPASSRLS, or CREATE POLICY ... ON %s FOR SELECT TO %s USING (...)",
			pq.QuoteIdentifier(c.role), c.qualified(table), pq.QuoteIdentifier(c.role))
	}
	return nil
}

// WriteProblems implements config.WriteChecker.
func (c *Catalog) WriteProblems(table string, mustInsert []string) []string {
	var out []string
	if !c.roChecked {
		c.roChecked = true
		var ro, recovery bool
		if err := c.db.QueryRow(`SELECT current_setting('default_transaction_read_only') = 'on', pg_is_in_recovery()`).Scan(&ro, &recovery); err == nil {
			switch {
			case recovery:
				out = append(out, "the database is a read-only standby; point Since at the primary, or run it pull-only")
			case ro:
				out = append(out, fmt.Sprintf("transactions are read-only for the database role (default_transaction_read_only); run ALTER ROLE %s SET default_transaction_read_only = off, or run Since pull-only", pq.QuoteIdentifier(c.role)))
			}
		}
	}
	info := c.tables[table]
	// Columns every create must write: the key, the scope, and NOT NULL
	// columns with no default.
	need := map[string]bool{}
	for _, col := range mustInsert {
		need[col] = true
	}
	rows, err := c.db.Query(`
	    SELECT a.attname FROM pg_attribute a
	    JOIN pg_class cl ON cl.oid = a.attrelid JOIN pg_namespace n ON n.oid = cl.relnamespace
	    WHERE n.nspname = $1 AND cl.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped
	      AND a.attnotnull AND NOT a.atthasdef AND a.attidentity = '' AND a.attgenerated = ''`, c.schema, table)
	if err == nil {
		for rows.Next() {
			var col string
			if rows.Scan(&col) == nil {
				need[col] = true
			}
		}
		rows.Close()
	}
	var noInsert []string
	for col := range need {
		if ci, ok := info.Columns[col]; ok && ci.NoInsert {
			noInsert = append(noInsert, pq.QuoteIdentifier(col))
		}
	}
	sort.Strings(noInsert)
	if len(noInsert) > 0 {
		out = append(out, fmt.Sprintf("every create writes %s, which the database role may not insert, so every device create would be rejected; run GRANT INSERT (%s) ON %s TO %s",
			strings.Join(noInsert, ", "), strings.Join(noInsert, ", "), c.qualified(table), pq.QuoteIdentifier(c.role)))
	}
	// A serial column's sequence needs USAGE, or every insert fails.
	rows, err = c.db.Query(`
	    SELECT s.oid::regclass::text FROM pg_depend d
	    JOIN pg_class s ON s.oid = d.objid AND d.classid = 'pg_class'::regclass
	    JOIN pg_class cl ON cl.oid = d.refobjid JOIN pg_namespace n ON n.oid = cl.relnamespace
	    WHERE n.nspname = $1 AND cl.relname = $2 AND d.deptype = 'a'
	      AND CASE WHEN s.relkind = 'S' THEN NOT has_sequence_privilege($3, s.oid, 'USAGE') ELSE false END`, c.schema, table, c.role)
	if err == nil {
		for rows.Next() {
			var seq string
			if rows.Scan(&seq) == nil {
				out = append(out, fmt.Sprintf("the database role may not use sequence %s, so every create would fail; run GRANT USAGE ON SEQUENCE %s TO %s", seq, seq, pq.QuoteIdentifier(c.role)))
			}
		}
		rows.Close()
	}
	return out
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
// every column and no row filter. Each failure names the statement that
// fixes it.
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

	var pubInsert, pubUpdate, pubDelete, pubTruncate, pubAll bool
	err := c.db.QueryRow(`SELECT pubinsert, pubupdate, pubdelete, pubtruncate, puballtables FROM pg_publication WHERE pubname = $1`, c.Publication).
		Scan(&pubInsert, &pubUpdate, &pubDelete, &pubTruncate, &pubAll)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return fmt.Errorf("publication %q does not exist; %s", c.Publication, c.setupHint())
	case err != nil:
		return redact(err)
	case pubAll:
		// FOR ALL TABLES would publish since.since_changes, so the feed
		// would read its own writes and write them again without end.
		return errors.New(c.allTablesError())
	case !pubInsert || !pubUpdate || !pubDelete:
		// A missing truncate is only a warning (see publicationWarnings):
		// the publication may be someone's on purpose, and `since setup`
		// never changes the options of one that exists.
		return fmt.Errorf("publication %q must publish insert, update, delete and truncate; run ALTER PUBLICATION %s SET (publish = 'insert, update, delete, truncate')", c.Publication, pq.QuoteIdentifier(c.Publication))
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
		return fmt.Errorf("publication %q does not include %s; %s (or run ALTER PUBLICATION %s ADD TABLE %s)", c.Publication, strings.Join(missing, ", "), c.setupHint(), pq.QuoteIdentifier(c.Publication), strings.Join(missing, ", "))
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
	//
	// base is a domain's base type, followed through domains over
	// domains, for pgtext's type rules. out is the type's output function
	// (a domain has its base type's), schema-qualified, which the reader
	// calls on every column so it receives the text pgoutput sends.
	rows, err := c.db.QueryContext(ctx, `
	    SELECT a.attname, format_type(a.atttypid, a.atttypmod), t.typcategory,
	           has_column_privilege(a.attrelid, a.attnum, 'INSERT'),
	           has_column_privilege(a.attrelid, a.attnum, 'UPDATE'),
	           COALESCE((WITH RECURSIVE d(id) AS (
	                         SELECT t.typbasetype WHERE t.typtype = 'd'
	                         UNION ALL
	                         SELECT b.typbasetype FROM d JOIN pg_type b ON b.oid = d.id WHERE b.typtype = 'd')
	                     SELECT format_type(d.id, NULL) FROM d JOIN pg_type b ON b.oid = d.id WHERE b.typtype <> 'd'), ''),
	           quote_ident(pn.nspname) || '.' || quote_ident(p.proname)
	    FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
	    JOIN pg_proc p ON p.oid = t.typoutput JOIN pg_namespace pn ON pn.oid = p.pronamespace
	    WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
	    ORDER BY a.attnum`, oid)
	if err != nil {
		return info, false, err
	}
	out := map[string]string{}
	for rows.Next() {
		var col, typ, cat, base, outFn string
		var ins, upd bool
		if err := rows.Scan(&col, &typ, &cat, &ins, &upd, &base, &outFn); err != nil {
			rows.Close()
			return info, false, err
		}
		info.Columns[col] = config.Column{Kind: kindOf(cat, typ), Type: typ, Base: base, NoInsert: !ins, NoUpdate: !upd}
		out[col] = outFn
	}
	rows.Close()
	c.output[name] = out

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
//
// A database error keeps its SQLSTATE and loses every value its message
// quotes, so a value from a row never reaches a log through it.
func redact(err error) error {
	if err == nil {
		return nil
	}
	var pqe *pq.Error
	if errors.As(err, &pqe) {
		return &dbError{code: string(pqe.Code), msg: logError(string(pqe.Code), pqe.Message, pqe.Where)}
	}
	var pge *pgconn.PgError
	if errors.As(err, &pge) {
		return &dbError{code: pge.Code, msg: logError(pge.Code, pge.Message, pge.Where)}
	}
	msg := err.Error()
	if i := strings.Index(msg, "password="); i >= 0 {
		msg = msg[:i] + "password=<redacted>"
	}
	msg = pgURLPassword.ReplaceAllString(msg, "${1}<redacted>${2}")
	return errors.New(msg)
}

// sinceTableColumns are the columns of since.since_changes the code reads
// and writes, with the type format_type reports and whether NOT NULL is
// required. They are the ones changes.SetupSQL creates.
var sinceTableColumns = []struct {
	name, typ string
	notNull   bool
}{
	{"source_table", "text", true}, {"doc_id", "text", true}, {"scope", "text", true},
	{"version", "text", false}, {"edits", "integer", false}, {"position", "bigint", false},
	{"txn", "bigint", false}, {"changed_at", "timestamp with time zone", false},
	{"parent", "text", false}, {"deleted", "boolean", true}, {"data", "jsonb", false},
}

// sinceTableIndexes are the four indexes, by name, with the key columns,
// uniqueness and partial predicate changes.SetupSQL gives them.
type sinceIndex struct {
	name      string
	columns   []string
	unique    bool
	predicate string
}

// describe renders the index's shape for a message.
func (i sinceIndex) describe() string {
	d := "columns " + strings.Join(i.columns, ", ")
	if i.unique {
		d += ", unique"
	}
	if i.predicate != "" {
		d += ", where " + i.predicate
	}
	return d
}

var sinceTableIndexes = []sinceIndex{
	{changes.IndexLive, []string{"source_table", "doc_id"}, true, "NOT deleted"},
	{changes.IndexScopePosition, []string{"scope", "position"}, false, ""},
	{changes.IndexPosition, []string{"position"}, false, ""},
	{changes.IndexParent, []string{"source_table", "parent"}, false, "parent IS NOT NULL"},
}

// predicateKey reduces an index predicate to a form that compares equal
// however Postgres parenthesizes and spaces it.
func predicateKey(p string) string {
	p = strings.ToLower(p)
	for _, r := range []string{"(", ")", " "} {
		p = strings.ReplaceAll(p, r, "")
	}
	return p
}

// SinceTable implements config.ChangeStore. It checks the schema and table
// Since owns in the source database: that they exist, that the table has
// the columns and primary key the code uses, that the four indexes are in
// place by name and shape, and that the role may use them. Every problem is
// reported; a missing object names `since setup`, which creates it, and a
// table that exists but differs says what differs.
func (c *Catalog) SinceTable() error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	qt := pq.QuoteIdentifier(changes.Schema) + "." + pq.QuoteIdentifier(changes.Table)
	setup := c.setupHint()

	var hasSchema bool
	if err := c.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`, changes.Schema).Scan(&hasSchema); err != nil {
		return redact(err)
	}
	if !hasSchema {
		return fmt.Errorf("schema %q does not exist, so there is no %s table; %s", changes.Schema, qt, setup)
	}
	var oid uint32
	err := c.db.QueryRowContext(ctx, `
	    SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
	    WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'r'`, changes.Schema, changes.Table).Scan(&oid)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("table %s does not exist; %s", qt, setup)
	}
	if err != nil {
		return redact(err)
	}

	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	// needSetup is set by a missing index or grant, which `since setup`
	// creates. The other findings mean the table differs from what it
	// would create, and applying it again changes nothing there.
	var needSetup bool

	// Columns.
	type col struct {
		typ     string
		notNull bool
	}
	have := map[string]col{}
	rows, err := c.db.QueryContext(ctx, `
	    SELECT attname, format_type(atttypid, atttypmod), attnotnull FROM pg_attribute
	    WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped`, oid)
	if err != nil {
		return redact(err)
	}
	for rows.Next() {
		var name string
		var cl col
		if err := rows.Scan(&name, &cl.typ, &cl.notNull); err != nil {
			rows.Close()
			return redact(err)
		}
		have[name] = cl
	}
	rows.Close()
	for _, want := range sinceTableColumns {
		got, ok := have[want.name]
		switch {
		case !ok:
			add("column %q is missing", want.name)
		case got.typ != want.typ:
			add("column %q is %s, not %s", want.name, got.typ, want.typ)
		case want.notNull && !got.notNull:
			add("column %q must be NOT NULL", want.name)
		}
	}

	// Primary key.
	var pk []string
	if err := c.db.QueryRowContext(ctx, `
	    SELECT ARRAY(SELECT a.attname FROM unnest(con.conkey) WITH ORDINALITY k(attnum, ord)
	                 JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum ORDER BY k.ord)
	    FROM pg_constraint con WHERE con.conrelid = $1 AND con.contype = 'p'`, oid).Scan(pq.Array(&pk)); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return redact(err)
	}
	if strings.Join(pk, ",") != "source_table,doc_id,scope" {
		add("the primary key must be (source_table, doc_id, scope), found (%s)", strings.Join(pk, ", "))
	}

	// Indexes, by name.
	type index struct {
		valid, unique bool
		columns       []string
		predicate     string
	}
	idx := map[string]index{}
	rows, err = c.db.QueryContext(ctx, `
	    SELECT ic.relname, i.indisvalid, i.indisunique,
	           ARRAY(SELECT a.attname FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ord)
	                 LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
	                 WHERE k.ord <= i.indnkeyatts ORDER BY k.ord),
	           COALESCE(pg_get_expr(i.indpred, i.indrelid), '')
	    FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid WHERE i.indrelid = $1`, oid)
	if err != nil {
		return redact(err)
	}
	for rows.Next() {
		var name string
		var ix index
		if err := rows.Scan(&name, &ix.valid, &ix.unique, pq.Array(&ix.columns), &ix.predicate); err != nil {
			rows.Close()
			return redact(err)
		}
		idx[name] = ix
	}
	rows.Close()
	for _, want := range sinceTableIndexes {
		got, ok := idx[want.name]
		switch {
		case !ok:
			add("index %s is missing", pq.QuoteIdentifier(want.name))
			needSetup = true
		case !got.valid:
			add("index %s is invalid (a failed CREATE INDEX CONCURRENTLY); drop it and run `since setup`", pq.QuoteIdentifier(want.name))
		case strings.Join(got.columns, ",") != strings.Join(want.columns, ",") || got.unique != want.unique || predicateKey(got.predicate) != predicateKey(want.predicate):
			add("index %s is not the one `since setup` creates (%s); drop it and run `since setup`", pq.QuoteIdentifier(want.name), want.describe())
		}
	}

	// Grants. The role works with the table through plain statements, so
	// it needs all four. The table is looked up by oid: a name would fail
	// outright for a role without USAGE on the schema.
	var usage bool
	if err := c.db.QueryRowContext(ctx, `SELECT has_schema_privilege($1, $2, 'USAGE')`, c.role, changes.Schema).Scan(&usage); err != nil {
		return redact(err)
	}
	var missing []string
	if !usage {
		missing = append(missing, "USAGE on schema "+pq.QuoteIdentifier(changes.Schema))
	}
	var perms []string
	for _, p := range []string{"SELECT", "INSERT", "UPDATE", "DELETE"} {
		var ok bool
		if err := c.db.QueryRowContext(ctx, `SELECT has_table_privilege($1, $2::oid, $3)`, c.role, int64(oid), p).Scan(&ok); err != nil {
			return redact(err)
		}
		if !ok {
			perms = append(perms, p)
		}
	}
	if len(perms) > 0 {
		missing = append(missing, strings.Join(perms, ", ")+" on "+qt)
	}
	if len(missing) > 0 {
		add("the database role %q lacks %s", c.role, strings.Join(missing, " and "))
		needSetup = true
	}

	// The four bookkeeping rows. Only readable once the grants are right,
	// and only worth reporting when the table has the columns they use.
	if len(missing) == 0 && hasAll(have, "source_table", "doc_id", "scope") {
		seeded := map[string]bool{}
		rows, err := c.db.QueryContext(ctx, "SELECT doc_id FROM "+qt+" WHERE source_table = $1 AND scope = '' AND doc_id = ANY($2)",
			changes.Bookkeeping, pq.Array(changes.SeedDocs))
		if err != nil {
			return redact(err)
		}
		for rows.Next() {
			var doc string
			if err := rows.Scan(&doc); err != nil {
				rows.Close()
				return redact(err)
			}
			seeded[doc] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return redact(err)
		}
		for _, doc := range changes.SeedDocs {
			if !seeded[doc] {
				add("bookkeeping row %q is missing", doc)
				needSetup = true
			}
		}
	}

	if len(problems) == 0 {
		return nil
	}
	msg := fmt.Sprintf("%s: %s", qt, strings.Join(problems, "; "))
	if needSetup {
		msg += "; " + setup
	}
	return errors.New(msg)
}

func hasAll[V any](m map[string]V, keys ...string) bool {
	for _, k := range keys {
		if _, ok := m[k]; !ok {
			return false
		}
	}
	return true
}

// allTablesError explains a FOR ALL TABLES publication and the three steps
// that replace it with one over the configured tables. The replication
// slot is not affected, so no change is lost.
func (c *Catalog) allTablesError() string {
	pub := pq.QuoteIdentifier(c.Publication)
	return fmt.Sprintf("publication %s is FOR ALL TABLES, so it would publish %s, Since's own writes, and the feed would read them back. "+
		"Do this: (1) stop Since; (2) run DROP PUBLICATION %s; (3) run `since setup` (it creates the publication over the configured tables only). The replication slot is not affected",
		pub, pq.QuoteIdentifier(changes.Schema)+"."+pq.QuoteIdentifier(changes.Table), pub)
}

// setupHint tells the operator how to run `since setup`: piped to psql by
// an administrator, or written to a file for a DBA. When the publication
// is FOR ALL TABLES the script would stop at it, so the steps that clear
// it come first.
func (c *Catalog) setupHint() string {
	role, db := c.role, c.dbName
	if db == "" {
		db = "<db>"
	}
	hint := fmt.Sprintf("run `since setup -config <file> -role %s | psql -v ON_ERROR_STOP=1 -U postgres -d %s` as a database administrator, or write it to a file with `since setup -config <file> -role %s > since-setup.sql` and give it to your DBA",
		role, db, role)
	var all bool
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if c.db.QueryRowContext(ctx, `SELECT puballtables FROM pg_publication WHERE pubname = $1`, c.Publication).Scan(&all) == nil && all {
		return fmt.Sprintf("publication %s is FOR ALL TABLES, which `since setup` will not touch: first stop Since and run DROP PUBLICATION %s;, then %s",
			pq.QuoteIdentifier(c.Publication), pq.QuoteIdentifier(c.Publication), hint)
	}
	return hint
}

// crossScopeTimeout bounds each cross-scope count. The count joins two
// whole tables, which on a large database can be slow, and check-config
// must not hang on it.
var crossScopeTimeout = 30 * time.Second

// Warnings implements config.Warner: findings about the publication. None
// blocks startup, and none reads a table, so serve runs them too.
func (c *Catalog) Warnings() []config.Warning {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return append(c.slotCapWarnings(ctx), c.publicationWarnings(ctx)...)
}

// slotCapWarnings warns when max_slot_wal_keep_size is -1 (unlimited), on
// Postgres 13 and later, where the setting exists: a replication slot that
// stops advancing (a retired or long-stopped Since server) then keeps WAL
// until the disk is full.
func (c *Catalog) slotCapWarnings(ctx context.Context) []config.Warning {
	var v string
	if err := c.db.QueryRowContext(ctx, `SELECT current_setting('max_slot_wal_keep_size', true)`).Scan(&v); err != nil || v != "-1" {
		return nil
	}
	return []config.Warning{{
		Section: "feed.slot",
		Message: "max_slot_wal_keep_size is -1 (unlimited): if Since stops for long, or a server is retired and its slot left behind, Postgres keeps WAL for the slot until the disk is full. A cap protects the disk, at the cost that a slot past it is invalidated and Since rebuilds since_changes from your tables (devices keep their cursors)",
		Fix:     "ALTER SYSTEM SET max_slot_wal_keep_size = '50GB'; SELECT pg_reload_conf(); -- size it for the longest outage you accept; see pg_replication_slots for slots left behind",
	}}
}

// ScanWarnings implements config.Scanner: rows that reference rows in
// another scope. Counting them joins whole tables (up to crossScopeTimeout
// each), so only check-config asks for it, never serve. It also reports a
// pending since_changes rebuild, which serve reports itself, as a
// rebuild-needed event when the feed starts.
func (c *Catalog) ScanWarnings() []config.Warning {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out := append(c.firstSetupWarnings(ctx), c.rebuildWarnings(ctx)...)
	out = append(out, c.hashWarnings(ctx)...)
	out = append(out, c.removedWarnings(ctx)...)
	return append(out, c.crossScopeWarnings(ctx)...)
}

// rebuildWarnings reports the rebuild mark of since_changes, with its
// reason and tables, when it is set. A table that cannot be read says
// nothing here: SinceTable reports what is wrong with it.
func (c *Catalog) rebuildWarnings(ctx context.Context) []config.Warning {
	var reason, from sql.NullString
	var tables []byte
	err := c.db.QueryRowContext(ctx, `SELECT data->>'reason', data->>'from', (data->'tables')::text FROM `+qualifiedTable+` WHERE `+bk("$1"), changes.DocRebuild).Scan(&reason, &from, &tables)
	if err != nil {
		return nil
	}
	msg := "a rebuild is pending: " + reason.String
	if from.String != "" {
		msg += " (from " + from.String + ")"
	}
	var names []string
	if json.Unmarshal(tables, &names) == nil && len(names) > 0 {
		msg += "; tables " + strings.Join(names, ", ")
	}
	return []config.Warning{{Section: "changes", Message: msg + ". It runs at the next start of serve and devices keep their cursors; nothing needs doing, or run `since rebuild` to do it now"}}
}

// estimatedRows is the planner's estimate (reltuples, as ANALYZE and
// autovacuum keep it) of the rows of the named tables, so it is cheap on
// any table size.
func (c *Catalog) estimatedRows(ctx context.Context, names []string) int64 {
	var rows int64
	for _, name := range names {
		var n sql.NullFloat64
		if c.db.QueryRowContext(ctx, `SELECT reltuples FROM pg_class WHERE oid = to_regclass($1)`, c.qualified(name)).Scan(&n) == nil && n.Valid && n.Float64 > 0 {
			rows += int64(n.Float64)
		}
	}
	return rows
}

// hashWarnings reports a synced-column or scope configuration that differs
// from the one since_changes was last written under: the next serve start
// rebuilds the tables it touched. The row count is the planner's estimate
// for those tables alone; the message carries no configuration values,
// only table names and the count. Nothing is said when no hash is stored
// yet (the feed never ran) or the stored hashes match.
func (c *Catalog) hashWarnings(ctx context.Context) []config.Warning {
	if c.cfg == nil {
		return nil
	}
	var data []byte
	err := c.db.QueryRowContext(ctx, `SELECT data FROM `+qualifiedTable+` WHERE `+bk("$1"), changes.DocConfigHash).Scan(&data)
	if err != nil {
		return nil
	}
	stored, err := changes.DecodeConfigHash(data)
	if err != nil {
		return nil
	}
	changed, _ := config.ChangedTables(stored, c.cfg.Hash(c.tables))
	if len(changed) == 0 {
		return nil
	}
	rows := c.estimatedRows(ctx, changed)
	return []config.Warning{{Section: "changes", Message: fmt.Sprintf("the synced-column or scope configuration changed for table(s) %s since since_changes was written: the next serve start rebuilds those tables; about %d rows will be compared (the planner's estimate). Devices keep their cursors and see only rows that changed; run `since rebuild` to do it now", strings.Join(changed, ", "), rows)}}
}

// removedWarnings lists the tables that have live entries in since_changes
// but are no longer configured, with their entry counts, and what the next
// rebuild does with them under changes.removedTables.
func (c *Catalog) removedWarnings(ctx context.Context) []config.Warning {
	if c.cfg == nil {
		return nil
	}
	rows, err := c.db.QueryContext(ctx, `SELECT source_table, count(*) FROM `+qualifiedTable+
		` WHERE NOT deleted AND source_table <> ALL($1::text[]) GROUP BY source_table ORDER BY source_table`,
		pq.Array(append(c.configuredNames(), changes.Bookkeeping)))
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []config.Warning
	for rows.Next() {
		var table string
		var n int64
		if rows.Scan(&table, &n) != nil {
			return out
		}
		msg := fmt.Sprintf("table %s is no longer configured; its %d entries stay in since_changes (changes.removedTables is %q; set it to %q to mark them deleted at the next rebuild)",
			table, n, config.RemovedTablesKeep, config.RemovedTablesDelete)
		if c.cfg.Changes.RemovedTables == config.RemovedTablesDelete {
			msg = fmt.Sprintf("table %s is no longer configured; its %d entries will be marked deleted at the next rebuild (changes.removedTables is %q; set it to %q to keep them)",
				table, n, config.RemovedTablesDelete, config.RemovedTablesKeep)
		}
		out = append(out, config.Warning{Section: "changes", Message: msg})
	}
	return out
}

// firstSetupWarnings says what the first serve start does when
// since_changes has no entries and no feed position: it fills the table
// from the synced tables, and devices wait for that.
func (c *Catalog) firstSetupWarnings(ctx context.Context) []config.Warning {
	var used bool
	err := c.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM `+qualifiedTable+` WHERE source_table <> $1)
		OR EXISTS (SELECT 1 FROM `+qualifiedTable+` WHERE `+bk("$2")+`)`, changes.Bookkeeping, changes.DocFeedPosition).Scan(&used)
	if err != nil || used {
		return nil
	}
	rows := c.estimatedRows(ctx, c.configuredNames())
	return []config.Warning{{Section: "changes", Message: fmt.Sprintf("the first serve start fills since_changes from the synced tables (about %d rows, a statistics estimate); devices receive no changes until that fill finishes", rows)}}
}

// configuredNames lists the introspected tables, sorted.
func (c *Catalog) configuredNames() []string {
	names := make([]string, 0, len(c.tables))
	for n := range c.tables {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// publicationWarnings checks what the publication holds beyond the
// configured tables. A missing publication, a missing table and the rest
// are errors reported by ChangeFeed; these only warn.
func (c *Catalog) publicationWarnings(ctx context.Context) []config.Warning {
	var allTables bool
	err := c.db.QueryRowContext(ctx, `SELECT puballtables FROM pg_publication WHERE pubname = $1`, c.Publication).Scan(&allTables)
	if err != nil {
		return nil
	}
	section := "feed.publication"
	pub := pq.QuoteIdentifier(c.Publication)
	own := pq.QuoteIdentifier(changes.Schema) + "." + pq.QuoteIdentifier(changes.Table)

	if allTables {
		// ChangeFeed refuses this publication with the steps to replace it.
		return nil
	}

	var out []config.Warning
	var truncates bool
	if c.db.QueryRowContext(ctx, `SELECT pubtruncate FROM pg_publication WHERE pubname = $1`, c.Publication).Scan(&truncates) == nil && !truncates {
		// Without truncate a TRUNCATE never reaches the feed and devices
		// keep rows the table no longer has. `since setup` leaves the
		// options of an existing publication alone, so this stays until
		// the administrator changes it.
		out = append(out, config.Warning{
			Section: section,
			Message: fmt.Sprintf("publication %s does not publish truncate, so a TRUNCATE of a synced table is never seen and devices keep its rows", c.Publication),
			Fix:     fmt.Sprintf("ALTER PUBLICATION %s SET (publish = 'insert, update, delete, truncate');", pub),
		})
	}

	rows, err := c.db.QueryContext(ctx, `SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = $1 ORDER BY schemaname, tablename`, c.Publication)
	if err != nil {
		return out
	}
	defer rows.Close()
	var extra []string
	var hasOwn bool
	for rows.Next() {
		var schema, table string
		if rows.Scan(&schema, &table) != nil {
			return out
		}
		switch {
		case schema == changes.Schema && table == changes.Table:
			hasOwn = true
		case schema == c.schema && c.hasTable(table):
		default:
			extra = append(extra, pq.QuoteIdentifier(schema)+"."+pq.QuoteIdentifier(table))
		}
	}
	if hasOwn {
		out = append(out, config.Warning{
			Section: section,
			Message: fmt.Sprintf("publication %s includes %s; the feed must never read Since's own writes", c.Publication, own),
			Fix:     fmt.Sprintf("ALTER PUBLICATION %s DROP TABLE %s;", pub, own),
		})
	}
	if len(extra) > 0 {
		out = append(out, config.Warning{
			Section: section,
			Message: fmt.Sprintf("publication %s also publishes %s, which no configured table uses; their changes are sent to Since and dropped", c.Publication, strings.Join(extra, ", ")),
			Fix:     fmt.Sprintf("ALTER PUBLICATION %s DROP TABLE %s;", pub, strings.Join(extra, ", ")),
		})
	}
	return out
}

func (c *Catalog) hasTable(name string) bool {
	_, ok := c.tables[name]
	return ok
}

// scopeSource says where a table's scope values come from: its own columns,
// or its parent's through the scopeFk column.
type scopeSource struct {
	// names are the scope names the table is scoped by.
	names []string
	// parent is the table holding the columns when the scope is reached
	// through a foreign key; empty when the table holds them itself.
	parent string
	fkCol  string
}

// scopeSourceOf resolves a table's scope one hop. ok is false for a table
// in no resolvable scope (scopes false, a missing parent, or a parent that
// is itself scoped through a key).
func (c *Catalog) scopeSourceOf(name string) (scopeSource, bool) {
	t, ok := c.cfg.Tables[name]
	if !ok || t.Unscoped {
		return scopeSource{}, false
	}
	if col, target, isFk := t.Fk(); isFk {
		pt, ok := c.cfg.Tables[target]
		if !ok || pt.Unscoped || len(pt.ScopeColumns()) == 0 || !c.hasTable(target) || len(c.tables[target].PrimaryKey) != 1 {
			return scopeSource{}, false
		}
		return scopeSource{names: pt.ScopeColumns(), parent: target, fkCol: col}, true
	}
	if len(t.ScopeColumns()) == 0 {
		return scopeSource{}, false
	}
	return scopeSource{names: t.ScopeColumns()}, true
}

// crossScopeWarnings counts, for every declared foreign key between two
// configured tables, the rows that point at a row in another scope. A
// device sees only its own scope, so such a row arrives with a reference
// to a row the device never receives.
func (c *Catalog) crossScopeWarnings(ctx context.Context) []config.Warning {
	if c.cfg == nil {
		return nil
	}
	var out []config.Warning
	for _, x := range c.configuredNames() {
		xs, ok := c.scopeSourceOf(x)
		if !ok {
			continue
		}
		ownFk := xs.fkCol
		if col, _, isFk := c.cfg.Tables[x].Fk(); isFk {
			ownFk = col
		}
		for _, fk := range c.tables[x].ForeignKeys {
			y := fk.TargetTable
			// A scopeFk column is the table's scope, so it agrees by
			// construction.
			if len(fk.Columns) == 1 && fk.Columns[0] == ownFk && ownFk != "" {
				continue
			}
			if !c.hasTable(y) || len(fk.Columns) != len(fk.TargetColumns) {
				continue
			}
			ys, ok := c.scopeSourceOf(y)
			if !ok {
				continue
			}
			shared := sharedNames(xs.names, ys.names)
			if len(shared) == 0 {
				continue
			}
			n, err := c.countCrossScope(ctx, x, xs, y, ys, fk, shared)
			label := strings.Join(fk.Columns, ", ")
			switch {
			case err != nil:
				out = append(out, config.Warning{
					Table:   x,
					Message: fmt.Sprintf("could not count rows that reference %s rows in another scope through %s: %v", y, label, err),
				})
			case n > 0:
				out = append(out, config.Warning{
					Table:   x,
					Message: fmt.Sprintf("%d row(s) reference %s rows in another scope through %s; devices in %s's scope will not receive them", n, y, label, x),
				})
			}
		}
	}
	return out
}

func sharedNames(a, b []string) []string {
	var out []string
	for _, n := range a {
		if slices.Contains(b, n) {
			out = append(out, n)
		}
	}
	return out
}

// countCrossScope counts the rows of x whose foreign key points at a y row
// that differs from them in any scope name the two share. A row counts
// once however many names differ. The statement runs under a timeout of its
// own so a large table cannot hold check-config.
func (c *Catalog) countCrossScope(ctx context.Context, x string, xs scopeSource, y string, ys scopeSource, fk config.ForeignKey, shared []string) (int64, error) {
	from := c.qualified(x) + " x"
	xq := "x."
	if xs.parent != "" {
		from += fmt.Sprintf(" LEFT JOIN %s xp ON xp.%s = x.%s", c.qualified(xs.parent), pq.QuoteIdentifier(c.tables[xs.parent].PrimaryKey[0]), pq.QuoteIdentifier(xs.fkCol))
		xq = "xp."
	}
	on := make([]string, len(fk.Columns))
	for i := range fk.Columns {
		on[i] = fmt.Sprintf("y.%s = x.%s", pq.QuoteIdentifier(fk.TargetColumns[i]), pq.QuoteIdentifier(fk.Columns[i]))
	}
	from += fmt.Sprintf(" JOIN %s y ON %s", c.qualified(y), strings.Join(on, " AND "))
	yq := "y."
	if ys.parent != "" {
		from += fmt.Sprintf(" LEFT JOIN %s yp ON yp.%s = y.%s", c.qualified(ys.parent), pq.QuoteIdentifier(c.tables[ys.parent].PrimaryKey[0]), pq.QuoteIdentifier(ys.fkCol))
		yq = "yp."
	}
	diff := make([]string, len(shared))
	for i, n := range shared {
		diff[i] = scopeExpr(xq, n) + " IS DISTINCT FROM " + scopeExpr(yq, n)
	}
	query := "SELECT count(*) FROM " + from + " WHERE " + strings.Join(diff, " OR ")

	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return 0, redact(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", crossScopeTimeout.Milliseconds())); err != nil {
		return 0, redact(err)
	}
	var n int64
	if err := tx.QueryRowContext(ctx, query).Scan(&n); err != nil {
		var pqe *pq.Error
		if errors.As(err, &pqe) && pqe.Code == "57014" {
			return 0, fmt.Errorf("the count did not finish within %d seconds", int(crossScopeTimeout.Seconds()))
		}
		return 0, redact(err)
	}
	return n, nil
}
