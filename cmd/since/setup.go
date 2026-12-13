package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

// setup prints what prepares the database for Since: SQL for Postgres,
// T-SQL for SQL Server, a mongosh script for MongoDB, picked by the
// database type of the environment (Postgres when it names none). It never connects: a database
// administrator reads the output and applies it. It needs no secrets: only
// the schema, the tables and the publication are read from the config
// file, so ${VAR} references that are not set (the issuer, the JWKS, the
// SMTP password) and file:// references that cannot be read are left
// alone.
func setup(args []string) {
	if code := runSetup(args, os.Stdout, os.Stderr, os.LookupEnv); code != 0 {
		os.Exit(code)
	}
}

// runSetup is setup with its inputs and outputs passed in. It returns the
// exit code.
func runSetup(args []string, stdout, stderr io.Writer, lookup func(string) (string, bool)) int {
	fs := flag.NewFlagSet("setup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, `Usage: since setup [-config FILE] [-role ROLE]

Prints the SQL that prepares the database for Since. It never connects;
a database administrator reads it and applies it:

  since setup -config since.json -role since_rw | psql -v ON_ERROR_STOP=1 -U postgres -d mydb
  since setup -config since.json -role since_rw > since-setup.sql   (give the file to your DBA)

For SQL Server (SYNC_DB_TYPE=sqlserver, or a sqlserver:// DATABASE_URL) it
prints T-SQL; -role names the database user the since_sync role is granted
to. The first lines need a database owner (ALTER DATABASE), the rest only
ALTER on each table:

  since setup -config since.json -role since_app > since-setup.sql && sqlcmd -b -S "$SERVER" -d app -i since-setup.sql

For MongoDB (SYNC_DB_TYPE=mongodb, or a mongodb:// DATABASE_URL) it prints
a mongosh script for the database the environment names instead; -role
names the user the since_sync role is granted to:

  since setup -config since.json -role since_app > since-setup.js && mongosh "$ADMIN_URI" --file since-setup.js

It needs no secrets. Only the schema, the tables and the feed publication
are read from the config file, so ${VAR} and file:// references that cannot
be resolved here are left alone. A file that does not parse, or whose
tables, feed or changes sections are wrong, still fails.

The script only adds: it never drops or removes anything and never changes
a publication that exists, except to add the configured tables to it.

`)
		fs.PrintDefaults()
	}
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	role := fs.String("role", "", "database role Since connects as (default: SYNC_DB_USER, or the user in DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	cfg, err := config.LoadForSetup(*configPath)
	if err != nil {
		fmt.Fprintf(stderr, "since: %v\n", err)
		return 1
	}
	if setupType(lookup) == config.SQLServer {
		roleName, schema := sqlServerSetupTargets(cfg, *role, lookup)
		io.WriteString(stdout, changes.SQLServerSetupScript(changes.SQLServerSetup{
			Schema: schema, Role: roleName, Tables: cfg.TableNames(), Writable: pushTables(cfg)}))
		return 0
	}
	if setupType(lookup) == config.MongoDB {
		roleName, dbName, err := mongoSetupTargets(*role, lookup)
		if err != nil {
			fmt.Fprintf(stderr, "since: %v\n", err)
			return 1
		}
		io.WriteString(stdout, changes.MongoSetupScript(dbName, roleName, pushTables(cfg)))
		return 0
	}
	roleName, schema, err := setupTargets(cfg, *role, lookup)
	if err != nil {
		fmt.Fprintf(stderr, "since: %v\n", err)
		return 1
	}
	io.WriteString(stdout, changes.SetupSQL(schema, roleName, cfg.TableNames(), cfg.Feed.Publication))
	return 0
}

// setupTargets resolves the role and the schema of the synced tables
// without needing a complete database environment: only the role and the
// schema are read from it, since nothing connects. The role is the flag,
// then SYNC_DB_USER (or the user in DATABASE_URL); the schema is the
// config's, then SYNC_DB_SCHEMA (or DATABASE_URL), then public.
func setupTargets(cfg *config.Config, roleFlag string, lookup func(string) (string, bool)) (role, schema string, err error) {
	get := func(key string) string {
		v, _ := lookup(key)
		return strings.TrimSpace(v)
	}
	// A complete environment is read the way serve reads it, so
	// DATABASE_URL and the SYNC_DB_* overrides agree with it. An
	// incomplete one still supplies a role and a schema.
	db, dbErr := config.DatabaseFromEnv(lookup)
	if dbErr == nil && db.Type != config.Postgres {
		return "", "", fmt.Errorf("since setup prints SQL for Postgres, T-SQL for SQL Server and a mongosh script for MongoDB; %s is %q", config.EnvDBType, db.Type)
	}

	role = strings.TrimSpace(roleFlag)
	if role == "" {
		if db != nil {
			role = db.User
		} else {
			role = get(config.EnvDBUser)
		}
	}
	if role == "" {
		return "", "", fmt.Errorf("the database role is not known: pass -role NAME or set %s", config.EnvDBUser)
	}

	schema = cfg.Schema
	if schema == "" {
		if db != nil {
			schema = db.Schema
		} else {
			schema = get(config.EnvDBSchema)
		}
	}
	if schema == "" {
		schema = "public"
	}
	return role, schema, nil
}

// setupType is the database type the environment names, read without
// needing a complete connection: SYNC_DB_TYPE, else the scheme of
// DATABASE_URL, else Postgres.
func setupType(lookup func(string) (string, bool)) config.DBType {
	if v, _ := lookup(config.EnvDBType); strings.TrimSpace(v) != "" {
		return config.DBType(strings.ToLower(strings.TrimSpace(v)))
	}
	if v, _ := lookup(config.EnvDBURL); strings.TrimSpace(v) != "" {
		scheme, _, _ := strings.Cut(strings.TrimSpace(v), "://")
		switch strings.ToLower(scheme) {
		case "mongodb", "mongodb+srv":
			return config.MongoDB
		case "sqlserver", "mssql":
			return config.SQLServer
		}
	}
	return config.Postgres
}

// sqlServerSetupTargets resolves the database user the since_sync role is
// granted to and the schema of the synced tables for SQL Server, without a
// complete connection. The role is the flag, then SYNC_DB_USER (or the user
// in DATABASE_URL), and may be empty: the script then prints no role. The
// schema is the config's, then SYNC_DB_SCHEMA (or DATABASE_URL), then dbo.
func sqlServerSetupTargets(cfg *config.Config, roleFlag string, lookup func(string) (string, bool)) (role, schema string) {
	get := func(key string) string {
		v, _ := lookup(key)
		return strings.TrimSpace(v)
	}
	db, dbErr := config.DatabaseFromEnv(lookup)
	if dbErr != nil {
		db = nil
	}
	role = strings.TrimSpace(roleFlag)
	if role == "" {
		if db != nil {
			role = db.User
		} else {
			role = get(config.EnvDBUser)
		}
	}
	if role == "" {
		if u, err := url.Parse(get(config.EnvDBURL)); err == nil && u.User != nil {
			role = u.User.Username()
		}
	}
	schema = cfg.Schema
	if schema == "" {
		if db != nil {
			schema = db.Schema
		} else {
			schema = get(config.EnvDBSchema)
		}
	}
	if schema == "" {
		schema = "dbo"
	}
	return role, schema
}

// mongoSetupTargets resolves the user the role is granted to and the
// application database for MongoDB, without a complete connection: the
// role is the flag, then SYNC_DB_USER (or the user in DATABASE_URL), and
// may be empty (the script then prints no role); the database is
// SYNC_DB_NAME, or the path of DATABASE_URL, and must be known.
func mongoSetupTargets(roleFlag string, lookup func(string) (string, bool)) (role, name string, err error) {
	get := func(key string) string {
		v, _ := lookup(key)
		return strings.TrimSpace(v)
	}
	db, dbErr := config.DatabaseFromEnv(lookup)
	if dbErr != nil {
		db = nil
	}
	role = strings.TrimSpace(roleFlag)
	name = get(config.EnvDBName)
	if db != nil {
		if role == "" {
			role = db.User
		}
		if name == "" {
			name = db.Name
		}
	}
	if role == "" {
		role = get(config.EnvDBUser)
	}
	if name == "" {
		if u, err := url.Parse(get(config.EnvDBURL)); err == nil {
			name = strings.TrimPrefix(u.Path, "/")
			if role == "" && u.User != nil {
				role = u.User.Username()
			}
		}
	}
	if name == "" {
		return "", "", fmt.Errorf("the MongoDB database is not known: set %s or give it in the path of %s", config.EnvDBName, config.EnvDBURL)
	}
	return role, name, nil
}

// pushTables are the tables or collections pushes write: the writable
// ones, when the configuration accepts pushes.
func pushTables(cfg *config.Config) []string {
	if !cfg.PushEnabled() {
		return nil
	}
	var out []string
	for _, name := range cfg.TableNames() {
		if cfg.Tables[name].IsWritable() {
			out = append(out, name)
		}
	}
	return out
}
