package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

// setup prints the SQL that prepares the database for Since. It never
// connects: a database administrator reads the output and applies it.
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
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	role := fs.String("role", "", "database role Since connects as (default: SYNC_DB_USER, or the user in DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(stderr, "since: %v\n", err)
		return 1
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
		return "", "", fmt.Errorf("since setup prints SQL for Postgres; %s is %q", config.EnvDBType, db.Type)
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
