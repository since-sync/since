// Package config loads and validates the Since configuration.
//
// Configuration comes from two places: the database connection from the
// environment (SYNC_DB_* or DATABASE_URL, see [DatabaseFromEnv]), and
// everything else from a single JSON file (see [Load]). The file holds
// references to secrets (${ENV_VAR}, file:///path), never secret values.
// Comments (//) are accepted and stripped before parsing.
//
// Loading is a pure function of the file, the environment, and the
// filesystem, so a reload is simply another call to [Load]. Validation here
// is static: it checks the file against itself. Checks that need the
// database catalog (columns exist, keys are known, scope columns are
// indexed, the change feed is enabled) belong to the connector and run at
// startup.
package config
