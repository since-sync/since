// Package config loads and validates the Since configuration.
//
// Configuration comes from two places: the database connection from the
// environment (SYNC_DB_* or DATABASE_URL), and everything else from a single
// JSON file. The file holds references to secrets (${ENV_VAR}, file:///path),
// never secret values. Comments (//) are accepted and stripped before parsing.
package config
