package config

import (
	"bytes"
	_ "embed"
	"sort"
	"time"
)

// Mode selects which direction changes flow.
type Mode string

const (
	// ModePull delivers changes to clients and rejects every push.
	ModePull Mode = "pull"
	// ModePullPush additionally accepts client writes on writable tables.
	ModePullPush Mode = "pull-push"
)

// Conflict is a table's resolution policy when a push fails compare-and-set.
type Conflict string

const (
	// ConflictReject refuses the write and returns the current row, the
	// attempted change, and which fields differ. This is the default.
	ConflictReject Conflict = "reject"
	// ConflictLastWriteWins applies the write anyway.
	ConflictLastWriteWins Conflict = "last-write-wins"
)

// Defaults applied by Load when a field is omitted.
const (
	DefaultMode           = ModePull
	DefaultScopeClaim     = "scope"
	DefaultConflict       = ConflictReject
	DefaultRetentionHours = 72
)

// Config is the content of the JSON config file after defaults are applied.
type Config struct {
	// Mode is "pull" or "pull-push".
	Mode Mode `json:"mode"`
	// Auth describes the token issuer clients authenticate with.
	Auth Auth `json:"auth"`
	// Tables lists every synced table by name.
	Tables map[string]Table `json:"tables"`
	// Journal bounds the server's change journal.
	Journal Journal `json:"journal"`
}

// Auth describes how client JWTs are verified and where scopes are read from.
type Auth struct {
	// Issuer is the expected "iss" claim, an http(s) URL.
	Issuer string `json:"issuer"`
	// JWKS is the URL of the issuer's JSON Web Key Set, or the key set
	// itself as a JSON document (typically via a file:// reference).
	JWKS string `json:"jwks"`
	// ScopeClaim names the claim carrying the flat scope array. Default "scope".
	ScopeClaim string `json:"scopeClaim"`
}

// Table configures one synced table. Exactly one of Scopes and ScopeVia is set.
type Table struct {
	// Scopes names the columns that count as scope for this table. Every
	// value is true; the map is a set.
	Scopes map[string]bool `json:"scopes,omitempty"`
	// ScopeVia reaches scope through one foreign key: the single entry maps
	// the foreign-key column on this table to the scoped table it points at.
	ScopeVia map[string]string `json:"scopeVia,omitempty"`
	// Exclude lists columns that are never delivered. Scope columns and the
	// ScopeVia foreign key cannot be excluded.
	Exclude []string `json:"exclude,omitempty"`
	// Conflict is the resolution policy for pushes. Default "reject".
	Conflict Conflict `json:"conflict"`
	// Writable is false for tables that never accept client writes. Omitted
	// means true; use IsWritable.
	Writable *bool `json:"writable,omitempty"`
}

// Journal bounds the server's change journal.
type Journal struct {
	// RetentionHours is how long journal entries are kept. Default 72.
	RetentionHours int `json:"retentionHours"`
}

//go:embed schema.json
var schemaJSON []byte

// Schema returns the JSON Schema (draft 2020-12) describing the config file.
func Schema() []byte { return bytes.Clone(schemaJSON) }

// PushEnabled reports whether the server accepts pushes at all.
func (c *Config) PushEnabled() bool { return c.Mode == ModePullPush }

// TableNames returns the configured table names in sorted order.
func (c *Config) TableNames() []string {
	names := make([]string, 0, len(c.Tables))
	for n := range c.Tables {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// IsWritable reports whether the table accepts client writes when the
// server runs in pull-push mode.
func (t Table) IsWritable() bool { return t.Writable == nil || *t.Writable }

// ScopeColumns returns the declared scope columns in sorted order. It is
// empty for tables that reach scope through ScopeVia.
func (t Table) ScopeColumns() []string {
	cols := make([]string, 0, len(t.Scopes))
	for c := range t.Scopes {
		cols = append(cols, c)
	}
	sort.Strings(cols)
	return cols
}

// Via returns the foreign-key column and the scoped table it points at, and
// false when the table declares its own scope columns instead.
func (t Table) Via() (column, table string, ok bool) {
	for column, table = range t.ScopeVia {
		return column, table, true
	}
	return "", "", false
}

// Excluded reports whether the column is excluded from delivery.
func (t Table) Excluded(column string) bool {
	for _, e := range t.Exclude {
		if e == column {
			return true
		}
	}
	return false
}

// Retention returns the retention window as a duration.
func (j Journal) Retention() time.Duration {
	return time.Duration(j.RetentionHours) * time.Hour
}

func (c *Config) applyDefaults() {
	if c.Mode == "" {
		c.Mode = DefaultMode
	}
	if c.Auth.ScopeClaim == "" {
		c.Auth.ScopeClaim = DefaultScopeClaim
	}
	if c.Journal.RetentionHours == 0 {
		c.Journal.RetentionHours = DefaultRetentionHours
	}
	for name, t := range c.Tables {
		if t.Conflict == "" {
			t.Conflict = DefaultConflict
		}
		c.Tables[name] = t
	}
}
