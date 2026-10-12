package config

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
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

// Rule resolves one field that both the client and the server changed.
type Rule string

const (
	// RuleServerWins keeps the current value and reports the client's. Default.
	RuleServerWins Rule = "server-wins"
	// RuleClientWins writes the client's value.
	RuleClientWins Rule = "client-wins"
	// RuleAppend writes current + separator + client. Strings only.
	RuleAppend Rule = "append"
	// RuleMax keeps the greater value. Numbers and timestamps.
	RuleMax Rule = "max"
	// RuleMin keeps the lesser value. Numbers and timestamps.
	RuleMin Rule = "min"
	// RuleSum writes current + (client − base). Numbers only.
	RuleSum Rule = "sum"
	// RuleReject writes nothing from the mutation and returns a conflict.
	RuleReject Rule = "reject"
)

// Rules lists every valid Rule.
var Rules = []Rule{RuleServerWins, RuleClientWins, RuleAppend, RuleMax, RuleMin, RuleSum, RuleReject}

// DeleteRule resolves a delete against a row that changed since the client saw it.
type DeleteRule string

const (
	// DeleteWins deletes anyway. Default.
	DeleteWins DeleteRule = "delete-wins"
	// UpdateWins keeps the row and returns a conflict.
	UpdateWins DeleteRule = "update-wins"
)

// Defaults applied by Load when a field is omitted.
const (
	DefaultMode           = ModePull
	DefaultScopeClaim     = "scope"
	DefaultRule           = RuleServerWins
	DefaultDeleteRule     = DeleteWins
	DefaultAppendSep      = "\n"
	DefaultRetentionHours = 72
	DefaultJournalPath    = "since.db"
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
	// Feed names the change-feed objects on the source database.
	Feed Feed `json:"feed"`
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
	// ScopeCipher, when set, means the scope claim is ciphertext: the
	// issuer encrypted the JSON array with the shared key and Since
	// decrypts it. Omitted means the claim is the plain array, which is
	// standard practice and secure: a JWT is signed, not secret, and the
	// signature is what stops the scope being changed.
	ScopeCipher *ScopeCipher `json:"scopeCipher,omitempty"`
}

// ScopeCipher configures decryption of the scope claim.
type ScopeCipher struct {
	// Alg is the only supported value, "aes-256-gcm".
	Alg string `json:"alg"`
	// Key is the 32-byte key, base64 (standard or URL encoding), usually via
	// a ${ENV} or file:// reference.
	Key string `json:"key"`
}

// Table configures one synced table. Exactly one of Scopes and ScopeFk is set.
type Table struct {
	// Schema is the namespace the table lives in, for databases that have
	// one. Empty means the connection's default (public on Postgres, dbo on
	// SQL Server). MongoDB ignores it.
	Schema string `json:"schema,omitempty"`
	// Scopes names the columns that count as scope for this table. Every
	// value is true; the map is a set.
	Scopes map[string]bool `json:"scopes,omitempty"`
	// ScopeFk reaches scope through one foreign key: the single entry maps
	// the foreign-key column on this table to the configured, scoped table
	// it points at. Stated in full so the file reads on its own.
	ScopeFk map[string]string `json:"scopeFk,omitempty"`
	// Exclude lists columns that are never delivered. Scope columns, the
	// ScopeFk column, and the primary key cannot be excluded.
	Exclude []string `json:"exclude,omitempty"`
	// Conflict is the field-level resolution policy for pushes.
	Conflict Conflict `json:"conflict"`
	// Writable is false for tables that never accept client writes. Omitted
	// means true; use IsWritable.
	Writable *bool `json:"writable,omitempty"`
}

// Conflict is a table's resolution policy, applied per field to fields both
// sides changed. In JSON it is an object, or one of the shorthands "reject"
// and "last-write-wins".
type Conflict struct {
	// Default applies to any colliding field without an entry in Fields.
	Default Rule `json:"default"`
	// Fields overrides the rule per column.
	Fields map[string]FieldRule `json:"fields,omitempty"`
	// OnDelete resolves a delete against a changed row.
	OnDelete DeleteRule `json:"onDelete"`
}

// FieldRule is a Rule with its options. In JSON it is the rule name, or
// {"append": {"sep": " | "}} for an append with a custom separator.
type FieldRule struct {
	Rule Rule
	// Sep is the separator for RuleAppend. Default "\n".
	Sep string
}

// Journal bounds the server's change journal.
type Journal struct {
	// RetentionHours is how long journal entries are kept. Default 72.
	RetentionHours int `json:"retentionHours"`
	// Path is the SQLite file the journal lives in. Default "since.db",
	// relative to the working directory.
	Path string `json:"path,omitempty"`
}

// Feed names the change-feed objects the connector subscribes to. Both are
// Postgres identifiers; MongoDB ignores them.
type Feed struct {
	// Publication is the publication the feed reads. Default "since_pub".
	// It must include every configured table and publish insert, update
	// and delete.
	Publication string `json:"publication,omitempty"`
	// Slot is the logical replication slot Since owns. Default "since".
	// Since creates it on first start and resumes from it afterwards.
	Slot string `json:"slot,omitempty"`
}

// Defaults for the feed section.
const (
	DefaultPublication = "since_pub"
	DefaultSlot        = "since"
)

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

// SchemaOr returns the table's schema, or def when the table does not set
// one. Connectors pass the connection's default.
func (t Table) SchemaOr(def string) string {
	if t.Schema != "" {
		return t.Schema
	}
	return def
}

// ScopeColumns returns the declared scope columns in sorted order. It is
// empty for tables that reach scope through ScopeFk.
func (t Table) ScopeColumns() []string {
	cols := make([]string, 0, len(t.Scopes))
	for c := range t.Scopes {
		cols = append(cols, c)
	}
	sort.Strings(cols)
	return cols
}

// Fk returns the foreign-key column and the scoped table it points at, and
// false when the table declares its own scope columns instead.
func (t Table) Fk() (column, table string, ok bool) {
	for column, table = range t.ScopeFk {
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

// RuleFor returns the rule that resolves a collision on the column.
func (t Table) RuleFor(column string) FieldRule {
	if r, ok := t.Conflict.Fields[column]; ok {
		return r
	}
	return FieldRule{Rule: t.Conflict.Default}
}

// Retention returns the retention window as a duration.
func (j Journal) Retention() time.Duration {
	return time.Duration(j.RetentionHours) * time.Hour
}

// UnmarshalJSON accepts the object form and the shorthands "reject" and
// "last-write-wins".
func (c *Conflict) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		switch s {
		case "reject":
			*c = Conflict{Default: RuleReject}
		case "last-write-wins":
			*c = Conflict{Default: RuleClientWins}
		default:
			return fmt.Errorf("conflict: %q is not a policy; use an object, %q, or %q", s, "reject", "last-write-wins")
		}
		return nil
	}
	type raw Conflict
	var r raw
	if err := json.Unmarshal(b, &r); err != nil {
		return err
	}
	*c = Conflict(r)
	return nil
}

// MarshalJSON writes the object form.
func (c Conflict) MarshalJSON() ([]byte, error) {
	type raw Conflict
	return json.Marshal(raw(c))
}

// UnmarshalJSON accepts a rule name or {"append": {"sep": "..."}}.
func (f *FieldRule) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		*f = FieldRule{Rule: Rule(s)}
		return nil
	}
	var obj map[string]struct {
		Sep *string `json:"sep"`
	}
	if err := json.Unmarshal(b, &obj); err != nil {
		return fmt.Errorf("a rule is a name such as %q, or {\"append\": {\"sep\": \"...\"}}", RuleServerWins)
	}
	if len(obj) != 1 {
		return fmt.Errorf("a rule object has exactly one key, the rule name")
	}
	for name, opts := range obj {
		*f = FieldRule{Rule: Rule(name)}
		if opts.Sep != nil {
			f.Sep = *opts.Sep
		}
	}
	return nil
}

// MarshalJSON writes the rule name, or the object form when options are set.
func (f FieldRule) MarshalJSON() ([]byte, error) {
	if f.Rule == RuleAppend && f.Sep != "" && f.Sep != DefaultAppendSep {
		return json.Marshal(map[string]map[string]string{string(f.Rule): {"sep": f.Sep}})
	}
	return json.Marshal(string(f.Rule))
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
	if c.Journal.Path == "" {
		c.Journal.Path = DefaultJournalPath
	}
	if c.Feed.Publication == "" {
		c.Feed.Publication = DefaultPublication
	}
	if c.Feed.Slot == "" {
		c.Feed.Slot = DefaultSlot
	}
	for name, t := range c.Tables {
		if t.Conflict.Default == "" {
			t.Conflict.Default = DefaultRule
		}
		if t.Conflict.OnDelete == "" {
			t.Conflict.OnDelete = DefaultDeleteRule
		}
		for col, r := range t.Conflict.Fields {
			if r.Rule == RuleAppend && r.Sep == "" {
				r.Sep = DefaultAppendSep
				t.Conflict.Fields[col] = r
			}
		}
		c.Tables[name] = t
	}
}
