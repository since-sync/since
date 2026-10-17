package config

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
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

// Strategy decides, for a row that changed since the client saw it, whose
// values the columns without a rule of their own take.
type Strategy string

const (
	// StrategyServer keeps the row as the server has it: the first sync to
	// land wins. Default, because it never moves data the server already
	// accepted.
	StrategyServer Strategy = "server"
	// StrategyClient takes the push: the last sync to land wins.
	StrategyClient Strategy = "client"
	// StrategyLatest compares the timestamp column the table names and
	// takes whichever side carries the later value. It trusts that column.
	StrategyLatest Strategy = "latest"
)

// Strategies lists every valid Strategy.
var Strategies = []Strategy{StrategyServer, StrategyClient, StrategyLatest}

// Rule resolves one column that both the client and the server changed.
type Rule string

const (
	// RuleServer keeps the current value and reports the client's.
	RuleServer Rule = "server"
	// RuleClient writes the client's value.
	RuleClient Rule = "client"
	// RuleReject writes nothing from the mutation and returns a conflict.
	RuleReject Rule = "reject"
)

// Rules lists every valid Rule.
//
// Every rule picks one side, or neither, and never looks at what the
// values mean: Since does not alter data. Applying the same change twice
// leaves the row as applying it once, so a retried push is safe. Domain
// logic (keep the higher meter reading, total the parts used) belongs to
// the application; data that accumulates is recorded as rows of its own.
var Rules = []Rule{RuleServer, RuleClient, RuleReject}

// Defaults applied by Load when a field is omitted.
const (
	DefaultMode           = ModePull
	DefaultScopeClaim     = "scope"
	DefaultStrategy       = StrategyServer
	DefaultRetentionHours = 168
	DefaultDeletedKeyDays = 365
	DefaultJournalPath    = "since.db"
)

// Config is the content of the JSON config file after defaults are applied.
type Config struct {
	// Mode is "pull" or "pull-push".
	Mode Mode `json:"mode"`
	// Schema is the namespace every table lives in, for databases that
	// have one. Empty means SYNC_DB_SCHEMA, then the engine's default
	// (public on Postgres, dbo on SQL Server). MongoDB ignores it.
	Schema string `json:"schema,omitempty"`
	// Auth describes the token issuer clients authenticate with.
	Auth Auth `json:"auth"`
	// Defaults applies to every table that does not say otherwise.
	Defaults Defaults `json:"defaults"`
	// Tables lists every synced table by name.
	Tables map[string]Table `json:"tables"`
	// Journal bounds the server's change journal.
	Journal Journal `json:"journal"`
	// Feed names the change-feed objects on the source database.
	Feed Feed `json:"feed"`
	// Alerts sends operators email about what devices cannot see. Optional.
	Alerts Alerts `json:"alerts"`
	// Connections bounds the connections Since opens to the source
	// database.
	Connections Connections `json:"connections"`
}

// Connections bounds Since's connections to the source database. Each pool
// is a cap: a request that finds every connection busy waits for one, so
// a reconnect storm after an outage cannot exhaust max_connections.
type Connections struct {
	// Read caps the connections pulls, checks and lookups share. Default 10.
	Read int `json:"read,omitempty"`
	// Write caps the connections pushes write through. Default 10.
	Write int `json:"write,omitempty"`
}

// Default connection caps.
const (
	DefaultReadConnections  = 10
	DefaultWriteConnections = 10
)

// ReadOr returns the read cap, or the default.
func (c Connections) ReadOr() int {
	if c.Read > 0 {
		return c.Read
	}
	return DefaultReadConnections
}

// WriteOr returns the write cap, or the default.
func (c Connections) WriteOr() int {
	if c.Write > 0 {
		return c.Write
	}
	return DefaultWriteConnections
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
	// DeviceClaim names a token claim that identifies the device, for
	// attribution in logs and alert reports. When set and present it is
	// trusted over the Since-Device header. It never affects what a token
	// may read or write.
	DeviceClaim string `json:"deviceClaim,omitempty"`
	// Audience, when set, must appear in the token's "aud" claim (a string
	// or an array). Set it when the issuer serves other applications too,
	// so their tokens are not accepted here.
	Audience string `json:"audience,omitempty"`
}

// ScopeCipher configures decryption of the scope claim.
type ScopeCipher struct {
	// Alg is the only supported value, "aes-256-gcm".
	Alg string `json:"alg"`
	// Key is the 32-byte key, base64 (standard or URL encoding), usually via
	// a ${ENV} or file:// reference.
	Key string `json:"key"`
}

// Defaults is applied to every table before validation. A table that
// declares neither scopes nor scopeFk takes the default scopes; exclude is
// the union, and a default exclusion naming a column the table lacks is
// skipped; column rules merge with the table winning per column; the
// strategy, timestamp and writable fill in where the table is
// silent.
type Defaults struct {
	Scopes     map[string]bool `json:"scopes,omitempty"`
	Exclude    []string        `json:"exclude,omitempty"`
	Resolution Resolution      `json:"conflictResolution"`
	Writable   *bool           `json:"writable,omitempty"`
}

// Table configures one synced table. Exactly one of Scopes and ScopeFk is set.
type Table struct {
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
	// Resolution is how a push that collides with a newer server change
	// is resolved, column by column.
	Resolution Resolution `json:"conflictResolution"`
	// Writable is false for tables that never accept client writes. Omitted
	// means true; use IsWritable.
	Writable *bool `json:"writable,omitempty"`
	// Unscoped is "scopes": false: a reference table every token receives
	// in full (statuses, units, part catalogs). It is never writable.
	Unscoped bool `json:"-"`

	// inheritedExclude holds default exclusions the table did not state
	// itself. They are dropped for columns the table lacks (see
	// ResolveInherited) and never reported as the table's own mistake.
	inheritedExclude []string
	// inheritedRules marks column rules that came from defaults.
	inheritedRules map[string]bool
	// inheritedStrategy and inheritedTimestamp mark a strategy or timestamp
	// the table took from defaults, so a mistake there is reported once,
	// under defaults, and not again for every table.
	inheritedStrategy, inheritedTimestamp bool
}

// Resolution is a table's conflict policy for a push against a row that
// changed since the client saw it. In JSON it is an object, or a bare
// strategy name such as "client".
type Resolution struct {
	// Strategy decides the columns that have no rule in Columns.
	Strategy Strategy `json:"strategy"`
	// Timestamp names the column, or column.key path, that carries the
	// edit time. Required for StrategyLatest; validated whenever set.
	Timestamp string `json:"timestamp,omitempty"`
	// Columns overrides the rule per column.
	Columns map[string]FieldRule `json:"columns,omitempty"`
}

// FieldRule is the rule for one column. In JSON it is the rule name.
type FieldRule struct {
	Rule Rule
}

// Journal bounds the server's change journal.
type Journal struct {
	// RetentionHours is how long journal entries are kept. Default 168
	// (seven days), so a device offline for a week resumes from its
	// cursor instead of bootstrapping.
	RetentionHours int `json:"retentionHours"`
	// DeletedKeyDays is how long the key of a deleted row is remembered
	// after its journal entries are pruned, so a device retrying a create
	// for that row cannot bring it back. Default 365.
	DeletedKeyDays int `json:"deletedKeyDays"`
	// Path is the SQLite file the journal lives in. Default "since.db",
	// relative to the working directory.
	Path string `json:"path,omitempty"`
}

// Alerts configures operator notifications.
type Alerts struct {
	Email *EmailAlerts `json:"email,omitempty"`
}

// EmailAlerts sends a digest of push problems and immediate notices of
// events that affect every device, over SMTP.
type EmailAlerts struct {
	// SMTP is the server as a URL: smtp://user:pass@host:587 (STARTTLS) or
	// smtps://user:pass@host:465 (TLS from the start). Credentials usually
	// come from ${ENV}.
	SMTP string `json:"smtp"`
	// From is the sender address.
	From string `json:"from"`
	// To lists the recipients.
	To []string `json:"to"`
	// DigestMinutes is how often a digest is sent when something happened:
	// from 60 (the default) to 1440, a day.
	DigestMinutes int `json:"digestMinutes,omitempty"`
}

// Digest bounds.
const (
	DefaultDigestMinutes = 60
	MinDigestMinutes     = 60
	MaxDigestMinutes     = 1440
)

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

// SchemaOr returns the configured schema, or def when the file does not
// set one. Connectors pass the connection's default.
func (c *Config) SchemaOr(def string) string {
	if c.Schema != "" {
		return c.Schema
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

// Excluded reports whether the column is excluded from delivery, by the
// table's own list or by defaults.
func (t Table) Excluded(column string) bool {
	for _, e := range t.Exclude {
		if e == column {
			return true
		}
	}
	for _, e := range t.inheritedExclude {
		if e == column {
			return true
		}
	}
	return false
}

// Inherited reports whether a conflict field rule came from defaults.
func (t Table) Inherited(column string) bool { return t.inheritedRules[column] }

// RuleFor returns the rule that resolves a collision on the column.
func (t Table) RuleFor(column string) FieldRule {
	if r, ok := t.Resolution.Columns[column]; ok {
		return r
	}
	switch t.Resolution.Strategy {
	case StrategyClient:
		return FieldRule{Rule: RuleClient}
	default:
		// StrategyLatest is decided per push by the engine, which calls
		// RuleForWith once it knows which side is newer.
		return FieldRule{Rule: RuleServer}
	}
}

// RuleForWith is RuleFor when the engine has already decided, for a
// latest strategy, whether the client's row is the newer one.
func (t Table) RuleForWith(column string, clientNewer bool) FieldRule {
	if r, ok := t.Resolution.Columns[column]; ok {
		return r
	}
	if t.Resolution.Strategy == StrategyLatest && clientNewer {
		return FieldRule{Rule: RuleClient}
	}
	return t.RuleFor(column)
}

// Retention returns the retention window as a duration.
func (j Journal) Retention() time.Duration {
	return time.Duration(j.RetentionHours) * time.Hour
}

// DeletedKeyRetention returns how long deleted keys are remembered.
func (j Journal) DeletedKeyRetention() time.Duration {
	return time.Duration(j.DeletedKeyDays) * 24 * time.Hour
}

// UnmarshalJSON reads a table, where "scopes" is either the object of
// scope columns or false for a table every token receives.
func (t *Table) UnmarshalJSON(b []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	unscoped := false
	if s, ok := raw["scopes"]; ok && strings.TrimSpace(string(s)) == "false" {
		unscoped = true
		delete(raw, "scopes")
		b, _ = json.Marshal(raw)
	}
	type plain Table
	var p plain
	if err := json.Unmarshal(b, &p); err != nil {
		return err
	}
	*t = Table(p)
	t.Unscoped = unscoped
	if unscoped && t.Writable == nil {
		// An unscoped table is read-only unless the file says otherwise,
		// and saying otherwise is refused by validation.
		f := false
		t.Writable = &f
	}
	return nil
}

// UnmarshalJSON accepts the object form or a bare strategy name.
func (c *Resolution) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		*c = Resolution{Strategy: Strategy(s)}
		return nil
	}
	type raw Resolution
	var r raw
	if err := json.Unmarshal(b, &r); err != nil {
		return err
	}
	*c = Resolution(r)
	return nil
}

// MarshalJSON writes the object form.
func (c Resolution) MarshalJSON() ([]byte, error) {
	type raw Resolution
	return json.Marshal(raw(c))
}

// UnmarshalJSON accepts a rule name.
func (f *FieldRule) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("a rule is a name such as %q", RuleClient)
	}
	*f = FieldRule{Rule: Rule(s)}
	return nil
}

// MarshalJSON writes the rule name.
func (f FieldRule) MarshalJSON() ([]byte, error) {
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
	if c.Journal.DeletedKeyDays == 0 {
		c.Journal.DeletedKeyDays = DefaultDeletedKeyDays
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
	if e := c.Alerts.Email; e != nil && e.DigestMinutes == 0 {
		e.DigestMinutes = DefaultDigestMinutes
	}
	d := c.Defaults
	for name, t := range c.Tables {
		if !t.Unscoped && len(t.Scopes) == 0 && len(t.ScopeFk) == 0 && len(d.Scopes) > 0 {
			t.Scopes = make(map[string]bool, len(d.Scopes))
			for col, on := range d.Scopes {
				t.Scopes[col] = on
			}
		}
		t.inheritedExclude = nil
		for _, col := range d.Exclude {
			if !t.Excluded(col) {
				t.inheritedExclude = append(t.inheritedExclude, col)
			}
		}
		t.inheritedStrategy, t.inheritedTimestamp = false, false
		if t.Resolution.Strategy == "" && d.Resolution.Strategy != "" {
			t.Resolution.Strategy = d.Resolution.Strategy
			t.inheritedStrategy = true
		}
		if t.Resolution.Strategy == "" {
			t.Resolution.Strategy = DefaultStrategy
		}
		if t.Resolution.Timestamp == "" && d.Resolution.Timestamp != "" {
			t.Resolution.Timestamp = d.Resolution.Timestamp
			t.inheritedTimestamp = true
		}
		t.inheritedRules = nil
		for col, r := range d.Resolution.Columns {
			if _, own := t.Resolution.Columns[col]; own {
				continue
			}
			if _, isFk := t.ScopeFk[col]; isFk || t.Scopes[col] || t.Excluded(col) {
				continue
			}
			if t.Resolution.Columns == nil {
				t.Resolution.Columns = map[string]FieldRule{}
			}
			if t.inheritedRules == nil {
				t.inheritedRules = map[string]bool{}
			}
			t.Resolution.Columns[col] = r
			t.inheritedRules[col] = true
		}
		if t.Writable == nil && d.Writable != nil {
			w := *d.Writable
			t.Writable = &w
		}
		c.Tables[name] = t
	}
}

// ResolveInherited drops default exclusions and default conflict rules that
// name columns a table does not have, so a project-wide "exclude
// updated_by" or "notes: append" costs nothing on tables without those
// columns. ValidateCatalog calls it before checking anything else.
func (c *Config) ResolveInherited(cat Catalog) {
	for name, t := range c.Tables {
		info, ok := cat.Table(name)
		if !ok || info.ColumnsUnknown {
			continue
		}
		kept := t.inheritedExclude[:0:0]
		for _, col := range t.inheritedExclude {
			if _, exists := info.Columns[col]; exists {
				kept = append(kept, col)
			}
		}
		t.inheritedExclude = kept
		for col := range t.inheritedRules {
			if _, exists := info.Columns[col]; !exists {
				delete(t.Resolution.Columns, col)
				delete(t.inheritedRules, col)
			}
		}
		c.Tables[name] = t
	}
}
