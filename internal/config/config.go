package config

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"math"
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

// Strategy decides what happens to a pushed row whose key already exists
// in the database. A new key is inserted under every strategy.
type Strategy string

const (
	// StrategyLatest compares the table's timestamp column on the incoming
	// row and on the database row at that moment: the incoming row is
	// written when its timestamp is later or equal, and kept out when the
	// database's is later.
	StrategyLatest Strategy = "latest"
	// StrategyClient always writes the incoming row.
	StrategyClient Strategy = "client"
	// StrategyCreateOnly never writes over an existing row: devices create
	// rows in the table but never change them.
	StrategyCreateOnly Strategy = "create-only"
)

// Strategies lists every valid Strategy.
//
// Every strategy picks a whole row and never looks at what the values
// mean: Since does not merge or alter data.
var Strategies = []Strategy{StrategyLatest, StrategyClient, StrategyCreateOnly}

// Defaults applied by Load when a field is omitted.
const (
	DefaultMode       = ModePull
	DefaultStrategy   = StrategyLatest
	DefaultScopeClaim = "scope"
	// DefaultLocalJournalPath is the local journal's file.
	DefaultLocalJournalPath = "since-changes.db"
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
	// Feed names the change-feed objects on the source database.
	Feed Feed `json:"feed"`
	// Alerts sends operators email about what devices cannot see. Optional.
	Alerts Alerts `json:"alerts"`
	// Connections bounds the connections Since opens to the source
	// database.
	Connections Connections `json:"connections"`
	// Pull bounds pull's pages.
	Pull Pull `json:"pull"`
	// Push bounds how long and how many pushes may wait on the source
	// database.
	Push Push `json:"push"`
	// Changes tunes the since_changes table: retention, batching, the
	// writer lease and the local journal file.
	Changes Changes `json:"changes"`
	// Disk sets when the disk holding the local journal counts as nearly full.
	Disk Disk `json:"disk"`
	// Log tunes what the server writes to its log.
	Log Log `json:"log"`
}

// Log tunes what the server writes to its log. Every pull and push is
// logged at info level; the check a device sends every few seconds is
// logged at debug level, so it stays out of the log unless Checks is set.
// File keeps the log on disk too, for boxes where stderr is not kept.
type Log struct {
	// Checks logs every check at info level instead of debug. Default false.
	Checks bool `json:"checks,omitempty"`
	// File is the path of the log file. Empty (the default) keeps the log
	// on stderr only. When set, every line goes to the file as JSON and,
	// unless Stderr is false, to stderr as well.
	File string `json:"file,omitempty"`
	// Stderr says whether lines still go to stderr when File is set.
	// Default true. Nil means the default.
	Stderr *bool `json:"stderr,omitempty"`
	// MaxSizeMB rotates the file when a line would take it past this size
	// in megabytes. Default 10.
	MaxSizeMB int `json:"maxSizeMB,omitempty"`
	// MaxFiles is how many rotated files are kept; the oldest is deleted.
	// Default 5.
	MaxFiles int `json:"maxFiles,omitempty"`
	// MaxAgeDays deletes rotated files older than this many days. Default
	// 0: no age limit.
	MaxAgeDays int `json:"maxAgeDays,omitempty"`
	// Compress gzips rotated files. Default true. Nil means the default.
	Compress *bool `json:"compress,omitempty"`
}

// Defaults of the log section.
const (
	DefaultLogMaxSizeMB = 10
	DefaultLogMaxFiles  = 5
)

// ToStderr reports whether lines still go to stderr: always when no file
// is set, and by default when one is.
func (l Log) ToStderr() bool { return l.File == "" || l.Stderr == nil || *l.Stderr }

// GzipRotated reports whether rotated files are compressed.
func (l Log) GzipRotated() bool { return l.Compress == nil || *l.Compress }

// Disk sets the disk-low warning: it fires when the free space on a disk
// Since keeps the local journal on is under the smaller of LowPercent of the disk
// and LowBytes, so a small disk is judged by its share and a very large
// one by an absolute amount.
type Disk struct {
	// LowPercent is the free share, in percent of the disk, under which
	// the disk counts as nearly full. Default 5.
	LowPercent int `json:"lowPercent,omitempty"`
	// LowBytes is the free space, in bytes, under which the disk counts
	// as nearly full. Default 1 GiB.
	LowBytes int64 `json:"lowBytes,omitempty"`
}

// Defaults of the disk section.
const (
	DefaultDiskLowPercent = 5
	DefaultDiskLowBytes   = 1 << 30
)

// LowThreshold is the free space under which a disk of total bytes is
// nearly full: whichever of the two settings is smaller.
func (d Disk) LowThreshold(total uint64) uint64 {
	pct, bytes := d.LowPercent, d.LowBytes
	if pct <= 0 {
		pct = DefaultDiskLowPercent
	}
	if bytes <= 0 {
		bytes = DefaultDiskLowBytes
	}
	share := total / 100 * uint64(pct)
	if total <= math.MaxUint64/100 {
		share = total * uint64(pct) / 100
	}
	return min(share, uint64(bytes))
}

// Changes tunes the since_changes table. Every field is optional and
// takes its default when omitted. Only the lease values are used from
// step 1 of the plan; the rest are parsed and validated now so later
// steps do not change the shape of the file.
type Changes struct {
	// RetentionDays is how long deleted entries are kept before they are
	// purged. Default 90.
	RetentionDays int `json:"retentionDays,omitempty"`
	// BatchRows is the most rows one feed write transaction carries.
	// Default 5000.
	BatchRows int `json:"batchRows,omitempty"`
	// TransactionSeconds is the longest any Since transaction on
	// since_changes may stay open. Default 30.
	TransactionSeconds int `json:"transactionSeconds,omitempty"`
	// LeaseSeconds is how long the writer lease lasts without a renewal.
	// Default 15.
	LeaseSeconds int `json:"leaseSeconds,omitempty"`
	// LeaseRenewSeconds is how often the holder renews the lease. At most
	// half of LeaseSeconds, so one missed renewal does not lose it.
	// Default 5, or half of LeaseSeconds when only the lease is set.
	LeaseRenewSeconds int `json:"leaseRenewSeconds,omitempty"`
	// RetryAfterSeconds is the Retry-After a pull sends with an empty
	// page. Default 2.
	RetryAfterSeconds int `json:"retryAfterSeconds,omitempty"`
	// ProbeRows is the number of keys one existence probe of a rebuild's
	// delete phase asks the source about, in a single query. Default 1000.
	ProbeRows int `json:"probeRows,omitempty"`
	// RemovedTables is what a rebuild does with the entries of a table
	// that is no longer configured: "delete" marks its live entries
	// deleted (devices drop the rows), "keep" leaves them alone. Default
	// "keep".
	RemovedTables string `json:"removedTables,omitempty"`
	// LocalJournal is the path of the local copy of since_changes, or
	// false to turn it off. Default "since-changes.db".
	LocalJournal LocalJournal `json:"localJournal"`
	// LocalPollMillis is how often the local journal looks for a move of
	// applied_through to copy. Default 250.
	LocalPollMillis int `json:"localPollMillis,omitempty"`
	// PurgeIntervalMinutes is how often the writer lease holder purges
	// deleted entries older than RetentionDays. Default 60.
	PurgeIntervalMinutes int `json:"purgeIntervalMinutes,omitempty"`
	// PurgeBatchPauseMillis is how long a purge pass sleeps between two
	// batches, outside any transaction, to spread the WAL a large purge
	// writes. Default 0 (no pause).
	PurgeBatchPauseMillis int `json:"purgeBatchPauseMillis,omitempty"`
}

// Defaults and bounds for the changes section.
const (
	DefaultRetentionDays      = 90
	DefaultBatchRows          = 5000
	DefaultTransactionSeconds = 30
	DefaultLeaseSeconds       = 15
	DefaultLeaseRenewSeconds  = 5
	DefaultRetryAfterSeconds  = 2
	DefaultProbeRows          = 1000
	DefaultLocalPollMillis    = 250
	DefaultPurgeIntervalMins  = 60

	// DefaultPurgeBatchPauseMillis: no pause between purge batches.
	DefaultPurgeBatchPauseMillis = 0

	RemovedTablesDelete  = "delete"
	RemovedTablesKeep    = "keep"
	DefaultRemovedTables = RemovedTablesKeep

	MaxBatchRows          = 1000000
	MaxTransactionSeconds = 3600
	MinLeaseSeconds       = 2
	MaxLeaseSeconds       = 300
	MaxRetryAfterSeconds  = 60
	MaxProbeRows          = 100000
	MaxLocalPollMillis    = 60000
)

// LocalJournal is the "localJournal" setting: a file path, or false for
// no local journal; the zero value means the default path.
type LocalJournal struct {
	// Off is true when the file said false.
	Off bool
	// Path is the SQLite file; empty means DefaultLocalJournalPath.
	Path string
}

// UnmarshalJSON reads a path string or false.
func (l *LocalJournal) UnmarshalJSON(b []byte) error {
	var path string
	if err := json.Unmarshal(b, &path); err == nil {
		*l = LocalJournal{Path: path}
		return nil
	}
	var on bool
	if err := json.Unmarshal(b, &on); err != nil || on {
		return errors.New("changes.localJournal: must be a file path, or false to turn the local journal off")
	}
	*l = LocalJournal{Off: true}
	return nil
}

// MarshalJSON writes the path, or false.
func (l LocalJournal) MarshalJSON() ([]byte, error) {
	if l.Off {
		return []byte("false"), nil
	}
	return json.Marshal(l.Path)
}

// Enabled reports whether a local journal is kept.
func (l LocalJournal) Enabled() bool { return !l.Off }

// LocalPoll returns how often the local journal looks for new entries.
func (c Changes) LocalPoll() time.Duration {
	return time.Duration(c.LocalPollMillis) * time.Millisecond
}

// Lease returns how long the writer lease lasts without a renewal.
func (c Changes) Lease() time.Duration { return time.Duration(c.LeaseSeconds) * time.Second }

// LeaseRenew returns how often the lease holder renews.
func (c Changes) LeaseRenew() time.Duration { return time.Duration(c.LeaseRenewSeconds) * time.Second }

// Transaction returns the longest a Since transaction may stay open.
func (c Changes) Transaction() time.Duration {
	return time.Duration(c.TransactionSeconds) * time.Second
}

// MaxRetentionDays is the longest retention that is turned into a duration
// as given: about 292 years, where a time.Duration runs out. Retention is
// a tunable with no maximum of its own; a longer one is read as this.
const MaxRetentionDays = 100000

// Retention returns how long deleted entries are kept.
func (c Changes) Retention() time.Duration {
	return time.Duration(min(c.RetentionDays, MaxRetentionDays)) * 24 * time.Hour
}

// PurgeInterval returns how often the lease holder purges.
func (c Changes) PurgeInterval() time.Duration {
	return time.Duration(min(c.PurgeIntervalMinutes, 60*24*365*100)) * time.Minute
}

// MaxPurgeBatchPauseMillis is the longest pause that is turned into a
// duration as given (one day); a longer one is read as this.
const MaxPurgeBatchPauseMillis = 24 * 60 * 60 * 1000

// PurgeBatchPause returns how long a purge pass sleeps between batches.
func (c Changes) PurgeBatchPause() time.Duration {
	return time.Duration(min(max(c.PurgeBatchPauseMillis, 0), MaxPurgeBatchPauseMillis)) * time.Millisecond
}

// RetryAfter returns the Retry-After for an empty pull page.
func (c Changes) RetryAfter() time.Duration { return time.Duration(c.RetryAfterSeconds) * time.Second }

// Pull bounds pull's pages.
type Pull struct {
	// MaxRows caps the rows one page carries, whatever limit a client
	// asks for. Default 2000.
	MaxRows int `json:"maxRows,omitempty"`
}

// DefaultPullMaxRows is the page cap when the configuration sets none.
const DefaultPullMaxRows = 2000

// MaxRowsOr returns the page cap, or the default.
func (p Pull) MaxRowsOr() int {
	if p.MaxRows > 0 {
		return p.MaxRows
	}
	return DefaultPullMaxRows
}

// Push bounds what a push may cost the source database. Every field is
// optional and takes its default when omitted.
type Push struct {
	// LockTimeoutSeconds is the longest a push waits for a row lock held
	// by another transaction (the database's lock_timeout). Default 5.
	LockTimeoutSeconds int `json:"lockTimeoutSeconds,omitempty"`
	// TransactionSeconds is the longest one push transaction may run (the
	// database's statement_timeout, and transaction_timeout where the
	// database has it). Default 30.
	TransactionSeconds int `json:"transactionSeconds,omitempty"`
	// MaxConcurrent is the most pushes in flight at once; past it a push
	// is answered 503 busy. Default: the write connection cap minus 2, at
	// least 1.
	MaxConcurrent int `json:"maxConcurrent,omitempty"`

	// LockTimeoutSet says the file named lockTimeoutSeconds. MongoDB
	// ignores it and check-config warns when it is set. MaxConcurrentSet
	// says the file named maxConcurrent, so a connector's own default does
	// not replace it.
	LockTimeoutSet, MaxConcurrentSet bool `json:"-"`
}

// Defaults of the push section.
const (
	DefaultPushLockTimeoutSeconds = 5
	DefaultPushTransactionSeconds = 30
	MaxPushSeconds                = 3600
	MaxPushConcurrent             = 500
)

// DefaultPushMaxConcurrent is the in-flight cap when the file sets none:
// the write pool less two connections kept for the feed and the rest, and
// never less than one.
func DefaultPushMaxConcurrent(writeConnections int) int { return max(1, writeConnections-2) }

// LockTimeout is how long a push waits for a lock.
func (p Push) LockTimeout() time.Duration { return time.Duration(p.LockTimeoutSeconds) * time.Second }

// Transaction is how long a push transaction may run.
func (p Push) Transaction() time.Duration { return time.Duration(p.TransactionSeconds) * time.Second }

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
	// PreviousKeys are older keys, in the same form as Key, that still
	// open what they sealed or encrypted: scope claims and cursors. Nothing
	// is ever sealed with one. Remove a key once what it protected has
	// expired or is not worth keeping.
	PreviousKeys []string `json:"previousKeys,omitempty"`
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
	// inheritedStrategy and inheritedTimestamp mark a strategy or timestamp
	// the table took from defaults, so a mistake there is reported once,
	// under defaults, and not again for every table.
	inheritedStrategy, inheritedTimestamp bool
	// defaultStrategy marks a strategy neither the table nor defaults set.
	defaultStrategy bool
}

// Resolution is a table's conflict policy for a push against a row that
// already exists. In JSON it is an object, or a bare strategy name such as
// "client".
type Resolution struct {
	// Strategy decides whether an incoming row replaces an existing one.
	Strategy Strategy `json:"strategy"`
	// Timestamp names the date or time column, or column.key path into a
	// json column, that carries the edit time. Required for
	// StrategyLatest; validated whenever set.
	Timestamp string `json:"timestamp,omitempty"`
	// Columns held per-column rules, which were removed: a strategy
	// decides the whole row. Kept only to report a file that still sets it.
	Columns json.RawMessage `json:"columns,omitempty"`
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
	// MaxBackoffSeconds is the longest the feed waits between attempts to
	// reconnect after the connection is lost. Default 30.
	MaxBackoffSeconds int `json:"maxBackoffSeconds,omitempty"`
	// MaxAwaitMillis is how long an idle MongoDB change stream waits for
	// news before it answers, and so how late the last group before an
	// idle period is applied. Default 500, from 50 to 10000. Postgres
	// ignores it.
	MaxAwaitMillis int `json:"maxAwaitMillis,omitempty"`
	// StatusSeconds is how often the feed reports its position while the
	// source is idle: the Postgres status interval, and on MongoDB how
	// often an idle stream's resume token is recorded. Default 10, from 1
	// to 3600.
	StatusSeconds int `json:"statusSeconds,omitempty"`
	// PollSeconds is the wait between polls of the SQL Server change
	// feed. Default 1, from 1 to 60. When nothing changed a poll is one
	// small read, so the default costs an idle database almost nothing.
	// Postgres and MongoDB ignore it.
	PollSeconds int `json:"pollSeconds,omitempty"`
	// PollSnapshotSeconds is how long one poll of the SQL Server feed may
	// keep its snapshot open before it reads the rest in short fresh
	// snapshots. Default 60, from 1 to 3600. Postgres and MongoDB ignore
	// it.
	PollSnapshotSeconds int `json:"pollSnapshotSeconds,omitempty"`
	// KillHungWriter lets a standby end the session of a writer that hangs
	// inside a transaction holding the lease row (SQL Server only). It
	// needs the optional VIEW SERVER STATE and ALTER ANY CONNECTION
	// rights. Off by default: without it Since logs the KILL line for a
	// database administrator to run.
	KillHungWriter bool `json:"killHungWriter,omitempty"`

	// PublicationSet and SlotSet say the file named the key, before the
	// defaults filled it in. MongoDB and SQL Server ignore both keys and
	// check-config warns when they are set. MaxAwaitSet is the same for
	// maxAwaitMillis, which SQL Server ignores.
	PublicationSet bool `json:"-"`
	SlotSet        bool `json:"-"`
	MaxAwaitSet    bool `json:"-"`
}

// Defaults for the feed section.
const (
	DefaultPublication = "since_pub"
	DefaultSlot        = "since"

	DefaultMaxBackoffSeconds = 30
	MaxMaxBackoffSeconds     = 3600

	DefaultMaxAwaitMillis = 500
	MinMaxAwaitMillis     = 50
	MaxMaxAwaitMillis     = 10000

	DefaultStatusSeconds = 10
	MaxStatusSeconds     = 3600

	DefaultPollSeconds = 1
	MaxPollSeconds     = 60

	DefaultPollSnapshotSeconds = 60
	MaxPollSnapshotSeconds     = 3600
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

func (c *Config) applyDefaults() {
	if c.Mode == "" {
		c.Mode = DefaultMode
	}
	if c.Auth.ScopeClaim == "" {
		c.Auth.ScopeClaim = DefaultScopeClaim
	}
	c.Feed.PublicationSet = c.Feed.Publication != ""
	c.Feed.SlotSet = c.Feed.Slot != ""
	c.Feed.MaxAwaitSet = c.Feed.MaxAwaitMillis != 0
	c.Push.LockTimeoutSet = c.Push.LockTimeoutSeconds != 0
	c.Push.MaxConcurrentSet = c.Push.MaxConcurrent != 0
	if c.Feed.Publication == "" {
		c.Feed.Publication = DefaultPublication
	}
	if c.Feed.Slot == "" {
		c.Feed.Slot = DefaultSlot
	}
	if c.Feed.MaxAwaitMillis == 0 {
		c.Feed.MaxAwaitMillis = DefaultMaxAwaitMillis
	}
	if c.Feed.StatusSeconds == 0 {
		c.Feed.StatusSeconds = DefaultStatusSeconds
	}
	if c.Feed.PollSeconds == 0 {
		c.Feed.PollSeconds = DefaultPollSeconds
	}
	if c.Feed.PollSnapshotSeconds == 0 {
		c.Feed.PollSnapshotSeconds = DefaultPollSnapshotSeconds
	}
	if c.Feed.MaxBackoffSeconds == 0 {
		c.Feed.MaxBackoffSeconds = DefaultMaxBackoffSeconds
	}
	c.Changes.applyDefaults()
	if c.Push.LockTimeoutSeconds == 0 {
		c.Push.LockTimeoutSeconds = DefaultPushLockTimeoutSeconds
	}
	if c.Push.TransactionSeconds == 0 {
		c.Push.TransactionSeconds = DefaultPushTransactionSeconds
	}
	if c.Push.MaxConcurrent == 0 {
		c.Push.MaxConcurrent = DefaultPushMaxConcurrent(c.Connections.WriteOr())
	}
	if c.Disk.LowPercent == 0 {
		c.Disk.LowPercent = DefaultDiskLowPercent
	}
	if c.Disk.LowBytes == 0 {
		c.Disk.LowBytes = DefaultDiskLowBytes
	}
	if c.Log.MaxSizeMB == 0 {
		c.Log.MaxSizeMB = DefaultLogMaxSizeMB
	}
	if c.Log.MaxFiles == 0 {
		c.Log.MaxFiles = DefaultLogMaxFiles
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
			// The default strategy compares the edit time.
			t.Resolution.Strategy = DefaultStrategy
			t.defaultStrategy = true
		}
		if t.Resolution.Timestamp == "" && d.Resolution.Timestamp != "" {
			t.Resolution.Timestamp = d.Resolution.Timestamp
			t.inheritedTimestamp = true
		}
		if t.Writable == nil && d.Writable != nil {
			w := *d.Writable
			t.Writable = &w
		}
		c.Tables[name] = t
	}
}

// ResolveInherited drops default exclusions that name columns a table does
// not have, so a project-wide "exclude updated_by" costs nothing on tables
// without that column. ValidateCatalog calls it before checking anything else.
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
		c.Tables[name] = t
	}
}

func (c *Changes) applyDefaults() {
	// Only the lease set: renew at half of it, so a short lease does not
	// fail on the fixed default of 5 seconds. Zero here means omitted;
	// a zero in the file is rejected before this runs.
	if c.LeaseRenewSeconds == 0 && c.LeaseSeconds > 0 {
		c.LeaseRenewSeconds = max(1, c.LeaseSeconds/2)
	}
	for _, f := range []struct {
		n   *int
		def int
	}{
		{&c.RetentionDays, DefaultRetentionDays}, {&c.BatchRows, DefaultBatchRows},
		{&c.TransactionSeconds, DefaultTransactionSeconds}, {&c.LeaseSeconds, DefaultLeaseSeconds},
		{&c.LeaseRenewSeconds, DefaultLeaseRenewSeconds}, {&c.RetryAfterSeconds, DefaultRetryAfterSeconds},
		{&c.ProbeRows, DefaultProbeRows}, {&c.LocalPollMillis, DefaultLocalPollMillis},
		{&c.PurgeIntervalMinutes, DefaultPurgeIntervalMins},
	} {
		if *f.n == 0 {
			*f.n = f.def
		}
	}
	if c.RemovedTables == "" {
		c.RemovedTables = DefaultRemovedTables
	}
	if !c.LocalJournal.Off && c.LocalJournal.Path == "" {
		c.LocalJournal.Path = DefaultLocalJournalPath
	}
}
