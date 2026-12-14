package config

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"net/mail"
	"net/url"
	"regexp"
	"strings"
)

// pgIdentifier is the unquoted-identifier form Since accepts for the slot
// and publication: what psql shows without quotes, 63 bytes at most.
var pgIdentifier = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// ValidationError lists every problem found in a configuration so they can
// all be fixed in one pass.
type ValidationError struct {
	Problems []string
}

func (e *ValidationError) Error() string {
	if len(e.Problems) == 1 {
		return "invalid configuration: " + e.Problems[0]
	}
	return "invalid configuration:\n  - " + strings.Join(e.Problems, "\n  - ")
}

func (e *ValidationError) add(msg string) { e.Problems = append(e.Problems, msg) }

func (e *ValidationError) addf(format string, args ...any) {
	e.add(fmt.Sprintf(format, args...))
}

func (e *ValidationError) orNil() error {
	if len(e.Problems) == 0 {
		return nil
	}
	return e
}

// Validate is layer 1: the file against itself. It needs no database.
// Layer 2, the file against the catalog, is ValidateCatalog.
func (c *Config) Validate() error { return c.validate(false) }

// validate is Validate. skipSecrets leaves out the checks of auth and
// alerts, whose values may be references that were not resolved (setup
// reads the file without the environment that holds them).
func (c *Config) validate(skipSecrets bool) error {
	var v ValidationError

	switch c.Mode {
	case ModePull, ModePullPush:
	default:
		v.addf("mode: %q is not valid; use %q or %q", c.Mode, ModePull, ModePullPush)
	}

	if c.Schema != strings.TrimSpace(c.Schema) || (c.Schema != "" && strings.TrimSpace(c.Schema) == "") {
		v.add("schema: must not be empty or padded with whitespace; omit it to use SYNC_DB_SCHEMA or the engine's default")
	}

	if !skipSecrets {
		c.validateAuth(&v)
	}
	c.validateDefaults(&v)
	if !skipSecrets {
		c.validateAlerts(&v)
	}

	c.validateChanges(&v)

	for _, f := range []struct {
		name string
		n    int
	}{{"read", c.Connections.Read}, {"write", c.Connections.Write}} {
		if f.n < 0 || f.n > 500 {
			v.addf("connections.%s: must be from 1 to 500, got %d", f.name, f.n)
		}
	}
	if c.Disk.LowPercent < 0 || c.Disk.LowPercent > 100 {
		v.addf("disk.lowPercent: must be from 1 to 100, got %d", c.Disk.LowPercent)
	}
	if c.Disk.LowBytes < 0 {
		v.addf("disk.lowBytes: must be a positive number of bytes, got %d", c.Disk.LowBytes)
	}
	c.validateLog(&v)
	if c.Pull.MaxRows < 0 {
		v.addf("pull.maxRows: must be a positive number of rows, got %d; omit it for the default of %d", c.Pull.MaxRows, DefaultPullMaxRows)
	}

	c.validatePush(&v)

	for _, f := range []struct{ name, val string }{{"publication", c.Feed.Publication}, {"slot", c.Feed.Slot}} {
		if !pgIdentifier.MatchString(f.val) {
			v.addf("feed.%s: %q is not a Postgres identifier; use lowercase letters, digits and underscores", f.name, f.val)
		}
	}

	if n := c.Feed.MaxBackoffSeconds; n < 1 || n > MaxMaxBackoffSeconds {
		v.addf("feed.maxBackoffSeconds: must be from 1 to %d seconds, got %d", MaxMaxBackoffSeconds, n)
	}

	if n := c.Feed.MaxAwaitMillis; n < MinMaxAwaitMillis || n > MaxMaxAwaitMillis {
		v.addf("feed.maxAwaitMillis: must be from %d to %d milliseconds, got %d", MinMaxAwaitMillis, MaxMaxAwaitMillis, n)
	}
	if n := c.Feed.StatusSeconds; n < 1 || n > MaxStatusSeconds {
		v.addf("feed.statusSeconds: must be from 1 to %d seconds, got %d", MaxStatusSeconds, n)
	}
	if n := c.Feed.PollSeconds; n < 1 || n > MaxPollSeconds {
		v.addf("feed.pollSeconds: must be from 1 to %d seconds, got %d", MaxPollSeconds, n)
	}
	if n := c.Feed.PollSnapshotSeconds; n < 1 || n > MaxPollSnapshotSeconds {
		v.addf("feed.pollSnapshotSeconds: must be from 1 to %d seconds, got %d", MaxPollSnapshotSeconds, n)
	}

	if len(c.Tables) == 0 {
		v.add("tables: at least one table is required")
	}
	for _, name := range c.TableNames() {
		c.validateTable(&v, name, c.Tables[name])
	}

	return v.orNil()
}

// validatePush checks the push section. Defaults are already applied.
func (c *Config) validatePush(v *ValidationError) {
	p := c.Push
	if p.LockTimeoutSeconds < 1 || p.LockTimeoutSeconds > MaxPushSeconds {
		v.addf("push.lockTimeoutSeconds: must be from 1 to %d seconds, got %d; omit it for the default of %d", MaxPushSeconds, p.LockTimeoutSeconds, DefaultPushLockTimeoutSeconds)
	}
	if p.TransactionSeconds < 1 || p.TransactionSeconds > MaxPushSeconds {
		v.addf("push.transactionSeconds: must be from 1 to %d seconds, got %d; omit it for the default of %d", MaxPushSeconds, p.TransactionSeconds, DefaultPushTransactionSeconds)
	}
	if p.MaxConcurrent < 1 || p.MaxConcurrent > MaxPushConcurrent {
		v.addf("push.maxConcurrent: must be from 1 to %d pushes, got %d; omit it for the default of %d", MaxPushConcurrent, p.MaxConcurrent, DefaultPushMaxConcurrent(c.Connections.WriteOr()))
	}
}

// validateChanges checks the changes section. Defaults are already
// applied, so a zero here can only mean the file asked for it.
func (c *Config) validateChanges(v *ValidationError) {
	ch := c.Changes
	for _, f := range []struct {
		name   string
		n, max int
		unit   string
	}{
		{"retentionDays", ch.RetentionDays, 0, "days"},
		{"batchRows", ch.BatchRows, MaxBatchRows, "rows"},
		{"transactionSeconds", ch.TransactionSeconds, MaxTransactionSeconds, "seconds"},
		{"retryAfterSeconds", ch.RetryAfterSeconds, MaxRetryAfterSeconds, "seconds"},
		{"probeRows", ch.ProbeRows, MaxProbeRows, "keys"},
		{"localPollMillis", ch.LocalPollMillis, MaxLocalPollMillis, "milliseconds"},
		{"purgeIntervalMinutes", ch.PurgeIntervalMinutes, 0, "minutes"},
	} {
		switch {
		case f.n < 1:
			v.addf("changes.%s: must be a positive number of %s, got %d", f.name, f.unit, f.n)
		case f.max > 0 && f.n > f.max:
			v.addf("changes.%s: must be from 1 to %d %s, got %d", f.name, f.max, f.unit, f.n)
		}
	}
	if ch.PurgeBatchPauseMillis < 0 {
		v.addf("changes.purgeBatchPauseMillis: %d is not allowed; omit it for the default (%d)", ch.PurgeBatchPauseMillis, DefaultPurgeBatchPauseMillis)
	}
	if ch.RemovedTables != RemovedTablesDelete && ch.RemovedTables != RemovedTablesKeep {
		v.addf("changes.removedTables: %q is not one of %q or %q", ch.RemovedTables, RemovedTablesDelete, RemovedTablesKeep)
	}
	lease, renew := ch.LeaseSeconds, ch.LeaseRenewSeconds
	if lease < MinLeaseSeconds || lease > MaxLeaseSeconds {
		v.addf("changes.leaseSeconds: must be from %d to %d seconds, got %d", MinLeaseSeconds, MaxLeaseSeconds, lease)
	}
	switch {
	case renew < 1:
		v.addf("changes.leaseRenewSeconds: must be a positive number of seconds, got %d", renew)
	case renew >= lease:
		v.addf("changes.leaseRenewSeconds: %d must be less than leaseSeconds (%d); renew at least twice per lease (at most %d)", renew, lease, lease/2)
	case renew*2 > lease:
		// Two renewals fit in a lease, so one missed or slow renewal
		// does not hand the lease to another instance.
		v.addf("changes.leaseRenewSeconds: %d is too long for a %d second lease; renew at least twice per lease (at most %d)", renew, lease, lease/2)
	}
	if ch.TransactionSeconds >= 1 && renew >= 1 && ch.TransactionSeconds < renew {
		// The holder renews between transactions and inside long ones;
		// a transaction cut off before the first renewal is due could
		// never finish a batch of the size the lease allows.
		v.addf("changes.transactionSeconds: %d is shorter than leaseRenewSeconds (%d); a write transaction must be allowed at least one renewal interval", ch.TransactionSeconds, renew)
	}
	if p := ch.LocalJournal.Path; p != strings.TrimSpace(p) || (!ch.LocalJournal.Off && strings.TrimSpace(p) == "") {
		v.add("changes.localJournal: must be a file path without surrounding spaces, or false")
	}
}

func (c *Config) validateAuth(v *ValidationError) {
	if c.Auth.Issuer == "" {
		v.add("auth.issuer: required")
	} else if err := checkHTTPURL(c.Auth.Issuer); err != nil {
		v.addf("auth.issuer: %v", err)
	}

	switch jwks := strings.TrimSpace(c.Auth.JWKS); {
	case jwks == "":
		v.add("auth.jwks: required; the JWKS URL or the key set itself via a file:// reference")
	case strings.HasPrefix(jwks, "{"):
		// Inline key set, typically from file://. Its content is checked
		// by the auth package when keys are loaded.
	case strings.HasPrefix(jwks, "secret:"):
		if len(strings.TrimPrefix(jwks, "secret:")) < 32 {
			v.add("auth.jwks: a shared secret must be at least 32 bytes")
		}
	default:
		if err := checkHTTPURL(jwks); err != nil {
			v.addf("auth.jwks: %v", err)
		}
	}

	if strings.TrimSpace(c.Auth.ScopeClaim) == "" {
		v.add("auth.scopeClaim: must name a claim")
	}
	if a := c.Auth.Audience; a != strings.TrimSpace(a) {
		v.add("auth.audience: must not be padded with whitespace")
	}
	if d := c.Auth.DeviceClaim; d != strings.TrimSpace(d) || (d != "" && d == c.Auth.ScopeClaim) {
		v.add("auth.deviceClaim: must name a claim other than scopeClaim, without surrounding spaces")
	}

	if sc := c.Auth.ScopeCipher; sc != nil {
		if sc.Alg != "aes-256-gcm" {
			v.addf("auth.scopeCipher.alg: %q is not supported; use %q", sc.Alg, "aes-256-gcm")
		}
		var current []byte
		if key, err := sc.KeyBytes(); err != nil {
			v.addf("auth.scopeCipher.key: %v", err)
		} else if len(key) != 32 {
			v.addf("auth.scopeCipher.key: must decode to 32 bytes for AES-256, got %d", len(key))
		} else {
			current = key
		}
		seen := [][]byte{}
		for i, raw := range sc.PreviousKeys {
			key, err := decodeCipherKey(raw)
			switch {
			case err != nil:
				v.addf("auth.scopeCipher.previousKeys[%d]: %v", i, err)
				continue
			case len(key) != 32:
				v.addf("auth.scopeCipher.previousKeys[%d]: must decode to 32 bytes for AES-256, got %d", i, len(key))
				continue
			case current != nil && bytes.Equal(key, current):
				v.addf("auth.scopeCipher.previousKeys[%d]: is the current key; list only keys that were replaced", i)
				continue
			}
			dup := false
			for _, s := range seen {
				dup = dup || bytes.Equal(s, key)
			}
			if dup {
				v.addf("auth.scopeCipher.previousKeys[%d]: is listed twice", i)
			}
			seen = append(seen, key)
		}
	}
}

// validateAlerts checks the email block without contacting the server;
// since alert-test sends a real message.
func (c *Config) validateAlerts(v *ValidationError) {
	e := c.Alerts.Email
	if e == nil {
		return
	}
	u, err := url.Parse(e.SMTP)
	switch {
	case strings.TrimSpace(e.SMTP) == "":
		v.add("alerts.email.smtp: required, for example smtp://user:${SMTP_PASSWORD}@smtp.example.com:587")
	case err != nil || (u.Scheme != "smtp" && u.Scheme != "smtps") || u.Hostname() == "":
		v.add("alerts.email.smtp: must be smtp://host:port (STARTTLS) or smtps://host:port (TLS)")
	}
	if _, err := mail.ParseAddress(e.From); err != nil {
		v.addf("alerts.email.from: %q is not an email address", e.From)
	}
	if len(e.To) == 0 {
		v.add("alerts.email.to: at least one recipient is required")
	}
	for _, to := range e.To {
		if _, err := mail.ParseAddress(to); err != nil {
			v.addf("alerts.email.to: %q is not an email address", to)
		}
	}
	if e.DigestMinutes < MinDigestMinutes || e.DigestMinutes > MaxDigestMinutes {
		v.addf("alerts.email.digestMinutes: %d is out of range; use %d (an hour) to %d (a day)", e.DigestMinutes, MinDigestMinutes, MaxDigestMinutes)
	}
}

// validateDefaults checks the defaults block on its own terms. What it
// contributes to each table is checked again there, after merging.
func (c *Config) validateDefaults(v *ValidationError) {
	d := c.Defaults
	for col, on := range d.Scopes {
		if col == "" {
			v.add("defaults.scopes: column name must not be empty")
		}
		if !on {
			v.addf("defaults.scopes.%s: false is not allowed; remove the column instead", col)
		}
	}
	seen := map[string]bool{}
	for _, ex := range d.Exclude {
		switch {
		case ex == "":
			v.add("defaults.exclude: column name must not be empty")
		case seen[ex]:
			v.addf("defaults.exclude: %q is listed twice", ex)
		case d.Scopes[ex]:
			v.addf("defaults.exclude: default scope column %q cannot be excluded", ex)
		}
		seen[ex] = true
	}
	r := d.Resolution
	switch {
	case r.Strategy == "server":
		v.addf("defaults.conflictResolution.strategy: %q was replaced; use latest (the later timestamp wins), client or create-only (devices never change existing rows)", r.Strategy)
	case r.Strategy != "" && !knownStrategy(r.Strategy):
		v.addf("defaults.conflictResolution.strategy: %q is not a strategy; use one of %s", r.Strategy, joinStrategies())
	}
	if r.Timestamp != strings.TrimSpace(r.Timestamp) || (r.Timestamp != "" && strings.TrimSpace(r.Timestamp) == "") {
		v.add("defaults.conflictResolution.timestamp: must not be empty or padded with whitespace")
	}
	if len(r.Columns) > 0 {
		v.add(columnsRemoved("defaults.conflictResolution.columns"))
	}
}

func (c *Config) validateTable(v *ValidationError, name string, t Table) {
	p := "tables." + name
	if strings.TrimSpace(name) == "" || name != strings.TrimSpace(name) {
		v.addf("tables: table name %q must not be empty or padded with whitespace", name)
	}

	hasScopes, hasFk := len(t.Scopes) > 0, len(t.ScopeFk) > 0
	switch {
	case t.Unscoped && hasFk:
		v.addf("%s: \"scopes\": false delivers the table to every token; it cannot also declare scopeFk", p)
	case t.Unscoped && t.IsWritable():
		v.addf("%s: \"scopes\": false delivers the table to every token, so devices may never write it; remove \"writable\": true", p)
	case t.Unscoped:
	case hasScopes && hasFk:
		v.addf("%s: declare either scopes or scopeFk, not both", p)
	case !hasScopes && !hasFk && len(c.Defaults.Scopes) == 0:
		v.addf("%s: declare scope columns (scopes) or a one-hop foreign key to a scoped table (scopeFk), or set defaults.scopes", p)
	}

	for _, col := range t.ScopeColumns() {
		if col == "" {
			v.addf("%s.scopes: column name must not be empty", p)
		}
		if !t.Scopes[col] {
			v.addf("%s.scopes.%s: false is not allowed; remove the column instead", p, col)
		}
		if base, key, isPath := SplitScope(col); isPath {
			switch {
			case base == "" || key == "":
				v.addf("%s.scopes.%s: a path is column.key with both parts non-empty", p, col)
			case strings.Contains(key, "."):
				v.addf("%s.scopes.%s: a path reaches one level only (column.key)", p, col)
			}
		}
	}

	if hasFk {
		if len(t.ScopeFk) > 1 {
			v.addf("%s.scopeFk: declare exactly one foreign key; scope resolves through at most one hop", p)
		}
		for col, target := range t.ScopeFk {
			switch {
			case col == "":
				v.addf("%s.scopeFk: foreign-key column name must not be empty", p)
			case target == "":
				v.addf("%s.scopeFk.%s: target table must not be empty", p, col)
			case target == name:
				v.addf("%s.scopeFk.%s: a table cannot reach scope through itself", p, col)
			default:
				tt, ok := c.Tables[target]
				switch {
				case !ok:
					v.addf("%s.scopeFk.%s: table %q is not configured; add it with its scope columns", p, col, target)
				case len(tt.Scopes) == 0:
					v.addf("%s.scopeFk.%s: table %q declares no scope columns; scope resolves through at most one hop", p, col, target)
				}
			}
		}
	}

	seen := map[string]bool{}
	for _, ex := range t.Exclude {
		switch {
		case ex == "":
			v.addf("%s.exclude: column name must not be empty", p)
		case seen[ex]:
			v.addf("%s.exclude: %q is listed twice", p, ex)
		case t.UsesScopeColumn(ex):
			v.addf("%s.exclude: scope column %q cannot be excluded", p, ex)
		default:
			if _, isFk := t.ScopeFk[ex]; isFk {
				v.addf("%s.exclude: foreign key %q carries this table's scope and cannot be excluded", p, ex)
			}
		}
		seen[ex] = true
	}

	for _, ex := range t.inheritedExclude {
		if t.Scopes[ex] {
			v.addf("defaults.exclude: %q is a scope column of %s and cannot be excluded there; list that table's scopes explicitly or drop the default", ex, name)
		}
		if _, isFk := t.ScopeFk[ex]; isFk {
			v.addf("defaults.exclude: %q carries the scope of %s and cannot be excluded there", ex, name)
		}
	}

	c.validateConflict(v, p, t)
}

func (c *Config) validateConflict(v *ValidationError, p string, t Table) {
	res := t.Resolution
	writable := c.PushEnabled() && t.IsWritable()
	switch {
	case res.Strategy == "server" && !t.inheritedStrategy:
		v.addf("%s.conflictResolution.strategy: %q was replaced; use latest (the later timestamp wins), client or create-only (devices never change existing rows)", p, res.Strategy)
	case res.Strategy != "" && !knownStrategy(res.Strategy) && !t.inheritedStrategy:
		v.addf("%s.conflictResolution.strategy: %q is not a strategy; use one of %s", p, res.Strategy, joinStrategies())
	}
	// Only a table devices write reads the timestamp. Each one deciding by
	// latest names it, itself or through the defaults.
	switch {
	case res.Strategy != StrategyLatest || res.Timestamp != "" || !writable:
	case t.defaultStrategy:
		v.addf("%s.conflictResolution.timestamp: required: latest is the default strategy and compares the edit time; name the date or time column that carries it, or choose client or create-only", p)
	default:
		v.addf("%s.conflictResolution.timestamp: required for the latest strategy; name the date or time column that carries the edit time, here or in defaults.conflictResolution", p)
	}
	if ts := res.Timestamp; ts != "" {
		tp := p + ".conflictResolution.timestamp"
		switch {
		case ts != strings.TrimSpace(ts):
			if !t.inheritedTimestamp {
				v.addf("%s: must not be padded with whitespace", tp)
			}
		case t.UsesScopeColumn(ts):
			v.addf("%s: %q is a scope column; clients cannot change it, so it cannot carry the edit time", tp, ts)
		case t.Excluded(ScopeBase(ts)):
			v.addf("%s: column %q is excluded and never pushed", tp, ScopeBase(ts))
		}
		if _, isFk := t.ScopeFk[ScopeBase(ts)]; isFk {
			v.addf("%s: foreign key %q carries this table's scope", tp, ts)
		}
	}
	if len(res.Columns) > 0 {
		v.add(columnsRemoved(p + ".conflictResolution.columns"))
	}
}

// columnsRemoved explains per-column rules in a file written for an
// earlier version.
func columnsRemoved(path string) string {
	return path + ": per-column rules were removed; the table's strategy decides the whole row. Delete this setting"
}

// KeyBytes decodes the base64 key. It accepts standard and URL encodings,
// padded or not.
func (sc *ScopeCipher) KeyBytes() ([]byte, error) { return decodeCipherKey(sc.Key) }

// PreviousKeyBytes decodes every previous key, in order.
func (sc *ScopeCipher) PreviousKeyBytes() ([][]byte, error) {
	out := make([][]byte, 0, len(sc.PreviousKeys))
	for i, raw := range sc.PreviousKeys {
		b, err := decodeCipherKey(raw)
		if err != nil {
			return nil, fmt.Errorf("previousKeys[%d]: %w", i, err)
		}
		out = append(out, b)
	}
	return out, nil
}

func decodeCipherKey(raw string) ([]byte, error) {
	k := strings.TrimSpace(raw)
	if k == "" {
		return nil, errors.New("required")
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(k); err == nil {
			return b, nil
		}
	}
	return nil, errors.New("is not valid base64")
}

func checkHTTPURL(s string) error {
	u, err := url.Parse(s)
	if err != nil {
		return fmt.Errorf("%q is not a valid URL", s)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%q must be an http(s) URL", s)
	}
	return nil
}

func knownStrategy(s Strategy) bool {
	for _, k := range Strategies {
		if k == s {
			return true
		}
	}
	return false
}

func joinStrategies() string {
	s := make([]string, len(Strategies))
	for i, k := range Strategies {
		s[i] = string(k)
	}
	return strings.Join(s, ", ")
}

// validateLog checks the log section. The numbers are range-checked while
// the file is read (so 0 can be told from a missing key); this catches the
// combinations.
func (c *Config) validateLog(v *ValidationError) {
	l := c.Log
	if l.File != "" && strings.TrimSpace(l.File) != l.File {
		v.addf("log.file: must not be padded with spaces")
	}
	if l.Stderr != nil && !*l.Stderr && l.File == "" {
		v.addf("log.stderr: false needs log.file, or the log would go nowhere")
	}
	if l.MaxSizeMB < 0 || l.MaxFiles < 0 || l.MaxAgeDays < 0 {
		v.addf("log: maxSizeMB, maxFiles and maxAgeDays must not be negative")
	}
}
