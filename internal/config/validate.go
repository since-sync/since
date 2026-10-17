package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/mail"
	"net/url"
	"regexp"
	"sort"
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
func (c *Config) Validate() error {
	var v ValidationError

	switch c.Mode {
	case ModePull, ModePullPush:
	default:
		v.addf("mode: %q is not valid; use %q or %q", c.Mode, ModePull, ModePullPush)
	}

	if c.Schema != strings.TrimSpace(c.Schema) || (c.Schema != "" && strings.TrimSpace(c.Schema) == "") {
		v.add("schema: must not be empty or padded with whitespace; omit it to use SYNC_DB_SCHEMA or the engine's default")
	}

	c.validateAuth(&v)
	c.validateDefaults(&v)
	c.validateAlerts(&v)

	if c.Journal.DeletedKeyDays <= 0 {
		v.addf("journal.deletedKeyDays: must be a positive number of days, got %d", c.Journal.DeletedKeyDays)
	}
	if c.Journal.RetentionHours <= 0 {
		v.addf("journal.retentionHours: must be a positive number of hours, got %d", c.Journal.RetentionHours)
	}

	for _, f := range []struct{ name, val string }{{"publication", c.Feed.Publication}, {"slot", c.Feed.Slot}} {
		if !pgIdentifier.MatchString(f.val) {
			v.addf("feed.%s: %q is not a Postgres identifier; use lowercase letters, digits and underscores", f.name, f.val)
		}
	}

	if len(c.Tables) == 0 {
		v.add("tables: at least one table is required")
	}
	for _, name := range c.TableNames() {
		c.validateTable(&v, name, c.Tables[name])
	}

	return v.orNil()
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
		if key, err := sc.KeyBytes(); err != nil {
			v.addf("auth.scopeCipher.key: %v", err)
		} else if len(key) != 32 {
			v.addf("auth.scopeCipher.key: must decode to 32 bytes for AES-256, got %d", len(key))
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
	if r.Strategy != "" && !knownStrategy(r.Strategy) {
		v.addf("defaults.conflictResolution.strategy: %q is not a strategy; use one of %s", r.Strategy, joinStrategies())
	}
	if r.Strategy == StrategyLatest && r.Timestamp == "" {
		v.add("defaults.conflictResolution.timestamp: required for the latest strategy; name the column that carries the edit time")
	}
	if r.Timestamp != strings.TrimSpace(r.Timestamp) || (r.Timestamp != "" && strings.TrimSpace(r.Timestamp) == "") {
		v.add("defaults.conflictResolution.timestamp: must not be empty or padded with whitespace")
	}
	for _, col := range sortedFieldRules(r.Columns) {
		fr := r.Columns[col]
		switch {
		case col == "":
			v.add("defaults.conflictResolution.columns: column name must not be empty")
		case !knownRule(fr.Rule):
			v.addf("defaults.conflictResolution.columns.%s: %s", col, unknownRule(fr.Rule))
		case d.Scopes[col]:
			v.addf("defaults.conflictResolution.columns.%s: default scope column %q is never merged", col, col)
		}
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
	if !knownStrategy(res.Strategy) && !t.inheritedStrategy {
		v.addf("%s.conflictResolution.strategy: %q is not a strategy; use one of %s", p, res.Strategy, joinStrategies())
	}
	if res.Strategy == StrategyLatest && res.Timestamp == "" && !(t.inheritedStrategy && c.Defaults.Resolution.Timestamp == "") {
		v.addf("%s.conflictResolution.timestamp: required for the latest strategy; name the column that carries the edit time", p)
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
		if _, has := res.Columns[ts]; has {
			v.addf("%s: the timestamp column decides the strategy and cannot also have a column rule", tp)
		}
	}
	for _, col := range sortedFieldRules(res.Columns) {
		r := res.Columns[col]
		if t.Inherited(col) {
			// A project-wide rule may name a column that is scope, fk or
			// excluded on this one table; it simply does not apply here.
			continue
		}
		fp := p + ".conflictResolution.columns." + col
		switch {
		case col == "":
			v.addf("%s.conflictResolution.columns: column name must not be empty", p)
		case !knownRule(r.Rule):
			v.addf("%s: %s", fp, unknownRule(r.Rule))
		case t.UsesScopeColumn(col):
			v.addf("%s: scope column %q is never merged; clients cannot change it", fp, col)
		case t.Excluded(col):
			v.addf("%s: column %q is excluded and never pushed", fp, col)
		}
		if _, isFk := t.ScopeFk[col]; isFk {
			v.addf("%s: foreign key %q carries this table's scope; clients cannot change it", fp, col)
		}
	}
}

// KeyBytes decodes the base64 key. It accepts standard and URL encodings,
// padded or not.
func (sc *ScopeCipher) KeyBytes() ([]byte, error) {
	k := strings.TrimSpace(sc.Key)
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

func knownRule(r Rule) bool {
	for _, k := range Rules {
		if k == r {
			return true
		}
	}
	return false
}

// unknownRule explains a rule name that is not one, with a pointer for the
// rules that existed before (sum, append, max, min).
func unknownRule(r Rule) string {
	switch r {
	case "sum", "append":
		return fmt.Sprintf("%q is not a rule: a retried push would apply it twice. Record what accumulates (parts used, notes added) as rows of its own and total them on the server; use one of %s for this column", r, joinRules())
	case "max", "min":
		return fmt.Sprintf("%q is not a rule: Since picks a side and never judges values. Choose %s, or apply the logic in your application", r, joinRules())
	}
	return fmt.Sprintf("%q is not a rule; use one of %s", r, joinRules())
}

func joinRules() string {
	s := make([]string, len(Rules))
	for i, r := range Rules {
		s[i] = string(r)
	}
	return strings.Join(s, ", ")
}

func sortedFieldRules(m map[string]FieldRule) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
