package config

import (
	"fmt"
	"net/url"
	"strings"
)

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

// Validate checks the configuration against itself. It needs no database:
// catalog checks (columns exist, keys known, indexes present, feed enabled)
// run at startup through the connector.
func (c *Config) Validate() error {
	var v ValidationError

	switch c.Mode {
	case ModePull, ModePullPush:
	default:
		v.addf("mode: %q is not valid; use %q or %q", c.Mode, ModePull, ModePullPush)
	}

	c.validateAuth(&v)

	if c.Journal.RetentionHours <= 0 {
		v.addf("journal.retentionHours: must be a positive number of hours, got %d", c.Journal.RetentionHours)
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
	default:
		if err := checkHTTPURL(jwks); err != nil {
			v.addf("auth.jwks: %v", err)
		}
	}

	if strings.TrimSpace(c.Auth.ScopeClaim) == "" {
		v.add("auth.scopeClaim: must name a claim")
	}
}

func (c *Config) validateTable(v *ValidationError, name string, t Table) {
	p := "tables." + name
	if strings.TrimSpace(name) == "" || name != strings.TrimSpace(name) {
		v.addf("tables: table name %q must not be empty or padded with whitespace", name)
	}

	hasScopes, hasVia := len(t.Scopes) > 0, len(t.ScopeVia) > 0
	switch {
	case hasScopes && hasVia:
		v.addf("%s: declare either scopes or scopeVia, not both", p)
	case !hasScopes && !hasVia:
		v.addf("%s: declare scope columns (scopes) or a one-hop foreign key to a scoped table (scopeVia)", p)
	}

	for _, col := range t.ScopeColumns() {
		if col == "" {
			v.addf("%s.scopes: column name must not be empty", p)
		}
		if !t.Scopes[col] {
			v.addf("%s.scopes.%s: false is not allowed; remove the column instead", p, col)
		}
	}

	if hasVia {
		if len(t.ScopeVia) > 1 {
			v.addf("%s.scopeVia: declare exactly one foreign key; scope resolves through at most one hop", p)
		}
		for col, target := range t.ScopeVia {
			switch {
			case col == "":
				v.addf("%s.scopeVia: foreign-key column name must not be empty", p)
			case target == "":
				v.addf("%s.scopeVia.%s: target table must not be empty", p, col)
			case target == name:
				v.addf("%s.scopeVia.%s: a table cannot reach scope through itself", p, col)
			default:
				tt, ok := c.Tables[target]
				switch {
				case !ok:
					v.addf("%s.scopeVia.%s: table %q is not configured; add it with its scope columns", p, col, target)
				case len(tt.Scopes) == 0:
					v.addf("%s.scopeVia.%s: table %q declares no scope columns; scope resolves through at most one hop", p, col, target)
				}
			}
		}
	}

	for _, ex := range t.Exclude {
		switch {
		case ex == "":
			v.addf("%s.exclude: column name must not be empty", p)
		case t.Scopes[ex]:
			v.addf("%s.exclude: scope column %q cannot be excluded", p, ex)
		default:
			if _, isVia := t.ScopeVia[ex]; isVia {
				v.addf("%s.exclude: foreign key %q carries this table's scope and cannot be excluded", p, ex)
			}
		}
	}

	switch t.Conflict {
	case ConflictReject, ConflictLastWriteWins:
	default:
		v.addf("%s.conflict: %q is not valid; use %q or %q", p, t.Conflict, ConflictReject, ConflictLastWriteWins)
	}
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
