package postgres

import (
	"regexp"
	"strings"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
)

// scopeExpr renders a scope name as a SQL expression with the given
// qualifier prefix ("t." or ""): "col" for a plain column, "col"->>'key'
// for a path. It is the one place the connector turns a scope name into
// SQL, so snapshot, parent lookup and push agree.
func scopeExpr(prefix, name string) string {
	base, key, isPath := config.SplitScope(name)
	if !isPath {
		return prefix + pq.QuoteIdentifier(name)
	}
	return prefix + pq.QuoteIdentifier(base) + "->>" + pq.QuoteLiteral(key)
}

// indexExpr renders a scope name as it appears in CREATE INDEX: a bare
// column, or a parenthesized expression for a path.
func indexExpr(name string) string {
	base, key, isPath := config.SplitScope(name)
	if !isPath {
		return pq.QuoteIdentifier(name)
	}
	return "(" + pq.QuoteIdentifier(base) + " ->> " + pq.QuoteLiteral(key) + ")"
}

// pathIndex matches the expression pg_get_indexdef renders for a
// (col ->> 'key') index column, with or without the ::text cast and with
// any number of wrapping parentheses.
var pathIndex = regexp.MustCompile(`^\(*("[^"]+"|[A-Za-z_][A-Za-z0-9_]*) ->> '([^']+)'(?:::text)?\)*$`)

// indexColumnName turns one index column definition into the name the
// config uses: a plain column stays as is, a jsonb path expression becomes
// "col.key", and any other expression is returned verbatim so it never
// matches a configured scope.
func indexColumnName(def string) string {
	m := pathIndex.FindStringSubmatch(strings.TrimSpace(def))
	if m == nil {
		return def
	}
	return strings.Trim(m[1], `"`) + "." + m[2]
}
