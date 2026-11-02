package config

import "strings"

// SplitScope splits a scope name into the column it lives in and, for the
// path form "column.key", the JSON key inside that column. isPath is false
// for a plain column name. A path reaches one top-level key of a json or
// jsonb column; deeper paths are rejected by validation.
func SplitScope(name string) (column, key string, isPath bool) {
	i := strings.IndexByte(name, '.')
	if i < 0 {
		return name, "", false
	}
	return name[:i], name[i+1:], true
}

// ScopeBase returns the column a scope name lives in: the name itself for a
// plain column, the part before the dot for a path.
func ScopeBase(name string) string {
	column, _, _ := SplitScope(name)
	return column
}

// UsesScopeColumn reports whether the column carries any of the table's
// declared scopes, directly or as the base of a path. Such a column cannot
// be excluded, merged, or changed by a client.
func (t Table) UsesScopeColumn(col string) bool {
	for name := range t.Scopes {
		if ScopeBase(name) == col {
			return true
		}
	}
	return false
}
