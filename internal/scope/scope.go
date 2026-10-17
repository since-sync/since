// Package scope implements the matching rule between a row's declared scope
// columns and a token's scope set.
//
// A scope set is a flat list of "dimension:value" strings carried by the
// token, at most one value per dimension. A table declares which of its
// columns are scope columns; the column name is the dimension. A row is
// visible only if every declared scope column has a value in the set and
// that value matches. A declared column with no entry in the set means the
// row is not visible.
package scope

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/since-sync/since/internal/config"
)

// Set is a token's scope set: one value per dimension.
type Set map[string]string

// ErrDuplicateDimension is returned when a token carries two values for
// the same dimension. Such tokens are rejected, never accommodated.
var ErrDuplicateDimension = errors.New("scope carries more than one value for a dimension")

// Parse builds a Set from the claim's string array. Entries are
// "dimension:value"; the first colon splits them, so values may contain
// colons. An entry without a colon, an empty dimension or value, or a
// repeated dimension is an error.
func Parse(entries []string) (Set, error) {
	s := make(Set, len(entries))
	for _, e := range entries {
		dim, val, ok := strings.Cut(e, ":")
		if !ok || dim == "" || val == "" {
			return nil, fmt.Errorf("scope entry %q is not dimension:value", e)
		}
		if prev, dup := s[dim]; dup {
			if prev == val {
				continue
			}
			return nil, fmt.Errorf("%w: %s has %q and %q", ErrDuplicateDimension, dim, prev, val)
		}
		s[dim] = val
	}
	return s, nil
}

// Entries renders the set back as sorted "dimension:value" strings, the
// form stored on journal entries.
func (s Set) Entries() []string {
	out := make([]string, 0, len(s))
	for d, v := range s {
		out = append(out, d+":"+v)
	}
	sort.Strings(out)
	return out
}

// Key is the canonical single-string form of a set, used as a journal
// index key. Two sets with the same dimensions and values have the same Key.
func (s Set) Key() string { return strings.Join(s.Entries(), "\x1f") }

// Row is the scope-relevant part of a row: its scope column values as
// strings. A column that is NULL is absent from the map.
type Row map[string]string

// Matches reports whether the row is visible to the set under the table's
// configuration: every declared scope column must be present on the row,
// present in the set, and equal.
func Matches(t config.Table, set Set, row Row) bool {
	if t.Unscoped {
		return true
	}
	cols := t.ScopeColumns()
	if len(cols) == 0 {
		return false
	}
	for _, col := range cols {
		want, inSet := set[col]
		have, inRow := row[col]
		if !inSet || !inRow || want != have {
			return false
		}
	}
	return true
}

// EveryoneStamp is the journal stamp of an unscoped table's rows
// ("scopes": false): every token covers it.
const EveryoneStamp = "*"

// Stamp returns the scope entries to record on a journal entry for the row,
// or false when the row has a NULL in a scope column and is therefore
// never deliverable. The entries are the row's own values for the declared
// columns, in canonical form.
func Stamp(t config.Table, row Row) ([]string, bool) {
	if t.Unscoped {
		return []string{EveryoneStamp}, true
	}
	cols := t.ScopeColumns()
	if len(cols) == 0 {
		return nil, false
	}
	out := make([]string, 0, len(cols))
	for _, col := range cols {
		v, ok := row[col]
		if !ok {
			return nil, false
		}
		out = append(out, col+":"+v)
	}
	sort.Strings(out)
	return out, true
}

// Covers reports whether a set satisfies a journal entry's stamped scopes:
// every stamped entry must appear in the set. Dimensions the entry does
// not stamp are not constraints.
func Covers(set Set, stamped []string) bool {
	for _, e := range stamped {
		if e == EveryoneStamp {
			continue
		}
		dim, val, ok := strings.Cut(e, ":")
		if !ok {
			return false
		}
		if set[dim] != val {
			return false
		}
	}
	return len(stamped) > 0
}

// Resolver looks up a parent row's scope for scopeFk tables. Connectors
// implement it with a cached point lookup.
type Resolver interface {
	// ParentScope returns the scope column values of the row in table whose
	// primary key equals key, or false when no such row exists.
	ParentScope(table string, key string) (Row, bool, error)
}

// StampVia resolves a scopeFk child's scopes through its parent: the
// child's foreign-key value is looked up in the parent table, and the
// parent's scope columns are stamped on the child. A child with a NULL
// foreign key, or whose parent is missing, is never deliverable.
func StampVia(cfg *config.Config, child config.Table, row Row, r Resolver) ([]string, bool, error) {
	fkCol, parentName, ok := child.Fk()
	if !ok {
		return nil, false, errors.New("table declares no scopeFk")
	}
	fkVal, ok := row[fkCol]
	if !ok {
		return nil, false, nil
	}
	parent, ok := cfg.Tables[parentName]
	if !ok {
		return nil, false, fmt.Errorf("scopeFk target %q is not configured", parentName)
	}
	prow, found, err := r.ParentScope(parentName, fkVal)
	if err != nil || !found {
		return nil, false, err
	}
	stamped, ok := Stamp(parent, prow)
	return stamped, ok, nil
}

// Filter builds the per-column equality a connector needs for a scoped
// snapshot or a push-side scope check: the declared scope columns and the
// set's values for them. ok is false when the set lacks a dimension the
// table declares, in which case the query would match nothing and should
// not be issued.
func Filter(t config.Table, set Set) (cols []string, vals []string, ok bool) {
	if t.Unscoped {
		return nil, nil, true
	}
	for _, col := range t.ScopeColumns() {
		v, present := set[col]
		if !present {
			return nil, nil, false
		}
		cols = append(cols, col)
		vals = append(vals, v)
	}
	return cols, vals, len(cols) > 0
}
