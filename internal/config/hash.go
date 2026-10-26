package config

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
)

// hashFormat versions the input of Hash. Changing what Hash covers changes
// it, so every stored hash then differs once, on purpose.
const hashFormat = 2

// Hash is a stable fingerprint, per table, of everything that decides the
// table's entries in since_changes: its synced columns, its scope columns,
// its scopeFk and whether it is unscoped, plus the same scope settings of
// every table its scopeFk chain passes through (a child takes its scope
// from its parent, so a parent's scope change moves the child's entries
// too). The change table keeps the map in its config_hash row; a table
// whose hash differs at startup no longer matches the configuration and
// must be rebuilt, and the others need nothing.
//
// tables is the catalog. The synced columns are the catalog's columns
// that are not excluded, so a column added to a table changes its hash
// too (versions cover every synced column). Without a catalog for a table
// (nil, missing, or columns unknown), its exclusion list stands in.
//
// A parent's own synced columns do not enter its children's hashes: a
// child's entry holds the parent's scope, never its values.
//
// Nothing else in the configuration (conflict strategies, writability,
// auth, limits) enters the hash: changing it needs no rebuild. The output
// depends only on content, never on map order.
func (c *Config) Hash(tables map[string]TableInfo) map[string]string {
	type scopeHash struct {
		Name     string   `json:"name"`
		Unscoped bool     `json:"unscoped,omitempty"`
		Scopes   []string `json:"scopes,omitempty"`
		ScopeFk  []string `json:"scopeFk,omitempty"`
	}
	scopeOf := func(name string) scopeHash {
		t := c.Tables[name]
		h := scopeHash{Name: name, Unscoped: t.Unscoped, Scopes: t.ScopeColumns()}
		if col, target, ok := t.Fk(); ok {
			h.ScopeFk = []string{col, target}
		}
		return h
	}
	type tableHash struct {
		Format  int         `json:"format"`
		Scope   scopeHash   `json:"scope"`
		Chain   []scopeHash `json:"chain,omitempty"`
		Synced  []string    `json:"synced,omitempty"`
		Exclude []string    `json:"exclude,omitempty"`
	}
	out := make(map[string]string, len(c.Tables))
	for _, name := range c.TableNames() {
		t := c.Tables[name]
		h := tableHash{Format: hashFormat, Scope: scopeOf(name)}
		seen := map[string]bool{name: true}
		for cur := t; ; {
			_, target, ok := cur.Fk()
			if !ok || seen[target] {
				break
			}
			seen[target] = true
			h.Chain = append(h.Chain, scopeOf(target))
			cur = c.Tables[target]
		}
		if info, ok := tables[name]; ok && !info.ColumnsUnknown && len(info.Columns) > 0 {
			for col := range info.Columns {
				if !t.Excluded(col) {
					h.Synced = append(h.Synced, col)
				}
			}
			sort.Strings(h.Synced)
		} else {
			h.Exclude = append(append([]string{}, t.Exclude...), t.inheritedExclude...)
			sort.Strings(h.Exclude)
		}
		b, err := json.Marshal(h)
		if err != nil {
			// Only strings, booleans and an int: Marshal cannot fail.
			panic(err)
		}
		sum := sha256.Sum256(b)
		out[name] = hex.EncodeToString(sum[:16])
	}
	return out
}

// ChangedTables lists, sorted, the tables of now whose hash is not the
// stored one (a table without a stored hash counts as changed), and
// separately the tables that were stored but are no longer configured.
// stored nil means the old single-hash form, or none: every table has
// changed.
func ChangedTables(stored, now map[string]string) (changed, removed []string) {
	for name, h := range now {
		if old, ok := stored[name]; !ok || old != h {
			changed = append(changed, name)
		}
	}
	for name := range stored {
		if _, ok := now[name]; !ok {
			removed = append(removed, name)
		}
	}
	sort.Strings(changed)
	sort.Strings(removed)
	return changed, removed
}
