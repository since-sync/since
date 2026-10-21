package config

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
)

// hashFormat versions the input of Hash. Changing what Hash covers changes
// it, so every stored hash then differs once, on purpose.
const hashFormat = 1

// Hash is a stable fingerprint of everything that decides the entries in
// since_changes: per table, the synced columns, the scope columns, the
// scopeFk and whether the table is unscoped. The change table keeps it in
// its config_hash row; a different hash at startup means the entries no
// longer match the configuration and must be rebuilt.
//
// tables is the catalog. The synced columns are the catalog's columns
// that are not excluded, so a column added to a table changes the hash
// too (versions cover every synced column). Without a catalog for a table
// (nil, missing, or columns unknown), its exclusion list stands in.
//
// Nothing else in the configuration (conflict strategies, writability,
// auth, limits) enters the hash: changing it needs no rebuild. The output
// depends only on content, never on map order.
func (c *Config) Hash(tables map[string]TableInfo) string {
	type tableHash struct {
		Name     string   `json:"name"`
		Unscoped bool     `json:"unscoped,omitempty"`
		Scopes   []string `json:"scopes,omitempty"`
		ScopeFk  []string `json:"scopeFk,omitempty"`
		Synced   []string `json:"synced,omitempty"`
		Exclude  []string `json:"exclude,omitempty"`
	}
	out := struct {
		Format int         `json:"format"`
		Tables []tableHash `json:"tables"`
	}{Format: hashFormat}
	for _, name := range c.TableNames() {
		t := c.Tables[name]
		h := tableHash{Name: name, Unscoped: t.Unscoped, Scopes: t.ScopeColumns()}
		if col, target, ok := t.Fk(); ok {
			h.ScopeFk = []string{col, target}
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
		out.Tables = append(out.Tables, h)
	}
	b, err := json.Marshal(out)
	if err != nil {
		// Only strings, booleans and an int: Marshal cannot fail.
		panic(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}
