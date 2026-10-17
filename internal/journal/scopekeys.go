package journal

import (
	"sort"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/scope"
)

// ScopeKeysFor returns the distinct scope keys a token's set can satisfy
// under the configuration: for each table, the key its entries carry when
// the set has every dimension the table declares. A scopeFk table carries
// its parent's key. The result is what Store.After filters on, so a
// site-scoped token receives both site-scoped and tenant-only entries.
func ScopeKeysFor(cfg *config.Config, set scope.Set) []string {
	seen := map[string]bool{}
	for _, name := range cfg.TableNames() {
		t := cfg.Tables[name]
		if _, parent, ok := t.Fk(); ok {
			t = cfg.Tables[parent]
		}
		if t.Unscoped {
			seen[scope.EveryoneStamp] = true
			continue
		}
		cols, vals, ok := scope.Filter(t, set)
		if !ok {
			continue
		}
		stamped := make([]string, len(cols))
		for i := range cols {
			stamped[i] = cols[i] + ":" + vals[i]
		}
		sort.Strings(stamped)
		seen[ScopeKey(stamped)] = true
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
