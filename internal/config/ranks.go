package config

import "sort"

// FKRanks gives every configured table its depth in the foreign-key graph
// between configured tables: 0 for a table that references none of them,
// one more than its deepest parent otherwise. Edges come from scopeFk and
// from the foreign keys the database declares. A cycle (two tables that
// reference each other) leaves its tables at the depth reached so far,
// which keeps the order of the request among them.
func (cfg *Config) FKRanks(tables map[string]TableInfo) map[string]int {
	parents := cfg.parentSets(tables)
	rank := map[string]int{}
	visiting := map[string]bool{}
	var depth func(string) int
	depth = func(t string) int {
		if r, ok := rank[t]; ok {
			return r
		}
		if visiting[t] {
			return 0
		}
		visiting[t] = true
		d := 0
		for parent := range parents[t] {
			if pd := depth(parent) + 1; pd > d {
				d = pd
			}
		}
		visiting[t] = false
		rank[t] = d
		return d
	}
	for name := range cfg.Tables {
		depth(name)
	}
	return rank
}

// Parents lists, per configured table, the configured tables it references
// (through scopeFk or a declared foreign key), sorted. It is the schema
// the order of every page comes from.
func (cfg *Config) Parents(tables map[string]TableInfo) map[string][]string {
	out := map[string][]string{}
	for child, set := range cfg.parentSets(tables) {
		for p := range set {
			out[child] = append(out[child], p)
		}
		sort.Strings(out[child])
	}
	return out
}

func (cfg *Config) parentSets(tables map[string]TableInfo) map[string]map[string]bool {
	parents := map[string]map[string]bool{}
	add := func(child, parent string) {
		if child == parent {
			return
		}
		if _, ok := cfg.Tables[parent]; !ok {
			return
		}
		if parents[child] == nil {
			parents[child] = map[string]bool{}
		}
		parents[child][parent] = true
	}
	for name, t := range cfg.Tables {
		if _, parent, ok := t.Fk(); ok {
			add(name, parent)
		}
		for _, fk := range tables[name].ForeignKeys {
			add(name, fk.TargetTable)
		}
	}
	return parents
}

// ApplyBefore orders two changes the way a device can apply them under
// foreign-key constraints: every delete before every upsert, deletes of
// children before their parents, upserts of parents before their children.
// Changes it does not order (same table, or same rank) keep their order.
func ApplyBefore(aDelete bool, aRank int, bDelete bool, bRank int) bool {
	if aDelete != bDelete {
		return aDelete
	}
	if aDelete {
		return aRank > bRank
	}
	return aRank < bRank
}
