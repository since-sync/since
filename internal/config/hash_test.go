package config

import (
	"slices"
	"testing"
)

func hashConfig() *Config {
	return &Config{Tables: map[string]Table{
		"sites":     {Scopes: map[string]bool{"tenant_id": true, "site_id": true}},
		"employees": {ScopeFk: map[string]string{"site_id": "sites"}, Exclude: []string{"ssn"}},
		"statuses":  {Unscoped: true},
	}}
}

func hashCatalog() map[string]TableInfo {
	cols := func(names ...string) map[string]Column {
		m := map[string]Column{}
		for _, n := range names {
			m[n] = Column{}
		}
		return m
	}
	return map[string]TableInfo{
		"sites":     {Columns: cols("id", "tenant_id", "site_id", "name")},
		"employees": {Columns: cols("id", "site_id", "name", "ssn")},
		"statuses":  {Columns: cols("id", "label")},
	}
}

func hashEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func TestHashStable(t *testing.T) {
	a := hashConfig().Hash(hashCatalog())
	for range 20 {
		if b := hashConfig().Hash(hashCatalog()); !hashEqual(a, b) {
			t.Fatalf("hash changed between runs: %v then %v", a, b)
		}
	}
	if len(a) != 3 {
		t.Fatalf("hashes %v: want one per table", a)
	}
	for name, h := range a {
		if len(h) != 32 {
			t.Fatalf("hash of %s %q: want 32 hex digits", name, h)
		}
	}
}

// changed lists the tables whose hash differs between two configurations.
func changed(a, b map[string]string) []string {
	got, _ := ChangedTables(a, b)
	return got
}

func TestHashCovers(t *testing.T) {
	base := hashConfig().Hash(hashCatalog())
	cases := map[string]struct {
		change func(*Config, map[string]TableInfo)
		want   []string
	}{
		"scope column added: the parent and its scopeFk child": {func(c *Config, _ map[string]TableInfo) {
			c.Tables["sites"].Scopes["region"] = true
		}, []string{"employees", "sites"}},
		"scopeFk target": {func(c *Config, _ map[string]TableInfo) {
			c.Tables["employees"] = Table{ScopeFk: map[string]string{"site_id": "statuses"}, Exclude: []string{"ssn"}}
		}, []string{"employees"}},
		"exclusion removed": {func(c *Config, _ map[string]TableInfo) {
			c.Tables["employees"] = Table{ScopeFk: map[string]string{"site_id": "sites"}}
		}, []string{"employees"}},
		"column added in the database": {func(_ *Config, cat map[string]TableInfo) {
			cat["statuses"].Columns["color"] = Column{}
		}, []string{"statuses"}},
		"unscoped": {func(c *Config, _ map[string]TableInfo) {
			c.Tables["statuses"] = Table{Scopes: map[string]bool{"tenant_id": true}}
		}, []string{"statuses"}},
		"table added": {func(c *Config, _ map[string]TableInfo) {
			c.Tables["units"] = Table{Unscoped: true}
		}, []string{"units"}},
	}
	for name, tc := range cases {
		c, cat := hashConfig(), hashCatalog()
		tc.change(c, cat)
		if got := changed(base, c.Hash(cat)); !slices.Equal(got, tc.want) {
			t.Errorf("%s: changed tables %v, want %v", name, got, tc.want)
		}
	}
}

// Excluding a column of a child changes the child alone; a parent's synced
// columns never enter its children's hashes.
func TestHashSyncedColumnsStayWithTheirTable(t *testing.T) {
	base := hashConfig().Hash(hashCatalog())
	c := hashConfig()
	c.Tables["sites"] = Table{Scopes: map[string]bool{"tenant_id": true, "site_id": true}, Exclude: []string{"name"}}
	if got := changed(base, c.Hash(hashCatalog())); !slices.Equal(got, []string{"sites"}) {
		t.Errorf("excluding a parent column changed %v, want sites alone", got)
	}
}

// A scopeFk chain passes scope settings down every level.
func TestHashChainIsTransitive(t *testing.T) {
	cfg := func(region bool) *Config {
		scopes := map[string]bool{"tenant_id": true}
		if region {
			scopes["region"] = true
		}
		return &Config{Tables: map[string]Table{
			"a": {Scopes: scopes},
			"b": {ScopeFk: map[string]string{"a_id": "a"}},
			"c": {ScopeFk: map[string]string{"b_id": "b"}},
			"d": {Unscoped: true},
		}}
	}
	if got := changed(cfg(true).Hash(nil), cfg(false).Hash(nil)); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("changed %v, want a, b and c", got)
	}
}

func TestChangedTables(t *testing.T) {
	now := map[string]string{"a": "1", "b": "2", "c": "3"}
	got, removed := ChangedTables(map[string]string{"a": "1", "b": "x", "gone": "9"}, now)
	if !slices.Equal(got, []string{"b", "c"}) || !slices.Equal(removed, []string{"gone"}) {
		t.Errorf("changed %v removed %v", got, removed)
	}
	// The old single-hash form reads as no table hashes: everything changed.
	if got, _ := ChangedTables(nil, now); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("nil stored: changed %v", got)
	}
}

func TestHashIgnores(t *testing.T) {
	base := hashConfig().Hash(hashCatalog())
	c := hashConfig()
	no := false
	tb := c.Tables["sites"]
	tb.Writable = &no
	tb.Resolution = Resolution{Strategy: "client"}
	c.Tables["sites"] = tb
	c.Mode = ModePullPush
	if got := c.Hash(hashCatalog()); !hashEqual(got, base) {
		t.Fatalf("strategy, writability or mode changed the hash")
	}
	// An excluded column added in the database is not synced.
	cat := hashCatalog()
	cat["employees"].Columns["ssn2"] = Column{}
	c2 := hashConfig()
	c2.Tables["employees"] = Table{ScopeFk: map[string]string{"site_id": "sites"}, Exclude: []string{"ssn", "ssn2"}}
	cat0 := hashCatalog()
	c3 := hashConfig()
	c3.Tables["employees"] = Table{ScopeFk: map[string]string{"site_id": "sites"}, Exclude: []string{"ssn", "ssn2"}}
	if !hashEqual(c2.Hash(cat), c3.Hash(cat0)) {
		t.Fatalf("an excluded column changed the hash")
	}
}
