package config

import "testing"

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

func TestHashStable(t *testing.T) {
	a := hashConfig().Hash(hashCatalog())
	for range 20 {
		if b := hashConfig().Hash(hashCatalog()); b != a {
			t.Fatalf("hash changed between runs: %s then %s", a, b)
		}
	}
	if len(a) != 32 {
		t.Fatalf("hash %q: want 32 hex digits", a)
	}
}

func TestHashCovers(t *testing.T) {
	base := hashConfig().Hash(hashCatalog())
	cases := map[string]func(*Config, map[string]TableInfo){
		"scope column added": func(c *Config, _ map[string]TableInfo) {
			c.Tables["sites"].Scopes["region"] = true
		},
		"scopeFk target": func(c *Config, _ map[string]TableInfo) {
			c.Tables["employees"] = Table{ScopeFk: map[string]string{"site_id": "statuses"}, Exclude: []string{"ssn"}}
		},
		"exclusion removed": func(c *Config, _ map[string]TableInfo) {
			c.Tables["employees"] = Table{ScopeFk: map[string]string{"site_id": "sites"}}
		},
		"column added in the database": func(_ *Config, cat map[string]TableInfo) {
			cat["statuses"].Columns["color"] = Column{}
		},
		"unscoped": func(c *Config, _ map[string]TableInfo) {
			c.Tables["statuses"] = Table{Scopes: map[string]bool{"tenant_id": true}}
		},
		"table added": func(c *Config, _ map[string]TableInfo) {
			c.Tables["units"] = Table{Unscoped: true}
		},
	}
	for name, change := range cases {
		c, cat := hashConfig(), hashCatalog()
		change(c, cat)
		if c.Hash(cat) == base {
			t.Errorf("%s: hash did not change", name)
		}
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
	if got := c.Hash(hashCatalog()); got != base {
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
	if c2.Hash(cat) != c3.Hash(cat0) {
		t.Fatalf("an excluded column changed the hash")
	}
}
