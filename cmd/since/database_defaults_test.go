package main

import (
	"fmt"
	"testing"

	"github.com/since-sync/since/internal/config"
)

// push.maxConcurrent defaults from the MongoDB driver's pool size minus
// two, not from connections.write; a value in the file always wins.
func TestApplyDatabaseDefaults(t *testing.T) {
	parse := func(push string) *config.Config {
		t.Helper()
		cfg, err := config.Parse([]byte(fmt.Sprintf(`{
  "mode": "pull-push",
  "auth": { "issuer": "https://a.example.com", "jwks": "https://a.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": { "employees": { "scopes": { "tenant_id": true } } }%s
}`, push)), config.Resolver{})
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	mongo := func(params map[string]string) *config.Database {
		return &config.Database{Type: config.MongoDB, Params: params}
	}
	for _, c := range []struct {
		name string
		push string
		db   *config.Database
		want int
	}{
		{"mongodb default pool", "", mongo(nil), 98},
		{"mongodb pool from the URL", "", mongo(map[string]string{"maxPoolSize": "20"}), 18},
		{"mongodb tiny pool", "", mongo(map[string]string{"maxPoolSize": "2"}), 1},
		{"mongodb value in the file wins", `, "push": { "maxConcurrent": 5 }`, mongo(nil), 5},
		{"postgres keeps connections.write minus 2", "", &config.Database{Type: config.Postgres}, 8},
		{"no database", "", nil, 8},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := parse(c.push)
			applyDatabaseDefaults(cfg, c.db)
			if cfg.Push.MaxConcurrent != c.want {
				t.Errorf("maxConcurrent = %d, want %d", cfg.Push.MaxConcurrent, c.want)
			}
		})
	}
}
