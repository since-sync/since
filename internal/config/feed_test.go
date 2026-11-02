package config

import (
	"strings"
	"testing"
)

const feedBase = `{
  "auth": { "issuer": "https://a.example.com", "jwks": "https://a.example.com/jwks.json" },
  "tables": { "employees": { "scopes": { "tenant_id": true } } }%s
}`

func TestFeedDefaultsAndValidation(t *testing.T) {
	cfg, err := Parse([]byte(strings.Replace(feedBase, "%s", "", 1)), Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Feed.Publication != "since_pub" || cfg.Feed.Slot != "since" {
		t.Errorf("defaults = %+v", cfg.Feed)
	}
	cfg, err = Parse([]byte(strings.Replace(feedBase, "%s", `, "feed": { "publication": "my_pub", "slot": "since_prod" }`, 1)), Resolver{})
	if err != nil || cfg.Feed.Publication != "my_pub" || cfg.Feed.Slot != "since_prod" {
		t.Errorf("explicit = %+v %v", cfg.Feed, err)
	}
	for _, c := range []struct{ feed, want string }{
		{`, "feed": { "slot": "Since-Prod" }`, `feed.slot: "Since-Prod" is not a Postgres identifier; use lowercase letters, digits and underscores`},
		{`, "feed": { "publication": "" }`, `feed.publication: "" is not a Postgres identifier`},
		{`, "feed": { "slit": "x" }`, `feed: unknown field "slit" (did you mean "slot"?)`},
	} {
		_, err := Parse([]byte(strings.Replace(feedBase, "%s", c.feed, 1)), Resolver{})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: want %q, got %v", c.feed, c.want, err)
		}
	}
}

func TestFeedMaxBackoffSeconds(t *testing.T) {
	cfg, err := Parse([]byte(strings.Replace(feedBase, "%s", "", 1)), Resolver{})
	if err != nil || cfg.Feed.MaxBackoffSeconds != 30 {
		t.Errorf("default = %+v %v", cfg.Feed, err)
	}
	cfg, err = Parse([]byte(strings.Replace(feedBase, "%s", `, "feed": { "maxBackoffSeconds": 5 }`, 1)), Resolver{})
	if err != nil || cfg.Feed.MaxBackoffSeconds != 5 {
		t.Errorf("explicit = %+v %v", cfg.Feed, err)
	}
	for _, c := range []struct{ feed, want string }{
		{`, "feed": { "maxBackoffSeconds": 0 }`, "feed.maxBackoffSeconds: 0 is not allowed; omit it for the default (30)"},
		{`, "feed": { "maxBackoffSeconds": -2 }`, "feed.maxBackoffSeconds: -2 is not allowed; omit it for the default (30)"},
		{`, "feed": { "maxBackoffSeconds": 99999 }`, "feed.maxBackoffSeconds: must be from 1 to 3600 seconds"},
	} {
		_, err := Parse([]byte(strings.Replace(feedBase, "%s", c.feed, 1)), Resolver{})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: want %q, got %v", c.feed, c.want, err)
		}
	}
}
