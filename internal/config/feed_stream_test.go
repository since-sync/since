package config

import (
	"strings"
	"testing"
)

func TestFeedStreamKeys(t *testing.T) {
	cfg, err := Parse([]byte(strings.Replace(feedBase, "%s", "", 1)), Resolver{})
	if err != nil || cfg.Feed.MaxAwaitMillis != 500 || cfg.Feed.StatusSeconds != 10 {
		t.Errorf("defaults = %+v %v", cfg.Feed, err)
	}
	if cfg.Feed.PublicationSet || cfg.Feed.SlotSet || cfg.Push.LockTimeoutSet {
		t.Errorf("nothing was set, yet %+v %+v", cfg.Feed, cfg.Push)
	}
	cfg, err = Parse([]byte(strings.Replace(feedBase, "%s", `, "feed": { "maxAwaitMillis": 50, "statusSeconds": 3, "slot": "s" }, "push": { "lockTimeoutSeconds": 4 }`, 1)), Resolver{})
	if err != nil || cfg.Feed.MaxAwaitMillis != 50 || cfg.Feed.StatusSeconds != 3 {
		t.Errorf("explicit = %+v %v", cfg.Feed, err)
	}
	if cfg.Feed.PublicationSet || !cfg.Feed.SlotSet || !cfg.Push.LockTimeoutSet {
		t.Errorf("set flags = %+v %+v", cfg.Feed, cfg.Push)
	}
	if cfg, err = Parse([]byte(strings.Replace(feedBase, "%s", `, "feed": { "maxAwaitMillis": 10000 }`, 1)), Resolver{}); err != nil || cfg.Feed.MaxAwaitMillis != 10000 {
		t.Errorf("upper bound = %+v %v", cfg.Feed, err)
	}
	for _, c := range []struct{ feed, want string }{
		{`, "feed": { "maxAwaitMillis": 49 }`, "feed.maxAwaitMillis: must be from 50 to 10000 milliseconds, got 49"},
		{`, "feed": { "maxAwaitMillis": 10001 }`, "feed.maxAwaitMillis: must be from 50 to 10000 milliseconds, got 10001"},
		{`, "feed": { "maxAwaitMillis": -1 }`, "feed.maxAwaitMillis: must be from 50 to 10000 milliseconds, got -1"},
		{`, "feed": { "statusSeconds": -1 }`, "feed.statusSeconds: must be from 1 to 3600 seconds, got -1"},
		{`, "feed": { "statusSeconds": 3601 }`, "feed.statusSeconds: must be from 1 to 3600 seconds, got 3601"},
		{`, "feed": { "maxAwaitMilis": 100 }`, `feed: unknown field "maxAwaitMilis" (did you mean "maxAwaitMillis"?)`},
	} {
		_, err := Parse([]byte(strings.Replace(feedBase, "%s", c.feed, 1)), Resolver{})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: want %q, got %v", c.feed, c.want, err)
		}
	}
}
