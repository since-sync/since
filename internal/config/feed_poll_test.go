package config

import (
	"strings"
	"testing"
)

// The SQL Server feed keys: their defaults, their bounds and the flag that
// says the file named maxAwaitMillis (which SQL Server ignores).
func TestFeedPollKeys(t *testing.T) {
	cfg, err := Parse([]byte(strings.Replace(feedBase, "%s", "", 1)), Resolver{})
	if err != nil || cfg.Feed.PollSeconds != 1 || cfg.Feed.PollSnapshotSeconds != 60 || cfg.Feed.KillHungWriter || cfg.Feed.MaxAwaitSet {
		t.Errorf("defaults = %+v %v", cfg.Feed, err)
	}
	cfg, err = Parse([]byte(strings.Replace(feedBase, "%s", `, "feed": { "pollSeconds": 5, "pollSnapshotSeconds": 120, "killHungWriter": true, "maxAwaitMillis": 100 }`, 1)), Resolver{})
	if err != nil || cfg.Feed.PollSeconds != 5 || cfg.Feed.PollSnapshotSeconds != 120 || !cfg.Feed.KillHungWriter || !cfg.Feed.MaxAwaitSet {
		t.Errorf("explicit = %+v %v", cfg.Feed, err)
	}
	for _, c := range []struct{ feed, want string }{
		{`, "feed": { "pollSeconds": 61 }`, "feed.pollSeconds: must be from 1 to 60 seconds, got 61"},
		{`, "feed": { "pollSeconds": -1 }`, "feed.pollSeconds: must be from 1 to 60 seconds, got -1"},
		{`, "feed": { "pollSnapshotSeconds": 3601 }`, "feed.pollSnapshotSeconds: must be from 1 to 3600 seconds, got 3601"},
		{`, "feed": { "pollSecond": 2 }`, `feed: unknown field "pollSecond" (did you mean "pollSeconds"?)`},
	} {
		_, err := Parse([]byte(strings.Replace(feedBase, "%s", c.feed, 1)), Resolver{})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: want %q, got %v", c.feed, c.want, err)
		}
	}
}
