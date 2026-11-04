package mongodb

import (
	"strings"
	"testing"
	"time"
)

// feed.maxAwaitMillis and feed.statusSeconds reach the feed (design 10.1).
func TestFeedTimingComesFromTheConfiguration(t *testing.T) {
	cat, cfg := load(t, goodSource(), cfgSrc)
	f := NewFeed(cat, cfg, nil)
	if f.MaxAwait != 500*time.Millisecond || f.StatusInterval != 10*time.Second {
		t.Errorf("defaults: MaxAwait %v, StatusInterval %v", f.MaxAwait, f.StatusInterval)
	}
	cat, cfg = load(t, goodSource(), strings.Replace(cfgSrc, `"mode": "pull-push",`, `"mode": "pull-push", "feed": { "maxAwaitMillis": 120, "statusSeconds": 3 },`, 1))
	f = NewFeed(cat, cfg, nil)
	if f.MaxAwait != 120*time.Millisecond || f.StatusInterval != 3*time.Second {
		t.Errorf("configured: MaxAwait %v, StatusInterval %v", f.MaxAwait, f.StatusInterval)
	}
}
