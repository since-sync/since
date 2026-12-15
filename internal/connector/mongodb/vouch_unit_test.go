package mongodb

import (
	"testing"

	"github.com/since-sync/since/internal/changes"
)

// The facts Vouch reads from the generation documents, under the restart,
// purge and restore timelines of the store conformance suite, which needs
// a MongoDB server.
func TestVouchFacts(t *testing.T) {
	g := func(n, start int64, id string) changes.Generation {
		return changes.Generation{Number: n, ID: id, Start: start}
	}
	for _, c := range []struct {
		name    string
		horizon int64
		top     int64
		gens    []changes.Generation
		gen     string
		pos     int64
		want    string
	}{
		{"restart then purge", 15, 20, []changes.Generation{g(2, 11, "b")}, "a", 10, changes.ReasonPurged},
		{"several restarts then purge", 35, 40, []changes.Generation{g(4, 31, "d")}, "b", 15, changes.ReasonPurged},
		{"purge then restart", 25, 30, []changes.Generation{g(3, 21, "c")}, "b", 20, changes.ReasonPurged},
		{"a known generation", 5, 20, []changes.Generation{g(1, 1, "a"), g(2, 11, "b")}, "a", 10, ""},
		{"a known generation past its range", 0, 20, []changes.Generation{g(1, 1, "a"), g(2, 11, "b")}, "a", 11, changes.ReasonRestored},
		{"a restore after a purge", 15, 20, []changes.Generation{g(2, 11, "b")}, "c", 35, changes.ReasonRestored},
		{"a restore to before the generation existed", 15, 20, []changes.Generation{g(2, 11, "b")}, "c", 21, changes.ReasonRestored},
		{"the restored database purged again", 25, 40, []changes.Generation{g(3, 21, "c2")}, "c", 30, changes.ReasonRestored},
		{"a number repeated by a restore: the id decides", 0, 300, []changes.Generation{g(1, 1, "a"), g(2, 101, "c2")}, "c", 250, changes.ReasonRestored},
		{"a lower later start bounds the range", 0, 300, []changes.Generation{g(1, 1, "a"), g(2, 201, "b"), g(3, 101, "c")}, "a", 150, changes.ReasonRestored},
	} {
		got := vouchFacts("rs/id", c.horizon, c.top, c.gens, c.gen).Reason("rs/id", c.pos)
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	if got := vouchFacts("rs/id", 15, 20, nil, "a").Reason("rs/other", 5); got != changes.ReasonRestored {
		t.Errorf("another identity: %q", got)
	}
}
