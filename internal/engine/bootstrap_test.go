package engine

import (
	"testing"

	"github.com/since-sync/since/internal/journal"
)

func TestPassedEntries(t *testing.T) {
	plan := map[string]int{"parents": 0, "children": 1, "grandchildren": 2}
	entries := []journal.Change{
		{Table: "parents", Key: "p"}, {Table: "children", Key: "c"},
		{Table: "grandchildren", Key: "g"}, {Table: "unplanned", Key: "u"},
	}
	keys := func(cs []journal.Change) string {
		s := ""
		for _, c := range cs {
			s += c.Key
		}
		return s
	}
	for _, tc := range []struct {
		idx     int
		partial bool
		want    string
	}{
		{0, false, "u"},    // nothing read yet
		{0, true, "pu"},    // part way through parents
		{1, false, "pu"},   // parents done, children not started
		{1, true, "pcu"},   // part way through children
		{3, false, "pcgu"}, // snapshot complete
	} {
		if got := keys(passedEntries(entries, plan, tc.idx, tc.partial, 3)); got != tc.want {
			t.Errorf("idx %d partial %v: kept %q, want %q", tc.idx, tc.partial, got, tc.want)
		}
	}
}
