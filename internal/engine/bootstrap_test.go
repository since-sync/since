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
		{Table: "grandchildren", Key: "d", Op: journal.Delete},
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
		{0, false, "ud"},    // nothing read yet; deletes always go
		{0, true, "pud"},    // part way through parents
		{1, false, "pud"},   // parents done, children not started
		{1, true, "pcud"},   // part way through children
		{3, false, "pcgud"}, // snapshot complete
	} {
		if got := keys(passedEntries(entries, plan, tc.idx, tc.partial, 3)); got != tc.want {
			t.Errorf("idx %d partial %v: kept %q, want %q", tc.idx, tc.partial, got, tc.want)
		}
	}
}

func TestBootstrapCursorTellsStartFromEmptyKey(t *testing.T) {
	empty, k := "", "a:b/c"
	for _, last := range []*string{nil, &empty, &k} {
		c := encodeBootstrap("e.t", 7, 2, last)
		epoch, j, idx, got, err := parseBootstrap(c)
		if err != nil || epoch != "e.t" || j != 7 || idx != 2 {
			t.Fatalf("%s: %v %v %v %v", c, epoch, j, idx, err)
		}
		switch {
		case last == nil && got != nil, last != nil && (got == nil || *got != *last):
			t.Errorf("%s: decoded %v, want %v", c, got, last)
		}
	}
}
