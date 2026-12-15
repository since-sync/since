package changes

import "testing"

func TestVouchFactsReason(t *testing.T) {
	// Generations 3 (21..30) and 4 (31..) recorded, 1 and 2 purged; the
	// counter at 40, the horizon at 25.
	base := VouchFacts{Identity: "db", Horizon: 25, Counter: 40, Oldest: 21, HasOldest: true}
	gen3 := base
	gen3.Known, gen3.Later, gen3.HasLater = true, 31, true
	gen4 := base
	gen4.Known = true
	for _, c := range []struct {
		name     string
		f        VouchFacts
		identity string
		pos      int64
		want     string
	}{
		{"another database", gen4, "other", 35, ReasonRestored},
		{"another database, unknown generation", base, "other", 5, ReasonRestored},
		{"known, vouched", gen4, "db", 35, ""},
		{"known, at the horizon", gen3, "db", 25, ""},
		{"known, below the horizon", gen3, "db", 24, ReasonPurged},
		{"known, past its range", gen3, "db", 31, ReasonRestored},
		{"known, past the counter", gen4, "db", 41, ReasonRestored},
		{"unknown, inside a purged generation", base, "db", 20, ReasonPurged},
		{"unknown, the first purged position", base, "db", 1, ReasonPurged},
		{"unknown, inside a recorded generation", base, "db", 21, ReasonRestored},
		{"unknown, past the counter", base, "db", 41, ReasonRestored},
		{"unknown, below the oldest but not below the horizon", VouchFacts{Identity: "db", Horizon: 10, Counter: 40, Oldest: 21, HasOldest: true}, "db", 15, ReasonRestored},
		{"unknown, nothing purged", VouchFacts{Identity: "db", Horizon: 0, Counter: 40, Oldest: 1, HasOldest: true}, "db", 5, ReasonRestored},
		{"unknown, no generation recorded", VouchFacts{Identity: "db", Horizon: 25, Counter: 40}, "db", 5, ReasonRestored},
	} {
		if got := c.f.Reason(c.identity, c.pos); got != c.want {
			t.Errorf("%s: Reason(%q, %d) = %q, want %q", c.name, c.identity, c.pos, got, c.want)
		}
	}
}
