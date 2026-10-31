package config

import (
	"strings"
	"testing"
)

func TestDiskDefaultsAndThreshold(t *testing.T) {
	cfg := mustParse(t, minimal)
	if cfg.Disk.LowPercent != 5 || cfg.Disk.LowBytes != 1<<30 {
		t.Fatalf("defaults = %+v", cfg.Disk)
	}
	// The smaller of 5% and 1 GiB: a 10 GiB disk is judged by its share, a
	// 100 GiB one by the byte count.
	const gib = 1 << 30
	for _, c := range []struct{ total, want uint64 }{{10 * gib, gib / 2}, {20 * gib, gib}, {100 * gib, gib}} {
		if got := cfg.Disk.LowThreshold(c.total); got != c.want {
			t.Errorf("threshold of %d GiB = %d, want %d", c.total/gib, got, c.want)
		}
	}
	custom := mustParse(t, changesSrc(`, "disk": { "lowPercent": 20, "lowBytes": 5000000000 }`))
	if got := custom.Disk.LowThreshold(10 * gib); got != 2*gib {
		t.Errorf("custom threshold = %d", got)
	}
}

func TestDiskRejectsBadValues(t *testing.T) {
	for src, want := range map[string]string{
		`, "disk": { "lowPercent": 0 }`:   "disk.lowPercent: 0 is not allowed",
		`, "disk": { "lowBytes": -5 }`:    "disk.lowBytes: -5 is not allowed",
		`, "disk": { "lowPercent": 101 }`: "disk.lowPercent",
		`, "disk": { "lowPercnt": 4 }`:    `unknown field "lowPercnt"`,
	} {
		_, err := Parse([]byte(changesSrc(src)), Resolver{})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", src, err, want)
		}
	}
}
