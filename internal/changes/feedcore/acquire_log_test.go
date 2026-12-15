package feedcore

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
)

// genStore hands out one lease at a fixed generation, refusing the first
// `refuse` attempts, and lists the generations before it.
type genStore struct {
	changes.Store
	gen    int64
	refuse int
	tries  int
}

func (s *genStore) Acquire(context.Context, string, time.Duration) (changes.Lease, bool, error) {
	s.tries++
	if s.tries <= s.refuse {
		return changes.Lease{}, false, nil
	}
	return changes.Lease{Owner: "me", Generation: s.gen, GenerationID: "id-new"}, true, nil
}

func (s *genStore) Generations(context.Context) ([]changes.Generation, error) {
	var out []changes.Generation
	for n := int64(1); n <= s.gen; n++ {
		out = append(out, changes.Generation{Number: n, ID: "id-" + string(rune('0'+n))})
	}
	return out, nil
}

// The "writer lease acquired" line names the generation this one follows
// and a true cause, also for a process that has held none of its own.
func TestAcquireLogsRealPreviousGeneration(t *testing.T) {
	cases := []struct {
		name   string
		gen    int64
		refuse int
		prev   string
		cause  string
	}{
		{"first start", 1, 0, `"previous generation"=0`, "cause=first_acquire"},
		{"restart over generation 3", 4, 0, `"previous generation"=3`, "cause=restart"},
		{"takeover after waiting", 4, 2, `"previous generation"=3`, "cause=takeover"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var buf bytes.Buffer
			log := slog.New(slog.NewTextHandler(&buf, nil))
			side := &Side{store: &genStore{gen: c.gen, refuse: c.refuse}, owner: "me", lease: time.Hour, renew: time.Millisecond, txLimit: time.Hour, log: log}
			if _, err := side.Acquire(context.Background()); err != nil {
				t.Fatal(err)
			}
			line := buf.String()
			if i := strings.Index(line, "writer lease acquired"); i < 0 {
				t.Fatalf("no acquired line: %s", line)
			}
			if !strings.Contains(line, c.prev) || !strings.Contains(line, c.cause) {
				t.Errorf("want %s and %s in %s", c.prev, c.cause, line)
			}
			if c.gen > 1 && !strings.Contains(line, `"previous generation id"=id-3`) {
				t.Errorf("previous generation id missing: %s", line)
			}
		})
	}
}
