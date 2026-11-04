package engine

import (
	"context"
	"fmt"
	"testing"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/version"
)

// staleReader fails every Fetch as a read whose snapshot fell out of the
// database's history window does.
type staleReader struct{ *memReader }

func (r staleReader) Fetch(context.Context, string, []string) ([]connector.Row, error) {
	return nil, fmt.Errorf("find: %w", changes.ErrSnapshotTooOld)
}

// A pull whose snapshot is too old to read is answered as a waiting page:
// no changes, the same cursor, more, and Retry-After; the cursor stays
// inside its group as far as the device can tell (docs/design/mongodb.md
// 6.1).
func TestPullSnapshotTooOldIsAWaitingPage(t *testing.T) {
	w := newWorld(t)
	keys := []string{k7}
	w.row("employees", "e1", emp(7))
	w.entry("employees", "e1", k7, false)
	first := w.pull(keys, "", 0)
	w.row("employees", "e2", version.Row{"tenant_id": "42", "site_id": "7"})
	w.entry("employees", "e2", k7, false)

	w.p.reader = staleReader{w.reader}
	for _, cursor := range []string{"", first.Cursor} {
		res := w.pull(keys, cursor, 0)
		if len(res.Changes) != 0 || res.Cursor != cursor || !res.More || res.RetryAfter != w.p.RetryAfter {
			t.Errorf("cursor %q: %+v, want a waiting page", cursor, res)
		}
		if cursor != "" && !res.OpenGroup {
			t.Errorf("cursor %q: a waiting page for an unread snapshot must not close a group", cursor)
		}
		if res.TotalPages != nil {
			t.Errorf("cursor %q: totalPages on a waiting page", cursor)
		}
	}
}
