package changes

import (
	"errors"
	"strings"
	"testing"
)

// ErrNotSetUp is shared by every connector, so its own text names no
// database tool; a connector adds its own instruction with NotSetUp and
// errors.Is still finds the sentinel.
func TestNotSetUpIsConnectorNeutral(t *testing.T) {
	if strings.Contains(ErrNotSetUp.Error(), "psql") || strings.Contains(ErrNotSetUp.Error(), "mongosh") {
		t.Errorf("the shared text names a database tool: %q", ErrNotSetUp)
	}
	err := NotSetUp("run `since setup | psql` as a database administrator")
	if !errors.Is(err, ErrNotSetUp) {
		t.Error("NotSetUp must match ErrNotSetUp")
	}
	if got, want := err.Error(), "changes: the since_changes table is not set up; run `since setup | psql` as a database administrator"; got != want {
		t.Errorf("text = %q, want %q", got, want)
	}
}
