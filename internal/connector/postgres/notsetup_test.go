package postgres

import (
	"errors"
	"testing"

	"github.com/since-sync/since/internal/changes"
)

// The text Postgres users see for a since_changes that is not set up is
// the one released in v0.1.0.
func TestNotSetUpTextIsUnchanged(t *testing.T) {
	if !errors.Is(errNotSetUp, changes.ErrNotSetUp) {
		t.Fatal("errNotSetUp must match changes.ErrNotSetUp")
	}
	want := "changes: the since_changes table is not set up; run `since setup | psql` as a database administrator"
	if got := errNotSetUp.Error(); got != want {
		t.Errorf("text = %q, want %q", got, want)
	}
}
