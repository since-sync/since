package mongodb

import (
	"errors"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/changes"
)

func TestNotSetUpTextNamesMongosh(t *testing.T) {
	if !errors.Is(errNotSetUp, changes.ErrNotSetUp) {
		t.Fatal("errNotSetUp must match changes.ErrNotSetUp")
	}
	got := errNotSetUp.Error()
	if !strings.Contains(got, "mongosh") || strings.Contains(got, "psql") {
		t.Errorf("text = %q", got)
	}
}
