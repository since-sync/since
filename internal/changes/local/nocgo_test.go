//go:build !cgo

package local

import (
	"context"
	"errors"
	"testing"
)

// Without cgo the journal cannot open and says why in plain words.
func TestOpenWithoutCGO(t *testing.T) {
	_, err := Open(context.Background(), t.TempDir()+"/j.db", nil, Options{})
	if !errors.Is(err, ErrNoCGO) {
		t.Fatalf("Open = %v, want ErrNoCGO", err)
	}
}
