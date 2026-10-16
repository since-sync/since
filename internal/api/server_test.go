package api

import (
	"errors"
	"fmt"
	"testing"

	"github.com/since-sync/since/internal/auth"
)

func TestTokenReason(t *testing.T) {
	// A verdict on the token names the verdict, never the wrapped detail.
	got, ok := tokenReason(fmt.Errorf("%w: got %q", auth.ErrIssuer, "https://elsewhere"))
	if !ok || got != "token issuer does not match" {
		t.Errorf("issuer = %q %v", got, ok)
	}
	// A claim problem says which claim.
	got, _ = tokenReason(fmt.Errorf("%w: exp is required", auth.ErrMalformed))
	if got != "token is malformed: exp is required" {
		t.Errorf("missing exp = %q", got)
	}
	// A server-side failure is reported as the server's, without detail.
	got, ok = tokenReason(fmt.Errorf("jwks: fetching jwks: %w", errors.New("dial tcp: connection refused")))
	if ok || got != "token could not be verified" {
		t.Errorf("fetch failure = %q %v", got, ok)
	}
}
