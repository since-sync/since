package api

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"net/http/httptest"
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

func TestNewOpensCursorsOfPreviousKeys(t *testing.T) {
	enc := func(b byte) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32)) }
	build := func(key string, previous ...string) *Server {
		cfg := &config.Config{}
		cfg.Auth.ScopeCipher = &config.ScopeCipher{Alg: "aes-256-gcm", Key: key, PreviousKeys: previous}
		return New(cfg, nil, nil, nil, nil)
	}
	cur := changes.Cursor{Identity: "7", Generation: "0123456789abcdef", Pos: 5, Scope: "tenant:42", Fingerprint: "f"}
	before := build(enc(1)).cursors.Encode(cur)

	rotated := build(enc(2), enc(1))
	if got, err := rotated.cursors.Decode(before); err != nil || got != cur {
		t.Fatalf("cursor sealed before rotation: %+v %v", got, err)
	}
	after := rotated.cursors.Encode(cur)
	if _, err := build(enc(1)).cursors.Decode(after); err == nil {
		t.Error("a cursor sealed after rotation opened with only the old key")
	}
	if _, err := build(enc(2)).cursors.Decode(before); err == nil {
		t.Error("a cursor sealed with a removed key still opened")
	}
}

// A pull is counted by the protocol its client sends: none, or anything
// that is not a number, is protocol 2; a newer one counts as this
// server's.
func TestClientProtocol(t *testing.T) {
	for header, want := range map[string]string{"": "2", "x": "2", "1": "2", "2": "2", "3": "3", " 3 ": "3", "9": "3"} {
		r := httptest.NewRequest("GET", "/sync/pull", nil)
		if header != "" {
			r.Header.Set("Since-Protocol", header)
		}
		if got := clientProtocol(r); got != want {
			t.Errorf("Since-Protocol %q: %s, want %s", header, got, want)
		}
	}
}
