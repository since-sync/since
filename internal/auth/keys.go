package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

// KeySource supplies verification keys by kid.
type KeySource interface {
	// Key returns the key for kid suitable for the algorithm kind, or an
	// error wrapping ErrUnknownKey. An empty kid is allowed when the set
	// holds exactly one key of that kind.
	Key(kid string, kind keyKind) (any, error)
}

// JWKS is a JSON Web Key Set, parsed. It implements KeySource.
type JWKS struct {
	keys   map[string]any // kid → *rsa.PublicKey | *ecdsa.PublicKey
	byKind map[keyKind][]any
}

// ParseJWKS parses a key set document. Only public keys of use "sig" (or
// no use) with kty RSA or EC are kept; other entries are ignored.
func ParseJWKS(doc []byte) (*JWKS, error) {
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal(doc, &set); err != nil {
		return nil, fmt.Errorf("jwks: %w", err)
	}
	j := &JWKS{keys: map[string]any{}, byKind: map[keyKind][]any{}}
	for _, raw := range set.Keys {
		var k struct {
			Kty string `json:"kty"`
			Kid string `json:"kid"`
			Use string `json:"use"`
			N   string `json:"n"`
			E   string `json:"e"`
			Crv string `json:"crv"`
			X   string `json:"x"`
			Y   string `json:"y"`
		}
		if err := json.Unmarshal(raw, &k); err != nil {
			continue
		}
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		var pub any
		var kind keyKind
		switch k.Kty {
		case "RSA":
			n, err1 := b64(k.N)
			e, err2 := b64(k.E)
			if err1 != nil || err2 != nil || len(n) == 0 || len(e) == 0 {
				continue
			}
			pub = &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: int(new(big.Int).SetBytes(e).Int64())}
			kind = kindRSA
		case "EC":
			curve, ok := curveFor(k.Crv)
			if !ok {
				continue
			}
			x, err1 := b64(k.X)
			y, err2 := b64(k.Y)
			if err1 != nil || err2 != nil {
				continue
			}
			pk := &ecdsa.PublicKey{Curve: curve, X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}
			if !curve.IsOnCurve(pk.X, pk.Y) {
				continue
			}
			pub = pk
			kind = kindEC
		default:
			continue
		}
		if k.Kid != "" {
			j.keys[k.Kid] = pub
		}
		j.byKind[kind] = append(j.byKind[kind], pub)
	}
	if len(j.byKind) == 0 {
		return nil, errors.New("jwks: no usable RSA or EC signing keys")
	}
	return j, nil
}

// Key implements KeySource.
func (j *JWKS) Key(kid string, kind keyKind) (any, error) {
	if kid != "" {
		k, ok := j.keys[kid]
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnknownKey, kid)
		}
		return k, nil
	}
	if ks := j.byKind[kind]; len(ks) == 1 {
		return ks[0], nil
	}
	return nil, fmt.Errorf("%w: token has no kid and the set holds %d candidate keys", ErrUnknownKey, len(j.byKind[kind]))
}

// Secret is a KeySource for HS* tokens: one shared secret, any kid.
type Secret []byte

// Key implements KeySource.
func (s Secret) Key(_ string, kind keyKind) (any, error) {
	if kind != kindHMAC {
		return nil, fmt.Errorf("%w: a shared secret only verifies HS* tokens", ErrAlgorithm)
	}
	return []byte(s), nil
}

// Remote fetches a JWKS from a URL and caches it. An unknown kid triggers
// one refresh (keys rotate), rate-limited so a flood of bad tokens cannot
// hammer the issuer. It implements KeySource.
type Remote struct {
	URL    string
	Client *http.Client
	// TTL bounds how long a fetched set is reused. Default 1h.
	TTL time.Duration
	// MinRefresh bounds how often an unknown kid may trigger a refetch.
	// Default 30s.
	MinRefresh time.Duration

	mu        sync.Mutex
	set       *JWKS
	fetchedAt time.Time
	lastMiss  time.Time
}

// Key implements KeySource.
func (r *Remote) Key(kid string, kind keyKind) (any, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.set == nil || time.Since(r.fetchedAt) > r.ttl() {
		if err := r.refreshLocked(); err != nil && r.set == nil {
			return nil, err
		}
	}
	k, err := r.set.Key(kid, kind)
	if errors.Is(err, ErrUnknownKey) && time.Since(r.lastMiss) > r.minRefresh() {
		r.lastMiss = time.Now()
		if rerr := r.refreshLocked(); rerr == nil {
			return r.set.Key(kid, kind)
		}
	}
	return k, err
}

// Prime fetches the set once, so startup fails fast on a bad URL.
func (r *Remote) Prime(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refreshLocked()
}

func (r *Remote) refreshLocked() error {
	client := r.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Get(r.URL)
	if err != nil {
		return fmt.Errorf("fetching jwks: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("fetching jwks: %s returned %s", r.URL, resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("fetching jwks: %w", err)
	}
	set, err := ParseJWKS(body)
	if err != nil {
		return err
	}
	r.set, r.fetchedAt = set, time.Now()
	return nil
}

func (r *Remote) ttl() time.Duration {
	if r.TTL > 0 {
		return r.TTL
	}
	return time.Hour
}

func (r *Remote) minRefresh() time.Duration {
	if r.MinRefresh > 0 {
		return r.MinRefresh
	}
	return 30 * time.Second
}

// KeysFromConfig builds the KeySource the auth config describes: an inline
// key set when the value is a JSON document, a shared secret when it is
// "hs256:" followed by base64 or a plain string, otherwise a URL to fetch.
func KeysFromConfig(jwks string) (KeySource, error) {
	s := strings.TrimSpace(jwks)
	switch {
	case strings.HasPrefix(s, "{"):
		return ParseJWKS([]byte(s))
	case strings.HasPrefix(s, "hs256:"), strings.HasPrefix(s, "secret:"):
		_, v, _ := strings.Cut(s, ":")
		if b, err := base64.StdEncoding.DecodeString(v); err == nil && len(b) >= 32 {
			return Secret(b), nil
		}
		if len(v) < 32 {
			return nil, errors.New("shared secret must be at least 32 bytes")
		}
		return Secret(v), nil
	case strings.HasPrefix(s, "http://"), strings.HasPrefix(s, "https://"):
		return &Remote{URL: s}, nil
	}
	return nil, fmt.Errorf("auth.jwks: expected a URL, an inline key set, or secret:<value>")
}
