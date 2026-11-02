package auth

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// ---- a tiny issuer for tests ----

type issuer struct {
	rsaKey *rsa.PrivateKey
	ecKey  *ecdsa.PrivateKey
	secret []byte
}

func newIssuer(t *testing.T) *issuer {
	t.Helper()
	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ek, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &issuer{rsaKey: rk, ecKey: ek, secret: []byte("0123456789abcdef0123456789abcdef")}
}

func (i *issuer) jwks() []byte {
	enc := func(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
	doc := map[string]any{"keys": []any{
		map[string]any{"kty": "RSA", "kid": "rsa1", "use": "sig", "n": enc(i.rsaKey.N.Bytes()), "e": enc(big.NewInt(int64(i.rsaKey.E)).Bytes())},
		map[string]any{"kty": "EC", "kid": "ec1", "crv": "P-256", "x": enc(pad(i.ecKey.X, 32)), "y": enc(pad(i.ecKey.Y, 32))},
		map[string]any{"kty": "RSA", "kid": "enc1", "use": "enc", "n": enc(i.rsaKey.N.Bytes()), "e": "AQAB"},
	}}
	b, _ := json.Marshal(doc)
	return b
}

func pad(x *big.Int, n int) []byte {
	b := x.Bytes()
	if len(b) >= n {
		return b
	}
	return append(make([]byte, n-len(b)), b...)
}

func (i *issuer) sign(t *testing.T, alg, kid string, claims map[string]any) string {
	t.Helper()
	h, _ := json.Marshal(map[string]string{"alg": alg, "kid": kid, "typ": "JWT"})
	p, _ := json.Marshal(claims)
	enc := base64.RawURLEncoding.EncodeToString
	signed := enc(h) + "." + enc(p)
	d := sha256.Sum256([]byte(signed))
	var sig []byte
	switch alg {
	case "RS256":
		s, err := rsa.SignPKCS1v15(rand.Reader, i.rsaKey, crypto.SHA256, d[:])
		if err != nil {
			t.Fatal(err)
		}
		sig = s
	case "ES256":
		r, s, err := ecdsa.Sign(rand.Reader, i.ecKey, d[:])
		if err != nil {
			t.Fatal(err)
		}
		sig = append(pad(r, 32), pad(s, 32)...)
	case "HS256":
		m := hmac.New(sha256.New, i.secret)
		m.Write([]byte(signed))
		sig = m.Sum(nil)
	case "none":
		sig = nil
	}
	return signed + "." + enc(sig)
}

func baseClaims(scope any) map[string]any {
	return map[string]any{
		"iss":   "https://auth.example.com",
		"sub":   "user-1",
		"exp":   time.Now().Add(time.Hour).Unix(),
		"scope": scope,
	}
}

func newVerifier(t *testing.T, i *issuer) *Verifier {
	t.Helper()
	keys, err := ParseJWKS(i.jwks())
	if err != nil {
		t.Fatal(err)
	}
	v, err := New("https://auth.example.com", "scope", keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// ---- tests ----

func TestVerifyRSAAndEC(t *testing.T) {
	i := newIssuer(t)
	v := newVerifier(t, i)
	for _, tc := range []struct{ alg, kid string }{{"RS256", "rsa1"}, {"ES256", "ec1"}} {
		c, err := v.Verify(i.sign(t, tc.alg, tc.kid, baseClaims([]string{"tenant:42", "site:7"})))
		if err != nil {
			t.Fatalf("%s: %v", tc.alg, err)
		}
		if c.Subject != "user-1" || c.Scope["tenant"] != "42" || c.Scope["site"] != "7" {
			t.Errorf("%s: claims = %+v", tc.alg, c)
		}
	}
}

func TestVerifyHMAC(t *testing.T) {
	i := newIssuer(t)
	v, _ := New("https://auth.example.com", "scope", Secret(i.secret), nil)
	if _, err := v.Verify(i.sign(t, "HS256", "", baseClaims([]string{"tenant:42"}))); err != nil {
		t.Fatal(err)
	}
	// An HS token must never verify against a JWKS of public keys (the
	// classic key-confusion attack), and vice versa.
	pub := newVerifier(t, i)
	if _, err := pub.Verify(i.sign(t, "HS256", "rsa1", baseClaims([]string{"tenant:42"}))); err == nil {
		t.Error("HS256 token verified against a public-key set")
	}
	if _, err := v.Verify(i.sign(t, "RS256", "rsa1", baseClaims([]string{"tenant:42"}))); err == nil {
		t.Error("RS256 token verified against a shared secret")
	}
}

func TestRejects(t *testing.T) {
	i := newIssuer(t)
	v := newVerifier(t, i)
	other := newIssuer(t)
	good := baseClaims([]string{"tenant:42"})

	expired := baseClaims([]string{"tenant:42"})
	expired["exp"] = time.Now().Add(-2 * time.Minute).Unix()
	future := baseClaims([]string{"tenant:42"})
	future["nbf"] = time.Now().Add(10 * time.Minute).Unix()
	wrongIss := baseClaims([]string{"tenant:42"})
	wrongIss["iss"] = "https://evil.example.com"
	noExp := map[string]any{"iss": "https://auth.example.com", "scope": []string{"tenant:42"}}

	tampered := i.sign(t, "RS256", "rsa1", good)
	parts := strings.Split(tampered, ".")
	p, _ := json.Marshal(baseClaims([]string{"tenant:1"}))
	tampered = parts[0] + "." + base64.RawURLEncoding.EncodeToString(p) + "." + parts[2]

	cases := []struct {
		name  string
		token string
		want  error
	}{
		{"alg none", i.sign(t, "none", "", good), ErrAlgorithm},
		{"unknown kid", i.sign(t, "RS256", "nope", good), ErrUnknownKey},
		{"enc-use key is not for signing", i.sign(t, "RS256", "enc1", good), ErrUnknownKey},
		{"other issuer's key", other.sign(t, "RS256", "rsa1", good), ErrSignature},
		{"tampered payload", tampered, ErrSignature},
		{"expired", i.sign(t, "RS256", "rsa1", expired), ErrExpired},
		{"not yet valid", i.sign(t, "RS256", "rsa1", future), ErrNotYetValid},
		{"wrong issuer", i.sign(t, "RS256", "rsa1", wrongIss), ErrIssuer},
		{"no exp", i.sign(t, "RS256", "rsa1", noExp), ErrMalformed},
		{"no scope", i.sign(t, "RS256", "rsa1", map[string]any{"iss": "https://auth.example.com", "exp": time.Now().Add(time.Hour).Unix()}), ErrScopeMissing},
		{"two values one dimension", i.sign(t, "RS256", "rsa1", baseClaims([]string{"site:7", "site:8"})), ErrScopeInvalid},
		{"scope not strings", i.sign(t, "RS256", "rsa1", baseClaims([]any{1, 2})), ErrScopeInvalid},
		{"garbage", "a.b", ErrMalformed},
	}
	for _, tc := range cases {
		_, err := v.Verify(tc.token)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestLeeway(t *testing.T) {
	i := newIssuer(t)
	v := newVerifier(t, i)
	c := baseClaims([]string{"tenant:42"})
	c["exp"] = time.Now().Add(-30 * time.Second).Unix() // within 60s leeway
	if _, err := v.Verify(i.sign(t, "RS256", "rsa1", c)); err != nil {
		t.Errorf("30s past exp should pass with default leeway: %v", err)
	}
	v.Leeway = 0
	if _, err := v.Verify(i.sign(t, "RS256", "rsa1", c)); !errors.Is(err, ErrExpired) {
		t.Errorf("with no leeway it should fail: %v", err)
	}
}

func TestScopeAsSingleString(t *testing.T) {
	i := newIssuer(t)
	v := newVerifier(t, i)
	c, err := v.Verify(i.sign(t, "RS256", "rsa1", baseClaims("tenant:42")))
	if err != nil || c.Scope["tenant"] != "42" {
		t.Errorf("single-string scope: %v %v", c, err)
	}
}

func TestScopeCipher(t *testing.T) {
	i := newIssuer(t)
	keys, _ := ParseJWKS(i.jwks())
	key := make([]byte, 32)
	rand.Read(key)
	nonce := make([]byte, 12)
	rand.Read(nonce)

	sealed, err := Seal(key, []string{"tenant:42", "site:7"}, nonce)
	if err != nil {
		t.Fatal(err)
	}
	v, err := New("https://auth.example.com", "scope", keys, key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := v.Verify(i.sign(t, "RS256", "rsa1", baseClaims(sealed)))
	if err != nil || c.Scope["site"] != "7" {
		t.Fatalf("ciphered scope: %v %v", c, err)
	}

	// Wrong key → rejected like a bad signature.
	otherKey := make([]byte, 32)
	rand.Read(otherKey)
	v2, _ := New("https://auth.example.com", "scope", keys, otherKey)
	if _, err := v2.Verify(i.sign(t, "RS256", "rsa1", baseClaims(sealed))); !errors.Is(err, ErrScopeCipher) {
		t.Errorf("wrong key: got %v", err)
	}
	// Plain array when a cipher is configured → rejected (no partial trust).
	if _, err := v.Verify(i.sign(t, "RS256", "rsa1", baseClaims([]string{"tenant:42"}))); err == nil {
		t.Error("plain scope must be rejected when scopeCipher is configured")
	}
	// Tampered ciphertext → rejected.
	bad := []byte(sealed)
	mid := len(bad) / 2
	if bad[mid] == 'A' {
		bad[mid] = 'B'
	} else {
		bad[mid] = 'A'
	}
	if _, err := v.Verify(i.sign(t, "RS256", "rsa1", baseClaims(string(bad)))); !errors.Is(err, ErrScopeCipher) {
		t.Errorf("tampered ciphertext: got %v", err)
	}
	if _, err := New("x", "scope", keys, []byte("short")); err == nil {
		t.Error("a non-32-byte key must be refused")
	}
}

func TestRemoteJWKS(t *testing.T) {
	i := newIssuer(t)
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Write(i.jwks())
	}))
	defer srv.Close()

	remote := &Remote{URL: srv.URL, MinRefresh: time.Hour}
	v, _ := New("https://auth.example.com", "scope", remote, nil)
	for n := 0; n < 3; n++ {
		if _, err := v.Verify(i.sign(t, "RS256", "rsa1", baseClaims([]string{"tenant:42"}))); err != nil {
			t.Fatal(err)
		}
	}
	if hits != 1 {
		t.Errorf("expected one fetch for three verifications, got %d", hits)
	}
	// Unknown kid triggers exactly one refresh within MinRefresh.
	v.Verify(i.sign(t, "RS256", "rotated", baseClaims([]string{"tenant:42"})))
	v.Verify(i.sign(t, "RS256", "rotated", baseClaims([]string{"tenant:42"})))
	if hits != 2 {
		t.Errorf("expected one refresh on unknown kid, got %d fetches", hits)
	}
}

func TestKeysFromConfig(t *testing.T) {
	i := newIssuer(t)
	if _, err := KeysFromConfig(string(i.jwks())); err != nil {
		t.Errorf("inline: %v", err)
	}
	if ks, err := KeysFromConfig("https://auth.example.com/jwks"); err != nil || ks.(*Remote).URL == "" {
		t.Errorf("url: %v", err)
	}
	if _, err := KeysFromConfig("secret:0123456789abcdef0123456789abcdef"); err != nil {
		t.Errorf("secret: %v", err)
	}
	// A hex secret is also valid base64; it must still be used as written.
	hex := "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	ks, err := KeysFromConfig("secret:" + hex)
	if err != nil {
		t.Fatalf("hex secret: %v", err)
	}
	hexIssuer := &issuer{secret: []byte(hex)}
	v, _ := New("https://auth.example.com", "scope", ks, nil)
	if _, err := v.Verify(hexIssuer.sign(t, "HS256", "", baseClaims([]string{"tenant:42"}))); err != nil {
		t.Errorf("token signed with the hex string as written: %v", err)
	}
	if _, err := KeysFromConfig("secret:short"); err == nil {
		t.Error("short secret should be refused")
	}
	if _, err := KeysFromConfig("ftp://x"); err == nil {
		t.Error("unknown form should be refused")
	}
}

func TestDeviceClaim(t *testing.T) {
	i := newIssuer(t)
	v := newVerifier(t, i)
	withDevice := baseClaims([]string{"tenant:42"})
	withDevice["did"] = "tablet-7"

	// Not configured: the claim is ignored.
	c, err := v.Verify(i.sign(t, "RS256", "rsa1", withDevice))
	if err != nil || c.Device != "" {
		t.Fatalf("unconfigured device claim = %q %v", c.Device, err)
	}

	v.DeviceClaim = "did"
	if c, _ := v.Verify(i.sign(t, "RS256", "rsa1", withDevice)); c.Device != "tablet-7" {
		t.Errorf("string device claim = %q", c.Device)
	}
	numeric := baseClaims([]string{"tenant:42"})
	numeric["did"] = 4021
	if c, _ := v.Verify(i.sign(t, "RS256", "rsa1", numeric)); c.Device != "4021" {
		t.Errorf("numeric device claim = %q", c.Device)
	}
	// Absent from the token: empty, and the token is still valid. The
	// device claim labels; it never decides access.
	if c, err := v.Verify(i.sign(t, "RS256", "rsa1", baseClaims([]string{"tenant:42"}))); err != nil || c.Device != "" {
		t.Errorf("token without the device claim = %q %v", c.Device, err)
	}
}

func TestAudience(t *testing.T) {
	i := newIssuer(t)
	ks, _ := KeysFromConfig(string(i.jwks()))
	v, _ := New("https://auth.example.com", "scope", ks, nil)
	with := func(aud any) string {
		c := baseClaims([]string{"tenant:42"})
		if aud != nil {
			c["aud"] = aud
		}
		return i.sign(t, "RS256", "rsa1", c)
	}
	// Without an audience configured, aud is not checked.
	if _, err := v.Verify(with("other-app")); err != nil {
		t.Errorf("no audience configured: %v", err)
	}
	v.Audience = "since"
	for _, ok := range []any{"since", []any{"web", "since"}} {
		if _, err := v.Verify(with(ok)); err != nil {
			t.Errorf("aud %v: %v", ok, err)
		}
	}
	for _, bad := range []any{"other-app", []any{"web"}, nil, 42.0} {
		if _, err := v.Verify(with(bad)); !errors.Is(err, ErrAudience) {
			t.Errorf("aud %v: got %v, want ErrAudience", bad, err)
		}
	}
}

func TestScopeCipherRotation(t *testing.T) {
	i := newIssuer(t)
	keys, _ := ParseJWKS(i.jwks())
	keyA, keyB := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	nonce := make([]byte, 12)
	rand.Read(nonce)
	sealedA, _ := Seal(keyA, []string{"tenant:42"}, nonce)
	sealedB, _ := Seal(keyB, []string{"tenant:43"}, nonce)
	token := func(s string) string { return i.sign(t, "RS256", "rsa1", baseClaims(s)) }

	rotated, err := New("https://auth.example.com", "scope", keys, keyB, keyA)
	if err != nil {
		t.Fatal(err)
	}
	if c, err := rotated.Verify(token(sealedA)); err != nil || c.Scope["tenant"] != "42" {
		t.Errorf("claim sealed with the previous key: %v %v", c, err)
	}
	if c, err := rotated.Verify(token(sealedB)); err != nil || c.Scope["tenant"] != "43" {
		t.Errorf("claim sealed with the current key: %v %v", c, err)
	}
	// Once the old key is removed, its claims are refused.
	dropped, _ := New("https://auth.example.com", "scope", keys, keyB)
	if _, err := dropped.Verify(token(sealedA)); !errors.Is(err, ErrScopeCipher) {
		t.Errorf("claim sealed with a removed key: %v", err)
	}
	// A short previous key is refused.
	if _, err := New("x", "scope", keys, keyB, []byte("short")); err == nil {
		t.Error("a non-32-byte previous key must be refused")
	}
}
