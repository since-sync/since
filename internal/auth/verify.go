// Package auth verifies JWTs against a registered issuer and extracts the
// caller's scope set from the configured claim.
//
// A token is a signed JWS, not an encrypted document: its payload is
// readable by anyone holding it, and what verification proves is that the
// issuer wrote it and nobody changed it. Verification is signature first,
// then issuer and expiry, and only then is the payload trusted. Supported
// algorithms are RS256, RS384, RS512, ES256, ES384, ES512 (public keys from
// the issuer's JWKS) and HS256/HS384/HS512 (a shared secret the operator
// supplies through a secret reference).
//
// Deployments that encrypt claim values can set scopeCipher: the scope
// claim is then AES-256-GCM ciphertext of the JSON array, decrypted with a
// key the server holds. A decryption failure rejects the token like a bad
// signature.
package auth

import (
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/since-sync/since/internal/scope"
)

// Errors returned by Verify. Callers map all of them to 401; the
// distinctions are for logs and tests.
var (
	ErrMalformed    = errors.New("token is malformed")
	ErrAlgorithm    = errors.New("token algorithm is not allowed")
	ErrUnknownKey   = errors.New("token key id is not in the key set")
	ErrSignature    = errors.New("token signature is invalid")
	ErrIssuer       = errors.New("token issuer does not match")
	ErrAudience     = errors.New("token audience does not match")
	ErrExpired      = errors.New("token has expired")
	ErrNotYetValid  = errors.New("token is not yet valid")
	ErrScopeMissing = errors.New("token has no scope claim")
	ErrScopeInvalid = errors.New("token scope claim is invalid")
	ErrScopeCipher  = errors.New("token scope claim could not be decrypted")
)

// Claims is what Verify returns: the identity Since cares about.
type Claims struct {
	Subject   string
	Issuer    string
	ExpiresAt time.Time
	Scope     scope.Set
	// Device is the DeviceClaim's value, when the verifier has one
	// configured and the token carries it. Signed, so trusted.
	Device string
	// Raw holds every claim for callers that need more (logging the sub,
	// a tenant name for metrics). Never written to the database.
	Raw map[string]any
}

// Verifier checks tokens for one issuer.
type Verifier struct {
	issuer     string
	keys       KeySource
	scopeClaim string
	ciphers    []cipher.AEAD // the current key first, then the previous ones
	// DeviceClaim, when set, names the claim read into Claims.Device.
	DeviceClaim string
	// Audience, when set, must appear in the token's aud claim.
	Audience string
	// Leeway tolerates clock skew on exp and nbf. Default 60s.
	Leeway time.Duration
	// Now is overridable for tests.
	Now func() time.Time
}

// New builds a Verifier. keys supplies verification keys by kid; cipherKey
// is nil for plain scope claims or a 32-byte AES-256 key for scopeCipher.
// previous are older scopeCipher keys that still decrypt a claim; they are
// ignored without a cipherKey.
func New(issuer, scopeClaim string, keys KeySource, cipherKey []byte, previous ...[]byte) (*Verifier, error) {
	v := &Verifier{issuer: issuer, keys: keys, scopeClaim: scopeClaim, Leeway: 60 * time.Second, Now: time.Now}
	if cipherKey != nil {
		for i, k := range append([][]byte{cipherKey}, previous...) {
			if len(k) != 32 {
				return nil, fmt.Errorf("scopeCipher key %d must be 32 bytes (AES-256), got %d", i+1, len(k))
			}
			block, err := aes.NewCipher(k)
			if err != nil {
				return nil, err
			}
			gcm, err := cipher.NewGCM(block)
			if err != nil {
				return nil, err
			}
			v.ciphers = append(v.ciphers, gcm)
		}
	}
	return v, nil
}

// Verify checks the token and returns its claims.
func (v *Verifier) Verify(token string) (*Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, ErrMalformed
	}
	headerJSON, err := b64(parts[0])
	if err != nil {
		return nil, ErrMalformed
	}
	payloadJSON, err := b64(parts[1])
	if err != nil {
		return nil, ErrMalformed
	}
	sig, err := b64(parts[2])
	if err != nil {
		return nil, ErrMalformed
	}

	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
		Typ string `json:"typ"`
	}
	if err := json.Unmarshal(headerJSON, &header); err != nil {
		return nil, ErrMalformed
	}
	alg, ok := algorithms[header.Alg]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrAlgorithm, header.Alg)
	}

	key, err := v.keys.Key(header.Kid, alg.kind)
	if err != nil {
		return nil, err
	}
	signed := []byte(parts[0] + "." + parts[1])
	if err := alg.verify(key, signed, sig); err != nil {
		return nil, ErrSignature
	}

	// The signature holds; now the payload may be read.
	var raw map[string]any
	if err := json.Unmarshal(payloadJSON, &raw); err != nil {
		return nil, ErrMalformed
	}
	c := &Claims{Raw: raw}
	c.Issuer, _ = raw["iss"].(string)
	c.Subject, _ = raw["sub"].(string)
	if v.DeviceClaim != "" {
		switch d := raw[v.DeviceClaim].(type) {
		case string:
			c.Device = d
		case float64:
			c.Device = strconv.FormatFloat(d, 'f', -1, 64)
		}
	}
	if c.Issuer != v.issuer {
		return nil, fmt.Errorf("%w: got %q", ErrIssuer, c.Issuer)
	}
	if v.Audience != "" && !hasAudience(raw["aud"], v.Audience) {
		return nil, ErrAudience
	}
	now := v.Now()
	exp, ok := numericDate(raw["exp"])
	if !ok {
		return nil, fmt.Errorf("%w: exp is required", ErrMalformed)
	}
	c.ExpiresAt = exp
	if now.After(exp.Add(v.Leeway)) {
		return nil, ErrExpired
	}
	if nbf, ok := numericDate(raw["nbf"]); ok && now.Add(v.Leeway).Before(nbf) {
		return nil, ErrNotYetValid
	}

	entries, err := v.scopeEntries(raw[v.scopeClaim])
	if err != nil {
		return nil, err
	}
	c.Scope, err = scope.Parse(entries)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrScopeInvalid, err)
	}
	if len(c.Scope) == 0 {
		return nil, ErrScopeMissing
	}
	return c, nil
}

// scopeEntries turns the claim value into the string array, decrypting
// first when a cipher is configured. The plain form is a JSON array of
// strings; a single string is accepted as a one-entry array for issuers
// that cannot emit arrays. The ciphered form is base64url(nonce || ct).
func (v *Verifier) scopeEntries(value any) ([]string, error) {
	if value == nil {
		return nil, ErrScopeMissing
	}
	if len(v.ciphers) > 0 {
		s, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("%w: ciphered scope must be a string", ErrScopeInvalid)
		}
		blob, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
		if err != nil {
			blob, err = base64.StdEncoding.DecodeString(s)
			if err != nil {
				return nil, ErrScopeCipher
			}
		}
		var plain []byte
		opened := false
		for _, c := range v.ciphers {
			ns := c.NonceSize()
			if len(blob) < ns+c.Overhead() {
				continue
			}
			if plain, err = c.Open(nil, blob[:ns], blob[ns:], nil); err == nil {
				opened = true
				break
			}
		}
		if !opened {
			return nil, ErrScopeCipher
		}
		var decoded any
		if err := json.Unmarshal(plain, &decoded); err != nil {
			return nil, fmt.Errorf("%w: decrypted scope is not JSON", ErrScopeInvalid)
		}
		value = decoded
	}
	switch x := value.(type) {
	case string:
		return []string{x}, nil
	case []any:
		out := make([]string, 0, len(x))
		for _, e := range x {
			s, ok := e.(string)
			if !ok {
				return nil, fmt.Errorf("%w: entries must be strings", ErrScopeInvalid)
			}
			out = append(out, s)
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: expected an array of strings", ErrScopeInvalid)
}

// Peek reads the subject and expiry from a token's payload without
// checking anything. The values are whatever the sender wrote, so they only
// ever label a log line; they never decide access. ok is false when the
// token has no readable payload.
func Peek(token string) (sub string, exp time.Time, ok bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", time.Time{}, false
	}
	payload, err := b64(parts[1])
	if err != nil {
		return "", time.Time{}, false
	}
	var raw map[string]any
	if err := json.Unmarshal(payload, &raw); err != nil {
		return "", time.Time{}, false
	}
	sub, _ = raw["sub"].(string)
	exp, _ = numericDate(raw["exp"])
	return sub, exp, true
}

// Seal is the issuer side of scopeCipher, for tests and for issuers written
// in Go: it encrypts the JSON array with a fresh nonce and returns the
// base64url claim value.
func Seal(key []byte, entries []string, nonce []byte) (string, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	if len(nonce) != gcm.NonceSize() {
		return "", fmt.Errorf("nonce must be %d bytes", gcm.NonceSize())
	}
	plain, _ := json.Marshal(entries)
	ct := gcm.Seal(nil, nonce, plain, nil)
	return base64.RawURLEncoding.EncodeToString(append(append([]byte{}, nonce...), ct...)), nil
}

// ---- algorithms ----

type keyKind int

const (
	kindRSA keyKind = iota + 1
	kindEC
	kindHMAC
)

type algorithm struct {
	kind   keyKind
	hash   crypto.Hash
	verify func(key any, signed, sig []byte) error
}

var algorithms = map[string]algorithm{
	"RS256": {kindRSA, crypto.SHA256, verifyRSA(crypto.SHA256)},
	"RS384": {kindRSA, crypto.SHA384, verifyRSA(crypto.SHA384)},
	"RS512": {kindRSA, crypto.SHA512, verifyRSA(crypto.SHA512)},
	"ES256": {kindEC, crypto.SHA256, verifyEC(crypto.SHA256, 32)},
	"ES384": {kindEC, crypto.SHA384, verifyEC(crypto.SHA384, 48)},
	"ES512": {kindEC, crypto.SHA512, verifyEC(crypto.SHA512, 66)},
	"HS256": {kindHMAC, crypto.SHA256, verifyHMAC(crypto.SHA256)},
	"HS384": {kindHMAC, crypto.SHA384, verifyHMAC(crypto.SHA384)},
	"HS512": {kindHMAC, crypto.SHA512, verifyHMAC(crypto.SHA512)},
}

func digest(h crypto.Hash, data []byte) []byte {
	switch h {
	case crypto.SHA256:
		d := sha256.Sum256(data)
		return d[:]
	case crypto.SHA384:
		d := sha512.Sum384(data)
		return d[:]
	default:
		d := sha512.Sum512(data)
		return d[:]
	}
}

func verifyRSA(h crypto.Hash) func(any, []byte, []byte) error {
	return func(key any, signed, sig []byte) error {
		pub, ok := key.(*rsa.PublicKey)
		if !ok {
			return ErrSignature
		}
		return rsa.VerifyPKCS1v15(pub, h, digest(h, signed), sig)
	}
}

func verifyEC(h crypto.Hash, size int) func(any, []byte, []byte) error {
	return func(key any, signed, sig []byte) error {
		pub, ok := key.(*ecdsa.PublicKey)
		if !ok || len(sig) != 2*size {
			return ErrSignature
		}
		r := new(big.Int).SetBytes(sig[:size])
		s := new(big.Int).SetBytes(sig[size:])
		if !ecdsa.Verify(pub, digest(h, signed), r, s) {
			return ErrSignature
		}
		return nil
	}
}

func verifyHMAC(h crypto.Hash) func(any, []byte, []byte) error {
	return func(key any, signed, sig []byte) error {
		secret, ok := key.([]byte)
		if !ok {
			return ErrSignature
		}
		var mac []byte
		switch h {
		case crypto.SHA256:
			m := hmac.New(sha256.New, secret)
			m.Write(signed)
			mac = m.Sum(nil)
		case crypto.SHA384:
			m := hmac.New(sha512.New384, secret)
			m.Write(signed)
			mac = m.Sum(nil)
		default:
			m := hmac.New(sha512.New, secret)
			m.Write(signed)
			mac = m.Sum(nil)
		}
		if subtle.ConstantTimeCompare(mac, sig) != 1 {
			return ErrSignature
		}
		return nil
	}
}

// ---- helpers ----

func b64(s string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
}

func numericDate(v any) (time.Time, bool) {
	switch n := v.(type) {
	case float64:
		return time.Unix(int64(n), 0), true
	case json.Number:
		f, err := n.Float64()
		if err != nil {
			return time.Time{}, false
		}
		return time.Unix(int64(f), 0), true
	}
	return time.Time{}, false
}

// curveFor maps a JWK "crv" to a curve.
func curveFor(crv string) (elliptic.Curve, bool) {
	switch crv {
	case "P-256":
		return elliptic.P256(), true
	case "P-384":
		return elliptic.P384(), true
	case "P-521":
		return elliptic.P521(), true
	}
	return nil, false
}

// hasAudience reports whether an aud claim (a string, or an array of
// strings) names want.
func hasAudience(aud any, want string) bool {
	switch a := aud.(type) {
	case string:
		return a == want
	case []any:
		for _, x := range a {
			if s, ok := x.(string); ok && s == want {
				return true
			}
		}
	}
	return false
}
