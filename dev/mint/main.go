// Command mint is a development helper: it creates an RSA signing key and
// a JWKS on first run, then prints a JWT carrying the given scopes. It
// exists so the acceptance run has an issuer without standing one up.
package main

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type scopes []string

func (s *scopes) String() string     { return strings.Join(*s, ",") }
func (s *scopes) Set(v string) error { *s = append(*s, v); return nil }

func main() {
	dir := flag.String("dir", "dev/supabase", "directory holding key.pem and jwks.json")
	issuer := flag.String("issuer", "https://since.dev", "iss claim")
	sub := flag.String("sub", "dev", "sub claim")
	ttl := flag.Duration("ttl", 24*time.Hour, "token lifetime")
	var sc scopes
	flag.Var(&sc, "scope", "dimension:value, repeatable")
	flag.Parse()
	if len(sc) == 0 {
		fmt.Fprintln(os.Stderr, "mint: at least one -scope is required")
		os.Exit(2)
	}
	key, err := loadOrCreate(*dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mint:", err)
		os.Exit(1)
	}
	enc := base64.RawURLEncoding.EncodeToString
	h, _ := json.Marshal(map[string]string{"alg": "RS256", "kid": "dev"})
	p, _ := json.Marshal(map[string]any{"iss": *issuer, "sub": *sub, "exp": time.Now().Add(*ttl).Unix(), "scope": []string(sc)})
	signed := enc(h) + "." + enc(p)
	d := sha256.Sum256([]byte(signed))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, d[:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "mint:", err)
		os.Exit(1)
	}
	fmt.Println(signed + "." + enc(sig))
}

func loadOrCreate(dir string) (*rsa.PrivateKey, error) {
	pemPath := filepath.Join(dir, "key.pem")
	if b, err := os.ReadFile(pemPath); err == nil {
		block, _ := pem.Decode(b)
		if block == nil {
			return nil, fmt.Errorf("%s is not PEM", pemPath)
		}
		return x509.ParsePKCS1PrivateKey(block.Bytes)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(pemPath, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0o600); err != nil {
		return nil, err
	}
	enc := base64.RawURLEncoding.EncodeToString
	jwks, _ := json.MarshalIndent(map[string]any{"keys": []any{map[string]any{
		"kty": "RSA", "kid": "dev", "use": "sig", "alg": "RS256", "n": enc(key.N.Bytes()), "e": enc(big.NewInt(int64(key.E)).Bytes())}}}, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "jwks.json"), jwks, 0o644); err != nil {
		return nil, err
	}
	fmt.Fprintf(os.Stderr, "mint: wrote %s and %s\n", pemPath, filepath.Join(dir, "jwks.json"))
	return key, nil
}
