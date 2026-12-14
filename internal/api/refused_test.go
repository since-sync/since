package api

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/auth"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/observe"
)

var refusedSecret = []byte("a-test-secret-of-some-length")

// mint signs an HS256 token with the given claims and secret.
func mint(t *testing.T, secret []byte, claims map[string]any) string {
	t.Helper()
	enc := base64.RawURLEncoding.EncodeToString
	head, _ := json.Marshal(map[string]any{"alg": "HS256", "typ": "JWT"})
	body, _ := json.Marshal(claims)
	signed := enc(head) + "." + enc(body)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(signed))
	return signed + "." + enc(mac.Sum(nil))
}

// refusalServer is a server whose log goes to the returned buffer.
func refusalServer(t *testing.T) (http.Handler, *observe.Observer, *bytes.Buffer) {
	t.Helper()
	v, err := auth.New("https://issuer.test", "scope", auth.Secret(refusedSecret), nil)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	s := New(&config.Config{}, v, nil, nil, log)
	s.Observe = observe.New(log, nil)
	return s.Handler(), s.Observe, &out
}

// refuse sends a pull with the given Authorization value and returns the
// one "token refused" line it logged.
func refuse(t *testing.T, h http.Handler, out *bytes.Buffer, authz string) map[string]any {
	t.Helper()
	out.Reset()
	req := httptest.NewRequest("GET", "/sync/pull?cursor=secret-cursor", nil)
	req.RemoteAddr = "203.0.113.9:51234"
	req.Header.Set("X-Forwarded-For", "198.51.100.7, 10.0.0.1")
	req.Header.Set("X-Real-IP", "198.51.100.7")
	req.Header.Set("User-Agent", "since-test/1.0")
	req.Header.Set("Since-Device", "phone-1\n{forged}")
	req.Header.Set("Since-Protocol", "3")
	req.Header.Set("Cookie", "session=cookie-value-xyz")
	if authz != "" {
		req.Header.Set("Authorization", authz)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("want one log line, got %d: %s", len(lines), out.String())
	}
	var line map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &line); err != nil {
		t.Fatal(err)
	}
	if line["msg"] != "token refused" || line["level"] != "WARN" {
		t.Fatalf("line = %v", line)
	}
	want := map[string]any{
		"remote_addr": "203.0.113.9", "forwarded_for": "198.51.100.7, 10.0.0.1", "real_ip": "198.51.100.7",
		"user_agent": "since-test/1.0", "device": "phone-1forged", "path": "/sync/pull", "method": "GET", "protocol": "3",
	}
	for k, v := range want {
		if line[k] != v {
			t.Errorf("%s = %v, want %v", k, line[k], v)
		}
	}
	for _, banned := range []string{"cookie-value-xyz", "Authorization", "authorization", "secret-cursor"} {
		if strings.Contains(out.String(), banned) {
			t.Errorf("log holds %q: %s", banned, out.String())
		}
	}
	return line
}

func claimsFor(exp time.Time) map[string]any {
	return map[string]any{"iss": "https://issuer.test", "sub": "ana", "exp": exp.Unix(), "scope": []string{"team_id:red"}}
}

func TestRefusedMissingToken(t *testing.T) {
	h, obs, out := refusalServer(t)
	line := refuse(t, h, out, "")
	if line["reason"] != "missing" {
		t.Errorf("reason = %v", line["reason"])
	}
	for _, k := range []string{"token_sub", "token_exp", "token_fingerprint"} {
		if _, has := line[k]; has {
			t.Errorf("%s present without a token", k)
		}
	}
	if got := obs.Metrics().Value("since_auth_refused_total", "reason", "missing"); got != 1 {
		t.Errorf("counter = %v", got)
	}
}

func TestRefusedMalformedToken(t *testing.T) {
	h, obs, out := refusalServer(t)
	tok := "not-a-token-at-all"
	line := refuse(t, h, out, "Bearer "+tok)
	if line["reason"] != "malformed" || line["token_fingerprint"] != observe.TokenFingerprint(tok) {
		t.Errorf("line = %v", line)
	}
	if _, has := line["token_sub"]; has {
		t.Error("token_sub present for an unreadable token")
	}
	if strings.Contains(out.String(), tok) {
		t.Error("log holds the token")
	}
	if got := obs.Metrics().Value("since_auth_refused_total", "reason", "malformed"); got != 1 {
		t.Errorf("counter = %v", got)
	}
}

func TestRefusedExpiredToken(t *testing.T) {
	h, obs, out := refusalServer(t)
	exp := time.Now().Add(-time.Hour).Truncate(time.Second)
	tok := mint(t, refusedSecret, claimsFor(exp))
	line := refuse(t, h, out, "Bearer "+tok)
	if line["reason"] != "expired" || line["token_sub"] != "ana" || line["token_exp"] != exp.UTC().Format(time.RFC3339) {
		t.Errorf("line = %v", line)
	}
	if line["token_fingerprint"] != observe.TokenFingerprint(tok) || len(line["token_fingerprint"].(string)) != 12 {
		t.Errorf("fingerprint = %v", line["token_fingerprint"])
	}
	for _, part := range strings.Split(tok, ".") {
		if strings.Contains(out.String(), part) {
			t.Errorf("log holds a piece of the token")
		}
	}
	if got := obs.Metrics().Value("since_auth_refused_total", "reason", "expired"); got != 1 {
		t.Errorf("counter = %v", got)
	}
}

func TestRefusedWrongSignatureToken(t *testing.T) {
	h, obs, out := refusalServer(t)
	exp := time.Now().Add(time.Hour).Truncate(time.Second)
	tok := mint(t, []byte("some-other-secret-entirely"), claimsFor(exp))
	line := refuse(t, h, out, "Bearer "+tok)
	if line["reason"] != "bad-signature" || line["token_sub"] != "ana" || line["token_exp"] != exp.UTC().Format(time.RFC3339) {
		t.Errorf("line = %v", line)
	}
	for _, part := range strings.Split(tok, ".") {
		if strings.Contains(out.String(), part) {
			t.Errorf("log holds a piece of the token")
		}
	}
	if got := obs.Metrics().Value("since_auth_refused_total", "reason", "bad-signature"); got != 1 {
		t.Errorf("counter = %v", got)
	}
	metrics := httptest.NewRecorder()
	obs.Metrics().ServeHTTP(metrics, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(metrics.Body.String(), `since_auth_refused_total{reason="bad-signature"} 1`) {
		t.Errorf("metrics = %s", metrics.Body.String())
	}
}

// A flood from one address logs 20 lines in the minute; every refusal is
// still counted.
func TestRefusedFloodIsCappedPerAddress(t *testing.T) {
	h, obs, out := refusalServer(t)
	for i := 0; i < 25; i++ {
		req := httptest.NewRequest("GET", "/sync/check", nil)
		req.RemoteAddr = "203.0.113.9:" + string(rune('0'+i%10)) + "0000"
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	if n := strings.Count(out.String(), `"msg":"token refused"`); n != 20 {
		t.Errorf("lines = %d, want 20", n)
	}
	if got := obs.Metrics().Value("since_auth_refused_total", "reason", "missing"); got != 25 {
		t.Errorf("counter = %v, want 25", got)
	}
	// Another address is not held back by the first one's flood.
	req := httptest.NewRequest("GET", "/sync/check", nil)
	req.RemoteAddr = "203.0.113.10:4000"
	out.Reset()
	h.ServeHTTP(httptest.NewRecorder(), req)
	if strings.Count(out.String(), `"msg":"token refused"`) != 1 {
		t.Error("a second address got no line")
	}
}
