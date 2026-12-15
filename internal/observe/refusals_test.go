package observe

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func refusalObserver() (*Observer, *bytes.Buffer, *time.Time) {
	var out bytes.Buffer
	o := New(slog.New(slog.NewJSONHandler(&out, nil)), nil)
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	o.refClock = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	return o, &out, &now
}

func lines(out *bytes.Buffer, msg string) int {
	return strings.Count(out.String(), `"msg":"`+msg+`"`)
}

func TestRefusalSummaryPerAddress(t *testing.T) {
	o, out, now := refusalObserver()
	send := func(addr string) {
		o.TokenRefused(Refusal{Reason: "missing", RemoteAddr: addr, Path: "/sync/pull", Method: "GET"})
	}

	for i := 0; i < 50; i++ {
		send("203.0.113.9:1000")
	}
	if n := lines(out, "token refused"); n != 20 {
		t.Fatalf("lines = %d, want 20", n)
	}
	if got := o.metrics.Value("since_auth_refused_total", "reason", "missing"); got != 50 {
		t.Errorf("counter = %v, want 50", got)
	}

	// The minute ends: the next refusal closes it with one summary line.
	*now = now.Add(61 * time.Second)
	send("203.0.113.9:1000")
	if n := lines(out, "token refused, lines held back"); n != 1 {
		t.Fatalf("summaries = %d, want 1: %s", n, out.String())
	}
	if !strings.Contains(out.String(), `"count":50`) || !strings.Contains(out.String(), `"remote_addr":"203.0.113.9"`) {
		t.Errorf("summary = %s", out.String())
	}
	// Still flooding the next minute means no full lines, only the summary.
	if n := lines(out, "token refused"); n != 20 {
		t.Errorf("full lines = %d, want still 20", n)
	}
	for i := 0; i < 30; i++ {
		send("203.0.113.9:1000")
	}
	*now = now.Add(61 * time.Second)
	send("203.0.113.9:1000")
	if n := lines(out, "token refused, lines held back"); n != 2 {
		t.Errorf("summaries = %d, want 2", n)
	}
	if n := lines(out, "token refused"); n != 20 {
		t.Errorf("full lines = %d, want 20", n)
	}
	// A quiet minute ends the flood; the address logs lines again.
	*now = now.Add(61 * time.Second)
	send("203.0.113.9:1000")
	*now = now.Add(61 * time.Second)
	send("203.0.113.9:1000")
	if n := lines(out, "token refused"); n != 22 {
		t.Errorf("full lines = %d, want 22 after the flood quiets", n)
	}
}

func TestRefusalStateIsBounded(t *testing.T) {
	o, _, _ := refusalObserver()
	for i := 0; i < maxRefusalAddrs+500; i++ {
		o.TokenRefused(Refusal{Reason: "missing", RemoteAddr: "10.0." + strconv.Itoa(i/250) + "." + strconv.Itoa(i%250) + ":1"})
	}
	if n := len(o.ref.byAddr); n != maxRefusalAddrs {
		t.Errorf("tracked = %d, want %d", n, maxRefusalAddrs)
	}
	if _, kept := o.ref.byAddr["10.0.0.0"]; kept {
		t.Error("the oldest address was kept")
	}
}

// Many addresses (IPv6, a botnet) still log at most refusalGlobalBurst
// lines a minute in all, then one summary line for the rest.
func TestRefusalGlobalCap(t *testing.T) {
	o, out, now := refusalObserver()
	for i := 0; i < 3*refusalGlobalBurst; i++ {
		o.TokenRefused(Refusal{Reason: "missing", RemoteAddr: "[2001:db8::" + strconv.FormatInt(int64(i), 16) + "]:443"})
	}
	if n := lines(out, "token refused"); n != refusalGlobalBurst {
		t.Fatalf("lines = %d, want %d", n, refusalGlobalBurst)
	}
	*now = now.Add(61 * time.Second)
	o.TokenRefused(Refusal{Reason: "missing", RemoteAddr: "192.0.2.1:1"})
	if n := lines(out, "token refused, lines held back across addresses"); n != 1 {
		t.Fatalf("global summaries = %d: %s", n, out.String())
	}
	want := `"held_back":` + strconv.Itoa(2*refusalGlobalBurst)
	if !strings.Contains(out.String(), want) {
		t.Errorf("no %s in %s", want, out.String())
	}
	if n := lines(out, "token refused"); n != refusalGlobalBurst+1 {
		t.Errorf("a new minute logs again: %d lines", n)
	}
}

// Behind a reverse proxy every client shares the proxy's address: the
// bucket stays the TCP peer, and its summary names the forwarded clients
// (a bounded few), so one bad client is told apart.
func TestRefusalSummaryNamesForwardedClients(t *testing.T) {
	o, out, now := refusalObserver()
	for i := 0; i < 40; i++ {
		o.TokenRefused(Refusal{Reason: "expired", RemoteAddr: "10.0.0.1:5000", ForwardedFor: "198.51.100." + strconv.Itoa(i%12)})
	}
	*now = now.Add(61 * time.Second)
	o.TokenRefused(Refusal{Reason: "expired", RemoteAddr: "10.0.0.1:5000"})
	s := out.String()
	i := strings.Index(s, `"msg":"token refused, lines held back"`)
	if i < 0 {
		t.Fatalf("no summary: %s", s)
	}
	summary := s[i:]
	summary = summary[:strings.IndexByte(summary, '\n')]
	if !strings.Contains(summary, `"remote_addr":"10.0.0.1"`) || !strings.Contains(summary, "198.51.100.") ||
		strings.Count(summary, "198.51.100.") > maxForwardedKept || !strings.Contains(summary, `"forwarded_for_more":true`) {
		t.Errorf("summary = %s", summary)
	}
}

// The fingerprint is an HMAC under a key made at process start: a guessed
// low-entropy secret cannot be checked against a logged fingerprint
// offline, and within one run one token always gives one fingerprint.
func TestTokenFingerprintIsKeyed(t *testing.T) {
	tok := "hunter2"
	sum := sha256.Sum256([]byte(tok))
	fp := TokenFingerprint(tok)
	if fp == hex.EncodeToString(sum[:])[:12] {
		t.Fatal("the fingerprint is an unkeyed SHA-256 prefix")
	}
	if len(fp) != 12 || fp != TokenFingerprint(tok) || fp == TokenFingerprint(tok+"x") {
		t.Errorf("fingerprints %q %q %q", fp, TokenFingerprint(tok), TokenFingerprint(tok+"x"))
	}
	if bytes.Equal(fingerprintKey[:], make([]byte, len(fingerprintKey))) {
		t.Error("the key is all zero")
	}
}
