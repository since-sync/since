package observe

import (
	"bytes"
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
