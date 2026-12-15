package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/observe"
)

func engineErrorRun(t *testing.T, cancelClient bool, err error) (code int, logs string, m *observe.Metrics) {
	t.Helper()
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	o := observe.New(log, nil)
	s := &Server{Observe: o, log: log}
	ctx, cancel := context.WithCancel(context.Background())
	if cancelClient {
		cancel()
	} else {
		defer cancel()
	}
	for _, path := range []string{"/sync/push", "/sync/pull", "/sync/check"} {
		r := httptest.NewRequest(http.MethodPost, path, nil).WithContext(ctx)
		w := httptest.NewRecorder()
		s.engineError(w, r, err)
		code = w.Code
	}
	return code, buf.String(), o.Metrics()
}

// A push, pull or check cancelled by its client while the database call ran
// is logged at info, counted on its own, and is neither a critical event nor
// a source-unavailable one.
func TestClientCancelledRequestIsNotAnOutage(t *testing.T) {
	for _, err := range []error{
		fmt.Errorf("source database unavailable: %w", context.Canceled),
		errors.New("pq: canceling statement due to user request"),
	} {
		code, logs, m := engineErrorRun(t, true, err)
		if code != statusClientClosed {
			t.Errorf("%v: status %d", err, code)
		}
		if strings.Contains(logs, "level=ERROR") || strings.Contains(logs, "source-unavailable") {
			t.Errorf("%v: logged as a fault:\n%s", err, logs)
		}
		if n := strings.Count(logs, "request cancelled by the client"); n != 3 || !strings.Contains(logs, "level=INFO") {
			t.Errorf("%v: %d info lines:\n%s", err, n, logs)
		}
		if got := m.Value("since_requests_cancelled_total", "route", "/sync/push"); got != 1 {
			t.Errorf("%v: cancelled counter %v", err, got)
		}
		if got := m.Value("since_critical_events_total", "kind", string(observe.SourceUnavailable)); got != 0 {
			t.Errorf("%v: source-unavailable counted %v", err, got)
		}
	}
}

// A real outage is still the source-unavailable event with a 503, also when
// the error text mentions a cancellation but the client is still there.
func TestRealOutageStillSourceUnavailable(t *testing.T) {
	for _, err := range []error{
		errors.New("source database unavailable: connection refused"),
		fmt.Errorf("source database unavailable: %w", context.Canceled), // client still connected
	} {
		code, logs, m := engineErrorRun(t, false, err)
		if code != http.StatusServiceUnavailable {
			t.Errorf("%v: status %d", err, code)
		}
		if !strings.Contains(logs, "level=ERROR") || !strings.Contains(logs, "source-unavailable") {
			t.Errorf("%v: outage not reported:\n%s", err, logs)
		}
		if got := m.Value("since_critical_events_total", "kind", string(observe.SourceUnavailable)); got != 3 {
			t.Errorf("%v: source-unavailable counted %v", err, got)
		}
		if got := m.Value("since_requests_cancelled_total", "route", "/sync/push"); got != 0 {
			t.Errorf("%v: counted as cancelled", err)
		}
	}
	// A client that left while the database is really down: the database
	// error is not a cancellation, so the outage is still reported.
	code, logs, _ := engineErrorRun(t, true, errors.New("source database unavailable: connection refused"))
	if code != http.StatusServiceUnavailable || !strings.Contains(logs, "source-unavailable") {
		t.Errorf("an outage seen by a client that left was hidden: %d\n%s", code, logs)
	}
}
