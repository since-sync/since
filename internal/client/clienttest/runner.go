package clienttest

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/since-sync/since/internal/client"
)

// Scenario is one scripted conformance case: the host's starting state, its
// outbox, and the answers the fake server gives on each endpoint.
type Scenario struct {
	Name    string
	Start   client.State
	Pending []client.Local
	Script  map[string][]Response
	Limit   int // pull page size; default the core's
}

// Start is the starting state as a fixture records it.
type Start struct {
	State   client.State   `json:"state"`
	Pending []client.Local `json:"pending,omitempty"`
	Limit   int            `json:"limit,omitempty"`
}

// Run drives one Sync of the client core against a fake server scripted by
// the scenario and returns the fixture it records, with the Sync error.
func Run(sc Scenario) (Fixture, error) {
	return run(sc.Name, Start{State: sc.Start, Pending: sc.Pending, Limit: sc.Limit}, sc.Script)
}

func run(name string, start Start, script map[string][]Response) (Fixture, error) {
	srv := NewServer()
	defer srv.Close()
	for _, path := range []string{PathCheck, PathPull, PathPush} {
		srv.Script(path, script[path]...)
	}
	host := NewRecordingHost()
	host.State = start.State
	host.PendingRows = append([]client.Local{}, start.Pending...)
	clock := NewFakeClock()

	c, err := client.New(client.Options{
		BaseURL:    srv.URL,
		Host:       host,
		DeviceID:   "device-1",
		Limit:      start.Limit,
		HTTPClient: &http.Client{Timeout: 10 * time.Second},
		Clock:      clock,
		Rand:       rand.New(rand.NewSource(1)),
	})
	if err != nil {
		return Fixture{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	syncErr := c.Sync(ctx)

	rec := NewRecorder("", name)
	if err := rec.SetStart(start); err != nil {
		return Fixture{}, err
	}
	if err := rec.AddExchanges(srv.Exchanges(), nil); err != nil {
		return Fixture{}, err
	}
	for _, e := range host.Trace {
		if err := rec.AddHook(e); err != nil {
			return Fixture{}, err
		}
	}
	f := rec.Fixture()
	for _, w := range clock.Waits {
		f.Waits = append(f.Waits, w.Milliseconds())
	}
	return f, syncErr
}

// Replay serves a fixture's recorded answers to the client core, from the
// fixture's starting state, and returns what the core did this time.
func Replay(want Fixture) (Fixture, error) {
	var start Start
	if len(want.Start) > 0 {
		if err := json.Unmarshal(want.Start, &start); err != nil {
			return Fixture{}, fmt.Errorf("start: %w", err)
		}
	}
	script := map[string][]Response{}
	for _, e := range want.Exchanges {
		r := Response{Status: e.Response.Status}
		if len(e.Response.Headers) > 0 {
			r.Header = http.Header{}
			for k, v := range e.Response.Headers {
				r.Header.Set(k, v)
			}
		}
		if len(e.Response.Body) > 0 {
			r.Body = e.Response.Body
		}
		script[e.Request.Path] = append(script[e.Request.Path], r)
	}
	return run(want.Name, start, script)
}

// Compare lists every way got differs from want under the matching rules of
// design section 4.5. An empty list means they match.
func Compare(want, got Fixture) []string {
	var diffs []string
	if len(want.Exchanges) != len(got.Exchanges) {
		diffs = append(diffs, fmt.Sprintf("exchanges: want %d, got %d", len(want.Exchanges), len(got.Exchanges)))
	}
	for i := 0; i < len(want.Exchanges) && i < len(got.Exchanges); i++ {
		w, g := want.Exchanges[i].Request, got.Exchanges[i].Request
		at := fmt.Sprintf("exchange %d", i)
		if w.Method != g.Method || w.Path != g.Path {
			diffs = append(diffs, fmt.Sprintf("%s: want %s %s, got %s %s", at, w.Method, w.Path, g.Method, g.Path))
		}
		if !sameStrings(w.Query, g.Query) {
			diffs = append(diffs, fmt.Sprintf("%s: query want %v, got %v", at, w.Query, g.Query))
		}
		for _, h := range ComparedHeaders {
			wv, gv := w.Headers[h], g.Headers[h]
			same := wv == gv
			if h == "Accept-Encoding" {
				same = SameCodings(wv, gv)
			}
			if h == "Content-Encoding" {
				// Any allowed coding passes; only its presence is compared.
				same = (wv == "") == (gv == "")
			}
			if !same {
				diffs = append(diffs, fmt.Sprintf("%s: header %s want %q, got %q", at, h, wv, gv))
			}
		}
		if ok, err := SameJSON(w.Body, g.Body); err != nil || !ok {
			diffs = append(diffs, fmt.Sprintf("%s: body want %s, got %s", at, w.Body, g.Body))
		}
	}
	diffs = append(diffs, compareList("hook", want.Hooks, got.Hooks)...)
	diffs = append(diffs, compareList("event", want.Events, got.Events)...)
	if len(want.Waits) != len(got.Waits) {
		diffs = append(diffs, fmt.Sprintf("waits: want %v, got %v", want.Waits, got.Waits))
	} else {
		for i := range want.Waits {
			if want.Waits[i] != got.Waits[i] {
				diffs = append(diffs, fmt.Sprintf("waits: want %v, got %v", want.Waits, got.Waits))
				break
			}
		}
	}
	return diffs
}

func compareList(what string, want, got []json.RawMessage) []string {
	var diffs []string
	if len(want) != len(got) {
		diffs = append(diffs, fmt.Sprintf("%ss: want %d, got %d", what, len(want), len(got)))
	}
	for i := 0; i < len(want) && i < len(got); i++ {
		if ok, err := SameJSON(want[i], got[i]); err != nil || !ok {
			diffs = append(diffs, fmt.Sprintf("%s %d: want %s, got %s", what, i, want[i], got[i]))
		}
	}
	return diffs
}

func sameStrings(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// ReadFixture loads a fixture file.
func ReadFixture(path string) (Fixture, error) {
	var f Fixture
	b, err := os.ReadFile(path)
	if err != nil {
		return f, err
	}
	return f, json.Unmarshal(b, &f)
}

// WriteFixture saves a fixture as <dir>/<name>.json.
func WriteFixture(dir string, f Fixture) (string, error) {
	r := &Recorder{Dir: dir, fixture: f}
	return r.Write()
}

// FixtureDir is where the conformance fixtures live, relative to this
// package's directory.
var FixtureDir = filepath.Join("..", "testdata", "conformance")

// UpdateFixtures is true when SINCE_UPDATE_FIXTURES=1: tests then write
// fixtures from the Go core instead of comparing against them.
func UpdateFixtures() bool { return os.Getenv("SINCE_UPDATE_FIXTURES") == "1" }
