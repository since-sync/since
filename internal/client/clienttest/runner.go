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
	// Rows are the stored rows at the start, by table and id.
	Rows map[string]map[string]json.RawMessage
	// Staging is what staging holds at the start, with Start.Staged.
	Staging []client.Change
	// Refs are the foreign keys the host enforces.
	Refs []Ref
	// Check, when set, looks at the host's state after the Sync.
	Check func(h *RecordingHost) error
	// WantErr is true when the Sync is meant to end with an error.
	WantErr bool
	// FailApply is how many commit batches fail, from the first, before
	// they succeed.
	FailApply int
}

// Start is the starting state as a fixture records it.
type Start struct {
	State   client.State   `json:"state"`
	Pending []client.Local `json:"pending,omitempty"`
	Limit   int            `json:"limit,omitempty"`

	Rows      map[string]map[string]json.RawMessage `json:"rows,omitempty"`
	Staging   []client.Change                       `json:"staging,omitempty"`
	Refs      []Ref                                 `json:"refs,omitempty"`
	FailApply int                                   `json:"failApply,omitempty"`
}

// Run drives one Sync of the client core against a fake server scripted by
// the scenario and returns the fixture it records, with the Sync error.
func Run(sc Scenario) (Fixture, error) {
	f, _, err := RunHost(sc)
	return f, err
}

// RunHost is Run that also returns the host, as the Sync left it.
func RunHost(sc Scenario) (Fixture, *RecordingHost, error) {
	return run(sc.Name, nil, Start{State: sc.Start, Pending: sc.Pending, Limit: sc.Limit,
		Rows: sc.Rows, Staging: sc.Staging, Refs: sc.Refs, FailApply: sc.FailApply}, sc.Script)
}

// drawLog is the client.Recorder the runner gives the core.
type drawLog struct{ draws []Draw }

func (l *drawLog) Draw(what string, n, got int64) {
	l.draws = append(l.draws, Draw{What: what, N: n, Got: got})
}

// replaySource is a random source that gives back recorded draws. Int63n
// with a bound above a value it is handed returns that value unchanged, so
// the core draws exactly what the fixture holds. Past the end it gives 0.
type replaySource struct {
	vals []int64
	next int
}

func (s *replaySource) Int63() int64 {
	if s.next >= len(s.vals) {
		return 0
	}
	v := s.vals[s.next]
	s.next++
	return v
}

func (s *replaySource) Seed(int64) {}

// run drives one Sync. With draws nil the core draws from a fixed seed;
// otherwise it is fed the recorded draws in order.
func run(name string, draws []Draw, start Start, script map[string][]Response) (Fixture, *RecordingHost, error) {
	srv := NewServer()
	defer srv.Close()
	for _, path := range []string{PathCheck, PathPull, PathPush} {
		srv.Script(path, script[path]...)
	}
	host := NewRecordingHost()
	host.State = start.State
	host.PendingRows = append([]client.Local{}, start.Pending...)
	host.Staging = append([]client.Change{}, start.Staging...)
	host.Refs = start.Refs
	host.FailApply = start.FailApply
	for table, rows := range start.Rows {
		host.Rows[table] = map[string]json.RawMessage{}
		for id, raw := range rows {
			host.Rows[table][id] = raw
		}
	}
	clock := NewFakeClock()
	log := &drawLog{}
	rnd := rand.New(rand.NewSource(1))
	if draws != nil {
		src := &replaySource{}
		for _, d := range draws {
			src.vals = append(src.vals, d.Got)
		}
		rnd = rand.New(src)
	}

	c, err := client.New(client.Options{
		BaseURL:    srv.URL,
		Host:       host,
		DeviceID:   "device-1",
		Limit:      start.Limit,
		HTTPClient: &http.Client{Timeout: 10 * time.Second},
		Clock:      clock,
		Rand:       rnd,
		Recorder:   log,
	})
	if err != nil {
		return Fixture{}, nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	syncErr := c.Sync(ctx)

	rec := NewRecorder("", name)
	if err := rec.SetStart(start); err != nil {
		return Fixture{}, nil, err
	}
	if err := rec.AddExchanges(srv.Exchanges(), nil); err != nil {
		return Fixture{}, nil, err
	}
	for _, e := range host.Trace {
		if err := rec.AddHook(e); err != nil {
			return Fixture{}, nil, err
		}
	}
	for _, d := range log.draws {
		rec.AddRandom(d)
	}
	f := rec.Fixture()
	for _, w := range clock.Waits {
		f.Waits = append(f.Waits, w.Milliseconds())
	}
	return f, host, syncErr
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
	draws := want.Random
	if draws == nil {
		draws = []Draw{}
	}
	f, _, err := run(want.Name, draws, start, script)
	return f, err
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
	if len(want.Random) != len(got.Random) {
		diffs = append(diffs, fmt.Sprintf("random draws: want %v, got %v", want.Random, got.Random))
	} else {
		for i := range want.Random {
			if want.Random[i] != got.Random[i] {
				diffs = append(diffs, fmt.Sprintf("random draw %d: want %v, got %v", i, want.Random[i], got.Random[i]))
			}
		}
	}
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
