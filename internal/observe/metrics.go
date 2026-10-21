package observe

import (
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Metrics is a small counter and gauge registry rendered in the Prometheus
// text format. It needs no client library: Since exposes a handful of
// series, all of them counters or simple gauges.
type Metrics struct {
	mu     sync.Mutex
	values map[string]float64        // series line without value, e.g. name{a="b"}
	gauges map[string]bool           // metric names that are gauges
	funcs  map[string]func() float64 // gauges computed when read
}

// NewMetrics builds an empty registry.
func NewMetrics() *Metrics {
	return &Metrics{values: map[string]float64{}, gauges: map[string]bool{}, funcs: map[string]func() float64{}}
}

// Inc adds one to a counter. labels alternate name and value.
func (m *Metrics) Inc(name string, labels ...string) { m.Add(name, 1, labels...) }

// Add adds v to a counter.
func (m *Metrics) Add(name string, v float64, labels ...string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.values[series(name, labels)] += v
	m.mu.Unlock()
}

// Set sets a gauge.
func (m *Metrics) Set(name string, v float64, labels ...string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.values[series(name, labels)] = v
	m.gauges[name] = true
	m.mu.Unlock()
}

// SetFunc registers a gauge whose value is computed each time it is read,
// for a value that changes with the clock and so cannot be pushed. f must
// not call back into the registry.
func (m *Metrics) SetFunc(name string, f func() float64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.funcs[name] = f
	m.gauges[name] = true
	m.mu.Unlock()
}

// Value reads one series, for tests.
func (m *Metrics) Value(name string, labels ...string) float64 {
	m.mu.Lock()
	f := m.funcs[name]
	v := m.values[series(name, labels)]
	m.mu.Unlock()
	if f != nil && len(labels) == 0 {
		return f()
	}
	return v
}

// snapshot copies the series, with computed gauges evaluated. The
// functions run outside the lock.
func (m *Metrics) snapshot() map[string]float64 {
	m.mu.Lock()
	out := make(map[string]float64, len(m.values)+len(m.funcs))
	for s, v := range m.values {
		out[s] = v
	}
	funcs := make(map[string]func() float64, len(m.funcs))
	for n, f := range m.funcs {
		funcs[n] = f
	}
	m.mu.Unlock()
	for n, f := range funcs {
		out[n] = f()
	}
	return out
}

// ServeHTTP renders every series.
func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Write([]byte(m.Render()))
}

// Render returns the registry in the Prometheus text format, grouped by
// metric with a TYPE line each.
func (m *Metrics) Render() string {
	values := m.snapshot()
	m.mu.Lock()
	defer m.mu.Unlock()
	lines := make([]string, 0, len(values))
	for s := range values {
		lines = append(lines, s)
	}
	sort.Strings(lines)
	var b strings.Builder
	last := ""
	for _, s := range lines {
		name := s
		if i := strings.IndexByte(s, '{'); i >= 0 {
			name = s[:i]
		}
		if name != last {
			typ := "counter"
			if m.gauges[name] {
				typ = "gauge"
			}
			b.WriteString("# TYPE " + name + " " + typ + "\n")
			last = name
		}
		b.WriteString(s + " " + strconv.FormatFloat(values[s], 'f', -1, 64) + "\n")
	}
	return b.String()
}

func series(name string, labels []string) string {
	if len(labels) == 0 {
		return name
	}
	var b strings.Builder
	b.WriteString(name + "{")
	for i := 0; i+1 < len(labels); i += 2 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(labels[i] + `="` + escape(labels[i+1]) + `"`)
	}
	b.WriteByte('}')
	return b.String()
}

func escape(v string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return r.Replace(v)
}
