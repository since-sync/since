package acceptance

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	issuer   = "https://auth.acceptance.test"
	audience = "since-acceptance"
)

var (
	buildOnce sync.Once
	binary    string
	buildErr  error
)

// serverBinary builds cmd/since once per run.
func serverBinary(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "since-acceptance-bin")
		if err != nil {
			buildErr = err
			return
		}
		binary = filepath.Join(dir, "since")
		out, err := exec.Command("go", "build", "-o", binary, "github.com/since-sync/since/cmd/since").CombinedOutput()
		if err != nil {
			buildErr = fmt.Errorf("go build: %v\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return binary
}

// cfgOpts is what a scenario may change in the configuration.
type cfgOpts struct {
	// Conflict is the strategy of tasks: latest (default), client, create-only.
	Conflict string
	// NoPriorities leaves the lookup table out of the file.
	NoPriorities bool
	// RemovedTables is changes.removedTables; "" leaves the default.
	RemovedTables string
	// RetentionDays is changes.retentionDays; 0 leaves the default.
	RetentionDays int
	// LeaseSeconds shortens the writer lease (renewed at a third of it), so
	// a server started after a SIGKILL need not wait out the default 15 seconds.
	LeaseSeconds int
}

func configJSON(f fixture, o cfgOpts, secret string) []byte {
	conflict := `{"strategy": "latest", "timestamp": "updated_at"}`
	switch o.Conflict {
	case "client", "create-only":
		conflict = fmt.Sprintf("%q", o.Conflict)
	}
	tables := fmt.Sprintf(`
    "sites": {"scopes": {"tenant_id": true}, "conflictResolution": {"strategy": "latest", "timestamp": "updated_at"}},
    "tasks": {"scopeFk": {"site_id": "sites"}, "conflictResolution": %s}`, conflict)
	if !o.NoPriorities {
		tables += `,
    "priorities": {"scopes": false}`
	}
	var ch []string
	if o.RemovedTables != "" {
		ch = append(ch, fmt.Sprintf(`"removedTables": %q`, o.RemovedTables))
	}
	if o.RetentionDays > 0 {
		ch = append(ch, fmt.Sprintf(`"retentionDays": %d`, o.RetentionDays))
	}
	if o.LeaseSeconds > 0 {
		ch = append(ch, fmt.Sprintf(`"leaseSeconds": %d, "leaseRenewSeconds": %d`, o.LeaseSeconds, max(1, o.LeaseSeconds/3)))
	}
	return []byte(fmt.Sprintf(`{
  "mode": "pull-push",
  "auth": {"issuer": %q, "audience": %q, "jwks": "secret:%s"},
  "feed": %s,
  "changes": {%s},
  "tables": {%s
  }
}
`, issuer, audience, secret, f.FeedSettings(), strings.Join(ch, ", "), tables))
}

// mint signs a token with an HS256 secret.
func mint(secret string, exp time.Time, scopes ...string) string {
	enc := base64.RawURLEncoding.EncodeToString
	h, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT"})
	p, _ := json.Marshal(map[string]any{"iss": issuer, "aud": audience, "sub": "acceptance", "exp": exp.Unix(), "scope": scopes})
	signed := enc(h) + "." + enc(p)
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(signed))
	return signed + "." + enc(m.Sum(nil))
}

// server is the real binary, started and stopped as an operator would.
type server struct {
	t      *testing.T
	f      fixture
	dir    string
	cfg    string
	secret string
	port   int
	URL    string
	cmd    *exec.Cmd
	done   chan struct{}
	logs   string
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func (s *server) env() []string {
	return append(os.Environ(), s.f.ServeEnv()...)
}

// writeConfig writes the file the server reads.
func (s *server) writeConfig(o cfgOpts) {
	s.t.Helper()
	if err := os.WriteFile(s.cfg, configJSON(s.f, o, s.secret), 0o600); err != nil {
		s.t.Fatal(err)
	}
}

// run runs a one-shot command of the binary and returns its output.
func (s *server) run(extra []string, args ...string) (string, string, error) {
	cmd := exec.Command(serverBinary(s.t), args...)
	cmd.Dir = s.dir
	cmd.Env = append(os.Environ(), extra...)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	return out.String(), errb.String(), err
}

// setUp runs `since setup` and applies its output as the administrator.
func (s *server) setUp() {
	s.t.Helper()
	out, errs, err := s.run(s.f.SetupEnv(), "setup", "--config", s.cfg, "--role", s.f.Role())
	if err != nil {
		s.t.Fatalf("since setup: %v\n%s", err, errs)
	}
	s.f.ApplySetup(s.t, out)
}

// Start starts the server and waits until it answers.
func (s *server) Start() {
	s.t.Helper()
	if s.cmd != nil {
		s.t.Fatal("the server is already running")
	}
	logPath := filepath.Join(s.dir, "server.log")
	lf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		s.t.Fatal(err)
	}
	fmt.Fprintf(lf, "---- start\n")
	cmd := exec.Command(serverBinary(s.t), "serve", "--config", s.cfg, "--listen", fmt.Sprintf("127.0.0.1:%d", s.port))
	cmd.Dir = s.dir
	cmd.Env = s.env()
	cmd.Stdout, cmd.Stderr = lf, lf
	if err := cmd.Start(); err != nil {
		s.t.Fatal(err)
	}
	s.cmd = cmd
	s.done = make(chan struct{})
	go func() { cmd.Wait(); lf.Close(); close(s.done) }()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-s.done:
			s.cmd = nil
			s.t.Fatalf("the server exited at start:\n%s", s.tail())
		default:
		}
		resp, err := http.Get(s.URL + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusNoContent {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	s.t.Fatalf("the server did not answer in time:\n%s", s.tail())
}

func (s *server) tail() string {
	b, _ := os.ReadFile(filepath.Join(s.dir, "server.log"))
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) > 40 {
		lines = lines[len(lines)-40:]
	}
	return strings.Join(lines, "\n")
}

// Stop ends the server as an operator does, with SIGTERM, and waits.
func (s *server) Stop() {
	s.t.Helper()
	s.end(syscall.SIGTERM)
}

// Kill ends the server at once with SIGKILL: no shutdown, no lease given up.
func (s *server) Kill() {
	s.t.Helper()
	s.end(syscall.SIGKILL)
}

func (s *server) end(sig syscall.Signal) {
	s.t.Helper()
	if s.cmd == nil {
		return
	}
	s.cmd.Process.Signal(sig)
	select {
	case <-s.done:
	case <-time.After(30 * time.Second):
		s.cmd.Process.Kill()
		<-s.done
		s.t.Errorf("the server did not stop on %v in 30 seconds", sig)
	}
	s.cmd = nil
}

func (s *server) Running() bool { return s.cmd != nil }

// newServer prepares a server for the scenario: the config file, the
// setup script applied, nothing started yet.
func newServer(t *testing.T, f fixture, o cfgOpts) *server {
	t.Helper()
	s := &server{t: t, f: f, dir: t.TempDir(), secret: "acceptance-shared-secret-0123456789abcdef"}
	s.cfg = filepath.Join(s.dir, "since.json")
	s.port = freePort(t)
	s.URL = fmt.Sprintf("http://127.0.0.1:%d", s.port)
	s.writeConfig(o)
	serverBinary(t)
	s.setUp()
	t.Cleanup(func() {
		// A clean stop, as an operator's: a server killed here is often
		// inside a transaction, which MongoDB then holds open for a
		// minute, and the drop of the test's database waits behind it.
		s.end(syscall.SIGTERM)
		if t.Failed() {
			t.Logf("server log (tail):\n%s", s.tail())
		}
	})
	return s
}

func (s *server) token(exp time.Duration, scopes ...string) string {
	return mint(s.secret, time.Now().Add(exp), scopes...)
}
