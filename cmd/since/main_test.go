package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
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

// These tests run the built binary the way an operator does: commands,
// flags, exit codes and output. The binary is built once, with coverage
// instrumentation, so GOCOVERDIR collects coverage of main when set.

var binary string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "since-bin")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	binary = filepath.Join(dir, "since")
	build := exec.Command("go", "build", "-cover", "-o", binary, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "building since:", err)
		os.Exit(1)
	}
	// The instrumented binary warns on stderr when GOCOVERDIR is unset;
	// give it somewhere to write so its output stays the real output.
	if os.Getenv("GOCOVERDIR") == "" {
		os.Setenv("GOCOVERDIR", dir)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// since runs the binary with the given environment additions and returns
// stdout, stderr and the exit code.
func since(t *testing.T, env []string, args ...string) (string, string, int) {
	t.Helper()
	cmd := exec.Command(binary, args...)
	cmd.Env = append(os.Environ(), env...)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return out.String(), errb.String(), code
}

// dbEnv points the binary at SINCE_TEST_PG, or at an unreachable host for
// commands that never connect.
func dbEnv() []string {
	host, port := "127.0.0.1", "1"
	if hp := os.Getenv("SINCE_TEST_PG"); hp != "" {
		host, port, _ = strings.Cut(hp, ":")
		if port == "" {
			port = "5432"
		}
	}
	return []string{"SYNC_DB_TYPE=postgres", "SYNC_DB_HOST=" + host, "SYNC_DB_PORT=" + port, "SYNC_DB_NAME=app",
		"SYNC_DB_USER=since_rw", "SYNC_DB_PASSWORD=x", "SYNC_DB_TLS=false"}
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "since.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

const baseConfig = `{
  "mode": "pull",
  "auth": { "issuer": "https://auth.example.com", "jwks": "secret:0123456789abcdef0123456789abcdef" },
  "defaults": { "scopes": { "tenant_id": true, "site_id": true } },
  "tables": { "employees": { "exclude": ["password_hash"] } }%s
}`

func TestVersionSchemaAndUsage(t *testing.T) {
	out, _, code := since(t, nil, "version")
	if code != 0 || !strings.HasPrefix(out, "since ") {
		t.Errorf("version = %q %d", out, code)
	}
	out, _, code = since(t, nil, "schema")
	var schema map[string]any
	if code != 0 || json.Unmarshal([]byte(out), &schema) != nil || schema["properties"] == nil {
		t.Errorf("schema is not JSON Schema: %d %.80s", code, out)
	}
	_, errOut, code := since(t, nil, "frobnicate")
	if code != 2 || !strings.Contains(errOut, `unknown command "frobnicate"`) || !strings.Contains(errOut, "alert-test") {
		t.Errorf("unknown command = %d %s", code, errOut)
	}
}

func TestCheckConfigOffline(t *testing.T) {
	cfg := writeConfig(t, fmt.Sprintf(baseConfig, `,
  "alerts": { "email": { "smtp": "smtp://127.0.0.1:2525", "from": "since@example.com", "to": ["ops@example.com"] } }`))
	out, errOut, code := since(t, dbEnv(), "check-config", "--offline", "--config", cfg)
	if code != 0 {
		t.Fatalf("check-config exit %d: %s", code, errOut)
	}
	for _, want := range []string{"config " + cfg + ": ok", "employees: scopes site_id, tenant_id (excludes password_hash)",
		"alerts: email to ops@example.com, digest every 60 minutes", "catalog checks skipped (--offline)",
		"changes: table since.since_changes, retention 90d, batches of 5000 rows, lease 15s renewed every 5s, local journal since.db",
		"any audience (set auth.audience"} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q:\n%s", want, out)
		}
	}
}

// CI checks the file with no database in sight: --offline needs no
// connection variables, and says nothing about a database.
func TestCheckConfigOfflineWithoutDatabase(t *testing.T) {
	cfg := writeConfig(t, fmt.Sprintf(baseConfig, ""))
	cmd := exec.Command(binary, "check-config", "--offline", "--config", cfg)
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "SYNC_DB_") && !strings.HasPrefix(kv, "DATABASE_URL=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("check-config --offline without a database: %v\n%s", err, out)
	}
	if strings.Contains(string(out), "database:") || !strings.Contains(string(out), "catalog checks skipped") {
		t.Errorf("unexpected output:\n%s", out)
	}
	// Without --offline the connection is still required.
	cmd = exec.Command(binary, "check-config", "--config", cfg)
	cmd.Env = cmd.Env[:0]
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "SYNC_DB_") && !strings.HasPrefix(kv, "DATABASE_URL=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "database connection is not configured") {
		t.Errorf("online check without a database should fail: %v\n%s", err, out)
	}
}

func TestCheckConfigReportsEveryProblem(t *testing.T) {
	cfg := writeConfig(t, `{
  "mode": "pull-pull",
  "auth": { "issuer": "https://auth.example.com", "jwks": "secret:short" },
  "tables": { "employees": { "scopse": { "tenant_id": true } } }
}`)
	_, errOut, code := since(t, dbEnv(), "check-config", "--offline", "--config", cfg)
	if code != 1 {
		t.Fatalf("a bad config must exit 1, got %d", code)
	}
	if !strings.Contains(errOut, `unknown field "scopse" (did you mean "scopes"?)`) {
		t.Errorf("problems not reported:\n%s", errOut)
	}
}

func TestAlertTestSendsASampleReport(t *testing.T) {
	smtp := startSMTP(t)
	cfg := writeConfig(t, fmt.Sprintf(baseConfig, `,
  "journal": { "path": "`+filepath.Join(t.TempDir(), "since.db")+`" },
  "alerts": { "email": { "smtp": "smtp://`+smtp.addr+`", "from": "Since <since@example.com>", "to": ["ops@example.com"], "digestMinutes": 1440 } }`))
	out, errOut, code := since(t, dbEnv(), "alert-test", "--config", cfg)
	if code != 0 {
		t.Fatalf("alert-test exit %d: %s", code, errOut)
	}
	if !strings.Contains(out, "test email sent to ops@example.com") {
		t.Errorf("output = %q", out)
	}
	msgs := smtp.messages()
	if len(msgs) != 1 || !strings.Contains(msgs[0], "/app] alert test") ||
		!strings.Contains(msgs[0], "Every 1440 minutes") || !strings.Contains(msgs[0], "Journal: ") {
		t.Errorf("message = %v", msgs)
	}

	// Without an email block it says so and fails.
	cfg = writeConfig(t, fmt.Sprintf(baseConfig, ""))
	_, errOut, code = since(t, dbEnv(), "alert-test", "--config", cfg)
	if code != 1 || !strings.Contains(errOut, "alerts.email is not configured") {
		t.Errorf("no email block = %d %s", code, errOut)
	}
}

func TestServeLifecycle(t *testing.T) {
	if os.Getenv("SINCE_TEST_PG") == "" {
		t.Skip("SINCE_TEST_PG not set")
	}
	slot := fmt.Sprintf("since_bin_%d", rand.Int63())
	dir := t.TempDir()
	cfg := writeConfig(t, fmt.Sprintf(baseConfig, `,
  "journal": { "path": "`+filepath.Join(dir, "data", "since.db")+`" },
  "feed": { "slot": "`+slot+`" }`))
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()

	cmd := exec.Command(binary, "serve", "--config", cfg, "--listen", addr)
	cmd.Env = append(os.Environ(), dbEnv()...)
	var logs bytes.Buffer
	cmd.Stderr = &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		dropSlot(t, slot)
	})

	waitHTTP(t, "http://"+addr+"/healthz", 204)
	// The feed comes up and says so on /metrics.
	deadline := time.Now().Add(15 * time.Second)
	for {
		body := get(t, "http://"+addr+"/metrics")
		if strings.Contains(body, "since_feed_up 1") {
			if !strings.Contains(body, "since_journal_bytes") {
				t.Errorf("stats gauges missing:\n%s", body)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("feed never came up:\n%s\nlogs:\n%s", body, logs.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	resp, err := http.Get("http://" + addr + "/sync/check")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 || resp.Header.Get("Since-Version") == "" {
		t.Errorf("unauthenticated check = %d, Since-Version %q", resp.StatusCode, resp.Header.Get("Since-Version"))
	}
	// Journal files are private.
	if fi, err := os.Stat(filepath.Join(dir, "data", "since.db")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("journal mode = %v %v", fi.Mode(), err)
	}

	// SIGTERM is a clean shutdown: exit 0.
	cmd.Process.Signal(syscall.SIGTERM)
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case err := <-exited:
		if err != nil {
			t.Errorf("serve exited with %v\n%s", err, logs.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("serve did not stop on SIGTERM\n%s", logs.String())
	}
	// Logs are JSON when stderr is not a terminal. Catalog warnings print
	// as plain lines before the logger starts, so the first JSON line is
	// the first line that is not one of them.
	var first string
	for _, l := range strings.Split(logs.String(), "\n") {
		if !strings.HasPrefix(l, "since: warning:") && !strings.HasPrefix(l, "      ") {
			first = l
			break
		}
	}
	var line map[string]any
	if json.Unmarshal([]byte(first), &line) != nil || line["msg"] == nil {
		t.Errorf("first log line is not JSON: %s", first)
	}
}

func dropSlot(t *testing.T, slot string) {
	psql, err := exec.LookPath("psql")
	if err != nil {
		for _, p := range []string{"/usr/lib/postgresql/16/bin/psql", "/usr/lib/postgresql/17/bin/psql"} {
			if _, err := os.Stat(p); err == nil {
				psql = p
			}
		}
	}
	if psql == "" {
		return
	}
	hp := os.Getenv("SINCE_TEST_PG")
	host, port, _ := strings.Cut(hp, ":")
	for i := 0; i < 20; i++ {
		c := exec.Command(psql, "-h", host, "-p", port, "-U", "postgres", "-d", "app", "-qtc",
			"SELECT pg_drop_replication_slot('"+slot+"') FROM pg_replication_slots WHERE slot_name = '"+slot+"' AND NOT active")
		c.Run()
		out, _ := exec.Command(psql, "-h", host, "-p", port, "-U", "postgres", "-d", "app", "-qtAc",
			"SELECT count(*) FROM pg_replication_slots WHERE slot_name = '"+slot+"'").Output()
		if strings.TrimSpace(string(out)) == "0" {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func waitHTTP(t *testing.T, url string, want int) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if resp, err := http.Get(url); err == nil {
			resp.Body.Close()
			if resp.StatusCode == want {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s never returned %d", url, want)
}

func get(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var b bytes.Buffer
	b.ReadFrom(resp.Body)
	return b.String()
}

// fakeSMTP receives messages without TLS or AUTH, like a local relay.
type fakeSMTP struct {
	addr string
	mu   sync.Mutex
	got  []string
}

func startSMTP(t *testing.T) *fakeSMTP {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	f := &fakeSMTP{addr: ln.Addr().String()}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				r := bufio.NewReader(c)
				say := func(s string) { c.Write([]byte(s + "\r\n")) }
				say("220 fake")
				var data strings.Builder
				inData := false
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if inData {
						if line == ".\r\n" {
							inData = false
							f.mu.Lock()
							f.got = append(f.got, data.String())
							f.mu.Unlock()
							data.Reset()
							say("250 ok")
						} else {
							data.WriteString(line)
						}
						continue
					}
					switch cmd := strings.ToUpper(strings.TrimSpace(line)); {
					case strings.HasPrefix(cmd, "DATA"):
						inData = true
						say("354 go")
					case strings.HasPrefix(cmd, "QUIT"):
						say("221 bye")
						return
					default:
						say("250 ok")
					}
				}
			}(c)
		}
	}()
	return f
}

func (f *fakeSMTP) messages() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.got...)
}

const setupConfig = `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "secret:0123456789abcdef0123456789abcdef" },
  "defaults": { "scopes": { "tenant_id": true } },
  "feed": { "publication": "my_pub" },
  "tables": { "sites": {}, "employees": {}, "audits": {} }%s
}`

// noDB clears every connection variable the test environment may carry.
var noDB = []string{"SYNC_DB_TYPE=", "SYNC_DB_HOST=", "SYNC_DB_PORT=", "SYNC_DB_NAME=", "SYNC_DB_USER=",
	"SYNC_DB_PASSWORD=", "SYNC_DB_SCHEMA=", "SYNC_DB_TLS=", "DATABASE_URL="}

// since setup prints and never connects: the environment points at a port
// nothing listens on and it still succeeds.
func TestSetupPrintsSQLWithoutConnecting(t *testing.T) {
	cfg := writeConfig(t, fmt.Sprintf(setupConfig, ""))
	out, errOut, code := since(t, dbEnv(), "setup", "-config", cfg)
	if code != 0 {
		t.Fatalf("setup exit %d: %s", code, errOut)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS since.since_changes (",
		`GRANT SELECT, INSERT, UPDATE, DELETE ON since.since_changes TO "since_rw";`,
		`CREATE PUBLICATION "my_pub" FOR TABLE "public"."audits", "public"."employees", "public"."sites" WITH (publish = 'insert, update, delete, truncate');`,
		`ALTER PUBLICATION "my_pub" ADD TABLE "public"."audits";`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q:\n%s", want, out)
		}
	}
	again, _, _ := since(t, dbEnv(), "setup", "--config", cfg)
	if again != out {
		t.Error("two runs printed different SQL")
	}
	if _, errOut, code := since(t, nil, "frobnicate"); code != 2 || !strings.Contains(errOut, "setup ") {
		t.Errorf("usage should list setup: %d %s", code, errOut)
	}
}

func TestSetupRoleResolution(t *testing.T) {
	cfg := writeConfig(t, fmt.Sprintf(setupConfig, ""))
	role := func(env []string, args ...string) (string, int, string) {
		out, errOut, code := since(t, append(append([]string{}, noDB...), env...), append([]string{"setup", "-config", cfg}, args...)...)
		for _, l := range strings.Split(out, "\n") {
			if r, ok := strings.CutPrefix(l, "GRANT USAGE ON SCHEMA since TO "); ok {
				return strings.TrimSuffix(r, ";"), code, errOut
			}
		}
		return "", code, errOut
	}
	// Only the user variable: no complete database environment needed.
	if r, code, e := role([]string{"SYNC_DB_USER=envrole"}); code != 0 || r != `"envrole"` {
		t.Errorf("env role = %q %d %s", r, code, e)
	}
	// The flag wins over the environment.
	if r, code, e := role([]string{"SYNC_DB_USER=envrole"}, "-role", "flagrole"); code != 0 || r != `"flagrole"` {
		t.Errorf("flag role = %q %d %s", r, code, e)
	}
	// DATABASE_URL carries a user too.
	if r, code, e := role([]string{"DATABASE_URL=postgres://urlrole:pw@db.example.com:5432/app"}); code != 0 || r != `"urlrole"` {
		t.Errorf("url role = %q %d %s", r, code, e)
	}
	// Neither: say how to fix it.
	if _, code, e := role(nil); code != 1 || !strings.Contains(e, "pass -role NAME or set SYNC_DB_USER") {
		t.Errorf("no role = %d %s", code, e)
	}
	// Not a Postgres database.
	if _, code, e := role([]string{"DATABASE_URL=mongodb://u:p@db.example.com/app"}); code != 1 || !strings.Contains(e, "prints SQL for Postgres") {
		t.Errorf("mongodb = %d %s", code, e)
	}
}

func TestSetupSchemaResolution(t *testing.T) {
	tableLine := func(cfgBody string, env ...string) string {
		cfg := writeConfig(t, cfgBody)
		out, errOut, code := since(t, append(append([]string{}, noDB...), env...), "setup", "-config", cfg, "-role", "r")
		if code != 0 {
			t.Fatalf("setup exit %d: %s", code, errOut)
		}
		for _, l := range strings.Split(out, "\n") {
			if strings.Contains(l, "ALTER PUBLICATION") && strings.Contains(l, "ADD TABLE") {
				return l
			}
		}
		t.Fatalf("no ADD TABLE in:\n%s", out)
		return ""
	}
	plain := fmt.Sprintf(setupConfig, "")
	if l := tableLine(plain); !strings.Contains(l, `"public"."audits"`) {
		t.Errorf("default schema: %s", l)
	}
	if l := tableLine(plain, "SYNC_DB_SCHEMA=fromenv"); !strings.Contains(l, `"fromenv"."audits"`) {
		t.Errorf("env schema: %s", l)
	}
	withSchema := fmt.Sprintf(setupConfig, `, "schema": "fromconfig"`)
	if l := tableLine(withSchema, "SYNC_DB_SCHEMA=fromenv"); !strings.Contains(l, `"fromconfig"."audits"`) || strings.Contains(l, "fromenv") {
		t.Errorf("config schema must win: %s", l)
	}
}

// Setup needs no secrets: references the environment does not resolve are
// left alone, and the help says so.
func TestSetupNeedsNoSecrets(t *testing.T) {
	cfg := writeConfig(t, `{
  "auth": { "issuer": "${AUTH_ISSUER}", "jwks": "file:///nonexistent/jwks.json" },
  "alerts": { "email": { "smtp": "smtp://u:${SMTP_PASSWORD}@mail.example.com:587", "from": "ops@example.com", "to": ["a@example.com"] } },
  "defaults": { "scopes": { "tenant_id": true } },
  "tables": { "sites": {} }
}`)
	env := append(append([]string{}, noDB...), "AUTH_ISSUER=", "SMTP_PASSWORD=")
	out, errOut, code := since(t, append(env, "SYNC_DB_USER=r"), "setup", "-config", cfg)
	if code != 0 || !strings.Contains(out, `"public"."sites"`) {
		t.Fatalf("setup with unresolved references = %d %s\n%s", code, errOut, out)
	}
	// check-config still needs them.
	if _, _, code := since(t, dbEnv(), "check-config", "-offline", "-config", cfg); code == 0 {
		t.Error("check-config must still require the references")
	}
	_, help, _ := since(t, nil, "setup", "-h")
	for _, want := range []string{"needs no secrets", "psql -v ON_ERROR_STOP=1", "since-setup.sql"} {
		if !strings.Contains(help, want) {
			t.Errorf("setup help is missing %q:\n%s", want, help)
		}
	}
}

func TestSetupRejectsBadConfig(t *testing.T) {
	cfg := writeConfig(t, `{"mode": "sideways"}`)
	_, errOut, code := since(t, dbEnv(), "setup", "-config", cfg)
	if code != 1 || !strings.Contains(errOut, "mode") {
		t.Errorf("bad config = %d %s", code, errOut)
	}
	_, _, code = since(t, dbEnv(), "setup", "-nonsense")
	if code != 2 {
		t.Errorf("bad flag exit = %d, want 2", code)
	}
}
