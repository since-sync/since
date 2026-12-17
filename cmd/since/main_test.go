package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	_ "github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/local"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/postgres"
	"github.com/since-sync/since/internal/observe"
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
		"changes: table since.since_changes, retention 90d, batches of 5000 rows, lease 15s renewed every 5s, local journal since-changes.db",
		"any audience (set auth.audience"} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q:\n%s", want, out)
		}
	}
}

// check-config shows the push limits in pull-push mode, and refuses a file
// that still has the removed journal section.
func TestCheckConfigPushLimitsAndRemovedJournal(t *testing.T) {
	push := strings.Replace(strings.Replace(baseConfig, `"mode": "pull"`, `"mode": "pull-push"`, 1), `"exclude": ["password_hash"]`, `"exclude": ["password_hash"], "conflictResolution": "client"`, 1)
	cfg := writeConfig(t, fmt.Sprintf(push, `, "push": { "lockTimeoutSeconds": 2 }`))
	out, errOut, code := since(t, dbEnv(), "check-config", "--offline", "--config", cfg)
	if code != 0 || !strings.Contains(out, "push: waits at most 2s for a locked row, 30s per transaction, 8 in flight at most") {
		t.Errorf("push line: exit %d\n%s\n%s", code, out, errOut)
	}
	if out, _, _ := since(t, dbEnv(), "check-config", "--offline", "--config", writeConfig(t, fmt.Sprintf(baseConfig, ""))); strings.Contains(out, "  push:") {
		t.Errorf("a pull-only server shows push limits:\n%s", out)
	}

	cfg = writeConfig(t, fmt.Sprintf(baseConfig, `, "journal": { "path": "since.db" }`))
	_, errOut, code = since(t, dbEnv(), "check-config", "--offline", "--config", cfg)
	if code != 1 || !strings.Contains(errOut, "journal"+".path: was removed") || !strings.Contains(errOut, "changes.localJournal") {
		t.Errorf("the removed journal key: exit %d\n%s", code, errOut)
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
		!strings.Contains(msgs[0], "Every 1440 minutes") {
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
  "changes": { "localJournal": "`+filepath.Join(dir, "data", "local.db")+`" },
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
			// Memory is read from /proc, so only Linux reports it; disk
			// space is known on Linux and macOS. The test config keeps a
			// local journal, so its disk is watched.
			var wantGauges []string
			if runtime.GOOS == "linux" {
				wantGauges = append(wantGauges, "since_process_memory_bytes")
			}
			if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
				wantGauges = append(wantGauges, "since_disk_free_bytes", "since_disk_total_bytes")
			}
			for _, g := range wantGauges {
				if !strings.Contains(body, g) {
					t.Errorf("stats gauge %s missing:\n%s", g, body)
				}
			}
			// The feed also writes since_changes: this instance takes the
			// lease and the three gauges say so.
			for !strings.Contains(body, "since_changes_lease_held 1") {
				if time.Now().After(deadline) {
					t.Fatalf("the writer lease was never held:\n%s\nlogs:\n%s", body, logs.String())
				}
				time.Sleep(100 * time.Millisecond)
				body = get(t, "http://"+addr+"/metrics")
			}
			for _, want := range []string{"# TYPE since_changes_applied_through gauge", "# TYPE since_changes_feed_lag_seconds gauge", "# TYPE since_changes_lease_held gauge",
				"# TYPE since_changes_caught_up gauge", "# TYPE since_changes_last_keepalive_age_seconds gauge",
				"# TYPE since_changes_oldest_unapplied_commit_timestamp_seconds gauge", "# TYPE since_changes_failed_sessions_total counter"} {
				if !strings.Contains(body, want) {
					t.Errorf("missing %q in:\n%s", want, body)
				}
			}
			if !strings.Contains(logs.String(), "writer lease held") || !strings.Contains(logs.String(), `"generation id"`) {
				t.Errorf("the lease owner and generation were not logged:\n%s", logs.String())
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
	// The local journal's file is private.
	// (Without cgo there is no local journal and so no file.)
	if fi, err := os.Stat(filepath.Join(dir, "data", "local.db")); local.Available && (err != nil || fi.Mode().Perm() != 0o600) {
		t.Errorf("local journal mode = %v %v", fi, err)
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
	// It names the process, and the last line says why it ended.
	pid := float64(cmd.Process.Pid)
	if line["msg"] != "since starting" || line["pid"] != pid {
		t.Errorf("first log line = %v, want since starting with pid %v", line, pid)
	}
	exiting := lastLine(t, logs.String(), "since exiting")
	if exiting["reason"] != "signal SIGTERM" || exiting["status"] != float64(0) || exiting["pid"] != pid {
		t.Errorf("exiting line = %v", exiting)
	}
	// A clean stop gives the writer lease up before the process ends, and
	// says so: the next start does not wait for it to expire.
	released := strings.Index(logs.String(), "writer lease released")
	if released < 0 || released > strings.LastIndex(logs.String(), "since exiting") {
		t.Errorf("the lease release was not logged before the exit:\n%s", logs.String())
	}
	hp := os.Getenv("SINCE_TEST_PG")
	host, port, _ := strings.Cut(hp, ":")
	if port == "" {
		port = "5432"
	}
	su, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%s user=postgres password=postgres dbname=app sslmode=disable", host, port))
	if err != nil {
		t.Fatal(err)
	}
	defer su.Close()
	var live bool
	if err := su.QueryRow(`SELECT (data->>'expires')::timestamptz > clock_timestamp() FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'lease'`).Scan(&live); err != nil {
		t.Fatal(err)
	}
	if live {
		t.Error("the writer lease is still live after a clean exit")
	}
}

// lastLine returns the last JSON log line with msg, failing the test when
// there is none.
func lastLine(t *testing.T, logs, msg string) map[string]any {
	t.Helper()
	var found map[string]any
	for _, l := range strings.Split(logs, "\n") {
		var line map[string]any
		if json.Unmarshal([]byte(l), &line) == nil && line["msg"] == msg {
			found = line
		}
	}
	if found == nil {
		t.Fatalf("no %q line in:\n%s", msg, logs)
	}
	return found
}

// serve that cannot start says so in its exiting line, with status 1.
func TestServeLogsWhyItExits(t *testing.T) {
	cfg := writeConfig(t, `{ "mode": "pull-only" }`)
	_, errOut, code := since(t, nil, "serve", "--config", cfg)
	if code != 1 {
		t.Fatalf("exit %d, want 1\n%s", code, errOut)
	}
	line := lastLine(t, errOut, "since exiting")
	if line["reason"] != "the configuration is not valid" || line["status"] != float64(1) || line["pid"] == nil {
		t.Errorf("exiting line = %v", line)
	}
	if start := lastLine(t, errOut, "since starting"); start["pid"] != line["pid"] {
		t.Errorf("starting line = %v", start)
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
	// Neither Postgres, SQL Server nor MongoDB.
	if _, code, e := role([]string{"DATABASE_URL=mysql://u:p@db.example.com/app"}); code != 1 || !strings.Contains(e, "prints SQL for Postgres, T-SQL for SQL Server and a mongosh script for MongoDB") {
		t.Errorf("mysql = %d %s", code, e)
	}
}

// For MongoDB, since setup prints the mongosh script of
// changes.MongoSetupScript, picked by the database type: the database
// from the environment, the role as for Postgres, and the collections
// pushes write.
func TestSetupPrintsMongoScript(t *testing.T) {
	pullPush := writeConfig(t, `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "secret:0123456789abcdef0123456789abcdef" },
  "mode": "pull-push",
  "defaults": { "scopes": { "tenant_id": true }, "conflictResolution": { "strategy": "client" } },
  "tables": { "sites": {}, "employees": {}, "audits": { "writable": false } }
}`)
	pull := writeConfig(t, fmt.Sprintf(setupConfig, ""))
	for _, c := range []struct {
		name string
		cfg  string
		env  []string
		args []string
		want string
	}{
		{"discrete variables", pullPush, []string{"SYNC_DB_TYPE=mongodb", "SYNC_DB_NAME=appdb", "SYNC_DB_USER=envrole"}, nil,
			changes.MongoSetupScript("appdb", "envrole", []string{"employees", "sites"})},
		{"the flag wins", pullPush, []string{"SYNC_DB_TYPE=MongoDB", "SYNC_DB_NAME=appdb", "SYNC_DB_USER=envrole"}, []string{"-role", "flagrole"},
			changes.MongoSetupScript("appdb", "flagrole", []string{"employees", "sites"})},
		{"a URL", pullPush, []string{"DATABASE_URL=mongodb+srv://urlrole:pw@cluster.example.com/fromurl"}, nil,
			changes.MongoSetupScript("fromurl", "urlrole", []string{"employees", "sites"})},
		{"pull only writes nothing", pull, []string{"DATABASE_URL=mongodb://urlrole:pw@db.example.com:27017/fromurl"}, nil,
			changes.MongoSetupScript("fromurl", "urlrole", nil)},
		{"no role", pull, []string{"SYNC_DB_TYPE=mongodb", "SYNC_DB_NAME=appdb"}, nil,
			changes.MongoSetupScript("appdb", "", nil)},
	} {
		out, errOut, code := since(t, append(append([]string{}, noDB...), c.env...), append([]string{"setup", "-config", c.cfg}, c.args...)...)
		if code != 0 || out != c.want {
			t.Errorf("%s: exit %d %s\n%s", c.name, code, errOut, out)
		}
	}
	if _, errOut, code := since(t, append(append([]string{}, noDB...), "SYNC_DB_TYPE=mongodb"), "setup", "-config", pull); code != 1 || !strings.Contains(errOut, "SYNC_DB_NAME") {
		t.Errorf("no database name = %d %s", code, errOut)
	}
	_, help, _ := since(t, nil, "setup", "-h")
	if !strings.Contains(help, "mongosh") {
		t.Errorf("setup help does not mention mongosh:\n%s", help)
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

// A FOR ALL TABLES publication would feed Since its own writes: check-config
// refuses it and names the three steps.
func TestCheckConfigRefusesAllTablesPublication(t *testing.T) {
	hp := os.Getenv("SINCE_TEST_PG")
	if hp == "" {
		t.Skip("SINCE_TEST_PG not set")
	}
	host, port, _ := strings.Cut(hp, ":")
	if port == "" {
		port = "5432"
	}
	su, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%s user=postgres password=postgres dbname=app sslmode=disable", host, port))
	if err != nil {
		t.Fatal(err)
	}
	defer su.Close()
	pub := fmt.Sprintf("since_main_all_%d", rand.Int63())
	if _, err := su.Exec("CREATE PUBLICATION " + pub + " FOR ALL TABLES"); err != nil {
		t.Fatal(err)
	}
	defer su.Exec("DROP PUBLICATION " + pub)

	cfg := writeConfig(t, fmt.Sprintf(baseConfig, `,
  "feed": { "publication": "`+pub+`" }`))
	_, errOut, code := since(t, dbEnv(), "check-config", "--config", cfg)
	if code != 1 {
		t.Fatalf("exit %d, want 1\n%s", code, errOut)
	}
	for _, want := range []string{"FOR ALL TABLES", "(1) stop Since;", `(2) run DROP PUBLICATION "` + pub + `";`, "(3) run `since setup`"} {
		if !strings.Contains(errOut, want) {
			t.Errorf("stderr lacks %q:\n%s", want, errOut)
		}
	}
}

// fakeStore and fakeTx stand in for the Postgres store: only what the
// observing wrapper looks at is implemented.
type fakeStore struct {
	changes.Store
	acquire func() (changes.Lease, bool, error)
	renew   func() (bool, error)
	begin   func() (changes.WriteTx, error)
}

func (f *fakeStore) Acquire(context.Context, string, time.Duration) (changes.Lease, bool, error) {
	return f.acquire()
}
func (f *fakeStore) Renew(context.Context, string, time.Duration) (bool, error) { return f.renew() }
func (f *fakeStore) Release(context.Context, string) error                      { return nil }
func (f *fakeStore) Begin(context.Context, string) (changes.WriteTx, error)     { return f.begin() }

type fakeTx struct {
	changes.WriteTx
	commitErr error
}

func (*fakeTx) Upsert(context.Context, []changes.Entry) error { return nil }
func (*fakeTx) MarkDeleted(context.Context, string, string, string, int64, int64, time.Time) error {
	return nil
}
func (*fakeTx) MarkTableDeleted(context.Context, string, int64, time.Time, int) (int, int64, int64, error) {
	return 3, 1, 3, nil
}
func (*fakeTx) SetAppliedThrough(context.Context, int64) error { return nil }
func (f *fakeTx) Commit(context.Context) error                 { return f.commitErr }

func TestObservedStoreReportsGauges(t *testing.T) {
	obs := observe.New(slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	obs.TrackChanges()
	m := obs.Metrics()
	tx := &fakeTx{}
	renewOK := true
	st := &observedStore{
		Store: &fakeStore{
			acquire: func() (changes.Lease, bool, error) {
				return changes.Lease{Owner: "me", Generation: 4, GenerationID: "abcd"}, true, nil
			},
			renew: func() (bool, error) { return renewOK, nil },
			begin: func() (changes.WriteTx, error) { return tx, nil },
		},
		obs: obs, log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	ctx := context.Background()

	if _, ok, err := st.Acquire(ctx, "me", time.Minute); !ok || err != nil || m.Value(observe.GaugeChangesLeaseHeld) != 1 {
		t.Fatalf("acquire: ok %v err %v lease_held %v", ok, err, m.Value(observe.GaugeChangesLeaseHeld))
	}

	// A transaction that writes entries and moves applied_through reports
	// it when it commits.
	w, err := st.Begin(ctx, "me")
	if err != nil {
		t.Fatal(err)
	}
	w.Upsert(ctx, []changes.Entry{{ChangedAt: time.Now()}})
	w.SetAppliedThrough(ctx, 17)
	if m.Value(observe.GaugeChangesAppliedThrough) != 0 {
		t.Error("applied_through moved before the commit")
	}
	if err := w.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := m.Value(observe.GaugeChangesAppliedThrough); got != 17 {
		t.Errorf("applied_through = %v, want 17", got)
	}

	// A batch that does not move applied_through reports nothing; one that
	// fails to commit reports nothing either.
	w, _ = st.Begin(ctx, "me")
	w.MarkDeleted(ctx, "t", "d", "s", 1, 1, time.Now())
	w.Commit(ctx)
	if m.Value(observe.GaugeChangesAppliedThrough) != 17 {
		t.Error("a batch without a final write changed the gauges")
	}
	tx.commitErr = errors.New("boom")
	w, _ = st.Begin(ctx, "me")
	w.MarkTableDeleted(ctx, "t", 1, time.Now(), 10)
	w.SetAppliedThrough(ctx, 99)
	if err := w.Commit(ctx); err == nil {
		t.Fatal("commit error swallowed")
	}
	if m.Value(observe.GaugeChangesAppliedThrough) != 17 {
		t.Error("a failed commit moved applied_through")
	}
	if m.Value(observe.GaugeChangesLeaseHeld) != 1 {
		t.Error("a failed commit that is not a fence lost the lease gauge")
	}

	// Losing the lease, by any route, drops the gauge.
	tx.commitErr = changes.ErrLeaseLost
	w, _ = st.Begin(ctx, "me")
	if err := w.Commit(ctx); !errors.Is(err, changes.ErrLeaseLost) || m.Value(observe.GaugeChangesLeaseHeld) != 0 {
		t.Errorf("fenced commit: err %v lease_held %v", err, m.Value(observe.GaugeChangesLeaseHeld))
	}
	st.Acquire(ctx, "me", time.Minute)
	renewOK = false
	if ok, _ := st.Renew(ctx, "me", time.Minute); ok || m.Value(observe.GaugeChangesLeaseHeld) != 0 {
		t.Errorf("lost renewal: ok %v lease_held %v", ok, m.Value(observe.GaugeChangesLeaseHeld))
	}
	st.Acquire(ctx, "me", time.Minute)
	st.Store.(*fakeStore).begin = func() (changes.WriteTx, error) { return nil, changes.ErrRestored }
	if _, err := st.Begin(ctx, "me"); !errors.Is(err, changes.ErrRestored) || m.Value(observe.GaugeChangesLeaseHeld) != 0 {
		t.Errorf("restored: err %v lease_held %v", err, m.Value(observe.GaugeChangesLeaseHeld))
	}
	st.Acquire(ctx, "me", time.Minute)
	st.Release(ctx, "me")
	if m.Value(observe.GaugeChangesLeaseHeld) != 0 {
		t.Error("release left lease_held at 1")
	}
}

func TestInstanceID(t *testing.T) {
	host, _ := os.Hostname()
	a, b := instanceID(), instanceID()
	if a == b {
		t.Errorf("two instance ids are equal: %s", a)
	}
	if !strings.HasPrefix(a, host+"-") || len(a) != len(host)+1+8 {
		t.Errorf("instance id %q is not the host name %q and 8 hex digits", a, host)
	}
}

// The Postgres connector keeps since_changes: serve finds its store.
var _ changeStorer = (*postgres.Connector)(nil)

// fakeConn and fakeFeed stand in for the Postgres connector and feed:
// the progress the gauges read is set by hand under a mutex.
type fakeConn struct{}

func (fakeConn) ChangeStore(time.Duration) changes.Store { return nil }

type fakeFeed struct {
	mu      sync.Mutex
	caught  bool
	oldest  time.Time
	running bool
	started time.Time
	written int64
}

func (f *fakeFeed) WriteChanges(changes.Store, string) {}
func (f *fakeFeed) CaughtUp() bool                     { f.mu.Lock(); defer f.mu.Unlock(); return f.caught }
func (f *fakeFeed) OldestUnapplied() (time.Time, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.oldest, !f.oldest.IsZero()
}
func (f *fakeFeed) LastKeepalive() time.Time { return time.Now() }
func (f *fakeFeed) LastApplied() (time.Time, time.Time) {
	return time.Time{}, time.Time{}
}
func (f *fakeFeed) Rebuild() (bool, time.Time, int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.running, f.started, f.written
}
func (f *fakeFeed) set(fn func(*fakeFeed)) { f.mu.Lock(); fn(f); f.mu.Unlock() }

// The wrapper reports a rebuild's running flag and rows written from the
// feed, and the lag gauge during a rebuild is the age of its start.
func TestWireChangesReportsRebuild(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	obs := observe.New(log, nil)
	m := obs.Metrics()
	feed := &fakeFeed{}
	if owner, store := wireChanges(fakeConn{}, feed, time.Minute, obs, log); owner == "" || store == nil {
		t.Fatalf("wireChanges = %q %v", owner, store)
	}
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatalf("%s:\n%s", what, m.Render())
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitFor("series at zero", func() bool {
		return strings.Contains(m.Render(), "since_changes_rebuild_running 0")
	})

	start := time.Now().Add(-45 * time.Second)
	feed.set(func(f *fakeFeed) { f.running, f.started, f.written, f.oldest = true, start, 120, start })
	waitFor("running and written", func() bool {
		return m.Value(observe.GaugeChangesRebuildRunning) == 1 && m.Value(observe.CounterChangesRebuildRowsWritten) == 120
	})
	if lag := m.Value(observe.GaugeChangesFeedLag); lag < 45 || lag > 60 {
		t.Errorf("lag during a rebuild = %v, want the age of its start (about 45)", lag)
	}
	if m.Value(observe.GaugeChangesOldestUnapplied) != float64(start.UnixNano())/1e9 {
		t.Errorf("oldest unapplied is not the rebuild start: %s", m.Render())
	}

	feed.set(func(f *fakeFeed) { f.running, f.written, f.oldest, f.caught = false, 150, time.Time{}, true })
	waitFor("finished", func() bool {
		return m.Value(observe.GaugeChangesRebuildRunning) == 0 && m.Value(observe.CounterChangesRebuildRowsWritten) == 150
	})
	if m.Value(observe.GaugeChangesFeedLag) != 0 {
		t.Errorf("lag after the rebuild = %v", m.Value(observe.GaugeChangesFeedLag))
	}
}

// reportRebuild reports once at start, on every tick, and a last time
// when its context ends.
func TestReportRebuildFinalReport(t *testing.T) {
	obs := observe.New(slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	obs.TrackChanges()
	feed := &fakeFeed{running: true, started: time.Now(), written: 5}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { reportRebuild(ctx, feed, obs, time.Hour); close(done) }()
	m := obs.Metrics()
	for m.Value(observe.GaugeChangesRebuildRunning) != 1 {
		time.Sleep(10 * time.Millisecond)
	}
	feed.set(func(f *fakeFeed) { f.running, f.written = false, 9 })
	cancel()
	<-done
	if m.Value(observe.GaugeChangesRebuildRunning) != 0 || m.Value(observe.CounterChangesRebuildRowsWritten) != 9 {
		t.Errorf("after the last report: %s", m.Render())
	}
}

// originStore is a change store that is also a page source for the local
// journal, with one entry to copy.
type originStore struct {
	changes.Store
	mu      sync.Mutex
	applied int64
}

func (o *originStore) Page(context.Context, []string, changes.Position, int64, int, bool) ([]changes.Entry, error) {
	return nil, errors.New("the database was asked")
}
func (o *originStore) HasChanges(context.Context, []string, changes.Position, int64) (bool, error) {
	return false, errors.New("the database was asked")
}
func (o *originStore) Identity(context.Context) (string, error) { return "id", nil }
func (o *originStore) AppliedThrough(context.Context) (int64, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.applied, nil
}
func (o *originStore) PurgeHorizon(context.Context) (int64, error) { return 0, nil }
func (o *originStore) Generations(context.Context) ([]changes.Generation, error) {
	return []changes.Generation{{Number: 1, ID: "0123456789abcdef", Start: 1}}, nil
}
func (o *originStore) EntriesAfter(_ context.Context, after, upTo int64, _ int) ([]changes.Entry, error) {
	if after >= 1 || upTo < 1 {
		return nil, nil
	}
	return []changes.Entry{{SourceTable: "t", DocID: "1", Scope: "*", Edits: 1, Position: 1, Txn: 1}}, nil
}

func TestWirePageSource(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	dir := t.TempDir()
	ch := func(local config.LocalJournal) config.Changes {
		return config.Changes{LocalJournal: local, LocalPollMillis: 10, BatchRows: 10}
	}

	// No change store: nothing to select pages from.
	if src, j := wirePageSource(context.Background(), nil, ch(config.LocalJournal{Path: filepath.Join(dir, "a.db")}), log); src != nil || j != nil {
		t.Errorf("no store: %v %v", src, j)
	}

	// Off: the database source itself, found through the wrapper.
	origin := &originStore{applied: 1}
	wrapped := &observedStore{Store: origin}
	if src, j := wirePageSource(context.Background(), wrapped, ch(config.LocalJournal{Off: true}), log); src != changes.PageSource(origin) || j != nil {
		t.Errorf("off: %T %v", src, j)
	}

	// Built without cgo the journal cannot open: it stays off and pull
	// reads since_changes, as the docs say.
	if !local.Available {
		if src, j := wirePageSource(context.Background(), wrapped, ch(config.LocalJournal{Path: filepath.Join(dir, "local.db")}), log); src != changes.PageSource(origin) || j != nil {
			t.Errorf("no cgo: %T %v", src, j)
		}
		return
	}

	// On: the local journal, which copies and then answers without the
	// database (the origin's Page fails if it is asked).
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src, j := wirePageSource(ctx, wrapped, ch(config.LocalJournal{Path: filepath.Join(dir, "local.db")}), log)
	if j == nil || src != changes.PageSource(j) {
		t.Fatalf("on: %T %v", src, j)
	}
	deadline := time.Now().Add(10 * time.Second)
	for j.CopiedThrough() != 1 {
		if time.Now().After(deadline) {
			t.Fatal("the local journal did not copy")
		}
		time.Sleep(10 * time.Millisecond)
	}
	page, err := src.Page(ctx, []string{"*"}, changes.Position{}, 1, 10, false)
	if err != nil || len(page) != 1 || page[0].DocID != "1" {
		t.Fatalf("page = %v %v", page, err)
	}

	// A file that cannot be created: the database source, not a failed start.
	blocker := filepath.Join(dir, "blocker")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(blocker, "x.db")
	if src, j := wirePageSource(ctx, wrapped, ch(config.LocalJournal{Path: bad}), log); src != changes.PageSource(origin) || j != nil {
		t.Errorf("unopenable: %T %v", src, j)
	}
}

// quickstart/since-setup.sql is what `since setup` prints for the to-do
// example. Postgres applies it when the quickstart's database is first
// created, so it must be what this build would print. To refresh it:
//
//	SYNC_DB_TYPE=postgres ./since setup --config examples/todo/since.json --role since > quickstart/since-setup.sql
func TestQuickstartSetupSQLIsCurrent(t *testing.T) {
	want, err := os.ReadFile(filepath.Join("..", "..", "quickstart", "since-setup.sql"))
	if err != nil {
		t.Fatal(err)
	}
	out, errOut, code := since(t, []string{"SYNC_DB_TYPE=postgres"}, "setup",
		"--config", filepath.Join("..", "..", "examples", "todo", "since.json"), "--role", "since")
	if code != 0 {
		t.Fatalf("setup exit %d: %s", code, errOut)
	}
	if out != string(want) {
		t.Error("quickstart/since-setup.sql is out of date: run the command in this test's comment and commit the result")
	}
}
