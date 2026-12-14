package postgres

import (
	"encoding/json"
	"strings"
	"testing"
)

// logLines returns the JSON log lines with the given msg, oldest first.
func (e *e2e) logLines(msg string) []map[string]any {
	e.t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(e.logs.String(), "\n") {
		var m map[string]any
		if l == "" || json.Unmarshal([]byte(l), &m) != nil {
			continue
		}
		if m["msg"] == msg {
			out = append(out, m)
		}
	}
	return out
}

// needFields fails unless the line has every field, and none of the others
// listed as absent.
func needFields(t *testing.T, line map[string]any, present, absent []string) {
	t.Helper()
	for _, k := range present {
		if _, ok := line[k]; !ok {
			t.Errorf("%v: field %q missing", line["msg"], k)
		}
	}
	for _, k := range absent {
		if _, ok := line[k]; ok {
			t.Errorf("%v: field %q should not be there", line["msg"], k)
		}
	}
}

// Every pull page and push is one info line saying who synced and how
// much; a check is a debug line until log.checks lifts it.
func TestE2ERequestLines(t *testing.T) {
	e := newE2E(t)
	tok := e.tokenWith(map[string]any{"did": "phone-1"}, "tenant_id:42", "site_id:7")

	// A first sync, two pages of one row each.
	code, p1 := e.doWith("GET", "/sync/pull?limit=1", tok, nil, map[string]string{"Since-Protocol": "3"})
	if code != 200 {
		t.Fatalf("pull: %d %v", code, p1)
	}
	if code, _ := e.do("GET", "/sync/pull?limit=1&cursor="+p1["cursor"].(string), tok, nil); code != 200 {
		t.Fatalf("second page: %d", code)
	}
	pulls := e.logLines("pull")
	if len(pulls) != 2 {
		t.Fatalf("%d pull lines, want one per page:\n%s", len(pulls), e.logs.String())
	}
	first, second := pulls[0], pulls[1]
	needFields(t, first, []string{"time", "level", "sub", "device", "device_source", "scopes", "from_position", "to_position",
		"rows", "tables", "bytes", "protocol", "duration_ms", "status"}, nil)
	if first["level"] != "INFO" || first["sub"] != "ana" || first["device"] != "phone-1" || first["device_source"] != "token" ||
		first["scopes"] != float64(2) || first["from_position"] != "start" || first["rows"] != float64(1) ||
		first["tables"] != float64(1) || first["protocol"] != "3" || first["status"] != float64(200) || first["bytes"].(float64) <= 0 {
		t.Errorf("first pull line = %v", first)
	}
	if first["to_position"] == "start" || second["from_position"] != first["to_position"] {
		t.Errorf("positions do not chain: %v then %v", first, second)
	}
	// Scope values and row values never reach the log.
	for _, secret := range []string{"tenant_id:42", `"site_id`} {
		if strings.Contains(e.logs.String(), secret) {
			t.Errorf("log carries %s:\n%s", secret, e.logs.String())
		}
	}

	// A push: one applied, one rejected (site 8, outside the token).
	code, body := e.doWith("POST", "/sync/push", tok, map[string]any{"changes": []any{
		map[string]any{"table": "employees", "key": map[string]any{"id": uid(1)}, "values": map[string]any{"title": "Supervisor"}},
		map[string]any{"table": "employees", "key": map[string]any{"id": uid(3)}, "values": map[string]any{"title": "X"}},
	}}, map[string]string{"Since-Device": "ignored"})
	if code != 200 {
		t.Fatalf("push: %d %v", code, body)
	}
	t.Cleanup(func() { e.reader.db.Exec(`UPDATE employees SET title = 'Tech' WHERE id = u(1)`) })
	pushes := e.logLines("push")
	if len(pushes) != 1 {
		t.Fatalf("%d push lines:\n%s", len(pushes), e.logs.String())
	}
	needFields(t, pushes[0], []string{"sub", "device", "device_source", "rows", "applied", "rejected", "conflict", "bytes", "duration_ms", "status"},
		[]string{"scopes", "from_position", "tables"})
	if pushes[0]["applied"] != float64(1) || pushes[0]["rejected"] != float64(1) || pushes[0]["conflict"] != float64(0) {
		t.Errorf("push counts = %v", pushes[0])
	}
	if pushes[0]["rows"] != float64(2) || pushes[0]["device"] != "phone-1" || pushes[0]["status"] != float64(200) ||
		pushes[0]["applied"].(float64)+pushes[0]["rejected"].(float64)+pushes[0]["conflict"].(float64) != 2 {
		t.Errorf("push line = %v", pushes[0])
	}
	m := e.obs.Metrics()
	if got := m.Value("since_push_rows_total", "status", "applied") + m.Value("since_push_rows_total", "status", "rejected") +
		m.Value("since_push_rows_total", "status", "conflict"); got != 2 {
		t.Errorf("since_push_rows_total adds to %v, want 2", got)
	}
	if m.Value("since_pull_rows_total") != 2 || m.Value("since_pull_bytes_total") <= 0 {
		t.Errorf("pull counters: rows %v bytes %v", m.Value("since_pull_rows_total"), m.Value("since_pull_bytes_total"))
	}
	// The existing per-row lines stay.
	if len(e.logLines("push rejected"))+len(e.logLines("push conflict")) == 0 {
		t.Error("the per-row line for a refused change is gone")
	}

	// Checks: hidden at the default level, an info line with log.checks.
	steady := e.steady(tok)
	if code, _ := e.do("GET", "/sync/check?cursor="+steady, tok, nil); code != 200 {
		t.Fatalf("check: %d", code)
	}
	if n := len(e.logLines("check")); n != 0 {
		t.Fatalf("a check was logged at the default level (%d lines)", n)
	}
	e.obs.SetLogChecks(true)
	e.do("GET", "/sync/check?cursor="+steady, tok, nil)
	checks := e.logLines("check")
	if len(checks) != 1 {
		t.Fatalf("%d check lines with log.checks:\n%s", len(checks), e.logs.String())
	}
	needFields(t, checks[0], []string{"sub", "device", "device_source", "scopes", "from_position", "to_position", "bytes", "protocol", "duration_ms", "status"},
		[]string{"rows", "tables", "pages_left"})
	if checks[0]["level"] != "INFO" || checks[0]["device"] != "phone-1" {
		t.Errorf("check line = %v", checks[0])
	}
}

// A failing request carries the same identity fields as the request line,
// so a grep by device finds the whole story.
func TestE2EErrorLinesCarryTheDevice(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	code, _ := e.doWith("GET", "/sync/pull?limit=0", tok, nil, map[string]string{"Since-Device": "tablet-9"})
	if code != 400 {
		t.Fatalf("limit 0: %d", code)
	}
	lines := e.logLines("pull")
	if len(lines) != 1 || lines[0]["status"] != float64(400) || lines[0]["device"] != "tablet-9" || lines[0]["device_source"] != "header" {
		t.Errorf("failed pull line = %v", lines)
	}
}
