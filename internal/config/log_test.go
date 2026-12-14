package config

import (
	"strings"
	"testing"
)

func TestLogChecksDefaultsOffAndRejectsBadValues(t *testing.T) {
	if mustParse(t, minimal).Log.Checks {
		t.Error("log.checks must default to false")
	}
	if !mustParse(t, changesSrc(`, "log": { "checks": true }`)).Log.Checks {
		t.Error("log.checks: true was not read")
	}
	for src, want := range map[string]string{
		`, "log": { "check": true }`:   `unknown field "check"`,
		`, "log": { "checks": "yes" }`: "log.checks",
	} {
		_, err := Parse([]byte(changesSrc(src)), Resolver{})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", src, err, want)
		}
	}
}

func TestLogFileSettings(t *testing.T) {
	cfg := mustParse(t, minimal)
	l := cfg.Log
	if l.File != "" || l.MaxSizeMB != 10 || l.MaxFiles != 5 || l.MaxAgeDays != 0 || !l.GzipRotated() || !l.ToStderr() {
		t.Errorf("defaults = %+v", l)
	}
	cfg = mustParse(t, changesSrc(`, "log": { "file": "/var/lib/since/log/since.log", "stderr": false, "maxSizeMB": 5, "maxFiles": 4, "maxAgeDays": 30, "compress": false }`))
	l = cfg.Log
	if l.File != "/var/lib/since/log/since.log" || l.ToStderr() || l.MaxSizeMB != 5 || l.MaxFiles != 4 || l.MaxAgeDays != 30 || l.GzipRotated() {
		t.Errorf("read = %+v", l)
	}
	if !mustParse(t, changesSrc(`, "log": { "file": "x.log" }`)).Log.ToStderr() {
		t.Error("stderr should stay on when a file is set")
	}
}

func TestLogFileRejectsBadValues(t *testing.T) {
	for src, want := range map[string]string{
		`, "log": { "file": "x.log", "maxSizeMB": 0 }`:    "log.maxSizeMB: 0 is not allowed; omit it for the default (10)",
		`, "log": { "file": "x.log", "maxFiles": -1 }`:    "log.maxFiles: -1 is not allowed; omit it for the default (5)",
		`, "log": { "file": "x.log", "maxAgeDays": -2 }`:  "log.maxAgeDays: -2 is not allowed",
		`, "log": { "stderr": false }`:                    "log.stderr: false needs log.file",
		`, "log": { "file": " x.log" }`:                   "log.file: must not be padded",
		`, "log": { "file": "x.log", "compress": "yes" }`: "log.compress",
		`, "log": { "file": 3 }`:                          "log.file",
		`, "log": { "file": "x.log", "maxFile": 3 }`:      `unknown field "maxFile"`,
	} {
		_, err := Parse([]byte(changesSrc(src)), Resolver{})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", src, err, want)
		}
	}
}
