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
