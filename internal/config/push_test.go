package config

import (
	"strconv"
	"testing"
	"time"
)

func TestPushDefaults(t *testing.T) {
	cfg := mustParse(t, minimal)
	p := cfg.Push
	if p.LockTimeoutSeconds != 5 || p.TransactionSeconds != 30 || p.MaxConcurrent != 8 {
		t.Errorf("defaults = %+v", p)
	}
	if p.LockTimeout() != 5*time.Second || p.Transaction() != 30*time.Second {
		t.Errorf("durations = %v %v", p.LockTimeout(), p.Transaction())
	}
	// The in-flight cap follows the write pool: its size minus two, at least one.
	for _, tc := range []struct{ write, want int }{{10, 8}, {3, 1}, {2, 1}, {1, 1}, {50, 48}} {
		cfg := mustParse(t, changesSrc(`, "connections": { "write": `+strconv.Itoa(tc.write)+` }`))
		if cfg.Push.MaxConcurrent != tc.want {
			t.Errorf("write %d: maxConcurrent = %d, want %d", tc.write, cfg.Push.MaxConcurrent, tc.want)
		}
	}
	cfg = mustParse(t, changesSrc(`, "push": { "lockTimeoutSeconds": 2, "transactionSeconds": 9, "maxConcurrent": 3 }`))
	if p := cfg.Push; p.LockTimeoutSeconds != 2 || p.TransactionSeconds != 9 || p.MaxConcurrent != 3 {
		t.Errorf("overrides = %+v", p)
	}
}

// A key in the file with zero or a negative value is a mistake, not a
// request for the default.
func TestPushZeroIsRejected(t *testing.T) {
	for _, tc := range []struct{ field, want string }{
		{`"lockTimeoutSeconds": 0`, "push.lockTimeoutSeconds: 0 is not allowed; omit it for the default (5)"},
		{`"lockTimeoutSeconds": -1`, "push.lockTimeoutSeconds: -1 is not allowed; omit it for the default (5)"},
		{`"transactionSeconds": 0`, "push.transactionSeconds: 0 is not allowed; omit it for the default (30)"},
		{`"maxConcurrent": 0`, "push.maxConcurrent: 0 is not allowed; omit it for the default (the write connection cap minus 2, at least 1)"},
		{`"maxConcurrent": -4`, "push.maxConcurrent: -4 is not allowed; omit it for the default"},
		{`"lockTimeoutSeconds": 99999`, "push.lockTimeoutSeconds: must be from 1 to 3600 seconds"},
		{`"maxConcurrent": 501`, "push.maxConcurrent: must be from 1 to 500"},
		{`"lockTimeout": 5`, `push: unknown field "lockTimeout"`},
	} {
		wantError(t, changesSrc(`, "push": { `+tc.field+` }`), Resolver{}, tc.want)
	}
	mustParse(t, changesSrc(`, "push": {}`))
}

// A file that still has the old journal section is refused, naming each
// removed key and the setting that replaces the file's place.
func TestJournalSectionIsRefused(t *testing.T) {
	wantError(t, changesSrc(`, "journal": { "path": "since.db" }`), Resolver{},
		"journal"+".path: was removed with the old journal", "changes.localJournal")
	wantError(t, changesSrc(`, "journal": { "retentionHours": 72, "deletedKeyDays": 30 }`), Resolver{},
		"journal"+".deletedKeyDays: was removed", "journal"+".retentionHours: was removed")
	wantError(t, changesSrc(`, "journal": {}`), Resolver{}, "journal: was removed")
}
