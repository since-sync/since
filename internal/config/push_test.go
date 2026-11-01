package config

import (
	"path/filepath"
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

// The local journal is a copy in a file of its own: naming the old
// journal's file for both is refused, however the path is spelled.
func TestLocalJournalSameFileAsJournalIsRefused(t *testing.T) {
	dir := t.TempDir()
	same := filepath.Join(dir, "since.db")
	wantError(t, changesSrc(`, "journal": { "path": "`+same+`" }, "changes": { "localJournal": "`+same+`" }`), Resolver{},
		"changes.localJournal:", "is the same file as journal.path")
	wantError(t, changesSrc(`, "journal": { "path": "`+same+`" }, "changes": { "localJournal": "`+dir+`/./sub/../since.db" }`), Resolver{},
		"is the same file as journal.path")
	wantError(t, changesSrc(`, "journal": { "path": "x.db" }, "changes": { "localJournal": "./x.db" }`), Resolver{},
		"is the same file as journal.path")

	// Different files, the defaults, and no local journal are fine.
	mustParse(t, changesSrc(`, "journal": { "path": "`+same+`" }, "changes": { "localJournal": "`+filepath.Join(dir, "local.db")+`" }`))
	mustParse(t, changesSrc(`, "journal": { "path": "`+same+`" }, "changes": { "localJournal": false }`))
	cfg := mustParse(t, minimal)
	if cfg.Journal.Path == cfg.Changes.LocalJournal.Path {
		t.Errorf("the defaults name one file: %q", cfg.Journal.Path)
	}
}
