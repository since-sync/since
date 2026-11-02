package config

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"
)

func changesSrc(section string) string {
	return `{
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "employees": { "scopes": { "tenant_id": true } } }` + section + `
}`
}

func TestChangesDefaults(t *testing.T) {
	cfg := mustParse(t, minimal)
	ch := cfg.Changes
	if ch.RetentionDays != 90 || ch.BatchRows != 5000 || ch.TransactionSeconds != 30 ||
		ch.LeaseSeconds != 15 || ch.LeaseRenewSeconds != 5 || ch.RetryAfterSeconds != 2 || ch.ProbeRows != 1000 || ch.RemovedTables != "keep" {
		t.Errorf("defaults = %+v", ch)
	}
	if !ch.LocalJournal.Enabled() || ch.LocalJournal.Path != "since-changes.db" {
		t.Errorf("local journal default = %+v", ch.LocalJournal)
	}
	if ch.Lease() != 15*time.Second || ch.LeaseRenew() != 5*time.Second || ch.Transaction() != 30*time.Second ||
		ch.RetryAfter() != 2*time.Second || ch.Retention() != 90*24*time.Hour {
		t.Errorf("durations = %v %v %v %v %v", ch.Lease(), ch.LeaseRenew(), ch.Transaction(), ch.RetryAfter(), ch.Retention())
	}
}

func TestPurgeBatchPause(t *testing.T) {
	if got := mustParse(t, minimal).Changes.PurgeBatchPause(); got != 0 {
		t.Errorf("default pause = %v, want 0", got)
	}
	cfg := mustParse(t, changesSrc(`, "changes": { "purgeBatchPauseMillis": 50 }`))
	if cfg.Changes.PurgeBatchPause() != 50*time.Millisecond {
		t.Errorf("pause = %v, want 50ms", cfg.Changes.PurgeBatchPause())
	}
	if got := mustParse(t, changesSrc(`, "changes": { "purgeBatchPauseMillis": 0 }`)).Changes.PurgeBatchPause(); got != 0 {
		t.Errorf("an explicit 0 gave %v", got)
	}
}

func TestChangesOverrides(t *testing.T) {
	cfg := mustParse(t, changesSrc(`, "changes": {
  "retentionDays": 30, "batchRows": 100, "transactionSeconds": 10,
  "leaseSeconds": 20, "leaseRenewSeconds": 10, "retryAfterSeconds": 5, "localJournal": "/var/lib/since/local.db" }`))
	ch := cfg.Changes
	if ch.RetentionDays != 30 || ch.BatchRows != 100 || ch.TransactionSeconds != 10 ||
		ch.LeaseSeconds != 20 || ch.LeaseRenewSeconds != 10 || ch.RetryAfterSeconds != 5 || ch.LocalJournal.Path != "/var/lib/since/local.db" {
		t.Errorf("overrides = %+v", ch)
	}
}

func TestChangesLocalPollMillis(t *testing.T) {
	if got := mustParse(t, minimal).Changes; got.LocalPollMillis != 250 || got.LocalPoll() != 250*time.Millisecond {
		t.Errorf("default poll = %d (%v)", got.LocalPollMillis, got.LocalPoll())
	}
	cfg := mustParse(t, changesSrc(`, "changes": { "localPollMillis": 40 }`))
	if cfg.Changes.LocalPoll() != 40*time.Millisecond {
		t.Errorf("poll = %v", cfg.Changes.LocalPoll())
	}
	wantError(t, changesSrc(`, "changes": { "localPollMillis": 60001 }`), Resolver{}, "changes.localPollMillis: must be from 1 to 60000 milliseconds")
}

func TestChangesLocalJournalOff(t *testing.T) {
	cfg := mustParse(t, changesSrc(`, "changes": { "localJournal": false }`))
	if cfg.Changes.LocalJournal.Enabled() {
		t.Errorf("localJournal false must turn it off: %+v", cfg.Changes.LocalJournal)
	}
	b, err := json.Marshal(cfg.Changes.LocalJournal)
	if err != nil || string(b) != "false" {
		t.Errorf("marshal = %s %v", b, err)
	}
	wantError(t, changesSrc(`, "changes": { "localJournal": true }`), Resolver{}, "changes.localJournal: must be a file path, or false")
	wantError(t, changesSrc(`, "changes": { "localJournal": 3 }`), Resolver{}, "changes.localJournal: must be a file path, or false")
	wantError(t, changesSrc(`, "changes": { "localJournal": " x.db" }`), Resolver{}, "changes.localJournal: must be a file path without surrounding spaces")
}

func TestChangesValidationBounds(t *testing.T) {
	for _, tc := range []struct{ field, want string }{
		{`"retentionDays": -1`, "changes.retentionDays: -1 is not allowed; omit it for the default (90)"},
		{`"batchRows": -5`, "changes.batchRows: -5 is not allowed; omit it for the default (5000)"},
		{`"batchRows": 1000001`, "changes.batchRows: must be from 1 to 1000000 rows"},
		{`"transactionSeconds": 3601`, "changes.transactionSeconds: must be from 1 to 3600 seconds"},
		{`"leaseSeconds": 1`, "changes.leaseSeconds: must be from 2 to 300 seconds, got 1"},
		{`"leaseSeconds": 301, "leaseRenewSeconds": 5`, "changes.leaseSeconds: must be from 2 to 300 seconds, got 301"},
		{`"leaseRenewSeconds": -1`, "changes.leaseRenewSeconds: -1 is not allowed; omit it for the default"},
		{`"leaseRenewSeconds": 8`, "changes.leaseRenewSeconds: 8 is too long for a 15 second lease; renew at least twice per lease (at most 7)"},
		{`"leaseSeconds": 10, "leaseRenewSeconds": 10`, "changes.leaseRenewSeconds: 10 must be less than leaseSeconds (10)"},
		{`"leaseRenewSeconds": 20`, "changes.leaseRenewSeconds: 20 must be less than leaseSeconds (15)"},
		{`"transactionSeconds": 4`, "changes.transactionSeconds: 4 is shorter than leaseRenewSeconds (5)"},
		{`"leaseSeconds": 100, "leaseRenewSeconds": 40, "transactionSeconds": 30`, "changes.transactionSeconds: 30 is shorter than leaseRenewSeconds (40)"},
		{`"purgeBatchPauseMillis": -1`, "changes.purgeBatchPauseMillis: -1 is not allowed; omit it for the default (0)"},
		{`"retryAfterSeconds": 61`, "changes.retryAfterSeconds: must be from 1 to 60 seconds"},
	} {
		wantError(t, changesSrc(`, "changes": { `+tc.field+` }`), Resolver{}, tc.want)
	}
	// The edges are valid.
	mustParse(t, changesSrc(`, "changes": { "leaseSeconds": 2, "leaseRenewSeconds": 1, "batchRows": 1000000, "transactionSeconds": 3600, "retryAfterSeconds": 60 }`))
	mustParse(t, changesSrc(`, "changes": { "leaseSeconds": 15, "leaseRenewSeconds": 7 }`))
}

func TestChangesUnknownFieldAndShape(t *testing.T) {
	wantError(t, changesSrc(`, "changes": { "retentionDay": 30 }`), Resolver{}, `changes: unknown field "retentionDay" (did you mean "retentionDays"?)`)
	wantError(t, changesSrc(`, "changes": { "batchRows": "many" }`), Resolver{}, "expected int")
}

func TestChangesInSchema(t *testing.T) {
	var s struct {
		Properties map[string]struct {
			Properties map[string]json.RawMessage `json:"properties"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(Schema(), &s); err != nil {
		t.Fatal(err)
	}
	got := s.Properties["changes"].Properties
	for _, k := range changesKeys {
		if _, ok := got[k]; !ok {
			t.Errorf("schema.json changes is missing %q", k)
		}
	}
	if len(got) != len(changesKeys) {
		t.Errorf("schema changes properties = %d, want %d", len(got), len(changesKeys))
	}
}

// A key that is in the file with a value that means "none" is a mistake,
// not a request for the default.
func TestChangesPresentZeroIsRejected(t *testing.T) {
	for _, tc := range []struct{ field, want string }{
		{`"retentionDays": 0`, "changes.retentionDays: 0 is not allowed; omit it for the default (90)"},
		{`"batchRows": 0`, "changes.batchRows: 0 is not allowed; omit it for the default (5000)"},
		{`"transactionSeconds": 0`, "changes.transactionSeconds: 0 is not allowed; omit it for the default (30)"},
		{`"leaseSeconds": 0`, "changes.leaseSeconds: 0 is not allowed; omit it for the default (15)"},
		{`"leaseRenewSeconds": 0`, "changes.leaseRenewSeconds: 0 is not allowed; omit it for the default"},
		{`"retryAfterSeconds": 0`, "changes.retryAfterSeconds: 0 is not allowed; omit it for the default (2)"},
		{`"probeRows": 0`, "changes.probeRows: 0 is not allowed; omit it for the default (1000)"},
		{`"localPollMillis": 0`, "changes.localPollMillis: 0 is not allowed; omit it for the default (250)"},
		{`"localPollMillis": -1`, "changes.localPollMillis: -1 is not allowed; omit it for the default (250)"},
		{`"probeRows": -5`, "changes.probeRows: -5 is not allowed; omit it for the default (1000)"},
		{`"retentionDays": -3`, "changes.retentionDays: -3 is not allowed; omit it for the default (90)"},
		{`"purgeIntervalMinutes": 0`, "changes.purgeIntervalMinutes: 0 is not allowed; omit it for the default (60)"},
		{`"purgeIntervalMinutes": -5`, "changes.purgeIntervalMinutes: -5 is not allowed; omit it for the default (60)"},
		{`"localJournal": ""`, `changes.localJournal: "" is not allowed; omit it for the default ("since-changes.db")`},
		{`"localJournal": "  "`, "changes.localJournal:"},
	} {
		wantError(t, changesSrc(`, "changes": { `+tc.field+` }`), Resolver{}, tc.want)
	}
	// An empty section, and false, are fine.
	mustParse(t, changesSrc(`, "changes": {}`))
	mustParse(t, changesSrc(`, "changes": { "localJournal": false }`))
}

func TestChangesLeaseRenewDefaultsToHalfTheLease(t *testing.T) {
	for _, tc := range []struct{ lease, renew int }{{15, 7}, {20, 10}, {2, 1}, {3, 1}, {60, 30}} {
		cfg := mustParse(t, changesSrc(fmt.Sprintf(`, "changes": { "leaseSeconds": %d }`, tc.lease)))
		if cfg.Changes.LeaseRenewSeconds != tc.renew {
			t.Errorf("lease %d: renew = %d, want %d", tc.lease, cfg.Changes.LeaseRenewSeconds, tc.renew)
		}
	}
	// A long lease alone halves into a renewal longer than the default
	// transaction: the file must say how long a transaction may run.
	wantError(t, changesSrc(`, "changes": { "leaseSeconds": 300 }`), Resolver{}, "changes.transactionSeconds: 30 is shorter than leaseRenewSeconds (150)")
	// Neither set: the fixed defaults. Renew set: kept.
	if cfg := mustParse(t, minimal); cfg.Changes.LeaseRenewSeconds != 5 || cfg.Changes.LeaseSeconds != 15 {
		t.Errorf("defaults = %+v", cfg.Changes)
	}
	if cfg := mustParse(t, changesSrc(`, "changes": { "leaseSeconds": 30, "leaseRenewSeconds": 4 }`)); cfg.Changes.LeaseRenewSeconds != 4 {
		t.Errorf("explicit renew = %d", cfg.Changes.LeaseRenewSeconds)
	}
}

// Setup reads the file without the secrets: unresolved references are
// left alone and the auth and alerts values are not checked, but a file
// that is wrong where setup looks still fails.
func TestParseForSetupToleratesUnresolvedReferences(t *testing.T) {
	src := `{
  "schema": "hr",
  "auth": { "issuer": "${AUTH_ISSUER}", "jwks": "file:///run/secrets/jwks.json" },
  "alerts": { "email": { "smtp": "smtp://u:${SMTP_PASSWORD}@mail.example.com:587", "from": "ops@example.com", "to": ["a@example.com"] } },
  "feed": { "publication": "my_pub" },
  "tables": { "employees": { "scopes": { "tenant_id": true } } }
}`
	none := Resolver{LookupEnv: func(string) (string, bool) { return "", false }, ReadFile: func(string) ([]byte, error) { return nil, os.ErrNotExist }}
	if _, err := Parse([]byte(src), none); err == nil {
		t.Fatal("Parse must still fail on an unset variable")
	}
	cfg, err := ParseForSetup([]byte(src), none)
	if err != nil {
		t.Fatalf("ParseForSetup: %v", err)
	}
	if cfg.Schema != "hr" || cfg.Feed.Publication != "my_pub" || len(cfg.TableNames()) != 1 {
		t.Errorf("setup config = %+v", cfg)
	}
	if cfg.Auth.Issuer != "${AUTH_ISSUER}" {
		t.Errorf("an unresolved reference is left as written, got %q", cfg.Auth.Issuer)
	}

	for name, bad := range map[string]string{
		"syntax":     `{ "tables": `,
		"unknown":    `{ "tabels": {} }`,
		"no tables":  `{ "auth": { "issuer": "${X}", "jwks": "${Y}" } }`,
		"bad pub":    `{ "auth": { "issuer": "${X}", "jwks": "${Y}" }, "feed": { "publication": "Bad Name" }, "tables": { "t": { "scopes": { "a": true } } } }`,
		"bad change": `{ "auth": { "issuer": "${X}", "jwks": "${Y}" }, "changes": { "retentionDays": 0 }, "tables": { "t": { "scopes": { "a": true } } } }`,
	} {
		if _, err := ParseForSetup([]byte(bad), none); err == nil {
			t.Errorf("%s: ParseForSetup must still fail", name)
		}
	}
}

func TestChangesRemovedTables(t *testing.T) {
	for _, v := range []string{"delete", "keep"} {
		cfg := mustParse(t, changesSrc(`, "changes": { "removedTables": "`+v+`" }`))
		if cfg.Changes.RemovedTables != v {
			t.Errorf("removedTables %q parsed as %q", v, cfg.Changes.RemovedTables)
		}
	}
	wantError(t, changesSrc(`, "changes": { "removedTables": "purge" }`), Resolver{}, `changes.removedTables: "purge" is not one of "delete" or "keep"`)
	wantError(t, changesSrc(`, "changes": { "removedTables": "" }`), Resolver{}, "changes.removedTables:")
}

// Retention is a tunable, not a limit: zero or negative is refused with
// the default named, and there is no maximum.
func TestChangesRetentionHasNoMaximum(t *testing.T) {
	wantError(t, changesSrc(`, "changes": { "retentionDays": 0 }`), Resolver{}, "changes.retentionDays: 0 is not allowed; omit it for the default (90)")
	wantError(t, changesSrc(`, "changes": { "retentionDays": -1 }`), Resolver{}, "omit it for the default (90)")
	for _, days := range []int{1, 90, 3650, 36500, 1000000, 2000000000} {
		cfg := mustParse(t, changesSrc(fmt.Sprintf(`, "changes": { "retentionDays": %d }`, days)))
		if cfg.Changes.RetentionDays != days {
			t.Errorf("retention %d came back as %d", days, cfg.Changes.RetentionDays)
		}
		if r := cfg.Changes.Retention(); r <= 0 {
			t.Errorf("retention of %d days is the duration %v", days, r)
		}
	}
	if got := mustParse(t, changesSrc(`, "changes": { "retentionDays": 30 }`)).Changes.Retention(); got != 30*24*time.Hour {
		t.Errorf("retention of 30 days = %v", got)
	}
}

func TestChangesPurgeInterval(t *testing.T) {
	if got := mustParse(t, minimal).Changes; got.PurgeIntervalMinutes != 60 || got.PurgeInterval() != time.Hour {
		t.Errorf("default purge interval = %d (%v)", got.PurgeIntervalMinutes, got.PurgeInterval())
	}
	cfg := mustParse(t, changesSrc(`, "changes": { "purgeIntervalMinutes": 15 }`))
	if cfg.Changes.PurgeInterval() != 15*time.Minute {
		t.Errorf("purge interval = %v", cfg.Changes.PurgeInterval())
	}
	if d := mustParse(t, changesSrc(`, "changes": { "purgeIntervalMinutes": 2000000000 }`)).Changes.PurgeInterval(); d <= 0 {
		t.Errorf("a huge interval overflowed to %v", d)
	}
}
