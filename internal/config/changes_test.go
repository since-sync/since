package config

import (
	"encoding/json"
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
		ch.LeaseSeconds != 15 || ch.LeaseRenewSeconds != 5 || ch.RetryAfterSeconds != 2 {
		t.Errorf("defaults = %+v", ch)
	}
	if !ch.LocalJournal.Enabled() || ch.LocalJournal.Path != "since.db" {
		t.Errorf("local journal default = %+v", ch.LocalJournal)
	}
	if ch.Lease() != 15*time.Second || ch.LeaseRenew() != 5*time.Second || ch.Transaction() != 30*time.Second ||
		ch.RetryAfter() != 2*time.Second || ch.Retention() != 90*24*time.Hour {
		t.Errorf("durations = %v %v %v %v %v", ch.Lease(), ch.LeaseRenew(), ch.Transaction(), ch.RetryAfter(), ch.Retention())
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
		{`"retentionDays": -1`, "changes.retentionDays: must be a positive number of days, got -1"},
		{`"batchRows": -5`, "changes.batchRows: must be a positive number of rows, got -5"},
		{`"batchRows": 1000001`, "changes.batchRows: must be from 1 to 1000000 rows"},
		{`"transactionSeconds": 3601`, "changes.transactionSeconds: must be from 1 to 3600 seconds"},
		{`"leaseSeconds": 1`, "changes.leaseSeconds: must be from 2 to 300 seconds, got 1"},
		{`"leaseSeconds": 301, "leaseRenewSeconds": 5`, "changes.leaseSeconds: must be from 2 to 300 seconds, got 301"},
		{`"leaseRenewSeconds": -1`, "changes.leaseRenewSeconds: must be a positive number of seconds"},
		{`"leaseRenewSeconds": 8`, "changes.leaseRenewSeconds: 8 is too long for a 15 second lease; renew at least twice per lease (at most 7)"},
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
