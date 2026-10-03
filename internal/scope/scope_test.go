package scope

import (
	"errors"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/config"
)

func table(cols ...string) config.Table {
	t := config.Table{Scopes: map[string]bool{}}
	for _, c := range cols {
		t.Scopes[c] = true
	}
	return t
}

func TestParse(t *testing.T) {
	s, err := Parse([]string{"tenant:42", "site:7"})
	if err != nil || s["tenant"] != "42" || s["site"] != "7" {
		t.Fatalf("got %v, %v", s, err)
	}
	if got := strings.Join(s.Entries(), ","); got != "site:7,tenant:42" {
		t.Errorf("entries = %q", got)
	}
	if _, err := Parse([]string{"tenant:42", "tenant:43"}); !errors.Is(err, ErrDuplicateDimension) {
		t.Errorf("duplicate dimension: got %v", err)
	}
	if _, err := Parse([]string{"tenant:42", "tenant:42"}); err != nil {
		t.Errorf("repeated identical entry should be tolerated: %v", err)
	}
	for _, bad := range []string{"tenant", ":42", "tenant:", ""} {
		if _, err := Parse([]string{bad}); err == nil {
			t.Errorf("%q should be rejected", bad)
		}
	}
	s, _ = Parse([]string{"path:a:b:c"})
	if s["path"] != "a:b:c" {
		t.Errorf("values may contain colons: %v", s)
	}
}

func TestMatches(t *testing.T) {
	set, _ := Parse([]string{"tenant_id:42", "site_id:7"})
	both := table("tenant_id", "site_id")
	tenantOnly := table("tenant_id")

	cases := []struct {
		name string
		t    config.Table
		row  Row
		want bool
	}{
		{"exact", both, Row{"tenant_id": "42", "site_id": "7"}, true},
		{"other site", both, Row{"tenant_id": "42", "site_id": "9"}, false},
		{"other tenant same site", both, Row{"tenant_id": "41", "site_id": "7"}, false},
		{"row missing a scope column (NULL)", both, Row{"tenant_id": "42"}, false},
		{"tenant-only table ignores site", tenantOnly, Row{"tenant_id": "42", "site_id": "999"}, true},
		{"tenant-only table wrong tenant", tenantOnly, Row{"tenant_id": "1"}, false},
		{"table with no scope columns never matches", config.Table{}, Row{"tenant_id": "42"}, false},
	}
	for _, tc := range cases {
		if got := Matches(tc.t, set, tc.row); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}

	// A token missing a declared dimension sees nothing from that table.
	tenantToken, _ := Parse([]string{"tenant_id:42"})
	if Matches(both, tenantToken, Row{"tenant_id": "42", "site_id": "7"}) {
		t.Error("token without site_id must not see a site-scoped row")
	}
	if !Matches(tenantOnly, tenantToken, Row{"tenant_id": "42"}) {
		t.Error("token without site_id still sees tenant-only rows")
	}
}

func TestStampAndCovers(t *testing.T) {
	both := table("tenant_id", "site_id")
	stamped, ok := Stamp(both, Row{"tenant_id": "42", "site_id": "7", "name": "x"})
	if !ok || strings.Join(stamped, ",") != "site_id:7,tenant_id:42" {
		t.Fatalf("stamp = %v ok=%v", stamped, ok)
	}
	if _, ok := Stamp(both, Row{"tenant_id": "42"}); ok {
		t.Error("a NULL scope column makes the row undeliverable")
	}

	full, _ := Parse([]string{"tenant_id:42", "site_id:7"})
	otherSite, _ := Parse([]string{"tenant_id:42", "site_id:8"})
	tenantOnly, _ := Parse([]string{"tenant_id:42"})
	if !Covers(full, stamped) {
		t.Error("matching set should cover")
	}
	if Covers(otherSite, stamped) || Covers(tenantOnly, stamped) {
		t.Error("partial or mismatched set must not cover")
	}
	tenantStamp, _ := Stamp(table("tenant_id"), Row{"tenant_id": "42"})
	if !Covers(full, tenantStamp) {
		t.Error("a site-scoped token covers tenant-only entries")
	}
	if Covers(full, nil) {
		t.Error("an entry with no scopes is never covered")
	}
}

type fakeResolver map[string]Row

func (f fakeResolver) ParentScope(table, key string) (Row, bool, error) {
	r, ok := f[table+"/"+key]
	return r, ok, nil
}

func TestStampVia(t *testing.T) {
	cfg := &config.Config{Tables: map[string]config.Table{
		"employees":        table("tenant_id", "site_id"),
		"training_records": {ScopeFk: map[string]string{"employee_id": "employees"}},
	}}
	r := fakeResolver{"employees/123": {"tenant_id": "42", "site_id": "7"}}
	child := cfg.Tables["training_records"]

	stamped, ok, err := StampVia(cfg, child, Row{"employee_id": "123", "score": "90"}, r)
	if err != nil || !ok || strings.Join(stamped, ",") != "site_id:7,tenant_id:42" {
		t.Fatalf("stamped=%v ok=%v err=%v", stamped, ok, err)
	}
	if _, ok, _ := StampVia(cfg, child, Row{"employee_id": "999"}, r); ok {
		t.Error("missing parent → not deliverable")
	}
	if _, ok, _ := StampVia(cfg, child, Row{"score": "1"}, r); ok {
		t.Error("NULL foreign key → not deliverable")
	}
	if _, _, err := StampVia(cfg, cfg.Tables["employees"], Row{}, r); err == nil {
		t.Error("a table without scopeFk cannot be stamped via")
	}
}

func TestFilter(t *testing.T) {
	both := table("tenant_id", "site_id")
	set, _ := Parse([]string{"tenant_id:42", "site_id:7"})
	cols, vals, ok := Filter(both, set)
	if !ok || strings.Join(cols, ",") != "site_id,tenant_id" || strings.Join(vals, ",") != "7,42" {
		t.Errorf("filter = %v %v %v", cols, vals, ok)
	}
	tenantOnly, _ := Parse([]string{"tenant_id:42"})
	if _, _, ok := Filter(both, tenantOnly); ok {
		t.Error("a set lacking a declared dimension yields no filter")
	}
}

func TestKey(t *testing.T) {
	a, _ := Parse([]string{"tenant:42", "site:7"})
	b, _ := Parse([]string{"site:7", "tenant:42"})
	if a.Key() != b.Key() {
		t.Error("key must not depend on entry order")
	}
}
