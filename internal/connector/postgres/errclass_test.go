package postgres

import (
	"errors"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/connector"
)

func TestPgRefusal(t *testing.T) {
	var ce *connector.ConstraintError
	var pe *connector.PermissionError
	var po *connector.PolicyError
	for _, c := range []struct {
		code, msg string
		want      string // "", "constraint", "permission", "policy"
	}{
		{"40P01", "deadlock detected", ""},
		{"40001", "could not serialize access", ""},
		{"57014", "canceling statement due to statement timeout", ""},
		{"55P03", "could not obtain lock", ""},
		{"08006", "connection failure", ""},
		{"42703", `column "x" does not exist`, ""},
		{"23505", "duplicate key value violates unique constraint", "constraint"},
		{"22P02", `invalid input syntax for type uuid: "red"`, "constraint"},
		{"P0001", "cannot close without a meter reading", "constraint"},
		{"P0004", "assert failure", "constraint"},
		{"42501", "permission denied for table t", "permission"},
		{"42501", `new row violates row-level security policy for table "t"`, "policy"},
	} {
		err := pgRefusal(c.code, c.msg, "", "")
		got := ""
		switch {
		case errors.As(err, &ce):
			got = "constraint"
		case errors.As(err, &pe):
			got = "permission"
		case errors.As(err, &po):
			got = "policy"
		}
		if got != c.want {
			t.Errorf("%s %q = %q, want %q", c.code, c.msg, got, c.want)
		}
	}

	err := pgRefusal("22P02", `invalid input value for enum ops.wo_status: "exploded-SECRET"`, "", "")
	if !errors.As(err, &ce) || strings.Contains(ce.LogDetail, "SECRET") || !strings.Contains(ce.Detail, "SECRET") {
		t.Errorf("data exception: device %q, log %q", ce.Detail, ce.LogDetail)
	}
	err = pgRefusal("P0001", "row SECRET refused", "", "PL/pgSQL function ops.rule() line 3 at RAISE\nmore")
	if !errors.As(err, &ce) || strings.Contains(ce.LogDetail, "SECRET") || !strings.Contains(ce.LogDetail, "ops.rule()") {
		t.Errorf("trigger: log %q", ce.LogDetail)
	}

	// Raised inside a trigger: the change's, whatever the code, unless the
	// code is transient wherever it arises.
	in := "PL/pgSQL function ops.guard() line 4 at RAISE"
	for code, want := range map[string]bool{"55000": true, "42703": true, "40001": false, "57014": false, "08006": false, "42501": true} {
		got := errors.As(pgRefusal(code, "lockout TAG-SECRET", "", in), &ce)
		if got != want {
			t.Errorf("%s in a trigger: refusal %v, want %v", code, got, want)
		}
		if got && strings.Contains(ce.LogDetail, "SECRET") {
			t.Errorf("%s: log %q", code, ce.LogDetail)
		}
	}
	err = pgRefusal("23514", "check failed for SECRET", "qty_ok", "")
	if !errors.As(err, &ce) || strings.Contains(ce.LogDetail, "SECRET") || !strings.Contains(ce.LogDetail, "qty_ok") {
		t.Errorf("check: log %q", ce.LogDetail)
	}
}
