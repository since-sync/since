package postgres

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"testing"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
)

func TestConnectErrorHints(t *testing.T) {
	const secret = "hunter2-secret"
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"wrong password", &pq.Error{Code: "28P01", Message: `password authentication failed for user "app"`}, "check the database user and password in connections.dsn"},
		{"invalid authorization", &pq.Error{Code: "28000", Message: "no pg_hba.conf entry"}, "check the database user and password in connections.dsn"},
		{"missing database", &pq.Error{Code: "3D000", Message: `database "nope" does not exist`}, "does not exist; create it or fix the name"},
		{"refused", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connect: connection refused")}, "cannot reach the database host and port in connections.dsn"},
		{"timeout", context.DeadlineExceeded, "cannot reach the database host and port in connections.dsn"},
		{"dns", &net.DNSError{Err: "no such host", Name: "db.invalid"}, "cannot reach the database host and port in connections.dsn"},
	}
	for _, c := range cases {
		got := connectError(c.err).Error()
		if !strings.Contains(got, c.want) {
			t.Errorf("%s: %q lacks hint %q", c.name, got, c.want)
		}
		if strings.Contains(got, secret) {
			t.Errorf("%s: secret leaked: %s", c.name, got)
		}
	}
	// SQLSTATE survives, and an unrelated error gets no hint.
	var de *dbError
	if !errors.As(connectError(&pq.Error{Code: "28P01"}), &de) || de.code != "28P01" {
		t.Error("SQLSTATE lost")
	}
	if got := connectError(errors.New("boom")).Error(); got != "boom" {
		t.Errorf("unrelated error changed: %q", got)
	}
	// Masking is kept: a DSN password in the text is still redacted.
	got := connectError(&net.OpError{Op: "dial", Err: errors.New("postgres://u:" + secret + "@h/db: refused")}).Error()
	if strings.Contains(got, secret) {
		t.Errorf("password leaked: %s", got)
	}
}

func TestOpenConnectHints(t *testing.T) {
	hp := os.Getenv("SINCE_TEST_PG")
	if hp == "" {
		t.Skip("SINCE_TEST_PG not set")
	}
	cfg := testConfig(t, good)
	base := testDB(t)
	base.User, base.Password, base.Name = "postgres", "postgres", "postgres"
	open := func(mod func(d *config.Database)) string {
		d := *base
		mod(&d)
		_, err := Open(context.Background(), &d, cfg)
		if err == nil {
			t.Fatal("expected an error")
		}
		return err.Error()
	}
	if got := open(func(d *config.Database) { d.Password = "wrong-pw-xyz" }); !strings.Contains(got, "check the database user and password") || strings.Contains(got, "wrong-pw-xyz") {
		t.Errorf("password: %s", got)
	}
	if got := open(func(d *config.Database) { d.Name = "no_such_db_xyz" }); !strings.Contains(got, "does not exist; create it or fix the name") {
		t.Errorf("database: %s", got)
	}
	if got := open(func(d *config.Database) { d.Port = 1 }); !strings.Contains(got, "cannot reach the database host and port") {
		t.Errorf("refused: %s", got)
	}
}
