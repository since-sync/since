package acceptance

import (
	"bytes"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
)

const pgRole = "since_acc"

type pgFixture struct {
	host, port, name, slot string
	admin                  *sql.DB // superuser, on the scenario's database
	maint                  *sql.DB // superuser, on the postgres database
}

func newPG(t *testing.T) fixture {
	t.Helper()
	hp := os.Getenv("SINCE_TEST_PG")
	host, port, _ := strings.Cut(hp, ":")
	if port == "" {
		port = "5432"
	}
	dsn := func(db string) string {
		return fmt.Sprintf("postgres://postgres:postgres@%s:%s/%s?sslmode=disable", host, port, db)
	}
	maint, err := sql.Open("postgres", dsn("postgres"))
	if err != nil {
		t.Fatal(err)
	}
	// The role is cluster-wide and made once; the database is the scenario's.
	var n int
	maint.QueryRow(`SELECT count(*) FROM pg_roles WHERE rolname = $1`, pgRole).Scan(&n)
	if n == 0 {
		if _, err := maint.Exec(`CREATE ROLE ` + pgRole + ` LOGIN PASSWORD '` + pgRole + `' REPLICATION`); err != nil && !strings.Contains(err.Error(), "already exists") {
			t.Fatalf("create role: %v", err)
		}
	}
	f := &pgFixture{host: host, port: port, maint: maint}
	f.name = fmt.Sprintf("acc_%d", rand.Int63())
	f.slot = fmt.Sprintf("acc_%d", rand.Int63())
	if _, err := maint.Exec(`CREATE DATABASE ` + pq.QuoteIdentifier(f.name)); err != nil {
		t.Fatalf("create database: %v", err)
	}
	f.admin, err = sql.Open("postgres", dsn(f.name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		f.admin.Close()
		maint.Exec(`SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE database = $1 AND active`, f.name)
		time.Sleep(100 * time.Millisecond)
		maint.Exec(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = $1`, f.name)
		if _, err := maint.Exec(`DROP DATABASE IF EXISTS ` + pq.QuoteIdentifier(f.name) + ` WITH (FORCE)`); err != nil {
			t.Errorf("drop %s: %v", f.name, err)
		}
		maint.Close()
	})
	for _, stmt := range []string{
		`CREATE TABLE sites (id uuid PRIMARY KEY, tenant_id text NOT NULL, name text NOT NULL, updated_at timestamptz NOT NULL)`,
		`CREATE INDEX sites_tenant_idx ON sites (tenant_id)`,
		`CREATE TABLE tasks (id uuid PRIMARY KEY, site_id uuid NOT NULL REFERENCES sites (id) ON DELETE CASCADE,
		   title text NOT NULL CONSTRAINT title_length CHECK (length(title) <= 100), done boolean NOT NULL DEFAULT false,
		   updated_at timestamptz NOT NULL)`,
		`CREATE INDEX tasks_site_idx ON tasks (site_id)`,
		`CREATE TABLE priorities (id integer PRIMARY KEY, label text NOT NULL)`,
		`GRANT USAGE ON SCHEMA public TO ` + pgRole,
		`GRANT SELECT, INSERT, UPDATE ON sites, tasks TO ` + pgRole,
		`GRANT SELECT ON priorities TO ` + pgRole,
	} {
		if _, err := f.admin.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return f
}

func (f *pgFixture) Kind() string  { return "postgres" }
func (f *pgFixture) NewID() string { return newUUID() }
func (f *pgFixture) Role() string  { return pgRole }
func (f *pgFixture) ServeEnv() []string {
	return []string{"SYNC_DB_TYPE=postgres", "SYNC_DB_HOST=" + f.host, "SYNC_DB_PORT=" + f.port, "SYNC_DB_NAME=" + f.name,
		"SYNC_DB_USER=" + pgRole, "SYNC_DB_PASSWORD=" + pgRole, "SYNC_DB_TLS=false"}
}
func (f *pgFixture) SetupEnv() []string { return f.ServeEnv() }
func (f *pgFixture) FeedSettings() string {
	return fmt.Sprintf(`{"slot": %q}`, f.slot)
}

// ApplySetup pipes the script to psql with ON_ERROR_STOP, as the guide
// says, as the superuser.
func (f *pgFixture) ApplySetup(t *testing.T, script string) {
	t.Helper()
	psql, err := exec.LookPath("psql")
	if err != nil {
		t.Fatalf("psql is needed to apply the setup script, as the guide says: %v", err)
	}
	cmd := exec.Command(psql, "-v", "ON_ERROR_STOP=1", "-q", "-h", f.host, "-p", f.port, "-U", "postgres", "-d", f.name)
	cmd.Env = append(os.Environ(), "PGPASSWORD=postgres")
	cmd.Stdin = strings.NewReader(script)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		t.Fatalf("applying the setup script: %v\n%s", err, out.String())
	}
}

func (f *pgFixture) exec(t *testing.T, q string, args ...any) {
	t.Helper()
	if _, err := f.admin.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func (f *pgFixture) AddSite(t *testing.T, id, tenant, name string, at time.Time) {
	f.exec(t, `INSERT INTO sites (id, tenant_id, name, updated_at) VALUES ($1, $2, $3, $4)`, id, tenant, name, at.UTC())
}

func (f *pgFixture) AddTasks(t *testing.T, rows []rec) {
	t.Helper()
	for len(rows) > 0 {
		n := min(len(rows), 500)
		var vals []string
		var args []any
		for i, r := range rows[:n] {
			at, _ := parseStamp(r["updated_at"])
			vals = append(vals, fmt.Sprintf("($%d, $%d, $%d, $%d, $%d)", i*5+1, i*5+2, i*5+3, i*5+4, i*5+5))
			args = append(args, r["id"], r["site_id"], r["title"], r["done"] == "true", at)
		}
		f.exec(t, `INSERT INTO tasks (id, site_id, title, done, updated_at) VALUES `+strings.Join(vals, ","), args...)
		rows = rows[n:]
	}
}

func (f *pgFixture) SetTask(t *testing.T, id, title string, done bool, at time.Time) {
	f.exec(t, `UPDATE tasks SET title = $2, done = $3, updated_at = $4 WHERE id = $1`, id, title, done, at.UTC())
}

func (f *pgFixture) DeleteTask(t *testing.T, id string) {
	f.exec(t, `DELETE FROM tasks WHERE id = $1`, id)
}

func (f *pgFixture) AddPriority(t *testing.T, id int, label string) {
	f.exec(t, `INSERT INTO priorities (id, label) VALUES ($1, $2)`, id, label)
}

func (f *pgFixture) Rows(t *testing.T, table string) []rec {
	t.Helper()
	var q string
	var cols []string
	switch table {
	case "sites":
		q, cols = `SELECT id::text, tenant_id, name, updated_at FROM sites`, []string{"id", "tenant_id", "name", "updated_at"}
	case "tasks":
		q, cols = `SELECT id::text, site_id::text, title, done::text, updated_at FROM tasks`, []string{"id", "site_id", "title", "done", "updated_at"}
	case "priorities":
		q, cols = `SELECT id::text, label FROM priorities`, []string{"id", "label"}
	}
	rs, err := f.admin.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rs.Close()
	var out []rec
	for rs.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rs.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		r := rec{}
		for i, c := range cols {
			switch v := vals[i].(type) {
			case time.Time:
				r[c] = stamp(v)
			case []byte:
				r[c] = fixID(c, string(v))
			case string:
				r[c] = fixID(c, v)
			default:
				r[c] = fmt.Sprint(v)
			}
		}
		out = append(out, r)
	}
	return out
}

func (f *pgFixture) AgeDeleted(t *testing.T, days int) {
	f.exec(t, fmt.Sprintf(`UPDATE since.since_changes SET changed_at = now() - interval '%d days' WHERE deleted`, days))
}

func (f *pgFixture) Count(t *testing.T, table string) int {
	t.Helper()
	var n int
	if err := f.admin.QueryRow(`SELECT count(*) FROM ` + pq.QuoteIdentifier(table)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
