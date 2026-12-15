package acceptance

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"

	_ "github.com/microsoft/go-mssqldb"
)

const mssqlRole = "since_acc"
const mssqlPassword = "Since-Acc-2026-pw"

type mssqlFixture struct {
	host, port, name string
	admin            *sql.DB // sa, on the scenario's database
}

func quoteMS(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }

func newMSSQL(t *testing.T) fixture {
	t.Helper()
	raw := os.Getenv("SINCE_TEST_MSSQL")
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("SINCE_TEST_MSSQL: %v", err)
	}
	f := &mssqlFixture{host: u.Hostname(), port: u.Port()}
	if f.port == "" {
		f.port = "1433"
	}
	open := func(db string) *sql.DB {
		q := u.Query()
		if db != "" {
			q.Set("database", db)
		}
		q.Set("app name", "since-acceptance")
		c := *u
		c.RawQuery = q.Encode()
		d, err := sql.Open("sqlserver", c.String())
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	master := open("master")
	ctx := context.Background()
	// The login is server-wide and made once; the database is the scenario's.
	if _, err := master.ExecContext(ctx, fmt.Sprintf(
		`IF SUSER_ID(N'%s') IS NULL CREATE LOGIN %s WITH PASSWORD = N'%s', CHECK_POLICY = OFF`, mssqlRole, mssqlRole, mssqlPassword)); err != nil {
		t.Fatalf("create login: %v", err)
	}
	f.name = fmt.Sprintf("acc_%x", time.Now().UnixNano())
	if _, err := master.ExecContext(ctx, "CREATE DATABASE "+quoteMS(f.name)); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		f.admin.Close()
		master.Exec("ALTER DATABASE " + quoteMS(f.name) + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
		if _, err := master.Exec("DROP DATABASE " + quoteMS(f.name)); err != nil {
			t.Errorf("drop %s: %v", f.name, err)
		}
		master.Close()
	})
	f.admin = open(f.name)
	for _, stmt := range []string{
		`CREATE USER ` + mssqlRole + ` FOR LOGIN ` + mssqlRole,
		`CREATE TABLE dbo.sites (id uniqueidentifier NOT NULL PRIMARY KEY, tenant_id nvarchar(64) NOT NULL, name nvarchar(200) NOT NULL, updated_at datetime2(3) NOT NULL)`,
		`CREATE INDEX sites_tenant_idx ON dbo.sites (tenant_id)`,
		`CREATE TABLE dbo.tasks (id uniqueidentifier NOT NULL PRIMARY KEY,
		   site_id uniqueidentifier NOT NULL REFERENCES dbo.sites (id) ON DELETE CASCADE,
		   title nvarchar(400) NOT NULL CONSTRAINT title_length CHECK (LEN(title) <= 100), done bit NOT NULL DEFAULT 0,
		   updated_at datetime2(3) NOT NULL)`,
		`CREATE INDEX tasks_site_idx ON dbo.tasks (site_id)`,
		`CREATE TABLE dbo.priorities (id int NOT NULL PRIMARY KEY, label nvarchar(100) NOT NULL)`,
	} {
		if _, err := f.admin.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return f
}

func (f *mssqlFixture) Kind() string  { return "sqlserver" }
func (f *mssqlFixture) NewID() string { return newUUID() }
func (f *mssqlFixture) Role() string  { return mssqlRole }
func (f *mssqlFixture) ServeEnv() []string {
	return []string{"SYNC_DB_TYPE=sqlserver", "SYNC_DB_HOST=" + f.host, "SYNC_DB_PORT=" + f.port, "SYNC_DB_NAME=" + f.name,
		"SYNC_DB_USER=" + mssqlRole, "SYNC_DB_PASSWORD=" + mssqlPassword, "SYNC_DB_TLS=false"}
}
func (f *mssqlFixture) SetupEnv() []string   { return f.ServeEnv() }
func (f *mssqlFixture) FeedSettings() string { return `{"pollSeconds": 1}` }

// ApplySetup applies the T-SQL batch by batch on one connection, as sqlcmd
// does (the runner has no sqlcmd), as the database owner.
func (f *mssqlFixture) ApplySetup(t *testing.T, script string) {
	t.Helper()
	ctx := context.Background()
	conn, err := f.admin.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, batch := range changes.SplitBatches(script) {
		if _, err := conn.ExecContext(ctx, batch); err != nil {
			t.Fatalf("applying the setup script: %v\n%s", err, batch)
		}
	}
}

func (f *mssqlFixture) exec(t *testing.T, q string, args ...any) {
	t.Helper()
	if _, err := f.admin.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func (f *mssqlFixture) AddSite(t *testing.T, id, tenant, name string, at time.Time) {
	f.exec(t, `INSERT INTO dbo.sites (id, tenant_id, name, updated_at) VALUES (@p1, @p2, @p3, @p4)`, id, tenant, name, at.UTC())
}

func (f *mssqlFixture) AddTasks(t *testing.T, rows []rec) {
	t.Helper()
	for len(rows) > 0 {
		n := min(len(rows), 400)
		var vals []string
		var args []any
		for i, r := range rows[:n] {
			at, _ := parseStamp(r["updated_at"])
			vals = append(vals, fmt.Sprintf("(@p%d, @p%d, @p%d, @p%d, @p%d)", i*5+1, i*5+2, i*5+3, i*5+4, i*5+5))
			args = append(args, r["id"], r["site_id"], r["title"], r["done"] == "true", at.UTC())
		}
		f.exec(t, `INSERT INTO dbo.tasks (id, site_id, title, done, updated_at) VALUES `+strings.Join(vals, ","), args...)
		rows = rows[n:]
	}
}

func (f *mssqlFixture) SetTask(t *testing.T, id, title string, done bool, at time.Time) {
	f.exec(t, `UPDATE dbo.tasks SET title = @p2, done = @p3, updated_at = @p4 WHERE id = @p1`, id, title, done, at.UTC())
}

func (f *mssqlFixture) DeleteTask(t *testing.T, id string) {
	f.exec(t, `DELETE FROM dbo.tasks WHERE id = @p1`, id)
}

func (f *mssqlFixture) AddPriority(t *testing.T, id int, label string) {
	f.exec(t, `INSERT INTO dbo.priorities (id, label) VALUES (@p1, @p2)`, id, label)
}

func (f *mssqlFixture) Rows(t *testing.T, table string) []rec {
	t.Helper()
	var q string
	var cols []string
	switch table {
	case "sites":
		q, cols = `SELECT CONVERT(varchar(36), id), tenant_id, name, updated_at FROM dbo.sites`, []string{"id", "tenant_id", "name", "updated_at"}
	case "tasks":
		q, cols = `SELECT CONVERT(varchar(36), id), CONVERT(varchar(36), site_id), title, CASE done WHEN 1 THEN 'true' ELSE 'false' END, updated_at FROM dbo.tasks`,
			[]string{"id", "site_id", "title", "done", "updated_at"}
	case "priorities":
		q, cols = `SELECT CONVERT(varchar(20), id), label FROM dbo.priorities`, []string{"id", "label"}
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

func (f *mssqlFixture) AgeDeleted(t *testing.T, days int) {
	f.exec(t, fmt.Sprintf(`UPDATE since.since_changes SET changed_at = DATEADD(day, -%d, SYSUTCDATETIME()) WHERE deleted = 1`, days))
}

func (f *mssqlFixture) Count(t *testing.T, table string) int {
	t.Helper()
	var n int
	if err := f.admin.QueryRow(`SELECT count(*) FROM dbo.` + quoteMS(table)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
