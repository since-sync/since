package main

import (
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// testDatabase creates a database of its own with the Postgres connector's
// test schema (and Since's setup, which the schema file carries), and
// returns its name and a superuser connection to it.
func testDatabase(t *testing.T) (string, *sql.DB) {
	t.Helper()
	hp := os.Getenv("SINCE_TEST_PG")
	if hp == "" {
		t.Skip("SINCE_TEST_PG not set")
	}
	host, port, _ := strings.Cut(hp, ":")
	if port == "" {
		port = "5432"
	}
	open := func(name string) *sql.DB {
		db, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%s user=postgres password=postgres dbname=%s sslmode=disable", host, port, name))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	admin := open("postgres")
	name := fmt.Sprintf("since_cmd_%d", rand.Int63())
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)") })
	su := open(name)
	for _, file := range []string{"schema.sql", "seed.sql"} {
		b, err := os.ReadFile(filepath.Join("..", "..", "internal", "connector", "postgres", "testdata", file))
		if err != nil {
			t.Fatal(err)
		}
		var keep []string
		for _, line := range strings.Split(string(b), "\n") {
			if !strings.HasPrefix(line, "CREATE ROLE ") {
				keep = append(keep, line)
			}
		}
		if _, err := su.Exec(strings.Join(keep, "\n")); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
	}
	return name, su
}

// `since purge` takes the lease, runs one pass, says what it did and
// releases the lease; check-config reports the identity, the generations
// and the horizon.
func TestPurgeCommandAndCheckConfigState(t *testing.T) {
	name, su := testDatabase(t)
	env := append(dbEnv(), "SYNC_DB_NAME="+name)
	if _, err := su.Exec(`INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, changed_at, deleted)
		SELECT 'gone', 'd' || g, 'tenant_id:9', 'h:aa', 1, g, g, now() - interval '100 days', true FROM generate_series(1, 700) g;
		INSERT INTO since.since_changes (source_table, doc_id, scope, version, edits, position, txn, changed_at, deleted)
		SELECT 'gone', 'y' || g, 'tenant_id:9', 'h:aa', 1, 700 + g, 700 + g, now() - interval '10 days', true FROM generate_series(1, 50) g;
		UPDATE since.since_changes SET data = '{"n": 750}' WHERE source_table = '~since' AND doc_id IN ('position', 'applied_through')`); err != nil {
		t.Fatal(err)
	}
	cfg := writeConfig(t, fmt.Sprintf(baseConfig, `,
  "changes": { "retentionDays": 30, "batchRows": 100 }`))

	out, errOut, code := since(t, env, "check-config", "--config", cfg)
	if code != 0 {
		t.Fatalf("check-config exit %d\n%s", code, errOut)
	}
	if !strings.Contains(out, "since_changes state: cluster identity ") || !strings.Contains(out, "0 generation(s) recorded") ||
		!strings.Contains(out, "position counter 750, purge horizon 0") {
		t.Errorf("check-config state line:\n%s", out)
	}

	out, errOut, code = since(t, env, "purge", "--config", cfg)
	if code != 0 {
		t.Fatalf("purge exit %d\n%s%s", code, out, errOut)
	}
	if !strings.Contains(out, "700 deleted entries in 7 batches") || !strings.Contains(out, "purge horizon 700") {
		t.Errorf("purge output:\n%s", out)
	}
	for _, want := range []string{`"purge starting"`, `"purge finished"`, `"since exiting"`} {
		if !strings.Contains(errOut, want) {
			t.Errorf("log lacks %s:\n%s", want, errOut)
		}
	}
	var left, horizon int
	su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'gone'`).Scan(&left)
	su.QueryRow(`SELECT (data->>'n')::int FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'purge_horizon'`).Scan(&horizon)
	if left != 50 || horizon != 700 {
		t.Errorf("%d entries left, horizon %d; want 50 and 700", left, horizon)
	}
	// The lease was released: it is free again.
	var expires string
	su.QueryRow(`SELECT data->>'expires' FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'lease'`).Scan(&expires)
	var live bool
	su.QueryRow(`SELECT (data->>'expires')::timestamptz > clock_timestamp() FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'lease'`).Scan(&live)
	if live {
		t.Errorf("the lease is still held after the purge (expires %s)", expires)
	}

	out, _, code = since(t, env, "check-config", "--config", cfg)
	if code != 0 || !strings.Contains(out, "1 generation(s) recorded") || !strings.Contains(out, "purge horizon 700") {
		t.Errorf("check-config after the purge (exit %d):\n%s", code, out)
	}
}

func TestPurgeUsageListsTheCommand(t *testing.T) {
	_, errOut, _ := since(t, nil, "help")
	if !strings.Contains(errOut, "purge ") {
		t.Errorf("usage lacks purge:\n%s", errOut)
	}
}
