package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/scope"
)

// vectorsDBPrefix names the throwaway databases TestVectorsAgreeOnEveryPath
// creates: the prefix and the test process's pid, so a run's database is
// known, and one a crashed run left behind is recognized by its dead pid.
const vectorsDBPrefix = "since_vectors_"

// legacyVectorsDBPrefix is the random-suffixed name earlier versions of
// the test used.
const legacyVectorsDBPrefix = "since_wp4_"

func vectorsDBName(pid int) string { return vectorsDBPrefix + strconv.Itoa(pid) }

// dropStragglers drops the throwaway databases runs of this test left on
// the shared server: one named for a process that no longer runs, and one
// of the old random names that nobody is connected to. A database of a run
// still going is left alone. A drop that fails fails the test.
func dropStragglers(t *testing.T, su *sql.DB) {
	t.Helper()
	rows, err := su.Query(`SELECT d.datname, (SELECT count(*) FROM pg_stat_activity a WHERE a.datid = d.oid)
		FROM pg_database d WHERE d.datname LIKE $1 OR d.datname LIKE $2`,
		strings.ReplaceAll(vectorsDBPrefix, "_", `\_`)+"%", strings.ReplaceAll(legacyVectorsDBPrefix, "_", `\_`)+"%")
	if err != nil {
		t.Fatal(err)
	}
	type db struct {
		name  string
		conns int
	}
	var found []db
	for rows.Next() {
		var d db
		if err := rows.Scan(&d.name, &d.conns); err != nil {
			t.Fatal(err)
		}
		found = append(found, d)
	}
	rows.Close()
	for _, d := range found {
		if pid, err := strconv.Atoi(strings.TrimPrefix(d.name, vectorsDBPrefix)); err == nil && strings.HasPrefix(d.name, vectorsDBPrefix) {
			if pid != os.Getpid() && processRuns(pid) {
				continue
			}
		} else if d.conns > 0 {
			continue
		}
		if err := dropDatabase(su, d.name); err != nil {
			t.Fatalf("a throwaway database an earlier run left behind cannot be dropped: %s: %v", d.name, err)
		}
		t.Logf("dropped %s, left behind by an earlier run", d.name)
	}
}

// processRuns reports whether a process with the pid exists on this host,
// where the test server runs too.
func processRuns(pid int) bool {
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// dropDatabase drops a throwaway database. A temporary replication slot is
// dropped when its connection closes, a moment after Close returns; until
// then the database cannot be dropped, so that error is retried.
func dropDatabase(su *sql.DB, name string) error {
	var err error
	for i := 0; i < 50; i++ {
		if _, err = su.Exec("DROP DATABASE IF EXISTS " + pq.QuoteIdentifier(name) + " WITH (FORCE)"); err == nil || !strings.Contains(err.Error(), "replication slot") {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	return err
}

// pushBackUnchanged pulls each case's row (ids offset+1 and up), sends it
// back exactly as a device received it (JSON, read with UseNumber, as the
// push handler reads a body), and expects every change applied with
// nothing written, on the batched and the per-change path. A timestamptz
// is also sent at a +05:30 offset, the same instant. A logical slot opened
// before the pushes must then hold no change of the table: the feed has
// nothing to journal.
func pushBackUnchanged(t *testing.T, d *config.Database, owner *sql.DB, cases []vectorCase, offset int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg := testConfig(t, vectorsCfg)
	cat, err := Open(ctx, d, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	r := NewReader(cat, cfg)
	info := r.tables["vectors"]
	keys := make([]string, len(cases))
	for i := range cases {
		keys[i] = strconv.Itoa(offset + i + 1)
	}
	pulled, err := r.Fetch(ctx, "vectors", keys)
	if err != nil {
		t.Fatal(err)
	}
	if len(pulled) != len(cases) {
		t.Fatalf("pulled %d rows, want %d", len(pulled), len(cases))
	}
	byKey := map[string]int{}
	for i, k := range keys {
		byKey[k] = i
	}

	// The slot lives as long as this session.
	conn, err := owner.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	slot := fmt.Sprintf("since_vectors_rt_%d", os.Getpid())
	if _, err := conn.ExecContext(ctx, `SELECT pg_create_logical_replication_slot($1, 'pgoutput', true)`, slot); err != nil {
		t.Fatal(err)
	}
	defer conn.ExecContext(context.Background(), `SELECT pg_drop_replication_slot($1)`, slot)
	changes := func() int {
		t.Helper()
		var n int
		// I, U and D are pgoutput's insert, update and delete messages.
		err := conn.QueryRowContext(ctx, `SELECT count(*) FROM pg_logical_slot_get_binary_changes($1, NULL, NULL,
			'proto_version', '1', 'publication_names', 'wp4_pub') WHERE substr(data, 1, 1) IN ('\x49'::bytea, '\x55'::bytea, '\x44'::bytea)`, slot).Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	set, _ := scope.Parse([]string{"tenant:t"})
	var sent []engine.PushChange
	var label []string
	for _, row := range pulled {
		c := cases[byKey[row.Key]]
		values := asDevice(t, engine.Wire(row.Values))
		sent = append(sent, engine.PushChange{Table: "vectors", Key: map[string]any{"id": values["id"]}, Values: values})
		label = append(label, c.label+" "+c.literal)
		if info.Columns[c.col].Type == "timestamp with time zone" {
			if at, ok := row.Values[c.col].(time.Time); ok {
				shifted := asDevice(t, engine.Wire(row.Values))
				shifted[c.col] = at.In(time.FixedZone("IST", 5*3600+1800)).Format(time.RFC3339Nano)
				sent = append(sent, engine.PushChange{Table: "vectors", Key: map[string]any{"id": values["id"]}, Values: shifted})
				label = append(label, c.label+" "+c.literal+" at +05:30")
			}
		}
	}
	versions := map[string]string{}
	for _, row := range pulled {
		versions[row.Key] = row.Version
	}
	for name, p := range map[string]*engine.Pusher{
		"batched":    engine.NewPusher(cfg, r.tables, r, r, nil),
		"sequential": engine.NewPusher(cfg, r.tables, sequentialOnly{r}, r, nil),
	} {
		res, err := p.Push(ctx, set, 0, sent)
		if err != nil {
			t.Fatalf("%s push: %v", name, err)
		}
		for i, got := range res {
			key := fmt.Sprint(got.Key["id"])
			if got.Status != engine.Applied || len(got.Applied) != 0 || got.Version != versions[key] {
				t.Errorf("%s, %s sent back unchanged: status %s, wrote %v, version %s (pulled %s) %s %s",
					name, label[i], got.Status, got.Applied, got.Version, versions[key], got.Reason, got.Detail)
			}
		}
	}
	if n := changes(); n != 0 {
		t.Errorf("rows pushed back unchanged reached the change stream: %d changes", n)
	}
	// The check sees a write when there is one.
	if _, err := owner.ExecContext(ctx, `UPDATE vectors SET tenant = tenant WHERE id = $1`, offset+1); err != nil {
		t.Fatal(err)
	}
	if n := changes(); n != 1 {
		t.Errorf("an update reached the change stream as %d changes, want 1", n)
	}
}

// asDevice is a row as a device receives it in a pull page and sends it
// back: the page's JSON, read with UseNumber.
func asDevice(t *testing.T, w engine.Wire) map[string]any {
	t.Helper()
	b, err := json.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}
