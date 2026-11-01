package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/version"
)

func openReader(t *testing.T) *Reader {
	t.Helper()
	db := testDB(t)
	cfg := testConfig(t, good)
	cat, err := Open(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	return NewReader(cat, cfg)
}

func TestScanPagesTheWholeTable(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()

	// Every employee of the fixture, in key order, two at a time.
	var all []connector.Row
	var after *string
	pages := 0
	for {
		rows, last, more, err := r.scan(ctx, "employees", after, 2)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, rows...)
		pages++
		if !more {
			break
		}
		after = &last
	}
	if len(all) < 4 || pages < 2 || keysOf(all[:1]) != uid(1) {
		t.Fatalf("scan: %d rows in %d pages, keys=%s", len(all), pages, keysOf(all))
	}
	for i := 1; i < len(all); i++ {
		if all[i-1].Key >= all[i].Key {
			t.Fatalf("keys out of order: %s", keysOf(all))
		}
	}

	// Excluded columns are absent; everything else is present and typed.
	var row connector.Row
	for _, x := range all {
		if x.Key == uid(2) {
			row = x
		}
	}
	if _, leaked := row.Values["password_hash"]; leaked {
		t.Error("excluded column delivered")
	}
	if row.Values["first_name"] != "Ben" || row.Values["active"] != true {
		t.Errorf("values = %v", row.Values)
	}
	if n, ok := row.Values["pay_rate"].(json.Number); !ok || string(n) != "40.00" {
		t.Errorf("pay_rate = %T %v (numeric must arrive as exact decimal text)", row.Values["pay_rate"], row.Values["pay_rate"])
	}
	// A date column is a calendar day: it travels as "2023-06-01", so a
	// device in any time zone shows the same day.
	if d, ok := row.Values["hired_on"].(version.Date); !ok || time.Time(d).Hour() != 0 {
		t.Errorf("hired_on = %T %v", row.Values["hired_on"], row.Values["hired_on"])
	} else if j, _ := json.Marshal(d); string(j) != `"2023-06-01"` {
		t.Errorf("hired_on travels as %s", j)
	}
	if !strings.HasPrefix(row.Version, "h:") {
		t.Errorf("version = %q", row.Version)
	}

	// A scopeFk child is read whether or not its parent exists.
	kids, _, _, err := r.scan(ctx, "training_records", nil, 100)
	if err != nil || len(kids) < 3 || kids[0].Values["employee_id"] != uid(1) || kids[0].Values["score"] != int64(91) {
		t.Errorf("training records: %v %v", kids, err)
	}
}

func TestFetchByKey(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()
	rows, err := r.Fetch(ctx, "employees", []string{uid(2), uid(999), uid(1)})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("fetch returned %d rows: %s", len(rows), keysOf(rows))
	}
	got := map[string]bool{}
	for _, row := range rows {
		got[row.Key] = true
	}
	if !got[uid(1)] || !got[uid(2)] {
		t.Errorf("fetched keys = %v", got)
	}
	// A fetched row's version equals its scanned version.
	snap, _, _, _ := r.scan(ctx, "employees", nil, 100)
	byKey := map[string]string{}
	for _, row := range snap {
		byKey[row.Key] = row.Version
	}
	for _, row := range rows {
		if byKey[row.Key] != row.Version {
			t.Errorf("row %s: fetch version %s != scanned version %s", row.Key, row.Version, byKey[row.Key])
		}
	}
	// uuid keys work the same way.
	tr, err := r.Fetch(ctx, "training_records", []string{"00000000-0000-0000-0000-000000000003"})
	if err != nil || len(tr) != 1 {
		t.Errorf("uuid fetch: %v %v", tr, err)
	}
}

func TestVersionStableAcrossReads(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()
	a, _ := r.Fetch(ctx, "employees", []string{uid(1)})
	b, _ := r.Fetch(ctx, "employees", []string{uid(1)})
	if a[0].Version != b[0].Version {
		t.Error("two reads of an unchanged row must produce the same version")
	}
	if a[0].Version != version.Of(a[0].Values) {
		t.Error("row version must be version.Of(values)")
	}
}

func TestScanDecodesAPathScopedColumn(t *testing.T) {
	r := openReader(t)
	rows, _, more, err := r.scan(context.Background(), "assets", nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) < 2 || more || rows[0].Key != uid(1) {
		t.Fatalf("assets = %s more=%v", keysOf(rows), more)
	}
	team, ok := rows[0].Values["team"].(map[string]any)
	if !ok || team["_id"] != "t1" {
		t.Errorf("team delivered whole and decoded, got %T %v", rows[0].Values["team"], rows[0].Values["team"])
	}
}

func keysOf(rows []connector.Row) string {
	ks := make([]string, len(rows))
	for i, r := range rows {
		ks[i] = r.Key
	}
	return strings.Join(ks, ",")
}

// TestKeyLookupsUseIndexes checks that fetching by key uses an index: a key
// compared as text forces a full scan of the table on every pull page.
func TestKeyLookupsUseIndexes(t *testing.T) {
	su := superDB(t, testDB(t))
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS public.idx_parents (id uuid PRIMARY KEY, tenant_id int NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS public.idx_children (id uuid PRIMARY KEY, parent_id uuid NOT NULL REFERENCES public.idx_parents(id))`,
		`CREATE INDEX IF NOT EXISTS idx_children_parent ON public.idx_children (parent_id)`,
		`GRANT SELECT ON public.idx_parents, public.idx_children TO since_rw`,
		`INSERT INTO public.idx_parents SELECT gen_random_uuid(), 42 FROM generate_series(1, 20000)`,
		`INSERT INTO public.idx_children SELECT gen_random_uuid(), id FROM public.idx_parents`,
		`ANALYZE public.idx_parents`,
		`ANALYZE public.idx_children`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { su.Exec(`DROP TABLE public.idx_children, public.idx_parents`) })
	cfg := testConfig(t, `{
  "mode": "pull",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "scopes": { "tenant_id": true } },
  "tables": { "idx_parents": {}, "idx_children": { "scopeFk": { "parent_id": "idx_parents" } } }
}`)
	cat, err := Open(context.Background(), testDB(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	r := NewReader(cat, cfg)
	var key string
	su.QueryRow(`SELECT id::text FROM public.idx_parents LIMIT 1`).Scan(&key)

	seqScans := func() (n int64) {
		su.Exec(`SELECT pg_stat_clear_snapshot()`)
		su.QueryRow(`SELECT coalesce(sum(seq_scan), 0) FROM pg_stat_user_tables WHERE relname IN ('idx_parents', 'idx_children')`).Scan(&n)
		return n
	}
	idxScans := func() (n int64) {
		su.Exec(`SELECT pg_stat_clear_snapshot()`)
		su.QueryRow(`SELECT coalesce(sum(idx_scan), 0) FROM pg_stat_user_tables WHERE relname IN ('idx_parents', 'idx_children')`).Scan(&n)
		return n
	}
	// Let the setup's own scans reach the statistics first: a backend
	// reports them about a second after it goes idle.
	for prev := int64(-1); ; time.Sleep(1200 * time.Millisecond) {
		n := seqScans() + idxScans()
		if n == prev {
			break
		}
		prev = n
	}
	seqBefore, idxBefore := seqScans(), idxScans()

	ctx := context.Background()
	if rows, err := r.Fetch(ctx, "idx_parents", []string{key}); err != nil || len(rows) != 1 {
		t.Fatalf("fetch: %v %d", err, len(rows))
	}

	// A backend reports its statistics when it exits; an idle one waits
	// ten seconds.
	cat.Close()
	deadline := time.Now().Add(5 * time.Second)
	for idxScans() < idxBefore+1 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	if got := idxScans() - idxBefore; got < 1 {
		t.Errorf("index scans = %d, want 1", got)
	}
	if got := seqScans() - seqBefore; got != 0 {
		t.Errorf("sequential scans = %d, want 0", got)
	}
}

// A read chosen as a deadlock victim runs once more; a second deadlock,
// or any other error, is returned as it is.
func TestRetryDeadlock(t *testing.T) {
	deadlock := &pq.Error{Code: "40P01"}
	for _, c := range []struct {
		fails []error
		calls int
		err   error
	}{
		{[]error{nil}, 1, nil},
		{[]error{deadlock, nil}, 2, nil},
		{[]error{deadlock, deadlock}, 2, deadlock},
		{[]error{&pq.Error{Code: "40001"}}, 1, &pq.Error{Code: "40001"}},
	} {
		calls := 0
		err := retryDeadlock(func() error {
			calls++
			return c.fails[calls-1]
		})
		if calls != c.calls || fmt.Sprint(err) != fmt.Sprint(c.err) {
			t.Errorf("%v: %d calls, err %v; want %d, %v", c.fails, calls, err, c.calls, c.err)
		}
	}
}
