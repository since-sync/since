package postgres

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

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

func TestSnapshotScopedAndPaged(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()

	// Site 7 of tenant 42 holds employees 1 and 2.
	rows, last, more, err := r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"7", "42"}, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Key != uid(1) || !more || last != uid(1) {
		t.Fatalf("page1: keys=%s more=%v last=%s", keysOf(rows), more, last)
	}
	rows, last, more, err = r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"7", "42"}, &last, 10)
	if err != nil {
		t.Fatal(err)
	}
	if keysOf(rows) != uid(2) || more || last != uid(2) {
		t.Fatalf("page2: keys=%s more=%v last=%s", keysOf(rows), more, last)
	}

	// Excluded columns are absent; everything else is present and typed.
	row := rows[0]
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

	// Tenant 43 sees only its own employee; a wrong site sees nothing.
	rows, _, _, _ = r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"9", "43"}, nil, 10)
	if keysOf(rows) != uid(4) {
		t.Errorf("tenant 43 keys = %s", keysOf(rows))
	}
	rows, _, _, _ = r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"9", "42"}, nil, 10)
	if len(rows) != 0 {
		t.Errorf("site 9 is not tenant 42's; got %s", keysOf(rows))
	}

	// Tenant-only table.
	rows, _, _, _ = r.Snapshot(ctx, "shift_types", []string{"tenant_id"}, []string{"42"}, nil, 10)
	if keysOf(rows) != uid(1)+","+uid(2) {
		t.Errorf("shift_types for tenant 42 = %s", keysOf(rows))
	}
}

func TestSnapshotThroughForeignKey(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()
	// training_records reaches scope through employees. Site 7 → employees 1, 2 → records 1, 2.
	rows, _, _, err := r.Snapshot(ctx, "training_records", []string{"site_id", "tenant_id"}, []string{"7", "42"}, nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	if keysOf(rows) != "00000000-0000-0000-0000-000000000001,00000000-0000-0000-0000-000000000002" {
		t.Errorf("site 7 training records = %s", keysOf(rows))
	}
	if rows[0].Values["employee_id"] != uid(1) || rows[0].Values["score"] != int64(91) {
		t.Errorf("values = %v", rows[0].Values)
	}
	rows, _, _, _ = r.Snapshot(ctx, "training_records", []string{"site_id", "tenant_id"}, []string{"8", "42"}, nil, 10)
	if keysOf(rows) != "00000000-0000-0000-0000-000000000003" {
		t.Errorf("site 8 training records = %s", keysOf(rows))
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
	// A fetched row's version equals its snapshot version.
	snap, _, _, _ := r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"7", "42"}, nil, 10)
	byKey := map[string]string{}
	for _, row := range snap {
		byKey[row.Key] = row.Version
	}
	for _, row := range rows {
		if byKey[row.Key] != row.Version {
			t.Errorf("row %s: fetch version %s != snapshot version %s", row.Key, row.Version, byKey[row.Key])
		}
	}
	// uuid keys work the same way.
	tr, err := r.Fetch(ctx, "training_records", []string{"00000000-0000-0000-0000-000000000003"})
	if err != nil || len(tr) != 1 {
		t.Errorf("uuid fetch: %v %v", tr, err)
	}
}

func TestParentScope(t *testing.T) {
	r := openReader(t)
	s, ok, err := r.ParentScope("employees", uid(3))
	if err != nil || !ok || s["tenant_id"] != "42" || s["site_id"] != "8" {
		t.Fatalf("parent scope = %v ok=%v err=%v", s, ok, err)
	}
	if _, ok, _ := r.ParentScope("employees", uid(999)); ok {
		t.Error("missing parent must report not found")
	}
	// Cached: a second call does not hit the database (observable only by
	// timing in general; here just assert it is stable).
	s2, _, _ := r.ParentScope("employees", uid(3))
	if s2["site_id"] != "8" {
		t.Error("cached parent scope differs")
	}
	r.Invalidate("employees", uid(3))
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

func TestSnapshotAndParentScopeByPath(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()
	rows, _, more, err := r.Snapshot(ctx, "assets", []string{"team._id"}, []string{"t1"}, nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	if keysOf(rows) != uid(1)+","+uid(2) || more {
		t.Fatalf("t1 assets = %s more=%v", keysOf(rows), more)
	}
	team, ok := rows[0].Values["team"].(map[string]any)
	if !ok || team["_id"] != "t1" {
		t.Errorf("team delivered whole and decoded, got %T %v", rows[0].Values["team"], rows[0].Values["team"])
	}
	ps, found, err := r.ParentScope("assets", uid(3))
	if err != nil || !found || ps["team._id"] != "t2" {
		t.Errorf("ParentScope(3) = %v %v %v", ps, found, err)
	}
	for _, k := range []string{uid(4), uid(5), uid(999)} {
		if _, found, err := r.ParentScope("assets", k); found || err != nil {
			t.Errorf("ParentScope(%s) should be absent: %v %v", k, found, err)
		}
	}
}

func keysOf(rows []connector.Row) string {
	ks := make([]string, len(rows))
	for i, r := range rows {
		ks[i] = r.Key
	}
	return strings.Join(ks, ",")
}

// TestKeyLookupsUseIndexes checks that fetching by key, looking up a
// parent's scope and loading a parent's children each use an index: a key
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
	if _, ok, err := r.ParentScope("idx_parents", key); err != nil || !ok {
		t.Fatalf("parent scope: %v %v", err, ok)
	}
	var n int
	if err := r.ChildRows(ctx, "idx_children", "parent_id", key, func(rows []connector.Row) error { n += len(rows); return nil }); err != nil || n != 1 {
		t.Fatalf("child rows: %v %d", err, n)
	}

	// A backend reports its statistics when it exits; an idle one waits
	// ten seconds.
	cat.Close()
	deadline := time.Now().Add(5 * time.Second)
	for idxScans() < idxBefore+3 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	if got := idxScans() - idxBefore; got < 3 {
		t.Errorf("index scans = %d, want 3", got)
	}
	if got := seqScans() - seqBefore; got != 0 {
		t.Errorf("sequential scans = %d, want 0", got)
	}
}
