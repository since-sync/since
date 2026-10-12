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
	rows, last, more, err := r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"7", "42"}, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Key != uid(1) || !more || last != uid(1) {
		t.Fatalf("page1: keys=%s more=%v last=%s", keysOf(rows), more, last)
	}
	rows, last, more, err = r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"7", "42"}, last, 10)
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
	if d, ok := row.Values["hired_on"].(time.Time); !ok || d.Hour() != 0 || d.Location() != time.UTC {
		t.Errorf("hired_on = %T %v", row.Values["hired_on"], row.Values["hired_on"])
	}
	if !strings.HasPrefix(row.Version, "h:") {
		t.Errorf("version = %q", row.Version)
	}

	// Tenant 43 sees only its own employee; a wrong site sees nothing.
	rows, _, _, _ = r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"9", "43"}, "", 10)
	if keysOf(rows) != uid(4) {
		t.Errorf("tenant 43 keys = %s", keysOf(rows))
	}
	rows, _, _, _ = r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"9", "42"}, "", 10)
	if len(rows) != 0 {
		t.Errorf("site 9 is not tenant 42's; got %s", keysOf(rows))
	}

	// Tenant-only table.
	rows, _, _, _ = r.Snapshot(ctx, "shift_types", []string{"tenant_id"}, []string{"42"}, "", 10)
	if keysOf(rows) != uid(1)+","+uid(2) {
		t.Errorf("shift_types for tenant 42 = %s", keysOf(rows))
	}
}

func TestSnapshotThroughForeignKey(t *testing.T) {
	r := openReader(t)
	ctx := context.Background()
	// training_records reaches scope through employees. Site 7 → employees 1, 2 → records 1, 2.
	rows, _, _, err := r.Snapshot(ctx, "training_records", []string{"site_id", "tenant_id"}, []string{"7", "42"}, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if keysOf(rows) != "00000000-0000-0000-0000-000000000001,00000000-0000-0000-0000-000000000002" {
		t.Errorf("site 7 training records = %s", keysOf(rows))
	}
	if rows[0].Values["employee_id"] != uid(1) || rows[0].Values["score"] != int64(91) {
		t.Errorf("values = %v", rows[0].Values)
	}
	rows, _, _, _ = r.Snapshot(ctx, "training_records", []string{"site_id", "tenant_id"}, []string{"8", "42"}, "", 10)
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
	snap, _, _, _ := r.Snapshot(ctx, "employees", []string{"site_id", "tenant_id"}, []string{"7", "42"}, "", 10)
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
	rows, _, more, err := r.Snapshot(ctx, "assets", []string{"team._id"}, []string{"t1"}, "", 10)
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
