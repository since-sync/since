package postgres

import (
	"testing"
)

// A float or numeric column holding NaN or an infinity: pull delivers it
// as the string the database spells it with, and the row sent back
// unchanged is accepted.
func TestE2ENonFiniteNumbers(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	if _, err := db.Exec(`UPDATE assets SET weight = 'NaN' WHERE id = u(1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE assets SET weight = '-Infinity' WHERE id = u(3)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Exec(`UPDATE assets SET weight = 12.5 WHERE id = u(1)`)
		db.Exec(`UPDATE assets SET weight = 100 WHERE id = u(3)`)
	})
	tok := e.token("team._id:t1")
	code, page := e.do("GET", "/sync/pull?cursor=", tok, nil)
	if code != 200 {
		t.Fatalf("pull: %d %v", code, page)
	}
	var row map[string]any
	for _, c := range page["changes"].([]any) {
		ch := c.(map[string]any)
		if ch["table"] == "assets" && ch["key"].(map[string]any)["id"] == uid(1) {
			row = ch["row"].(map[string]any)
		}
	}
	if row == nil || row["weight"] != "NaN" {
		t.Fatalf("asset 1 = %v, want weight \"NaN\"", row)
	}

	code, body := e.do("POST", "/sync/push", tok, map[string]any{
		"changes": []any{map[string]any{"table": "assets", "key": map[string]any{"id": uid(1)}, "values": row}},
	})
	if code != 200 {
		t.Fatalf("push: %d %v", code, body)
	}
	r0 := body["results"].([]any)[0].(map[string]any)
	if r0["status"] != "applied" {
		t.Errorf("row sent back unchanged: %v", r0)
	}
	if r, ok := r0["row"].(map[string]any); !ok || r["weight"] != "NaN" {
		t.Errorf("result row = %v", r0["row"])
	}

	// A numeric NaN round-trips too.
	if _, err := db.Exec(`UPDATE employees SET pay_rate = 'NaN' WHERE id = u(1)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Exec(`UPDATE employees SET pay_rate = 31.50 WHERE id = u(1)`) })
	code, body = e.do("POST", "/sync/push", e.token("tenant_id:42", "site_id:7"), map[string]any{
		"changes": []any{map[string]any{"table": "employees", "key": map[string]any{"id": uid(1)}, "values": map[string]any{"pay_rate": "NaN"}}},
	})
	if r0 := body["results"].([]any)[0].(map[string]any); code != 200 || r0["status"] != "applied" {
		t.Errorf("numeric NaN pushed back: %d %v", code, body)
	}
}
