package postgres

import (
	"fmt"
	"testing"
)

// A parent with 10 children moves into a device's site and out again, in
// one transaction each, pulled at page size 7. Pages that end inside the
// move say openGroup; a device that keeps them in staging and applies the
// group with the page that closes it never shows the parent without all
// its children, nor children without it.
func TestE2EGroupStagedAcrossPages(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	emp := uid(320)
	var kids []string
	t.Cleanup(func() {
		db.Exec(`DELETE FROM training_records WHERE employee_id = $1`, emp)
		db.Exec(`DELETE FROM employees WHERE id = $1`, emp)
	})
	if _, err := db.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(320), 42, 8, 'Mover')`); err != nil {
		t.Fatal(err)
	}
	for i := int64(321); i <= 330; i++ {
		kids = append(kids, uid(i))
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO training_records (id, employee_id, course) VALUES (u(%d), u(320), 'c')`, i)); err != nil {
			t.Fatal(err)
		}
	}
	e.waitSynced("training_records", uid(330))
	tok := e.token("tenant_id:42", "site_id:7")
	cursor := e.steady(tok)

	live := map[string]bool{}
	whole := func() bool {
		n := 0
		for _, k := range kids {
			if live[k] {
				n++
			}
		}
		if live[emp] {
			return n == len(kids)
		}
		return n == 0
	}
	sync := func() {
		t.Helper()
		var staging []any
		opened := false
		for i := 0; ; i++ {
			if i > 50 {
				t.Fatal("the pull never ended")
			}
			code, page := e.do("GET", "/sync/pull?limit=7&cursor="+cursor, tok, nil)
			if code != 200 {
				t.Fatalf("pull: %d %v", code, page)
			}
			changes := page["changes"].([]any)
			if len(changes) > 7 {
				t.Fatalf("a page of %d changes at limit 7", len(changes))
			}
			cursor = page["cursor"].(string)
			if page["openGroup"] == true {
				opened = true
				staging = append(staging, changes...)
			} else {
				for _, c := range append(staging, changes...) {
					ch := c.(map[string]any)
					id := ch["key"].(map[string]any)["id"].(string)
					live[id] = ch["op"] == "upsert"
				}
				staging = nil
			}
			if !whole() {
				t.Fatalf("live rows hold a partial group: %v", live)
			}
			if page["more"] != true {
				break
			}
		}
		if !opened {
			t.Error("no page said openGroup: the move fit in one page")
		}
		if staging != nil {
			t.Errorf("staging left at the end: %v", staging)
		}
	}

	if _, err := db.Exec(`UPDATE employees SET site_id = 7 WHERE id = u(320)`); err != nil {
		t.Fatal(err)
	}
	e.waitSynced("employees", emp)
	sync()
	if !live[emp] {
		t.Fatal("the parent never arrived")
	}
	if _, err := db.Exec(`UPDATE employees SET site_id = 8 WHERE id = u(320)`); err != nil {
		t.Fatal(err)
	}
	e.waitSynced("employees", emp)
	sync()
	if live[emp] {
		t.Fatal("the parent was never deleted")
	}
}
