package postgres

import (
	"context"
	"testing"
	"time"
)

// device applies pull pages the way an app with foreign keys enforced
// would, page by page, and records any child written before its parent.
type device struct {
	t          *testing.T
	employees  map[string]map[string]any
	training   map[string]map[string]any
	violations []string
	cursor     string
}

func newDevice(t *testing.T) *device {
	return &device{t: t, employees: map[string]map[string]any{}, training: map[string]map[string]any{}}
}

func (d *device) apply(page map[string]any) {
	d.t.Helper()
	list, ok := page["changes"].([]any)
	if !ok {
		d.t.Fatalf("not a page: %v", page)
	}
	for _, c := range list {
		ch := c.(map[string]any)
		id := ch["key"].(map[string]any)["id"].(string)
		var rows map[string]map[string]any
		switch ch["table"] {
		case "employees":
			rows = d.employees
		case "training_records":
			rows = d.training
		default:
			continue
		}
		if ch["op"] == "delete" {
			delete(rows, id)
			continue
		}
		row := ch["row"].(map[string]any)
		if ch["table"] == "training_records" {
			if _, ok := d.employees[row["employee_id"].(string)]; !ok {
				d.violations = append(d.violations, "training record "+id+" before employee "+row["employee_id"].(string))
			}
		}
		rows[id] = row
	}
}

// firstSync runs a first sync one row per page, calling during after each
// page until it returns true, then pulls until the device is caught up.
func (e *e2e) firstSync(d *device, tok string, during func(page map[string]any) bool) {
	e.t.Helper()
	cursor := ""
	done := false
	for i := 0; i < 200; i++ {
		_, page := e.do("GET", "/sync/pull?limit=1&cursor="+cursor, tok, nil)
		d.apply(page)
		if !done {
			done = during(page)
		}
		cursor = page["cursor"].(string)
		if page["bootstrap"] != true && page["more"] != true {
			break
		}
	}
	// Caught up: two quiet pulls in a row.
	quiet := 0
	for i := 0; i < 50 && quiet < 2; i++ {
		_, page := e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
		d.apply(page)
		cursor = page["cursor"].(string)
		if len(page["changes"].([]any)) == 0 && page["more"] != true {
			quiet++
			time.Sleep(200 * time.Millisecond)
		} else {
			quiet = 0
		}
	}
	d.cursor = cursor
	if !done {
		e.t.Fatal("the first sync ended before the change under test was made")
	}
}

func pastTable(page map[string]any, table string) bool {
	for _, c := range page["changes"].([]any) {
		if c.(map[string]any)["table"] != table {
			return true
		}
	}
	return false
}

// A training record moved to an employee created while the device is part
// way through its first sync, after the employees table has been read.
func TestE2EFirstSyncSubtreeMovedToNewParent(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	t.Cleanup(func() {
		db.Exec(`UPDATE training_records SET employee_id = u(2) WHERE id = u(2)`)
		db.Exec(`DELETE FROM employees WHERE id = u(510)`)
	})
	d := newDevice(t)
	e.firstSync(d, e.token("tenant_id:42", "site_id:7"), func(page map[string]any) bool {
		if !pastTable(page, "employees") {
			return false
		}
		h, _ := e.store.Head(context.Background())
		db.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(510), 42, 7, 'New lead')`)
		db.Exec(`UPDATE training_records SET employee_id = u(510) WHERE id = u(2)`)
		e.waitHead(h, 2)
		return true
	})
	if len(d.violations) > 0 {
		t.Errorf("order: %v", d.violations)
	}
	if _, ok := d.employees[uid(510)]; !ok {
		t.Errorf("new employee missing: %v", d.employees)
	}
	if tr := d.training[uid(2)]; tr == nil || tr["employee_id"] != uid(510) {
		t.Errorf("training record 2 = %v, want it under the new employee", tr)
	}
}

// An employee moved into the device's site while it is part way through
// its first sync, after the employees table has been read: the employee
// and its training record both arrive, parent first.
func TestE2EFirstSyncParentMovedIntoScope(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	t.Cleanup(func() { db.Exec(`UPDATE employees SET site_id = 8 WHERE id = u(3)`) })
	d := newDevice(t)
	e.firstSync(d, e.token("tenant_id:42", "site_id:7"), func(page map[string]any) bool {
		if !pastTable(page, "employees") {
			return false
		}
		h, _ := e.store.Head(context.Background())
		db.Exec(`UPDATE employees SET site_id = 7 WHERE id = u(3)`)
		e.waitHead(h, 1)
		return true
	})
	if len(d.violations) > 0 {
		t.Errorf("order: %v", d.violations)
	}
	if _, ok := d.employees[uid(3)]; !ok {
		t.Errorf("employee moved into scope missing: %v", d.employees)
	}
	if _, ok := d.training[uid(3)]; !ok {
		t.Errorf("its training record missing: %v", d.training)
	}
}

// A training record edited while the device is still reading employees:
// the snapshot has not reached it, so it arrives as it stands, edit
// included, after its employee.
func TestE2EFirstSyncChildEditedBeforeItsTable(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	t.Cleanup(func() { db.Exec(`UPDATE training_records SET comment = 'ok' WHERE id = u(1)`) })
	d := newDevice(t)
	e.firstSync(d, e.token("tenant_id:42", "site_id:7"), func(page map[string]any) bool {
		h, _ := e.store.Head(context.Background())
		db.Exec(`UPDATE training_records SET comment = 'edited mid-sync' WHERE id = u(1)`)
		e.waitHead(h, 1)
		return true
	})
	if len(d.violations) > 0 {
		t.Errorf("order: %v", d.violations)
	}
	if tr := d.training[uid(1)]; tr == nil || tr["comment"] != "edited mid-sync" {
		t.Errorf("training record 1 = %v, want the edit", tr)
	}
}

// Under churn the first sync still ends: catch-up pages drain the backlog
// and the snapshot resumes after them.
func TestE2EFirstSyncEndsUnderChurn(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	t.Cleanup(func() { db.Exec(`UPDATE employees SET notes = '' WHERE id = u(1)`) })
	d := newDevice(t)
	edits := 0
	e.firstSync(d, e.token("tenant_id:42", "site_id:7"), func(page map[string]any) bool {
		h, _ := e.store.Head(context.Background())
		for i := 0; i < 5; i++ {
			db.Exec(`UPDATE employees SET notes = $1 WHERE id = u(1)`, time.Now().String())
		}
		e.waitHead(h, 5)
		edits++
		return edits >= 3
	})
	if len(d.violations) > 0 {
		t.Errorf("order: %v", d.violations)
	}
	if len(d.employees) != 2 || len(d.training) != 2 {
		t.Errorf("device holds %d employees and %d training records, want 2 and 2", len(d.employees), len(d.training))
	}
}

// A training record edited, then many changes, then moved to a new
// employee: incremental pages must not deliver it, as it stands now,
// pages before that employee.
func TestE2EIncrementalChildNeverAheadOfItsNewParent(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	t.Cleanup(func() {
		db.Exec(`UPDATE training_records SET employee_id = u(1), comment = 'ok' WHERE id = u(1)`)
		db.Exec(`DELETE FROM employees WHERE id >= u(600) AND id <= u(620)`)
	})
	d := newDevice(t)
	tok := e.token("tenant_id:42", "site_id:7")
	e.firstSync(d, tok, func(map[string]any) bool { return true })
	h, _ := e.store.Head(context.Background())
	db.Exec(`UPDATE training_records SET comment = 'edited' WHERE id = u(1)`)
	for i := 601; i <= 610; i++ {
		db.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u($1), 42, 7, 'filler')`, i)
	}
	db.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(600), 42, 7, 'New parent')`)
	db.Exec(`UPDATE training_records SET employee_id = u(600) WHERE id = u(1)`)
	e.waitHead(h, 13)

	cursor := d.cursor
	for i := 0; i < 50; i++ {
		_, page := e.do("GET", "/sync/pull?limit=3&cursor="+cursor, tok, nil)
		d.apply(page)
		cursor = page["cursor"].(string)
		if page["more"] != true {
			break
		}
	}
	if len(d.violations) > 0 {
		t.Errorf("order: %v", d.violations)
	}
	if tr := d.training[uid(1)]; tr == nil || tr["employee_id"] != uid(600) || tr["comment"] != "edited" {
		t.Errorf("training record 1 = %v", tr)
	}
}
