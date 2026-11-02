package engine

import (
	"fmt"
	"testing"

	"github.com/since-sync/since/internal/version"
)

// begin starts a source transaction: the entries written until end carry
// its first position as their Txn.
func (w *world) begin() { w.txn = w.pos + 1 }
func (w *world) end()   { w.txn = 0 }

// A page says whether its cursor ends inside a group (one source
// transaction's entries in the device's scopes): open on every page that
// stops part way through one, closed at a group's end and at
// applied_through.
func TestPullOpenGroupFlags(t *testing.T) {
	w := newWorld(t)
	sizes := []int{3, 10, 2} // positions 1-3, 4-13, 14-15
	n := 0
	for _, size := range sizes {
		w.begin()
		for i := 0; i < size; i++ {
			n++
			id := fmt.Sprintf("e%02d", n)
			w.row("employees", id, emp(7))
			w.entry("employees", id, k7, false)
		}
		w.end()
	}
	for _, c := range []struct {
		limit int
		want  string
	}{
		{4, "open open open closed"},
		{3, "closed open open open closed closed"}, // the last page is full: one more, empty
		{13, "closed closed"},
		{20, "closed"},
	} {
		var got []string
		cursor := ""
		for i := 0; i < 20; i++ {
			res := w.pull([]string{k7}, cursor, c.limit)
			if len(res.Changes) > c.limit {
				t.Fatalf("limit %d: a page of %d changes", c.limit, len(res.Changes))
			}
			got = append(got, map[bool]string{true: "open", false: "closed"}[res.OpenGroup])
			cursor = res.Cursor
			if !res.More {
				break
			}
		}
		if s := fmt.Sprint(got); s != "["+c.want+"]" {
			t.Errorf("limit %d: flags %s, want [%s]", c.limit, s, c.want)
		}
	}
}

// stagingDevice applies pages the way protocol 3 asks: a page with
// openGroup goes to staging, and the page that closes the group moves
// staging and itself into the live tables at once, with the cursor. A
// naive copy applies every page straight away, as a protocol 2 client
// does.
type stagingDevice struct {
	live, naive map[docKey]bool
	staging     []Change
	committed   string // the cursor persisted with the live tables
	next        string // the cursor to pull with
}

func newStagingDevice() *stagingDevice {
	return &stagingDevice{live: map[docKey]bool{}, naive: map[docKey]bool{}}
}

func applyChanges(rows map[docKey]bool, cs []Change) {
	for _, c := range cs {
		dk := docKey{c.Table, c.Key["id"].(string)}
		if c.Op == "delete" {
			delete(rows, dk)
		} else {
			rows[dk] = true
		}
	}
}

func (d *stagingDevice) apply(res *PullResult) {
	applyChanges(d.naive, res.Changes)
	d.next = res.Cursor
	if res.OpenGroup {
		d.staging = append(d.staging, res.Changes...)
		return
	}
	applyChanges(d.live, append(d.staging, res.Changes...))
	d.staging, d.committed = nil, res.Cursor
}

// crash loses what was not committed: staging is discarded and the next
// pull starts again from the persisted cursor.
func (d *stagingDevice) crash() { d.staging, d.next = nil, d.committed }

// whole reports whether rows hold the parent with all its children, or
// neither: never a parent without all its children, nor a child without
// its parent.
func whole(rows map[docKey]bool, parent string, children []string) bool {
	has := 0
	for _, c := range children {
		if rows[docKey{"training_records", c}] {
			has++
		}
	}
	if rows[docKey{"employees", parent}] {
		return has == len(children)
	}
	return has == 0
}

// moveParent moves e1 and its scopeFk children from one site to another in
// one source transaction, the way the applier writes it: the old scope's
// entries marked deleted, children first, then the new scope's live
// entries, parent first.
func (w *world) moveParent(children []string, from, to string, site int) {
	w.row("employees", "e1", emp(site))
	w.begin()
	for _, c := range children {
		w.entry("training_records", c, from, true)
	}
	w.entry("employees", "e1", from, true)
	w.entry("employees", "e1", to, false)
	for _, c := range children {
		w.entry("training_records", c, to, false)
	}
	w.end()
}

// A parent with 10 children moves into the device's scope and out of it
// again, pulled at page size 7: after every page the device's live
// tables hold the parent with all its children or none of them, while a
// device applying every page as it comes shows a partial group.
func TestPullGroupNeverPartialInLiveTables(t *testing.T) {
	// crashIn: the move during which the device crashes after its first
	// staged page (0: never), to resume from its persisted cursor.
	for _, crashIn := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("crash in move %d", crashIn), func(t *testing.T) {
			w := newWorld(t)
			var children []string
			w.row("employees", "e1", emp(8))
			w.entry("employees", "e1", k8, false)
			for i := 1; i <= 10; i++ {
				id := fmt.Sprintf("t%02d", i)
				children = append(children, id)
				w.row("training_records", id, version.Row{"employee_id": "e1"})
				w.entry("training_records", id, k8, false)
			}
			d := newStagingDevice()
			keys := []string{k7}
			partial, pages := false, 0
			sync := func(want, crash bool) {
				t.Helper()
				for i := 0; ; i++ {
					if i > 50 {
						t.Fatal("the pull never ended")
					}
					res := w.pull(keys, d.next, 7)
					pages++
					d.apply(res)
					if !whole(d.live, "e1", children) {
						t.Fatalf("page %d: live tables hold a partial group: %v", pages, d.live)
					}
					if !whole(d.naive, "e1", children) {
						partial = true
					}
					if crash && res.OpenGroup {
						d.crash()
						crash = false
						continue
					}
					if !res.More {
						break
					}
				}
				if d.staging != nil {
					t.Fatalf("staging left after the last page: %v", d.staging)
				}
				if d.live[docKey{"employees", "e1"}] != want {
					t.Fatalf("parent on the device = %v, want %v", !want, want)
				}
			}
			sync(false, false)
			w.moveParent(children, k8, k7, 7) // entering
			sync(true, crashIn == 1)
			w.moveParent(children, k7, k8, 8) // leaving
			sync(false, crashIn == 2)
			if !partial {
				t.Error("applied page by page the device never showed a partial group: the test does not split one")
			}
		})
	}
}
