package clienttest

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/since-sync/since/internal/client"
)

func threeRowPage() Scenario {
	return Scenario{
		Name: "first-sync-three-rows",
		Script: map[string][]Response{
			PathPull: {
				WaitingPage("", false, 2),
				PageAnswer(Page{Cursor: "v2.b", Changes: []Change{
					Upsert("t", "1", "h:1", Row("id", `"1"`, "n", `1.50`)),
					Upsert("t", "2", "h:2", Row("id", `"2"`)),
					Delete("t", "3"),
				}}),
			},
		},
	}
}

// A first sync over three pages. The second page leaves a group open, so
// nothing is applied until the third page, which is caught up.
func threePagesOpenGroup() Scenario {
	return Scenario{
		Name: "first-sync-three-pages-open-group",
		Script: map[string][]Response{
			PathPull: {
				FirstPage(Page{Cursor: "c1", More: true, Bootstrap: true, Changes: []Change{
					Upsert("t", "1", "h:1", Row("id", `"1"`)),
				}}, 3, false),
				PageAnswer(Page{Cursor: "c2", More: true, OpenGroup: true, Changes: []Change{
					Upsert("t", "2", "h:2", Row("id", `"2"`)),
				}}),
				PageAnswer(Page{Cursor: "c3", Changes: []Change{
					Upsert("t", "3", "h:3", Row("id", `"3"`)),
				}}),
			},
		},
	}
}

// The server is busy once, then answers. The wait it asked for is recorded.
func busyThenSuccess() Scenario {
	return Scenario{
		Name:  "busy-retry-after-then-success",
		Start: client.State{Cursor: "c0"},
		Script: map[string][]Response{
			PathCheck: {Unavailable("busy", 7), CheckAnswer(true, "c0")},
			PathPull: {PageAnswer(Page{Cursor: "c1", Changes: []Change{
				Upsert("t", "1", "h:1", Row("id", `"1"`)),
			}})},
		},
	}
}

func local(table, id, version, rev string, row map[string]json.RawMessage) client.Local {
	return client.Local{Table: table, Key: map[string]string{"id": id}, Values: row, Version: version, Rev: rev}
}

func sent(l client.Local) PushChange {
	return PushChange{Table: l.Table, Key: l.Key, Values: l.Values, Version: l.Version}
}

func stored(pairs ...string) map[string]map[string]json.RawMessage {
	m := map[string]map[string]json.RawMessage{"t": {}}
	for _, id := range pairs {
		m["t"][id] = json.RawMessage(`{"id":"` + id + `"}`)
	}
	return m
}

// A 409 purged, then a clean resync: the pending edit is pushed first, every
// row is marked, the pull from scratch brings rows 1 and 2 back (row 2 with
// the edit), and the sweep deletes row 3, which the server no longer has.
func purgedThenResync() Scenario {
	edit := local("t", "2", "h:2", "r1", Row("id", `"2"`, "n", `5`))
	return Scenario{
		Name:    "purged-then-resync",
		Start:   client.State{Cursor: "c5"},
		Rows:    stored("1", "2", "3"),
		Pending: []client.Local{edit},
		Check: func(h *RecordingHost) error {
			_, has3 := h.Rows["t"]["3"]
			if h.State.Cursor != "r2" || h.State.Resyncing || has3 || len(h.Marked) != 0 {
				return fmt.Errorf("cursor %q, resyncing %v, rows %v, marked %v", h.State.Cursor, h.State.Resyncing, h.Rows["t"], h.Marked)
			}
			if ok, _ := SameJSON(h.Rows["t"]["2"], json.RawMessage(`{"id":"2","n":5}`)); !ok {
				return fmt.Errorf("row 2 is %s: the edit did not survive", h.Rows["t"]["2"])
			}
			return nil
		},
		Script: map[string][]Response{
			PathPush: {PushAnswer(Applied(sent(edit), "h:20"))},
			PathPull: {
				CursorTooOld("purged"),
				FirstPage(Page{Cursor: "r1", More: true, Bootstrap: true, Changes: []Change{
					Upsert("t", "1", "h:1", Row("id", `"1"`)),
				}}, 2, false),
				PageAnswer(Page{Cursor: "r2", Changes: []Change{
					Upsert("t", "2", "h:20", Row("id", `"2"`, "n", `5`)),
				}}),
			},
		},
	}
}

// A restart in the middle of a pass: staging and the staged cursor were
// stored together, so the pull continues from the staged cursor and the
// caught-up page applies staging first.
func resumeFromStaged() Scenario {
	return Scenario{
		Name:    "resume-after-restart-from-staged-cursor",
		Start:   client.State{Cursor: "c0", Staged: "c2", StagedCount: 1},
		Staging: []client.Change{{Table: "t", Key: map[string]string{"id": "1"}, Op: "upsert", Version: "h:1", Row: Row("id", `"1"`)}},
		Script: map[string][]Response{
			PathPull: {PageAnswer(Page{Cursor: "c3", Changes: []Change{
				Upsert("t", "2", "h:2", Row("id", `"2"`)),
			}})},
		},
	}
}

// One push answered with each kind of result, in order.
func pushFourOutcomes() Scenario {
	a := local("t", "1", "h:1", "r1", Row("id", `"1"`, "n", `1`))
	b := local("t", "2", "h:2", "r1", Row("id", `"2"`, "n", `2`))
	c := local("t", "3", "", "r1", Row("id", `"3"`, "n", `-1`))
	d := local("t", "4", "h:4", "r1", Row("id", `"4"`, "n", `4`))
	return Scenario{
		Name:    "push-applied-conflict-rejected-gone",
		Start:   client.State{Cursor: "c0"},
		Rows:    stored("1", "2", "4"),
		Pending: []client.Local{a, b, c, d},
		Script: map[string][]Response{
			PathPush: {PushAnswer(
				Applied(sent(a), "h:10"),
				Conflict(sent(b), "h:11", Row("id", `"2"`, "n", `22`)),
				Rejected(sent(c), ReasonConstraint, "n must not be negative"),
				Gone(sent(d)),
			)},
			PathPull: {PageAnswer(Page{Cursor: "c1"})},
		},
	}
}

// Every attempt to apply the page fails: the core tries maxApplyRetries
// times, reports apply-failed and leaves the stored cursor where it was.
func applyFailed() Scenario {
	return Scenario{
		Name:      "apply-error-retried-then-apply-failed",
		Start:     client.State{Cursor: "c0"},
		FailApply: client.DefaultMaxApplyRetries,
		WantErr:   true,
		Check: func(h *RecordingHost) error {
			if h.State.Cursor != "c0" || len(h.Rows["t"]) != 0 {
				return fmt.Errorf("cursor %q, rows %v: want c0 and nothing stored", h.State.Cursor, h.Rows["t"])
			}
			return nil
		},
		Script: map[string][]Response{
			PathCheck: {CheckAnswer(true, "c0")},
			PathPull: {PageAnswer(Page{Cursor: "c1", Changes: []Change{
				Upsert("t", "1", "h:1", Row("id", `"1"`)),
			}})},
		},
	}
}

func TestConformanceFixtures(t *testing.T) {
	for _, sc := range []Scenario{
		threeRowPage(),
		threePagesOpenGroup(),
		busyThenSuccess(),
		purgedThenResync(),
		resumeFromStaged(),
		pushFourOutcomes(),
		applyFailed(),
	} {
		t.Run(sc.Name, func(t *testing.T) {
			got, host, err := RunHost(sc)
			if (err != nil) != sc.WantErr {
				t.Fatalf("sync: error %v, want error %v", err, sc.WantErr)
			}
			if sc.Check != nil {
				if err := sc.Check(host); err != nil {
					t.Error(err)
				}
			}
			path := filepath.Join(FixtureDir, safeName(sc.Name)+".json")
			if UpdateFixtures() {
				if _, err := WriteFixture(FixtureDir, got); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := ReadFixture(path)
			if err != nil {
				t.Fatalf("read fixture (run with SINCE_UPDATE_FIXTURES=1 to record): %v", err)
			}
			for _, d := range Compare(want, got) {
				t.Error(d)
			}
			replayed, err := Replay(want)
			if err != nil && !sc.WantErr {
				t.Fatalf("replay: %v", err)
			}
			for _, d := range Compare(want, replayed) {
				t.Error("replay: " + d)
			}
		})
	}
}
