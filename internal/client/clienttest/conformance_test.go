package clienttest

import (
	"path/filepath"
	"testing"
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

func TestConformanceFixtures(t *testing.T) {
	for _, sc := range []Scenario{threeRowPage()} {
		t.Run(sc.Name, func(t *testing.T) {
			got, err := Run(sc)
			if err != nil {
				t.Fatalf("sync: %v", err)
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
			if err != nil {
				t.Fatalf("replay: %v", err)
			}
			for _, d := range Compare(want, replayed) {
				t.Error("replay: " + d)
			}
		})
	}
}
