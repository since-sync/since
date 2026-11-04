package changes

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func goldenMongo() string {
	return MongoSetupScript("app", "since_rw", []string{"employees", "shift_types", "Training Records"})
}

// The MongoDB setup script is what an administrator reviews, so a change
// to it must be deliberate: the bytes are pinned by a golden file.
func TestMongoSetupScriptGolden(t *testing.T) {
	path := filepath.Join("testdata", "setup.golden.mongo.js")
	got := goldenMongo()
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("setup script differs from %s (run go test ./internal/changes -update if intended):\n%s", path, got)
	}
}

func TestMongoSetupScriptIsStable(t *testing.T) {
	a := MongoSetupScript("app", "r", []string{"b", "a", "c"})
	b := MongoSetupScript("app", "r", []string{"c", "a", "b", "a"})
	if a != b {
		t.Error("the same set of collections in another order or with a duplicate must give the same bytes")
	}
	if strings.ContainsAny(a, "\u2013\u2014") {
		t.Error("dash character in output")
	}
}

func TestMongoSetupScriptPieces(t *testing.T) {
	out := MongoSetupScript(`we"ird`, `us"er`, []string{"orders"})
	for _, want := range []string{
		`db.getSiblingDB("we\"ird")`,
		`grantRolesToUser("us\"er", [{role: "since_sync", db: "we\"ird"}]`,
		`{resource: {db: "we\"ird", collection: "orders"}, actions: ["insert", "update"]}`,
		`name: "since_changes_pk"`, `name: "since_changes_live_idx"`, `name: "since_changes_scope_position_idx"`,
		`name: "since_changes_position_idx"`, `name: "since_changes_parent_idx"`,
		`seed("identity"`, `i < 4096`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("script lacks %s:\n%s", want, out)
		}
	}
	none := MongoSetupScript("app", "", []string{"orders"})
	if strings.Contains(none, "createRole") || strings.Contains(none, "grantRolesToUser") || !strings.Contains(none, "No role was given") {
		t.Errorf("a script without a role prints one:\n%s", none)
	}
}
