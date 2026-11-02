package engine

import (
	"testing"

	"github.com/since-sync/since/internal/config"
)

func TestKeysAreCanonical(t *testing.T) {
	info := config.TableInfo{
		PrimaryKey: []string{"id"},
		Columns:    map[string]config.Column{"id": {Kind: config.KindUUID, Type: "uuid"}},
	}
	want := "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"
	for _, in := range []string{
		"0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0",
		"0F1E2D3C-4B5A-6978-8796-A5B4C3D2E1F0",
		"{0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0}",
		"0f1e2d3c4b5a69788796a5b4c3d2e1f0",
		" 0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0 ",
	} {
		got, err := keyString(info, map[string]any{"id": in})
		if err != nil || got != want {
			t.Errorf("%q: got %q %v, want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"42", "not-a-uuid", "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1"} {
		if _, err := keyString(info, map[string]any{"id": bad}); err == nil {
			t.Errorf("%q should be refused as a key", bad)
		}
	}

	oid := config.TableInfo{
		PrimaryKey: []string{"_id"},
		Columns:    map[string]config.Column{"_id": {Kind: config.KindUUID, Type: "objectId"}},
	}
	if got, err := keyString(oid, map[string]any{"_id": "65A1B2C3D4E5F60718293A4B"}); err != nil || got != "65a1b2c3d4e5f60718293a4b" {
		t.Errorf("objectId: %q %v", got, err)
	}
	if _, err := keyString(oid, map[string]any{"_id": "65a1"}); err == nil {
		t.Error("a short ObjectId should be refused")
	}
}
