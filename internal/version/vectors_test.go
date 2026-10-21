package version_test

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
	"github.com/since-sync/since/internal/version"
)

// vector is one row of the type table in docs/design/spec-version.md: a
// one-column row {"v": value} whose value is the Postgres text output of a
// column of the given type.
type vector struct {
	Name string `json:"name"`
	Type string `json:"type"`
	Base string `json:"base"`
	Null bool   `json:"null"`
	Text string `json:"text"`
	// TextRepeat stands for a text too large to list (the 1 MB value).
	TextRepeat *repeat `json:"text_repeat"`
	Tag        int     `json:"tag"`
	Canonical  string  `json:"canonical"`
	// CanonicalRepeat is the same for the canonical bytes: a hex prefix
	// followed by Unit repeated Count times.
	CanonicalRepeat *struct {
		Prefix string `json:"prefix"`
		repeat
	} `json:"canonical_repeat"`
	Version string `json:"version"`
}

type repeat struct {
	Unit  string `json:"unit"`
	Count int    `json:"count"`
}

// TestSpecVectors checks every vector without a database: the value the
// pgtext layer builds from the Postgres text must canonicalize to the
// listed bytes, tag and version. The same file is the contract other
// implementations check against.
func TestSpecVectors(t *testing.T) {
	raw, err := os.ReadFile("testdata/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vectors []vector `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Vectors) < 50 {
		t.Fatalf("only %d vectors; the type table has more", len(file.Vectors))
	}
	for _, v := range file.Vectors {
		t.Run(v.Name, func(t *testing.T) {
			text := v.Text
			if v.TextRepeat != nil {
				text = strings.Repeat(v.TextRepeat.Unit, v.TextRepeat.Count)
			}
			want := v.Canonical
			if r := v.CanonicalRepeat; r != nil {
				want = r.Prefix + strings.Repeat(r.Unit, r.Count)
			}
			col := config.Column{Type: v.Type, Base: v.Base}
			value := pgtext.Decode([]byte(text), v.Null, col)
			row := version.Row{"v": value}

			canon := version.Canonical(row)
			if got := hex.EncodeToString(canon); got != want {
				t.Fatalf("canonical bytes differ for %q:\n got %.120s\nwant %.120s", text, got, want)
			}
			// Layout: u32 len(name) | name | tag | u32 len(value) | value.
			if tag := int(canon[5]); tag != v.Tag {
				t.Errorf("tag = %d, want %d", tag, v.Tag)
			}
			if got := version.Of(row); got != v.Version {
				t.Errorf("version = %s, want %s", got, v.Version)
			}
		})
	}
}
