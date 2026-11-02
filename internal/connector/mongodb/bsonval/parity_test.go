package bsonval_test

import (
	"encoding/json"
	"os"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
	"github.com/since-sync/since/internal/version"
)

// bsonVector is one BSON value of the type table in docs/design/mongodb.md
// section 7.2 with the version it must hash to. Doc is the canonical
// Extended JSON of a one-field document {"v": value}. PG names the vector
// of internal/version/testdata/vectors.json that has the same logical row
// (PGText tells apart the vectors that share a name); a paired vector must
// have exactly that vector's version.
type bsonVector struct {
	Name    string `json:"name"`
	Doc     string `json:"doc"`
	Tag     int    `json:"tag"`
	Version string `json:"version"`
	PG      string `json:"pg"`
	PGText  string `json:"pgText"`
}

type pgVector struct {
	Name    string `json:"name"`
	Text    string `json:"text"`
	Version string `json:"version"`
}

func loadVectors(t *testing.T) ([]bsonVector, []pgVector) {
	t.Helper()
	raw, err := os.ReadFile("testdata/bson_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var mine struct {
		Vectors []bsonVector `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &mine); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile("../../../version/testdata/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var pg struct {
		Vectors []pgVector `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &pg); err != nil {
		t.Fatal(err)
	}
	return mine.Vectors, pg.Vectors
}

func rawDoc(t *testing.T, extjson string) bson.Raw {
	t.Helper()
	var d bson.D
	if err := bson.UnmarshalExtJSON([]byte(extjson), true, &d); err != nil {
		t.Fatalf("extended JSON %s: %v", extjson, err)
	}
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return bson.Raw(b)
}

// TestBSONVectors hashes every BSON vector through bsonval.Row and checks
// the listed version and tag.
func TestBSONVectors(t *testing.T) {
	mine, _ := loadVectors(t)
	if len(mine) < 40 {
		t.Fatalf("only %d vectors; the type table has more", len(mine))
	}
	for _, v := range mine {
		t.Run(v.Name, func(t *testing.T) {
			row := bsonval.Row(rawDoc(t, v.Doc), bsonval.Fields{Declared: []string{"v"}})
			if got := version.Of(row); got != v.Version {
				t.Errorf("version = %s, want %s", got, v.Version)
			}
			if tag := int(version.Canonical(row)[5]); tag != v.Tag {
				t.Errorf("tag = %d, want %d", tag, v.Tag)
			}
		})
	}
}

// TestParityWithPostgresVectors asserts, by vector name, that each BSON
// value paired with a Postgres vector has exactly that vector's version:
// the same logical row hashes identically on both engines.
func TestParityWithPostgresVectors(t *testing.T) {
	mine, pg := loadVectors(t)
	paired := 0
	for _, v := range mine {
		if v.PG == "" {
			continue
		}
		paired++
		t.Run(v.Name, func(t *testing.T) {
			var found []pgVector
			for _, p := range pg {
				if p.Name == v.PG && (v.PGText == "" || p.Text == v.PGText) {
					found = append(found, p)
				}
			}
			if len(found) != 1 {
				t.Fatalf("pg vector %q text %q matches %d vectors, want exactly 1", v.PG, v.PGText, len(found))
			}
			if v.Version != found[0].Version {
				t.Errorf("file lists %s, Postgres %s has %s", v.Version, v.PG, found[0].Version)
			}
			row := bsonval.Row(rawDoc(t, v.Doc), bsonval.Fields{Declared: []string{"v"}})
			if got := version.Of(row); got != found[0].Version {
				t.Errorf("BSON version %s, Postgres %s version %s", got, v.PG, found[0].Version)
			}
		})
	}
	if paired < 30 {
		t.Errorf("only %d paired vectors", paired)
	}
}
