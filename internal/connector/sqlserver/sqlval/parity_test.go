package sqlval_test

import (
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
	"github.com/since-sync/since/internal/version"
)

// sqlVector is one row of the type table in docs/design/sqlserver.md
// section 7.2: a value as the driver returns it for a column of Type, with
// the version a one-column row {"v": value} must hash to. PG names the
// Postgres vector with the same logical row (PGText tells apart vectors
// sharing a name); PGType with PGText is a Postgres value decoded by
// pgtext when the shared file has no such vector.
type sqlVector struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Driver  driver `json:"driver"`
	Tag     int    `json:"tag"`
	Version string `json:"version"`
	PG      string `json:"pg"`
	PGType  string `json:"pgType"`
	PGText  string `json:"pgText"`
}

type driver struct {
	Kind  string          `json:"kind"`
	Value json.RawMessage `json:"value"`
}

type pgVector struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Base    string `json:"base"`
	Null    bool   `json:"null"`
	Text    string `json:"text"`
	Version string `json:"version"`
}

func loadVectors(t *testing.T) ([]sqlVector, []pgVector) {
	t.Helper()
	raw, err := os.ReadFile("testdata/sql_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var mine struct {
		Vectors []sqlVector `json:"vectors"`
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

// value builds the Go value the driver returns for the vector.
func (d driver) value(t *testing.T) any {
	t.Helper()
	str := func() string {
		var s string
		if err := json.Unmarshal(d.Value, &s); err != nil {
			t.Fatalf("value %s: %v", d.Value, err)
		}
		return s
	}
	num := func(bits int) float64 {
		var s string
		if json.Unmarshal(d.Value, &s) == nil {
			f, err := strconv.ParseFloat(s, bits)
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
		f, err := strconv.ParseFloat(string(d.Value), bits)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	switch d.Kind {
	case "null":
		return nil
	case "bool":
		var b bool
		if err := json.Unmarshal(d.Value, &b); err != nil {
			t.Fatal(err)
		}
		return b
	case "int64":
		n, err := strconv.ParseInt(string(d.Value), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return n
	case "float32":
		return float32(num(32))
	case "float64":
		return num(64)
	case "string":
		return str()
	case "text":
		return []byte(str())
	case "bytes":
		b, err := hex.DecodeString(str())
		if err != nil {
			t.Fatal(err)
		}
		return b
	case "time":
		tm, err := time.Parse(time.RFC3339Nano, str())
		if err != nil {
			t.Fatal(err)
		}
		return tm
	}
	t.Fatalf("unknown driver kind %q", d.Kind)
	return nil
}

func hashOf(t *testing.T, v sqlVector) (string, int) {
	t.Helper()
	h, err := sqlval.Value(v.Driver.value(t), v.Type)
	if err != nil {
		t.Fatalf("Value: %v", err)
	}
	row := version.Row{"v": h}
	return version.Of(row), int(version.Canonical(row)[5])
}

// TestSQLVectors hashes every vector through sqlval.Value and checks the
// listed version and tag.
func TestSQLVectors(t *testing.T) {
	mine, _ := loadVectors(t)
	if len(mine) < 40 {
		t.Fatalf("only %d vectors; the type table has more", len(mine))
	}
	for _, v := range mine {
		t.Run(v.Name, func(t *testing.T) {
			got, tag := hashOf(t, v)
			if got != v.Version {
				t.Errorf("version = %s, want %s", got, v.Version)
			}
			if tag != v.Tag {
				t.Errorf("tag = %d, want %d", tag, v.Tag)
			}
		})
	}
}

// TestPostgresParity is the failing-first test of package 2: each paired
// vector has exactly the version Postgres gives the same logical value,
// by name against the shared vectors and by decoding the Postgres text
// through pgtext.
func TestPostgresParity(t *testing.T) {
	mine, pg := loadVectors(t)
	paired := 0
	for _, v := range mine {
		if v.PG == "" && v.PGType == "" {
			continue
		}
		paired++
		t.Run(v.Name, func(t *testing.T) {
			got, _ := hashOf(t, v)
			if v.PG != "" {
				var match *pgVector
				for i := range pg {
					if pg[i].Name == v.PG && pg[i].Text == v.PGText {
						match = &pg[i]
						break
					}
				}
				if match == nil {
					t.Fatalf("no Postgres vector %q with text %q", v.PG, v.PGText)
				}
				if got != match.Version {
					t.Errorf("version = %s, Postgres vector %q has %s", got, v.PG, match.Version)
				}
				return
			}
			want := version.Of(version.Row{"v": pgtext.Decode([]byte(v.PGText), false, config.Column{Type: v.PGType})})
			if got != want {
				t.Errorf("version = %s, Postgres %s %q hashes to %s", got, v.PGType, v.PGText, want)
			}
		})
	}
	if paired < 30 {
		t.Errorf("only %d paired vectors", paired)
	}
}

// TestRealIsTheShortestText: a real hashes as the float64 nearest its
// shortest round-trip text, never as float64(float32).
func TestRealIsTheShortestText(t *testing.T) {
	h, err := sqlval.Value(float32(0.1), "real")
	if err != nil || h != 0.1 {
		t.Fatalf("real 0.1 = %v %v", h, err)
	}
	if f := float64(float32(0.1)); f == 0.1 || math.Abs(f-0.1) > 1e-8 {
		t.Fatal("test assumption about float32 failed")
	}
}
