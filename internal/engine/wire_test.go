package engine

import (
	"encoding/json"
	"math"
	"testing"
)

// A double NaN or infinity inside an embedded document (MongoDB) travels
// as its string, as one at the top level or in an array does.
func TestWireNonFiniteInsideDocuments(t *testing.T) {
	w := Wire{"doc": map[string]any{"a": math.NaN(), "b": []any{math.Inf(1)}, "c": map[string]any{"d": math.Inf(-1)}, "e": 1.5}}
	b, err := json.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(b), `{"doc":{"a":"NaN","b":["Infinity"],"c":{"d":"-Infinity"},"e":1.5}}`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
