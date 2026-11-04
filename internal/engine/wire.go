package engine

import (
	"encoding/json"
	"math"
)

// Wire is a row as it goes out in a response. JSON has no NaN or
// infinity, so a float column holding one travels as the string the
// database spells it with ("NaN", "Infinity", "-Infinity"), as a numeric
// column's already does, rather than failing the whole response.
type Wire map[string]any

// MarshalJSON implements json.Marshaler.
func (w Wire) MarshalJSON() ([]byte, error) {
	if w == nil {
		return []byte("null"), nil
	}
	var out map[string]any
	for k, v := range w {
		if s, ok := finite(v); ok {
			if out == nil {
				out = make(map[string]any, len(w))
				for k2, v2 := range w {
					out[k2] = v2
				}
			}
			out[k] = s
		}
	}
	if out == nil {
		return json.Marshal(map[string]any(w))
	}
	return json.Marshal(out)
}

// finite returns the replacement for a value JSON cannot carry.
func finite(v any) (any, bool) {
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case float32:
		f = float64(x)
	case []any:
		var cp []any
		for i, e := range x {
			if s, ok := finite(e); ok {
				if cp == nil {
					cp = append([]any(nil), x...)
				}
				cp[i] = s
			}
		}
		if cp == nil {
			return nil, false
		}
		return cp, true
	case map[string]any:
		// An embedded document (MongoDB) can hold a double NaN or
		// infinity at any depth; Postgres json never does.
		var cp map[string]any
		for k, e := range x {
			if s, ok := finite(e); ok {
				if cp == nil {
					cp = make(map[string]any, len(x))
					for k2, e2 := range x {
						cp[k2] = e2
					}
				}
				cp[k] = s
			}
		}
		if cp == nil {
			return nil, false
		}
		return cp, true
	default:
		return nil, false
	}
	switch {
	case math.IsNaN(f):
		return "NaN", true
	case math.IsInf(f, 1):
		return "Infinity", true
	case math.IsInf(f, -1):
		return "-Infinity", true
	}
	return nil, false
}
