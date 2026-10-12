package scope

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/since-sync/since/internal/config"
)

// RowFrom builds a Row from a row's decoded column values under the
// table's scope declaration. Dimensions whose value cannot be read are
// absent, which Stamp and Matches treat like a NULL scope column.
func RowFrom(t config.Table, values map[string]any) Row {
	out := Row{}
	for _, name := range t.ScopeColumns() {
		if v, ok := Value(values, name); ok {
			out[name] = v
		}
	}
	return out
}

// Value reads one scope dimension from decoded column values. A plain
// column contributes its text form. A path contributes the key's value when
// the column holds a JSON object and the key is a string or a number; an
// empty string, a missing key, a nested object, a boolean, or null yields
// false. Numbers render as their decimal text, so {"_id": 42} and a token
// carrying "team._id:42" agree.
func Value(values map[string]any, name string) (string, bool) {
	base, key, isPath := config.SplitScope(name)
	v, ok := values[base]
	if !ok || v == nil {
		return "", false
	}
	if !isPath {
		return text(v)
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return "", false
	}
	inner, ok := obj[key]
	if !ok {
		return "", false
	}
	switch x := inner.(type) {
	case string:
		return x, x != ""
	case json.Number:
		return string(x), true
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), true
	}
	return "", false
}

func text(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, x != ""
	case []byte:
		return string(x), len(x) > 0
	case json.Number:
		return string(x), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case int:
		return strconv.Itoa(x), true
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), true
	case bool:
		return strconv.FormatBool(x), true
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano), true
	case fmt.Stringer:
		return x.String(), true
	}
	return fmt.Sprint(v), true
}
