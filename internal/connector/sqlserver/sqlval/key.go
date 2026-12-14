package sqlval

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/version"
)

// Byte limits of the varbinary columns of since.since_changes (design 2.2
// and section 1): longer text is refused.
const (
	MaxKeyBytes   = 1000
	MaxScopeBytes = 500
	MaxTableBytes = 128
)

// KeyText renders one key column's value (or a scopeFk column holding a
// parent's key) as key text (design 7.1): an integer as decimal, a
// uniqueidentifier lowercase and hyphenated in textual byte order, a
// character type as stored (char padding included), a decimal of scale 0
// as its digits. Any other type is an error naming it.
func KeyText(v any, typ string) (string, error) {
	if v == nil {
		return "", fmt.Errorf("a key column of type %s is NULL", typ)
	}
	switch TypeName(typ) {
	case "tinyint", "smallint", "int", "bigint":
		if n, ok := asInt64(v); ok {
			return strconv.FormatInt(n, 10), nil
		}
	case "uniqueidentifier":
		if s, ok := uuidText(v); ok {
			return s, nil
		}
	case "char", "varchar", "nchar", "nvarchar", "sysname":
		switch x := v.(type) {
		case string:
			return x, nil
		case []byte:
			return string(x), nil
		}
	case "decimal", "numeric":
		if s, ok := decimalText(v); ok && !strings.ContainsAny(s, ".eE") {
			return s, nil
		}
		return "", fmt.Errorf("a key of type %s must have scale 0", typ)
	default:
		return "", fmt.Errorf("a key column of type %s is not supported", typ)
	}
	return "", fmt.Errorf("a %T is not a key of type %s", v, typ)
}

// JoinKey is the key text of a row: its key columns' texts in key order,
// joined with connector.KeySep.
func JoinKey(values []any, types []string) (string, error) {
	if len(values) != len(types) {
		return "", fmt.Errorf("%d key values for %d key columns", len(values), len(types))
	}
	parts := make([]string, len(values))
	for i, v := range values {
		s, err := KeyText(v, types[i])
		if err != nil {
			return "", err
		}
		parts[i] = s
	}
	return connector.JoinKey(parts), nil
}

// ParseKey is the inverse of KeyText for one key column: key text back to
// the parameter that finds the row. Only the canonical spelling is
// accepted (no sign or leading zeros on numbers, lowercase hyphenated
// UUIDs), so a key always reads back as the text it came from; anything
// else is absent, never an error that ends a pull. A varchar or char key
// gets an mssql.VarChar parameter so the comparison seeks the index.
func ParseKey(text, typ string) (any, error) {
	name := TypeName(typ)
	switch name {
	case "tinyint", "smallint", "int", "bigint":
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != text {
			return nil, errKey
		}
		if r := integerRange[name]; n < r[0] || n > r[1] {
			return nil, errKey
		}
		return n, nil
	case "uniqueidentifier":
		u, ok := canonicalUUID(text)
		if !ok || u != text {
			return nil, errKey
		}
		return u, nil
	case "char", "varchar":
		return mssql.VarChar(text), nil
	case "nchar", "nvarchar", "sysname":
		return text, nil
	case "decimal", "numeric":
		if !canonicalInteger(text) || len(strings.TrimPrefix(text, "-")) > maxDecimalDigits {
			return nil, errKey
		}
		return text, nil
	}
	return nil, fmt.Errorf("a key column of type %s is not supported", typ)
}

// canonicalInteger reports whether s is an integer written as KeyText
// writes one: digits, no leading zero, an optional minus, never -0.
func canonicalInteger(s string) bool {
	digits := strings.TrimPrefix(s, "-")
	if !allDigits(digits) {
		return false
	}
	if len(digits) > 1 && digits[0] == '0' {
		return false
	}
	return s != "-0"
}

// SplitKey is the inverse of JoinKey: the parameters of each key column.
func SplitKey(text string, types []string) ([]any, error) {
	parts := connector.SplitKey(text)
	if len(parts) != len(types) {
		return nil, errKey
	}
	out := make([]any, len(parts))
	for i, p := range parts {
		v, err := ParseKey(p, types[i])
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// WritableKey refuses key text push must not write (design 7.1): a string
// key ending in a space, which SQL Server's = would match with the key
// without it, and key text longer than since_changes holds.
func WritableKey(text string) error {
	if strings.HasSuffix(text, " ") {
		return fmt.Errorf("a key ending in a space is refused: SQL Server compares it equal to the key without the space")
	}
	return KeyFits(text)
}

// NoNul refuses text containing U+0000. since_changes keeps key, scope and
// table text as varbinary, and SQL Server's varbinary comparison ignores
// trailing zero bytes, so such text could collide with the same text
// without the zero (design 2.2). what names the text in the message.
func NoNul(what, text string) error {
	if strings.ContainsRune(text, 0) {
		return fmt.Errorf("%s contains U+0000, which since_changes cannot keep apart from the same text without it", what)
	}
	return nil
}

// ScopeFits refuses scope text since_changes cannot hold: longer than
// MaxScopeBytes bytes of UTF-8, or containing U+0000.
func ScopeFits(text string) error {
	if len(text) > MaxScopeBytes {
		return fmt.Errorf("scope text of %d bytes is longer than the %d since_changes holds", len(text), MaxScopeBytes)
	}
	return NoNul("scope text", text)
}

// TableFits refuses a table name since_changes cannot hold: longer than
// MaxTableBytes bytes of UTF-8, or containing U+0000.
func TableFits(name string) error {
	if len(name) > MaxTableBytes {
		return fmt.Errorf("table name of %d bytes is longer than the %d since_changes holds", len(name), MaxTableBytes)
	}
	return NoNul("table name", name)
}

// KeyFits refuses key text since_changes cannot hold: longer than
// MaxKeyBytes bytes of UTF-8, or containing U+0000.
func KeyFits(text string) error {
	if err := NoNul("key text", text); err != nil {
		return err
	}
	if len(text) > MaxKeyBytes {
		return fmt.Errorf("key text of %d bytes is longer than the %d since_changes holds", len(text), MaxKeyBytes)
	}
	return nil
}

// ScopeText is the canonical text of a scope column's value: the key text
// of the types KeyText takes, a bool as true or false, a date as
// YYYY-MM-DD and a moment as RFC 3339 UTC, anything else as its reduced
// value's canonical text. NULL is "", which no token holds. Scope text is
// the stored value, compared exactly: a token claim of A does not match a
// stored a (design 7.1).
func ScopeText(v any, typ string) string {
	if v == nil {
		return ""
	}
	if s, err := KeyText(v, typ); err == nil {
		return s
	}
	h, err := Value(v, typ)
	if err != nil || h == nil {
		return ""
	}
	switch x := h.(type) {
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case version.Date:
		return x.String()
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case []byte:
		return hex.EncodeToString(x)
	}
	canon := version.Canonical(version.Row{"v": h})
	return string(canon[10:])
}
