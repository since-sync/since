package bsonval

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/version"
)

// IDType is the type of a collection's _id (docs/design/mongodb.md 7.1).
type IDType string

const (
	IDObjectID IDType = "objectId"
	IDUUID     IDType = "uuid"
	IDString   IDType = "string"
	IDInt32    IDType = "int"
	IDInt64    IDType = "long"
)

// IDTypeOf maps the validator's _id bsonType to an IDType; no declared
// type means ObjectId.
func IDTypeOf(bsonType string) (IDType, error) {
	switch bsonType {
	case "", "objectId":
		return IDObjectID, nil
	case "binData", "uuid":
		return IDUUID, nil
	case "string":
		return IDString, nil
	case "int":
		return IDInt32, nil
	case "long":
		return IDInt64, nil
	}
	return "", fmt.Errorf("_id type %q is not supported; use objectId, binData (UUID), string, int or long", bsonType)
}

// KeyText renders an _id (or a scopeFk field holding a parent's key) as key
// text: an ObjectId as 24 lowercase hex, a UUID (binData subtype 4) as a
// lowercase hyphenated UUID, a string as stored, an int32 or int64 as
// decimal. Any other type is an error naming it.
func KeyText(v any) (string, error) {
	rv, err := toRaw(v)
	if err != nil {
		return "", err
	}
	switch rv.Type {
	case bson.TypeObjectID:
		return rv.ObjectID().Hex(), nil
	case bson.TypeString:
		return rv.StringValue(), nil
	case bson.TypeInt32:
		return strconv.FormatInt(int64(rv.Int32()), 10), nil
	case bson.TypeInt64:
		return strconv.FormatInt(rv.Int64(), 10), nil
	case bson.TypeBinary:
		if sub, data := rv.Binary(); sub == bson.TypeBinaryUUID && len(data) == 16 {
			return uuidText(data), nil
		}
		return "", fmt.Errorf("_id of type binData with another subtype or length is not supported")
	}
	return "", fmt.Errorf("_id of type %s is not supported", typeName(rv.Type))
}

func typeName(t bson.Type) string {
	if t == bson.TypeEmbeddedDocument {
		return "object"
	}
	return t.String()
}

// ParseKey is the inverse of KeyText: key text back to the typed _id. Only
// the canonical spelling is accepted (lowercase hex, no sign or leading
// zeros on numbers), so a key always reads back as the text it came from.
func ParseKey(t IDType, text string) (any, error) {
	switch t {
	case IDObjectID:
		if len(text) != 24 || !isLowerHex(text) {
			return nil, fmt.Errorf("key is not an ObjectId (24 lowercase hex digits)")
		}
		id, err := bson.ObjectIDFromHex(text)
		if err != nil {
			return nil, fmt.Errorf("key is not an ObjectId (24 lowercase hex digits)")
		}
		return id, nil
	case IDUUID:
		b, ok := parseUUID(text)
		if !ok {
			return nil, fmt.Errorf("key is not a lowercase hyphenated UUID")
		}
		return bson.Binary{Subtype: bson.TypeBinaryUUID, Data: b}, nil
	case IDString:
		return text, nil
	case IDInt32, IDInt64:
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != text {
			return nil, fmt.Errorf("key is not a decimal integer")
		}
		if t == IDInt64 {
			return n, nil
		}
		if n < -1<<31 || n > 1<<31-1 {
			return nil, fmt.Errorf("key is outside the range of an int32")
		}
		return int32(n), nil
	}
	return nil, fmt.Errorf("unknown _id type %q", string(t))
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func parseUUID(s string) ([]byte, bool) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return nil, false
	}
	h := strings.ReplaceAll(s, "-", "")
	if !isLowerHex(h) {
		return nil, false
	}
	b, err := hex.DecodeString(h)
	return b, err == nil
}

// ScopeText is the canonical text of a scope field's value
// (docs/design/mongodb.md 6.4): the key text of an ObjectId or UUID, a
// string as stored, a number as its canonical text (an int32 7, an int64 7
// and a double 7.0 all read 7), a bool as true or false, a date as RFC 3339
// UTC. A missing or null value is "", like SQL NULL. A value of any other
// type is its canonical text as the version hash reads it.
func ScopeText(v any) string {
	rv, err := toRaw(v)
	if err != nil {
		return ""
	}
	switch rv.Type {
	case bson.TypeNull, bson.TypeUndefined:
		return ""
	case bson.TypeBoolean:
		return strconv.FormatBool(rv.Boolean())
	case bson.TypeDateTime:
		return reduceWire(rv).(string)
	}
	h := reduce(rv, false)
	if s, ok := h.(string); ok {
		return s
	}
	canon := version.Canonical(version.Row{"v": h})
	if tag := canon[5]; tag == 5 {
		return hex.EncodeToString(canon[10:])
	}
	return string(canon[10:])
}

func reduceWire(rv bson.RawValue) any { return reduce(rv, true) }
