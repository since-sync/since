package changes

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

// Reasons a cursor is refused before the store is asked (the other two,
// ReasonPurged and ReasonRestored, come from Vouch). Together they are the
// `reason` of the 409 answer (spec-wire.md).
const (
	// ReasonScope: the token's scope keys differ from the ones the cursor
	// was issued for.
	ReasonScope = "scope"
	// ReasonMalformed: the cursor cannot be read, including every cursor
	// issued before the v2 protocol.
	ReasonMalformed = "malformed"
)

// cursorPrefix starts every v2 cursor. Anything else is malformed.
const cursorPrefix = "v2."

// ErrMalformedCursor is returned by DecodeCursor for a cursor it cannot
// read.
var ErrMalformedCursor = errors.New("changes: the cursor cannot be read")

// ScopeAfterAll is a scope key greater, in byte order, than every real
// one: U+10FFFF is the highest code point, and scope keys start with a
// column name or "*". Position{Pos: p, Scope: ScopeAfterAll} is "after
// everything at p". It is valid UTF-8, so Postgres and SQLite accept it
// as a text parameter.
const ScopeAfterAll = "\U0010FFFF"

// Through is the place after every entry at pos: a cursor there has seen
// everything up to and including pos.
func Through(pos int64) Position { return Position{Pos: pos, Scope: ScopeAfterAll} }

// ComparePositions orders places in the change stream: by position, then
// scope key, then doc id, the strings compared byte by byte (Postgres
// COLLATE "C", SQLite BINARY). It returns -1, 0 or +1.
func ComparePositions(a, b Position) int {
	switch {
	case a.Pos < b.Pos:
		return -1
	case a.Pos > b.Pos:
		return 1
	}
	if c := strings.Compare(a.Scope, b.Scope); c != 0 {
		return c
	}
	return strings.Compare(a.DocID, b.DocID)
}

// At is the place of an entry in the change stream.
func (e Entry) At() Position { return Position{Pos: e.Position, Scope: e.Scope, DocID: e.DocID} }

// Cursor is what a v2 cursor carries. Devices never read it; the server
// issues it with a page and reads it back on the next pull or check.
type Cursor struct {
	// Identity is the database cluster's identity (Store.Identity).
	Identity string `json:"i"`
	// Generation is the id of the generation Pos belongs to.
	Generation string `json:"g"`
	// Pos, Scope and DocID are the place reached: the last entry sent, or
	// Through(applied_through) once everything up to it was seen.
	Pos   int64  `json:"p"`
	Scope string `json:"s"`
	DocID string `json:"d"`
	// Fingerprint is ScopeFingerprint of the token's scope keys.
	Fingerprint string `json:"f"`
}

// Place is the cursor's place in the change stream.
func (c Cursor) Place() Position { return Position{Pos: c.Pos, Scope: c.Scope, DocID: c.DocID} }

// EncodeCursor writes a cursor as v2.<base64url of its JSON>.
func EncodeCursor(c Cursor) string {
	b, _ := json.Marshal(c) // strings and an integer: cannot fail
	return cursorPrefix + base64.RawURLEncoding.EncodeToString(b)
}

// DecodeCursor reads a cursor EncodeCursor wrote. Any other string,
// including a cursor of the protocol before v2, is ErrMalformedCursor.
func DecodeCursor(s string) (Cursor, error) {
	payload, ok := strings.CutPrefix(s, cursorPrefix)
	if !ok {
		return Cursor{}, ErrMalformedCursor
	}
	b, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return Cursor{}, ErrMalformedCursor
	}
	var c Cursor
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil || dec.More() {
		return Cursor{}, ErrMalformedCursor
	}
	if c.Identity == "" || len(c.Generation) != GenerationIDLength || c.Fingerprint == "" || c.Pos < 0 {
		return Cursor{}, ErrMalformedCursor
	}
	if _, err := hex.DecodeString(c.Generation); err != nil {
		return Cursor{}, ErrMalformedCursor
	}
	return c, nil
}

// ScopeFingerprint is the fingerprint of a set of scope keys: a hash of
// the keys sorted, so the order they were listed in does not matter. A
// cursor carries it, and a token whose keys differ answers ReasonScope.
func ScopeFingerprint(keys []string) string {
	sorted := slices.Clone(keys)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	h := sha256.New()
	for _, k := range sorted {
		// NUL never occurs in a scope key: tokens carrying one are refused.
		h.Write([]byte(k))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}
