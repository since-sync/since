package changes

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	// Fingerprint is ScopeFingerprint of the token's scope claims and the
	// configuration's scope rules.
	Fingerprint string `json:"f"`
	// FirstSync is A0, set on every cursor of a first sync (one that began
	// from an empty cursor): applied_through as its first page read it. It
	// stays until the place passes it. While it is set, pull skips the
	// deleted entries at or below it (the device never held those rows) and
	// a purge horizon at or below it does not make the cursor purged. 0 on
	// every other cursor.
	FirstSync int64 `json:"a,omitempty"`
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
	if c.Identity == "" || len(c.Generation) != GenerationIDLength || c.Fingerprint == "" || c.Pos < 0 || c.FirstSync < 0 {
		return Cursor{}, ErrMalformedCursor
	}
	if _, err := hex.DecodeString(c.Generation); err != nil {
		return Cursor{}, ErrMalformedCursor
	}
	return c, nil
}

// ScopeFingerprint is the fingerprint a cursor carries: a hash of the
// token's scope claims ("column:value" entries, sorted, so the order they
// were listed in does not matter) and of rules, the digest of the
// configuration's scope rules (which columns define each scope, and the
// scopeFk edges). It never depends on which tables are configured, so
// adding or removing a table keeps every cursor; a token whose claims
// differ, or a configuration that changed what a scope means, answers
// ReasonScope.
func ScopeFingerprint(claims []string, rules string) string {
	sorted := slices.Clone(claims)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	h := sha256.New()
	for _, k := range sorted {
		// NUL never occurs in a claim: tokens carrying one are refused.
		h.Write([]byte(k))
		h.Write([]byte{0})
	}
	h.Write([]byte{0})
	h.Write([]byte(rules))
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// ScopeRules is the digest of a set of scope rules, each one a string that
// describes a rule without naming its table ("s:site_id,tenant_id", "*",
// "fk:employee_id>s:site_id,tenant_id"). The set is sorted and repeats
// dropped: two tables with the same rule count once, so adding a table
// whose rule another table already has changes nothing.
func ScopeRules(rules []string) string {
	sorted := slices.Clone(rules)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	h := sha256.New()
	for _, r := range sorted {
		h.Write([]byte(r))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// CursorCodec writes and reads the cursors devices hold. Without keys (the
// zero value, or nil) a cursor is plain: v2.<base64url of its JSON>, which
// anyone holding it can read. With keys it is sealed with AES-256-GCM:
// v2.<key id>.<base64url of nonce || ciphertext>, the key id in the clear
// so a codec holding older keys still opens a cursor sealed under one.
// The prefix is bound to the ciphertext, so a cursor cannot be moved to
// another key id. A sealed codec still reads plain cursors (issued before
// sealing was turned on); it never writes them.
type CursorCodec struct {
	current *cursorKey
	byID    map[string]*cursorKey
}

type cursorKey struct {
	id   string
	aead cipher.AEAD
}

// cursorKeyIDLength is the length of a key id: hex digits of a hash of the
// derived key.
const cursorKeyIDLength = 8

// NewCursorCodec returns a codec sealing with the first key and opening
// with any of them. Each key is the 32-byte auth.scopeCipher key; the
// cursor key is derived from it (HMAC-SHA256), so the token's scope claim
// and the cursors never share a key. No keys means plain cursors.
func NewCursorCodec(keys ...[]byte) (*CursorCodec, error) {
	c := &CursorCodec{byID: map[string]*cursorKey{}}
	for i, k := range keys {
		if len(k) != 32 {
			return nil, fmt.Errorf("cursor key %d is %d bytes; AES-256 needs 32", i+1, len(k))
		}
		mac := hmac.New(sha256.New, k)
		mac.Write([]byte("since cursor v2"))
		derived := mac.Sum(nil)
		block, err := aes.NewCipher(derived)
		if err != nil {
			return nil, err
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(derived)
		ck := &cursorKey{id: hex.EncodeToString(sum[:])[:cursorKeyIDLength], aead: aead}
		if c.current == nil {
			c.current = ck
		}
		if _, dup := c.byID[ck.id]; !dup {
			c.byID[ck.id] = ck
		}
	}
	return c, nil
}

// Sealed reports whether the codec writes sealed cursors.
func (c *CursorCodec) Sealed() bool { return c != nil && c.current != nil }

// Current reports whether s is sealed under the key the codec seals with
// (or, for a codec without keys, is plain): a cursor that need not be
// written again.
func (c *CursorCodec) Current(s string) bool {
	rest, ok := strings.CutPrefix(s, cursorPrefix)
	if !ok {
		return false
	}
	id, _, sealed := strings.Cut(rest, ".")
	if !c.Sealed() {
		return !sealed
	}
	return sealed && id == c.current.id
}

// Encode writes a cursor: sealed when the codec has a key, plain
// otherwise.
func (c *CursorCodec) Encode(cur Cursor) string {
	if !c.Sealed() {
		return EncodeCursor(cur)
	}
	plain, _ := json.Marshal(cur) // strings and integers: cannot fail
	k := c.current
	nonce := make([]byte, k.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		panic("changes: no randomness for a cursor nonce: " + err.Error())
	}
	prefix := cursorPrefix + k.id + "."
	sealed := k.aead.Seal(nonce, nonce, plain, []byte(prefix))
	return prefix + base64.RawURLEncoding.EncodeToString(sealed)
}

// Decode reads a cursor Encode wrote, or a plain one. A sealed cursor
// under a key the codec does not hold, or one that does not open, is
// ErrMalformedCursor, as is anything DecodeCursor refuses.
func (c *CursorCodec) Decode(s string) (Cursor, error) {
	rest, ok := strings.CutPrefix(s, cursorPrefix)
	if !ok {
		return Cursor{}, ErrMalformedCursor
	}
	id, payload, sealed := strings.Cut(rest, ".")
	if !sealed {
		return DecodeCursor(s)
	}
	if c == nil {
		return Cursor{}, ErrMalformedCursor
	}
	k := c.byID[id]
	if k == nil {
		return Cursor{}, ErrMalformedCursor
	}
	blob, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil || len(blob) < k.aead.NonceSize()+k.aead.Overhead() {
		return Cursor{}, ErrMalformedCursor
	}
	ns := k.aead.NonceSize()
	plain, err := k.aead.Open(nil, blob[:ns], blob[ns:], []byte(cursorPrefix+id+"."))
	if err != nil {
		return Cursor{}, ErrMalformedCursor
	}
	return DecodeCursor(cursorPrefix + base64.RawURLEncoding.EncodeToString(plain))
}
