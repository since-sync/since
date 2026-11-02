package changes

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
)

func TestCursorRoundTrip(t *testing.T) {
	c := Cursor{Identity: "7301234567890123456", Generation: "0123456789abcdef", Pos: 42, Scope: "site_id:7,tenant_id:42", DocID: "a\x1fb", Fingerprint: ScopeFingerprint([]string{"site_id:7", "tenant_id:42"}, "r"), FirstSync: 40}
	s := EncodeCursor(c)
	if !strings.HasPrefix(s, "v2.") || strings.ContainsAny(s, "+/=") {
		t.Fatalf("encoding %q", s)
	}
	got, err := DecodeCursor(s)
	if err != nil || got != c {
		t.Fatalf("decoded %+v %v", got, err)
	}
	if got.Place() != (Position{Pos: 42, Scope: c.Scope, DocID: c.DocID}) {
		t.Errorf("place %+v", got.Place())
	}
}

func TestCursorMalformed(t *testing.T) {
	ok := Cursor{Identity: "1", Generation: "0123456789abcdef", Pos: 1, Fingerprint: "f"}
	bad := []Cursor{
		{Generation: ok.Generation, Pos: 1, Fingerprint: "f"},
		{Identity: "1", Generation: "0123", Pos: 1, Fingerprint: "f"},
		{Identity: "1", Generation: "0123456789abcdeg", Pos: 1, Fingerprint: "f"},
		{Identity: "1", Generation: ok.Generation, Pos: -1, Fingerprint: "f"},
		{Identity: "1", Generation: ok.Generation, Pos: 1},
	}
	inputs := []string{"", "c:abc.12345678:5", "b:abc:0:0:", "v2.", "v2.!!", "v2.e30", "v1." + strings.TrimPrefix(EncodeCursor(ok), "v2."),
		EncodeCursor(ok) + "x", "v2.eyJpIjoiMSIsIngiOjF9"}
	for _, c := range bad {
		inputs = append(inputs, EncodeCursor(c))
	}
	for _, in := range inputs {
		if _, err := DecodeCursor(in); err != ErrMalformedCursor {
			t.Errorf("%q: %v", in, err)
		}
	}
	if _, err := DecodeCursor(EncodeCursor(ok)); err != nil {
		t.Error(err)
	}
}

func TestScopeFingerprint(t *testing.T) {
	a := ScopeFingerprint([]string{"tenant_id:42", "site_id:7"}, "r")
	if b := ScopeFingerprint([]string{"site_id:7", "tenant_id:42", "site_id:7"}, "r"); a != b {
		t.Error("the fingerprint depends on order or repeats")
	}
	if ScopeFingerprint([]string{"ab", "c"}, "r") == ScopeFingerprint([]string{"a", "bc"}, "r") {
		t.Error("claims run together")
	}
	if ScopeFingerprint([]string{"tenant_id:42"}, "r") == ScopeFingerprint([]string{"tenant_id:42"}, "s") {
		t.Error("the scope rules do not count")
	}
	if ScopeRules([]string{"s:a,b", "*", "s:a,b"}) != ScopeRules([]string{"*", "s:a,b"}) {
		t.Error("a rule two tables share counts twice")
	}
}

// Without keys a cursor is plain base64; with keys it is sealed, opens
// only with a key that sealed it, keeps the key id in the clear, hides
// its content (A0 included), and refuses any change.
func TestCursorCodec(t *testing.T) {
	c := Cursor{Identity: "7301234567890123456", Generation: "0123456789abcdef", Pos: 42, Scope: "site_id:7,tenant_id:42", DocID: "doc-1", Fingerprint: "f", FirstSync: 40}
	var plain *CursorCodec
	if plain.Sealed() || plain.Encode(c) != EncodeCursor(c) {
		t.Error("no codec: cursors are plain")
	}
	if got, err := plain.Decode(EncodeCursor(c)); err != nil || got != c {
		t.Errorf("plain decode = %+v %v", got, err)
	}
	k1, k2 := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	old, err := NewCursorCodec(k1)
	if err != nil {
		t.Fatal(err)
	}
	sealed := old.Encode(c)
	parts := strings.Split(sealed, ".")
	if len(parts) != 3 || parts[0] != "v2" || len(parts[1]) != cursorKeyIDLength {
		t.Fatalf("sealed form %q", sealed)
	}
	if strings.Contains(sealed, "site_id") || strings.Contains(sealed, base64.RawURLEncoding.EncodeToString([]byte("site_id"))[:6]) {
		t.Error("the sealed cursor shows its scope")
	}
	if got, err := old.Decode(sealed); err != nil || got != c {
		t.Errorf("sealed decode = %+v %v", got, err)
	}
	if got, err := old.Decode(EncodeCursor(c)); err != nil || got != c {
		t.Errorf("a sealing codec reads a plain cursor: %+v %v", got, err)
	}
	if old.Encode(c) == sealed {
		t.Error("two sealings share a nonce")
	}
	// Rotated: the new key seals, the old one still opens what it sealed.
	rotated, _ := NewCursorCodec(k2, k1)
	if got, err := rotated.Decode(sealed); err != nil || got != c {
		t.Errorf("rotated codec opening an old cursor = %+v %v", got, err)
	}
	fresh := rotated.Encode(c)
	if strings.Split(fresh, ".")[1] == parts[1] {
		t.Error("the rotated codec seals under the old key")
	}
	if _, err := old.Decode(fresh); err != ErrMalformedCursor {
		t.Errorf("a codec without the new key: %v", err)
	}
	only2, _ := NewCursorCodec(k2)
	if _, err := only2.Decode(sealed); err != ErrMalformedCursor {
		t.Errorf("a dropped key: %v", err)
	}
	if _, err := plain.Decode(sealed); err != ErrMalformedCursor {
		t.Errorf("no codec, sealed cursor: %v", err)
	}
	// Tampering: another key id, a flipped byte, a truncation.
	other, _ := NewCursorCodec(k2)
	moved := "v2." + strings.Split(other.Encode(c), ".")[1] + "." + parts[2]
	flipped := []byte(sealed)
	flipped[len(flipped)-3] ^= 1
	for _, bad := range []string{moved, string(flipped), sealed[:len(sealed)-4], "v2." + parts[1] + ".", "v2." + parts[1] + ".!!"} {
		if _, err := rotated.Decode(bad); err != ErrMalformedCursor {
			t.Errorf("%q: %v", bad, err)
		}
	}
	if _, err := NewCursorCodec([]byte("short")); err == nil {
		t.Error("a short key is accepted")
	}
}

func TestComparePositions(t *testing.T) {
	order := []Position{{}, {Pos: 1, Scope: "*"}, {Pos: 1, Scope: "site_id:7", DocID: ""}, {Pos: 1, Scope: "site_id:7", DocID: "a"},
		{Pos: 1, Scope: "team._id:é"}, Through(1), {Pos: 2}}
	for i := range order {
		for j := range order {
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if got := ComparePositions(order[i], order[j]); got != want {
				t.Errorf("%+v vs %+v = %d, want %d", order[i], order[j], got, want)
			}
		}
	}
}

func TestCursorCodecCurrent(t *testing.T) {
	c := Cursor{Identity: "1", Generation: "0123456789abcdef", Pos: 1, Fingerprint: "f"}
	var plain *CursorCodec
	k1, k2 := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	old, _ := NewCursorCodec(k1)
	rotated, _ := NewCursorCodec(k2, k1)
	for _, x := range []struct {
		codec *CursorCodec
		s     string
		want  bool
	}{
		{plain, EncodeCursor(c), true},
		{plain, old.Encode(c), false},
		{old, EncodeCursor(c), false},
		{old, old.Encode(c), true},
		{rotated, old.Encode(c), false},
		{rotated, rotated.Encode(c), true},
		{old, "x", false},
	} {
		if got := x.codec.Current(x.s); got != x.want {
			t.Errorf("Current(%q) = %v", x.s, got)
		}
	}
}
