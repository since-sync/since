package changes

import (
	"strings"
	"testing"
)

func TestCursorRoundTrip(t *testing.T) {
	c := Cursor{Identity: "7301234567890123456", Generation: "0123456789abcdef", Pos: 42, Scope: "site_id:7,tenant_id:42", DocID: "a\x1fb", Fingerprint: ScopeFingerprint([]string{"*", "tenant_id:42"})}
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
	a := ScopeFingerprint([]string{"tenant_id:42", "*", "site_id:7,tenant_id:42"})
	if b := ScopeFingerprint([]string{"*", "site_id:7,tenant_id:42", "tenant_id:42", "*"}); a != b {
		t.Error("the fingerprint depends on order or repeats")
	}
	if ScopeFingerprint([]string{"ab", "c"}) == ScopeFingerprint([]string{"a", "bc"}) {
		t.Error("keys run together")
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
