package sqlserver

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/changes"
)

// The pieces of the store that need no server.

func TestFeedPosition(t *testing.T) {
	s := FeedPosition(1234, 1200)
	if s != "1234:1200" {
		t.Errorf("FeedPosition = %q", s)
	}
	if v, f, err := ParseFeedPosition(s); err != nil || v != 1234 || f != 1200 {
		t.Errorf("ParseFeedPosition(%q) = %d %d %v", s, v, f, err)
	}
	for _, bad := range []string{"", "1234", "0/0", "x:1", "1:x", "5:6", "-1:-2", "16/B6D2A40"} {
		if _, _, err := ParseFeedPosition(bad); err == nil {
			t.Errorf("ParseFeedPosition(%q) was accepted", bad)
		}
	}
}

func TestLiteralsAreUTF8Bytes(t *testing.T) {
	if got := lit(changes.Bookkeeping); got != "0x7E73696E6365" {
		t.Errorf("lit(~since) = %s", got)
	}
	if got := lit(""); got != "0x" {
		t.Errorf("lit of the empty string = %s", got)
	}
	if b := vb(""); b == nil || len(b) != 0 {
		t.Error("vb of the empty string must be an empty, non-nil slice (nil is sent as NULL)")
	}
	if got := hexList([]string{"a", "é", ""}); got != `["61","c3a9",""]` {
		t.Errorf("hexList = %s", got)
	}
}

// The generation rows are a byte range on doc_id: every generation doc id
// lies inside it, no other bookkeeping row does.
func TestGenerationRange(t *testing.T) {
	lo := changes.GenerationPrefix
	hi := strings.TrimSuffix(changes.GenerationPrefix, ":") + ";"
	for _, n := range []int64{0, 1, 99, 1 << 62} {
		d := changes.GenerationDoc(n)
		if !(d >= lo && d < hi) {
			t.Errorf("%s is outside [%s, %s)", d, lo, hi)
		}
		if len(d) != len(changes.GenerationPrefix)+changes.GenerationDigits {
			t.Errorf("%s has length %d", d, len(d))
		}
	}
	for _, d := range []string{changes.DocLease, changes.DocPosition, changes.DocAppliedThrough, changes.DocPurgeHorizon,
		changes.DocFeedPosition, changes.DocConfigHash, changes.DocSetupEnd, changes.DocRebuild, changes.DocIdentity} {
		if d >= lo && d < hi {
			t.Errorf("%s is inside the generation range", d)
		}
	}
	if !strings.Contains(generationRows, lit(lo)) || !strings.Contains(generationRows, lit(hi)) {
		t.Errorf("generationRows = %s", generationRows)
	}
}

// Every use of a connection sets the session again (design 12.1).
func TestSessionSettings(t *testing.T) {
	s := sessionSettings(1000, true)
	for _, want := range []string{"SET LOCK_TIMEOUT 1000;", "SET XACT_ABORT ON;", "SET QUOTED_IDENTIFIER ON;", "SET ANSI_NULLS ON;",
		"SET ANSI_PADDING ON;", "SET ANSI_WARNINGS ON;", "SET CONCAT_NULL_YIELDS_NULL ON;", "SET ARITHABORT ON;",
		"SET NUMERIC_ROUNDABORT OFF;", "SET NOCOUNT OFF;", "SET DEADLOCK_PRIORITY NORMAL;"} {
		if !strings.Contains(s, want) {
			t.Errorf("session settings lack %s: %s", want, s)
		}
	}
	if !strings.Contains(sessionSettings(-1, false), "SET XACT_ABORT OFF;") {
		t.Error("a read transaction must run with XACT_ABORT OFF")
	}
	if strings.Contains(s, "@") {
		t.Error("the session batch must take no parameter: a SET in sp_executesql is undone when it ends")
	}
}

// The fence names owner, generation and expiry, times carry a Z, and the
// owner compares exactly.
func TestFenceStatement(t *testing.T) {
	for _, want := range []string{"@owner", "@gen", "@ttl", "SYSUTCDATETIME()", "+ 'Z'", "COLLATE Latin1_General_BIN2", bkOf(changes.DocLease)} {
		if !strings.Contains(extendLease, want) {
			t.Errorf("the fence lacks %s: %s", want, extendLease)
		}
	}
	if !strings.Contains(nowZ, "+ 'Z'") || !strings.Contains(expiresIn("@x"), "+ 'Z'") {
		t.Error("bookkeeping times must be written with an explicit Z")
	}
}

func TestManagedRows(t *testing.T) {
	for _, d := range []string{changes.DocLease, changes.DocPosition, changes.DocAppliedThrough, changes.DocIdentity, changes.GenerationDoc(3), "generation:x"} {
		if !managed(d) {
			t.Errorf("%s is not managed", d)
		}
	}
	for _, d := range []string{changes.DocPurgeHorizon, changes.DocConfigHash, changes.DocRebuild, changes.DocFeedPosition} {
		if managed(d) {
			t.Errorf("%s is managed", d)
		}
	}
}

func TestAfterCondition(t *testing.T) {
	after := changes.Position{Pos: 5, Scope: "site:2", DocID: "x"}
	if got := afterCondition("site:3", after); got != "position >= @apos" {
		t.Errorf("a later scope: %s", got)
	}
	if got := afterCondition("site:1", after); got != "position > @apos" {
		t.Errorf("an earlier scope: %s", got)
	}
	if got := afterCondition("site:2", after); !strings.Contains(got, "doc_id > @adoc") {
		t.Errorf("the same scope: %s", got)
	}
	// Byte order, as changes.ComparePositions: U+E000 sorts below U+10000.
	if got := afterCondition("\U00010000", changes.Position{Scope: ""}); got != "position >= @apos" {
		t.Errorf("byte order: %s", got)
	}
}

func TestCheckEntry(t *testing.T) {
	long := strings.Repeat("é", 501)
	for _, e := range []changes.Entry{
		{SourceTable: changes.Bookkeeping, DocID: "a"},
		{SourceTable: "", DocID: "a"},
		{SourceTable: "t", DocID: long},
		{SourceTable: "t", DocID: "a", Scope: strings.Repeat("s", 501)},
		{SourceTable: strings.Repeat("t", 129), DocID: "a"},
		{SourceTable: "t", DocID: "a", Parent: &long},
	} {
		if checkEntry(e) == nil {
			t.Errorf("entry %.40v was accepted", e)
		}
	}
	if err := checkEntry(changes.Entry{SourceTable: "t", DocID: strings.Repeat("é", 500), Scope: "*"}); err != nil {
		t.Error(err)
	}
}

func TestDistinctRun(t *testing.T) {
	e := func(doc, scope string) changes.Entry {
		return changes.Entry{SourceTable: "t", DocID: doc, Scope: scope}
	}
	if n := distinctRun([]changes.Entry{e("a", "1"), e("a", "2"), e("b", "1"), e("a", "1")}); n != 3 {
		t.Errorf("distinctRun = %d", n)
	}
}

// classify keeps a store error's number readable for the guards that
// branch on it.
func TestErrorNumber(t *testing.T) {
	if errorNumber(nil) != 0 || errorNumber(errNotSetUp) != 0 {
		t.Error("errorNumber of a non-server error")
	}
	if hex.EncodeToString([]byte(changes.Bookkeeping)) != strings.ToLower(strings.TrimPrefix(bookkeepingLit, "0x")) {
		t.Error("bookkeepingLit")
	}
}
