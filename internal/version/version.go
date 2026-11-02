// Package version computes a row's version: a hash of its synced columns in
// a canonical form, so that the same data hashes identically whatever
// database it came from, whatever column order the driver returned, and
// whichever process computed it.
//
// The version is what pull delivers and what push sends back as base. It is
// never stored for unchanged rows; it is recomputed whenever the row is
// read. Two rows with identical content have identical versions by design,
// which is what lets a retried insert be recognized.
//
// The canonical form is specified in docs/reference/api/version.md. In short:
// columns sorted by name, each value reduced to one of a small set of
// typed scalars, serialized as length-prefixed fields, and hashed with
// SHA-256. The version string is "h:" followed by the first 16 bytes of the
// digest in lowercase hex.
package version

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Prefix marks a version string.
const Prefix = "h:"

// Row is a row's synced columns by name. Values are whatever the driver
// returned; Canonical reduces them.
type Row map[string]any

// Of returns the row's version string.
func Of(row Row) string {
	sum := sha256.Sum256(Canonical(row))
	return Prefix + hex.EncodeToString(sum[:16])
}

// Equal compares two version strings in constant time is unnecessary (they
// are not secrets); it exists so callers do not compare the Prefix by hand.
func Equal(a, b string) bool { return a != "" && a == b }

// Canonical returns the bytes that are hashed. Exposed for the protocol
// tests and for SDKs written in other languages to check against.
//
// Layout: for each column in byte-wise sorted name order,
//
//	u32 len(name) | name | u8 tag | u32 len(value) | value
//
// Tags: 0 null, 1 bool ("0"/"1"), 2 integer (decimal, no leading zeros,
// "-" prefix), 3 decimal (shortest round-trip form; see Number), 4 string
// (UTF-8 bytes), 5 bytes, 6 time (RFC 3339 UTC with nanoseconds trimmed of
// trailing zeros), 7 json (compact, keys sorted).
func Canonical(row Row) []byte {
	names := make([]string, 0, len(row))
	for n := range row {
		names = append(names, n)
	}
	sort.Strings(names)

	var out []byte
	var u32 [4]byte
	put := func(b []byte) {
		binary.BigEndian.PutUint32(u32[:], uint32(len(b)))
		out = append(out, u32[:]...)
		out = append(out, b...)
	}
	for _, n := range names {
		put([]byte(n))
		tag, val := reduce(row[n])
		out = append(out, tag)
		put(val)
	}
	return out
}

// reduce maps a driver value to its tag and canonical bytes.
func reduce(v any) (byte, []byte) {
	switch x := v.(type) {
	case nil:
		return 0, nil
	case bool:
		if x {
			return 1, []byte("1")
		}
		return 1, []byte("0")
	case int:
		return 2, []byte(strconv.FormatInt(int64(x), 10))
	case int8:
		return 2, []byte(strconv.FormatInt(int64(x), 10))
	case int16:
		return 2, []byte(strconv.FormatInt(int64(x), 10))
	case int32:
		return 2, []byte(strconv.FormatInt(int64(x), 10))
	case int64:
		return 2, []byte(strconv.FormatInt(x, 10))
	case uint:
		return 2, []byte(strconv.FormatUint(uint64(x), 10))
	case uint8:
		return 2, []byte(strconv.FormatUint(uint64(x), 10))
	case uint16:
		return 2, []byte(strconv.FormatUint(uint64(x), 10))
	case uint32:
		return 2, []byte(strconv.FormatUint(uint64(x), 10))
	case uint64:
		return 2, []byte(strconv.FormatUint(x, 10))
	case float32:
		return Number(float64(x))
	case float64:
		return Number(x)
	case json.Number:
		return decimalString(string(x))
	case *big.Int:
		return 2, []byte(x.String())
	case *big.Rat:
		return decimalString(x.FloatString(40))
	case string:
		return 4, []byte(x)
	case []byte:
		// Drivers return numeric, uuid and text as []byte in places; a
		// caller that knows the column type converts first. Raw bytes here
		// are binary.
		return 5, x
	case time.Time:
		return 6, []byte(formatTime(x))
	case Date:
		return 6, []byte(formatTime(time.Time(x)))
	case *time.Time:
		if x == nil {
			return 0, nil
		}
		return 6, []byte(formatTime(*x))
	case fmt.Stringer:
		return 4, []byte(x.String())
	case map[string]any, []any:
		return 7, canonicalJSON(x)
	}
	// Anything else goes through JSON so it is at least deterministic.
	b, err := json.Marshal(v)
	if err != nil {
		return 4, []byte(fmt.Sprint(v))
	}
	return 7, canonicalJSON(mustUnmarshal(b))
}

// Number canonicalizes a floating value. Integral values with no exponent
// risk are integers (tag 2) so that 10 and 10.0 hash the same, as they
// compare equal in every source database. Others use the shortest decimal
// that round-trips (tag 3). NaN and infinities are their JSON-less spellings.
func Number(f float64) (byte, []byte) {
	switch {
	case math.IsNaN(f):
		return 3, []byte("NaN")
	case math.IsInf(f, 1):
		return 3, []byte("Infinity")
	case math.IsInf(f, -1):
		return 3, []byte("-Infinity")
	case f == math.Trunc(f) && math.Abs(f) < 1e15:
		return 2, []byte(strconv.FormatInt(int64(f), 10))
	}
	return 3, []byte(strconv.FormatFloat(f, 'g', -1, 64))
}

// decimalString canonicalizes a decimal given as text (NUMERIC columns):
// strip sign and leading zeros, trailing zeros after the point, and the
// point itself when nothing remains after it. "10.00" → integer "10",
// "0.50" → "0.5", "-0" → "0".
func decimalString(s string) (byte, []byte) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	if strings.ContainsAny(s, "eE") {
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return Number(f)
		}
		return 3, []byte(s)
	}
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimLeft(s, "+-")
	intPart, frac, _ := strings.Cut(s, ".")
	intPart = strings.TrimLeft(intPart, "0")
	frac = strings.TrimRight(frac, "0")
	if intPart == "" {
		intPart = "0"
	}
	if frac == "" {
		if intPart == "0" {
			return 2, []byte("0")
		}
		if neg {
			return 2, []byte("-" + intPart)
		}
		return 2, []byte(intPart)
	}
	out := intPart + "." + frac
	if neg {
		out = "-" + out
	}
	return 3, []byte(out)
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func canonicalJSON(v any) []byte {
	var b strings.Builder
	writeJSON(&b, v)
	return []byte(b.String())
}

func writeJSON(b *strings.Builder, v any) {
	switch x := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			kb, _ := json.Marshal(k)
			b.Write(kb)
			b.WriteByte(':')
			writeJSON(b, x[k])
		}
		b.WriteByte('}')
	case []any:
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteByte(',')
			}
			writeJSON(b, e)
		}
		b.WriteByte(']')
	case float64:
		tag, s := Number(x)
		_ = tag
		b.Write(s)
	case json.Number:
		// Numbers inside json columns are decoded exactly, so a large one
		// hashes as the database holds it, not as a float rounded it.
		_, s := decimalString(string(x))
		b.Write(s)
	default:
		eb, _ := json.Marshal(x)
		b.Write(eb)
	}
}

func mustUnmarshal(b []byte) any {
	var v any
	_ = json.Unmarshal(b, &v)
	return v
}

// Diff returns the column names whose canonical values differ between two
// rows, sorted. Columns present in only one row count as different.
func Diff(a, b Row) []string {
	seen := map[string]bool{}
	var out []string
	for n := range a {
		seen[n] = true
		if !sameValue(a[n], b[n]) {
			out = append(out, n)
		}
	}
	for n := range b {
		if !seen[n] {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

func sameValue(a, b any) bool {
	ta, va := reduce(a)
	tb, vb := reduce(b)
	return ta == tb && string(va) == string(vb)
}

// Date is the value of a date column: a calendar day with no time of day
// and no zone. It travels as "2026-10-20", so a device in any time zone
// shows the day the database holds. It hashes exactly as the midnight-UTC
// timestamp it was before, so versions do not depend on the JSON form.
type Date time.Time

// MarshalJSON writes the day as "2006-01-02".
func (d Date) MarshalJSON() ([]byte, error) {
	return []byte(`"` + time.Time(d).UTC().Format("2006-01-02") + `"`), nil
}

// String is the day as "2006-01-02".
func (d Date) String() string { return time.Time(d).UTC().Format("2006-01-02") }
