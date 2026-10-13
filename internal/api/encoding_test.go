package api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestNegotiate(t *testing.T) {
	for header, want := range map[string]string{
		"":                      "",
		"identity":              "",
		"gzip":                  "gzip",
		"gzip, deflate, br":     "gzip",
		"zstd":                  "zstd",
		"gzip, zstd":            "zstd",
		"ZSTD;q=0.5, gzip;q=1":  "zstd",
		"zstd;q=0, gzip":        "gzip",
		"zstd;q=0, gzip; q=0":   "",
		"*":                     "gzip",
		"br, deflate":           "",
		" gzip ; q=0.8 , zstd ": "zstd",
	} {
		if got := negotiate(header); got != want {
			t.Errorf("negotiate(%q) = %q, want %q", header, got, want)
		}
	}
}

func TestOkEncodedRoundTrips(t *testing.T) {
	// A page of ordinary rows: repetitive, so it must shrink a lot.
	type row struct {
		ID, Title, Status string
		Done              bool
	}
	var page []row
	for i := 0; i < 2000; i++ {
		page = append(page, row{ID: strings.Repeat("a", 36), Title: "Inspect conveyor belt", Status: "open"})
	}
	plain, _ := json.Marshal(page)

	for _, accept := range []string{"zstd", "gzip", ""} {
		req := httptest.NewRequest("GET", "/sync/pull", nil)
		if accept != "" {
			req.Header.Set("Accept-Encoding", accept)
		}
		rec := httptest.NewRecorder()
		okEncoded(rec, req, page)
		res := rec.Result()
		if got := res.Header.Get("Content-Encoding"); got != accept {
			t.Fatalf("%q: Content-Encoding %q", accept, got)
		}
		if res.Header.Get("Vary") != "Accept-Encoding" {
			t.Errorf("%q: Vary missing", accept)
		}
		var body io.Reader = res.Body
		switch accept {
		case "zstd":
			d, err := zstd.NewReader(body)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			body = d
		case "gzip":
			g, err := gzip.NewReader(body)
			if err != nil {
				t.Fatal(err)
			}
			body = g
		}
		got, err := io.ReadAll(body)
		if err != nil {
			t.Fatalf("%q: %v", accept, err)
		}
		if !bytes.Equal(bytes.TrimSpace(got), plain) {
			t.Errorf("%q: body differs after decoding", accept)
		}
		if accept != "" && rec.Body.Len()*5 > len(plain) {
			t.Errorf("%q: %d bytes compressed from %d", accept, rec.Body.Len(), len(plain))
		}
	}

	// Pooled encoders are reused safely across responses.
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest("GET", "/sync/pull", nil)
		req.Header.Set("Accept-Encoding", "zstd")
		rec := httptest.NewRecorder()
		okEncoded(rec, req, map[string]int{"n": i})
		d, _ := zstd.NewReader(rec.Body)
		var out map[string]int
		if err := json.NewDecoder(d).Decode(&out); err != nil || out["n"] != i {
			t.Errorf("reuse %d: %v %v", i, out, err)
		}
		d.Close()
	}
}
