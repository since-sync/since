package api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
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

func TestReadBody(t *testing.T) {
	payload := []byte(`{"changes":[]}`)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write(payload)
	zw.Close()
	enc, _ := zstd.NewWriter(nil)
	zs := enc.EncodeAll(payload, nil)

	read := func(body []byte, encoding string, limit int64) ([]byte, error) {
		r := httptest.NewRequest("POST", "/sync/push", bytes.NewReader(body))
		if encoding != "" {
			r.Header.Set("Content-Encoding", encoding)
		}
		return readBody(httptest.NewRecorder(), r, limit)
	}
	for enc, body := range map[string][]byte{"": payload, "identity": payload, "gzip": gz.Bytes(), "zstd": zs} {
		got, err := read(body, enc, 1<<20)
		if err != nil || string(got) != string(payload) {
			t.Errorf("%q: %q %v", enc, got, err)
		}
	}
	var unsupported errUnsupportedEncoding
	if _, err := read(payload, "br", 1<<20); !errors.As(err, &unsupported) {
		t.Errorf("br: %v", err)
	}

	// A small compressed body that expands past the limit is refused.
	big := bytes.Repeat([]byte(" "), 8<<20)
	var bomb bytes.Buffer
	zw = gzip.NewWriter(&bomb)
	zw.Write(big)
	zw.Close()
	if _, err := read(bomb.Bytes(), "gzip", 1<<20); !errors.Is(err, errTooLarge) {
		t.Errorf("gzip bomb: %v", err)
	}
	if _, err := read(enc.EncodeAll(big, nil), "zstd", 1<<20); !errors.Is(err, errTooLarge) {
		t.Errorf("zstd bomb: %v", err)
	}
}
