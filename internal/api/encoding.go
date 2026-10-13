package api

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Response compression for the calls that carry rows (pull and push). The
// device asks with Accept-Encoding; the server answers with zstd when it
// may, gzip when only that is accepted, and plain JSON otherwise. There is
// nothing to configure: zstd's default level (about level 3) is the best
// trade of size against CPU measured on real pull pages, and higher levels
// cost many times the CPU for a few percent.

var (
	zstdPool = sync.Pool{New: func() any {
		enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
		if err != nil {
			panic(err) // only for invalid options, which are constant here
		}
		return enc
	}}
	gzipPool = sync.Pool{New: func() any {
		return gzip.NewWriter(nil)
	}}
)

// negotiate picks the response encoding from an Accept-Encoding header:
// "zstd", "gzip", or "" for none. A coding with q=0 is refused; "*" is
// taken as gzip, the coding every HTTP client understands.
func negotiate(header string) string {
	zstdOK, gzipOK := false, false
	for _, part := range strings.Split(header, ",") {
		name, params, _ := strings.Cut(strings.TrimSpace(part), ";")
		name = strings.ToLower(strings.TrimSpace(name))
		if qZero(params) {
			continue
		}
		switch name {
		case "zstd":
			zstdOK = true
		case "gzip", "x-gzip", "*":
			gzipOK = true
		}
	}
	switch {
	case zstdOK:
		return "zstd"
	case gzipOK:
		return "gzip"
	}
	return ""
}

// qZero reports whether the parameters carry a quality of zero.
func qZero(params string) bool {
	for _, p := range strings.Split(params, ";") {
		k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
		if ok && strings.EqualFold(strings.TrimSpace(k), "q") {
			q, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			return err == nil && q == 0
		}
	}
	return false
}

// okEncoded writes v as a 200 JSON response, compressed as the request
// allows.
func okEncoded(w http.ResponseWriter, r *http.Request, v any) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	h.Add("Vary", "Accept-Encoding")
	enc := negotiate(r.Header.Get("Accept-Encoding"))
	if enc == "" {
		json.NewEncoder(w).Encode(v)
		return
	}
	h.Set("Content-Encoding", enc)
	var cw io.WriteCloser
	switch enc {
	case "zstd":
		z := zstdPool.Get().(*zstd.Encoder)
		z.Reset(w)
		defer zstdPool.Put(z)
		cw = z
	default:
		g := gzipPool.Get().(*gzip.Writer)
		g.Reset(w)
		defer gzipPool.Put(g)
		cw = g
	}
	json.NewEncoder(cw).Encode(v)
	cw.Close()
}
