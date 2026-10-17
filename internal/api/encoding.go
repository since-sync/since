package api

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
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
	// Encoded in full before the status goes out, so a value that cannot
	// be encoded is a logged 500, never a 200 with an empty body.
	body, err := json.Marshal(v)
	if err != nil {
		slog.Error("response could not be encoded", "path", r.URL.Path, "err", err)
		fail(w, http.StatusInternalServerError, "internal", "the response could not be encoded; the server log names the cause")
		return
	}
	body = append(body, '\n')
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	h.Add("Vary", "Accept-Encoding")
	enc := negotiate(r.Header.Get("Accept-Encoding"))
	if enc == "" {
		w.Write(body)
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
	cw.Write(body)
	cw.Close()
}

// Request compression for push. A device that has been offline for days
// uploads more than it downloads, so it may compress the body and say so
// with Content-Encoding: zstd or gzip. The size limit applies to the body
// as decompressed, so a small compressed body cannot expand without bound.

var errTooLarge = errors.New("body too large")

type errUnsupportedEncoding string

func (e errUnsupportedEncoding) Error() string { return "unsupported Content-Encoding " + string(e) }

// readBody reads a request body of at most limit bytes after decoding its
// Content-Encoding.
func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	raw := http.MaxBytesReader(w, r.Body, limit)
	var body io.Reader
	switch enc := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))); enc {
	case "", "identity":
		return io.ReadAll(raw)
	case "gzip", "x-gzip":
		zr, err := gzip.NewReader(raw)
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		body = zr
	case "zstd":
		zr, err := zstd.NewReader(raw, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(uint64(limit)))
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		body = zr
	default:
		return nil, errUnsupportedEncoding(enc)
	}
	b, err := io.ReadAll(io.LimitReader(body, limit+1))
	if errors.Is(err, zstd.ErrDecoderSizeExceeded) || errors.Is(err, zstd.ErrWindowSizeExceeded) {
		return nil, errTooLarge
	}
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, errTooLarge
	}
	return b, nil
}
