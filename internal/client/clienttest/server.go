// Package clienttest holds a fake Since server for testing the client core.
//
// The fake server speaks the wire as docs/reference/api and
// docs/design/spec-wire.md describe it, but decides nothing itself: a test
// scripts the answers each endpoint gives, in order, and reads back every
// request the client made. So a test can say "this pull answers a waiting
// page, then a page of three rows" and check exactly what was sent.
package clienttest

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Endpoint paths of the public surface.
const (
	PathCheck = "/sync/check"
	PathPull  = "/sync/pull"
	PathPush  = "/sync/push"
)

// Protocol is the value of the Since-Protocol header every response carries.
const Protocol = "3"

// Response is one scripted answer. Body is encoded as JSON unless it is
// already a []byte or a json.RawMessage, which are sent as they are.
type Response struct {
	Status int
	Header http.Header
	Body   any
	// Answer, when set, builds the answer from the request instead, for
	// example ApplyAll for push. It is not recorded; its result is.
	Answer func(Request) Response `json:"-"`
}

// Request is one request the client made, as the server received it. Body
// is always decompressed, whatever Content-Encoding the client used.
type Request struct {
	Method          string
	Path            string
	Query           url.Values
	Header          http.Header
	Body            []byte
	ContentEncoding string
}

// Exchange is a request and the answer it got, in the order they happened.
type Exchange struct {
	Request  Request
	Response Response
}

// Server is the fake Since server. Create it with NewServer and close it
// with Close.
type Server struct {
	*httptest.Server

	mu        sync.Mutex
	scripts   map[string][]Response
	exchanges []Exchange
	// Fallback answers a request whose endpoint has no scripted answer
	// left. When nil, such a request fails the exchange with a 599 status
	// so a test notices it at once.
	Fallback func(Request) Response
}

// NewServer starts a fake server on a local port.
func NewServer() *Server {
	s := &Server{scripts: map[string][]Response{}}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// Script appends answers for an endpoint (PathCheck, PathPull or PathPush).
// Each request to that endpoint takes the next one.
func (s *Server) Script(path string, answers ...Response) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scripts[path] = append(s.scripts[path], answers...)
}

// Remaining reports how many scripted answers an endpoint has not used.
func (s *Server) Remaining(path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.scripts[path])
}

// Exchanges returns a copy of every exchange so far, in order.
func (s *Server) Exchanges() []Exchange {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Exchange, len(s.exchanges))
	copy(out, s.exchanges)
	return out
}

// Requests returns the requests made to one endpoint, in order.
func (s *Server) Requests(path string) []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Request
	for _, e := range s.exchanges {
		if e.Request.Path == path {
			out = append(out, e.Request)
		}
	}
	return out
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	req := Request{
		Method:          r.Method,
		Path:            r.URL.Path,
		Query:           r.URL.Query(),
		Header:          r.Header.Clone(),
		ContentEncoding: r.Header.Get("Content-Encoding"),
	}
	raw, err := io.ReadAll(r.Body)
	var resp Response
	if err == nil {
		req.Body, err = decode(req.ContentEncoding, raw)
	}
	switch {
	case err != nil && strings.Contains(err.Error(), "unsupported"):
		resp = ErrorResponse(http.StatusUnsupportedMediaType, "unsupported-encoding", err.Error())
	case err != nil:
		resp = ErrorResponse(http.StatusBadRequest, "bad-request", err.Error())
	default:
		resp = s.next(req)
	}

	s.mu.Lock()
	s.exchanges = append(s.exchanges, Exchange{Request: req, Response: resp})
	s.mu.Unlock()

	write(w, r, resp)
}

func (s *Server) next(req Request) Response {
	wantMethod := http.MethodGet
	if req.Path == PathPush {
		wantMethod = http.MethodPost
	}
	switch req.Path {
	case PathCheck, PathPull, PathPush:
		if req.Method != wantMethod {
			return ErrorResponse(http.StatusMethodNotAllowed, "method-not-allowed", req.Method)
		}
	default:
		return ErrorResponse(http.StatusNotFound, "not-found", req.Path)
	}
	if req.Path == PathPull {
		if l := req.Query.Get("limit"); l != "" {
			if n, err := strconv.Atoi(l); err != nil || n <= 0 {
				return ErrorResponse(http.StatusBadRequest, "bad-request", "limit must be a positive integer")
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	q := s.scripts[req.Path]
	if len(q) == 0 {
		if s.Fallback != nil {
			return s.Fallback(req)
		}
		return ErrorResponse(599, "unscripted", "no scripted answer left for "+req.Path)
	}
	s.scripts[req.Path] = q[1:]
	if q[0].Answer != nil {
		return q[0].Answer(req)
	}
	return q[0]
}

// decode undoes a request Content-Encoding. Push accepts zstd, gzip or none.
func decode(coding string, raw []byte) ([]byte, error) {
	switch strings.ToLower(strings.TrimSpace(coding)) {
	case "", "identity":
		return raw, nil
	case "gzip":
		zr, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		return io.ReadAll(zr)
	case "zstd":
		zr, err := zstd.NewReader(bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		return io.ReadAll(zr)
	default:
		return nil, fmt.Errorf("unsupported content encoding %q", coding)
	}
}

// Decompress undoes a Content-Encoding, for tests and the recorder.
func Decompress(coding string, raw []byte) ([]byte, error) { return decode(coding, raw) }

func write(w http.ResponseWriter, r *http.Request, resp Response) {
	body, err := bodyBytes(resp.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	h := w.Header()
	for k, vs := range resp.Header {
		for _, v := range vs {
			h.Add(k, v)
		}
	}
	h.Set("Since-Protocol", Protocol)
	if body != nil {
		h.Set("Content-Type", "application/json")
	}
	// Pull and push answers are compressed as the request allows; check
	// never is.
	if r.URL.Path != PathCheck && len(body) > 0 {
		h.Set("Vary", "Accept-Encoding")
		switch pickCoding(r.Header.Get("Accept-Encoding")) {
		case "zstd":
			enc, _ := zstd.NewWriter(nil)
			body = enc.EncodeAll(body, nil)
			enc.Close()
			h.Set("Content-Encoding", "zstd")
		case "gzip":
			var buf bytes.Buffer
			zw := gzip.NewWriter(&buf)
			_, _ = zw.Write(body)
			_ = zw.Close()
			body = buf.Bytes()
			h.Set("Content-Encoding", "gzip")
		}
	}
	status := resp.Status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// pickCoding chooses zstd over gzip, and refuses a coding sent with q=0.
func pickCoding(accept string) string {
	ok := map[string]bool{}
	for _, part := range strings.Split(accept, ",") {
		fields := strings.Split(strings.TrimSpace(part), ";")
		name := strings.ToLower(strings.TrimSpace(fields[0]))
		refused := false
		for _, p := range fields[1:] {
			p = strings.ReplaceAll(strings.TrimSpace(p), " ", "")
			if p == "q=0" || p == "q=0.0" || p == "q=0.00" || p == "q=0.000" {
				refused = true
			}
		}
		if name != "" && !refused {
			ok[name] = true
		}
	}
	switch {
	case ok["zstd"]:
		return "zstd"
	case ok["gzip"], ok["*"]:
		return "gzip"
	}
	return ""
}

func bodyBytes(b any) ([]byte, error) {
	switch v := b.(type) {
	case nil:
		return nil, nil
	case []byte:
		return v, nil
	case json.RawMessage:
		return v, nil
	case string:
		return []byte(v), nil
	default:
		return json.Marshal(v)
	}
}
