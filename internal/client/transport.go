package client

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Request timeouts from the contract.
const (
	connectTimeout = 30 * time.Second
	checkTimeout   = 30 * time.Second
	pullTimeout    = 120 * time.Second
	pushTimeout    = 120 * time.Second
)

func defaultHTTPClient() *http.Client {
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: connectTimeout}).DialContext,
		TLSHandshakeTimeout:   connectTimeout,
		DisableCompression:    true, // the core asks for and decodes encodings itself
		MaxIdleConnsPerHost:   2,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{Transport: tr}
}

// HTTPError is an answer other than 2xx. RetryAfter is the Retry-After
// header in whole seconds, or 0 when absent.
type HTTPError struct {
	Status     int
	Code       string // the body's "error"
	Reason     string // the body's "reason" (409)
	Detail     string // the body's "detail"
	RetryAfter time.Duration
}

func (e *HTTPError) Error() string {
	s := fmt.Sprintf("sync server answered %d", e.Status)
	if e.Code != "" {
		s += " " + e.Code
	}
	if e.Reason != "" {
		s += " (" + e.Reason + ")"
	}
	if e.Detail != "" {
		s += ": " + e.Detail
	}
	return s
}

// transportError marks a failure with no usable answer: a timeout, a dropped
// connection or a body that could not be read. The same request may be sent
// again.
type transportError struct{ err error }

func (e *transportError) Error() string { return "sync request failed: " + e.err.Error() }
func (e *transportError) Unwrap() error { return e.err }

// pullPage is one pull answer. Changes keep their values as raw JSON.
type pullPage struct {
	Cursor           string   `json:"cursor"`
	More             bool     `json:"more"`
	Bootstrap        bool     `json:"bootstrap"`
	OpenGroup        bool     `json:"openGroup"`
	TotalPages       int      `json:"totalPages"`
	TotalPagesCapped bool     `json:"totalPagesCapped"`
	Changes          []Change `json:"changes"`

	RetryAfter time.Duration `json:"-"` // from the header; set on a waiting page
}

type checkAnswer struct {
	HasChanges bool   `json:"hasChanges"`
	Cursor     string `json:"cursor"`
}

type pushChange struct {
	Table   string                     `json:"table"`
	Key     map[string]string          `json:"key"`
	Values  map[string]json.RawMessage `json:"values"`
	Version string                     `json:"version,omitempty"`
}

type pushRequest struct {
	Changes []pushChange `json:"changes"`
}

type pushResult struct {
	Table   string                     `json:"table"`
	Key     map[string]string          `json:"key"`
	Status  string                     `json:"status"`
	Version string                     `json:"version"`
	Row     map[string]json.RawMessage `json:"row"`
	Current map[string]json.RawMessage `json:"current"`
	Reason  string                     `json:"reason"`
	Detail  string                     `json:"detail"`
}

type pushAnswer struct {
	Results []pushResult `json:"results"`
}

// transport sends the three requests with the contract's headers.
type transport struct {
	base     string
	device   string // "" when the token carries the device claim
	client   *http.Client
	token    func(ctx context.Context, refresh bool) (string, error)
	zstdEnc  *zstd.Encoder
	zstdDecs *zstd.Decoder
}

func newTransport(o *Options) (*transport, error) {
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		return nil, err
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	t := &transport{
		base:     strings.TrimRight(o.BaseURL, "/"),
		client:   o.HTTPClient,
		token:    o.Host.Token,
		zstdEnc:  enc,
		zstdDecs: dec,
	}
	if !o.TokenHasDevice {
		t.device = o.DeviceID
	}
	return t, nil
}

// encodePush builds the uncompressed body for rows. Values are raw JSON and
// pass through untouched.
func encodePush(rows []Local) ([]byte, error) {
	req := pushRequest{Changes: make([]pushChange, len(rows))}
	for i, r := range rows {
		req.Changes[i] = pushChange{Table: r.Table, Key: r.Key, Values: r.Values, Version: r.Version}
	}
	return json.Marshal(req)
}

// do sends one request. body is uncompressed; it is compressed with zstd when
// larger than CompressAbove. refresh asks Token for a new token.
func (t *transport) do(ctx context.Context, method, path string, q url.Values, body []byte, timeout time.Duration, refresh bool) (*http.Response, []byte, error) {
	tok, err := t.token(ctx, refresh)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, nil, &tokenError{err}
	}
	u := t.base + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var rd io.Reader
	encoding := ""
	if body != nil {
		if len(body) > CompressAbove {
			rd = bytes.NewReader(t.zstdEnc.EncodeAll(body, nil))
			encoding = "zstd"
		} else {
			rd = bytes.NewReader(body)
		}
	}
	req, err := http.NewRequestWithContext(rctx, method, u, rd)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Since-Protocol", ProtocolVersion)
	if t.device != "" {
		req.Header.Set("Since-Device", t.device)
	}
	req.Header.Set("Accept-Encoding", "zstd, gzip")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	resp, err := t.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, nil, &transportError{err}
	}
	defer resp.Body.Close()
	data, err := t.readBody(resp)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, nil, &transportError{err}
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		he := &HTTPError{Status: resp.StatusCode, RetryAfter: retryAfter(resp)}
		var eb struct {
			Error  string `json:"error"`
			Reason string `json:"reason"`
			Detail string `json:"detail"`
		}
		if json.Unmarshal(data, &eb) == nil {
			he.Code, he.Reason, he.Detail = eb.Error, eb.Reason, eb.Detail
		}
		return resp, data, he
	}
	return resp, data, nil
}

func (t *transport) readBody(resp *http.Response) ([]byte, error) {
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	switch strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding"))) {
	case "", "identity":
		return raw, nil
	case "zstd":
		return t.zstdDecs.DecodeAll(raw, nil)
	case "gzip":
		zr, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		return io.ReadAll(zr)
	default:
		return nil, fmt.Errorf("unknown content encoding %q", resp.Header.Get("Content-Encoding"))
	}
}

// retryAfter reads the Retry-After header as whole seconds; 0 when absent or
// not a number.
func retryAfter(resp *http.Response) time.Duration {
	v := strings.TrimSpace(resp.Header.Get("Retry-After"))
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0
	}
	return time.Duration(n) * time.Second
}

func (t *transport) check(ctx context.Context, cursor string, refresh bool) (checkAnswer, error) {
	var a checkAnswer
	_, data, err := t.do(ctx, http.MethodGet, "/sync/check", url.Values{"cursor": {cursor}}, nil, checkTimeout, refresh)
	if err != nil {
		return a, err
	}
	if err := json.Unmarshal(data, &a); err != nil {
		return a, &transportError{fmt.Errorf("check answer: %w", err)}
	}
	return a, nil
}

func (t *transport) pull(ctx context.Context, cursor string, limit int, refresh bool) (pullPage, error) {
	var p pullPage
	q := url.Values{"limit": {strconv.Itoa(limit)}}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	resp, data, err := t.do(ctx, http.MethodGet, "/sync/pull", q, nil, pullTimeout, refresh)
	if err != nil {
		return p, err
	}
	// Decode with UseNumber is not needed: rows stay json.RawMessage and are
	// never read as floating point.
	if err := json.Unmarshal(data, &p); err != nil {
		return p, &transportError{fmt.Errorf("pull answer: %w", err)}
	}
	p.RetryAfter = retryAfter(resp)
	return p, nil
}

// push sends one already encoded body (resent byte for byte on a retry).
func (t *transport) push(ctx context.Context, body []byte, refresh bool) (pushAnswer, error) {
	var a pushAnswer
	_, data, err := t.do(ctx, http.MethodPost, "/sync/push", nil, body, pushTimeout, refresh)
	if err != nil {
		return a, err
	}
	if err := json.Unmarshal(data, &a); err != nil {
		return a, &transportError{fmt.Errorf("push answer: %w", err)}
	}
	return a, nil
}

// tokenError is a failed Token hook. It ends the cycle with an error event.
type tokenError struct{ err error }

func (e *tokenError) Error() string { return "token: " + e.err.Error() }
func (e *tokenError) Unwrap() error { return e.err }
