// Package api serves the public HTTP surface: check, pull, and push.
// Anything the SDK can do must be possible through these three calls.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/since-sync/since/internal/auth"
	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/observe"
)

// Protocol is the wire protocol version, sent as Since-Protocol on every
// response. Clients send theirs in the same header; one that sends none
// speaks protocol 2. Protocol 3 added openGroup to pull pages.
const Protocol = 3

// Server is the HTTP handler.
type Server struct {
	cfg      *config.Config
	verifier *auth.Verifier
	puller   *engine.Puller
	pusher   *engine.Pusher
	// Version is the server build, sent as Since-Version on every response.
	Version string
	// Observe receives push outcomes and request counts. Optional.
	Observe *observe.Observer
	log     *slog.Logger
	// MaxBodyBytes caps a push body. Default 4 MiB.
	MaxBodyBytes int64
	// cursors seals the cursors devices hold when auth.scopeCipher is
	// set, so a cursor shows nothing of the scope or the rows it points
	// at; without it cursors are plain. Either way devices treat them as
	// opaque.
	cursors *changes.CursorCodec
}

// New builds the handler. pusher may be nil in pull mode.
func New(cfg *config.Config, v *auth.Verifier, puller *engine.Puller, pusher *engine.Pusher, log *slog.Logger) *Server {
	if log == nil {
		log = slog.Default()
	}
	s := &Server{cfg: cfg, verifier: v, puller: puller, pusher: pusher, log: log, MaxBodyBytes: 4 << 20, Version: "dev"}
	if sc := cfg.Auth.ScopeCipher; sc != nil {
		// Validation has checked the key; a key that still fails leaves
		// the cursors plain, which costs privacy and nothing else.
		key, err := sc.KeyBytes()
		var previous [][]byte
		if err == nil {
			previous, err = sc.PreviousKeyBytes()
		}
		if err == nil {
			err = s.CursorKeys(append([][]byte{key}, previous...)...)
		}
		if err != nil {
			log.Error("cursors stay plain: the scopeCipher key cannot seal them", "err", err)
		}
	}
	return s
}

// CursorKeys sets the keys cursors are sealed with: the first seals, every
// one opens, so a key that was replaced still opens the cursors it sealed
// while it is listed. No keys makes cursors plain. New sets the scopeCipher
// key.
func (s *Server) CursorKeys(keys ...[]byte) error {
	c, err := changes.NewCursorCodec(keys...)
	if err != nil {
		return err
	}
	s.cursors = c
	return nil
}

// openCursor turns the cursor a device sent into the plain form the
// puller reads. A sealed cursor that does not open is malformed.
func (s *Server) openCursor(cursor string) (string, error) {
	if cursor == "" || !s.cursors.Sealed() {
		return cursor, nil
	}
	c, err := s.cursors.Decode(cursor)
	if err != nil {
		return "", engine.CursorRefusal(changes.ReasonMalformed)
	}
	return changes.EncodeCursor(c), nil
}

// sealCursor turns the puller's plain cursor into the one the device
// receives. sent and plainSent are the cursor the device sent, as it sent
// it and opened: a page that leaves the cursor where it was answers the
// same string, unless that string is plain or sealed under a replaced key,
// which is sealed again under the current one.
func (s *Server) sealCursor(plain, sent, plainSent string) string {
	if plain == plainSent && (sent == "" || s.cursors.Current(sent)) {
		return sent
	}
	if !s.cursors.Sealed() {
		return plain
	}
	c, err := changes.DecodeCursor(plain)
	if err != nil {
		return plain
	}
	return s.cursors.Encode(c)
}

// Handler returns the routed handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /sync/check", s.auth(s.check))
	mux.HandleFunc("GET /sync/pull", s.auth(s.pull))
	mux.HandleFunc("POST /sync/push", s.auth(s.push))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	if m := s.Observe.Metrics(); m != nil {
		mux.Handle("GET /metrics", m)
	}
	// The protocol has no version in its paths; it only grows. Every
	// response names the server build and the protocol version so a
	// client, or a fix aimed at old clients, can tell who it is talking
	// to; pulls are counted by the client's protocol so old clients show.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Since-Version", s.Version)
		w.Header().Set("Since-Protocol", strconv.Itoa(Protocol))
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		info := &reqInfo{}
		mux.ServeHTTP(rec, r.WithContext(context.WithValue(r.Context(), ctxInfo{}, info)))
		switch r.URL.Path {
		case "/sync/check", "/sync/pull", "/sync/push":
			s.Observe.HTTP(r.URL.Path, rec.code)
		}
		// One line per sync request that got past the token: who, when,
		// how much. A request the token check refused has no identity
		// to report; its own line says why.
		if !info.known {
			return
		}
		info.Status, info.Bytes, info.Duration = rec.code, rec.bytes, time.Since(start)
		switch r.URL.Path {
		case "/sync/check":
			s.Observe.Check(info.Request)
		case "/sync/pull":
			s.Observe.Pull(info.Request)
		case "/sync/push":
			s.Observe.PushRequest(info.Request)
		}
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code  int
	bytes int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	n, err := r.ResponseWriter.Write(b)
	r.bytes += n
	return n, err
}

// reqInfo is what the handlers learn about a request, read by the wrapper
// in Handler once the response is written. known is set when the token
// passed, so the request has an identity.
type reqInfo struct {
	observe.Request
	known bool
	// token is the raw token of a request that passed, kept only so a
	// later refusal can fingerprint it. It is never logged.
	token string
}

type ctxInfo struct{}

func infoOf(ctx context.Context) *reqInfo {
	if i, ok := ctx.Value(ctxInfo{}).(*reqInfo); ok {
		return i
	}
	return &reqInfo{} // a handler called without the wrapper
}

// whoIs names the device behind a request. The device is the signed claim
// when the token carries one, else what the app reported in Since-Device.
// Either way it only labels; it never decides access. claims is nil when
// the token was refused, which leaves the header alone to go on.
func whoIs(c *auth.Claims, r *http.Request) observe.Who {
	var w observe.Who
	if c != nil {
		w.Subject = c.Subject
		w.Device, w.DeviceSource = observe.CleanDevice(c.Device), "token"
	}
	if w.Device == "" {
		w.Device, w.DeviceSource = observe.CleanDevice(r.Header.Get("Since-Device")), "header"
	}
	if w.Device == "" {
		w.DeviceSource = ""
	}
	return w
}

// positionOf is the change feed position a cursor points at, as text:
// "start" for none (a first sync), and "" for a cursor that cannot be read.
func positionOf(plain string) string {
	if plain == "" {
		return "start"
	}
	c, err := changes.DecodeCursor(plain)
	if err != nil {
		return ""
	}
	return strconv.FormatInt(c.Pos, 10)
}

type ctxClaims struct{}

func (s *Server) auth(next func(http.ResponseWriter, *http.Request, *auth.Claims)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// The scheme is case-insensitive (RFC 7235).
		scheme, token, _ := strings.Cut(strings.TrimSpace(r.Header.Get("Authorization")), " ")
		if !strings.EqualFold(scheme, "Bearer") || strings.TrimSpace(token) == "" {
			s.refused(r, "missing", "", nil)
			fail(w, http.StatusUnauthorized, "unauthorized", "a bearer token is required")
			return
		}
		token = strings.TrimSpace(token)
		claims, err := s.verifier.Verify(token)
		if err != nil {
			reason, ok := tokenReason(err)
			s.refused(r, refusalKind(err), token, nil)
			if !ok {
				// Not the token's fault: the key set could not be fetched,
				// for example. Every device is locked out, so say so loudly.
				// The token was not verified, so only the device the app
				// reported is known.
				s.log.Error("token could not be verified", append([]any{"err", err}, whoIs(nil, r).Attrs()...)...)
			}
			fail(w, http.StatusUnauthorized, "unauthorized", reason)
			return
		}
		// A scope this server's tables cannot match is the issuer's
		// mistake: say which claim, rather than sync nothing or fail a
		// query and report the database down.
		set, err := s.puller.CheckScope(claims.Scope)
		if err != nil {
			s.refused(r, "scope-invalid", token, claims)
			fail(w, http.StatusUnauthorized, "unauthorized", err.Error())
			return
		}
		claims.Scope = set
		info := infoOf(r.Context())
		info.known = true
		info.Who = whoIs(claims, r)
		info.Scopes = len(set)
		info.Protocol = clientProtocol(r)
		info.token = token
		next(w, r, claims)
	}
}

type checkResponse struct {
	HasChanges bool   `json:"hasChanges"`
	Cursor     string `json:"cursor"`
}

func (s *Server) check(w http.ResponseWriter, r *http.Request, c *auth.Claims) {
	sent := r.URL.Query().Get("cursor")
	cursor, err := s.openCursor(sent)
	if err != nil {
		s.engineError(w, r, err)
		return
	}
	info := infoOf(r.Context())
	info.FromPosition = positionOf(cursor)
	has, head, err := s.puller.Check(r.Context(), c.Scope, cursor)
	if err != nil {
		s.engineError(w, r, err)
		return
	}
	info.ToPosition = positionOf(head)
	ok(w, checkResponse{HasChanges: has, Cursor: s.sealCursor(head, sent, cursor)})
}

func (s *Server) pull(w http.ResponseWriter, r *http.Request, c *auth.Claims) {
	q := r.URL.Query()
	limit := 0
	if l := q.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 {
			fail(w, http.StatusBadRequest, "bad-request", "limit must be a positive integer")
			return
		}
		limit = n
	}
	sent := q.Get("cursor")
	cursor, err := s.openCursor(sent)
	if err != nil {
		s.engineError(w, r, err)
		return
	}
	s.Observe.PullProtocol(clientProtocol(r))
	info := infoOf(r.Context())
	info.FromPosition = positionOf(cursor)
	res, err := s.puller.Pull(r.Context(), c.Scope, cursor, limit)
	if err != nil {
		s.engineError(w, r, err)
		return
	}
	info.ToPosition = positionOf(res.Cursor)
	info.Rows = len(res.Changes)
	tables := map[string]bool{}
	for _, ch := range res.Changes {
		tables[ch.Table] = true
	}
	info.Tables = len(tables)
	if res.TotalPages != nil {
		// The engine estimates the pages of a first sync on its first
		// page only; later pages and incremental pulls have no count.
		left := *res.TotalPages - 1
		info.PagesLeft = &left
	}
	res.Cursor = s.sealCursor(res.Cursor, sent, cursor)
	if res.RetryAfter > 0 {
		// A waiting page: the device pulls again with the same cursor
		// after this long.
		w.Header().Set("Retry-After", strconv.Itoa(int((res.RetryAfter+time.Second-1)/time.Second)))
	}
	okEncoded(w, r, res)
}

// clientProtocol is the protocol a request's client speaks, as a metric
// label: its Since-Protocol header, "2" when absent or not a number, and
// never above this server's.
func clientProtocol(r *http.Request) string {
	n, err := strconv.Atoi(strings.TrimSpace(r.Header.Get("Since-Protocol")))
	switch {
	case err != nil || n < 2:
		n = 2
	case n > Protocol:
		n = Protocol
	}
	return strconv.Itoa(n)
}

type pushRequest struct {
	// Cursor is accepted and ignored (spec-wire.md): each row is decided
	// from the database row, its entry in since_changes and the version
	// the device sent, never from where the device's pulls got to.
	Cursor  string              `json:"cursor"`
	Changes []engine.PushChange `json:"changes"`
}

// pushResponse is the answer to a push: the result of every change, in the
// order sent. There is no cursor: a push does not move the device's pull
// position.
type pushResponse struct {
	Results []engine.Result `json:"results"`
}

func (s *Server) push(w http.ResponseWriter, r *http.Request, c *auth.Claims) {
	if s.pusher == nil || !s.cfg.PushEnabled() {
		s.refused(r, "tier-refused", infoOf(r.Context()).token, c)
		fail(w, http.StatusForbidden, "pull-only", "this server runs in pull mode")
		return
	}
	body, err := readBody(w, r, s.MaxBodyBytes)
	if err != nil {
		var tooBig *http.MaxBytesError
		var unsupported errUnsupportedEncoding
		switch {
		case errors.As(err, &tooBig), errors.Is(err, errTooLarge):
			fail(w, http.StatusRequestEntityTooLarge, "too-large", fmt.Sprintf("body over %d bytes", s.MaxBodyBytes))
		case errors.As(err, &unsupported):
			fail(w, http.StatusUnsupportedMediaType, "unsupported-encoding", fmt.Sprintf("Content-Encoding %q is not supported; send zstd, gzip or none", string(unsupported)))
		default:
			fail(w, http.StatusBadRequest, "bad-request", "could not read body: "+err.Error())
		}
		return
	}
	var req pushRequest
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.UseNumber()
	// An unknown field is refused, not ignored: a guessed "op": "delete"
	// silently becoming an update, or "base" sent for "version" silently
	// becoming a create, is worse than an error that names it.
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		if name, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
			hint := `a push is {"changes"}; a change is {"table", "key", "values", "version"}`
			switch name {
			case `"base"`, `"prev"`:
				hint = `push sends each row whole as {"table", "key", "values"}, with "version": the version the device last received for the row (omit it for a row created on the device and not yet acknowledged); the table's strategy decides, so no earlier values are sent`
			}
			fail(w, http.StatusBadRequest, "bad-request", "unknown field "+name+": "+hint)
			return
		}
		fail(w, http.StatusBadRequest, "bad-request", "body is not valid JSON: "+err.Error())
		return
	}
	if req.Changes == nil {
		fail(w, http.StatusBadRequest, "bad-request", "changes is required")
		return
	}
	if max := s.pusher.MaxChanges; max > 0 && len(req.Changes) > max {
		// Refused whole, before anything is decided: a device splits its
		// outbox and sends the rest in the next request, and no change is
		// ever answered rejected for being late in a long list.
		fail(w, http.StatusRequestEntityTooLarge, "too-many", fmt.Sprintf("%d changes; a push carries at most %d, send the rest in another request", len(req.Changes), max))
		return
	}
	// The database sees the device too, for audit triggers.
	device, source := infoOf(r.Context()).Device, infoOf(r.Context()).DeviceSource
	infoOf(r.Context()).Rows = len(req.Changes)
	ctx := connector.WithActor(r.Context(), connector.Actor{Subject: c.Subject, Device: device, DeviceSource: source})
	results, err := s.pusher.Push(ctx, c.Scope, req.Changes)
	if err != nil {
		// Nothing in the response is final: the device keeps its changes
		// and sends the same push again.
		s.engineError(w, r, err)
		return
	}
	info := infoOf(r.Context())
	for _, res := range results {
		switch res.Status {
		case engine.Applied:
			info.Applied++
		case engine.Rejected:
			info.Rejected++
		case engine.Conflict:
			info.Conflict++
		}
	}
	if s.Observe != nil {
		for _, res := range results {
			o := observe.PushOutcome{Table: res.Table, Status: string(res.Status), Reason: string(res.Reason),
				Detail: res.Detail, Subject: c.Subject, Device: device, DeviceSource: source}
			if res.LogDetail != "" {
				o.Detail = res.LogDetail
			}
			for _, v := range res.Key {
				o.Key = fmt.Sprint(v)
			}
			s.Observe.Push(o)
		}
	}
	okEncoded(w, r, pushResponse{Results: results})
}

func (s *Server) engineError(w http.ResponseWriter, r *http.Request, err error) {
	// The same identity fields as the request's own line, so one grep by
	// device finds both.
	who := infoOf(r.Context()).Attrs()
	var ce *engine.CursorError
	var cont *engine.ContentionError
	switch {
	case errors.As(err, &ce):
		cursorTooOld(w, ce)
	case errors.As(err, &cont):
		// The database is up but busy with other work: counted on its own,
		// never the source-unavailable event, and the device tries again.
		s.Observe.PushContended(cont.Detail)
		s.log.Warn("push turned away", append([]any{"detail", cont.Detail, "err", cont.Error()}, who...)...)
		retryAfter := "1"
		if cont.Detail == engine.DetailLocked {
			retryAfter = "5"
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", retryAfter)
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(errorBody{Error: "unavailable", Detail: cont.Detail})
	case clientCancelled(r, err):
		// The device went away (it went offline, or gave up) and its request
		// was cancelled under the database call. That is not a fault of the
		// server or of the database: no alert, not an error, counted on its
		// own. Nothing reads the answer; 499 is the status the access
		// counters keep apart from the 5xx errors.
		s.Observe.RequestCancelled(r.URL.Path)
		s.log.Info("request cancelled by the client", append([]any{"path", r.URL.Path}, who...)...)
		w.WriteHeader(statusClientClosed)
	case errors.Is(err, connector.ErrBusy):
		// Every read connection stayed in use past the wait for one: the
		// database is up, so no source-unavailable alert; the device asks
		// again, as it does after a busy push.
		s.log.Warn("request turned away", append([]any{"detail", engine.DetailBusy, "err", err.Error()}, who...)...)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(errorBody{Error: "unavailable", Detail: engine.DetailBusy})
	default:
		if s.Observe != nil {
			s.Observe.Critical(observe.SourceUnavailable, "requests fail: the source database refused or did not answer", append([]any{"err", err.Error()}, who...)...)
		} else {
			s.log.Error("request failed", append([]any{"err", err}, who...)...)
		}
		fail(w, http.StatusServiceUnavailable, "unavailable", "the source database is unavailable; retry")
	}
}

// statusClientClosed is the status written for a request its client
// cancelled (the nginx convention); the client is gone and never reads it.
const statusClientClosed = 499

// clientCancelled reports whether err is only the request's own
// cancellation: the client disconnected (its context ended with Canceled)
// and the database call that was running stopped because of it. A request
// that ran out of time on the server's side (DeadlineExceeded) and any other
// failure with the request still alive is not this.
func clientCancelled(r *http.Request, err error) bool {
	if !errors.Is(r.Context().Err(), context.Canceled) {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return true
	}
	// A driver may report the cancelled statement in its own words.
	msg := err.Error()
	return strings.Contains(msg, "context canceled") || strings.Contains(msg, "canceling statement due to user request")
}

// cursorTooOld is the 409 answer to a cursor Since cannot vouch for. The
// device reacts the same way to every reason; the reason is for logs and
// support.
func cursorTooOld(w http.ResponseWriter, ce *engine.CursorError) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusConflict)
	json.NewEncoder(w).Encode(struct {
		Error  string `json:"error"`
		Reason string `json:"reason"`
		Detail string `json:"detail"`
	}{"cursor-too-old", ce.Reason, ce.Detail})
}

type errorBody struct {
	Error  string `json:"error"`
	Detail string `json:"detail,omitempty"`
}

func fail(w http.ResponseWriter, status int, code, detail string) {
	w.Header().Set("Content-Type", "application/json")
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "5")
	}
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(errorBody{Error: code, Detail: detail})
}

func ok(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(v)
}

// tokenReasons are the verifier's verdicts on a token. The response says
// which one applied, never the detail wrapped inside it: the signature is
// checked first, so a caller without the key learns only that it is wrong.
var tokenReasons = []error{
	auth.ErrMalformed, auth.ErrAlgorithm, auth.ErrUnknownKey, auth.ErrSignature,
	auth.ErrIssuer, auth.ErrAudience, auth.ErrExpired, auth.ErrNotYetValid,
	auth.ErrScopeMissing, auth.ErrScopeInvalid, auth.ErrScopeCipher,
}

// tokenReason returns the reason to give a caller for a rejected token,
// and false when the failure was the server's rather than the token's.
func tokenReason(err error) (string, bool) {
	// A malformed or invalid scope claim is only reported with its detail
	// after the signature held (the verifier wraps detail only then), and
	// the detail is about the token's own claims: "exp is required", "two
	// values for team_id". It tells the issuer exactly what to fix.
	if errors.Is(err, auth.ErrMalformed) || errors.Is(err, auth.ErrScopeInvalid) {
		return err.Error(), true
	}
	for _, r := range tokenReasons {
		if errors.Is(err, r) {
			return r.Error(), true
		}
	}
	return "token could not be verified", false
}

// refusalKind names the verifier's verdict on a token as a short word, for
// the refusal log line and the since_auth_refused_total label. A failure
// that is the server's rather than the token's is "unverifiable".
func refusalKind(err error) string {
	switch {
	case errors.Is(err, auth.ErrMalformed):
		return "malformed"
	case errors.Is(err, auth.ErrAlgorithm):
		return "bad-algorithm"
	case errors.Is(err, auth.ErrUnknownKey):
		return "unknown-key"
	case errors.Is(err, auth.ErrSignature):
		return "bad-signature"
	case errors.Is(err, auth.ErrIssuer):
		return "wrong-issuer"
	case errors.Is(err, auth.ErrAudience):
		return "wrong-audience"
	case errors.Is(err, auth.ErrExpired):
		return "expired"
	case errors.Is(err, auth.ErrNotYetValid):
		return "not-yet-valid"
	case errors.Is(err, auth.ErrScopeMissing):
		return "scope-missing"
	case errors.Is(err, auth.ErrScopeInvalid):
		return "scope-invalid"
	case errors.Is(err, auth.ErrScopeCipher):
		return "scope-undecryptable"
	}
	return "unverifiable"
}

// refused reports a request turned away for its token or its tier. The
// token's sub and exp are read without trusting them, so a refused token
// can still be told apart; claims, when the token did verify (a tier
// refusal), supplies them instead. The token itself, the Authorization
// header and cookies are never passed on.
func (s *Server) refused(r *http.Request, reason, token string, claims *auth.Claims) {
	ref := observe.Refusal{
		Reason:       reason,
		RemoteAddr:   r.RemoteAddr,
		ForwardedFor: strings.Join(r.Header.Values("X-Forwarded-For"), ", "),
		RealIP:       r.Header.Get("X-Real-IP"),
		UserAgent:    r.UserAgent(),
		Device:       observe.CleanDevice(r.Header.Get("Since-Device")),
		Path:         r.URL.Path,
		Method:       r.Method,
		Protocol:     strings.TrimSpace(r.Header.Get("Since-Protocol")),
		Token:        token,
	}
	if claims != nil {
		ref.Subject, ref.Expires = claims.Subject, claims.ExpiresAt
	} else if token != "" {
		ref.Subject, ref.Expires, _ = auth.Peek(token)
	}
	s.Observe.TokenRefused(ref)
}
