package clienttest

import (
	"encoding/json"
	"net/http"
	"strconv"
)

// The types below are the wire shapes, defined here so the fake server does
// not depend on the client core's own types. Row values stay raw JSON so a
// number travels digit for digit.

// Change is one entry of a pull page.
type Change struct {
	Table   string                     `json:"table"`
	Key     map[string]string          `json:"key"`
	Op      string                     `json:"op"`
	Version string                     `json:"version,omitempty"`
	Row     map[string]json.RawMessage `json:"row,omitempty"`
}

// Page is the body of a pull answer.
type Page struct {
	Cursor           string   `json:"cursor"`
	More             bool     `json:"more"`
	Bootstrap        bool     `json:"bootstrap"`
	OpenGroup        bool     `json:"openGroup"`
	TotalPages       *int     `json:"totalPages,omitempty"`
	TotalPagesCapped bool     `json:"totalPagesCapped,omitempty"`
	Changes          []Change `json:"changes"`
}

// PushChange is one entry of a push request.
type PushChange struct {
	Table   string                     `json:"table"`
	Key     map[string]string          `json:"key"`
	Values  map[string]json.RawMessage `json:"values"`
	Version string                     `json:"version,omitempty"`
}

// PushRequest is the body of a push request.
type PushRequest struct {
	Changes []PushChange `json:"changes"`
}

// Push result statuses and rejection reasons.
const (
	StatusApplied  = "applied"
	StatusConflict = "conflict"
	StatusRejected = "rejected"
	StatusGone     = "gone"

	ReasonScope      = "scope"
	ReasonReadOnly   = "read-only"
	ReasonConstraint = "constraint"
	ReasonExcluded   = "excluded"
	ReasonMalformed  = "malformed"
)

// Result is one entry of a push answer.
type Result struct {
	Table   string                     `json:"table"`
	Key     map[string]string          `json:"key"`
	Status  string                     `json:"status"`
	Version string                     `json:"version,omitempty"`
	Row     map[string]json.RawMessage `json:"row,omitempty"`
	Current map[string]json.RawMessage `json:"current,omitempty"`
	Reason  string                     `json:"reason,omitempty"`
	Detail  string                     `json:"detail,omitempty"`
}

// PushResponse is the body of a push answer.
type PushResponse struct {
	Results []Result `json:"results"`
}

// Reasons of a 409 cursor-too-old.
const (
	Reason409Purged    = "purged"
	Reason409Restored  = "restored"
	Reason409Scope     = "scope"
	Reason409Malformed = "malformed"
)

// Details of a 503 on push. A source outage carries a free message instead.
const (
	Detail503Contended = "contended"
	Detail503Locked    = "locked"
	Detail503Busy      = "busy"
)

// ErrorBody is the body of every error answer.
type ErrorBody struct {
	Error  string `json:"error"`
	Reason string `json:"reason,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// ErrorResponse builds an error answer with the given status.
func ErrorResponse(status int, code, detail string) Response {
	return Response{Status: status, Body: ErrorBody{Error: code, Detail: detail}}
}

func withRetryAfter(r Response, seconds int) Response {
	if seconds > 0 {
		r.Header = http.Header{"Retry-After": {strconv.Itoa(seconds)}}
	}
	return r
}

// CheckAnswer is a check answer. Check echoes the cursor it was sent.
func CheckAnswer(hasChanges bool, cursor string) Response {
	return Response{Body: map[string]any{"hasChanges": hasChanges, "cursor": cursor}}
}

// PageAnswer is an ordinary pull page.
func PageAnswer(p Page) Response {
	if p.Changes == nil {
		p.Changes = []Change{}
	}
	return Response{Body: p}
}

// FirstPage is the first page of a first sync, carrying totalPages.
func FirstPage(p Page, totalPages int, capped bool) Response {
	p.TotalPages = &totalPages
	p.TotalPagesCapped = capped
	return PageAnswer(p)
}

// WaitingPage is the answer while the next rows depend on a change still in
// flight: no changes, the same cursor, more true, the openGroup the cursor
// already had, and a Retry-After header. A retryAfter of 0 leaves the
// header out, which a client must treat as an ordinary empty page.
func WaitingPage(cursor string, openGroup bool, retryAfter int) Response {
	return withRetryAfter(PageAnswer(Page{Cursor: cursor, More: true, OpenGroup: openGroup}), retryAfter)
}

// CursorTooOld is a 409 with one of the Reason409 values.
func CursorTooOld(reason string) Response {
	return Response{Status: http.StatusConflict, Body: ErrorBody{Error: "cursor-too-old", Reason: reason, Detail: "cursor " + reason}}
}

// Unavailable is a 503 with a detail and a Retry-After header.
func Unavailable(detail string, retryAfter int) Response {
	return withRetryAfter(ErrorResponse(http.StatusServiceUnavailable, "unavailable", detail), retryAfter)
}

// Unauthorized is a 401 naming why the token was refused.
func Unauthorized(detail string) Response {
	return ErrorResponse(http.StatusUnauthorized, "unauthorized", detail)
}

// Forbidden is a 403. On push, a server in pull mode answers it; detail
// "replication-tier" is the answer to a child of a replicating parent.
func Forbidden(detail string) Response {
	return ErrorResponse(http.StatusForbidden, "forbidden", detail)
}

// PullMode is the 403 a server in pull mode gives to a push.
func PullMode() Response { return Forbidden("server runs in pull mode") }

// TooLarge is a 413 with kind "too-large" or "too-many".
func TooLarge(kind string) Response {
	return ErrorResponse(http.StatusRequestEntityTooLarge, kind, kind)
}

// PushAnswer is a push answer with results in the order the changes came.
func PushAnswer(results ...Result) Response {
	if results == nil {
		results = []Result{}
	}
	return Response{Body: PushResponse{Results: results}}
}

// Applied answers a pushed change with the row as it now stands.
func Applied(c PushChange, version string) Result {
	return Result{Table: c.Table, Key: c.Key, Status: StatusApplied, Version: version, Row: c.Values}
}

// Conflict answers a pushed change with the database's row kept.
func Conflict(c PushChange, version string, current map[string]json.RawMessage) Result {
	return Result{Table: c.Table, Key: c.Key, Status: StatusConflict, Version: version, Current: current}
}

// Rejected answers a pushed change that can never apply as sent.
func Rejected(c PushChange, reason, detail string) Result {
	return Result{Table: c.Table, Key: c.Key, Status: StatusRejected, Reason: reason, Detail: detail}
}

// Gone answers a pushed change whose row was deleted on the server.
func Gone(c PushChange) Result {
	return Result{Table: c.Table, Key: c.Key, Status: StatusGone}
}

// DecodePush reads a recorded push body.
func DecodePush(r Request) (PushRequest, error) {
	var p PushRequest
	err := json.Unmarshal(r.Body, &p)
	return p, err
}

// ApplyAll is a push answerer, for Response.Answer or Server.Fallback: it answers
// every change of the request applied, with version "h:<index>".
func ApplyAll(r Request) Response {
	p, err := DecodePush(r)
	if err != nil {
		return ErrorResponse(http.StatusBadRequest, "bad-request", err.Error())
	}
	if len(p.Changes) > 500 {
		return TooLarge("too-many")
	}
	res := make([]Result, len(p.Changes))
	for i, c := range p.Changes {
		res[i] = Applied(c, "h:"+strconv.Itoa(i))
	}
	return PushAnswer(res...)
}

// Upsert builds an upsert change for a table keyed by id.
func Upsert(table, id, version string, row map[string]json.RawMessage) Change {
	return Change{Table: table, Key: map[string]string{"id": id}, Op: "upsert", Version: version, Row: row}
}

// Delete builds a delete change for a table keyed by id.
func Delete(table, id string) Change {
	return Change{Table: table, Key: map[string]string{"id": id}, Op: "delete"}
}

// Row builds a row from column names and raw JSON literals, for example
// Row("id", `"9f2c…"`, "amount", `1.50`).
func Row(pairs ...string) map[string]json.RawMessage {
	m := make(map[string]json.RawMessage, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		m[pairs[i]] = json.RawMessage(pairs[i+1])
	}
	return m
}
