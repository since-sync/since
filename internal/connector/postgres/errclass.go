package postgres

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/connector"
)

// pgRefusal turns a database error raised by one write into what it means
// for that change. It returns nil for errors that say nothing about the
// change (a lost connection, a deadlock, a timeout, a server shutting
// down, a schema the server no longer matches): the push then fails as a
// whole and the device retries it unchanged.
//
// Everything else is final for the change: constraint and data errors,
// and anything a trigger or function raises, whatever SQLSTATE it chose,
// so one business rule refusing one row, or a bug in a trigger's rarely
// taken branch, never blocks the rest of a device's push. Only the codes
// that are transient wherever they arise (serialization failures,
// deadlocks, lock and statement timeouts, lost connections, shutdowns,
// resource and internal errors) fail the push from inside a function.
//
// Logs never see the database's message for a refusal: a trigger's text
// is written by the rule's author and may quote the row, and built-in
// data errors quote the value. Logs get the SQLSTATE, the constraint and
// where it was raised.
func pgRefusal(code, message, constraint, where string) error {
	class := code
	if len(class) > 2 {
		class = class[:2]
	}
	inFunction := firstLine(where) != ""
	switch {
	case alwaysTransient(code, class):
		return nil
	case code == "42501" && !inFunction:
		if strings.Contains(message, "row-level security") {
			return &connector.PolicyError{Detail: message}
		}
		return &connector.PermissionError{Detail: message}
	case !inFunction && transientClass[class]:
		return nil
	case class == "23" && !inFunction:
		name := constraint
		if name == "" {
			name = code
		}
		detail := redactKey(message)
		return &connector.ConstraintError{Constraint: name, Detail: detail, LogDetail: "SQLSTATE " + code + " " + name, Unique: code == "23505"}
	case class == "22" && !inFunction:
		return &connector.ConstraintError{Constraint: code, Detail: message, LogDetail: "SQLSTATE " + code + ": " + redactQuoted(message)}
	}
	log := "raised by the database (SQLSTATE " + code + ")"
	if constraint != "" {
		log += " constraint " + constraint
	}
	if w := firstLine(where); w != "" {
		log += " in " + w
	}
	return &connector.ConstraintError{Constraint: code, Detail: message, LogDetail: log}
}

// alwaysTransient lists the codes that say nothing about the change even
// when a trigger's own statement raised them.
func alwaysTransient(code, class string) bool {
	switch class {
	case "08", "53", "58", "XX":
		return true
	case "57":
		return code == "57014" || strings.HasPrefix(code, "57P")
	}
	switch code {
	case "40001", "40P01", "55P03", "25006":
		return true
	}
	return false
}

// transientClass lists the SQLSTATE classes that, raised by Since's own
// statement rather than inside a function, mean the server or its schema
// is at fault rather than the change: connection exceptions, transaction
// state (a read-only server), transaction rollback, syntax or access (a
// schema changed under the server), invalid catalog or schema names,
// insufficient resources, object state, operator intervention, system and
// internal errors.
var transientClass = map[string]bool{
	"08": true, "25": true, "40": true, "42": true, "3D": true, "3F": true,
	"53": true, "55": true, "57": true, "58": true, "XX": true,
}

// logError renders a database error for logs without the values its
// message may quote.
func logError(code, message, where string) string {
	if firstLine(where) != "" {
		return "SQLSTATE " + code + " raised in " + firstLine(where)
	}
	return "SQLSTATE " + code + ": " + redactQuoted(message)
}

// redactKey hides the values in a unique or foreign key message:
// "Key (email)=(x@y) already exists." keeps the column, not the value.
func redactKey(detail string) string {
	if i := strings.Index(detail, ")=("); i >= 0 {
		if j := strings.Index(detail[i:], ")"); j >= 0 {
			return detail[:i+1] + "=(…" + detail[i+j:]
		}
	}
	return detail
}

var quoted = regexp.MustCompile(`"[^"]*"`)

// redactQuoted hides every value a message quotes:
// `invalid input value for enum ops.wo_status: "x"` becomes `...: "…"`.
func redactQuoted(msg string) string {
	return quoted.ReplaceAllString(msg, `"…"`)
}

func firstLine(s string) string {
	s, _, _ = strings.Cut(s, "\n")
	return strings.TrimSpace(s)
}

// dbError is a database error with every quoted value removed. The
// SQLSTATE is kept for callers that branch on it.
type dbError struct {
	code, msg string
}

func (e *dbError) Error() string { return e.msg }

// SQLState is the error's SQLSTATE, which the push engine reads to tell a
// lost serialization race or a lock wait from a database that is down.
func (e *dbError) SQLState() string { return e.code }

// connectHint says what to fix for the three ways a first connection
// commonly fails: a wrong user or password (28P01, 28000), a database that
// does not exist (3D000), and a host that cannot be reached (a refused or
// timed out dial, an unresolvable name). It returns "" for anything else.
// It never quotes the error's text, so it cannot echo a password or DSN.
func connectHint(err error) string {
	if err == nil {
		return ""
	}
	var code string
	var pqe *pq.Error
	var pge *pgconn.PgError
	var de *dbError
	switch {
	case errors.As(err, &pqe):
		code = string(pqe.Code)
	case errors.As(err, &pge):
		code = pge.Code
	case errors.As(err, &de):
		code = de.code
	}
	switch code {
	case "28P01", "28000":
		return "check the database user and password in connections.dsn"
	case "3D000":
		return "the database named in connections.dsn does not exist; create it or fix the name"
	}
	var ne net.Error
	var dns *net.DNSError
	var op *net.OpError
	if errors.As(err, &dns) || errors.As(err, &op) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, syscall.ECONNREFUSED) ||
		(errors.As(err, &ne) && ne.Timeout()) {
		return "cannot reach the database host and port in connections.dsn; check it is running and reachable"
	}
	return ""
}

// connectError redacts a connection error and appends connectHint's advice,
// computed from the original error (redaction loses the error's type). The
// SQLSTATE a dbError carries is kept.
func connectError(err error) error {
	red := redact(err)
	h := connectHint(err)
	if h == "" {
		return red
	}
	var de *dbError
	if errors.As(red, &de) {
		return &dbError{code: de.code, msg: de.msg + "; " + h}
	}
	return fmt.Errorf("%w; %s", red, h)
}
