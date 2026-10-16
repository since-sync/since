package postgres

import (
	"regexp"
	"strings"

	"github.com/since-sync/since/internal/connector"
)

// pgRefusal turns a database error raised by one write into what it means
// for that change. It returns nil for errors that say nothing about the
// change (a lost connection, a deadlock, a timeout, a server shutting
// down, a schema the server no longer matches): the push then fails as a
// whole and the device retries it unchanged.
//
// Everything else is final for the change: constraint and data errors,
// and anything a trigger or function raises (RAISE EXCEPTION defaults to
// P0001), so one business rule refusing one row never blocks the rest of
// a device's push.
func pgRefusal(code, message, constraint, where string) error {
	class := code
	if len(class) > 2 {
		class = class[:2]
	}
	switch {
	case code == "42501":
		if strings.Contains(message, "row-level security") {
			return &connector.PolicyError{Detail: message}
		}
		return &connector.PermissionError{Detail: message}
	case transientClass[class], code == "55P03":
		return nil
	case class == "23":
		detail := redactKey(message)
		name := constraint
		if name == "" {
			name = code
		}
		return &connector.ConstraintError{Constraint: name, Detail: detail, LogDetail: detail}
	case class == "22":
		return &connector.ConstraintError{Constraint: code, Detail: message, LogDetail: redactQuoted(message)}
	}
	// Raised by a trigger or function: the device sees the message, which
	// is written by the rule's author and may quote the row; logs see only
	// where it was raised.
	log := "raised by the database (SQLSTATE " + code + ")"
	if w := firstLine(where); w != "" {
		log += " in " + w
	}
	return &connector.ConstraintError{Constraint: code, Detail: message, LogDetail: log}
}

// transientClass lists SQLSTATE classes that say nothing about the change:
// connection exceptions, transaction state, transaction rollback
// (serialization failures, deadlocks), syntax or access problems (a schema
// changed under the server), invalid catalog or schema names, insufficient
// resources, object state (lock not available), operator intervention
// (statement timeout, shutdown), system and internal errors.
var transientClass = map[string]bool{
	"08": true, "25": true, "40": true, "42": true, "3D": true, "3F": true,
	"53": true, "55": true, "57": true, "58": true, "XX": true,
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

var quoted = regexp.MustCompile(`"[^"]*"\s*$`)

// redactQuoted hides the value a data exception quotes at its end:
// `invalid input value for enum ops.wo_status: "x"` becomes `...: "…"`.
func redactQuoted(msg string) string {
	return quoted.ReplaceAllString(msg, `"…"`)
}

func firstLine(s string) string {
	s, _, _ = strings.Cut(s, "\n")
	return strings.TrimSpace(s)
}
