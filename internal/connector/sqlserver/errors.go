package sqlserver

import (
	"context"
	"crypto/x509"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strings"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/since-sync/since/internal/connector"
)

// dbError is a SQL Server error given the SQLSTATE of the Postgres error
// with the same meaning, so the push engine, which classifies failures by
// SQLSTATE, needs no change (docs/design/sqlserver.md 8.5). Unwrap gives the
// connector refusal (ConstraintError, PermissionError, PolicyError) when
// there is one, or the driver error when the failure says nothing about the
// change. Error never quotes a value the server's message held.
type dbError struct {
	state string
	msg   string
	err   error
}

func (e *dbError) Error() string    { return e.msg }
func (e *dbError) Unwrap() error    { return e.err }
func (e *dbError) SQLState() string { return e.state }

// Error numbers the mapping reads.
const (
	errInvalidObject     = 208
	errPermissionDenied  = 229
	errColumnPermission  = 230
	errConversion        = 245
	errDateConversion    = 241
	errComputedColumn    = 271
	errNotNull           = 515
	errReference         = 547
	errNoDatabase        = 976
	errDatabaseOffline   = 983
	errDeadlock          = 1205
	errLockTimeout       = 1222
	errUniqueIndex       = 2601
	errUniqueConstraint  = 2627
	errTruncated2628     = 2628
	errReadOnlyDatabase  = 3906
	errSnapshotNotAllowd = 3952
	errSnapshotConflict  = 3960
	errSnapshotDDL       = 3961
	errDivideByZero      = 8134
	errArithOverflow     = 8115
	errIdentityInsert    = 8102
	errNumericConversion = 8114
	errTruncated8152     = 8152
	errAzureUnavailable  = 40613
	errAzureReconfig     = 40197
	errAzureBusy         = 40501
	errAzureElastic      = 49918
	errRLSBlock          = 33504
	errComputedPersisted = 2113
	firstUserError       = 50000
)

// unavailableNumbers say the database cannot take the work right now: it
// is offline, read-only, failing over or throttling (design 8.5 and 4.6).
var unavailableNumbers = map[int32]bool{
	errNoDatabase: true, errDatabaseOffline: true, errReadOnlyDatabase: true,
	errAzureUnavailable: true, errAzureReconfig: true, errAzureBusy: true, errAzureElastic: true,
	4060:  true,              // cannot open database requested by the login
	10928: true, 10929: true, // Azure resource limits
	3313: true, 3314: true, 3414: true, // database in recovery
	9002:  true,              // transaction log full
	1105:  true,              // filegroup full
	701:   true,              // out of memory
	17142: true, 18456: true, // paused server, login failed (credentials rotated)
}

// classify turns a driver error from a push operation into what it means
// for the push (design 8.5). It is a pure function of the error. The
// result carries a SQLSTATE through SQLState(); a refusal of the change
// itself also unwraps to *connector.ConstraintError, *PermissionError or
// *PolicyError, and anything else says nothing about the change (a lost
// connection, a deadlock, a timeout, a database going away) so the push
// fails as a whole and the device retries it. classify(nil) is nil.
//
// The push's own deadline comes first: the driver reports it after the
// attention that rolled the statement back, and it is 57014 whatever else
// the error carries.
//
// A server error the table does not list is unavailable, not a refusal,
// unless a trigger raised it: a schema changed under the server (208) or a
// resource error must fail the push, while one business rule refusing one
// row inside a trigger must not block the rest of a device's push.
//
// 547 is told apart by the words of its message (FOREIGN KEY or REFERENCE
// against CHECK), which are English on a server whose default language is
// English; on another language it answers 23503. The design's lookup of
// the constraint's type in sys.objects needs a connection and belongs to
// the push writer, which can refine the answer.
func classify(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return &dbError{state: "57014", msg: "the statement was cancelled: " + err.Error(), err: err}
	}
	var me mssql.Error
	if !errors.As(err, &me) {
		if isNetwork(err) {
			return &dbError{msg: "the connection to SQL Server was lost: " + redactMessage(err.Error()), err: err}
		}
		return &dbError{msg: redactMessage(err.Error()), err: err}
	}
	n := me.Number
	logMsg := fmt.Sprintf("SQL Server error %d: %s", n, redactMessage(me.Message))
	refusal := func(state, constraint, detail, logDetail string) error {
		return &dbError{state: state, msg: logMsg, err: &connector.ConstraintError{
			Constraint: constraint, Detail: detail, LogDetail: logDetail, Unique: state == "23505"}}
	}
	// A rule's own text is written by its author and may quote the row:
	// it goes to the device, never to logs.
	ruleRefusal := func(state string) error {
		logDetail := fmt.Sprintf("raised by the database (error %d)%s", n, where(me))
		return &dbError{state: state, msg: "SQL Server " + logDetail, err: &connector.ConstraintError{
			Constraint: "trigger", Detail: me.Message, LogDetail: logDetail}}
	}
	inTrigger := me.ProcName != ""
	switch {
	case n == errDeadlock:
		return &dbError{state: "40P01", msg: logMsg, err: err}
	case n == errSnapshotConflict:
		return &dbError{state: "40001", msg: logMsg, err: err}
	case n == errLockTimeout:
		return &dbError{state: "55P03", msg: logMsg, err: err}
	case unavailableNumbers[n]:
		return &dbError{msg: logMsg, err: err}
	case n >= firstUserError:
		// THROW or RAISERROR with a user error number: a rule's own
		// refusal. Its text is the rule author's and goes to the device
		// only.
		return ruleRefusal("P0001")
	case n == errUniqueConstraint || n == errUniqueIndex:
		name := uniqueName(me.Message)
		detail := redactDuplicate(me.Message)
		return refusal("23505", name, detail, fmt.Sprintf("SQL Server error %d %s", n, name))
	case n == errReference:
		state := "23503"
		if strings.Contains(me.Message, "CHECK constraint") {
			state = "23514"
		}
		name := quotedName(me.Message)
		return refusal(state, name, me.Message, fmt.Sprintf("SQL Server error %d %s", n, name))
	case n == errNotNull:
		return refusal("23502", "not null", me.Message, logMsg)
	case n == errTruncated2628 || n == errTruncated8152:
		return refusal("22001", "22001", me.Message, logMsg)
	case n == errConversion || n == errNumericConversion || n == errDateConversion:
		return refusal("22P02", "22P02", me.Message, logMsg)
	case n == errArithOverflow:
		return refusal("22003", "22003", me.Message, logMsg)
	case n == errDivideByZero:
		return refusal("22012", "22012", me.Message, logMsg)
	case n == errRLSBlock:
		return &dbError{state: "42501", msg: logMsg, err: &connector.PolicyError{Detail: me.Message}}
	case n == errPermissionDenied || n == errColumnPermission ||
		n == errComputedColumn || n == errComputedPersisted || n == errIdentityInsert:
		return &dbError{state: "42501", msg: logMsg, err: &connector.PermissionError{Detail: me.Message}}
	case inTrigger && me.Class <= 16:
		// Anything else a trigger's own statement raised, at user
		// severity: final for this change.
		return ruleRefusal("P0001")
	}
	return &dbError{msg: logMsg, err: err}
}

// where names the module that raised an error, for logs.
func where(me mssql.Error) string {
	if me.ProcName == "" {
		return ""
	}
	return fmt.Sprintf(" in %s line %d", me.ProcName, me.LineNo)
}

// isNetwork reports a lost or broken connection: the database could not be
// reached or the session ended under the statement (a KILL, a restore, a
// failover).
func isNetwork(err error) bool {
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	var se mssql.StreamError
	if errors.As(err, &se) {
		return true
	}
	var sep *mssql.StreamError
	if errors.As(err, &sep) {
		return true
	}
	msg := err.Error()
	for _, s := range []string{"connection reset", "broken pipe", "use of closed network connection", "connection refused", "i/o timeout"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

var (
	// quotedValue is a value a message quotes in single quotes after
	// "value": "converting the nvarchar value 'x' to data type int".
	quotedValue = regexp.MustCompile(`(?i)(value\s*:?\s*)'(?:[^']|'')*'`)
	// duplicateValue is the key a unique violation quotes.
	duplicateValue = regexp.MustCompile(`(?i)(The duplicate key value is )\(.*\)`)
	// truncatedValue is the value a truncation message quotes.
	truncatedValue = regexp.MustCompile(`(?i)(Truncated value: )'(?:[^']|'')*'`)
	singleQuoted   = regexp.MustCompile(`'((?:[^']|'')*)'`)
	doubleQuoted   = regexp.MustCompile(`"([^"]*)"`)
)

// redactMessage hides every value a SQL Server message may quote: the key
// of a unique violation, the value of a conversion or truncation error.
// Object and constraint names stay.
func redactMessage(msg string) string {
	msg = duplicateValue.ReplaceAllString(msg, "${1}(…)")
	msg = truncatedValue.ReplaceAllString(msg, "${1}'…'")
	return quotedValue.ReplaceAllString(msg, "${1}'…'")
}

// redactDuplicate is a unique violation's message for the device, without
// the key value.
func redactDuplicate(msg string) string { return duplicateValue.ReplaceAllString(msg, "${1}(…)") }

// uniqueName reads the constraint or index of a unique violation:
// "Violation of PRIMARY KEY constraint 'PK_t'" or "... with unique index
// 'ix_email'".
func uniqueName(msg string) string {
	for _, marker := range []string{"constraint '", "unique index '"} {
		if _, rest, ok := strings.Cut(msg, marker); ok {
			if name, _, ok := strings.Cut(rest, "'"); ok && name != "" {
				return name
			}
		}
	}
	return "unique"
}

// quotedName reads the constraint a 547 message names in double quotes.
func quotedName(msg string) string {
	if m := doubleQuoted.FindStringSubmatch(msg); m != nil && m[1] != "" {
		return m[1]
	}
	if m := singleQuoted.FindStringSubmatch(msg); m != nil && m[1] != "" {
		return m[1]
	}
	return "reference"
}

// errorNumber is the SQL Server error number err carries, or 0.
func errorNumber(err error) int32 {
	var me mssql.Error
	if errors.As(err, &me) {
		return me.Number
	}
	return 0
}

// certificateError reports whether err is the client refusing the server's
// certificate (not trusted, wrong name, expired), which is the usual first
// failure against a stock SQL Server that presents a self-signed one.
func certificateError(err error) bool {
	var unknown x509.UnknownAuthorityError
	var invalid x509.CertificateInvalidError
	var host x509.HostnameError
	return errors.As(err, &unknown) || errors.As(err, &invalid) || errors.As(err, &host) ||
		strings.Contains(err.Error(), "x509:")
}

// certificateHint is the fix for a certificate error, to follow the error
// itself.
const certificateHint = "; the server's TLS certificate was refused. Trust the certificate's authority: add certificate=/path/to/ca.pem to the query of DATABASE_URL " +
	"(and hostNameInCertificate=NAME if the certificate names another host). " +
	"For a lab only, TrustServerCertificate=true in the query of DATABASE_URL accepts any certificate, or SYNC_DB_TLS=false turns encryption off; neither is for production"
