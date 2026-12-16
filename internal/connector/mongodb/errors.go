package mongodb

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector"
)

// errNotSetUp is changes.ErrNotSetUp with the MongoDB instruction.
var errNotSetUp = changes.NotSetUp("run `since setup` and apply the script it prints with mongosh, as a database administrator")

// dbError is a MongoDB error given the SQLSTATE of the Postgres error with
// the same meaning, so the push engine, which classifies failures by
// SQLSTATE, needs no change (docs/design/mongodb.md 8.5). Unwrap gives the
// connector refusal (ConstraintError or PermissionError) when there is one,
// or the driver error when the failure says nothing about the change.
type dbError struct {
	state string
	err   error
}

func (e *dbError) Error() string    { return e.err.Error() }
func (e *dbError) Unwrap() error    { return e.err }
func (e *dbError) SQLState() string { return e.state }

// Server error codes the mapping reads.
const (
	codeUnauthorized       = 13
	codeLockTimeout        = 24
	codeLockBusy           = 46
	codeMaxTimeMSExpired   = 50
	codeShutdownInProgress = 91
	codeWriteConflict      = 112
	codeDocValidation      = 121
	codePrimarySteppedDown = 189
	codeNoSuchTransaction  = 251
	codeExceededTimeLimit  = 262
	codeTxnLifetimeLimit   = 290
	codeNotWritablePrimary = 10107
	codeDuplicateKey       = 11000
	codeBSONTooLarge       = 10334
	codeInterruptedReplSt  = 11602
	codeNotPrimaryNoSecOK  = 13435
	codeNotPrimaryOrSecond = 13436
)

var codeNames = map[int]string{
	codeUnauthorized: "Unauthorized", codeLockTimeout: "LockTimeout", codeLockBusy: "LockBusy",
	codeMaxTimeMSExpired: "MaxTimeMSExpired", codeShutdownInProgress: "ShutdownInProgress",
	codeWriteConflict: "WriteConflict", codeDocValidation: "DocumentValidationFailure",
	codePrimarySteppedDown: "PrimarySteppedDown", codeNoSuchTransaction: "NoSuchTransaction",
	codeExceededTimeLimit: "ExceededTimeLimit", codeTxnLifetimeLimit: "TransactionExceededLifetimeLimitSeconds",
	codeNotWritablePrimary: "NotWritablePrimary", codeDuplicateKey: "DuplicateKey",
	codeBSONTooLarge: "BSONObjectTooLarge", codeInterruptedReplSt: "InterruptedDueToReplStateChange",
	2: "BadValue", 17: "InternalError", 64: "WriteConcernFailed",
}

// serverError is what the mapping reads from a driver error that carries a
// server error document.
type serverError struct {
	code    int
	name    string
	message string
	// details is the errInfo document of a write error.
	details bson.Raw
	// write is set for a write error of an insert, update or delete, as
	// opposed to a command or write concern failure.
	write bool
}

// classify turns a driver error from a push operation into what it means
// for the push (docs/design/mongodb.md 8.5). It is a pure function of the
// error. The result carries a SQLSTATE through SQLState(); a refusal of the
// change itself also unwraps to *connector.ConstraintError or
// *connector.PermissionError, and anything else says nothing about the
// change (a lost connection, an unknown commit outcome, a primary that
// stepped down) so the push fails as a whole and the device retries it.
// classify(nil) is nil.
//
// The order matters. The push's own deadline comes first, because the
// driver may also label it a network error. An unknown commit outcome
// comes before the transient label, since a commit that may have landed
// must not be rerun as if it had been rolled back. Network errors and a
// primary that is going away come before the transient label too: the
// label on a step-down error would otherwise earn a rerun against a
// server that cannot take it.
func classify(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return &dbError{"57014", err}
	case hasLabel(err, "UnknownTransactionCommitResult"), isNetwork(err):
		return &dbError{"", err}
	}
	se, ok := serverErrorOf(err)
	if ok {
		switch se.code {
		case codeWriteConflict, codeNoSuchTransaction:
			return &dbError{"40001", err}
		case codeLockTimeout, codeLockBusy:
			return &dbError{"55P03", err}
		case codeMaxTimeMSExpired, codeExceededTimeLimit:
			return &dbError{"57014", err}
		case codeTxnLifetimeLimit:
			return &dbError{"25P04", err}
		case codeNotWritablePrimary, codePrimarySteppedDown, codeInterruptedReplSt,
			codeShutdownInProgress, codeNotPrimaryNoSecOK, codeNotPrimaryOrSecond:
			return &dbError{"", err}
		case codeDuplicateKey:
			name, detail := duplicateKey(se.message)
			return &dbError{"23505", &connector.ConstraintError{
				Constraint: name, Detail: detail, LogDetail: "DuplicateKey on index " + name, Unique: true}}
		case codeDocValidation:
			detail := "document failed validation"
			if len(se.details) > 0 {
				// errInfo says which rule failed and quotes the values; it
				// goes to the device, never to logs.
				if j, jerr := bson.MarshalExtJSON(se.details, false, false); jerr == nil {
					detail += ": " + string(j)
				}
			}
			return &dbError{"23514", &connector.ConstraintError{
				Constraint: "validator", Detail: detail, LogDetail: "document failed validation (DocumentValidationFailure)"}}
		case codeUnauthorized:
			return &dbError{"42501", &connector.PermissionError{Detail: se.message}}
		case codeBSONTooLarge:
			return writeRefusal(se)
		}
	}
	if hasLabel(err, "TransientTransactionError") {
		return &dbError{"40001", err}
	}
	if ok && se.write {
		return writeRefusal(se)
	}
	return &dbError{"", err}
}

// writeRefusal is a write error with no special meaning: the change is
// refused, naming the error code and quoting nothing in logs.
func writeRefusal(se serverError) error {
	name := se.name
	if name == "" {
		name = codeNames[se.code]
	}
	if name == "" {
		name = fmt.Sprintf("code %d", se.code)
	}
	return &dbError{"22000", &connector.ConstraintError{
		Constraint: name, Detail: se.message, LogDetail: fmt.Sprintf("write refused: %s (%d)", name, se.code)}}
}

// duplicateKey reads the index name from a duplicate key message and hides
// the key values: "... index: email_1 dup key: { email: "x" }" keeps the
// index, not the value.
func duplicateKey(msg string) (name, detail string) {
	name = "DuplicateKey"
	if _, rest, ok := strings.Cut(msg, "index: "); ok {
		if n, _, ok := strings.Cut(rest, " dup key"); ok && n != "" {
			name = n
		}
	}
	if head, _, ok := strings.Cut(msg, "dup key:"); ok {
		return name, head + "dup key: { … }"
	}
	return name, "duplicate key on index " + name
}

func hasLabel(err error, label string) bool {
	var le mongo.LabeledError
	return errors.As(err, &le) && le.HasErrorLabel(label)
}

// isNetwork reports a lost connection, a socket timeout and a server
// selection failure: the database could not be reached.
func isNetwork(err error) bool {
	if mongo.IsNetworkError(err) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	return errors.As(err, &topology.ServerSelectionError{})
}

// serverErrorOf finds the server's error document in a driver error: a
// command error, or the first write error of a write or bulk write (a write
// concern error when there is no write error).
func serverErrorOf(err error) (serverError, bool) {
	var ce mongo.CommandError
	if errors.As(err, &ce) {
		return serverError{code: int(ce.Code), name: ce.Name, message: ce.Message}, true
	}
	var we mongo.WriteException
	if errors.As(err, &we) {
		if len(we.WriteErrors) > 0 {
			w := we.WriteErrors[0]
			return serverError{code: w.Code, message: w.Message, details: w.Details, write: true}, true
		}
		if c := we.WriteConcernError; c != nil {
			return serverError{code: c.Code, name: c.Name, message: c.Message}, true
		}
	}
	var bwe mongo.BulkWriteException
	if errors.As(err, &bwe) {
		if len(bwe.WriteErrors) > 0 {
			w := bwe.WriteErrors[0]
			return serverError{code: w.Code, message: w.Message, details: w.Details, write: true}, true
		}
		if c := bwe.WriteConcernError; c != nil {
			return serverError{code: c.Code, name: c.Name, message: c.Message}, true
		}
	}
	return serverError{}, false
}
