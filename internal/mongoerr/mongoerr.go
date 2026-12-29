// Package mongoerr defines MongoDB-style command errors returned by the shim.
//
// Every error the shim generates itself (as opposed to errors relayed from a
// shard) is an *Error carrying a real MongoDB error code and code name so that
// drivers surface it the same way they surface server errors.
package mongoerr

import (
	"fmt"

	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// IssueURL is the base URL used to point users at the GitHub issue tracking a
// v1 limitation.
const IssueURL = "https://github.com/tmcallaghan/mongodb-simple-shard-shim/issues/"

// GitHub issues tracking v1 limitations. They are referenced from error
// messages so that users can follow progress on the missing feature.
const (
	IssueAuth               = 1
	IssueCursors            = 2
	IssueFindAnd            = 4
	IssueAggregateAnd       = 5
	IssueOrderedInserts     = 6
	IssueOrderedUpdates     = 7
	issueReferenceTemplate  = " (see " + IssueURL + "%d)"
	shimName                = "shardshim"
	unsupportedByShimPrefix = shimName + " v1 does not support "
)

// MongoDB error codes used by the shim.
const (
	CodeInternalError       int32 = 1
	CodeBadValue            int32 = 2
	CodeHostUnreachable     int32 = 6
	CodeFailedToParse       int32 = 9
	CodeTypeMismatch        int32 = 14
	CodeCommandNotFound     int32 = 59
	CodeShardKeyNotFound    int32 = 61
	CodeImmutableField      int32 = 66
	CodeCannotCreateIndex   int32 = 67
	CodeInvalidOptions      int32 = 72
	CodeInvalidNamespace    int32 = 73
	CodeNetworkTimeout      int32 = 89
	CodeCommandNotSupported int32 = 115
	CodeNotImplemented      int32 = 238
	CodeIDLDuplicateField   int32 = 40413
)

var codeNames = map[int32]string{
	CodeInternalError:       "InternalError",
	CodeBadValue:            "BadValue",
	CodeHostUnreachable:     "HostUnreachable",
	CodeFailedToParse:       "FailedToParse",
	CodeTypeMismatch:        "TypeMismatch",
	CodeCommandNotFound:     "CommandNotFound",
	CodeShardKeyNotFound:    "ShardKeyNotFound",
	CodeImmutableField:      "ImmutableField",
	CodeCannotCreateIndex:   "CannotCreateIndex",
	CodeInvalidOptions:      "InvalidOptions",
	CodeInvalidNamespace:    "InvalidNamespace",
	CodeNetworkTimeout:      "NetworkTimeout",
	CodeCommandNotSupported: "CommandNotSupported",
	CodeNotImplemented:      "NotImplemented",
	CodeIDLDuplicateField:   "IDLDuplicateField",
}

// Error is a MongoDB command error.
type Error struct {
	Code    int32
	Message string
}

// New returns an error with the given code and formatted message.
func New(code int32, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Unsupported returns a CommandNotSupported/NotImplemented style error whose
// message starts with "shardshim v1 does not support " and, when issue is
// non-zero, ends with a link to the GitHub issue tracking the feature.
func Unsupported(code int32, issue int, format string, args ...any) *Error {
	msg := unsupportedByShimPrefix + fmt.Sprintf(format, args...)
	if issue != 0 {
		msg += fmt.Sprintf(issueReferenceTemplate, issue)
	}
	return &Error{Code: code, Message: msg}
}

// CodeName returns the MongoDB code name for the error code.
func (e *Error) CodeName() string {
	return CodeName(e.Code)
}

// CodeName returns the MongoDB code name for a code known to the shim, or
// "UnknownError" otherwise.
func CodeName(code int32) string {
	if n, ok := codeNames[code]; ok {
		return n
	}
	return "UnknownError"
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s (%d): %s", e.CodeName(), e.Code, e.Message)
}

// Document renders the error as a MongoDB command reply: {ok: 0, errmsg, code, codeName}.
func (e *Error) Document() bsoncore.Document {
	return bsoncore.NewDocumentBuilder().
		AppendDouble("ok", 0).
		AppendString("errmsg", e.Message).
		AppendInt32("code", e.Code).
		AppendString("codeName", e.CodeName()).
		Build()
}
