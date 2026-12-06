package commands

import (
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/usermsg"
)

// The errors here carry an ErrorCode, which a command run for JSON output
// writes as its error's code, so a script branches on one code whether the
// server or the CLI decided the failure.

// NotFoundError is a command's answer that what it was asked about does not
// exist. It is an error, so the command exits non-zero and a script never
// reads an absence as success; ErrorCode names it for JSON output.
type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

// UserMessage is the message, which the command wrote as the whole answer.
func (e *NotFoundError) UserMessage() string { return usermsg.EndSentence(e.Message) }

// ErrorCode is the API's code for an absence, so JSON output names a
// not-found the same whether the server or the CLI decided it.
func (e *NotFoundError) ErrorCode() string { return apitypes.ErrCodeNotFound }

// UnsafeChangesBlockedError is the refusal of an apply or rollback that
// carries an unsafe change and was not run with --allow-unsafe, for output
// with nowhere to print the list of changes. ErrorCode names it for JSON
// output with the API's code for the same refusal, so a script branches on
// one code whether the server or the CLI refused.
type UnsafeChangesBlockedError struct {
	Summary string
}

func (e *UnsafeChangesBlockedError) Error() string { return e.Summary }

// UserMessage is the summary, which names the findings and the command that
// consents to them.
func (e *UnsafeChangesBlockedError) UserMessage() string { return usermsg.EndSentence(e.Summary) }

// ErrorCode is the API's code for a plan that needs consent to its unsafe
// changes.
func (e *UnsafeChangesBlockedError) ErrorCode() string {
	return apitypes.ErrCodeUnsafeOptInRequired
}

// ActiveSchemaChangeError is the refusal of an apply or rollback while a schema
// change already holds its database, for output with nowhere to print the
// guidance. ErrorCode names it for JSON output with the API's code for the
// same refusal.
type ActiveSchemaChangeError struct {
	// Summary is the sentence that names the holder and the command that
	// watches it.
	Summary string
}

func (e *ActiveSchemaChangeError) Error() string { return e.Summary }

// ErrorCode is the API's code for a request refused because another apply
// already holds the target.
func (e *ActiveSchemaChangeError) ErrorCode() string { return apitypes.ErrCodeActiveApplyExists }
