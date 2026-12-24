package commands

import (
	"fmt"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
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

// PlanBlockedError is the refusal of an apply or rollback whose plan carries a
// change an engine refuses to execute. No flag makes such a plan run, so the
// summary says nothing ran and that the fix each reason names comes next.
// ErrorCode names it for JSON output with the API's code for the same refusal,
// so a script branches on one code whether the server or the CLI refused.
type PlanBlockedError struct {
	Summary string
}

func (e *PlanBlockedError) Error() string { return e.Summary }

// UserMessage is the summary, which says nothing ran and what to fix. It is
// printed as written: its sentences end in their own punctuation, and when the
// output has not shown the refused changes, they are listed between its
// sentences, so it still ends in the next action.
func (e *PlanBlockedError) UserMessage() string { return e.Summary }

// ErrorCode is the API's code for a plan carrying a change the engine refuses.
func (e *PlanBlockedError) ErrorCode() string { return apitypes.ErrCodePlanBlocked }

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

// DatabaseLockedError is the refusal of an apply or rollback because another
// owner holds the database lock. ErrorCode names it for JSON output with the
// code the server gives a refused lock acquire, and Lock is the lock that
// refused it, so a script learns who holds the database without parsing the
// message. Lock is nil when the CLI could not read who holds it.
type DatabaseLockedError struct {
	Database string
	Lock     *client.LockInfo
}

func (e *DatabaseLockedError) Error() string {
	if e.Lock == nil {
		return "database is locked by another user"
	}
	return "database is locked"
}

// ErrorCode is the API's code for a lock another owner holds.
func (e *DatabaseLockedError) ErrorCode() string { return apitypes.ErrCodeDatabaseLocked }

// UserMessage names the locked database and the next step: wait for the
// holder or ask them to release the lock, or, when the CLI could not read who
// holds it, look the holder up first.
func (e *DatabaseLockedError) UserMessage() string {
	if e.Lock == nil {
		return fmt.Sprintf("%s is locked, and the CLI could not read who holds the lock. Run `%s` to see who holds it, then wait for them or ask them to release it.",
			e.Database, cliname.Command("locks"))
	}
	return fmt.Sprintf("%s is locked by another owner. Wait for their schema change to finish, or ask them to release the lock with `%s`.",
		e.Database, cliname.Command("unlock", "-d", e.Database))
}
