package webhook

import (
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// closedPRRefreshError is a plan refused because the pull request is closed:
// its close-time cleanup owns the stored check state, so there is nothing to
// refresh. SchemaBot wrote the text, so a PR comment shows it as it stands.
type closedPRRefreshError struct {
	repo string
	pr   int
}

func (e *closedPRRefreshError) Error() string {
	return fmt.Sprintf("PR #%d in %s is closed. SchemaBot refreshes check state only for open PRs", e.pr, e.repo)
}

// planNotStartedMessage is the PR comment line for an internal failure that
// stopped a plan before it started. failedStep finishes the sentence
// "SchemaBot could not ...".
func planNotStartedMessage(failedStep string) string {
	return fmt.Sprintf("SchemaBot could not %s, so the plan did not start. %s", failedStep, rerunAdvice)
}

// planReconciliationFailureMessage is the PR comment detail for a plan whose
// check of the pull request's schema files failed. A closed pull request is a
// refusal SchemaBot wrote, shown as it stands. Failures running the command
// again cannot clear get the line from prFilesRetryCannotClearMessage, and a
// server with no storage gets its setup line. Every other failure is a GitHub
// read or a storage read whose text stays in the server log. database is empty
// for a plan that names no database.
func planReconciliationFailureMessage(err error, database string) string {
	if closed, ok := errors.AsType[*closedPRRefreshError](err); ok {
		return closed.Error()
	}
	if message, ok := prFilesRetryCannotClearMessage(err); ok {
		return message
	}
	if errors.Is(err, errStorageNotConfigured) {
		return storageNotConfiguredMessage
	}
	if database == "" {
		return planNotStartedMessage("check the schema files in this pull request")
	}
	return planNotStartedMessage("check the schema files in this pull request for " + ui.CodeSpan(database))
}

// prFilesRetryCannotClearMessage is the PR comment line for a plan or apply
// whose read of the pull request's changed files failed in a way that running
// the command again cannot clear right away. A pull request past GitHub's
// changed-file cap fails the same way on every attempt, so its line says to
// split the pull request, and a quota reserve refusal names when the reads go
// out again. Both lines are the ones every other command failure shows for the
// same cause. It reports false for every other failure, whose line the caller
// writes.
func prFilesRetryCannotClearMessage(err error) (string, bool) {
	if errors.Is(err, ghclient.ErrPRFilesIncomplete) {
		return prFileCapCommandMessage, true
	}
	if refusal, ok := errors.AsType[*ghclient.QuotaReservedError](err); ok {
		return quotaReservedCommandMessage(refusal.ResetAt), true
	}
	return "", false
}

// planHeadVerificationFailedMessage is the PR comment line for a plan that
// could not read the pull request's latest commit to confirm the schema files
// it loaded are still current. database is empty when the plan has none.
func planHeadVerificationFailedMessage(database string) string {
	if database == "" {
		return planNotStartedMessage("read the latest commit of this pull request")
	}
	return planNotStartedMessage("read the latest commit of this pull request for " + ui.CodeSpan(database))
}

// controlOperationFailureMessage is the PR comment detail for a control command
// whose operation returned an error. A rejection or failure that carries text
// SchemaBot wrote for the requester is shown as it stands, and a remote data
// plane that did not answer is named as such. Any other failure's text can
// carry storage, driver, or engine detail, so it stays in the server log and
// the line names only the command and what to do next. The command may
// already be recorded and carried out by the apply's driver, so the line
// asks the requester to check the apply before running the command again.
func controlOperationFailureMessage(err error, command, applyID, environment string) string {
	if message, ok := stopUnsupportedMessage(api.ControlOperationErrorCode(err), applyID, environment); ok {
		return message
	}
	if message, ok := api.AuthoredControlFailureMessage(err); ok {
		return message
	}
	if remoteErr, ok := errors.AsType[*api.RemoteDeploymentUnavailableError](err); ok {
		return userFacingRemoteUnavailableError(remoteErr.Deployment, remoteErr.Target)
	}
	if status.Code(err) == codes.Unavailable {
		return userFacingRemoteUnavailableError("", "")
	}
	return fmt.Sprintf("SchemaBot could not complete the %s command for apply %s. "+
		"It may already be recorded, so check the progress comment for this apply before running the command again. "+
		"The SchemaBot server logs have the cause.", command, ui.CodeSpan(applyID))
}

// nothingToControlMessage is the PR comment line for a control command refused
// because there is nothing left for it to act on, from the refusal's error
// code and text. A finished schema change needs nothing more, and the refusal
// says how it finished; a stopped one names the start that resumes it. The
// start carries the deployment's tenant, as a command on a tenanted deployment
// must. A start refused because a stop was sent after it is answered from the
// apply's current state instead (stoppedAfterStartMessage).
func nothingToControlMessage(code, refusal, applyID, environment, tenant string) (string, bool) {
	start := ui.CodeSpan(templates.TenantCommand("schemabot start "+applyID, environment, tenant))
	switch code {
	case apitypes.ErrCodeAlreadyFinished:
		if refusal == "" {
			return "", false
		}
		return capitalizeSentence(refusal), true
	case apitypes.ErrCodeAlreadyStopped:
		return fmt.Sprintf("Apply %s is already stopped. To resume it, comment %s.", ui.CodeSpan(applyID), start), true
	default:
		return "", false
	}
}

// stoppedAfterStartMessage is the PR comment line for a start refused because
// the operator sent a stop after it (CO-4). The refused start changed nothing,
// but the apply may have moved on since that stop, such as when a later start
// resumed it, so the line names the start that resumes the apply only when its
// state as read now admits one. It says the stop keeps the apply stopped only
// when the apply is stopped; another state that admits a start is named as it
// is. applyState is empty when the apply could not be read, and the line then
// names no state and offers no start.
func stoppedAfterStartMessage(applyID, environment, tenant, applyState string, startable bool) string {
	const refused = "A stop was sent after this start, so SchemaBot did not run it."
	start := ui.CodeSpan(templates.TenantCommand("schemabot start "+applyID, environment, tenant))
	switch {
	case startable && state.IsState(applyState, state.Apply.Stopped):
		return fmt.Sprintf("A stop sent after this start keeps apply %s stopped. To resume it, comment %s again.", ui.CodeSpan(applyID), start)
	case startable:
		return fmt.Sprintf("%s Apply %s is now %s. To start it, comment %s again.", refused, ui.CodeSpan(applyID), ui.CodeSpan(applyState), start)
	case applyState == "":
		return fmt.Sprintf("%s The PR progress comment shows where apply %s is.", refused, ui.CodeSpan(applyID))
	case state.IsState(applyState, state.SettledApplyStates...):
		return fmt.Sprintf("%s Apply %s is now %s. The PR progress comment shows how it ended.", refused, ui.CodeSpan(applyID), ui.CodeSpan(applyState))
	default:
		return fmt.Sprintf("%s Apply %s is now %s. The PR progress comment shows where it is.", refused, ui.CodeSpan(applyID), ui.CodeSpan(applyState))
	}
}

// checkpointExpiredMessage is the PR comment line for a start refused because
// the stopped schema change's checkpoint expired, which names the comment that
// applies it again once the cancel SchemaBot recorded instead has landed.
func checkpointExpiredMessage(expired *api.CheckpointExpiredError, environment, tenant string) string {
	apply := ui.CodeSpan(templates.TenantCommand("schemabot apply", environment, tenant))
	return presentation.CheckpointExpiredRefusal(expired.ExpiredAt, "comment "+apply)
}

// capitalizeSentence makes a server refusal, written as a clause, read as a
// sentence of its own.
func capitalizeSentence(clause string) string {
	if clause == "" {
		return clause
	}
	sentence := strings.ToUpper(clause[:1]) + clause[1:]
	if !strings.HasSuffix(sentence, ".") {
		sentence += "."
	}
	return sentence
}

// stopUnsupportedMessage is the PR comment line for a stop refused because
// the engine cannot pause the schema change, from the refusal's error code.
// The server's message names CLI commands, and progress is not a PR comment
// command, so the line names cancel as the comment to post and otherwise
// points at the progress comment, which follows the apply to its end.
func stopUnsupportedMessage(code, applyID, environment string) (string, bool) {
	cancel := ui.CodeSpan(fmt.Sprintf("schemabot cancel %s -e %s", applyID, environment))
	follow := fmt.Sprintf("the progress comment for apply %s follows it to the end", ui.CodeSpan(applyID))
	switch code {
	case apitypes.ErrCodeStopUnsupportedCancel:
		return "This schema change can't be paused. To end it, comment " + cancel + ".", true
	case apitypes.ErrCodeStopUnsupportedFinishes:
		return "This schema change can't be paused, and it finishes on its own. " + ui.CapitalizeFirst(follow) + ".", true
	case apitypes.ErrCodeStopUnsupported:
		return "This schema change can't be paused. If it is a single index build, end it by commenting " + cancel +
			". Anything else finishes on its own, and " + follow + ".", true
	default:
		return "", false
	}
}

// controlApplyLookupFailedMessage is the PR comment line for a control command
// whose apply could not be read from storage.
func controlApplyLookupFailedMessage(command, applyID string) string {
	return fmt.Sprintf("SchemaBot could not look up apply %s, so the %s command did not run. %s",
		ui.CodeSpan(applyID), command, rerunAdvice)
}
