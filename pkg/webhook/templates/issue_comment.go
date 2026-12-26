package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// RenderRollbackMissingArguments renders the message posted when `schemabot rollback`
// is invoked without an apply ID and without an `-e` flag. The usage line keeps
// the tenant flag in optional form because this message also renders on
// untenanted deployments.
func RenderRollbackMissingArguments() string {
	return offerSupportChannel("## Missing Arguments\n\n" +
		"Usage: `schemabot rollback <apply-id> -e <environment> [-t <tenant>]`\n\n" +
		"Rollback requires both an apply ID and the `-e` flag to select the target environment.")
}

// RenderRollbackMissingEnv renders the message posted when `schemabot rollback`
// is invoked with an apply ID but no `-e` flag. Distinct from RenderMissingEnv —
// the rollback variant tailors the example usage to rollback semantics. The
// usage line keeps the tenant flag in optional form because this message also
// renders on untenanted deployments.
func RenderRollbackMissingEnv() string {
	return offerSupportChannel("## Missing Environment\n\n" +
		"Usage: `schemabot rollback <apply-id> -e <environment> [-t <tenant>]`\n\n" +
		"The `-e` flag is required to select the target environment.")
}

// RenderUnsupportedAutoConfirm renders the message posted when the `-y` /
// `--yes` flag is supplied to a comment command. No comment command takes it,
// so the reply names the surface it does belong to rather than leaving an
// operator who copied it from a CLI example with nowhere to go.
func RenderUnsupportedAutoConfirm(action string) string {
	return fmt.Sprintf("The `-y` flag is not supported for `%s`.\n\n"+
		"`-y` belongs to the CLI, where it skips an interactive confirmation prompt. "+
		"A PR comment has no prompt to skip: when a command stops for confirmation, "+
		"it is asking you to read what it discloses and reply with the confirm command it posts.", action)
}

// RenderUnsupportedDatabaseFlag renders the message posted when `-d` is
// supplied to a command that does not support database scoping.
func RenderUnsupportedDatabaseFlag(action string) string {
	return fmt.Sprintf("The `-d` flag is not supported for `%s`.", action)
}

// RenderUnsupportedTargetFlag renders the message posted when `--target` is
// supplied to a command that cannot be narrowed to one rollout member.
func RenderUnsupportedTargetFlag(action string) string {
	return fmt.Sprintf("The `--target` flag is not supported for `%s`. Only `plan` and `apply` take it.", action)
}

// RenderUnsupportedShardFlag renders the message posted when `--shard` is
// supplied to a command that cannot be narrowed to some shards.
func RenderUnsupportedShardFlag(action string) string {
	return fmt.Sprintf("The `--shard` flag is not supported for `%s`. Only `plan` and `apply` take it.", action)
}

// RenderUnsupportedOverrideFlag renders the message posted when `--override`
// is supplied to a command that no freeze can refuse.
func RenderUnsupportedOverrideFlag(action string) string {
	return fmt.Sprintf("The `--override` flag is not supported for `%s`. Only `apply`, `apply-confirm`, `start` and `cutover` take it.", action)
}

// OverrideReasonProblem is why SchemaBot refused the reason after
// `--override`.
type OverrideReasonProblem int

const (
	// OverrideReasonMissing is a flag with no reason after it, or only
	// spaces in quotes.
	OverrideReasonMissing OverrideReasonProblem = iota
	// OverrideReasonPlaceholder is the placeholder from a command SchemaBot
	// offered, left as it was.
	OverrideReasonPlaceholder
	// OverrideReasonTooLong is a reason over the length limit.
	OverrideReasonTooLong
)

// InvalidOverrideReasonData is a PR command whose `--override` reason
// SchemaBot refused before running it.
type InvalidOverrideReasonData struct {
	// Action is the command, such as action.Apply.
	Action  string
	Problem OverrideReasonProblem
	// Length and Limit count characters, for OverrideReasonTooLong.
	Length int
	Limit  int
}

// overrideReasonExample is an --override with a reason, shown so the reader
// sees the quotes a reason of several words needs.
const overrideReasonExample = "`--override \"fix the index\"`"

// RenderInvalidOverrideReason renders the message posted when the reason
// after `--override` is missing, still the placeholder, or too long: each
// says what is wrong and what to change.
func RenderInvalidOverrideReason(data InvalidOverrideReasonData) string {
	command := ui.CodeSpan(data.Action)
	switch data.Problem {
	case OverrideReasonPlaceholder:
		return fmt.Sprintf("The reason after `--override` on %s is still the placeholder. "+
			"Replace it with why this change can't wait, like %s, and run the command again.", command, overrideReasonExample)
	case OverrideReasonTooLong:
		return fmt.Sprintf("The reason after `--override` on %s is %d characters. The limit is %d. "+
			"Shorten it and run the command again.", command, data.Length, data.Limit)
	default:
		return fmt.Sprintf("`--override` on %s needs a reason. "+
			"Put why this change can't wait in quotes after it, like %s, and run the command again.", command, overrideReasonExample)
	}
}

// RenderShardMissingEnv renders the message posted when `--shard` is given
// without `-e`. Shards belong to one environment's target, so the usage line
// keeps the shards the caller typed and asks only for the environment. Each
// shard is unvalidated text from the comment, so the usage line is a code span
// it cannot break out of.
func RenderShardMissingEnv(action string, shards []string) string {
	return "`--shard` picks shards inside one environment, so it needs `-e` too.\n\n" +
		"**Usage**: " + ui.CodeSpan(AppendShardFlags(fmt.Sprintf("schemabot %s -e <environment>", action), shards))
}

// RenderTargetMissingEnv renders the message posted when `--target` is given
// without `-e`. A target is a member of one environment's rollout, so the
// usage line keeps the target the caller typed and asks only for the
// environment. The target is unvalidated text from the comment, so the usage
// line is a code span it cannot break out of.
func RenderTargetMissingEnv(action, target string) string {
	return "`--target` picks a target inside one environment, so it needs `-e` too.\n\n" +
		"**Usage**: " + ui.CodeSpan(fmt.Sprintf("schemabot %s -e <environment> --target %s", action, target))
}

// StopCommandAcceptedData contains data for a PR comment stop acknowledgement.
type StopCommandAcceptedData struct {
	ApplyID      string
	Environment  string
	RequestedBy  string
	Status       string
	StoppedCount int64
	SkippedCount int64
}

// StartWithdrawnData contains data for the PR comment posted when a stop sent
// from outside the PR withdraws a start no driver had acted on.
type StartWithdrawnData struct {
	ApplyID     string
	Environment string
	// StoppedBy is the GitHub user who sent the stop, empty when the stop's
	// caller is not a GitHub user.
	StoppedBy string
	// StoppedByFreeze is the freeze whose stop withdrew the start, empty when
	// a person sent the stop.
	StoppedByFreeze string
}

// CancelCommandAcceptedData contains data for a PR comment cancel acknowledgement.
type CancelCommandAcceptedData struct {
	ApplyID     string
	Environment string
	// DatabaseType selects the wording for how the cancel lands: on
	// PostgreSQL a running step that cannot be interrupted finishes first.
	DatabaseType   string
	RequestedBy    string
	Status         string
	CancelledCount int64
	SkippedCount   int64
}

// StartCommandAcceptedData contains data for a PR comment start acknowledgement.
type StartCommandAcceptedData struct {
	ApplyID      string
	Environment  string
	RequestedBy  string
	Status       string
	StartedCount int64
	SkippedCount int64
}

// ReleaseCommandAcceptedData contains data for a PR comment release acknowledgement.
type ReleaseCommandAcceptedData struct {
	ApplyID     string
	Environment string
	RequestedBy string
	Status      string
}

// CutoverCommandAcceptedData contains data for a PR comment cutover acknowledgement.
type CutoverCommandAcceptedData struct {
	ApplyID     string
	Environment string
	RequestedBy string
	Status      string
}

// RenderControlMissingApplyID renders the message posted when an apply-scoped
// control command is invoked without the required apply ID. The usage line is
// the PR-comment command; the status lookup is a CLI command, so it starts
// with cliName and is scoped to the environment the command named, or to the
// placeholder when it named none.
func RenderControlMissingApplyID(cliName, command, environment string) string {
	usage := fmt.Sprintf("schemabot %s <apply-id> -e <environment>", command)
	return offerSupportChannel(fmt.Sprintf("## Missing Apply ID\n\n"+
		"Usage: `%s`\n\n"+
		"Use `%s` to find the apply ID.", usage, cliCommand(cliName, "status "+environmentFlag(environment))))
}

// RenderStopCommandAccepted renders the acknowledgement posted when a PR
// comment stop command records durable stop intent.
func RenderStopCommandAccepted(data StopCommandAcceptedData) string {
	statusLine := "Stop request accepted. SchemaBot will stop this schema change. The PR progress comment and the CLI show its status."
	switch data.Status {
	case apitypes.ControlStatusAlreadyRequested:
		statusLine = "Stop was already requested. SchemaBot will keep the existing stop request pending until the operator owner finishes it."
	case apitypes.ControlStatusStartWithdrawn:
		statusLine = "The start requested earlier had not taken effect yet, so this stop withdrew it. The schema change stays stopped. Start it again to resume."
	}

	body := "## Stop Request Accepted\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	body += "\n" + statusLine + "\n"
	if data.Status != apitypes.ControlStatusStartWithdrawn && (data.StoppedCount > 0 || data.SkippedCount > 0) {
		body += fmt.Sprintf("\n**Tables selected for stop**: %d stopped, %d skipped.\n", data.StoppedCount, data.SkippedCount)
	}
	return body
}

// RenderStartWithdrawn renders the comment posted when a stop sent from outside
// the PR withdraws a start no driver had acted on, so the PR does not end on a
// start acknowledgement that promised a resume.
func RenderStartWithdrawn(data StartWithdrawnData) string {
	body := "## Start Withdrawn\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.StoppedBy != "" {
		body += fmt.Sprintf("**Stopped by**: @%s\n", data.StoppedBy)
	}
	if data.StoppedByFreeze != "" {
		body += fmt.Sprintf("**Stopped by**: freeze %s\n", ui.CodeSpan(data.StoppedByFreeze))
		body += "\nA freeze that stops schema changes in this environment took effect before the start requested earlier did, so the start was withdrawn. " +
			"The schema change stays stopped. Start it again after the freeze ends or is lifted, or add `--override` and your reason to the start command if it can't wait.\n"
		return body
	}
	body += "\nA stop arrived before the start requested earlier took effect, so the start was withdrawn. The schema change stays stopped. Start it again to resume.\n"
	return body
}

// RenderCancelCommandAccepted renders the acknowledgement posted when a PR
// comment cancel command records durable cancel intent.
func RenderCancelCommandAccepted(data CancelCommandAcceptedData) string {
	statusLine := "Cancel request accepted. SchemaBot will permanently cancel this schema change. The PR progress comment and the CLI show its status."
	if data.DatabaseType == storage.DatabaseTypePostgres {
		statusLine = "Cancel request accepted. SchemaBot will permanently cancel this schema change. " +
			"A step that cannot be interrupted finishes first, and no step after it starts. If it is the last step, the schema change completes instead. " +
			"Status remains available from the PR progress comment or CLI."
	}
	if data.Status == apitypes.ControlStatusAlreadyRequested {
		statusLine = "Cancel was already requested. SchemaBot will keep the existing cancel request pending until the operator owner finishes it."
	}

	body := "## Cancel Request Accepted\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	body += "\n" + statusLine + "\n"
	if data.CancelledCount > 0 || data.SkippedCount > 0 {
		body += fmt.Sprintf("\n**Tables selected for cancel**: %d cancelled, %d skipped.\n", data.CancelledCount, data.SkippedCount)
	}
	return body
}

// RenderStartCommandAccepted renders the acknowledgement posted when a PR
// comment start command records durable start intent.
func RenderStartCommandAccepted(data StartCommandAcceptedData) string {
	statusLine := "Start request accepted. SchemaBot will resume this schema change. The PR progress comment and the CLI show its status."
	if data.Status == apitypes.ControlStatusAlreadyRequested {
		statusLine = "Start was already requested. SchemaBot will keep the existing start request pending until the operator owner finishes it."
	}

	body := "## Start Request Accepted\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	body += "\n" + statusLine + "\n"
	if data.StartedCount > 0 || data.SkippedCount > 0 {
		body += fmt.Sprintf("\n**Tables selected for start**: %d started, %d skipped.\n", data.StartedCount, data.SkippedCount)
	}
	return body
}

// StartCommandAlreadyHandledData contains data for the answer to a start
// command SchemaBot already handled.
type StartCommandAlreadyHandledData struct {
	ApplyID     string
	Environment string
	RequestedBy string
	// Tenant is the deployment's tenant, which a retry command must carry.
	Tenant string
	// Failed is true when the command's start did not finish successfully.
	// A failed start may still have resumed part of the schema change before
	// it failed, and a start that did not fail may be one a stop withdrew
	// before it took effect, so the answer reports the schema change as it is
	// now rather than claiming what the start did.
	Failed bool
	// ApplyState is the apply's state when the command was answered, and
	// Startable and Settled describe it. Startable is true when the apply's
	// state admits a new start, and Settled when the schema change's outcome
	// can no longer change (state.SettledApplyStates). ApplyState is empty
	// when the apply could not be read, and the answer then names no state.
	ApplyState string
	Startable  bool
	Settled    bool
}

// RenderStartCommandAlreadyHandled renders the answer to a start command
// SchemaBot already handled, such as a comment GitHub delivered again. It says
// what is true of the schema change now, and offers a start only when one
// would be admitted.
func RenderStartCommandAlreadyHandled(data StartCommandAlreadyHandledData) string {
	body := "## Start Already Handled\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	return body + "\n" + startAlreadyHandledStatusLine(data) + "\n"
}

// startAlreadyHandledStatusLine is the one case of a handled start command
// that applies to the schema change as it stands.
func startAlreadyHandledStatusLine(data StartCommandAlreadyHandledData) string {
	handled := "SchemaBot already handled this start command."
	if data.Failed {
		handled = "SchemaBot already handled this start command, and it did not finish successfully."
	}
	switch {
	case data.ApplyState == "":
		return handled + " The PR progress comment shows where the schema change is."
	case data.Startable:
		retry := TenantCommand("schemabot start "+data.ApplyID, data.Environment, data.Tenant)
		return fmt.Sprintf("%s The schema change is `%s`. To start it, comment `%s`.", handled, data.ApplyState, retry)
	case data.Settled:
		return fmt.Sprintf("%s The schema change is now `%s`. The PR progress comment shows how it ended.", handled, data.ApplyState)
	default:
		return fmt.Sprintf("%s The schema change is now `%s`. The PR progress comment shows where it is.", handled, data.ApplyState)
	}
}

// RenderReleaseCommandAccepted renders the acknowledgement posted when a PR
// comment release command records a durable release latch for a paused rollout.
func RenderReleaseCommandAccepted(data ReleaseCommandAcceptedData) string {
	statusLine := "Release request accepted. SchemaBot will let the held deployments of this paused rollout proceed. The PR progress comment and the CLI show its status."
	if data.Status == apitypes.ControlStatusAlreadyRequested {
		statusLine = "Release was already requested. SchemaBot keeps the existing release latch in place. The held deployments continue from where they were."
	}

	body := "## Release Request Accepted\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	body += "\n" + statusLine + "\n"
	return body
}

// ReleaseCommandAlreadyHandledData contains data for the answer to a release
// command SchemaBot already ran.
type ReleaseCommandAlreadyHandledData struct {
	ApplyID     string
	Environment string
	RequestedBy string
	// Tenant is the deployment's tenant, which a retry command must carry.
	Tenant string
	// Released is true when the rollout's release is in effect, whichever
	// command recorded it, and false when the release did not take effect.
	Released bool
	// ApplyState is the apply's state when the command was answered, and
	// Terminal and Paused describe it.
	ApplyState string
	Terminal   bool
	Paused     bool
}

// RenderReleaseCommandAlreadyHandled renders the answer to a release command
// SchemaBot already handled, such as a comment GitHub delivered again. It says
// what is true of the rollout now, not of the command, and offers a retry only
// while release still applies.
func RenderReleaseCommandAlreadyHandled(data ReleaseCommandAlreadyHandledData) string {
	statusLine := releaseAlreadyHandledStatusLine(data)

	body := "## Release Already Handled\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	body += "\n" + statusLine + "\n"
	return body
}

// releaseAlreadyHandledStatusLine is the one case of a handled release
// command that applies to the rollout as it stands.
func releaseAlreadyHandledStatusLine(data ReleaseCommandAlreadyHandledData) string {
	switch {
	case data.Released && data.Terminal:
		return fmt.Sprintf("SchemaBot already handled this release command, and the rollout was released. The schema change is now `%s`. The PR progress comment shows how it ended.", data.ApplyState)
	case data.Released:
		return "SchemaBot already handled this release command, and the rollout is released. Its held deployments continue on their own. The PR progress comment shows where they are."
	case data.Paused:
		retry := TenantCommand("schemabot release "+data.ApplyID, data.Environment, data.Tenant)
		return fmt.Sprintf("SchemaBot already handled this release command, and it did not take effect. The rollout is still paused. To try again, comment `%s`.", retry)
	default:
		return fmt.Sprintf("SchemaBot already handled this release command, and it did not take effect. The schema change is now `%s`, so release no longer applies to it. The PR progress comment shows where it is.", data.ApplyState)
	}
}

// SkipRevertCommandAcceptedData contains data for a PR comment skip-revert acknowledgement.
type SkipRevertCommandAcceptedData struct {
	ApplyID     string
	Environment string
	RequestedBy string
}

// RenderSkipRevertCommandAccepted renders the acknowledgement posted when a PR
// comment skip-revert command records durable skip-revert intent.
func RenderSkipRevertCommandAccepted(data SkipRevertCommandAcceptedData) string {
	body := "## Skip-Revert Request Accepted\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	body += "\nSkip-revert requested. SchemaBot will close the revert window, making this schema change permanent. The PR progress comment and the CLI show its status.\n"
	return body
}

// RevertCommandAcceptedData contains data for a PR comment revert acknowledgement.
type RevertCommandAcceptedData struct {
	ApplyID     string
	Environment string
	RequestedBy string
}

// RenderRevertCommandAccepted renders the acknowledgement posted when a PR
// comment revert command is accepted.
func RenderRevertCommandAccepted(data RevertCommandAcceptedData) string {
	body := "## Revert Request Accepted\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	body += "\nRevert requested. SchemaBot will undo this schema change. The PR progress comment and the CLI show its status.\n"
	return body
}

// RevertWindowCommandAlreadyHandledData contains data for the answer to a
// revert or skip-revert command SchemaBot already ran.
type RevertWindowCommandAlreadyHandledData struct {
	ApplyID     string
	Environment string
	RequestedBy string
	// Tenant is the deployment's tenant, which a retry command must carry.
	Tenant string
	// Ran is true when the command's request was carried out, and false when
	// it did not take effect.
	Ran bool
	// ApplyState is the apply's state when the command was answered, and
	// Terminal and InRevertWindow describe it.
	ApplyState     string
	Terminal       bool
	InRevertWindow bool
}

// RenderRevertCommandAlreadyHandled renders the answer to a revert command
// SchemaBot already handled, such as a comment GitHub delivered again.
func RenderRevertCommandAlreadyHandled(data RevertWindowCommandAlreadyHandledData) string {
	return renderRevertWindowCommandAlreadyHandled("Revert", "revert", data)
}

// RenderSkipRevertCommandAlreadyHandled renders the answer to a skip-revert
// command SchemaBot already handled, such as a comment GitHub delivered again.
func RenderSkipRevertCommandAlreadyHandled(data RevertWindowCommandAlreadyHandledData) string {
	return renderRevertWindowCommandAlreadyHandled("Skip-Revert", "skip-revert", data)
}

// renderRevertWindowCommandAlreadyHandled renders the answer to a handled
// revert-window command. It says what is true of the schema change now, and
// offers a retry only while its revert window is still open.
func renderRevertWindowCommandAlreadyHandled(title, command string, data RevertWindowCommandAlreadyHandledData) string {
	body := fmt.Sprintf("## %s Already Handled\n\n", title) +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	return body + "\n" + revertWindowAlreadyHandledStatusLine(command, data) + "\n"
}

// revertWindowAlreadyHandledStatusLine is the one case of a handled
// revert-window command that applies to the schema change as it stands.
func revertWindowAlreadyHandledStatusLine(command string, data RevertWindowCommandAlreadyHandledData) string {
	handled := fmt.Sprintf("SchemaBot already handled this %s command, and the %s", command, command)
	switch {
	case data.Ran && data.Terminal:
		return fmt.Sprintf("%s ran. The schema change is now `%s`. The PR progress comment shows how it ended.", handled, data.ApplyState)
	case data.Ran:
		return handled + " ran. The PR progress comment shows where the schema change is now."
	case data.InRevertWindow:
		retry := TenantCommand("schemabot "+command+" "+data.ApplyID, data.Environment, data.Tenant)
		return fmt.Sprintf("%s did not take effect. The schema change is still in its revert window. To try again, comment `%s`.", handled, retry)
	default:
		return fmt.Sprintf("%s did not take effect. The schema change is now `%s`. The PR progress comment shows where it is.", handled, data.ApplyState)
	}
}

// PreviewCommentStartCommandAccepted renders a sample start command
// acknowledgement comment.
func PreviewCommentStartCommandAccepted() string {
	return RenderStartCommandAccepted(StartCommandAcceptedData{
		ApplyID:      "apply-a1b2c3d4e5f67890",
		Environment:  "staging",
		RequestedBy:  "alice",
		StartedCount: 1,
		SkippedCount: 0,
	})
}

// PreviewCommentStartCommandAlreadyRequested renders a sample start
// acknowledgement when start is already pending.
func PreviewCommentStartCommandAlreadyRequested() string {
	return RenderStartCommandAccepted(StartCommandAcceptedData{
		ApplyID:      "apply-a1b2c3d4e5f67890",
		Environment:  "staging",
		RequestedBy:  "alice",
		Status:       apitypes.ControlStatusAlreadyRequested,
		StartedCount: 1,
		SkippedCount: 0,
	})
}

// supersededFoldMarker is the successor-link text renderSupersededFold embeds
// in the headline of every frozen body. IsFrozenByEarlierRelease requires it
// alongside an earlier release's prefix, so a live comment that merely opens
// with the same words as a prefix is never misread as already frozen.
const supersededFoldMarker = " [" + progressSuccessorLink + "]("

// progressSuccessorLink is the link text every rotation fold points at its
// successor progress comment with.
const progressSuccessorLink = "a new progress comment"

// SupersededProgressData contains the data every superseded-comment fold
// shares: where the successor comment lives and the superseded comment's last
// rendered body. Every rotation flavor renders from it, differing only in its
// headline and fold label.
type SupersededProgressData struct {
	// Repo is the "owner/name" repository, used to link the successor comment.
	Repo string
	// PR is the pull request number, used to link the successor comment.
	PR int
	// NewCommentID is the GitHub comment ID of the fresh comment that now
	// tracks the schema change.
	NewCommentID int64
	// PreviousBody is the superseded comment's last rendered body, preserved
	// inside the folded details block.
	PreviousBody string
}

// renderSupersededFold renders the frozen body written over a superseded
// comment: a headline pointing at the successor comment, with the superseded
// comment's last rendered body preserved inside a collapsed details block.
// Every rotation flavor shares this shape and differs only in its headline
// and fold label.
func renderSupersededFold(headline, foldLabel, repo string, pr int, newCommentID int64, previousBody string) string {
	return renderFoldLinkingSuccessor(headline, progressSuccessorLink, foldLabel, SupersededProgressData{
		Repo: repo, PR: pr, NewCommentID: newCommentID, PreviousBody: previousBody,
	})
}

// renderFoldLinkingSuccessor renders a frozen body whose headline ends in a
// link, worded as successorLink, to the comment that replaced it.
func renderFoldLinkingSuccessor(headline, successorLink, foldLabel string, data SupersededProgressData) string {
	return fmt.Sprintf(
		"%s [%s](%s#issuecomment-%d).\n\n"+
			"<details>\n<summary>%s</summary>\n\n%s\n\n</details>\n",
		headline, successorLink, caller.PullRequestURL(data.Repo, data.PR), data.NewCommentID, foldLabel, data.PreviousBody)
}

// RenderInterruptedAutomaticApplyComment renders the frozen body written over
// the comment that announced an automatic apply, once a re-drive finds the
// apply never started and posts its plan again for apply-confirm. The
// announcement stays on the PR as a record, collapsed into a details block,
// with a pointer to the comment that now waits for confirmation. Its successor
// is a plan comment rather than a progress comment, so the link says so.
func RenderInterruptedAutomaticApplyComment(data SupersededProgressData) string {
	return renderFoldLinkingSuccessor(
		"Automatic apply announcement. The apply was interrupted before it started and did not run, so its plan now waits for confirmation in",
		"a new comment", "Automatic apply announcement", data)
}

// RenderWithdrawnAutomaticApplyComment renders the frozen body written over
// the comment that announced an automatic apply, once a re-drive finds the
// apply never started and cannot post its plan again, so it withdraws the plan
// and answers that it is out of date. The announcement stays on the PR as a
// record, collapsed into a details block, under a headline that says to apply
// again.
func RenderWithdrawnAutomaticApplyComment(previousBody string) string {
	return fmt.Sprintf(
		"Automatic apply announcement. The apply was interrupted before it started and did not run, and its plan can no longer be confirmed, so comment the apply command again for a fresh plan.\n\n"+
			"<details>\n<summary>Automatic apply announcement</summary>\n\n%s\n\n</details>\n",
		previousBody)
}

// Every rotation's headline describes the period the frozen comment covered
// first, and names the event that ended it in the sentence after. The frozen comment
// sits above the operator command that caused the rotation, so a headline that
// led with the event would announce the effect before its cause. Nothing parses
// these rotation headlines: the observer stores the frozen body before it edits
// GitHub, and a retry sends the stored body again rather than reading the
// comment. The generic headline below is the exception.

// RenderResumeSupersededProgressComment renders the frozen body written over a
// progress comment once a resumed apply rotates in a fresh one. The old
// comment's final pre-stop progress stays on the PR as a record, collapsed
// into a details block, with a pointer to the comment where progress
// continues.
func RenderResumeSupersededProgressComment(data SupersededProgressData) string {
	return renderSupersededFold("Progress before the stop. The schema change resumed in", "Progress before the stop",
		data.Repo, data.PR, data.NewCommentID, data.PreviousBody)
}

// RenderRevertSupersededProgressComment renders the frozen body written over a
// progress comment once a user revert rotates in a fresh one. The old
// comment's final pre-revert progress stays on the PR as a record, collapsed
// into a details block, with a pointer to the comment where the revert is
// tracked.
func RenderRevertSupersededProgressComment(data SupersededProgressData) string {
	return renderSupersededFold("Progress before the revert. The revert is tracked in", "Progress before the revert",
		data.Repo, data.PR, data.NewCommentID, data.PreviousBody)
}

// RenderSkipRevertSupersededProgressComment renders the frozen body written
// over a progress comment once a user skip-revert rotates in a fresh one. The
// old comment's final revert-window rendering stays on the PR as a record,
// collapsed into a details block, with a pointer to the comment where the
// finalization is tracked.
func RenderSkipRevertSupersededProgressComment(data SupersededProgressData) string {
	return renderSupersededFold("Progress before the revert was skipped. The schema change is finalizing in", "Progress before the revert was skipped",
		data.Repo, data.PR, data.NewCommentID, data.PreviousBody)
}

// RenderCutoverSupersededComment renders the frozen body written over the
// cutover prompt comment once the operator's cutover has completed and the
// apply continues (e.g. into its revert window). The prompt stays on the PR as
// a record, collapsed into a details block, with a pointer to the comment
// where progress is tracked.
func RenderCutoverSupersededComment(data SupersededProgressData) string {
	return renderSupersededFold("Cutover prompt. The cutover completed, and progress continues in", "Cutover prompt",
		data.Repo, data.PR, data.NewCommentID, data.PreviousBody)
}

// RenderCutoverCommandSupersededProgressComment renders the frozen body
// written over a deferred apply's progress comment once the operator's
// cutover takes effect and rotates in a fresh one. The old comment's
// waiting-for-cutover rendering stays on the PR as a record, collapsed into a
// details block, with a pointer to the comment where the cutover is tracked.
func RenderCutoverCommandSupersededProgressComment(data SupersededProgressData) string {
	return renderSupersededFold("Progress before the cutover. The cutover is tracked in", "Progress before the cutover",
		data.Repo, data.PR, data.NewCommentID, data.PreviousBody)
}

// RenderSupersededProgressComment renders the frozen body written over a
// progress comment when a fresh one has replaced it but the rotation that did
// so is no longer known. The old comment's final progress stays on the PR as
// a record, collapsed into a details block, with a pointer to the comment
// where progress continues.
//
// This headline is still recognized by text, so it must not change. The
// current release writes it when it finishes an earlier release's freeze, and
// a retry of that finish recognizes it through IsFrozenByEarlierRelease, as do
// pods on earlier releases.
func RenderSupersededProgressComment(data SupersededProgressData) string {
	return renderSupersededFold("⏭️ Progress comment superseded — progress continues in", "Earlier progress",
		data.Repo, data.PR, data.NewCommentID, data.PreviousBody)
}

// earlierReleaseFrozenPrefixes open every frozen body a release before stored
// frozen bodies could write. The list is closed. Its last entry is also the
// generic headline the current release still writes, so it stays recognized;
// the rotation headlines are never added, because their freezes are tracked
// in storage rather than recognized by text.
var earlierReleaseFrozenPrefixes = []string{
	"⏩ Volume changed to",
	"▶️ Schema change resumed",
	"Schema change reverting",
	"Revert skipped",
	"Cutover complete",
	"Cutover started",
	"⏭️ Progress comment superseded",
}

// IsFrozenByEarlierRelease reports whether a comment body is a frozen
// rendering written by a release that tracked owed freezes with only the
// superseded comment's ID. Such a release left its marker set when it froze a
// comment but failed to clear the marker, so the current release finishing
// that marker must not fold the body a second time. A frozen body opens with
// one of those releases' prefixes and carries the successor link on that same
// headline; both are required, so a live body that merely opens with the same
// words (e.g. an edited comment starting "Cutover complete") is never mistaken
// for a frozen one.
func IsFrozenByEarlierRelease(body string) bool {
	headline, _, _ := strings.Cut(body, "\n")
	if !strings.Contains(headline, supersededFoldMarker) {
		return false
	}
	for _, prefix := range earlierReleaseFrozenPrefixes {
		if strings.HasPrefix(headline, prefix) {
			return true
		}
	}
	return false
}

// RenderCutoverCommandAccepted renders the acknowledgement posted when a PR
// comment cutover command records durable cutover intent.
func RenderCutoverCommandAccepted(data CutoverCommandAcceptedData) string {
	statusLine := "Cutover request accepted. SchemaBot will complete this schema change. The PR progress comment and the CLI show its status."
	if data.Status == apitypes.ControlStatusAlreadyInProgress {
		statusLine = "Cutover is already in progress. SchemaBot will keep reporting progress from the existing apply."
	}

	body := "## Cutover Request Accepted\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	return body + "\n" + statusLine + "\n"
}

// CutoverCommandAlreadyHandledData contains data for the answer to a cutover
// command SchemaBot already ran.
type CutoverCommandAlreadyHandledData struct {
	ApplyID     string
	Environment string
	RequestedBy string
	// Tenant is the deployment's tenant, which a retry command must carry.
	Tenant string
	// CutoverRan is true when the command's cutover request was carried out,
	// and false when it failed. A failed request is not proof that nothing
	// changed: its outcome may be unconfirmed, or part of a rollout may have
	// cut over, so the reply points at the progress comment instead of saying
	// the cutover did not take effect.
	CutoverRan bool
	// ApplyState is the apply's state when the command was answered, and
	// Terminal and WaitingForCutover describe it.
	ApplyState        string
	Terminal          bool
	WaitingForCutover bool
}

// RenderCutoverCommandAlreadyHandled renders the answer to a cutover command
// SchemaBot already handled, such as a comment GitHub delivered again. It says
// what is true of the schema change now, and offers a retry only while the
// schema change still waits for its cutover.
func RenderCutoverCommandAlreadyHandled(data CutoverCommandAlreadyHandledData) string {
	body := "## Cutover Already Handled\n\n" +
		fmt.Sprintf("**Apply**: `%s`\n", data.ApplyID) +
		fmt.Sprintf("**Environment**: `%s`\n", data.Environment)
	if data.RequestedBy != "" {
		body += fmt.Sprintf("**Requested by**: @%s\n", data.RequestedBy)
	}
	return body + "\n" + cutoverAlreadyHandledStatusLine(data) + "\n"
}

// cutoverAlreadyHandledStatusLine is the one case of a handled cutover command
// that applies to the schema change as it stands.
func cutoverAlreadyHandledStatusLine(data CutoverCommandAlreadyHandledData) string {
	switch {
	case data.CutoverRan && data.Terminal:
		return fmt.Sprintf("SchemaBot already handled this cutover command, and the cutover ran. The schema change is now `%s`. The PR progress comment shows how it ended.", data.ApplyState)
	case data.CutoverRan:
		return "SchemaBot already handled this cutover command, and the cutover ran. The PR progress comment shows where the schema change is now."
	case data.WaitingForCutover:
		retry := TenantCommand("schemabot cutover "+data.ApplyID, data.Environment, data.Tenant)
		return fmt.Sprintf("SchemaBot already handled this cutover command, and the cutover request failed. The schema change is still waiting for cutover. The PR progress comment shows what is still waiting. To try again, comment `%s`.", retry)
	default:
		return fmt.Sprintf("SchemaBot already handled this cutover command, and the cutover request failed. The schema change is now `%s`. The PR progress comment shows whether the cutover ran.", data.ApplyState)
	}
}

// PreviewCommentCutoverCommandAccepted renders a sample cutover command
// acknowledgement comment.
func PreviewCommentCutoverCommandAccepted() string {
	return RenderCutoverCommandAccepted(CutoverCommandAcceptedData{
		ApplyID:     "apply-a1b2c3d4e5f67890",
		Environment: "staging",
		RequestedBy: "alice",
	})
}

// PreviewCommentCutoverCommandAlreadyInProgress renders a sample cutover
// acknowledgement when cutover is already in progress.
func PreviewCommentCutoverCommandAlreadyInProgress() string {
	return RenderCutoverCommandAccepted(CutoverCommandAcceptedData{
		ApplyID:     "apply-a1b2c3d4e5f67890",
		Environment: "staging",
		RequestedBy: "alice",
		Status:      apitypes.ControlStatusAlreadyInProgress,
	})
}
