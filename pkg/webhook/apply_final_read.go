package webhook

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
)

// recorded answers with body, for a refusal that depends on state the author
// can change before a re-drive. A durable attempt records the answer on the
// delivery before posting it (see postRecordedAnswer), so a post GitHub fails
// to take keeps the delivery retryable and the re-drive posts the recorded
// answer without running the command again. That holds for an automatic apply
// as much as for an apply-confirm, because the driver posts a recorded answer
// before it chooses how to resume the command. A run that is not durable posts
// once and the command ends.
func (a applyAnswerer) recorded(ctx context.Context, body string) (retry bool, err error) {
	retry, err = a.h.postRecordedAnswer(ctx, a.repo, a.pr, a.installationID, a.result, body)
	if err != nil {
		return retry, fmt.Errorf("%s %s#%d environment %s: %w", a.command, a.repo, a.pr, a.environment, err)
	}
	return retry, nil
}

// answerPRNotReadyAfterFinalRead refuses an apply whose final read of the PR,
// taken after the re-plan, finds it closed, merged or back to a draft (AZ-15).
// refused is true when it did, and the caller stops.
//
// Nothing has run, so the lock goes back the way the command found it before
// the answer is posted, once, whether or not the post lands. The answer is
// recorded rather than decided again on a re-drive: the author can reopen the
// PR or mark it ready before the driver runs the command again, and running it
// then would go ahead with what the failed post was about to refuse.
func (h *Handler) answerPRNotReadyAfterFinalRead(ctx context.Context, answers applyAnswerer, pin applyLockPin, prInfo *ghclient.PullRequestInfo) (refused, retry bool, err error) {
	body, notReady := prNotReadyToApplyAnswer(prInfo, answers.environment, answers.requestedBy)
	if notReady == api.PRReady {
		return false, false, nil
	}
	h.logger.Info("apply command rejected: PR is not open and ready for review",
		"repo", answers.repo, "pr", answers.pr, "environment", answers.environment, "command", answers.command,
		"requested_by", answers.requestedBy, "pr_state", string(notReady))
	h.restoreApplyLock(ctx, pin, "the PR was closed or turned back to a draft before the apply ran")
	retry, err = answers.recorded(ctx, body)
	return true, retry, err
}

// answerPRTargetAfterFinalRead answers an apply whose final read of the PR
// finds its target branch excluded, or whose target SchemaBot could not
// evaluate. stop is true when it answered, and the caller stops. Neither
// answer touches the lock: the pending confirmation is kept for the retry the
// answer asks for, as the earlier target check keeps it.
//
// An excluded target is recorded, like a PR that is no longer ready: the author
// can retarget the PR before a re-drive, and running the command again then
// would go ahead with what the failed post was about to refuse. A target that
// could not be evaluated is decided again on a re-drive, since the answer says
// only that the command could not be checked.
func (h *Handler) answerPRTargetAfterFinalRead(ctx context.Context, answers applyAnswerer, read finalReadTarget) (stop, retry bool, err error) {
	if read.err != nil {
		h.logger.Error("could not verify PR target eligibility",
			"repo", answers.repo, "pr", answers.pr, "command", answers.command, "error", read.err)
		retry, err = answers.commandError(prTargetUnverifiedDetail)
		return true, retry, err
	}
	if read.decision.Eligible {
		return false, false, nil
	}
	h.logger.Info("command rejected because PR target is excluded",
		"repo", answers.repo, "pr", answers.pr, "head_sha", read.info.HeadSHA, "effective_target", read.decision.Target, "command", answers.command)
	retry, err = answers.recorded(ctx, h.commandErrorBody(answers.command, answers.environment, answers.requestedBy,
		prTargetExcludedDetail(read.info, read.decision)))
	return true, retry, err
}

// finalReadTarget is the PR as the final read found it, and what evaluating its
// target branch returned.
type finalReadTarget struct {
	info     *ghclient.PullRequestInfo
	decision ghclient.PRTargetEligibility
	err      error
}
