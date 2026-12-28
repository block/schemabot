package webhook

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/webhook/templates"
)

// unlockAnswerSeparator divides the answers an unlock posts as one comment.
const unlockAnswerSeparator = "\n---\n\n"

// unlockReleaseFailedMessage ends the answer of an unlock whose release of
// some lock failed after the pass had already released others, when the
// delivery cannot be retried because the released locks' answers had to be
// recorded.
const unlockReleaseFailedMessage = "SchemaBot could not release every lock. Comment `schemabot unlock` again to release the rest."

// unlockAnswers is what one unlock release pass decided to tell the PR: a
// success answer for each lock it released and a refusal for each lock it kept.
type unlockAnswers struct {
	repo           string
	pr             int
	installationID int64
	requestedBy    string
	result         CommandResult
	successes      []string
	refusals       []string
}

// all returns the successes followed by the refusals, as one new slice.
func (a unlockAnswers) all() []string {
	return append(append([]string{}, a.successes...), a.refusals...)
}

// postUnlockAnswers answers an unlock whose release pass ended without a
// failed release.
//
// Run by the durable driver, every answer goes out as one comment, recorded on
// the delivery before it is posted (postRecordedAnswer). A re-drive then posts
// exactly what this pass decided. Running the unlock again could not repeat a
// success, since the lock is released, and could decide a different answer,
// such as No Locks Found once a kept lock was released elsewhere. The delivery
// holds one recorded answer, so several locks share one comment.
//
// Run synchronously, nothing re-drives the command, so each success is a
// comment of its own and a failed post is only logged, as postComment does.
func (h *Handler) postUnlockAnswers(ctx context.Context, a unlockAnswers) (bool, error) {
	if !a.result.SuppressRetryComments {
		h.postUnlockSuccesses(a)
		return h.postUnlockRecorded(ctx, a, a.refusals)
	}
	return h.postUnlockRecorded(ctx, a, a.all())
}

// postUnlockRecorded posts answers as one recorded comment, followed by
// closing, or nothing when there are none.
func (h *Handler) postUnlockRecorded(ctx context.Context, a unlockAnswers, answers []string, closing ...string) (bool, error) {
	if len(answers) == 0 {
		return false, nil
	}
	return h.postRecordedAnswer(ctx, a.repo, a.pr, a.installationID, a.result, joinUnlockAnswers(answers, h.cliName(), closing...))
}

// joinUnlockAnswers joins answers, then closing, into one comment body that
// stays under GitHub's comment size limit. A PR can hold hundreds of locks,
// and a body over the limit would be replaced whole by the oversized-comment
// notice, so the answers would be recorded and the delivery would end with
// none of them on the PR. So the answers that do not fit are left out, and one
// line counts them and names the command that lists the locks still held.
// closing is always kept, since it says what the reader must do next.
func joinUnlockAnswers(answers []string, cliName string, closing ...string) string {
	limit := templates.GitHubIssueCommentMaxChars - templates.CommentChromeHeadroom
	if body := strings.Join(append(append([]string{}, answers...), closing...), unlockAnswerSeparator); len(body) <= limit {
		return body
	}
	// The line counting every answer is at least as long as the one written,
	// so reserving its room keeps the body under the limit.
	room := limit - len(strings.Join(append([]string{unlockAnswersLeftOut(len(answers), cliName)}, closing...), unlockAnswerSeparator))
	kept := 0
	for _, answer := range answers {
		room -= len(answer) + len(unlockAnswerSeparator)
		if room < 0 {
			break
		}
		kept++
	}
	parts := append(append(answers[:kept:kept], unlockAnswersLeftOut(len(answers)-kept, cliName)), closing...)
	return strings.Join(parts, unlockAnswerSeparator)
}

// unlockAnswersLeftOut stands in for the answers an unlock comment leaves out
// to stay under GitHub's comment size limit.
func unlockAnswersLeftOut(count int, cliName string) string {
	answers := "answers"
	if count == 1 {
		answers = "answer"
	}
	return fmt.Sprintf("SchemaBot left %d more %s out of this comment to keep it under GitHub's size limit. Run `%s locks` to see which locks are still held.",
		count, answers, cliName)
}

// unlockRecordTimeout bounds recording an unlock's answer after a post that
// GitHub failed to take.
const unlockRecordTimeout = 10 * time.Second

// unlockRecordContext returns the context to record an unlock's answer with
// after a failed post. That post runs on its own 30 second budget, so a post
// that timed out can outlast the command's deadline, and recording on the
// command's context would then fail. The record gets its own budget from the
// context the run was started from, so lease loss and shutdown still stop it,
// and a run that has already ended gives a context that has ended too. When
// ctx is not a run's, the record keeps ctx.
func unlockRecordContext(ctx context.Context) (context.Context, context.CancelFunc) {
	parent, ok := runParent(ctx)
	if !ok {
		return ctx, func() {}
	}
	return context.WithTimeout(parent, unlockRecordTimeout)
}

// postUnlockSuccesses posts a comment for each released lock, best effort.
func (h *Handler) postUnlockSuccesses(a unlockAnswers) {
	for _, body := range a.successes {
		h.postComment(a.repo, a.pr, a.installationID, body)
	}
}

// postUnlockAnswersBeforeRetry ends an unlock pass in which a release failed.
// The delivery is retried to release the locks that remain, and that retry no
// longer sees the locks this pass released, so their success answers go out
// now. The refusals for kept locks wait for the retry, which sees those locks
// again.
//
// Run by the durable driver, the success answers are posted as one comment
// that is not recorded, since a recorded answer would make the re-drive post it
// and skip the release. When GitHub fails that post, a re-drive could never
// repeat it, so the answers are recorded together with a line that says some
// locks stay held, and the delivery ends with that answer instead of a retry.
// An operator who sees the line comments `schemabot unlock` again.
func (h *Handler) postUnlockAnswersBeforeRetry(ctx context.Context, a unlockAnswers, releaseErrs []error) (bool, error) {
	retryErr := fmt.Errorf("unlock command release locks %s#%d: %w", a.repo, a.pr, errors.Join(releaseErrs...))
	if len(a.refusals) > 0 {
		h.logger.Info("unlock is retrying a failed release; the answer for each kept lock waits for the retry",
			"repo", a.repo, "pr", a.pr, "kept_locks", len(a.refusals))
	}
	if len(a.successes) == 0 {
		return true, retryErr
	}
	if !a.result.SuppressRetryComments {
		h.postUnlockSuccesses(a)
		return true, retryErr
	}
	_, postErr := h.postTerminalAnswer(a.repo, a.pr, a.installationID, a.result, joinUnlockAnswers(a.successes, h.cliName()))
	if !errors.Is(postErr, errAnswerNotPosted) {
		return true, retryErr
	}
	h.logger.Warn("unlock released locks whose answer GitHub failed to take, and a retry could not repeat it; the answer is recorded with the failed release and the delivery ends without retrying it",
		"repo", a.repo, "pr", a.pr, "released", len(a.successes), "failed_releases", len(releaseErrs),
		"command", a.result.Action, "delivery_id", a.result.DeliveryID)
	recordCtx, cancel := unlockRecordContext(ctx)
	defer cancel()
	return h.postUnlockRecorded(recordCtx, a, a.all(), h.unlockErrorBody(a.requestedBy, unlockReleaseFailedMessage))
}
