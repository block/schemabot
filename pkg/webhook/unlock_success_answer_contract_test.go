package webhook

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// paymentsLockOwnedByPR is prOwnedOrdersLock for the payments database.
func paymentsLockOwnedByPR() *storage.Lock {
	lock := prOwnedOrdersLock()
	lock.DatabaseName = "payments"
	return lock
}

// unlockSuccessCase is an unlock that releases locks: the PR holds locks, and
// releaseErrs names the databases whose release fails.
func unlockSuccessCase(releaseErrs map[string]error, locks ...*storage.Lock) unlockAnswerCase {
	return unlockAnswerCase{
		command: CommandResult{Action: action.Unlock},
		locks: func(time.Time) *unlockTestLockStore {
			return &unlockTestLockStore{locks: locks, releaseErrs: releaseErrs}
		},
		applies: &noActiveAppliesStore{},
	}
}

// The PR holds one lock and the unlock releases it. GitHub refuses the
// success comment once with a 503. The release cannot be repeated, since the
// lock is gone, so an unlock run again would answer No Locks Found. The success
// answer was recorded before its post, so the durable core keeps the delivery
// retryable and the re-drive posts the success once, without running the
// unlock again. Run synchronously nothing re-drives the command, so the failed
// post is only logged.
func TestUnlockCommandCoreReDrivesASuccessAnswerGitHubRefused(t *testing.T) {
	t.Run("durable 503 then lands", func(t *testing.T) {
		run := unlockSuccessCase(nil, prOwnedOrdersLock()).run(t, unlockAnswerMode{durable: true, failures: 1})

		retry, err := run.unlock(t)

		require.ErrorIs(t, err, errAnswerNotPosted)
		assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
		assert.Empty(t, run.comments)
		assert.Equal(t, []string{"orders"}, run.lockStore.released)
		run.lockStore.locks = nil

		retry, err = run.reDrive(t)

		require.NoError(t, err)
		assert.False(t, retry)
		body := requireComment(t, run.comments, "the re-driven success")
		assert.Contains(t, body, "Lock Released")
		assert.Contains(t, body, "orders")
		assert.NotContains(t, body, "No Locks Found")
		assert.Empty(t, run.comments, "the success is posted once")
		assert.Equal(t, []string{"orders"}, run.lockStore.released, "the re-drive releases nothing")
		assert.Equal(t, []string{body}, run.events.recorded)
	})

	t.Run("synchronous 503", func(t *testing.T) {
		run := unlockSuccessCase(nil, prOwnedOrdersLock()).run(t, unlockAnswerMode{failures: 1})

		retry, err := run.unlock(t)

		require.NoError(t, err)
		assert.False(t, retry, "nothing re-drives a command run synchronously")
		assert.Empty(t, run.comments)
		assert.EqualValues(t, 1, run.posts.Load())
		assert.Empty(t, run.events.recorded)
	})

	t.Run("durable post lands", func(t *testing.T) {
		run := unlockSuccessCase(nil, prOwnedOrdersLock()).run(t, unlockAnswerMode{durable: true})

		retry, err := run.unlock(t)

		require.NoError(t, err)
		assert.False(t, retry)
		assert.Contains(t, requireComment(t, run.comments, "the success"), "Lock Released")
		assert.Empty(t, run.comments)
	})
}

// The PR holds two locks and the unlock releases both. Run by the durable
// driver the two successes are one recorded comment. Run synchronously each
// lock keeps a comment of its own.
func TestUnlockCommandCoreAnswersSeveralReleasedLocks(t *testing.T) {
	t.Run("durable", func(t *testing.T) {
		run := unlockSuccessCase(nil, prOwnedOrdersLock(), paymentsLockOwnedByPR()).run(t, unlockAnswerMode{durable: true})

		retry, err := run.unlock(t)

		require.NoError(t, err)
		assert.False(t, retry)
		body := requireComment(t, run.comments, "the successes")
		assert.Contains(t, body, "orders")
		assert.Contains(t, body, "payments")
		assert.Empty(t, run.comments, "both successes are one comment")
		assert.Equal(t, []string{body}, run.events.recorded)
	})

	t.Run("synchronous", func(t *testing.T) {
		run := unlockSuccessCase(nil, prOwnedOrdersLock(), paymentsLockOwnedByPR()).run(t, unlockAnswerMode{})

		retry, err := run.unlock(t)

		require.NoError(t, err)
		assert.False(t, retry)
		assert.Contains(t, requireComment(t, run.comments, "the first success"), "orders")
		assert.Contains(t, requireComment(t, run.comments, "the second success"), "payments")
		assert.Empty(t, run.events.recorded)
	})
}

// The PR holds two locks. The unlock releases orders and posts its success,
// then fails to release payments, so the delivery retries. The re-drive finds
// only payments. It releases it and posts its success, and does not post the
// success of orders again. Neither success is lost.
func TestUnlockCommandCoreRetriesAFailedReleaseWithoutRepeatingReleasedAnswers(t *testing.T) {
	run := unlockSuccessCase(map[string]error{"payments": errors.New("storage unavailable")},
		prOwnedOrdersLock(), paymentsLockOwnedByPR()).run(t, unlockAnswerMode{durable: true})

	retry, err := run.unlock(t)

	require.Error(t, err)
	assert.True(t, retry, "a failed release keeps the delivery retryable")
	require.NotErrorIs(t, err, errAnswerNotPosted)
	first := requireComment(t, run.comments, "the released lock's success")
	assert.Contains(t, first, "orders")
	assert.NotContains(t, first, "payments")
	assert.Equal(t, []string{"orders"}, run.lockStore.released)
	assert.Empty(t, run.events.recorded, "a recorded answer would stop the re-drive from releasing payments")
	run.lockStore.locks = []*storage.Lock{paymentsLockOwnedByPR()}
	run.lockStore.releaseErrs = nil

	retry, err = run.reDrive(t)

	require.NoError(t, err)
	assert.False(t, retry)
	second := requireComment(t, run.comments, "the retried lock's success")
	assert.Contains(t, second, "payments")
	assert.NotContains(t, second, "orders")
	assert.Empty(t, run.comments)
	assert.Equal(t, []string{"orders", "payments"}, run.lockStore.released)
}

// The unlock releases orders, and GitHub refuses its success comment with a
// 503, while the release of payments fails. A retry would release payments but
// could not repeat the success of orders, so the success is recorded with a
// line that says a lock stays held. When GitHub takes the answer on its second
// post, the delivery ends with it.
func TestUnlockCommandCoreRecordsReleasedAnswersWhenARetryCouldNotRepeatThem(t *testing.T) {
	failedRelease := map[string]error{"payments": errors.New("storage unavailable")}

	t.Run("the second post lands", func(t *testing.T) {
		run := unlockSuccessCase(failedRelease, prOwnedOrdersLock(), paymentsLockOwnedByPR()).
			run(t, unlockAnswerMode{durable: true, failures: 1})

		retry, err := run.unlock(t)

		require.NoError(t, err)
		assert.False(t, retry, "the answer is posted and records that payments stays held")
		body := requireComment(t, run.comments, "the recorded answer")
		assert.Contains(t, body, "orders")
		assert.Contains(t, body, "could not release every lock")
		assert.Empty(t, run.comments)
		assert.Equal(t, []string{body}, run.events.recorded)
	})

	t.Run("the second post fails too", func(t *testing.T) {
		run := unlockSuccessCase(failedRelease, prOwnedOrdersLock(), paymentsLockOwnedByPR()).
			run(t, unlockAnswerMode{durable: true, failures: 2})

		retry, err := run.unlock(t)

		require.ErrorIs(t, err, errAnswerNotPosted)
		assert.True(t, retry)
		assert.Empty(t, run.comments)
		run.lockStore.locks = []*storage.Lock{paymentsLockOwnedByPR()}
		run.lockStore.releaseErrs = nil

		retry, err = run.reDrive(t)

		require.NoError(t, err)
		assert.False(t, retry)
		body := requireComment(t, run.comments, "the re-driven recorded answer")
		assert.Contains(t, body, "orders")
		assert.Contains(t, body, "could not release every lock")
		assert.Empty(t, run.comments)
		assert.Equal(t, []string{"orders"}, run.lockStore.released, "the re-drive posts the recorded answer and releases nothing")
	})
}

// The success post GitHub failed can take its whole 30 second budget, which
// outlasts the unlock's own deadline. The answer is still recorded, on a
// budget of its own from the run's context, so the delivery ends with the
// answer on the PR rather than one best-effort post and no record. Once the
// run itself has ended, as on lease loss, the record keeps the ended context.
func TestUnlockRecordsReleasedAnswersAfterTheCommandDeadline(t *testing.T) {
	run := unlockSuccessCase(nil).run(t, unlockAnswerMode{durable: true, failures: 1})
	ctx, cancel := run.h.commandContext(t.Context(), time.Nanosecond)
	defer cancel()
	<-ctx.Done()
	answers := unlockAnswers{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser", result: run.command,
		successes: []string{templates.RenderUnlockSuccess("orders", "", "testuser", nil)}}

	retry, err := run.h.postUnlockAnswersBeforeRetry(ctx, answers, []error{errors.New("storage unavailable")})

	require.NoError(t, err)
	assert.False(t, retry)
	body := requireComment(t, run.comments, "the recorded answer")
	assert.Contains(t, body, "orders")
	assert.Contains(t, body, "could not release every lock")
	assert.Equal(t, []string{body}, run.events.recorded, "the answer is recorded after the command's deadline passed")

	runCtx, endRun := context.WithCancel(t.Context())
	commandCtx, cancelCommand := run.h.commandContext(runCtx, time.Minute)
	defer cancelCommand()
	endRun()
	recordCtx, cancelRecord := unlockRecordContext(commandCtx)
	defer cancelRecord()
	assert.Error(t, recordCtx.Err(), "a run that ended stops the record too")
}

// A PR can hold more locks than one comment has room to answer. The answers
// that fit are kept in order, one line counts the rest and names the command
// that lists the locks, and the closing line is always kept, so GitHub never
// replaces the whole answer with the oversized-comment notice.
func TestJoinUnlockAnswersStaysUnderTheCommentLimit(t *testing.T) {
	limit := templates.GitHubIssueCommentMaxChars - templates.CommentChromeHeadroom
	answer := strings.Repeat("a", 1000)
	answers := make([]string, 100)
	for i := range answers {
		answers[i] = fmt.Sprintf("answer %03d %s", i, answer)
	}
	closing := "SchemaBot could not release every lock."

	body := joinUnlockAnswers(answers, "schemabot", closing)

	assert.LessOrEqual(t, len(body), limit)
	assert.True(t, strings.HasPrefix(body, answers[0]))
	assert.True(t, strings.HasSuffix(body, closing), "the closing line is kept")
	kept := strings.Count(body, answer)
	assert.Greater(t, kept, 50, "every answer that fits is kept")
	assert.Contains(t, body, answers[kept-1])
	assert.NotContains(t, body, answers[kept])
	assert.Contains(t, body, fmt.Sprintf("SchemaBot left %d more answers out of this comment", len(answers)-kept))
	assert.Contains(t, body, "`schemabot locks`")
	_, replaced := templates.FitGitHubComment(body, "schemabot", "")
	assert.False(t, replaced)

	assert.Equal(t, answers[0]+unlockAnswerSeparator+closing, joinUnlockAnswers(answers[:1], "schemabot", closing),
		"answers that fit are joined unchanged")
}
