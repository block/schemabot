package webhook

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

var (
	failingTestCheck   = checkStatusNode{Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "failure", AppSlug: "github-actions"}
	runningTestCheck   = checkStatusNode{Typename: "CheckRun", Name: "CI / tests", Status: "in_progress", AppSlug: "github-actions"}
	succeededTestCheck = checkStatusNode{Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "success", AppSlug: "github-actions"}
	checksGateRefusals = map[string]struct {
		check checkStatusNode
		text  string
	}{
		"failing check":    {check: failingTestCheck, text: "Cannot apply while PR checks are not passing"},
		"unfinished check": {check: runningTestCheck, text: "Cannot apply while PR checks are still running"},
	}
)

// serveChecks makes GitHub report the PR head's checks as whatever the test
// last stored, which a test may change while it runs.
func (f *applyGateAnswerFixture) serveChecks(check checkStatusNode) *atomic.Pointer[checkStatusNode] {
	current := &atomic.Pointer[checkStatusNode]{}
	current.Store(&check)
	registerCheckStatusRESTHandlersForRef(f.mux, "abc123", func() []checkStatusNode {
		return []checkStatusNode{*current.Load()}
	})
	return current
}

func (f *applyGateAnswerFixture) enforceChecks(t *testing.T, durable bool) (blocked bool, err error) {
	t.Helper()
	return f.h.enforcePassingChecks(t.Context(), f.client, "octocat/hello-world", 1, 12345, "abc123", "staging", durable)
}

// A checks gate refusal is the answer to an apply. When a durable attempt
// cannot post it because GitHub answers 503, the gate still blocks the command
// and returns an error wrapping errAnswerNotPosted, which the callers return as
// retryable, so the delivery is not completed with nothing on the PR. A post
// that lands, and a run that is not durable (nothing re-drives it), block with
// no error.
func TestEnforcePassingChecksRefusalAnswerContract(t *testing.T) {
	cases := map[string]struct {
		durable     bool
		failures    int
		wantErr     bool
		wantComment bool
	}{
		"durable, 503 on the post":    {durable: true, failures: 1, wantErr: true},
		"durable, the post lands":     {durable: true, wantComment: true},
		"synchronous, 503":            {failures: 1},
		"synchronous, the post lands": {wantComment: true},
	}
	for refusal, refused := range checksGateRefusals {
		for name, tc := range cases {
			t.Run(refusal+", "+name, func(t *testing.T) {
				f := newApplyGateAnswerFixture(t, gateTestPR{}, &answerRecordingEvents{}, tc.failures)
				f.serveChecks(refused.check)

				blocked, err := f.enforceChecks(t, tc.durable)

				assert.True(t, blocked, "a refusal always blocks the command")
				if tc.wantErr {
					require.ErrorIs(t, err, errAnswerNotPosted)
				} else {
					require.NoError(t, err)
				}
				assert.EqualValues(t, 1, f.posts.Load(), "the refusal is posted once")
				if tc.wantComment {
					assert.Contains(t, requireComment(t, f.comments, refusal+" refusal"), refused.text)
				}
				assert.Empty(t, f.comments, "the refusal posts at most once")
			})
		}
	}
}

// A durable apply whose checks refusal GitHub failed to take is re-driven, and
// the re-drive reads the checks again. The author never saw the first refusal,
// so a re-drive that finds the checks passing lets the apply go ahead, and one
// that still finds them failing posts the refusal once.
func TestPassingChecksRefusalIsDecidedAgainOnReDrive(t *testing.T) {
	t.Run("the checks still fail", func(t *testing.T) {
		f := newApplyGateAnswerFixture(t, gateTestPR{}, &answerRecordingEvents{}, 1)
		f.serveChecks(failingTestCheck)

		_, err := f.enforceChecks(t, true)
		require.ErrorIs(t, err, errAnswerNotPosted)
		blocked, err := f.enforceChecks(t, true)

		require.NoError(t, err)
		assert.True(t, blocked)
		assert.Contains(t, requireComment(t, f.comments, "re-driven refusal"), "Cannot apply while PR checks are not passing")
		assert.Empty(t, f.comments, "the refusal posts once")
		assert.EqualValues(t, 2, f.posts.Load())
	})
	t.Run("the checks pass by then", func(t *testing.T) {
		f := newApplyGateAnswerFixture(t, gateTestPR{}, &answerRecordingEvents{}, 1)
		checks := f.serveChecks(runningTestCheck)

		_, err := f.enforceChecks(t, true)
		require.ErrorIs(t, err, errAnswerNotPosted)
		checks.Store(&succeededTestCheck)
		blocked, err := f.enforceChecks(t, true)

		require.NoError(t, err)
		assert.False(t, blocked, "the gate passes once the checks pass")
		assert.EqualValues(t, 1, f.posts.Load(), "no refusal is posted for checks that pass")
	})
}

// A rollback or rollback-confirm from a merged PR is refused with the merged
// comment. When a durable attempt cannot post it because GitHub answers 503,
// the gate still blocks the command and returns an error wrapping
// errAnswerNotPosted, which the callers return as retryable. A post that lands,
// and a run that is not durable, block with no error.
func TestEnforceRollbackPRNotMergedRefusalAnswerContract(t *testing.T) {
	cases := map[string]struct {
		durable     bool
		failures    int
		wantErr     bool
		wantComment bool
	}{
		"durable, 503 on the post":    {durable: true, failures: 1, wantErr: true},
		"durable, the post lands":     {durable: true, wantComment: true},
		"synchronous, 503":            {failures: 1},
		"synchronous, the post lands": {wantComment: true},
	}
	for _, commandName := range []string{action.Rollback, action.RollbackConfirm} {
		for name, tc := range cases {
			t.Run(commandName+", "+name, func(t *testing.T) {
				f := newApplyGateAnswerFixture(t, gateTestPR{state: "closed", merged: true}, &answerRecordingEvents{}, tc.failures)

				blocked, err := f.h.enforceRollbackPRNotMerged(t.Context(), f.client, "octocat/hello-world", 1, 12345, commandName, "staging", "orders", storage.DatabaseTypeMySQL, "alice", tc.durable)

				assert.True(t, blocked, "a merged PR always blocks the command")
				if tc.wantErr {
					require.ErrorIs(t, err, errAnswerNotPosted)
				} else {
					require.NoError(t, err)
				}
				assert.EqualValues(t, 1, f.posts.Load(), "the refusal is posted once")
				if tc.wantComment {
					assert.Contains(t, requireComment(t, f.comments, "merged PR refusal"), "Rollback Blocked: PR Is Merged")
				}
				assert.Empty(t, f.comments, "the refusal posts at most once")
			})
		}
	}
}
