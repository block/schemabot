package webhook

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// controlAnswerCase is one terminal answer of a control command: the input
// that reaches it, and a line the answer on the PR must carry.
type controlAnswerCase struct {
	applies storage.ApplyStore
	result  func(CommandResult) CommandResult
	run     func(ctx context.Context, h *Handler, result CommandResult) (bool, error)
	comment string
}

// controlAnswerCases lists every answer a control command core ends with when
// the command cannot go ahead: the apply it names cannot be used, the
// operation refuses it, or SchemaBot reports that the command already ran.
func controlAnswerCases() map[string]controlAnswerCase {
	const repo, pr, installation = "octocat/hello-world", 1, int64(12345)
	revertWindow := controlOperationTestApply(storage.EngineSpirit)
	revertWindow.State = state.Apply.RevertWindow
	found := &planControlApplyStore{apply: controlOperationTestApply(storage.EngineSpirit)}
	cases := map[string]controlAnswerCase{
		"decided operation returned no response": {
			applies: found,
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				outcome := runControlCommand(h, ctx, repo, pr, installation, "testuser", result, action.Stop,
					func(context.Context, apitypes.ControlRequest) (*apitypes.StopResponse, error) { return nil, nil },
					func(r *apitypes.StopResponse) bool { return r.Accepted },
					func(r *apitypes.StopResponse) string { return r.ErrorMessage })
				return outcome.retry, outcome.err
			},
			comment: "SchemaBot accepted the stop command but returned no response",
		},
		"decided operation was not accepted": {
			applies: found,
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				outcome := runControlCommand(h, ctx, repo, pr, installation, "testuser", result, action.Stop,
					func(context.Context, apitypes.ControlRequest) (*apitypes.StopResponse, error) {
						return &apitypes.StopResponse{ErrorMessage: "apply is already stopping"}, nil
					},
					func(r *apitypes.StopResponse) bool { return r.Accepted },
					func(r *apitypes.StopResponse) string { return r.ErrorMessage })
				return outcome.retry, outcome.err
			},
			comment: "apply is already stopping",
		},
		"operation refused by a freeze": {
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				return h.answerControlExecuteError(ctx, repo, pr, installation, "testuser", result, action.Start, &api.ChangeGateRefusedError{
					Environment: "staging",
					Blockers:    []apitypes.ChangeGateBlocker{{Gate: "freeze", ID: "frz-1", Reason: "release week"}},
				})
			},
			comment: "frz-1",
		},
		"start whose comment carries no posted time": {
			applies: found,
			result:  func(result CommandResult) CommandResult { result.RequestedAt = time.Time{}; return result },
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				return h.startCommandCore(ctx, repo, pr, installation, "testuser", result)
			},
			comment: "SchemaBot could not tell when this start was sent",
		},
		"start that already ran": {
			applies: found,
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				return h.postStartCommandAlreadyHandled(ctx, repo, pr, installation, "testuser", result, &apitypes.StartResponse{Accepted: true})
			},
			comment: "SchemaBot already handled this start command.",
		},
		"revert that already ran inside its revert window": {
			applies: &planControlApplyStore{apply: revertWindow},
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				return h.runAnsweredControlCommand(ctx,
					durableCommand{repo: repo, pr: pr, installationID: installation, requestedBy: "testuser", result: result},
					answeredControlCommand{
						name:      action.Revert,
						operation: storage.ControlOperationRevert,
						execute: func(context.Context, apitypes.ControlRequest) (*apitypes.ControlResponse, error) {
							return &apitypes.ControlResponse{Status: apitypes.ControlStatusAlreadyHandled}, nil
						},
						answerAlreadyHandled: func(apply *storage.Apply, resp *apitypes.ControlResponse) (bool, error) {
							return h.postRevertWindowCommandAlreadyHandled(repo, pr, installation, "testuser", result, action.Revert, apply, resp,
								templates.RenderRevertCommandAlreadyHandled)
						},
					})
			},
			comment: "did not take effect. The schema change is still in its revert window. To try again, comment `schemabot revert apply-123 -e staging`.",
		},
	}
	maps.Copy(cases, everyCommandAnswerCases())
	return cases
}

// everyCommandAnswerCases lists the answers every control command gives to the
// same input: an apply ID the comment left out, an apply this server does not
// store, and an apply the operation refuses for good.
func everyCommandAnswerCases() map[string]controlAnswerCase {
	noDeployment := controlOperationTestApply(storage.EngineSpirit)
	noDeployment.Deployment = ""
	cases := map[string]controlAnswerCase{}
	for command, core := range controlCommandCores() {
		run := func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
			return core(ctx, h, "testuser", result)
		}
		cases[command+" without an apply ID"] = controlAnswerCase{
			result:  func(result CommandResult) CommandResult { result.ApplyID = ""; return result },
			run:     run,
			comment: "## Missing Apply ID",
		}
		cases[command+" for an apply this server does not store"] = controlAnswerCase{applies: &planControlApplyStore{}, run: run, comment: "Apply not found: apply-123"}
		cases[command+" for an apply with no deployment"] = controlAnswerCase{
			applies: &controlOperationApplyStore{apply: noDeployment},
			run:     run,
			comment: "because SchemaBot has no deployment recorded for it, so nothing was changed.",
		}
	}
	return cases
}

// controlAnswerHandler is a handler whose repository's comment route answers
// the first failures posts with status, then takes them. posts counts every
// post.
func controlAnswerHandler(t *testing.T, applies storage.ApplyStore, status, failures int) (h *Handler, comments chan string, posts *atomic.Int32) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	posts = &atomic.Int32{}
	comments = make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, status, failures))
	h = unlockTestHandler(t, &planControlStorage{applies: applies}, ghclient.NewInstallationClient(client, testLogger()))
	return h, comments, posts
}

// controlAnswerResult is the command result of a case: the durable driver's
// view of "schemabot <command> apply-123 -e staging", or the synchronous one.
func controlAnswerResult(tc controlAnswerCase, durable bool) CommandResult {
	result := planControlCommandResult()
	if durable {
		result = durableControlCommandResult()
	}
	if tc.result != nil {
		result = tc.result(result)
	}
	return result
}

// Every control command's terminal answer reaches the PR even when GitHub
// fails to take it. The operator who commented "schemabot revert" without an
// apply ID, or for an apply that was already handled, is waiting for the PR to
// say so. A 503 on the post keeps the durable delivery retryable, and the next
// attempt posts the answer once and completes.
func TestControlCommandAnswerIsReDrivenWhenGitHubRefusesThePost(t *testing.T) {
	for name, tc := range controlAnswerCases() {
		t.Run(name, func(t *testing.T) {
			h, comments, posts := controlAnswerHandler(t, tc.applies, http.StatusServiceUnavailable, 1)

			retry, err := tc.run(t.Context(), h, controlAnswerResult(tc, true))

			require.Error(t, err)
			assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			assert.Empty(t, comments)

			retry, err = tc.run(t.Context(), h, controlAnswerResult(tc, true))

			require.NoError(t, err)
			assert.False(t, retry, "the answer landed, so the delivery is done")
			body := requireComment(t, comments, name+" re-driven answer")
			assert.Contains(t, body, tc.comment)
			assert.Empty(t, comments, "the answer is posted once")
			assert.EqualValues(t, 2, posts.Load())
		})
	}
}

// Nothing re-drives a command run synchronously, so a failed answer post is
// logged and the command still ends.
func TestControlCommandAnswerSynchronousPostFailureIsNotRetried(t *testing.T) {
	for name, tc := range controlAnswerCases() {
		t.Run(name, func(t *testing.T) {
			h, comments, posts := controlAnswerHandler(t, tc.applies, http.StatusServiceUnavailable, 1)

			retry, err := tc.run(t.Context(), h, controlAnswerResult(tc, false))

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Empty(t, comments)
			assert.EqualValues(t, 1, posts.Load())
		})
	}
}

// refusingWrites stands in for GitHub for a repository that is listen-only:
// every write is refused the way the client's own transport refuses it.
type refusingWrites struct {
	writes *atomic.Int32
}

func (r refusingWrites) RoundTrip(req *http.Request) (*http.Response, error) {
	r.writes.Add(1)
	return nil, fmt.Errorf("%s %s for octocat/hello-world: %w", req.Method, req.URL.Path, ghclient.ErrListenOnlyRepository)
}

// SchemaBot never writes to a listen-only repository, so an answer it cannot
// post there is complete: the delivery ends and is not re-driven.
func TestControlCommandAnswerOnListenOnlyRepositoryIsTerminal(t *testing.T) {
	for name, tc := range controlAnswerCases() {
		t.Run(name, func(t *testing.T) {
			var writes atomic.Int32
			client := newGitHubClient(t, gh.WithTransport(refusingWrites{writes: &writes}), gh.WithURLs(new("http://127.0.0.1:0/"), nil))
			h := unlockTestHandler(t, &planControlStorage{applies: tc.applies}, ghclient.NewInstallationClient(client, testLogger()))

			retry, err := tc.run(t.Context(), h, controlAnswerResult(tc, true))

			require.NoError(t, err)
			assert.False(t, retry, "a repository SchemaBot does not write to must not be re-driven")
			assert.EqualValues(t, 1, writes.Load(), "the answer was attempted once")
		})
	}
}

// An answer GitHub rejects outright is rejected the same way on every attempt,
// so the durable core ends the command instead of asking for a re-drive.
func TestControlCommandAnswerRejectedPostIsTerminal(t *testing.T) {
	tc := controlAnswerCases()[action.Revert+" without an apply ID"]
	for _, status := range []int{http.StatusForbidden, http.StatusUnprocessableEntity} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			h, comments, posts := controlAnswerHandler(t, tc.applies, status, 1)

			retry, err := tc.run(t.Context(), h, controlAnswerResult(tc, true))

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Empty(t, comments)
			assert.EqualValues(t, 1, posts.Load())
		})
	}
}
