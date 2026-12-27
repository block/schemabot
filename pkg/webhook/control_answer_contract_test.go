package webhook

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"strings"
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
	// controls, when set, is the control request store the service reads.
	controls storage.ControlRequestStore
	result   func(CommandResult) CommandResult
	run      func(ctx context.Context, h *Handler, result CommandResult) (bool, error)
	comment  string
	// serviceRecorded marks an answer built from an outcome the service
	// recorded under the command's ID, which a re-drive reads again, so the
	// answer itself is not recorded on the delivery.
	serviceRecorded bool
}

// controlAnswerCases lists every answer a control command core ends with when
// the command cannot go ahead: the apply it names cannot be used, the
// operation refuses it, or SchemaBot reports that the command already ran.
func controlAnswerCases(t *testing.T) map[string]controlAnswerCase {
	const repo, pr, installation = "octocat/hello-world", 1, int64(12345)
	revertWindow := controlOperationTestApply(storage.EngineSpirit)
	revertWindow.State = state.Apply.RevertWindow
	found := &planControlApplyStore{apply: controlOperationTestApply(storage.EngineSpirit)}
	stopped := durableStartTestApply(state.Apply.Stopped)
	laterStop := startRefusedByALaterStop(t, stopped)
	startedApply := commandIDTestApply()
	startedApply.State = state.Apply.Running
	cases := map[string]controlAnswerCase{
		"start whose checkpoint expired": {
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				return h.answerControlExecuteError(ctx, repo, pr, installation, "testuser", result, action.Start, &api.CheckpointExpiredError{})
			},
			comment: "Start a new apply with",
		},
		"start refused by a stop sent after it": {
			applies: &planControlApplyStore{apply: stopped},
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				return h.answerControlExecuteError(ctx, repo, pr, installation, "testuser", result, action.Start, laterStop)
			},
			comment: "A stop sent after this start keeps apply `apply-123` stopped.",
		},
		"start that already ran, through its core": {
			applies: &planControlApplyStore{apply: startedApply},
			controls: &durableStartControlStore{start: &storage.ApplyControlRequest{
				ApplyID:     startedApply.ID,
				Operation:   storage.ControlOperationStart,
				Status:      storage.ControlRequestCompleted,
				RequestedBy: formatGitHubCaller("testuser", repo, pr),
				Metadata:    commandMetadata(t, storage.NewControlCommandID(startedApply.ID, 42), false),
			}},
			result: func(result CommandResult) CommandResult { result.CommentID = 42; return result },
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})
				return h.startCommandCore(ctx, repo, pr, installation, "testuser", result)
			},
			comment:         "SchemaBot already handled this start command. The schema change is now `running`",
			serviceRecorded: true,
		},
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
		"decided cancel was not accepted": {
			applies: found,
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				outcome := runControlCommand(h, ctx, repo, pr, installation, "testuser", result, action.Cancel,
					func(context.Context, apitypes.ControlRequest) (*apitypes.CancelResponse, error) {
						return &apitypes.CancelResponse{ErrorMessage: "apply cannot be cancelled while it is cutting over"}, nil
					},
					func(r *apitypes.CancelResponse) bool { return r.Accepted },
					func(r *apitypes.CancelResponse) string { return r.ErrorMessage })
				return outcome.retry, outcome.err
			},
			comment: "apply cannot be cancelled while it is cutting over",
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
			comment:         "SchemaBot already handled this start command.",
			serviceRecorded: true,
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
			comment:         "did not take effect. The schema change is still in its revert window. To try again, comment `schemabot revert apply-123 -e staging`.",
			serviceRecorded: true,
		},
	}
	maps.Copy(cases, alreadyHandledThroughCoreCases(t))
	maps.Copy(cases, everyCommandAnswerCases())
	return cases
}

// alreadyHandledThroughCoreCases are the release and cutover commands whose
// request the service already recorded under the comment's ID, run through
// their own cores.
func alreadyHandledThroughCoreCases(t *testing.T) map[string]controlAnswerCase {
	const repo, pr, installation = "octocat/hello-world", 1, int64(12345)
	cases := map[string]controlAnswerCase{}
	for command, fixture := range map[string]struct {
		operation storage.ControlOperation
		state     string
		core      func(h *Handler) issueCommentCommandCoreFunc
		comment   string
	}{
		action.Release: {
			operation: storage.ControlOperationRelease, state: state.Apply.Running,
			core:    func(h *Handler) issueCommentCommandCoreFunc { return h.releaseCommandCore },
			comment: "SchemaBot already handled this release command, and the rollout is released.",
		},
		action.Cutover: {
			operation: storage.ControlOperationCutover, state: state.Apply.Running,
			core:    func(h *Handler) issueCommentCommandCoreFunc { return h.cutoverCommandCore },
			comment: "SchemaBot already handled this cutover command, and the cutover ran.",
		},
	} {
		apply := commandIDTestApply()
		apply.State = fixture.state
		cases[command+" that already ran, through its core"] = controlAnswerCase{
			applies: &planControlApplyStore{apply: apply},
			controls: &settledControlStore{request: &storage.ApplyControlRequest{
				ApplyID:   apply.ID,
				Operation: fixture.operation,
				Status:    storage.ControlRequestCompleted,
				Metadata:  commandMetadata(t, storage.NewControlCommandID(apply.ID, 42), false),
			}},
			result: func(result CommandResult) CommandResult { result.CommentID = 42; return result },
			run: func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})
				return fixture.core(h)(ctx, repo, pr, installation, "testuser", result)
			},
			comment:         fixture.comment,
			serviceRecorded: true,
		}
	}
	return cases
}

// issueCommentCommandCoreFunc is the signature every control command core has.
type issueCommentCommandCoreFunc func(ctx context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error)

// settledControlStore serves one control request, for its own operation, that
// an earlier run of a PR command already settled.
type settledControlStore struct {
	storage.ControlRequestStore
	request *storage.ApplyControlRequest
}

func (s *settledControlStore) GetByOperation(_ context.Context, _ int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op != s.request.Operation {
		return nil, nil
	}
	return s.request, nil
}

func (s *settledControlStore) GetPending(context.Context, int64, storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	return nil, nil
}

func (s *settledControlStore) UpdateMetadata(ctx context.Context, _ int64, op storage.ControlOperation, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	if op != s.request.Operation {
		return false, nil
	}
	return updateServedRequestMetadata(ctx, s.request, update)
}

// everyCommandAnswerCases lists the answers every control command gives to the
// same input: an apply ID the comment left out, an apply this server does not
// store, an apply on another PR or in another environment, and an apply the
// operation refuses for good.
func everyCommandAnswerCases() map[string]controlAnswerCase {
	noDeployment := controlOperationTestApply(storage.EngineSpirit)
	noDeployment.Deployment = ""
	otherPR := controlOperationTestApply(storage.EngineSpirit)
	otherPR.PullRequest = 99
	otherEnvironment := controlOperationTestApply(storage.EngineSpirit)
	otherEnvironment.Environment = "production"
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
		cases[command+" for an apply on another PR"] = controlAnswerCase{applies: &planControlApplyStore{apply: otherPR}, run: run,
			comment: "Apply apply-123 is not associated with this PR"}
		cases[command+" for an apply in another environment"] = controlAnswerCase{applies: &planControlApplyStore{apply: otherEnvironment}, run: run,
			comment: "Apply apply-123 belongs to environment `production`, not `staging`"}
		cases[command+" for an apply with no deployment"] = controlAnswerCase{
			applies: &controlOperationApplyStore{apply: noDeployment},
			run:     run,
			comment: "because SchemaBot has no deployment recorded for it, so nothing was changed.",
		}
	}
	return cases
}

// controlAnswerStorage serves a case's apply and control request stores, and
// events as the webhook event store a durable answer is recorded in.
func controlAnswerStorage(tc controlAnswerCase, events storage.WebhookEventStore) storage.Storage {
	return &durableWebhookTestStorage{applies: tc.applies, controls: tc.controls, webhookEvents: events}
}

// controlAnswerHandler is a handler for a case whose repository's comment
// route answers the first failures posts with status, then takes them. posts
// counts every post, and events holds the answers recorded on the delivery.
func controlAnswerHandler(t *testing.T, tc controlAnswerCase, status, failures int) (h *Handler, comments chan string, posts *atomic.Int32, events *answerRecordingEvents) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	posts = &atomic.Int32{}
	comments = make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, status, failures))
	events = &answerRecordingEvents{}
	h = unlockTestHandler(t, controlAnswerStorage(tc, events), ghclient.NewInstallationClient(client, testLogger()))
	return h, comments, posts, events
}

// controlAnswerResult is the command result of a case: the durable driver's
// view of "schemabot <command> apply-123 -e staging", with the delivery it
// claimed, or the synchronous one.
func controlAnswerResult(tc controlAnswerCase, durable bool) CommandResult {
	result := planControlCommandResult()
	if durable {
		result = durableControlCommandResult()
		result.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
		result.DeliveryID = result.Delivery.DeliveryID
	}
	if tc.result != nil {
		result = tc.result(result)
	}
	return result
}

// reDrive runs a case's command as the durable driver runs the next attempt
// at the same delivery: through runDurableCommandCore, which posts an answer
// the earlier attempt recorded instead of running the command again.
func reDrive(ctx context.Context, h *Handler, tc controlAnswerCase, result CommandResult) (bool, error) {
	core := func(ctx context.Context, h *Handler, c durableCommand) (bool, error) { return tc.run(ctx, h, c.result) }
	return h.runDurableCommandCore(ctx, core, durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser", result: result})
}

// Every control command's terminal answer reaches the PR even when GitHub
// fails to take it. The operator who commented "schemabot revert" without an
// apply ID, or for an apply that was already handled, is waiting for the PR to
// say so. A 503 on the post keeps the durable delivery retryable, and the next
// attempt posts the answer once and completes. An answer the service did not
// record is recorded on the delivery before it is posted, and the next attempt
// posts that recorded answer.
func TestControlCommandAnswerIsReDrivenWhenGitHubRefusesThePost(t *testing.T) {
	for name, tc := range controlAnswerCases(t) {
		t.Run(name, func(t *testing.T) {
			h, comments, posts, events := controlAnswerHandler(t, tc, http.StatusServiceUnavailable, 1)
			result := controlAnswerResult(tc, true)

			retry, err := tc.run(t.Context(), h, result)

			require.Error(t, err)
			assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			assert.Empty(t, comments)

			retry, err = reDrive(t.Context(), h, tc, result)

			require.NoError(t, err)
			assert.False(t, retry, "the answer landed, so the delivery is done")
			body := requireComment(t, comments, name+" re-driven answer")
			assert.Contains(t, body, tc.comment)
			assert.Empty(t, comments, "the answer is posted once")
			assert.EqualValues(t, 2, posts.Load())
			if tc.serviceRecorded {
				assert.Empty(t, events.recorded, "an answer the service recorded is read again, not recorded on the delivery")
				return
			}
			if !strings.HasPrefix(body, "## Missing Apply ID") {
				assert.Contains(t, body, "**Environment**: `staging`", "the answer names the command's environment")
			}
			require.Len(t, events.recorded, 1, "the answer is recorded once, before its first post")
			assert.Equal(t, events.recorded[0], body, "the re-drive posts the recorded answer")
		})
	}
}

// A command the service declined without recording it is settled by the
// answer the first attempt decided. When that answer's post fails and the
// apply moves on before the re-drive, the re-drive posts the refusal and never
// runs the command: the operator was refused, and a cutover or revert they
// never saw refused must not run on its own minutes later.
func TestDeclinedControlCommandIsNotRunAgainOnReDrive(t *testing.T) {
	for _, command := range []string{action.Cutover, action.Revert} {
		t.Run(command, func(t *testing.T) {
			tc := controlAnswerCase{applies: &planControlApplyStore{apply: controlOperationTestApply(storage.EngineSpirit)}}
			var executions atomic.Int32
			tc.run = func(ctx context.Context, h *Handler, result CommandResult) (bool, error) {
				outcome := runControlCommand(h, ctx, "octocat/hello-world", 1, 12345, "testuser", result, command,
					func(context.Context, apitypes.ControlRequest) (*apitypes.ControlResponse, error) {
						if executions.Add(1) == 1 {
							return &apitypes.ControlResponse{ErrorMessage: "schema change is not ready for this command (current state: running)"}, nil
						}
						return &apitypes.ControlResponse{Accepted: true, Status: "accepted"}, nil
					},
					func(r *apitypes.ControlResponse) bool { return r.Accepted },
					func(r *apitypes.ControlResponse) string { return r.ErrorMessage })
				if outcome.resp != nil {
					return false, fmt.Errorf("the %s command ran", command)
				}
				return outcome.retry, outcome.err
			}
			h, comments, _, _ := controlAnswerHandler(t, tc, http.StatusServiceUnavailable, 1)
			result := controlAnswerResult(tc, true)

			retry, err := tc.run(t.Context(), h, result)
			require.ErrorIs(t, err, errAnswerNotPosted)
			require.True(t, retry)

			retry, err = reDrive(t.Context(), h, tc, result)

			require.NoError(t, err)
			assert.False(t, retry)
			assert.EqualValues(t, 1, executions.Load(), "the re-drive must not run the declined command again")
			body := requireComment(t, comments, "re-driven refusal")
			assert.Contains(t, body, "schema change is not ready for this command")
		})
	}
}

// Nothing re-drives a command run synchronously, so a failed answer post is
// logged and the command still ends.
func TestControlCommandAnswerSynchronousPostFailureIsNotRetried(t *testing.T) {
	for name, tc := range controlAnswerCases(t) {
		t.Run(name, func(t *testing.T) {
			h, comments, posts, _ := controlAnswerHandler(t, tc, http.StatusServiceUnavailable, 1)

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
	for name, tc := range controlAnswerCases(t) {
		t.Run(name, func(t *testing.T) {
			var writes atomic.Int32
			client := newGitHubClient(t, gh.WithTransport(refusingWrites{writes: &writes}), gh.WithURLs(new("http://127.0.0.1:0/"), nil))
			h := unlockTestHandler(t, controlAnswerStorage(tc, &answerRecordingEvents{}), ghclient.NewInstallationClient(client, testLogger()))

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
	tc := controlAnswerCases(t)[action.Revert+" without an apply ID"]
	for _, status := range []int{http.StatusForbidden, http.StatusUnprocessableEntity} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			h, comments, posts, _ := controlAnswerHandler(t, tc, status, 1)

			retry, err := tc.run(t.Context(), h, controlAnswerResult(tc, true))

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Empty(t, comments)
			assert.EqualValues(t, 1, posts.Load())
		})
	}
}
