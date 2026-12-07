package webhook

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// controlCommandCores runs each PR control command's core on apply-123 for
// octocat/hello-world#1, the way a durable issue_comment driver would.
func controlCommandCores() map[string]func(ctx context.Context, h *Handler, requestedBy string, r CommandResult) (bool, error) {
	const repo, pr, installation = "octocat/hello-world", 1, int64(12345)
	return map[string]func(ctx context.Context, h *Handler, requestedBy string, r CommandResult) (bool, error){
		action.Stop: func(ctx context.Context, h *Handler, requestedBy string, r CommandResult) (bool, error) {
			return h.stopCommandCore(ctx, repo, pr, installation, requestedBy, r)
		},
		action.Cancel: func(ctx context.Context, h *Handler, requestedBy string, r CommandResult) (bool, error) {
			return h.cancelCommandCore(ctx, repo, pr, installation, requestedBy, r)
		},
		action.Start: func(ctx context.Context, h *Handler, requestedBy string, r CommandResult) (bool, error) {
			return h.startCommandCore(ctx, repo, pr, installation, requestedBy, r)
		},
		action.Release: func(ctx context.Context, h *Handler, requestedBy string, r CommandResult) (bool, error) {
			return h.releaseCommandCore(ctx, repo, pr, installation, requestedBy, r)
		},
		action.Cutover: func(ctx context.Context, h *Handler, requestedBy string, r CommandResult) (bool, error) {
			return h.cutoverCommandCore(ctx, repo, pr, installation, requestedBy, r)
		},
		action.SkipRevert: func(ctx context.Context, h *Handler, requestedBy string, r CommandResult) (bool, error) {
			return h.skipRevertCommandCore(ctx, repo, pr, installation, requestedBy, r)
		},
		action.Revert: func(ctx context.Context, h *Handler, requestedBy string, r CommandResult) (bool, error) {
			return h.revertCommandCore(ctx, repo, pr, installation, requestedBy, r)
		},
	}
}

// durableControlCommandResult is planControlCommandResult as the durable
// driver passes it: retryable failures post no comment, because the driver
// posts one answer if every attempt fails, and the command carries the time
// its comment was posted.
func durableControlCommandResult() CommandResult {
	result := planControlCommandResult()
	result.SuppressRetryComments = true
	result.RequestedAt = time.Now().Add(-time.Minute)
	return result
}

// A control command whose apply cannot be read, or whose operation fails
// inside SchemaBot, could succeed on a later attempt, so every core reports
// it as retryable with the cause. Run synchronously it tells the PR; run by
// the durable driver it stays silent, leaving the driver to post one answer.
func TestControlCommandCoreTransientFailuresAreRetryable(t *testing.T) {
	failures := map[string]struct {
		applies func() storage.ApplyStore
		comment func(command string) string
	}{
		"apply read fails": {
			applies: func() storage.ApplyStore {
				return &planControlApplyStore{err: errors.New(rawInfrastructureError)}
			},
			comment: func(command string) string {
				return "SchemaBot could not look up apply `apply-123`, so the " + command + " command did not run."
			},
		},
		"operation fails inside SchemaBot": {
			applies: func() storage.ApplyStore {
				return &controlOperationApplyStore{
					apply:   controlOperationTestApply(storage.EngineSpirit),
					loadErr: errors.New(rawInfrastructureError),
				}
			},
			comment: controlFailureLine,
		},
	}
	for command, run := range controlCommandCores() {
		for name, failure := range failures {
			t.Run(command+"/"+name+"/synchronous", func(t *testing.T) {
				client, mux := setupGitHubServer(t)
				comments := recordComments(t, mux)
				h := unlockTestHandler(t, &planControlStorage{applies: failure.applies()}, ghclient.NewInstallationClient(client, testLogger()))

				retry, err := run(t.Context(), h, "testuser", planControlCommandResult())

				require.Error(t, err)
				assert.Contains(t, err.Error(), rawInfrastructureError, "the cause stays on the error for the delivery's triage trail")
				assert.True(t, retry, "a failure a later attempt could clear must stay retryable")
				body := requireComment(t, comments, command+" retryable failure comment")
				assert.Contains(t, body, failure.comment(command))
				requireNoInfrastructureDetail(t, body)
			})
			t.Run(command+"/"+name+"/durable", func(t *testing.T) {
				client, mux := setupGitHubServer(t)
				comments := recordComments(t, mux)
				h := unlockTestHandler(t, &planControlStorage{applies: failure.applies()}, ghclient.NewInstallationClient(client, testLogger()))

				retry, err := run(t.Context(), h, "testuser", durableControlCommandResult())

				require.Error(t, err)
				assert.True(t, retry, "a failure a later attempt could clear must stay retryable")
				assert.Empty(t, comments, "the durable driver posts the answer once retries run out")
			})
		}
	}
}

// An apply that is not stored, or one with no deployment recorded, gives the
// same answer on every attempt, so every core reports it as the command's
// answer and posts it even under the durable driver.
func TestControlCommandCoreDeterministicAnswersAreTerminal(t *testing.T) {
	noDeployment := controlOperationTestApply(storage.EngineSpirit)
	noDeployment.Deployment = ""
	answers := map[string]struct {
		applies storage.ApplyStore
		comment string
	}{
		"apply not found": {
			applies: &planControlApplyStore{},
			comment: "Apply not found: apply-123",
		},
		"apply has no deployment": {
			applies: &controlOperationApplyStore{apply: noDeployment},
			comment: "because SchemaBot has no deployment recorded for it, so nothing was changed.",
		},
	}
	for command, run := range controlCommandCores() {
		for name, answer := range answers {
			t.Run(command+"/"+name, func(t *testing.T) {
				client, mux := setupGitHubServer(t)
				comments := recordComments(t, mux)
				h := unlockTestHandler(t, &planControlStorage{applies: answer.applies}, ghclient.NewInstallationClient(client, testLogger()))

				retry, err := run(t.Context(), h, "testuser", durableControlCommandResult())

				require.NoError(t, err)
				assert.False(t, retry, "a deterministic answer must not be re-driven")
				body := requireComment(t, comments, command+" terminal answer comment")
				assert.Contains(t, body, answer.comment)
			})
		}
	}
}

// A refusal the operation words itself, such as stop on an engine that cannot
// stop, is the command's answer: it is posted under the durable driver too,
// and the delivery is not re-driven.
func TestControlCommandCoreAuthoredRefusalIsTerminal(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	st := &planControlStorage{applies: &controlOperationApplyStore{apply: controlOperationTestApply(storage.EnginePlanetScale)}}
	h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
	h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})

	retry, err := h.stopCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", durableControlCommandResult())

	require.NoError(t, err)
	assert.False(t, retry, "a refusal the requester can act on must not be re-driven")
	body := requireComment(t, comments, "stop refusal comment")
	assert.Contains(t, body, "stop is not supported for this schema change; use cancel to permanently cancel it")
}

// Once the operation has returned without an error it has been decided, and a
// re-drive would run it a second time. Whether it answered with nothing,
// rejected the command or accepted it, the shared lifecycle reports no retry,
// even under the durable driver; only the rejection and the empty answer
// post, because an accepted command's core posts its own acknowledgement.
func TestRunControlCommandNeverRetriesADecidedOperation(t *testing.T) {
	tests := []struct {
		name     string
		response *apitypes.StopResponse
		accepted bool
		comment  string
	}{
		{name: "no response", comment: "SchemaBot accepted the stop command but returned no response"},
		{name: "not accepted", response: &apitypes.StopResponse{ErrorMessage: "apply is already stopping"}, comment: "apply is already stopping"},
		{name: "accepted", response: &apitypes.StopResponse{Accepted: true}, accepted: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			st := &planControlStorage{applies: &planControlApplyStore{apply: controlOperationTestApply(storage.EngineSpirit)}}
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
			calls := 0

			outcome := runControlCommand(h, t.Context(), "octocat/hello-world", 1, 12345, "testuser", durableControlCommandResult(), action.Stop,
				func(context.Context, apitypes.ControlRequest) (*apitypes.StopResponse, error) {
					calls++
					return tt.response, nil
				},
				func(r *apitypes.StopResponse) bool { return r.Accepted },
				func(r *apitypes.StopResponse) string { return r.ErrorMessage })

			require.Equal(t, 1, calls, "the operation must have run")
			require.NoError(t, outcome.err)
			assert.False(t, outcome.retry, "a decided operation must not be re-driven")
			if tt.accepted {
				assert.Same(t, tt.response, outcome.resp, "an accepted command hands its response to the core")
				assert.Empty(t, comments)
				return
			}
			assert.Nil(t, outcome.resp)
			body := requireComment(t, comments, "decided operation comment")
			assert.Contains(t, body, tt.comment)
		})
	}
}

// The authorization gate fails closed on every path. A gate that could not
// evaluate its inputs, or whose client could not be created, may authorize
// cleanly on a later attempt, so the core reports it as retryable. A block on
// the merits is the command's answer. A GitHub App resolution failure
// reproduces on every attempt and leaves no client to post with, so the core
// returns it without asking for a re-drive.
func TestControlCommandCoreAuthorizationDispositions(t *testing.T) {
	adminTeamConfig := func() *api.ServerConfig {
		return actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
			cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
		})
	}
	orders := func() storage.Storage {
		return &planControlStorage{applies: &planControlApplyStore{apply: controlOperationTestApply(storage.EngineSpirit)}}
	}

	t.Run("an evaluation failure is retryable and silent under the durable driver", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		handleTeamMembers(t, mux, "octocat", "schema-admins", http.StatusForbidden)
		h := actorAuthStorageTestHandler(adminTeamConfig(), orders(), ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.stopCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "mona", durableControlCommandResult())

		require.Error(t, err)
		assert.True(t, retry, "an unevaluable authorization gate fails closed for this delivery but stays retryable")
		assert.Empty(t, comments, "the durable driver posts the answer once retries run out")
	})

	t.Run("an evaluation failure run synchronously tells the PR", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		handleTeamMembers(t, mux, "octocat", "schema-admins", http.StatusForbidden)
		h := actorAuthStorageTestHandler(adminTeamConfig(), orders(), ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.stopCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "mona", planControlCommandResult())

		require.Error(t, err)
		assert.True(t, retry)
		body := requireComment(t, comments, "authorization failure comment")
		assert.Contains(t, body, "SchemaBot Authorization Check Failed")
	})

	t.Run("a block on the merits is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		handleTeamMembers(t, mux, "octocat", "schema-admins", http.StatusOK, "hubot")
		h := actorAuthStorageTestHandler(adminTeamConfig(), orders(), ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.stopCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "mona", durableControlCommandResult())

		require.NoError(t, err)
		assert.False(t, retry, "an authorization block on the merits must not be re-driven")
		body := requireComment(t, comments, "authorization block comment")
		assert.Contains(t, body, "@mona")
	})

	t.Run("a transient client creation failure is retryable", func(t *testing.T) {
		h := actorAuthClientSetTestHandler(t, orders(), ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{
			forInstallationErr: errors.New("installation token unavailable"),
		}))

		retry, err := h.stopCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", durableControlCommandResult())

		require.Error(t, err)
		assert.NotErrorIs(t, err, errGitHubAppResolution)
		assert.True(t, retry, "a transient authorization client-creation failure must stay retryable")
	})

	t.Run("an App resolution failure is recorded without a re-drive", func(t *testing.T) {
		h := actorAuthClientSetTestHandler(t, orders(), ghclient.NewSingleClientSet("unrelated-app", &fakeClientFactory{}))

		retry, err := h.stopCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", durableControlCommandResult())

		require.Error(t, err)
		assert.ErrorIs(t, err, errGitHubAppResolution)
		assert.False(t, retry, "a deterministic GitHub App resolution failure must not be re-driven")
	})
}

// A freeze refusal is the command's answer and is posted under the durable
// driver too. A freeze check that could not decide may decide on a later
// attempt, so it is retryable and its comment is withheld under the durable
// driver. A start refused because a stop was sent after it is answered once
// from the apply as it stands, and never retried.
func TestControlCommandChangeGateErrorDispositions(t *testing.T) {
	refused := &api.ChangeGateRefusedError{
		Environment: "staging",
		Blockers:    []apitypes.ChangeGateBlocker{{Gate: "freeze", ID: "frz-1", Reason: "release week"}},
	}
	unavailable := &api.ChangeGateUnavailableError{Gate: "freeze", Err: errors.New(rawInfrastructureError)}
	stopped := durableStartTestApply(state.Apply.Stopped)
	cases := map[string]struct {
		err       error
		result    CommandResult
		apply     *storage.Apply
		wantRetry bool
		comment   string
	}{
		"a start sent before a later stop is answered from the apply and not retried": {
			err: startRefusedByALaterStop(t, stopped), result: durableControlCommandResult(), apply: stopped,
			comment: "A stop sent after this start keeps apply `apply-123` stopped. To resume it, comment `schemabot start apply-123 -e staging` again.",
		},
		"a freeze refusal is terminal": {
			err: refused, result: durableControlCommandResult(), comment: "frz-1",
		},
		"an undecided freeze check is retryable and silent under the durable driver": {
			err: unavailable, result: durableControlCommandResult(), wantRetry: true,
		},
		"an undecided freeze check run synchronously tells the PR": {
			err: unavailable, result: planControlCommandResult(), wantRetry: true, comment: unavailable.UserMessage(),
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			h := unlockTestHandler(t, &planControlStorage{applies: &planControlApplyStore{apply: tc.apply}}, ghclient.NewInstallationClient(client, testLogger()))

			retry, err := h.answerControlExecuteError(t.Context(), "octocat/hello-world", 1, 12345, "testuser", tc.result, action.Start, tc.err)

			assert.Equal(t, tc.wantRetry, retry)
			if tc.wantRetry {
				require.Error(t, err)
				assert.ErrorIs(t, err, tc.err)
			} else {
				require.NoError(t, err)
			}
			if tc.comment == "" {
				assert.Empty(t, comments)
				return
			}
			body := requireComment(t, comments, "change gate comment")
			assert.Contains(t, body, tc.comment)
			requireNoInfrastructureDetail(t, body)
		})
	}
}

// startRefusedByALaterStop is the error the start intake returns for a start
// of apply sent before the apply's latest stop.
func startRefusedByALaterStop(t *testing.T, apply *storage.Apply) error {
	t.Helper()
	sentAt := time.Date(2026, 1, 15, 14, 30, 0, 0, time.UTC)
	stopMetadata, _, err := storage.WithStopSentAt(nil, sentAt.Add(time.Minute))
	require.NoError(t, err)
	st := &durableWebhookTestStorage{
		applies: &planControlApplyStore{apply: apply},
		controls: &durableStartControlStore{stop: &storage.ApplyControlRequest{
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationStop,
			Status:      storage.ControlRequestCompleted,
			RequestedBy: "cli:alice",
			Metadata:    stopMetadata,
		}},
	}
	service := api.New(st, &api.ServerConfig{}, nil, testLogger())
	service.RegisterTernClient(api.DefaultDeployment, apply.Environment, &controlStubTernClient{})
	_, err = service.ExecuteStart(t.Context(), apitypes.ControlRequest{
		ApplyID: apply.ApplyIdentifier, Environment: apply.Environment, Caller: "github:testuser", SentAt: sentAt,
	})
	require.Error(t, err)
	require.Equal(t, apitypes.ErrCodeStoppedAfterStart, api.ControlOperationErrorCode(err), "start refused with %v", err)
	return err
}
