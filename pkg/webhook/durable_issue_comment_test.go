package webhook

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// durableIssueCommentPayload renders an issue_comment created payload carrying
// the given PR comment body, mirroring what GitHub delivers for a user comment
// on a pull request.
func durableIssueCommentPayload(comment string) []byte {
	return durableIssueCommentPayloadOnPR(comment, 7)
}

// durableIssueCommentPayloadOnPR is durableIssueCommentPayload for PR pr.
func durableIssueCommentPayloadOnPR(comment string, pr int) []byte {
	return fmt.Appendf(nil, `{
		"action": "created",
		"issue": {"number": %d, "pull_request": {"url": "https://api.github.com/repos/octocat/hello-world/pulls/%d"}},
		"comment": {"id": 42, "body": %q, "user": {"login": "testuser", "type": "User"}},
		"repository": {"full_name": "octocat/hello-world"},
		"installation": {"id": 12345}
	}`, pr, pr, comment)
}

// newDurableIssueCommentEnqueueHandler builds a durable-dispatch handler whose
// GitHub client points at a permissive stub server, so the acknowledgment
// reaction the request path posts once the command is stored does not
// dereference a nil client.
func newDurableIssueCommentEnqueueHandler(t *testing.T, events storage.WebhookEventStore) *Handler {
	t.Helper()
	client, mux := setupGitHubServer(t)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	service := api.New(&durableWebhookTestStorage{webhookEvents: events}, &api.ServerConfig{}, nil, logger)
	return NewHandler(service, &fakeClientFactory{client: installClient}, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
}

// TestIssueCommentGateBlockParity pins the shared gate ladder reason by
// reason: every block reason has a row whose comment trips exactly that gate,
// so a reordering or a dropped gate fails a named row. The handler carries a
// tenanted, environment-restricted config so the routing and ownership gates
// — tenant addressing, tenant-target requirement, environment ownership — are
// reachable, not skipped behind a nil service. The test drives the ladder
// directly; the entry points' handling of each reason is exercised by the
// request-path and durable-driver tests.
func TestIssueCommentGateBlockParity(t *testing.T) {
	parser := NewCommandParser()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// A deployment that owns tenant "alpha" and environment "production" only,
	// with no aggregate role: unscoped work commands require a tenant target.
	h := &Handler{service: api.New(nil, &api.ServerConfig{
		Tenant:              "alpha",
		AllowedEnvironments: []string{"production"},
	}, nil, logger)}
	// An aggregate participant for the repo: unscoped work commands fan out
	// instead of requiring a tenant target.
	participant := &Handler{service: api.New(nil, &api.ServerConfig{
		Tenant:              "alpha",
		AllowedEnvironments: []string{"production"},
		Repos: map[string]api.RepoConfig{
			"octocat/hello-world": {Aggregate: &api.AggregateConfig{Role: api.AggregateRoleParticipant}},
		},
	}, nil, logger)}
	tests := []struct {
		name    string
		comment string
		handler *Handler
		want    issueCommentGateBlockReason
	}{
		{name: "apply passes", comment: "schemabot apply -e production -t alpha", want: issueCommentGatePass},
		{name: "apply-confirm passes", comment: "schemabot apply-confirm -e production -t alpha", want: issueCommentGatePass},
		{name: "unlock passes without environment", comment: "schemabot unlock -t alpha", want: issueCommentGatePass},
		{name: "unscoped apply fans out on a participant repo", comment: "schemabot apply -e production", handler: participant, want: issueCommentGatePass},
		{name: "invalid tenant", comment: "schemabot apply -e production -t", want: issueCommentGateInvalidTenant},
		{name: "tenant handled by another deployment", comment: "schemabot apply -e production -t other", want: issueCommentGateTenantNotOwned},
		{name: "tenant target required", comment: "schemabot apply -e production", want: issueCommentGateTenantRequired},
		{name: "invalid environment", comment: "schemabot apply -e production--yes -t alpha", want: issueCommentGateInvalidEnvironment},
		{name: "missing environment", comment: "schemabot apply -t alpha", want: issueCommentGateMissingEnvironment},
		{name: "environment handled by another instance", comment: "schemabot apply -e staging -t alpha", want: issueCommentGateEnvironmentNotOwned},
		{name: "rollback missing apply ID", comment: "schemabot rollback -e production -t alpha", want: issueCommentGateMissingApplyID},
		{name: "command not found", comment: "schemabot frobnicate", want: issueCommentGateCommandNotFound},
		{name: "unsupported auto-confirm", comment: "schemabot apply-confirm -e production -y -t alpha", want: issueCommentGateAutoConfirm},
		{name: "unsupported auto-confirm on apply", comment: "schemabot apply -e production --yes -t alpha", want: issueCommentGateAutoConfirm},
		{name: "rollback misplaced defer-cutover", comment: "schemabot rollback apply_123 -e production --defer-cutover -t alpha", want: issueCommentGateDeferCutover},
		{name: "unsupported database", comment: "schemabot stop -e production -d accounts -t alpha", want: issueCommentGateDatabase},
		{name: "unsupported target", comment: "schemabot apply-confirm -e production --target payments-002 -t alpha", want: issueCommentGateTarget},
		{name: "unsupported shard", comment: "schemabot apply-confirm -e production --shard=-80 -t alpha", want: issueCommentGateShard},
		{name: "shards pass on apply", comment: "schemabot apply -e production --shard=-80 --shard 80- -t alpha", want: issueCommentGatePass},
		{name: "shard-narrowed plan missing environment", comment: "schemabot plan --shard=-80 -t alpha", want: issueCommentGateMissingEnvironment},
		{name: "unsupported override", comment: `schemabot rollback apply_123 -e production --override "fix" -t alpha`, want: issueCommentGateOverride},
		{name: "override passes on apply", comment: `schemabot apply -e production --override "fix" -t alpha`, want: issueCommentGatePass},
		{name: "blank override reason", comment: `schemabot apply -e production --override "" -t alpha`, want: issueCommentGateOverrideReason},
		{name: "narrowed plan missing environment", comment: "schemabot plan --target payments-002 -t alpha", want: issueCommentGateMissingEnvironment},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := tt.handler
			if handler == nil {
				handler = h
			}
			result := parser.ParseCommand(tt.comment)
			reason := handler.issueCommentGateBlock("octocat/hello-world", result, parser, tt.comment)

			require.Equal(t, tt.want, reason)
		})
	}
}

// durableIssueCommentEvent returns a claimable issue_comment inbox row for a
// command comment, mirroring what the HTTP path enqueues. ReceivedAt is set
// the way the store populates it on insert, so drivers that bound their work
// to the delivery's receipt time see a realistic value.
func durableIssueCommentEvent(comment string) *storage.WebhookEvent {
	return &storage.WebhookEvent{
		Provider:    storage.ProviderGitHub,
		DeliveryID:  "delivery-issue-comment-1",
		Event:       "issue_comment",
		Action:      "created",
		Repository:  "octocat/hello-world",
		PullRequest: 7,
		TenantID:    "12345",
		Payload:     durableIssueCommentPayload(comment),
		ReceivedAt:  time.Now(),
	}
}

// With durable dispatch enabled, a durably dispatched command acks fast by
// persisting an inbox row rather than dispatching an in-process goroutine,
// so a deploy after the ACK cannot drop the acknowledged command. Every
// command the driver has a core for is queued here, so a command added to
// the driver's table without a case here fails.
func TestDurableIssueCommentCommandQueuesAndAcks(t *testing.T) {
	tests := []struct {
		name    string
		command string
		comment string
		message string
	}{
		{name: "apply", command: action.Apply, comment: "schemabot apply -e production", message: "apply queued"},
		{name: "apply-confirm", command: action.ApplyConfirm, comment: "schemabot apply-confirm -e production", message: "apply-confirm queued"},
		{name: "unlock", command: action.Unlock, comment: "schemabot unlock", message: "unlock queued"},
		{name: "rollback", command: action.Rollback, comment: "schemabot rollback apply_123 -e production", message: "rollback queued"},
		{name: "revert", command: action.Revert, comment: "schemabot revert apply_123 -e production", message: "revert queued"},
		{name: "skip-revert", command: action.SkipRevert, comment: "schemabot skip-revert apply_123 -e production", message: "skip-revert queued"},
		{name: "rollback-confirm", command: action.RollbackConfirm, comment: "schemabot rollback-confirm -e production", message: "rollback-confirm queued"},
		{name: "cutover", command: action.Cutover, comment: "schemabot cutover apply_123 -e production", message: "cutover queued"},
		{name: "start", command: action.Start, comment: "schemabot start apply_123 -e production", message: "start queued"},
		{name: "release", command: action.Release, comment: "schemabot release apply_123 -e production", message: "release queued"},
		{name: "freeze approve", command: action.Freeze, comment: "schemabot freeze approve ovr-1a2b3c", message: "freeze queued"},
	}
	tested := make([]string, 0, len(tests))
	for _, tt := range tests {
		tested = append(tested, tt.command)
	}
	require.ElementsMatch(t, slices.Collect(maps.Keys(durableIssueCommentCores)), tested,
		"every command the driver has a core for needs a case here")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			events := newRecordingWebhookEventStore()
			h := newDurableIssueCommentEnqueueHandler(t, events)

			req := buildWebhookRequest(t, webhookPayloadOpts{comment: tt.comment, isPR: true}, nil)
			req.Header.Set(headerDeliveryID, "delivery-issue-comment-1")
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)
			h.DrainInProcessWebhookWork(t.Context())

			require.Equal(t, http.StatusOK, rr.Code)
			require.JSONEq(t, fmt.Sprintf(`{"message":%q}`, tt.message), rr.Body.String())
			event, err := events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, "delivery-issue-comment-1")
			require.NoError(t, err)
			require.NotNil(t, event)
			require.Equal(t, "issue_comment", event.Event)
			require.Equal(t, "created", event.Action)
			require.Equal(t, "octocat/hello-world", event.Repository)
			require.Equal(t, 1, event.PullRequest)
			require.Equal(t, "12345", event.TenantID)
			require.NotEmpty(t, event.Payload)
		})
	}
}

// failingWebhookEventStore refuses every inbox write, as a database that is
// down does.
type failingWebhookEventStore struct {
	*recordingWebhookEventStore
}

func (s *failingWebhookEventStore) Create(context.Context, *storage.WebhookEvent) (bool, error) {
	return false, errors.New("inbox write refused")
}

// A durably dispatched command gets its eyes reaction only once the inbox
// holds it. When the write fails, GitHub is answered with an error so it
// redelivers the comment, and the PR shows no reaction on a command SchemaBot
// never stored.
func TestDurableIssueCommentIsAcknowledgedOnlyOnceStored(t *testing.T) {
	cases := map[string]struct {
		events        storage.WebhookEventStore
		wantStatus    int
		wantReactions int32
	}{
		"stored":             {events: newRecordingWebhookEventStore(), wantStatus: http.StatusOK, wantReactions: 1},
		"inbox write failed": {events: &failingWebhookEventStore{newRecordingWebhookEventStore()}, wantStatus: http.StatusInternalServerError, wantReactions: 0},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			var reactions atomic.Int32
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, _ *http.Request) {
				reactions.Add(1)
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{}`))
			})
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			service := api.New(&durableWebhookTestStorage{webhookEvents: tc.events}, &api.ServerConfig{}, nil, logger)
			installClient := ghclient.NewInstallationClient(client, testLogger())
			h := NewHandler(service, &fakeClientFactory{client: installClient}, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())

			req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot apply -e production", isPR: true}, nil)
			req.Header.Set(headerDeliveryID, "delivery-issue-comment-1")
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			h.DrainInProcessWebhookWork(t.Context())

			assert.Equal(t, tc.wantStatus, rr.Code)
			assert.Equal(t, tc.wantReactions, reactions.Load(), "eyes reactions posted")
		})
	}
}

// Every PR comment command is either durably dispatched through a driver core
// or deliberately handled in process, never neither: a command added to the
// parser without a route in either place fails here rather than in review.
func TestEveryCommentCommandHasOneDispatchRoute(t *testing.T) {
	inProcess := append([]string{action.Plan, action.Help, action.FixLint}, slices.Collect(maps.Keys(requestPathIssueCommentCores))...)
	for _, name := range CommandNames() {
		_, durable := durableIssueCommentCores[name]
		assert.NotEqual(t, durable, slices.Contains(inProcess, name),
			"command %q must be in exactly one of durableIssueCommentCores and the in-process list", name)
	}
	for _, name := range slices.Concat(slices.Collect(maps.Keys(durableIssueCommentCores)), inProcess) {
		assert.Contains(t, CommandNames(), name, "%q has a dispatch route, but the parser does not know it", name)
	}
}

func TestIssueCommentWebhookCanonicalizesRepository(t *testing.T) {
	events := newRecordingWebhookEventStore()
	h := newDurableIssueCommentEnqueueHandler(t, events)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e production", repo: "MixedCase/Sample-Repo",
		userLogin: "MixedCaseUser", isPR: true,
	}, nil)
	req.Header.Set(headerDeliveryID, "mixed-case-issue-comment")
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)
	h.DrainInProcessWebhookWork(t.Context())

	require.Equal(t, http.StatusOK, rr.Code)
	event, err := events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, "mixed-case-issue-comment")
	require.NoError(t, err)
	require.NotNil(t, event)
	assert.Equal(t, "mixedcase/sample-repo", event.Repository)
	assert.Equal(t, "mixedcase/sample-repo#1", fmt.Sprintf("%s#%d", event.Repository, event.PullRequest))

	var payload webhookPayload
	require.NoError(t, json.Unmarshal(event.Payload, &payload))
	require.NotNil(t, payload.Comment)
	require.NotNil(t, payload.Comment.User)
	assert.Equal(t, "MixedCaseUser", payload.Comment.User.Login)
	assert.Equal(t, "schemabot apply -e production", payload.Comment.Body)
}

// A redelivered apply command (same delivery GUID) is deduplicated to a single
// inbox row, so a GitHub redelivery cannot double-run the command.
func TestDurableIssueCommentDeduplicatesDelivery(t *testing.T) {
	events := newRecordingWebhookEventStore()
	h := newDurableIssueCommentEnqueueHandler(t, events)

	for range 2 {
		req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot apply -e production", isPR: true}, nil)
		req.Header.Set(headerDeliveryID, "delivery-issue-comment-1")
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
	}
	h.DrainInProcessWebhookWork(t.Context())

	events.mu.Lock()
	defer events.mu.Unlock()
	require.Len(t, events.events, 1)
}

// Commands without a durable driver keep their in-process dispatch even with
// durable dispatch enabled, so enabling the flag changes nothing for them.
func TestDurableIssueCommentOtherCommandsStayInProcess(t *testing.T) {
	events := newRecordingWebhookEventStore()
	h := newDurableIssueCommentEnqueueHandler(t, events)

	req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot stop -e production", isPR: true}, nil)
	req.Header.Set(headerDeliveryID, "delivery-issue-comment-1")
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)
	h.DrainInProcessWebhookWork(t.Context())

	require.Equal(t, http.StatusOK, rr.Code)
	require.JSONEq(t, `{"message":"stop started"}`, rr.Body.String())
	events.mu.Lock()
	defer events.mu.Unlock()
	require.Empty(t, events.events)
}

// A GitHub client failure while bootstrapping the command is retryable: the
// command was acknowledged, so it must be re-driven rather than dropped on a
// transient token or connectivity blip.
func TestDurableIssueCommentDriverRetriesBootstrapFailure(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot apply -e production"))
	factory := &fakeClientFactory{forInstallationErr: fmt.Errorf("installation token unavailable")}
	h := newDurableDriverHandler(t, store, nil, factory)

	before := time.Now()
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "bootstrap failure must stay retryable")
		require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
		require.Contains(t, failure.errMsg, "installation token unavailable")
	default:
		require.FailNow(t, "expected bootstrap failure to be marked failed")
	}
	require.Empty(t, store.completed)
}

// An inbox row whose payload no longer decodes is a corrupted or hand-crafted
// delivery: retrying cannot repair it, so the driver dead-letters it.
func TestDurableIssueCommentDriverFailsMalformedRowTerminally(t *testing.T) {
	event := durableIssueCommentEvent("schemabot apply -e production")
	event.Payload = []byte("{not json")
	store := newScriptedWebhookEventStore(event)
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{})

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failedPermanent:
		require.Contains(t, failure.errMsg, "decode durable issue_comment delivery")
	default:
		require.FailNow(t, "expected malformed issue_comment delivery to be dead-lettered")
	}
	require.Empty(t, store.failed, "a malformed row is deterministic and must not burn retry budget")
	require.Empty(t, store.completed)
}

// An inbox row with an unparseable tenant cannot resolve an installation, and
// driver work runs outside any HTTP request, so there is no out-of-band
// resolution to recover with: the driver dead-letters it.
func TestDurableIssueCommentDriverFailsUnparseableTenantTerminally(t *testing.T) {
	event := durableIssueCommentEvent("schemabot apply -e production")
	event.TenantID = "not-a-number"
	store := newScriptedWebhookEventStore(event)
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{})

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failedPermanent:
		require.Contains(t, failure.errMsg, "unparseable tenant ID")
	default:
		require.FailNow(t, "expected unparseable-tenant delivery to be dead-lettered")
	}
	require.Empty(t, store.failed, "an unparseable tenant is deterministic and must not burn retry budget")
	require.Empty(t, store.completed)
}

// Replayed or hand-crafted rows that the request path would never enqueue —
// a bot comment, a comment on an issue, or a command the gate rejects as
// malformed — complete as no-ops instead of running work fail-open.
func TestDurableIssueCommentDriverCompletesNonDispatchableRows(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
	}{
		{
			name: "bot comment",
			payload: []byte(`{
				"action": "created",
				"issue": {"number": 7, "pull_request": {"url": "https://api.github.com/repos/octocat/hello-world/pulls/7"}},
				"comment": {"id": 42, "body": "schemabot apply -e production", "user": {"login": "some-bot", "type": "Bot"}},
				"repository": {"full_name": "octocat/hello-world"},
				"installation": {"id": 12345}
			}`),
		},
		{
			name:    "not a PR comment",
			payload: []byte(`{"action": "created", "issue": {"number": 7}, "comment": {"id": 42, "body": "schemabot apply -e production", "user": {"login": "testuser", "type": "User"}}, "repository": {"full_name": "octocat/hello-world"}}`),
		},
		{
			name:    "apply missing environment flag",
			payload: durableIssueCommentPayload("schemabot apply"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := durableIssueCommentEvent("")
			event.Payload = tt.payload
			store := newScriptedWebhookEventStore(event)
			factory := &fakeClientFactory{forInstallationStarted: make(chan struct{})}
			h := newDurableDriverHandler(t, store, nil, factory)

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected non-dispatchable issue_comment delivery to be marked completed")
			}
			require.Empty(t, store.failed)
			select {
			case <-factory.forInstallationStarted:
				require.FailNow(t, "a non-dispatchable delivery must not create a GitHub client")
			default:
			}
		})
	}
}

// During a rolling deploy a newer release can queue a PR comment command this
// release does not drive: a command it has no core for, a verb it does not
// know, a flag it does not parse, or a flag it parses but does not support on
// that command. This release leaves the row for a pod that
// drives it instead of completing it unrun (AV-6). Within the uncharged window
// of receipt it is put back about a minute later without spending an attempt.
// Past that window, or with no receipt time, each claim spends an attempt, so a
// row no running release drives still ends; the final one ends it without a
// PR comment, because this release cannot name the command, and logs the
// delivery for an operator to redeliver.
func TestDurableIssueCommentDriverLeavesCommandsItDoesNotDriveForANewerRelease(t *testing.T) {
	comments := []struct {
		name    string
		comment string
	}{
		{name: "known command without a durable core", comment: "schemabot stop -e production"},
		{name: "unknown command", comment: "schemabot frobnicate -e staging"},
		{name: "unknown flag", comment: "schemabot apply -e staging --new-flag"},
		{name: "flag this release does not support on the command", comment: "schemabot apply-confirm -e staging --target payments-002"},
		{name: "auto-confirm this release does not support on the command", comment: "schemabot apply-confirm -e staging -y"},
	}
	const terminalMessage = "durable issue_comment delivery ended because no running release drove its command before its attempts ran out; the PR got no answer, so redeliver it from GitHub once a release that drives the command is running"
	claims := []struct {
		name         string
		receivedAgo  time.Duration
		zeroReceived bool
		priorClaims  int
		wantOutcome  string
	}{
		{name: "inside the uncharged window", priorClaims: 2, wantOutcome: "command_not_driven_deferred"},
		{name: "past the uncharged window", receivedAgo: unchargedRefusalWindow + time.Minute, priorClaims: 2, wantOutcome: "retrying"},
		{name: "without a receipt time", zeroReceived: true, priorClaims: 2, wantOutcome: "retrying"},
		{name: "final attempt past the uncharged window", receivedAgo: unchargedRefusalWindow + time.Minute, priorClaims: maxDurableWebhookAttempts - 1, wantOutcome: "failed"},
	}
	for _, c := range comments {
		for _, claim := range claims {
			t.Run(c.name+"/"+claim.name, func(t *testing.T) {
				reader := newDispatchMetricsReader(t)
				event := durableIssueCommentEvent(c.comment)
				event.ReceivedAt = time.Now().Add(-claim.receivedAgo)
				if claim.zeroReceived {
					event.ReceivedAt = time.Time{}
				}
				event.Attempts = claim.priorClaims
				store := newScriptedWebhookEventStore(event)
				factory := &fakeClientFactory{forInstallationStarted: make(chan struct{})}
				h := newDurableDriverHandler(t, store, nil, factory)
				var logs bytes.Buffer
				h.logger = slog.New(slog.NewJSONHandler(&logs, nil))
				h.durableWebhookRetryJitterOverride = func(time.Duration) time.Duration { return 0 }

				before := time.Now()
				require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))

				require.Empty(t, store.completed, "a command this release does not drive must not be completed unrun")
				require.Empty(t, store.failedPermanent)
				switch claim.wantOutcome {
				case "command_not_driven_deferred":
					require.Empty(t, store.failed, "the deferral must not spend an attempt")
					require.Len(t, store.failedUncharged, 1)
					failure := <-store.failedUncharged
					require.NotNil(t, failure.retryAfter)
					assert.WithinRange(t, *failure.retryAfter, before.Add(time.Minute), time.Now().Add(time.Minute))
					assert.Contains(t, failure.errMsg, errDurableCommandNotDriven.Error())
				case "retrying":
					require.Empty(t, store.failedUncharged, "past the uncharged window the claim spends an attempt")
					require.Len(t, store.failed, 1)
					failure := <-store.failed
					require.NotNil(t, failure.retryAfter, "an attempt remains, so the row is retried")
				case "failed":
					require.Empty(t, store.failedUncharged)
					require.Len(t, store.failed, 1)
					failure := <-store.failed
					require.Nil(t, failure.retryAfter, "the last attempt ends the row")
				}

				durationPoints := collectDispatchHistogramPoints(t, reader, "schemabot.webhook.dispatch_duration_seconds")
				require.Len(t, durationPoints, 1)
				assertStringAttr(t, durationPoints[0].Attributes, "outcome", claim.wantOutcome)

				var terminalLines int
				for line := range strings.Lines(logs.String()) {
					var entry map[string]any
					require.NoError(t, json.Unmarshal([]byte(line), &entry))
					if claim.wantOutcome == "command_not_driven_deferred" {
						assert.Equal(t, "INFO", entry["level"], "a deferral is expected during a rolling deploy, so it logs no warning: %v", entry["msg"])
					}
					if entry["msg"] != terminalMessage {
						continue
					}
					terminalLines++
					assert.Equal(t, "ERROR", entry["level"])
					assert.Equal(t, event.DeliveryID, entry["delivery_id"])
				}
				wantTerminalLines := 0
				if claim.wantOutcome == "failed" {
					wantTerminalLines = 1
				}
				assert.Equal(t, wantTerminalLines, terminalLines, "logs: %s", logs.String())
				select {
				case <-factory.forInstallationStarted:
					require.FailNow(t, "a command this release does not drive must not create a GitHub client")
				default:
				}
			})
		}
	}
}

// A delivery whose command this deployment does not route — a tenant target
// addressed to a sibling deployment, an unscoped command on a tenanted
// deployment, or an environment owned by another instance — completes as a
// no-op without creating a client. The request path routes these away before
// enqueueing, so a claimed row tripping one of the gates is a replayed or
// hand-crafted delivery, or one enqueued before a configuration change moved
// the ownership.
func TestDurableIssueCommentDriverCompletesUnroutedCommands(t *testing.T) {
	tests := []struct {
		name    string
		comment string
		config  *api.ServerConfig
	}{
		{
			name:    "tenant addressed to another deployment",
			comment: "schemabot apply -e production -t other",
			config:  &api.ServerConfig{Tenant: "mine"},
		},
		{
			name:    "unscoped command on a tenanted deployment",
			comment: "schemabot apply -e production",
			config:  &api.ServerConfig{Tenant: "mine"},
		},
		{
			name:    "environment owned by another instance",
			comment: "schemabot apply -e production",
			config:  &api.ServerConfig{AllowedEnvironments: []string{"staging"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newScriptedWebhookEventStore(durableIssueCommentEvent(tt.comment))
			factory := &fakeClientFactory{forInstallationStarted: make(chan struct{})}
			h := newDurableDriverHandler(t, store, tt.config, factory)

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected unrouted issue_comment delivery to be marked completed")
			}
			require.Empty(t, store.failed)
			select {
			case <-factory.forInstallationStarted:
				require.FailNow(t, "an unrouted delivery must not create a GitHub client")
			default:
			}
		})
	}
}

// An aggregate participant serves unscoped apply commands by fanning out onto
// the work it owns, so the driver's tenant-target gate must let the command
// through to the command core rather than completing it as a no-op.
func TestDurableIssueCommentDriverDispatchesParticipantFanOut(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot apply -e production"))
	config := &api.ServerConfig{
		Tenant: "mine",
		Repos: map[string]api.RepoConfig{
			"octocat/hello-world": {Aggregate: &api.AggregateConfig{Role: api.AggregateRoleParticipant}},
		},
	}
	factory := &fakeClientFactory{
		forInstallationStarted: make(chan struct{}),
		forInstallationErr:     fmt.Errorf("installation token unavailable"),
	}
	h := newDurableDriverHandler(t, store, config, factory)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-factory.forInstallationStarted:
	default:
		require.FailNow(t, "expected participant fan-out apply to reach the command core")
	}
	require.Empty(t, store.completed, "fan-out apply must dispatch, not complete as a no-op")
}

// A delivery for a repo this deployment does not manage completes as a no-op
// without creating a client — config can drop a repo between enqueue and
// drive, and the driver re-validates the allowlist fail-closed.
func TestDurableIssueCommentDriverCompletesUnregisteredRepo(t *testing.T) {
	reader := newDispatchMetricsReader(t)
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot apply -e production"))
	config := &api.ServerConfig{Repos: map[string]api.RepoConfig{"other/repo": {}}}
	factory := &fakeClientFactory{forInstallationStarted: make(chan struct{})}
	h := newDurableDriverHandler(t, store, config, factory)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected unregistered-repo issue_comment delivery to be marked completed")
	}
	require.Empty(t, store.failed)
	select {
	case <-factory.forInstallationStarted:
		require.FailNow(t, "unregistered repo must not create a GitHub client")
	default:
	}
	requireUnregisteredRepositoryCounted(t, reader, "issue_comment", "created")
}

// An apply command enqueued before its repository became listen-only completes
// as a no-op at drive time, without creating a client, so the apply never
// starts.
func TestDurableIssueCommentDriverCompletesListenOnlyRepo(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot apply -e production"))
	config := &api.ServerConfig{Repos: map[string]api.RepoConfig{"octocat/hello-world": {ListenOnly: true}}}
	factory := &fakeClientFactory{forInstallationStarted: make(chan struct{})}
	h := newDurableDriverHandler(t, store, config, factory)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected listen-only issue_comment delivery to be marked completed")
	}
	require.Empty(t, store.failed)
	select {
	case <-factory.forInstallationStarted:
		require.FailNow(t, "listen-only repo must not create a GitHub client")
	default:
	}
}

// durableIssueCommentCoreConfig returns a server config where the test repo is
// registered and the databases registry configures "orders" for production
// only, so an apply targeting another environment reaches the command core and
// draws a user-facing targeting rejection naming the database and environment.
func durableIssueCommentCoreConfig() *api.ServerConfig {
	return &api.ServerConfig{
		Repos: map[string]api.RepoConfig{"octocat/hello-world": {}},
		Databases: map[string]api.DatabaseConfig{
			"orders": {Environments: map[string]api.EnvironmentConfig{"production": {}}},
		},
	}
}

// newDurableIssueCommentCoreHarness builds a durable-driver handler whose stub
// GitHub server carries the routes the apply command core walks for the
// driver's PR — pull request, changed files, and a schemabot.yaml resolving to
// database "orders" — plus a recorder capturing posted PR comments. onComment,
// when non-nil, runs before each comment post is recorded.
func newDurableIssueCommentCoreHarness(t *testing.T, store storage.WebhookEventStore, cfg *api.ServerConfig, onComment func()) (*Handler, chan string) {
	t.Helper()
	st := &durableWebhookTestStorage{webhookEvents: store}
	return newDurableDriverHarness(t, st, cfg, func(mux *http.ServeMux, comments chan string) {
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/7", func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"head": map[string]any{"sha": "abc123", "ref": "feature-branch"},
				"base": map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
				"user": map[string]any{"login": "testuser"},
			}))
		})
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/7/files", func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode([]map[string]string{{
				"filename": "schemabot.yaml",
				"status":   "modified",
			}}))
		})
		mux.HandleFunc("GET /repos/octocat/hello-world/contents/schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(map[string]string{
				"type":     "file",
				"encoding": "base64",
				"content":  base64.StdEncoding.EncodeToString([]byte("database: orders\ntype: mysql\n")),
			}))
		})
		recorder := commentRecorder(t, comments)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", func(w http.ResponseWriter, r *http.Request) {
			if onComment != nil {
				onComment()
			}
			recorder(w, r)
		})
	})
}

// A routed apply command must reach the command core with the payload's
// environment and database threaded intact: the driver takes the enqueued row
// through config discovery to the core's user-facing answer — here a targeting
// rejection naming both the discovered database and the requested environment
// — and completes the delivery as the command's terminal answer.
func TestDurableIssueCommentDriverAnswersApplyThroughCore(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot apply -e staging"))
	h, comments := newDurableIssueCommentCoreHarness(t, store, durableIssueCommentCoreConfig(), nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the driven apply command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "environment-not-configured apply answer")
	require.Contains(t, body, "## ❌ Apply Failed")
	require.Contains(t, body, "database `orders` environment `staging` is not configured on this server")
}

// A routed apply-confirm command must reach its own core, not apply's: the
// driver takes the enqueued row to the apply-confirm answer, whose heading
// names apply-confirm, and completes the delivery.
func TestDurableIssueCommentDriverAnswersApplyConfirmThroughCore(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot apply-confirm -e staging"))
	h, comments := newDurableIssueCommentCoreHarness(t, store, durableIssueCommentCoreConfig(), nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the driven apply-confirm command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "environment-not-configured apply-confirm answer")
	require.Contains(t, body, "## ❌ Apply-confirm Failed")
	require.Contains(t, body, "database `orders` environment `staging` is not configured on this server")
}

// A routed unlock command must reach the command core through the driver: with
// no locks held by the PR, the core posts the no-locks answer — the command's
// terminal answer — and the delivery completes.
func TestDurableIssueCommentDriverAnswersUnlockThroughCore(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot unlock"))
	st := &durableWebhookTestStorage{webhookEvents: store, locks: &unlockTestLockStore{}, applies: &noActiveAppliesStore{}}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the driven unlock command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "no-locks unlock answer")
	require.Contains(t, body, "No Locks Found")
	require.Contains(t, body, "Nothing to unlock")
}

// A routed rollback command must reach the command core through the driver
// with the payload's apply ID threaded intact: an apply ID this deployment
// does not store draws the apply-not-found answer naming that ID — the
// command's terminal answer — and the delivery completes.
func TestDurableIssueCommentDriverAnswersRollbackThroughCore(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot rollback apply_a1b2c3 -e staging"))
	st := &durableWebhookTestStorage{webhookEvents: store, applies: &rollbackTestApplyStore{}}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the driven rollback command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "apply-not-found rollback answer")
	require.Contains(t, body, "Apply Not Found")
	require.Contains(t, body, "No apply found with ID `apply_a1b2c3`")
}

// A storage failure while looking up the apply to roll back is retryable: the
// rollback was acknowledged, so the driver re-drives it rather than dropping
// it on a transient storage blip, and the intermediate attempt stays silent.
func TestDurableIssueCommentDriverRetriesRollbackApplyLookupFailure(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot rollback apply_a1b2c3 -e staging"))
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		applies:       &rollbackTestApplyStore{err: errors.New("apply lookup failed")},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	before := time.Now()
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "apply lookup failure must stay retryable")
		require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
		require.Contains(t, failure.errMsg, "apply lookup failed")
		require.Contains(t, failure.errMsg, "apply_a1b2c3")
	default:
		require.FailNow(t, "expected rollback apply-lookup failure to be marked failed")
	}
	require.Empty(t, store.completed)
	require.Empty(t, comments, "an intermediate durable attempt must not post a retry comment")
}

// A routed cutover command reaches the command core through the driver with
// the payload's apply ID intact: an apply ID this deployment does not store
// draws the apply-not-found answer naming that ID, and the delivery completes.
func TestDurableIssueCommentDriverAnswersCutoverThroughCore(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot cutover apply_a1b2c3 -e staging"))
	st := &durableWebhookTestStorage{webhookEvents: store, applies: &planControlApplyStore{}}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the driven cutover command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "apply-not-found cutover answer")
	require.Contains(t, body, "Apply not found: apply_a1b2c3")
}

// A storage failure while looking up the apply to cut over is retryable: the
// cutover was acknowledged, so the driver re-drives it rather than dropping it
// on a transient storage blip, and the intermediate attempt stays silent.
func TestDurableIssueCommentDriverRetriesCutoverApplyLookupFailure(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot cutover apply_a1b2c3 -e staging"))
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		applies:       &planControlApplyStore{err: errors.New("apply lookup failed")},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	before := time.Now()
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "apply lookup failure must stay retryable")
		require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
		require.Contains(t, failure.errMsg, "apply lookup failed")
	default:
		require.FailNow(t, "expected cutover apply-lookup failure to be marked failed")
	}
	require.Empty(t, store.completed)
	require.Empty(t, comments, "an intermediate durable attempt must not post a retry comment")
}

// The driver re-drives a cutover delivery whose earlier attempt already ran
// the cutover but did not complete the delivery. The re-drive carries the same
// comment, so it is the same command and does not run the cutover again, and
// the delivery completes. When the earlier attempt's answer landed on the PR,
// that answer already says the cutover was accepted, which is how it ended, so
// the re-drive posts nothing. Otherwise it answers with how the first run
// ended.
func TestDurableIssueCommentDriverAnswersAReDrivenCutoverWithTheFirstRun(t *testing.T) {
	for _, acknowledged := range []bool{false, true} {
		t.Run(fmt.Sprintf("acknowledged=%t", acknowledged), func(t *testing.T) {
			store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot cutover apply-123 -e staging"))
			apply := commandIDTestApply()
			apply.PullRequest = 7
			apply.State = state.Apply.Completed
			st := &durableWebhookTestStorage{
				webhookEvents: store,
				applies:       &planControlApplyStore{apply: apply},
				controls: &settledCutoverControlStore{cutover: &storage.ApplyControlRequest{
					ApplyID:   apply.ID,
					Operation: storage.ControlOperationCutover,
					Status:    storage.ControlRequestCompleted,
					Metadata:  commandMetadata(t, storage.NewControlCommandID(apply.ID, 42), acknowledged),
				}},
			}
			h, comments := newDurableDriverHarness(t, st, nil, nil)
			h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected the re-driven cutover command to complete its delivery")
			}
			require.Empty(t, store.failed)
			if acknowledged {
				require.Empty(t, comments, "a re-drive whose accepted answer is already on the PR posts nothing")
				return
			}
			body := requireComment(t, comments, "cutover already handled answer")
			require.Contains(t, body, "## Cutover Already Handled")
			require.Contains(t, body, "SchemaBot already handled this cutover command, and the cutover ran. The schema change is now `completed`")
		})
	}
}

// The driver re-drives a cutover delivery whose earlier attempt recorded the
// cutover, which is still pending. The re-drive is the same command, so it
// records no second cutover and the delivery completes. When the earlier
// attempt's answer landed on the PR, the re-drive posts nothing more;
// otherwise it answers once and records that the answer landed.
func TestDurableIssueCommentDriverAnswersAReDrivenCutoverWhileItIsPending(t *testing.T) {
	for _, acknowledged := range []bool{false, true} {
		t.Run(fmt.Sprintf("acknowledged=%t", acknowledged), func(t *testing.T) {
			store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot cutover apply-123 -e staging"))
			apply := commandIDTestApply()
			apply.PullRequest = 7
			apply.State = state.Apply.WaitingForCutover
			commandID := storage.NewControlCommandID(apply.ID, 42)
			cutover := &storage.ApplyControlRequest{
				ApplyID:   apply.ID,
				Operation: storage.ControlOperationCutover,
				Status:    storage.ControlRequestPending,
				Metadata:  commandMetadata(t, commandID, acknowledged),
			}
			st := &durableWebhookTestStorage{
				webhookEvents: store,
				applies:       &planControlApplyStore{apply: apply},
				controls:      &settledCutoverControlStore{cutover: cutover},
			}
			h, comments := newDurableDriverHarness(t, st, nil, nil)
			h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected the re-driven cutover command to complete its delivery")
			}
			require.Empty(t, store.failed)
			if acknowledged {
				require.Empty(t, comments, "a re-drive whose answer is already on the PR posts nothing")
			} else {
				body := requireComment(t, comments, "cutover accepted answer")
				require.Contains(t, body, "Cutover")
				require.NotContains(t, body, "Already Handled")
				require.Empty(t, comments, "the re-drive must post only one answer")
			}
			assert.Equal(t, []string{commandID}, acknowledgedCommands(t, cutover))
		})
	}
}

// A routed release command reaches the command core through the driver with
// the payload's apply ID intact: an apply ID this deployment does not store
// draws the apply-not-found answer naming that ID, and the delivery completes.
func TestDurableIssueCommentDriverAnswersReleaseThroughCore(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot release apply_a1b2c3 -e staging"))
	st := &durableWebhookTestStorage{webhookEvents: store, applies: &planControlApplyStore{}}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the driven release command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "apply-not-found release answer")
	require.Contains(t, body, "Apply not found: apply_a1b2c3")
}

// A storage failure while looking up the apply to release is retryable: the
// release was acknowledged, so the driver re-drives it rather than dropping it
// on a transient storage blip, and the intermediate attempt stays silent.
func TestDurableIssueCommentDriverRetriesReleaseApplyLookupFailure(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot release apply_a1b2c3 -e staging"))
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		applies:       &planControlApplyStore{err: errors.New("apply lookup failed")},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	before := time.Now()
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "apply lookup failure must stay retryable")
		require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
		require.Contains(t, failure.errMsg, "apply lookup failed")
	default:
		require.FailNow(t, "expected release apply-lookup failure to be marked failed")
	}
	require.Empty(t, store.completed)
	require.Empty(t, comments, "an intermediate durable attempt must not post a retry comment")
}

// The driver re-drives a release delivery whose earlier attempt already
// released the rollout but did not complete the delivery. The re-drive carries
// the same comment, so it is the same command and does not release again, and
// the delivery completes. When the earlier attempt's answer landed on the PR,
// that answer already says the release was accepted, which is how it ended, so
// the re-drive posts nothing. Otherwise it answers with how the first run
// ended.
func TestDurableIssueCommentDriverAnswersAReDrivenReleaseWithTheFirstRun(t *testing.T) {
	for _, acknowledged := range []bool{false, true} {
		t.Run(fmt.Sprintf("acknowledged=%t", acknowledged), func(t *testing.T) {
			store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot release apply-123 -e staging"))
			apply := commandIDTestApply()
			apply.PullRequest = 7
			st := &durableWebhookTestStorage{
				webhookEvents: store,
				applies:       &planControlApplyStore{apply: apply},
				controls: &settledReleaseControlStore{release: &storage.ApplyControlRequest{
					ApplyID:   apply.ID,
					Operation: storage.ControlOperationRelease,
					Status:    storage.ControlRequestCompleted,
					Metadata:  commandMetadata(t, storage.NewControlCommandID(apply.ID, 42), acknowledged),
				}},
			}
			h, comments := newDurableDriverHarness(t, st, nil, nil)
			h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected the re-driven release command to complete its delivery")
			}
			require.Empty(t, store.failed)
			if acknowledged {
				require.Empty(t, comments, "a re-drive whose accepted answer is already on the PR posts nothing")
				return
			}
			body := requireComment(t, comments, "release already handled answer")
			require.Contains(t, body, "## Release Already Handled")
			require.Contains(t, body, "SchemaBot already handled this release command, and the rollout is released.")
		})
	}
}

// pendingReleaseRedrive drives a re-drive of release comment 42 under ctx
// while the release it recorded is pending without its answer recorded, with
// GitHub served by configureGitHub, and returns the release request.
func pendingReleaseRedrive(ctx context.Context, t *testing.T, metadata []byte, configureGitHub func(*http.ServeMux, chan string)) (*storage.ApplyControlRequest, chan string) {
	t.Helper()
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot release apply-123 -e staging"))
	apply := commandIDTestApply()
	apply.PullRequest = 7
	release := &storage.ApplyControlRequest{
		ApplyID:   apply.ID,
		Operation: storage.ControlOperationRelease,
		Status:    storage.ControlRequestPending,
		Metadata:  metadata,
	}
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		applies:       &planControlApplyStore{apply: apply},
		controls:      &settledReleaseControlStore{release: release},
		applyLogs:     &recordingApplyLogStore{},
	}
	h, comments := newDurableDriverHarness(t, st, nil, configureGitHub)
	h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})
	h.driveNextDurableWebhook(ctx, 0, "test-host/1/webhook-driver-0")
	return release, comments
}

// A re-drive whose answer fails to post records nothing, so the next re-drive
// answers the command. A re-drive whose run is cancelled once its answer has
// landed still records the answer, so the next re-drive posts nothing more.
func TestDurableReleaseReDriveRecordsItsAnswerOnlyOnceItLands(t *testing.T) {
	commandID := storage.NewControlCommandID(commandIDTestApply().ID, 42)
	t.Run("the post fails", func(t *testing.T) {
		posts := make(chan struct{}, 2)
		release, _ := pendingReleaseRedrive(t.Context(), t, commandMetadata(t, commandID, false), func(mux *http.ServeMux, _ chan string) {
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", func(w http.ResponseWriter, _ *http.Request) {
				posts <- struct{}{}
				w.WriteHeader(http.StatusInternalServerError)
			})
		})
		require.NotEmpty(t, posts, "the re-drive tried to answer")
		assert.Empty(t, acknowledgedCommands(t, release), "an answer that never landed is not recorded")
	})
	t.Run("the run is cancelled after the post", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release, comments := pendingReleaseRedrive(ctx, t, commandMetadata(t, commandID, false), func(mux *http.ServeMux, comments chan string) {
			record := commentRecorder(t, comments)
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", func(w http.ResponseWriter, r *http.Request) {
				record(w, r)
				cancel()
			})
		})
		body := requireComment(t, comments, "release already requested answer")
		require.Contains(t, body, "Release was already requested")
		assert.Equal(t, []string{commandID}, acknowledgedCommands(t, release), "an answer that landed is recorded although the run was cancelled")
	})
}

// A re-drive whose release request holds PR notice state SchemaBot cannot
// read answers the command once, since a second answer is better than none.
func TestDurableReleaseReDriveAnswersWhenItsNoticeStateIsUnreadable(t *testing.T) {
	metadata, err := storage.WithControlCommandID(nil, storage.NewControlCommandID(commandIDTestApply().ID, 42))
	require.NoError(t, err)
	fields := map[string]json.RawMessage{}
	require.NoError(t, json.Unmarshal(metadata, &fields))
	fields[prNoticeMetadataKey] = json.RawMessage(`"not a notice"`)
	metadata, err = json.Marshal(fields)
	require.NoError(t, err)

	_, comments := pendingReleaseRedrive(t.Context(), t, metadata, nil)

	body := requireComment(t, comments, "release already requested answer")
	require.Contains(t, body, "Release was already requested")
	require.Empty(t, comments, "the re-drive posts only one answer")
}

// recordingApplyLogStore keeps the apply logs a test's command appends.
type recordingApplyLogStore struct {
	storage.ApplyLogStore
	appended []*storage.ApplyLog
}

func (s *recordingApplyLogStore) Append(_ context.Context, log *storage.ApplyLog) error {
	s.appended = append(s.appended, log)
	return nil
}

// The driver re-drives a release delivery whose earlier attempt recorded the
// release, which stays pending as the rollout's latch until the apply
// settles. The re-drive is the same command, so it records no second release,
// and the delivery completes. When the earlier attempt's answer landed on the
// PR, the re-drive posts nothing more. When the earlier attempt stopped before
// its answer landed, the re-drive answers it once, as already requested, and
// records that the answer landed. The control store serves only the pending
// release, so a second request would fail the attempt.
func TestDurableIssueCommentDriverAnswersAReDrivenReleaseWhileItIsPending(t *testing.T) {
	for _, tt := range []struct {
		name         string
		acknowledged bool
	}{
		{name: "answer not yet on the PR", acknowledged: false},
		{name: "answer already on the PR", acknowledged: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot release apply-123 -e staging"))
			apply := commandIDTestApply()
			apply.PullRequest = 7
			commandID := storage.NewControlCommandID(apply.ID, 42)
			release := &storage.ApplyControlRequest{
				ApplyID:   apply.ID,
				Operation: storage.ControlOperationRelease,
				Status:    storage.ControlRequestPending,
				Metadata:  commandMetadata(t, commandID, tt.acknowledged),
			}
			logs := &recordingApplyLogStore{}
			st := &durableWebhookTestStorage{
				webhookEvents: store,
				applies:       &planControlApplyStore{apply: apply},
				controls:      &settledReleaseControlStore{release: release},
				applyLogs:     logs,
			}
			h, comments := newDurableDriverHarness(t, st, nil, nil)
			h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected the re-driven release command to complete its delivery")
			}
			require.Empty(t, store.failed)
			if tt.acknowledged {
				require.Empty(t, comments, "a re-drive whose answer is already on the PR posts nothing")
			} else {
				body := requireComment(t, comments, "release already requested answer")
				require.Contains(t, body, "Release was already requested")
				require.Empty(t, comments, "the re-drive must post only one answer")
			}
			assert.Equal(t, []string{commandID}, acknowledgedCommands(t, release))
			require.Len(t, logs.appended, 1)
			assert.Equal(t, "Release requested by user while release was already latched (caller: github:testuser@octocat/hello-world#7)", logs.appended[0].Message)
		})
	}
}

// newDurableFreezeApproveHarness is a durable driver whose freeze approvers
// are the octocat/freeze-approvers team, with testuser, who comments every
// durable test delivery, as its one member.
func newDurableFreezeApproveHarness(t *testing.T, events storage.WebhookEventStore, overrides storage.FreezeOverrideStore) (*Handler, chan string) {
	t.Helper()
	return newDurableFreezeApproveHarnessPosting(t, events, overrides, commentRecorder)
}

// newDurableFreezeApproveHarnessPosting is newDurableFreezeApproveHarness with
// the handler that serves the PR's comment posts chosen by the caller.
func newDurableFreezeApproveHarnessPosting(t *testing.T, events storage.WebhookEventStore, overrides storage.FreezeOverrideStore, postComment func(*testing.T, chan<- string) http.HandlerFunc) (*Handler, chan string) {
	t.Helper()
	st := &durableWebhookTestStorage{webhookEvents: events, overrides: overrides}
	h, comments := newDurableDriverHarness(t, st, nil, func(mux *http.ServeMux, comments chan string) {
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", postComment(t, comments))
		handleTeamMembers(t, mux, "octocat", "freeze-approvers", http.StatusOK, "testuser")
	})
	h.service.Config().Freeze.GitHubTeams = []string{"octocat/freeze-approvers"}
	return h, comments
}

// durableFreezeApproveTestRequest is an override request carol asked for on
// octocat/hello-world#7, the PR every durable test delivery comments on.
func durableFreezeApproveTestRequest() *storage.FreezeOverrideRequest {
	request := freezeApproveTestRequest()
	request.PullRequest = 7
	return request
}

// A freeze approve from an approver reaches the command core through the
// driver with the payload's override ID intact: the request is approved, the
// approval is announced on the PR, and the delivery completes.
func TestDurableIssueCommentDriverAnswersFreezeApproveThroughCore(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot freeze approve ovr-1a2b3c"))
	h, comments := newDurableFreezeApproveHarness(t, store, &freezeApproveOverrideStore{request: durableFreezeApproveTestRequest()})

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the driven freeze approve command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "freeze approve answer")
	require.Contains(t, body, "@testuser approved `ovr-1a2b3c`")
}

// A storage failure while approving the override request is retryable: the
// approval was acknowledged, so the driver re-drives it rather than dropping
// it on a transient storage blip, and the intermediate attempt stays silent.
func TestDurableIssueCommentDriverRetriesFreezeApproveStorageFailure(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot freeze approve ovr-1a2b3c"))
	h, comments := newDurableFreezeApproveHarness(t, store, &freezeApproveOverrideStore{
		request:    durableFreezeApproveTestRequest(),
		approveErr: errors.New(rawInfrastructureError),
	})

	before := time.Now()
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "an approval storage failure must stay retryable")
		require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
		require.Contains(t, failure.errMsg, "ovr-1a2b3c")
	default:
		require.FailNow(t, "expected the freeze approve storage failure to be marked failed")
	}
	require.Empty(t, store.completed)
	require.Empty(t, comments, "an intermediate durable attempt must not post a retry comment")
}

// The driver re-drives a freeze approve whose earlier attempt approved the
// request but did not complete the delivery. The approval is not recorded
// twice. When the approval on record is the commenter's own, the re-drive
// announces it, so the requester is told to re-run; when another approver's
// approval is on record, it is refused as already approved. Either way the
// delivery completes.
func TestDurableIssueCommentDriverAnswersAReDrivenFreezeApprove(t *testing.T) {
	tests := []struct {
		name       string
		approvedBy string
		want       string
		notWant    string
	}{
		{
			name:       "the commenter's own approval landed on an earlier attempt",
			approvedBy: "testuser",
			want:       "@testuser approved `ovr-1a2b3c`",
			notWant:    "Nothing was approved",
		},
		{
			name:       "another approver approved it first",
			approvedBy: "erin",
			want:       "⛔ Nothing was approved. Override request `ovr-1a2b3c` is already approved.",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := durableFreezeApproveTestRequest()
			approvedAt := time.Now().Add(-time.Minute)
			request.ApprovedBy = storage.GitHubIdentity(tc.approvedBy)
			request.ApprovedAt = &approvedAt
			request.ExpiresAt = time.Now().Add(time.Hour)
			store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot freeze approve ovr-1a2b3c"))
			h, comments := newDurableFreezeApproveHarness(t, store, &freezeApproveOverrideStore{
				request:    request,
				approveErr: storage.ErrFreezeOverrideAlreadyApproved,
			})

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected the re-driven freeze approve command to complete its delivery")
			}
			require.Empty(t, store.failed)
			body := requireComment(t, comments, "freeze approve answer")
			assert.Contains(t, body, tc.want)
			if tc.notWant != "" {
				assert.NotContains(t, body, tc.notWant)
			}
			assert.Empty(t, comments, "the answer must be the only comment")
		})
	}
}

// failingCommentPoster serves a PR's comment posts for a test: the first
// failures posts are answered with status and every later one is recorded.
// posts counts every post, whatever its answer.
func failingCommentPoster(t *testing.T, comments chan<- string, posts *atomic.Int32, status, failures int) http.HandlerFunc {
	t.Helper()
	record := commentRecorder(t, comments)
	return func(w http.ResponseWriter, r *http.Request) {
		if int(posts.Add(1)) <= failures {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, err := fmt.Fprint(w, `{"message":"post refused"}`)
			require.NoError(t, err)
			return
		}
		record(w, r)
	}
}

// A freeze approve whose answer GitHub refuses with a 503 is answered on the
// re-drive. The first attempt reaches the answer, GitHub fails to take it, and
// the delivery stays retryable instead of completing with nothing on the PR.
// The next attempt runs the command to the same answer, the PR gets it exactly
// once, and the delivery completes. This holds for a refusal and for an
// approval, which the re-drive announces rather than recording a second time.
func TestDurableIssueCommentDriverReDrivesAFreezeApproveAnswerGitHubRefused(t *testing.T) {
	alreadyApproved := durableFreezeApproveTestRequest()
	approvedAt := time.Now().Add(-time.Minute)
	alreadyApproved.ApprovedBy = storage.GitHubIdentity("erin")
	alreadyApproved.ApprovedAt = &approvedAt
	alreadyApproved.ExpiresAt = time.Now().Add(time.Hour)

	tests := []struct {
		name      string
		overrides storage.FreezeOverrideStore
		want      string
	}{
		{
			name:      "a refusal",
			overrides: &freezeApproveOverrideStore{request: alreadyApproved, approveErr: storage.ErrFreezeOverrideAlreadyApproved},
			want:      "⛔ Nothing was approved. Override request `ovr-1a2b3c` is already approved.",
		},
		{
			name:      "an approval",
			overrides: &freezeApproveOverrideStore{request: durableFreezeApproveTestRequest()},
			want:      "@testuser approved `ovr-1a2b3c`",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			first := durableIssueCommentEvent("schemabot freeze approve ovr-1a2b3c")
			redrive := *first
			redrive.Attempts = 1
			store := newScriptedWebhookEventStore(first, &redrive)
			var posts atomic.Int32
			h, comments := newDurableFreezeApproveHarnessPosting(t, store, tc.overrides, func(t *testing.T, comments chan<- string) http.HandlerFunc {
				return failingCommentPoster(t, comments, &posts, http.StatusServiceUnavailable, 1)
			})

			before := time.Now()
			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case failure := <-store.failed:
				require.NotNil(t, failure.retryAfter, "a command whose answer was not posted must stay retryable")
				require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
				require.Contains(t, failure.errMsg, errAnswerNotPosted.Error())
			default:
				require.FailNow(t, "expected the unposted freeze approve answer to be marked failed for retry")
			}
			require.Empty(t, store.completed, "the delivery must not complete with no answer on the PR")
			require.Empty(t, comments)
			require.EqualValues(t, 1, posts.Load())

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected the re-driven freeze approve command to complete its delivery")
			}
			require.Empty(t, store.failed)
			body := requireComment(t, comments, "re-driven freeze approve answer")
			assert.Contains(t, body, tc.want)
			assert.Empty(t, comments, "the answer must be posted exactly once")
			assert.EqualValues(t, 2, posts.Load())
		})
	}
}

// An earlier attempt at an apply delivery was refused by the environment order,
// recorded that refusal, and GitHub failed to take it. The re-drive posts the
// recorded refusal and completes without running the apply command, so a
// prior environment that has come clean since cannot let the apply go ahead.
// A 503 on the replayed post keeps the delivery retryable.
func TestDurableIssueCommentDriverPostsARecordedAnswerWithoutRunningTheCommand(t *testing.T) {
	const recorded = "⛔ Apply blocked: `staging` must succeed before `production`."
	for _, tc := range []struct {
		name      string
		failures  int
		wantRetry bool
	}{
		{name: "post lands"},
		{name: "GitHub answers 503", failures: 1, wantRetry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			redrive := durableIssueCommentEvent("schemabot apply -e production")
			redrive.Attempts = 1
			redrive.CommandAnswer = recorded
			store := newScriptedWebhookEventStore(redrive)
			var posts, prReads atomic.Int32
			h, comments := newDurableDriverHarness(t, &durableWebhookTestStorage{webhookEvents: store},
				&api.ServerConfig{AllowedEnvironments: []string{"staging", "production"}},
				func(mux *http.ServeMux, comments chan string) {
					mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments",
						failingCommentPoster(t, comments, &posts, http.StatusServiceUnavailable, tc.failures))
					mux.HandleFunc("GET /repos/octocat/hello-world/pulls/7", func(w http.ResponseWriter, _ *http.Request) {
						prReads.Add(1)
						w.WriteHeader(http.StatusInternalServerError)
					})
				})

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			assert.Zero(t, prReads.Load(), "the apply command does not run")
			assert.EqualValues(t, 1, posts.Load(), "only the recorded answer is posted")
			if tc.wantRetry {
				select {
				case failure := <-store.failed:
					require.NotNil(t, failure.retryAfter, "a recorded answer GitHub did not take stays retryable")
					require.Contains(t, failure.errMsg, errAnswerNotPosted.Error())
				default:
					require.FailNow(t, "expected the unposted recorded answer to be marked failed for retry")
				}
				assert.Empty(t, comments)
				return
			}
			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected the delivery to complete once the recorded answer posted")
			}
			assert.Equal(t, recorded, requireComment(t, comments, "recorded answer"))
		})
	}
}

// An answer GitHub rejects outright (the App may not write, the PR is gone, the
// comment is invalid) is rejected the same way on every attempt, so the
// delivery completes on that attempt instead of retrying to the end of its
// budget.
func TestDurableIssueCommentDriverCompletesWhenGitHubRejectsTheAnswer(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound, http.StatusUnprocessableEntity} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot freeze approve ovr-1a2b3c"))
			var posts atomic.Int32
			h, comments := newDurableFreezeApproveHarnessPosting(t,
				store, &freezeApproveOverrideStore{request: durableFreezeApproveTestRequest()},
				func(t *testing.T, comments chan<- string) http.HandlerFunc {
					return failingCommentPoster(t, comments, &posts, status, 1)
				})

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected a delivery whose answer GitHub rejects to complete")
			}
			require.Empty(t, store.failed)
			require.Empty(t, comments)
			assert.EqualValues(t, 1, posts.Load())
		})
	}
}

// When GitHub refuses the answer on every attempt, the last attempt ends the
// delivery without posting a failure comment: the command did not fail, and a
// generic failure comment would be refused the same way.
func TestDurableIssueCommentDriverFinalAttemptDoesNotReplaceAnUnpostedAnswer(t *testing.T) {
	event := durableIssueCommentEvent("schemabot freeze approve ovr-1a2b3c")
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	var posts atomic.Int32
	h, comments := newDurableFreezeApproveHarnessPosting(t,
		store, &freezeApproveOverrideStore{request: durableFreezeApproveTestRequest()},
		func(t *testing.T, comments chan<- string) http.HandlerFunc {
			return failingCommentPoster(t, comments, &posts, http.StatusServiceUnavailable, 100)
		})

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.Nil(t, failure.retryAfter, "the final attempt is terminal")
	default:
		require.FailNow(t, "expected the unposted answer to end the delivery as failed")
	}
	require.Empty(t, comments)
	assert.EqualValues(t, 1, posts.Load(), "no failure comment follows the answer GitHub refused")
}

// When the approver teams cannot be read on any attempt, the final durable
// answer names the check that failed, as the synchronous answer does, instead
// of the generic retry line, and carries no environment header.
func TestDurableFreezeApproveFinalAttemptNamesTheUnreadableApproverCheck(t *testing.T) {
	event := durableIssueCommentEvent("schemabot freeze approve ovr-1a2b3c")
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		overrides:     &freezeApproveOverrideStore{request: durableFreezeApproveTestRequest()},
	}
	h, comments := newDurableDriverHarness(t, st, &api.ServerConfig{AllowedEnvironments: []string{"staging", "production"}}, func(mux *http.ServeMux, comments chan string) {
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", commentRecorder(t, comments))
		handleTeamMembers(t, mux, "octocat", "freeze-approvers", http.StatusForbidden)
	})
	h.service.Config().Freeze.GitHubTeams = []string{"octocat/freeze-approvers"}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	failure := <-store.failed
	require.Nil(t, failure.retryAfter, "the final attempt is terminal")
	body := requireComment(t, comments, "terminal freeze approve answer")
	assert.Contains(t, body, "Nothing was approved. SchemaBot could not check whether @testuser is a freeze approver.")
	assert.NotContains(t, body, "Environments")
	assert.Empty(t, comments, "the final attempt must post only one answer")
}

// durableRevertWindowCommands are the two PR commands that act on an apply in
// its revert window, with the control each one records.
var durableRevertWindowCommands = []struct {
	name      string
	heading   string
	operation storage.ControlOperation
}{
	{name: "revert", heading: "## Revert Already Handled", operation: storage.ControlOperationRevert},
	{name: "skip-revert", heading: "## Skip-Revert Already Handled", operation: storage.ControlOperationSkipRevert},
}

// A routed revert or skip-revert command reaches the command core through the
// driver with the payload's apply ID intact: an apply ID this deployment does
// not store draws the apply-not-found answer naming that ID, and the delivery
// completes.
func TestDurableIssueCommentDriverAnswersRevertWindowCommandsThroughCore(t *testing.T) {
	for _, cmd := range durableRevertWindowCommands {
		t.Run(cmd.name, func(t *testing.T) {
			store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot " + cmd.name + " apply_a1b2c3 -e staging"))
			st := &durableWebhookTestStorage{webhookEvents: store, applies: &planControlApplyStore{}}
			h, comments := newDurableDriverHarness(t, st, nil, nil)

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected the driven "+cmd.name+" command to complete its delivery")
			}
			require.Empty(t, store.failed)
			body := requireComment(t, comments, "apply-not-found "+cmd.name+" answer")
			require.Contains(t, body, "Apply not found: apply_a1b2c3")
		})
	}
}

// A storage failure while looking up the apply to revert or to skip the revert
// for is retryable: the command was acknowledged, so the driver re-drives it
// rather than dropping it on a transient storage blip, and the intermediate
// attempt stays silent.
func TestDurableIssueCommentDriverRetriesRevertWindowApplyLookupFailure(t *testing.T) {
	for _, cmd := range durableRevertWindowCommands {
		t.Run(cmd.name, func(t *testing.T) {
			store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot " + cmd.name + " apply_a1b2c3 -e staging"))
			st := &durableWebhookTestStorage{
				webhookEvents: store,
				applies:       &planControlApplyStore{err: errors.New("apply lookup failed")},
			}
			h, comments := newDurableDriverHarness(t, st, nil, nil)

			before := time.Now()
			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case failure := <-store.failed:
				require.NotNil(t, failure.retryAfter, "apply lookup failure must stay retryable")
				require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
				require.Contains(t, failure.errMsg, "apply lookup failed")
				require.Contains(t, failure.errMsg, "apply_a1b2c3")
			default:
				require.FailNow(t, "expected "+cmd.name+" apply-lookup failure to be marked failed")
			}
			require.Empty(t, store.completed)
			require.Empty(t, comments, "an intermediate durable attempt must not post a retry comment")
		})
	}
}

// The driver re-drives a revert or skip-revert delivery whose earlier attempt
// already sent the control but did not complete the delivery, and the pod
// that ran it is gone. The re-drive carries the same comment, so it is the same
// command and does not send the control again, and the delivery completes.
// When the earlier attempt's answer landed on the PR, that answer already says
// the control was accepted, which is how it ended, so the re-drive posts
// nothing. Otherwise it answers with how the first run ended.
func TestDurableIssueCommentDriverAnswersAReDrivenRevertWindowCommandWithTheFirstRun(t *testing.T) {
	for _, cmd := range durableRevertWindowCommands {
		for _, acknowledged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/acknowledged=%t", cmd.name, acknowledged), func(t *testing.T) {
				store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot " + cmd.name + " apply-123 -e staging"))
				apply := commandIDTestApply()
				apply.PullRequest = 7
				apply.Engine = storage.EnginePlanetScale
				apply.DatabaseType = storage.DatabaseTypeVitess
				apply.State = state.Apply.Completed
				st := &durableWebhookTestStorage{
					webhookEvents: store,
					applies:       &planControlApplyStore{apply: apply},
					controls: &settledRevertWindowControlStore{request: &storage.ApplyControlRequest{
						ApplyID:   apply.ID,
						Operation: cmd.operation,
						Status:    storage.ControlRequestCompleted,
						Metadata:  commandMetadata(t, storage.NewControlCommandID(apply.ID, 42), acknowledged),
					}},
				}
				h, comments := newDurableDriverHarness(t, st, nil, nil)
				h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})

				h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

				select {
				case <-store.completed:
				default:
					require.FailNow(t, "expected the re-driven "+cmd.name+" command to complete its delivery")
				}
				require.Empty(t, store.failed)
				if acknowledged {
					require.Empty(t, comments, "a re-drive whose accepted answer is already on the PR posts nothing")
					return
				}
				body := requireComment(t, comments, cmd.name+" already handled answer")
				require.Contains(t, body, cmd.heading)
				require.Contains(t, body, "SchemaBot already handled this "+cmd.name+" command, and the "+cmd.name+" ran. The schema change is now `completed`")
			})
		}
	}
}

// The driver re-drives a revert or skip-revert delivery whose earlier attempt
// recorded the control, which stays pending until the apply owner settles it,
// but did not complete the delivery. The re-drive is the same command, so it
// records no second request and does not call the data plane, and the delivery
// completes. When the earlier attempt's answer landed on the PR, the re-drive
// posts nothing more. When the earlier attempt stopped before its answer
// landed, the re-drive answers it once, as accepted, and records that the
// answer landed. The control store serves only the pending request, so a
// second request would fail the attempt.
func TestDurableIssueCommentDriverAnswersAReDrivenRevertWindowCommandWhileItIsPending(t *testing.T) {
	for _, cmd := range []struct {
		name      string
		heading   string
		operation storage.ControlOperation
	}{
		{name: "revert", heading: "## Revert Request Accepted", operation: storage.ControlOperationRevert},
		{name: "skip-revert", heading: "## Skip-Revert Request Accepted", operation: storage.ControlOperationSkipRevert},
	} {
		for _, acknowledged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/acknowledged=%t", cmd.name, acknowledged), func(t *testing.T) {
				store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot " + cmd.name + " apply-123 -e staging"))
				apply := commandIDTestApply()
				apply.PullRequest = 7
				apply.Engine = storage.EnginePlanetScale
				apply.DatabaseType = storage.DatabaseTypeVitess
				apply.State = state.Apply.RevertWindow
				commandID := storage.NewControlCommandID(apply.ID, 42)
				request := &storage.ApplyControlRequest{
					ApplyID:   apply.ID,
					Operation: cmd.operation,
					Status:    storage.ControlRequestPending,
					Metadata:  commandMetadata(t, commandID, acknowledged),
				}
				st := &durableWebhookTestStorage{
					webhookEvents: store,
					applies:       &planControlApplyStore{apply: apply},
					controls:      &settledRevertWindowControlStore{request: request},
				}
				h, comments := newDurableDriverHarness(t, st, nil, nil)
				h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})

				h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

				select {
				case <-store.completed:
				default:
					require.FailNow(t, "expected the re-driven "+cmd.name+" command to complete its delivery")
				}
				require.Empty(t, store.failed)
				if acknowledged {
					require.Empty(t, comments, "a re-drive whose answer is already on the PR posts nothing")
				} else {
					body := requireComment(t, comments, cmd.name+" accepted answer")
					require.Contains(t, body, cmd.heading)
					require.NotContains(t, body, "Already Handled")
					require.Empty(t, comments, "the re-drive must post only one answer")
				}
				assert.Equal(t, []string{commandID}, acknowledgedCommands(t, request))
			})
		}
	}
}

// joiningRevertWindowControlStore serves one pending revert-window request and
// lets a newer command join it, as the store records the latest command to
// reach a pending request.
type joiningRevertWindowControlStore struct {
	settledRevertWindowControlStore
}

func (s *joiningRevertWindowControlStore) GetPending(_ context.Context, _ int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op != s.request.Operation {
		return nil, nil
	}
	return s.request, nil
}

func (s *joiningRevertWindowControlStore) RequestPendingCommand(_ context.Context, req *storage.ApplyControlRequest) (*storage.ApplyControlRequest, bool, error) {
	commandID, err := req.ControlCommandID()
	if err != nil {
		return nil, false, err
	}
	joins, err := s.request.JoinedByControlCommand(commandID)
	if err != nil {
		return nil, false, err
	}
	if joins {
		metadata, err := storage.WithControlCommandID(s.request.Metadata, commandID)
		if err != nil {
			return nil, false, err
		}
		s.request.Metadata = metadata
	}
	return s.request, true, nil
}

// A newer revert or skip-revert comment arrives while the request an earlier
// comment recorded is pending and the PR already has the earlier comment's
// answer. The newer comment is a command of its own, so it gets its own
// answer that the request is accepted, and its answer is recorded beside the
// earlier one. A re-drive of the newer comment then posts nothing more.
func TestDurableIssueCommentDriverAnswersANewerRevertWindowCommentWhileAnEarlierOneIsPending(t *testing.T) {
	for _, cmd := range []struct {
		name      string
		heading   string
		operation storage.ControlOperation
	}{
		{name: "revert", heading: "## Revert Request Accepted", operation: storage.ControlOperationRevert},
		{name: "skip-revert", heading: "## Skip-Revert Request Accepted", operation: storage.ControlOperationSkipRevert},
	} {
		t.Run(cmd.name, func(t *testing.T) {
			apply := commandIDTestApply()
			apply.PullRequest = 7
			apply.Engine = storage.EnginePlanetScale
			apply.DatabaseType = storage.DatabaseTypeVitess
			apply.State = state.Apply.RevertWindow
			earlier := storage.NewControlCommandID(apply.ID, 42)
			newer := storage.NewControlCommandID(apply.ID, 43)
			request := &storage.ApplyControlRequest{
				ApplyID:   apply.ID,
				Operation: cmd.operation,
				Status:    storage.ControlRequestPending,
				Metadata:  commandMetadata(t, earlier, true),
			}
			controls := &joiningRevertWindowControlStore{settledRevertWindowControlStore{request: request}}
			driveNewerComment := func() chan string {
				event := durableIssueCommentEvent("schemabot " + cmd.name + " apply-123 -e staging")
				event.Payload = bytes.Replace(event.Payload, []byte(`"id": 42`), []byte(`"id": 43`), 1)
				store := newScriptedWebhookEventStore(event)
				st := &durableWebhookTestStorage{
					webhookEvents: store,
					applies:       &planControlApplyStore{apply: apply},
					controls:      controls,
				}
				h, comments := newDurableDriverHarness(t, st, nil, nil)
				h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})
				h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")
				select {
				case <-store.completed:
				default:
					require.FailNow(t, "expected the newer "+cmd.name+" command to complete its delivery")
				}
				require.Empty(t, store.failed)
				return comments
			}

			comments := driveNewerComment()
			body := requireComment(t, comments, "newer "+cmd.name+" command answer")
			require.Contains(t, body, cmd.heading)
			require.NotContains(t, body, "Already Handled")
			require.Empty(t, comments, "the newer command must post only one answer")
			assert.Equal(t, []string{earlier, newer}, acknowledgedCommands(t, request))

			comments = driveNewerComment()
			require.Empty(t, comments, "a re-drive of the newer command whose answer is already on the PR posts nothing")
		})
	}
}

// A storage failure while looking up the PR's locks is retryable: the unlock
// was acknowledged, so the driver re-drives it rather than dropping it on a
// transient storage blip.
func TestDurableIssueCommentDriverRetriesUnlockLockLookupFailure(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot unlock"))
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		locks:         &unlockTestLockStore{getByPRErr: errors.New("lock lookup failed")},
		applies:       &noActiveAppliesStore{},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	before := time.Now()
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "lock lookup failure must stay retryable")
		require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
		require.Contains(t, failure.errMsg, "lock lookup failed")
	default:
		require.FailNow(t, "expected unlock lock-lookup failure to be marked failed")
	}
	require.Empty(t, store.completed)
	require.Empty(t, comments, "an intermediate durable attempt must not post a retry comment")
}

// The final durable attempt still gives the user exactly one answer: the core
// stays silent and the driver posts after recording the terminal disposition.
func TestDurableIssueCommentDriverFinalAttemptPostsOneRetryFailure(t *testing.T) {
	event := durableIssueCommentEvent("schemabot unlock")
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		locks:         &unlockTestLockStore{getByPRErr: errors.New("lock lookup failed")},
		applies:       &noActiveAppliesStore{},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	failure := <-store.failed
	require.Nil(t, failure.retryAfter)
	body := requireComment(t, comments, "terminal unlock failure")
	require.Contains(t, body, "Unlock Failed")
	require.Contains(t, body, "> SchemaBot could not complete the command. Run the command again. If it fails again, the SchemaBot server logs have the cause.")
	require.NotContains(t, body, "lock lookup failed")
	require.Empty(t, comments, "the final attempt must post only one answer")
}

// A cutover that exhausts its attempts gets the driver's one terminal answer
// too. The driver finds the command through durableIssueCommentCommandReady, so
// this fails if cutover drops out of that list.
func TestDurableIssueCommentDriverFinalAttemptPostsOneCutoverFailure(t *testing.T) {
	event := durableIssueCommentEvent("schemabot cutover apply_a1b2c3 -e staging")
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		applies:       &planControlApplyStore{err: errors.New("apply lookup failed")},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.Nil(t, failure.retryAfter, "the final attempt is terminal")
	default:
		require.FailNow(t, "expected the final cutover attempt to be marked failed")
	}
	require.Empty(t, store.completed)
	body := requireComment(t, comments, "terminal cutover failure")
	require.Contains(t, body, "Cutover Failed")
	require.NotContains(t, body, "apply lookup failed")
	require.Empty(t, comments, "the final attempt must post only one answer")
}

// cancelOnLookupLockStore cancels the drive context during the lock lookup and,
// like a real store, refuses to mutate lock state once its context is
// cancelled. It pins that the driver's context reaches the unlock core's
// storage calls: a core detached from the drive context would release the lock
// anyway.
type cancelOnLookupLockStore struct {
	storage.LockStore
	cancel   context.CancelFunc
	locks    []*storage.Lock
	released int
}

func (s *cancelOnLookupLockStore) GetByPR(_ context.Context, _ string, _ int) ([]*storage.Lock, error) {
	s.cancel()
	return s.locks, nil
}

func (s *cancelOnLookupLockStore) ReleaseByIDIfUnused(ctx context.Context, _ int64, _, _, _, _ string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.released++
	return nil
}

// Cancelling the driver's context (shutdown or lease loss) mid-unlock must
// stop the core's lock releases: once the lease cannot be proven, this driver
// must not keep mutating lock state, and the claim is released so the next
// claimant re-drives the command from current state.
func TestDurableIssueCommentDriverCancelledUnlockStopsLockReleases(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot unlock"))
	driveCtx, cancelDrive := context.WithCancel(t.Context())
	t.Cleanup(cancelDrive)
	lock := prOwnedOrdersLock()
	lock.CreatedAt = time.Now().Add(-time.Hour)
	locks := &cancelOnLookupLockStore{cancel: cancelDrive, locks: []*storage.Lock{lock}}
	st := &durableWebhookTestStorage{webhookEvents: store, locks: locks, applies: &noActiveAppliesStore{}}
	h, _ := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(driveCtx, 0, "test-host/1/webhook-driver-0")

	require.Zero(t, locks.released, "a cancelled run must not release locks it can no longer prove it owns")
	select {
	case released := <-store.released:
		require.Equal(t, "token-1", released.leaseToken)
	default:
		require.FailNow(t, "expected the cancelled run to release its claim for re-drive")
	}
	require.Empty(t, store.completed, "a cancelled run must not complete the delivery")
}

// A driven unlock measures "acquired after the command" from when the delivery
// reached SchemaBot, however late the driver claims it. A lock its owner held
// before then is released; a lock acquired between receipt and the drive is
// kept, and the PR is told to comment the command again.
func TestDurableIssueCommentDriverUnlockReleasesOnlyLocksOlderThanTheDelivery(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name       string
		receivedAt time.Time
		lockedAt   time.Time
		released   int
		answer     string
	}{
		{
			name:       "a lock held before the delivery arrived is released",
			receivedAt: now,
			lockedAt:   now.Add(-time.Hour),
			released:   1,
		},
		{
			name:       "a lock acquired after the delivery arrived is kept",
			receivedAt: now.Add(-2 * time.Hour),
			lockedAt:   now.Add(-time.Hour),
			released:   0,
			answer:     unlockStaleCommandMessage,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := durableIssueCommentEvent("schemabot unlock")
			event.ReceivedAt = tt.receivedAt
			store := newScriptedWebhookEventStore(event)
			lock := prOwnedOrdersLock()
			lock.CreatedAt = tt.lockedAt
			lock.UpdatedAt = tt.lockedAt
			locks := &cancelOnLookupLockStore{cancel: func() {}, locks: []*storage.Lock{lock}}
			st := &durableWebhookTestStorage{webhookEvents: store, locks: locks, applies: &noActiveAppliesStore{}}
			h, comments := newDurableDriverHarness(t, st, nil, nil)

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			select {
			case <-store.completed:
			default:
				require.FailNow(t, "expected the driven unlock to complete its delivery")
			}
			assert.Equal(t, tt.released, locks.released)
			if tt.answer != "" {
				body := requireComment(t, comments, "stale unlock answer")
				assert.Contains(t, body, tt.answer)
			}
		})
	}
}

// Cancelling the driver's context (shutdown or lease loss) must reach the
// in-flight command work: the run cannot prove it finished dispatching, so the
// claim is released for another driver to re-drive rather than completed as if
// the command had been answered.
func TestDurableIssueCommentDriverCancelledRunReleasesClaim(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot apply -e staging"))
	driveCtx, cancelDrive := context.WithCancel(t.Context())
	t.Cleanup(cancelDrive)
	h, _ := newDurableIssueCommentCoreHarness(t, store, durableIssueCommentCoreConfig(), cancelDrive)

	h.driveNextDurableWebhook(driveCtx, 0, "test-host/1/webhook-driver-0")

	select {
	case released := <-store.released:
		require.Equal(t, "token-1", released.leaseToken)
	default:
		require.FailNow(t, "expected the cancelled run to release its claim for re-drive")
	}
	require.Empty(t, store.completed, "a cancelled run must not complete the delivery")
}
