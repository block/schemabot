package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// authoredMessageSample is one message the server sends under an error code
// the CLI prints without adding anything to it.
type authoredMessageSample struct {
	name    string
	code    string
	message string
}

var (
	// quotedSpan matches text inside quotes, parentheses, or backticks, where a
	// colon belongs to a value or a finding and is not a wrap-prefix separator.
	// It is the span rule of userMessageRegistry in
	// pkg/cmd/commands/user_message_test.go.
	quotedSpan = regexp.MustCompile("\"[^\"]*\"|'[^']*'|\\([^)]*\\)|`[^`]*`")
	// internalOpening matches messages that open with the verb of the step that
	// failed, which is how a wrap prefix reads, or with a flag name.
	internalOpening = regexp.MustCompile(`^(--?[a-z]|(get|fetch|resolve|parse|read|load|decode|build|create|list|rollback plan rejected)\b)`)
)

// firstSentence returns message up to the end of its first sentence, with
// quoted values, parenthesized findings, and code spans removed.
func firstSentence(message string) string {
	message = quotedSpan.ReplaceAllString(message, "")
	sentence, _, _ := strings.Cut(message, ". ")
	return sentence
}

// decodeErrorMessage reads the message of an error answer, requiring the code
// the sample is filed under.
func decodeErrorMessage(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantCode string) string {
	t.Helper()
	require.Equal(t, wantStatus, rec.Code, rec.Body.String())
	var resp apitypes.ErrorResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp), rec.Body.String())
	require.Equal(t, wantCode, resp.ErrorCode, rec.Body.String())
	return resp.Error
}

// controlRejection writes err the way a control route does and returns the
// message the requester gets.
func controlRejection(t *testing.T, svc *Service, operation string, apply *storage.Apply, err error, wantStatus int, wantCode string) string {
	t.Helper()
	rec := httptest.NewRecorder()
	svc.writeControlError(rec, operation, apply, err)
	return decodeErrorMessage(t, rec, wantStatus, wantCode)
}

// authoredMessageSamples collects the messages the server sends under every
// authored error code, each produced by the handler or helper that sends it.
func authoredMessageSamples(t *testing.T) []authoredMessageSample {
	t.Helper()
	var samples []authoredMessageSample
	add := func(name, code, message string) {
		samples = append(samples, authoredMessageSample{name: name, code: code, message: message})
	}
	logger := slog.New(slog.DiscardHandler)

	// not_found: an unknown apply, plan, freeze, and override request.
	controlSvc := newControlInternalErrorService(&staticApplyStore{}, &memoryControlRequestStore{}, logger)
	w, resp := postControlRoute(t, controlSvc, "/api/stop")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	add("control route, unknown apply", resp.ErrorCode, resp.Error)

	_, _, _, err := controlSvc.controlTarget(t.Context(), "stop", "apply-missing", "staging")
	require.Error(t, err)
	add("control target, unknown apply", apitypes.ErrCodeNotFound,
		controlRejection(t, controlSvc, "stop", nil, err, http.StatusNotFound, apitypes.ErrCodeNotFound))

	plansMux := newPlansTestServer(t, &mockPlanLookupStore{})
	rec := httptest.NewRecorder()
	plansMux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/plans/plan-missing", nil))
	add("plan get, unknown plan", apitypes.ErrCodeNotFound, decodeErrorMessage(t, rec, http.StatusNotFound, apitypes.ErrCodeNotFound))
	add("stored plan, unknown plan", apitypes.ErrCodeNotFound, storedPlanNotFoundMessage("plan-missing"))

	_, freezeMux := newFreezeTestService(t, freezeConfig())
	rec = doFreezeRequest(t, freezeMux, freezeAdmin, http.MethodGet, "/api/freezes/freeze-missing", "")
	add("freeze get, unknown freeze", apitypes.ErrCodeNotFound, decodeErrorMessage(t, rec, http.StatusNotFound, apitypes.ErrCodeNotFound))
	add("override request, unknown request", apitypes.ErrCodeNotFound, overrideRequestNotFoundMessage("override-missing"))

	// route_not_configured: a pull or plan naming a database or environment
	// this server does not configure.
	for name, body := range map[string]string{
		"pull, unknown database":    `{"database":"nonexistent","environment":"production","type":"cockroach"}`,
		"pull, unknown environment": `{"database":"orders","environment":"sandbox","type":"cockroach"}`,
	} {
		routeSvc := newTypeVocabularyService(t, &mockStorage{}, &mockTernClient{}, "orders", "cockroach", "primary")
		routeMux := http.NewServeMux()
		routeSvc.ConfigureRoutes(routeMux)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/pull", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		routeMux.ServeHTTP(rec, req)
		add(name, apitypes.ErrCodeRouteNotConfigured, decodeErrorMessage(t, rec, http.StatusBadRequest, apitypes.ErrCodeRouteNotConfigured))
	}

	// pending_drops_unsupported and data_plane_outdated: a pending drops list
	// for a database without the quarantine, and one whose data plane
	// predates the list.
	for code, tc := range map[string]struct {
		err    error
		status int
	}{
		apitypes.ErrCodePendingDropsUnsupported: {tern.ErrPendingDropsUnsupported, http.StatusBadRequest},
		apitypes.ErrCodeDataPlaneOutdated:       {tern.ErrPendingDropsUnimplemented, http.StatusNotImplemented},
	} {
		rec := getPendingDrops(t, newPendingDropsService(t, &pendingDropsTernClient{err: tc.err}), "/api/pending-drops/shop?environment=staging")
		add("pending drops list, "+code, code, decodeErrorMessage(t, rec, tc.status, code))
	}

	// checkpoint_expired: a start on a stopped apply whose checkpoint expired.
	expiredStart := newCheckpointExpiredFixture(t, windowMetadata(t, apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}))
	add("start, checkpoint expired", apitypes.ErrCodeCheckpointExpired,
		decodeErrorMessage(t, expiredStart.postStart(t), http.StatusConflict, apitypes.ErrCodeCheckpointExpired))

	// active_apply_exists: the apply holding the target, in each state that
	// has its own remedy, and a drop of an apply's working table.
	add("active apply, holder unknown", apitypes.ErrCodeActiveApplyExists, activeApplyConflictMessage(errors.New("store refused the apply")))
	for _, holderState := range []string{
		state.Apply.Running, state.Apply.Stopped, state.Apply.Paused, state.Apply.WaitingForDeploy,
		state.Apply.WaitingForCutover, state.Apply.RevertWindow, state.Apply.FailedRetryable, state.Apply.Completed,
	} {
		add("active apply, holder "+holderState, apitypes.ErrCodeActiveApplyExists, activeApplyConflictMessage(&storage.ActiveApplyError{
			HolderApplyID: "apply-7", HolderState: holderState, Database: "orders", Environment: "production",
		}))
	}
	for _, table := range []string{"users", ""} {
		add("drop of a working table", apitypes.ErrCodeActiveApplyExists, rejectionMessage("apply", apitypes.ErrCodeActiveApplyExists,
			&DropTablesInUseError{Entry: "_users_new", ApplyID: "apply-7f3a", ApplyState: state.Apply.Running, Table: table}))
	}

	// source_policy_denied: every refusal of the source policy.
	sourceConfig := &ServerConfig{Databases: map[string]DatabaseConfig{
		"orders": {AllowedRepos: []string{"acme/orders"}, AllowedDirs: []string{"schema/orders"}},
	}}
	for name, request := range map[string]PlanSourcePolicyRequest{
		"unknown database":        {Database: "payments"},
		"repository missing":      {Database: "orders"},
		"pull request missing":    {Database: "orders", Repository: "acme/orders"},
		"schema path missing":     {Database: "orders", Repository: "acme/orders", PullRequest: 4},
		"repository not allowed":  {Database: "orders", Repository: "acme/other", PullRequest: 4, SchemaPath: "schema/orders"},
		"schema path not allowed": {Database: "orders", Repository: "acme/orders", PullRequest: 4, SchemaPath: "schema/other"},
	} {
		refusal := sourceConfig.AuthorizePlanSource(request)
		require.Error(t, refusal, name)
		add("source policy, "+name, apitypes.ErrCodeSourcePolicyDenied, rejectionMessage("plan", apitypes.ErrCodeSourcePolicyDenied, refusal))
	}
	refusal := (*ServerConfig)(nil).AuthorizePlanSource(PlanSourcePolicyRequest{Database: "orders"})
	require.Error(t, refusal)
	add("source policy, no server config", apitypes.ErrCodeSourcePolicyDenied, rejectionMessage("plan", apitypes.ErrCodeSourcePolicyDenied, refusal))

	// lock_not_owned, lock_in_use, lock_replaced: the answers a release that
	// names a lock row gets.
	for _, tc := range lockReleaseByIDCases(nil) {
		if apitypes.IsAuthoredErrorCode(tc.wantCode) {
			add("lock release, "+tc.name, tc.wantCode, tc.wantMessage)
		}
	}

	add("lock release, not the owner", apitypes.ErrCodeLockNotOwned, lockNotOwnedMessage)

	// lock_changed: the lock an apply would record went away while it queued.
	for _, tc := range []struct {
		name string
		err  *applyLockReleasedError
	}{
		{"lock released", &applyLockReleasedError{Database: "orders"}},
		{"lock taken again", &applyLockReleasedError{Database: "orders", Err: storage.ErrLockReplaced}},
		{"named lock row gone", &applyLockReleasedError{Database: "orders", NamedLockID: 7}},
		{"named lock row replaced", &applyLockReleasedError{Database: "orders", NamedLockID: 7, Err: storage.ErrLockReplaced}},
	} {
		add("apply lock, "+tc.name, apitypes.ErrCodeLockChanged, rejectionMessage("apply", apitypes.ErrCodeLockChanged, tc.err))
	}

	// rate_limited.
	add("pull rate limit, caller", apitypes.ErrCodeRateLimited, apitypes.NewRateLimitedResponse(apitypes.PullRateLimitCallerReason, 3*time.Second).Error)
	add("pull rate limit, target", apitypes.ErrCodeRateLimited, apitypes.NewRateLimitedResponse(apitypes.PullRateLimitTargetReason, 3*time.Second).Error)

	// already_finished and stopped_after_start: control refusals.
	for _, finished := range []string{state.Apply.Completed, state.Apply.Failed, state.Apply.Cancelled, state.Apply.Reverted, state.Apply.Stopped, state.Apply.Running} {
		add("control, finished as "+finished, apitypes.ErrCodeAlreadyFinished,
			controlRejection(t, controlSvc, "stop", nil, alreadyFinishedConflict(finished, "stop"), http.StatusConflict, apitypes.ErrCodeAlreadyFinished))
	}
	add("control, start after a stop", apitypes.ErrCodeStoppedAfterStart,
		controlRejection(t, controlSvc, "start", nil, errStartSupersededByStop(), http.StatusConflict, apitypes.ErrCodeStoppedAfterStart))

	// stop_unsupported, stop_unsupported_cancel, stop_unsupported_finishes: a
	// stop of a PostgreSQL schema change.
	operation := func(metadata string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: 11, ApplyID: 1, ProgressMetadata: metadata}
	}
	for name, operations := range map[string]*staticApplyOperationStore{
		"lone index build": {operations: []*storage.ApplyOperation{operation(`{"executor_operation":"concurrent-index-build","step":"1","steps_total":"1"}`)}},
		"plain DDL":        {operations: []*storage.ApplyOperation{operation(`{"step":"1","steps_total":"1","statement":"ALTER TABLE users ADD COLUMN email text"}`)}},
		"progress unread":  {err: errors.New("storage unavailable")},
	} {
		apply := activeTestApply("apply-postgres-stop")
		apply.ID = 1
		apply.Engine = storage.EnginePostgres
		apply.DatabaseType = storage.DatabaseTypePostgres
		svc := newControlInternalErrorService(&staticApplyStore{apply: apply}, &memoryControlRequestStore{}, logger)
		svc.storage.(*mockStorageWithApplyStores).operations = operations
		w, resp := postControlRoute(t, svc, "/api/stop")
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		add("postgres stop, "+name, resp.ErrorCode, resp.Error)
	}

	// deferred_cutover_capacity: every wording of the refusal.
	for name, refused := range map[string]*DeferredCutoverCapacityError{
		"wider than the fleet":              {Database: "orders", Environment: "production", Operations: 128, Drivers: 84, LiveServers: 12},
		"wider than max_drivers_per_apply":  {Database: "orders", Environment: "production", Operations: 128, PerApplyCap: 2},
		"no live server":                    {Database: "orders", Environment: "production", Operations: 4},
		"deployment does not report":        {Database: "orders", Environment: "production", Deployment: "east", Unreported: true, Operations: 4},
		"deployment wider than max_drivers": {Database: "orders", Environment: "production", Deployment: "east", Operations: 16, PerApplyCap: 8},
		"deployment has no live server":     {Database: "orders", Environment: "production", Deployment: "east", Operations: 4},
		"deployment wider than its drivers": {Database: "orders", Environment: "production", Deployment: "east", Operations: 40, Drivers: 32, LiveServers: 4},
	} {
		add("deferred cutover, "+name, apitypes.ErrCodeDeferredCutoverCapacity, rejectionMessage("apply", apitypes.ErrCodeDeferredCutoverCapacity, refused))
	}

	// change_gate_refused and change_gate_unavailable.
	gateSvc := controlSvc
	for name, gateErr := range map[string]error{
		"refused by one freeze": &ChangeGateRefusedError{Environment: "production", Blockers: []apitypes.ChangeGateBlocker{
			{Gate: "freeze", ID: "frz-1", Reason: "SEV-1234"},
		}},
		"refused by two freezes": &ChangeGateRefusedError{Environment: "production", Blockers: []apitypes.ChangeGateBlocker{
			{Gate: "freeze", ID: "frz-1", Reason: "SEV-1234"}, {Gate: "freeze", ID: "frz-2"},
		}},
		"unavailable at apply":   &ChangeGateUnavailableError{Checkpoint: changeGateCheckpointStart, Err: errors.New("storage unavailable")},
		"unavailable at cutover": &ChangeGateUnavailableError{Checkpoint: changeGateCheckpointCutover, Err: errors.New("storage unavailable")},
		"unavailable at resume":  &ChangeGateUnavailableError{Checkpoint: changeGateCheckpointResume, Err: errors.New("storage unavailable")},
	} {
		status, code, ok := changeGateErrorStatus(gateErr)
		require.True(t, ok, name)
		rec := httptest.NewRecorder()
		require.True(t, gateSvc.writeChangeGateError(rec, "apply", gateErr), name)
		add("change gate, "+name, code, decodeErrorMessage(t, rec, status, code))
	}
	return samples
}

// Every message the server sends under an error code the CLI prints as it
// stands reads as sentences: no "step: cause" chain before the first sentence
// ends, no opening on a flag or the verb of the step that failed, and a closing
// punctuation mark. The CLI ends a message that lacks one the same way before
// it prints it, so the check runs on the message as the CLI prints it. This is
// the rule the CLI's userMessageRegistry holds each of its own messages to, and
// a code is on the allowlist (apitypes.AuthoredErrorCodes) only while every
// message above passes it. Each code on the allowlist must have a sample here,
// so adding a code without showing its messages fails this test.
func TestAuthoredErrorCodeMessagesAreSentences(t *testing.T) {
	samples := authoredMessageSamples(t)

	sampled := map[string]bool{}
	for _, sample := range samples {
		sampled[sample.code] = true
		t.Run(sample.code+"/"+sample.name, func(t *testing.T) {
			require.True(t, apitypes.IsAuthoredErrorCode(sample.code), "a sample is filed under an authored code, got %q", sample.code)
			require.NotEmpty(t, sample.message)
			message := endSentence(sample.message)
			assert.NotContains(t, firstSentence(message), ": ", "%q has a colon before its first sentence ends, which reads as a wrap-prefix chain", message)
			assert.NotRegexp(t, internalOpening, message, "%q opens with a flag or an internal verb", message)
			assert.Contains(t, ".!?", message[len(message)-1:], "%q does not end in punctuation", message)
		})
	}
	for _, code := range apitypes.AuthoredErrorCodes() {
		assert.True(t, sampled[code], "authored code %q has no sample in authoredMessageSamples", code)
	}
}

// An apply ID the server has no record of is answered with the not_found code
// on every control route, whichever helper finds the absence, because the CLI
// prints the answer as its own sentence only when the code says it is one.
func TestControlRouteAnswersAnUnknownApplyWithTheNotFoundCode(t *testing.T) {
	svc := newControlInternalErrorService(&staticApplyStore{}, &memoryControlRequestStore{}, slog.New(slog.DiscardHandler))
	want := applyNotFoundMessage("apply-internal-error")

	t.Run("route decoding the request", func(t *testing.T) {
		w, resp := postControlRoute(t, svc, "/api/stop")

		assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
		assert.Equal(t, apitypes.ErrCodeNotFound, resp.ErrorCode)
		assert.Equal(t, want, resp.Error)
	})

	t.Run("target lookup", func(t *testing.T) {
		_, _, _, err := svc.controlTarget(t.Context(), "stop", "apply-internal-error", "staging")
		require.Error(t, err)

		message := controlRejection(t, svc, "stop", nil, err, http.StatusNotFound, apitypes.ErrCodeNotFound)

		assert.Equal(t, want, message)
	})
}
