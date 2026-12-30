//go:build integration

package webhook

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// failFirstCommentTransport answers the first comment post whose body contains
// match, made once it is armed, with a 503, and sends every other request on.
// Matching the body keeps another comment the running operator posts in the
// meantime, such as the rollback's summary, from taking the 503.
type failFirstCommentTransport struct {
	armed  atomic.Bool
	failed atomic.Bool
	match  string
	next   http.RoundTripper
}

// isCommentPost reports whether req creates a comment on the PR.
func isCommentPost(req *http.Request) bool {
	return req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/issues/1/comments")
}

func (t *failFirstCommentTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !isCommentPost(req) || !t.armed.Load() {
		return t.next.RoundTrip(req)
	}
	body, err := readAndRestoreBody(req)
	if err != nil {
		return nil, err
	}
	if !strings.Contains(body, t.match) || !t.failed.CompareAndSwap(false, true) {
		return t.next.RoundTrip(req)
	}
	return &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Status:     "503 Service Unavailable",
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(`{"message":"post refused"}`)),
		Request:    req,
	}, nil
}

// readAndRestoreBody reads req's body and puts an unread copy back, so the
// request can still be sent on.
func readAndRestoreBody(req *http.Request) (string, error) {
	if req.Body == nil {
		return "", nil
	}
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		return "", fmt.Errorf("read the body of %s %s: %w", req.Method, req.URL.Path, err)
	}
	if err := req.Body.Close(); err != nil {
		return "", fmt.Errorf("close the body of %s %s: %w", req.Method, req.URL.Path, err)
	}
	req.Body = io.NopCloser(bytes.NewReader(raw))
	return string(raw), nil
}

// A durable rollback-confirm stores its rollback apply, then refuses to claim
// the PR's check for it because the check still holds the deployment drift
// found at review time. When GitHub fails to take that refusal, the delivery
// stays retryable and the refusal is recorded on it. The re-drive posts the
// recorded refusal as it is, without dispatching the rollback again, so the
// PR gets the refusal once and the database has one rollback apply.
func TestE2EDurableRollbackConfirmCheckClaimRefusalSurvivesAFailedPost(t *testing.T) {
	dbName := "webhook_rb_claim_answer"
	failing := &checkStartFailingStore{blockingReason: storage.ReviewTimeDeploymentDriftBlockingReason}
	events := &answerRecordingEvents{}
	svc := setupE2EServiceWithStorage(t, dbName, func(st storage.Storage) storage.Storage {
		failing.CheckStore = st.Checks()
		return &recordingRollbackStorage{Storage: &checkStartFailingStorage{Storage: st, checks: failing}, events: events}
	})
	applyID := seedCompletedIndexApply(t, svc, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	transport := &failFirstCommentTransport{match: "still shows the deployment drift found at review time", next: http.DefaultTransport}
	client := newFakeGitHubClient(t, server.URL, gh.WithTransport(transport))
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": rollbackTestSchemaWithIndex,
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	h := newE2EHandler(t, svc, client)

	storedApply, err := svc.Storage().Applies().Get(t.Context(), applyID)
	require.NoError(t, err)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{
		comment: fmt.Sprintf("schemabot rollback %s -e staging", storedApply.ApplyIdentifier),
		isPR:    true,
	}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	awaitCommentContaining(t, result, "Rollback Plan")

	command := CommandResult{Action: action.RollbackConfirm, Environment: "staging", AllowUnsafe: true, SuppressRetryComments: true,
		DeliveryID: "delivery-1", Delivery: &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}}
	core := func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.rollbackConfirmCommandCore(ctx, c.repo, c.pr, "staging", c.installationID, c.requestedBy, c.result)
	}
	run := durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser", result: command}

	failing.armed.Store(true)
	transport.armed.Store(true)
	retry, err := h.runDurableCommandCore(t.Context(), core, run)

	require.ErrorIs(t, err, errAnswerNotPosted)
	require.True(t, retry, "a refusal GitHub failed to take keeps the delivery retryable")
	require.Len(t, events.recorded, 1, "the refusal is recorded before its first post")
	rollbackApply := requireSingleRollbackApply(t, svc, dbName)

	failing.armed.Store(false)
	retry, err = h.runDurableCommandCore(t.Context(), core, run)

	require.NoError(t, err)
	assert.False(t, retry, "the refusal landed, so the delivery is done")
	body := awaitCommentContaining(t, result, "still shows the deployment drift found at review time")
	assert.Equal(t, events.recorded[0], body, "the re-drive posts the recorded refusal")
	assert.Equal(t, rollbackApply.ID, requireSingleRollbackApply(t, svc, dbName).ID, "the re-drive dispatches no second rollback")
}
