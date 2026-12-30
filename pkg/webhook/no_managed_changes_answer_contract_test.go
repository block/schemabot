package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// schemaFilesRestored switches the files a PR changes from none to one schema
// file, as a push to the PR would.
type schemaFilesRestored struct{ atomic.Bool }

// serveNoManagedChangesPR serves a PR that changes no SchemaBot file until
// restored is set, when it changes one schema file of the orders database.
// restored may be nil for a PR that never changes one.
func serveNoManagedChangesPR(t *testing.T, mux *http.ServeMux, restored *schemaFilesRestored) {
	t.Helper()
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"state": "open",
			"head":  map[string]any{"sha": "abc123", "ref": "feature-branch"},
			"base":  map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user":  map[string]any{"login": "testuser"}, "author_association": "MEMBER",
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		files := []map[string]string{}
		if restored != nil && restored.Load() {
			files = append(files, map[string]string{"filename": "schema/orders/users.sql", "status": "added"})
		}
		require.NoError(t, json.NewEncoder(w).Encode(files))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/", func(w http.ResponseWriter, _ *http.Request) {
		_, err := fmt.Fprint(w, `{"sha":"abc123","tree":[],"truncated":false}`)
		require.NoError(t, err)
	})
}

// reconciliationOwedStorage holds one stored check whose apply started on the
// orders database in staging, so a PR that no longer changes the database owes
// that apply a reconciliation.
type reconciliationOwedStorage struct {
	emptyStorage
	events storage.WebhookEventStore
}

func (s *reconciliationOwedStorage) WebhookEvents() storage.WebhookEventStore { return s.events }

func (s *reconciliationOwedStorage) Checks() storage.CheckStore {
	return &reconciliationOwedCheckStore{}
}

func (s *reconciliationOwedStorage) Applies() storage.ApplyStore {
	return &reconciliationOwedApplyStore{}
}

type reconciliationOwedCheckStore struct {
	emptyCheckStore
}

func (s *reconciliationOwedCheckStore) GetByPR(context.Context, string, int) ([]*storage.Check, error) {
	return []*storage.Check{{
		ID: 1, Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "abc123",
		Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "orders",
		ApplyID: 7, Status: checkStatusCompleted,
	}}, nil
}

type reconciliationOwedApplyStore struct {
	emptyApplyStore
}

func (s *reconciliationOwedApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	return &storage.Apply{ID: 7, ApplyIdentifier: "apply_abcd1234", State: state.Apply.Completed}, nil
}

// applyCoreOnReconciliationOwedPR is the apply core run for a PR that owes a
// reconciliation, the command's only way to a "no managed schema changes"
// answer on a durable attempt.
func applyCoreOnReconciliationOwedPR(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
	return h.applyCommandCore(ctx, c.repo, c.pr, "staging", "orders", c.installationID, c.requestedBy, c.result)
}

// A PR that no longer changes a database whose apply SchemaBot started is
// refused an apply or apply-confirm until the apply's target is reconciled.
// That refusal is the command's answer, so it takes the contract every
// admission answer holds to (see applyAdmissionAnswerCases): a durable run whose
// post GitHub fails with a 503 stays retryable, and the next attempt posts it.
func reconciliationOwedAnswerCases() []applyAdmissionAnswerCase {
	serve := func(t *testing.T, mux *http.ServeMux) { serveNoManagedChangesPR(t, mux, nil) }
	return []applyAdmissionAnswerCase{
		{
			name:    "an apply on a PR that owes a reconciliation",
			cfg:     actorAuthTestConfig(false),
			store:   &reconciliationOwedStorage{},
			serve:   serve,
			run:     runApplyCore("orders"),
			comment: "Schema Change Reconciliation Required",
		},
		{
			name:    "an apply-confirm on a PR that owes a reconciliation",
			cfg:     actorAuthTestConfig(false),
			store:   &reconciliationOwedStorage{},
			serve:   serve,
			run:     runApplyConfirmCore("orders"),
			comment: "Schema Change Reconciliation Required",
		},
	}
}

// The reconciliation refusal depends on the files the PR changes, so a re-drive
// that decided the command again could find schema files a push brought back
// and run the apply the author was just told SchemaBot refused. The first
// attempt records the refusal on the delivery before posting it. GitHub answers
// that post with a 503, a push restores the schema file, and the re-drive posts
// the recorded refusal once without running the command.
func TestReconciliationRefusalIsPostedNotDecidedAgainOnReDrive(t *testing.T) {
	restored := &schemaFilesRestored{}
	client, mux := setupGitHubServer(t)
	serveNoManagedChangesPR(t, mux, restored)
	posts := &atomic.Int32{}
	comments := make(chan string, 4)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, 1))
	events := &answerRecordingEvents{}
	cfg := actorAuthTestConfig(false)
	h := actorAuthStorageTestHandler(cfg, &reconciliationOwedStorage{events: events}, ghclient.NewInstallationClient(client, testLogger()))
	result := CommandResult{Action: action.Apply, Environment: "staging", Database: "orders", SuppressRetryComments: true}
	result.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
	result.DeliveryID = result.Delivery.DeliveryID
	c := durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "hubot", result: result}

	retry, err := h.runDurableCommandCore(t.Context(), applyCoreOnReconciliationOwedPR, c)
	require.ErrorIs(t, err, errAnswerNotPosted)
	require.True(t, retry, "a refusal GitHub did not take is re-driven")
	require.Len(t, events.recorded, 1, "the refusal is recorded before its first post")

	restored.Store(true)
	retry, err = h.runDurableCommandCore(t.Context(), applyCoreOnReconciliationOwedPR, c)

	require.NoError(t, err)
	assert.False(t, retry)
	body := requireComment(t, comments, "re-driven reconciliation refusal")
	assert.Contains(t, body, "Schema Change Reconciliation Required")
	assert.Equal(t, events.recorded[0], body, "the re-drive posts the refusal the first attempt decided")
	assert.Empty(t, comments, "the refusal posts once")
	assert.EqualValues(t, 2, posts.Load())
}

// Another driver takes the delivery before the attempt records its
// reconciliation refusal. The check itself succeeded and the driver that holds
// the delivery answers the command, so this attempt posts nothing: neither the
// refusal nor an error saying the managed-schema check failed.
func TestReconciliationRefusalWithTheLeaseLostPostsNothing(t *testing.T) {
	client, mux := setupGitHubServer(t)
	serveNoManagedChangesPR(t, mux, nil)
	posts := &atomic.Int32{}
	comments := make(chan string, 4)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, 0))
	events := &answerRecordingEvents{recordErr: storage.ErrWebhookEventLeaseLost}
	h := actorAuthStorageTestHandler(actorAuthTestConfig(false), &reconciliationOwedStorage{events: events}, ghclient.NewInstallationClient(client, testLogger()))
	result := CommandResult{Action: action.Apply, Environment: "staging", Database: "orders"}
	result.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
	result.DeliveryID = result.Delivery.DeliveryID

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "orders", 12345, "hubot", result)

	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	assert.True(t, retry)
	assert.Zero(t, posts.Load(), "an attempt that lost the delivery posts nothing")
}
