//go:build integration

package webhook

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// unlockPRAndReadComment comments `schemabot unlock` on octocat/hello-world#1
// and returns the comment SchemaBot answers with.
func unlockPRAndReadComment(t *testing.T, svc *api.Service) string {
	t.Helper()
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	comments := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	h := NewHandler(svc, &fakeClientFactory{client: ghclient.NewInstallationClient(client, logger)}, nil, logger, WithInsecureSkipSignatureVerification())
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot unlock", isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	select {
	case body := <-comments:
		return body
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for unlock comment")
		return ""
	}
}

func seedCompletedApply(t *testing.T, svc *api.Service, dbName, applyID string, options storage.ApplyOptions) {
	t.Helper()
	_, err := svc.Storage().Applies().Create(t.Context(), &storage.Apply{
		ApplyIdentifier: applyID,
		Database:        dbName,
		DatabaseType:    "mysql",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Completed,
		Options:         storage.MarshalApplyOptions(options),
	})
	require.NoError(t, err)
}

// A PR applied its schema change and has not merged, so it still holds the
// database's lock. Unlocking it releases the lock, and the confirmation says
// that until the PR merges other PRs plan to undo the change it applied,
// instead of calling the database free for schema changes.
func TestE2EUnlockNamesTheChangeThePRApplied(t *testing.T) {
	dbName := "webhook_unlock_applied"
	svc := setupE2EService(t, dbName)
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName, DatabaseType: "mysql", Repository: "octocat/hello-world", PullRequest: 1, Owner: "octocat/hello-world#1",
	})
	seedCompletedApply(t, svc, dbName, "apply-3602d097c562499d", storage.ApplyOptions{})

	body := unlockPRAndReadComment(t, svc)
	assert.Contains(t, body, "Lock Released")
	assert.Contains(t, body, "⚠️ This PR applied `apply-3602d097c562499d` to this database. Until it merges, other PRs plan to undo that change, so merge it before another PR applies here.")
	assert.NotContains(t, body, "now available for schema changes")
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "the warning does not keep the lock")
}

// A PR that applied its change and then rolled it back has nothing on the
// database for other PRs to undo, so unlocking it confirms as usual.
func TestE2EUnlockAfterARollbackConfirmsAsUsual(t *testing.T) {
	dbName := "webhook_unlock_rolled_back"
	svc := setupE2EService(t, dbName)
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName, DatabaseType: "mysql", Repository: "octocat/hello-world", PullRequest: 1, Owner: "octocat/hello-world#1",
	})
	seedCompletedApply(t, svc, dbName, "apply-3602d097c562499d", storage.ApplyOptions{})
	seedCompletedApply(t, svc, dbName, "apply-7c1d2e3f4a5b6c7d", storage.ApplyOptions{Rollback: true})

	body := unlockPRAndReadComment(t, svc)
	assert.Contains(t, body, "Lock Released")
	assert.Contains(t, body, "The database is now available for schema changes.")
	assert.NotContains(t, body, "⚠️")
}
