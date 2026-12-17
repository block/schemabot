//go:build integration

package webhook

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/require"
)

// newFakeGitHub starts a fake GitHub API for the test and returns the mux the
// test registers its handlers on and a client that calls it.
func newFakeGitHub(t *testing.T) (*http.ServeMux, *gh.Client) {
	t.Helper()
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return mux, newFakeGitHubClient(t, server.URL)
}

// newSluglessE2EHandler builds the webhook handler on client with no GitHub App
// slug. newE2EHandler names the app "schemabot".
func newSluglessE2EHandler(t *testing.T, svc *api.Service, client *gh.Client) *Handler {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	factory := &fakeClientFactory{client: ghclient.NewInstallationClient(client, logger)}
	return NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())
}

// captureCheckRuns serves check run creation on mux and sends each created
// check run's payload to the returned channel.
func captureCheckRuns(mux *http.ServeMux) chan checkRunCapture {
	checkRuns := make(chan checkRunCapture, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})
	return checkRuns
}

// servePROpened sends h the webhook for PR 1 opening at abc123 on
// feature-branch, requires a 200, and returns the response.
func servePROpened(t *testing.T, h *Handler) *httptest.ResponseRecorder {
	t.Helper()
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	return rr
}
