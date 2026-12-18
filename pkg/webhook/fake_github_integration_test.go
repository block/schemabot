//go:build integration

package webhook

import (
	"net/http"
	"net/http/httptest"
	"testing"

	gh "github.com/google/go-github/v93/github"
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
