package webhook

import (
	"testing"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/require"
)

// newGitHubClient builds a go-github client from opts and fails the test when
// an option is invalid.
func newGitHubClient(t testing.TB, opts ...gh.ClientOptionsFunc) *gh.Client {
	t.Helper()
	client, err := gh.NewClient(opts...)
	require.NoError(t, err)
	return client
}

// newFakeGitHubClient builds a go-github client that sends every request to
// the fake GitHub API served at serverURL.
func newFakeGitHubClient(t testing.TB, serverURL string, opts ...gh.ClientOptionsFunc) *gh.Client {
	t.Helper()
	return newGitHubClient(t, append(opts, gh.WithURLs(new(serverURL), nil))...)
}
