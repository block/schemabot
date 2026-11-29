package commands

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/githubmanifest"
)

// fakeInitGitHub records whether init connected GitHub, and for which
// schema directory.
func fakeInitGitHub(answer string, saved []githubmanifest.Saved, connectErr error) (initGitHub, *bytes.Buffer, *[]string) {
	var out bytes.Buffer
	var connected []string
	return initGitHub{
		in:        strings.NewReader(answer),
		out:       &out,
		savedApps: func() ([]githubmanifest.Saved, error) { return saved, nil },
		connect: func(_ context.Context, schemaDir string) error {
			connected = append(connected, schemaDir)
			return connectErr
		},
	}, &out, &connected
}

// A user finishing init presses Enter at the GitHub question and goes
// straight into creating the App, with the schema files init just wrote.
func TestInitOffersGitHubAndConnects(t *testing.T) {
	for _, answer := range []string{"\n", "y\n", "YES\n"} {
		g, out, connected := fakeInitGitHub(answer, nil, nil)
		require.NoError(t, g.offerGitHub(t.Context(), "schema", "schemabot"))
		assert.Equal(t, []string{"schema"}, *connected, "answer %q", answer)
		assert.Contains(t, out.String(), "Connect GitHub so SchemaBot plans every pull request?")
	}
}

// A user who declines gets the command that connects GitHub later.
func TestInitGitHubDeclined(t *testing.T) {
	g, out, connected := fakeInitGitHub("n\n", nil, nil)
	require.NoError(t, g.offerGitHub(t.Context(), "schema", "schemabot"))
	assert.Empty(t, *connected)
	assert.Contains(t, out.String(), "Skipped. Connect GitHub any time with:\n\n    schemabot github create-app\n")
}

// An unrecognized answer is asked again; closed input never starts the
// browser flow.
func TestInitGitHubAnswers(t *testing.T) {
	g, out, connected := fakeInitGitHub("maybe\nno\n", nil, nil)
	require.NoError(t, g.offerGitHub(t.Context(), "schema", "schemabot"))
	assert.Empty(t, *connected)
	assert.Equal(t, 2, strings.Count(out.String(), "[Y/n]"))

	g, _, connected = fakeInitGitHub("", nil, nil)
	require.NoError(t, g.offerGitHub(t.Context(), "schema", "schemabot"))
	assert.Empty(t, *connected)
}

// With an App already saved, init does not offer a second one.
func TestInitGitHubAlreadySaved(t *testing.T) {
	saved := []githubmanifest.Saved{{App: githubmanifest.App{Slug: "schemabot-ada"}}}
	g, out, connected := fakeInitGitHub("\n", saved, nil)
	require.NoError(t, g.offerGitHub(t.Context(), "schema", "schemabot"))
	assert.Empty(t, *connected)
	assert.Equal(t, "  GitHub: the App schemabot-ada is already saved. To create another, run:\n\n    schemabot github create-app\n\n", out.String())
}

// A failed connection says the schema is ready and how to retry.
func TestInitGitHubConnectFails(t *testing.T) {
	g, _, _ := fakeInitGitHub("\n", nil, errors.New("waiting for GitHub to create the App: context canceled"))
	err := g.offerGitHub(t.Context(), "schema", "schemabot")
	require.Error(t, err)
	assert.Equal(t, "your schema is ready, but connecting GitHub did not finish; run schemabot github create-app to try again: waiting for GitHub to create the App: context canceled", err.Error())
}
