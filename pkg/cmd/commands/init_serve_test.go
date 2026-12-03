package commands

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/githubmanifest"
)

const initServeConfig = "/home/ada/.schemabot/runtimes/local/runtime.yaml"

// fakeInitServe stands in for the server init starts: it reports a webhook
// URL the way a tunnel would, then stops with runErr.
func fakeInitServe(runErr error) (initServe, *int) {
	runs := 0
	return initServe{
		configFile: initServeConfig,
		logFile:    "/home/ada/.schemabot/runtimes/local/serve.log",
		hasTunnel:  func() bool { return true },
		run: func(_ context.Context, ready func(string)) error {
			runs++
			ready("https://gentle-river-lake.trycloudflare.com/webhook")
			return runErr
		},
	}, &runs
}

// initGitHubWithApp is init's GitHub step where connecting saves one App, as
// create-app does, and the build ships a tunnel.
func initGitHubWithApp(answers string, serve initServe) (initGitHub, *bytes.Buffer) {
	var out bytes.Buffer
	var saved []githubmanifest.Saved
	return initGitHub{
		in:        bufio.NewReader(strings.NewReader(answers)),
		out:       &out,
		savedApps: func() ([]githubmanifest.Saved, error) { return saved, nil },
		connect: func(context.Context, string) error {
			saved = []githubmanifest.Saved{{App: githubmanifest.App{Slug: "schemabot-ada"}}}
			return nil
		},
		serve: serve,
	}, &out
}

// A user who connects GitHub during init presses Enter twice more and has
// SchemaBot planning pull requests: init starts the server through the
// tunnel and says where GitHub delivers and what to do next.
func TestInitStartsSchemaBotAfterConnectingGitHub(t *testing.T) {
	serve, runs := fakeInitServe(nil)
	g, out := initGitHubWithApp("\n\n", serve)
	require.NoError(t, g.offerGitHub(t.Context(), "schema", "schemabot"))

	assert.Equal(t, 1, *runs)
	text := out.String()
	assert.Contains(t, text, "Start SchemaBot now to plan pull requests?")
	assert.Contains(t, text, "SchemaBot is planning pull requests. GitHub sends its webhooks to\n  https://gentle-river-lake.trycloudflare.com/webhook\n")
	assert.Contains(t, text, "Open a pull request that edits a file under schema/ to see a plan.")
	assert.Contains(t, text, "Logs: /home/ada/.schemabot/runtimes/local/serve.log")
	assert.Contains(t, text, "Stopped. Start it again with:\n\n    SCHEMABOT_CONFIG_FILE="+initServeConfig+" schemabot serve --tunnel\n")
}

// A user who declines gets the command that starts it later.
func TestInitServeDeclined(t *testing.T) {
	serve, runs := fakeInitServe(nil)
	g, out := initGitHubWithApp("\nn\n", serve)
	require.NoError(t, g.offerGitHub(t.Context(), "schema", "schemabot"))

	assert.Zero(t, *runs)
	assert.Contains(t, out.String(), "Start it any time with:\n\n    SCHEMABOT_CONFIG_FILE="+initServeConfig+" schemabot serve --tunnel\n")
}

// A server that stops on its own says where its logs are and how to start it
// again.
func TestInitServeFails(t *testing.T) {
	serve, _ := fakeInitServe(errors.New("webhook tunnel https://gentle-river-lake.trycloudflare.com: edge connection lost"))
	g, _ := initGitHubWithApp("\n\n", serve)
	err := g.offerGitHub(t.Context(), "schema", "schemabot")
	require.ErrorContains(t, err, "edge connection lost")
	require.ErrorContains(t, err, "/home/ada/.schemabot/runtimes/local/serve.log")
	require.ErrorContains(t, err, "schemabot serve --tunnel")
}

// serve uses a saved App on its own only when it is the only one, so with
// several saved init does not offer to start it.
func TestInitServeNeedsOneSavedApp(t *testing.T) {
	serve, runs := fakeInitServe(nil)
	g, out := initGitHubWithApp("\n", serve)
	two := []githubmanifest.Saved{{App: githubmanifest.App{Slug: "schemabot-ada"}}, {App: githubmanifest.App{Slug: "schemabot-grace"}}}
	g.savedApps = func() ([]githubmanifest.Saved, error) { return two, nil }
	require.NoError(t, g.offerGitHub(t.Context(), "schema", "schemabot"))
	assert.Zero(t, *runs)
	assert.NotContains(t, out.String(), "Start SchemaBot now")
}

// A project whose schema lives somewhere other than schema/ is told to edit a
// file there, including when the App was saved before this init.
func TestInitServeNamesTheProjectSchemaDirectory(t *testing.T) {
	serve, runs := fakeInitServe(nil)
	g, out := initGitHubWithApp("\n", serve)
	g.savedApps = func() ([]githubmanifest.Saved, error) {
		return []githubmanifest.Saved{{App: githubmanifest.App{Slug: "schemabot-ada"}}}, nil
	}
	require.NoError(t, g.offerGitHub(t.Context(), "db/schema", "schemabot"))
	assert.Equal(t, 1, *runs)
	assert.Contains(t, out.String(), "Open a pull request that edits a file under db/schema/ to see a plan.")
}
