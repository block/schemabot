package commands

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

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
		in:        bufio.NewReader(strings.NewReader(answer)),
		out:       &out,
		savedApps: func() ([]githubmanifest.Saved, error) { return saved, nil },
		connect: func(_ context.Context, schemaDir string) error {
			connected = append(connected, schemaDir)
			return connectErr
		},
		serve: initServe{
			configFile: "/home/ada/.schemabot/runtimes/local/runtime.yaml",
			hasTunnel:  func() bool { return false },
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

// With an App already saved, init does not offer a second one. A build with
// no tunnel points at the one that has it rather than suggest a plain serve,
// which would put the project's unauthenticated API on every interface.
func TestInitGitHubAlreadySaved(t *testing.T) {
	saved := []githubmanifest.Saved{{App: githubmanifest.App{Slug: "schemabot-ada"}}}
	g, out, connected := fakeInitGitHub("\n", saved, nil)
	require.NoError(t, g.offerGitHub(t.Context(), "schema", "schemabot"))
	assert.Empty(t, *connected)
	assert.Equal(t, "  GitHub: the App schemabot-ada is already saved in ~/.schemabot/credentials. To create another, run:\n\n    schemabot github create-app\n\n"+
		"  To plan pull requests, install the released schemabot (brew install block/tap/schemabot),\n  which reaches GitHub through a tunnel, and run:\n\n    SCHEMABOT_CONFIG_FILE=/home/ada/.schemabot/runtimes/local/runtime.yaml schemabot serve --tunnel\n\n", out.String())
}

// The command printed for later keeps a schema directory create-app would
// not find on its own, quoted for the shell.
func TestCreateAppCommandKeepsTheSchemaDir(t *testing.T) {
	assert.Equal(t, "schemabot github create-app", createAppCommand("schemabot", "schema"))
	assert.Equal(t, "schemabot github create-app", createAppCommand("schemabot", ""))
	assert.Equal(t, "schemabot github create-app --schema-dir db/schema", createAppCommand("schemabot", "db/schema"))
	assert.Equal(t, "sq schemabot github create-app --schema-dir 'my schema'", createAppCommand("sq schemabot", "my schema"))

	g, out, _ := fakeInitGitHub("n\n", nil, nil)
	require.NoError(t, g.offerGitHub(t.Context(), "my schema", "schemabot"))
	assert.Contains(t, out.String(), "Skipped. Connect GitHub any time with:\n\n    schemabot github create-app --schema-dir 'my schema'\n")
}

// Ctrl-C at the GitHub question ends init at once, without waiting for
// Enter, and says the schema is ready and how to connect later.
func TestInitGitHubQuestionStopsOnInterrupt(t *testing.T) {
	reader, writer := io.Pipe()
	defer func() { assert.NoError(t, writer.Close()) }()
	g, out, connected := fakeInitGitHub("", nil, nil)
	g.in = reader
	ctx, cancel := context.WithCancel(t.Context())
	asked := make(chan struct{})
	g.out = writerFunc(func(p []byte) (int, error) {
		n, err := out.Write(p)
		if strings.Contains(out.String(), "[Y/n] ") {
			select {
			case <-asked:
			default:
				close(asked)
			}
		}
		return n, err
	})
	done := make(chan error, 1)
	go func() { done <- g.offerGitHub(ctx, "schema", "schemabot") }()
	<-asked
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, "your schema is ready; connect GitHub any time with schemabot github create-app: context canceled", err.Error())
	case <-time.After(5 * time.Second):
		t.Fatal("the GitHub question kept waiting for input after the interrupt")
	}
	assert.Empty(t, *connected)
}

// writerFunc adapts a function to io.Writer.
type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// A failed connection says the schema is ready and how to retry.
func TestInitGitHubConnectFails(t *testing.T) {
	g, _, _ := fakeInitGitHub("\n", nil, errors.New("waiting for GitHub to create the App: context canceled"))
	err := g.offerGitHub(t.Context(), "schema", "schemabot")
	require.Error(t, err)
	assert.Equal(t, "your schema is ready, but connecting GitHub did not finish; run schemabot github create-app to try again: waiting for GitHub to create the App: context canceled", err.Error())
}
