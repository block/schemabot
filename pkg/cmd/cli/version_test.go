package cli

import (
	"bytes"
	"io"
	"os"
	"testing"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/cmd/commands"
)

// A newcomer or an agent asking which build they have often types the command
// form first. version prints the same line as --version, built from the same
// variables main gives kong, and runs without a server, a profile, or
// credentials.
func TestVersionCommandPrintsTheBuild(t *testing.T) {
	var flagOut bytes.Buffer
	var cli CLI
	parser, err := kong.New(&cli, kong.Name("schemabot"), cliVars("v1.2.3", "abc1234"),
		kong.Writers(&flagOut, io.Discard), kong.Exit(func(int) {}))
	require.NoError(t, err)
	_, _ = parser.Parse([]string{"--version"})
	assert.Equal(t, "v1.2.3 (commit: abc1234)\n", flagOut.String(), "--version prints the build line")

	ctx, err := parser.Parse([]string{"version"})
	require.NoError(t, err)
	assert.Equal(t, "version", ctx.Command())
	assert.False(t, reachesServer(ctx.Command()), "version must not resolve an endpoint or credentials")

	out := captureStdout(t, func() {
		require.NoError(t, ctx.Run(&commands.Globals{Version: "v1.2.3", Commit: "abc1234"}))
	})
	assert.Equal(t, flagOut.String(), out, "version prints the same line as --version")
}

// init, the local subcommands, version, and the aws commands run before any
// server is configured, so the CLI skips resolving an endpoint and token for
// them: aws create makes the profile it would otherwise look up. Every
// other command resolves both first, including the ones that read no schema
// state, such as configure and serve.
func TestReachesServer(t *testing.T) {
	for _, command := range []string{"plan", "apply", "progress", "status", "configure", "serve"} {
		assert.True(t, reachesServer(command), command)
	}
	for _, command := range []string{"init", "version", "local status", "local stop", "aws create", "aws status", "aws destroy"} {
		assert.False(t, reachesServer(command), command)
	}
}

// captureStdout returns what fn writes to stdout.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	previous := os.Stdout
	os.Stdout = w
	t.Cleanup(func() { os.Stdout = previous })
	fn()
	os.Stdout = previous
	require.NoError(t, w.Close())
	out, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	return string(out)
}
