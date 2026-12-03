package main

import (
	"io"
	"os"
	"testing"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/cmd/commands"
)

// A newcomer or an agent asking which build they have often types the command
// form first. version prints the same line as --version and runs without a
// server, a profile, or credentials.
func TestVersionCommandPrintsTheBuild(t *testing.T) {
	var cli CLI
	parser, err := kong.New(&cli, kong.Name("schemabot"), kong.Vars{"version": "test", "cli_name": "schemabot"})
	require.NoError(t, err)
	ctx, err := parser.Parse([]string{"version"})
	require.NoError(t, err)
	assert.Equal(t, "version", ctx.Command())
	assert.False(t, reachesServer(ctx.Command()), "version must not resolve an endpoint or credentials")

	out := captureStdout(t, func() {
		require.NoError(t, ctx.Run(&commands.Globals{Version: "v1.2.3", Commit: "abc1234"}))
	})
	assert.Equal(t, "v1.2.3 (commit: abc1234)\n", out)
	assert.Equal(t, versionLine("v1.2.3", "abc1234"), "v1.2.3 (commit: abc1234)", "version and --version print the same line")
}

// Every command that reads or changes schema state reaches the server, so the
// CLI resolves its endpoint and token first; init, local, and version do not.
func TestReachesServer(t *testing.T) {
	for _, command := range []string{"plan", "apply", "progress", "status", "configure", "serve"} {
		assert.True(t, reachesServer(command), command)
	}
	for _, command := range []string{"init", "version", "local status", "local stop"} {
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
