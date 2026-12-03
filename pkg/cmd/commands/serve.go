package commands

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/githubmanifest"
	"github.com/block/schemabot/pkg/serve"
	"github.com/block/schemabot/pkg/tunnel"
)

// ServeCmd starts the SchemaBot HTTP API server.
type ServeCmd struct {
	Tunnel bool `help:"Give the webhook endpoint a public address through a tunnel and point the GitHub App at it, for a server with no public address of its own. Only the webhook endpoint is reachable through the tunnel."`

	// The fields below are for init, which starts a server for the project
	// it just set up rather than one configured through the environment.

	// configFile is the server config to load instead of the environment's.
	configFile string
	// logs receives the server's JSON logs instead of standard output.
	logs io.Writer
	// options are added to the server's.
	options []serve.Option
}

// Run loads the server configuration from the environment and starts the
// server. The command is a thin wrapper over serve.Run, which holds the server
// implementation so it can also be embedded by other processes.
//
// ctx is the CLI's signal-scoped context, and passing it is what makes the
// process stop when it is told to: the CLI traps SIGINT and SIGTERM for every
// command and cancels this context on the first one. A server running on a
// context of its own would leave that signal with nothing to act on.
func (cmd *ServeCmd) Run(ctx context.Context, g *Globals) error {
	var provider *tunnel.Provider
	if cmd.Tunnel {
		provider = tunnel.Registered()
		if provider == nil {
			return errNoTunnel
		}
	}
	logs := cmd.logs
	if logs == nil {
		logs = os.Stdout
	}
	logger := newServerLogger(logs, g.Version)
	slog.SetDefault(logger)

	serverConfig, err := cmd.loadConfig()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if err := useSavedGitHubApp(serverConfig, githubmanifest.DefaultCredentialsDir, logger); err != nil {
		return err
	}

	opts := []serve.Option{
		serve.WithLogger(logger),
		serve.WithBuildInfo(g.Version, g.Commit, g.Date),
	}
	if provider != nil {
		// Behind a tunnel, the API and metrics listen on loopback and only
		// this machine reaches them, so they take any free ports unless the
		// operator named some. A port another program holds then cannot stop
		// the server from starting.
		opts = append(opts, serve.WithWebhookTunnel(*provider), serve.WithAnyFreePorts())
	}
	opts = append(opts, cmd.options...)
	return serve.Run(ctx, serverConfig, opts...)
}

// loadConfig loads the server config from configFile when init set one, and
// from the environment otherwise.
func (cmd *ServeCmd) loadConfig() (*api.ServerConfig, error) {
	if cmd.configFile != "" {
		return api.LoadServerConfigFromFile(cmd.configFile)
	}
	return api.LoadServerConfig()
}

// errNoTunnel is the error for --tunnel in a build that ships no tunnel. The
// released schemabot binary ships one; a binary built from the main module
// alone, such as go install of pkg/cmd, does not.
var errNoTunnel = errors.New("this schemabot build has no tunnel: install the released binary (brew install block/tap/schemabot), or give the server a public address and point the GitHub App's webhook at it")

// newServerLogger builds the logger a server entrypoint installs as the process
// default. The entrypoint owns the schemabot_version field: serve derives the
// field itself only for a caller that supplies no build info, so an entrypoint
// that does supply it has to attach the field here or the server's records name
// no version at all.
func newServerLogger(w io.Writer, version string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: logLevel(),
	})).With("schemabot_version", version)
}

func logLevel() slog.Level {
	switch os.Getenv("LOG_LEVEL") {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
