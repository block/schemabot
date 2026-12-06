package commands

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/githubmanifest"
	"github.com/block/schemabot/pkg/serve"
)

// ServeCmd starts the SchemaBot HTTP API server.
type ServeCmd struct {
	Poll bool `help:"Read the GitHub App's events from its delivery log instead of receiving webhooks, for a server GitHub cannot reach, such as one on a laptop. The server only makes requests to GitHub, with nothing in between."`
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
	logger := newServerLogger(os.Stdout, g.Version)
	slog.SetDefault(logger)

	// Load server configuration from YAML file
	serverConfig, err := api.LoadServerConfig()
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
	if cmd.Poll {
		opts = append(opts, serve.WithDeliveryPolling())
	}
	return serve.Run(ctx, serverConfig, opts...)
}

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
