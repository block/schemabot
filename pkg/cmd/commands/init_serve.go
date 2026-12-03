package commands

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/block/schemabot/pkg/serve"
	"github.com/block/schemabot/pkg/tunnel"
)

// initServe is what init needs to start SchemaBot for pull requests once
// GitHub is connected: the project's server config, and how to run it.
type initServe struct {
	// configFile is the server config init wrote for the project.
	configFile string
	// logFile is where the started server writes its logs.
	logFile string
	// hasTunnel reports whether this build ships a webhook tunnel.
	hasTunnel func() bool
	// run starts the server through the tunnel and returns when it stops.
	// ready is called with the webhook URL once GitHub can deliver to it.
	run func(ctx context.Context, ready func(webhookURL string)) error
}

// defaultInitServe runs serve's own command on the project's runtime config,
// with its logs in the runtime's directory so the terminal shows only what
// the user acts on.
func defaultInitServe(runtimeDir string, g *Globals) initServe {
	s := initServe{
		configFile: filepath.Join(runtimeDir, "runtime.yaml"),
		logFile:    filepath.Join(runtimeDir, "serve.log"),
		hasTunnel:  func() bool { return tunnel.Registered() != nil },
	}
	s.run = func(ctx context.Context, ready func(string)) error {
		logs, err := os.OpenFile(s.logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return fmt.Errorf("open the server log %s: %w", s.logFile, err)
		}
		defer func() {
			if err := logs.Close(); err != nil {
				slog.Warn("close the server log", "path", s.logFile, "error", err)
			}
		}()
		return (&ServeCmd{
			Tunnel:     true,
			configFile: s.configFile,
			logs:       logs,
			options:    []serve.Option{serve.WithWebhookTunnelReady(ready)},
		}).Run(ctx, g)
	}
	return s
}

// command is the command that starts the server later.
func (s initServe) command(invocation string, withTunnel bool) string {
	command := "SCHEMABOT_CONFIG_FILE=" + shellQuoteArg(s.configFile) + " " + invocation + " serve"
	if withTunnel {
		command += " --tunnel"
	}
	return command
}

// offerServe asks whether to start SchemaBot for pull requests now, so a user
// who just connected GitHub sees a plan on a pull request without setting up
// a server. It runs in the foreground until the user stops it.
func (g initGitHub) offerServe(ctx context.Context, schemaDir, invocation string) error {
	s := g.serve
	if !s.hasTunnel() {
		// The project's config has no service authentication, so serving it
		// without a tunnel would put an unauthenticated API on every
		// interface. Only the tunnel build keeps it on loopback.
		slog.Debug("this build has no webhook tunnel; pointing at the build that has one instead of offering to start SchemaBot")
		_, err := fmt.Fprintf(g.out, "  To plan pull requests, install the released schemabot (brew install block/tap/schemabot),\n  which reaches GitHub through a tunnel, and run:\n\n    %s\n\n", s.command(invocation, true))
		return writeErr(err)
	}
	later := s.command(invocation, true)
	yes, err := askYesNo(ctx, g.in, g.out, "  Start SchemaBot now to plan pull requests? GitHub reaches it through a\n  Cloudflare quick tunnel until you press Ctrl-C. [Y/n] ")
	if ctx.Err() != nil {
		slog.Debug("init was interrupted at the serve question", "error", ctx.Err())
		return nil
	}
	if err != nil {
		return err
	}
	if !yes {
		_, err := fmt.Fprintf(g.out, "\n  Start it any time with:\n\n    %s\n\n", later)
		return writeErr(err)
	}
	if _, err := fmt.Fprint(g.out, "\n  Starting SchemaBot...\n"); err != nil {
		return writeErr(err)
	}
	ready := func(webhookURL string) {
		if _, err := fmt.Fprintf(g.out, "\n  SchemaBot is planning pull requests. GitHub sends its webhooks to\n  %s\n\n  Open a pull request that edits a file under %s to see a plan.\n  Logs: %s\n  Press Ctrl-C to stop.\n\n", webhookURL, schemaDirForPeople(schemaDir), s.logFile); err != nil {
			slog.Warn("could not print that SchemaBot is ready", "webhook_url", webhookURL, "error", err)
		}
	}
	if err := s.run(ctx, ready); err != nil {
		return fmt.Errorf("SchemaBot stopped: %w. Its logs are in %s; start it again with %s", err, s.logFile, later)
	}
	_, err = fmt.Fprintf(g.out, "\n  Stopped. Start it again with:\n\n    %s\n\n", later)
	return writeErr(err)
}

// schemaDirForPeople is the project's schema directory as a person reads it in
// a sentence: create-app's default when none was given, with a trailing slash.
func schemaDirForPeople(schemaDir string) string {
	if schemaDir == "" {
		schemaDir = createAppSchemaDir
	}
	return strings.TrimSuffix(filepath.ToSlash(schemaDir), "/") + "/"
}
