package commands

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/localruntime"
	"github.com/block/schemabot/pkg/serve"
)

// LocalCmd contains local runtime operations.
type LocalCmd struct {
	Managed LocalManagedCmd `cmd:"" hidden:"" help:"Internal supervised runtime child" group:"commands"`
	Status  LocalStatusCmd  `cmd:"" help:"Inspect local runtime without starting it" group:"commands"`
	Stop    LocalStopCmd    `cmd:"" help:"Drain and stop local runtime" group:"commands"`
	Serve   LocalServeCmd   `cmd:"" hidden:"" help:"Run an authenticated local runtime in the foreground" group:"commands"`
}

// LocalServeCmd runs with explicit configuration and a private bearer token.
type LocalServeCmd struct {
	Config    string `required:"" type:"path" help:"Local runtime YAML configuration"`
	TokenFile string `required:"" type:"path" help:"Private file containing a randomly generated bearer token"`
	Listen    string `default:"127.0.0.1:0" help:"Numeric loopback address and port (0 allocates a port)"`
}

// Run leaves stdout for the ready record and writes diagnostic logs to stderr.
func (cmd *LocalServeCmd) Run(ctx context.Context, g *Globals) error {
	data, err := readPrivateLocalFile(cmd.Config)
	if err != nil {
		return fmt.Errorf("read local configuration: %w", err)
	}

	cfg, err := parseLocalConfig(data)
	if err != nil {
		return err
	}
	token, err := readPrivateLocalFile(cmd.TokenFile)
	if err != nil {
		return fmt.Errorf("read local token: %w", err)
	}
	return runLocalServer(ctx, cfg, strings.TrimSpace(string(token)), cmd.Listen, 0, g, func(endpoint string) error {
		return json.NewEncoder(os.Stdout).Encode(struct {
			State    string `json:"state"`
			Endpoint string `json:"endpoint"`
		}{State: "ready", Endpoint: endpoint})
	})
}

// Check the same descriptor we read so permission validation cannot race a
// replacement between stat and open. Neither configuration nor tokens are logged.
func readPrivateLocalFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer utils.CloseAndLog(f)
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("inspect %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s must be a regular file", path)
	}
	if info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("%s must be private; run chmod 600 on this file", path)
	}
	data, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if len(data) > 1<<20 {
		return nil, fmt.Errorf("%s exceeds the 1 MiB file size limit", path)
	}
	return data, nil
}

func parseLocalConfig(data []byte) (api.ServerConfig, error) {
	cfg, err := api.ParseServerConfig(data)
	if err != nil {
		return api.ServerConfig{}, fmt.Errorf("parse local configuration: %w", err)
	}
	return *cfg, nil
}

// managedRuntimeIdleTimeout is how long a runtime the CLI started waits,
// serving no request and holding no unsettled apply, before it stops itself.
// The next command starts it again, on that command's build, so an idle
// runtime neither holds its memory and connections nor outlives an upgrade.
const managedRuntimeIdleTimeout = 30 * time.Minute

func runLocalServer(ctx context.Context, cfg api.ServerConfig, token, address string, idleTimeout time.Duration, g *Globals, ready func(string) error, register ...func(localruntime.PrepareConfig)) error {
	logger := newServerLogger(os.Stderr, g.Version)
	slog.SetDefault(logger)
	options := serve.LocalOptions{Address: address, Token: token, Ready: ready, IdleTimeout: idleTimeout}
	if len(register) > 0 {
		options.RegisterConfig = register[0]
	}
	return serve.RunLocal(ctx, cfg, options, serve.WithLogger(logger), serve.WithBuildInfo(g.Version, g.Commit, g.Date))
}

type LocalManagedCmd struct {
	Directory  string `required:"" type:"path"`
	Generation string `required:""`
}

func (cmd *LocalManagedCmd) Run(ctx context.Context, g *Globals) error {
	return localruntime.Run(ctx, cmd.Directory, cmd.Generation, func(ctx context.Context, path, token string, ready func(string, localruntime.PrepareConfig) error) error {
		data, err := localruntime.ReadPrivate(path)
		if err != nil {
			return err
		}
		cfg, err := parseLocalConfig(data)
		if err != nil {
			return err
		}
		// RunLocal registers the updater before Ready. Synchronize the handoff so
		// callbacks remain safe if server startup later moves between goroutines.
		var mu sync.Mutex
		var prepare localruntime.PrepareConfig
		return runLocalServer(ctx, cfg, token, "127.0.0.1:0", managedRuntimeIdleTimeout, g, func(endpoint string) error {
			mu.Lock()
			p := prepare
			mu.Unlock()
			if p == nil {
				return fmt.Errorf("local registration must be initialized before readiness")
			}
			return ready(endpoint, p)
		}, func(p localruntime.PrepareConfig) {
			mu.Lock()
			defer mu.Unlock()
			prepare = p
		})
	})
}

type LocalStatusCmd struct {
	ID string `arg:"" optional:"" help:"Runtime ID (defaults to the selected profile’s local runtime)"`
}

func (cmd *LocalStatusCmd) Run(ctx context.Context, g *Globals) error {
	id, err := resolveLocalRuntimeID(cmd.ID, g.Profile)
	if err != nil {
		return err
	}
	dir, err := localruntime.Directory(id)
	if err != nil {
		return err
	}
	r, err := (localruntime.Manager{Dir: dir}).Status(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(r)
}

type LocalStopCmd struct {
	ID string `arg:"" optional:"" help:"Runtime ID (defaults to the selected profile’s local runtime)"`
}

func (cmd *LocalStopCmd) Run(ctx context.Context, g *Globals) error {
	id, err := resolveLocalRuntimeID(cmd.ID, g.Profile)
	if err != nil {
		return err
	}
	dir, err := localruntime.Directory(id)
	if err != nil {
		return err
	}
	if err := (localruntime.Manager{Dir: dir}).Stop(ctx); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		State string `json:"state"`
	}{State: "stopped"})
}

// Explicit runtime IDs remain independent of profiles, including remote ones.
// Only an unconfigured selection may fall back to the conventional local ID.
func resolveLocalRuntimeID(id, profileFlag string) (string, error) {
	if id != "" {
		return id, nil
	}
	cfg, err := client.LoadConfig()
	if err != nil {
		return "", err
	}
	selection := client.ResolveProfile(cfg, profileFlag)
	name := selection.Name
	profile, exists := cfg.Profiles[name]
	if !exists {
		if selection.Configured() || len(cfg.Profiles) > 0 {
			return "", fmt.Errorf("unknown profile %q; select a local profile or provide a runtime ID", name)
		}
		return "local", nil
	}
	if profile.LocalRuntime == "" {
		return "", fmt.Errorf("profile %q does not select a local runtime; provide a runtime ID or select a local profile", name)
	}
	if profile.Endpoint != "" || profile.Token != "" || profile.RefreshToken != "" || profile.OIDC != nil {
		return "", fmt.Errorf("profile %q mixes a local runtime with remote connection settings; provide a runtime ID or select an unambiguous local profile", name)
	}
	return profile.LocalRuntime, nil
}
