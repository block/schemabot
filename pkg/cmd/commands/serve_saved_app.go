package commands

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/githubmanifest"
)

// useSavedGitHubApp points a server config that names no GitHub App at the
// App that `schemabot github create-app` saved under credentialsDir, so a first run
// needs no App settings. It changes nothing when the config names an App
// (in github:, in apps:, or through GITHUB_APP_ID) or when no App was saved.
// With several saved Apps it refuses to choose, so the server never runs as
// an App the operator did not pick.
func useSavedGitHubApp(cfg *api.ServerConfig, credentialsDir func() (string, error), logger *slog.Logger) error {
	if cfg.Apps != nil {
		logger.Debug("server config lists apps; not looking for a saved GitHub App")
		return nil
	}
	if !namesNoGitHubApp(cfg.GitHub) {
		logger.Debug("server config has a github section; not looking for a saved GitHub App")
		return nil
	}
	// With no private key in the config, only GITHUB_APP_ID can still name an
	// App. The server resolves the credentials again at startup and reports
	// why they are incomplete there.
	if _, err := cfg.GitHub.ResolveCredentials(); !errors.Is(err, api.ErrGitHubAppNotConfigured) {
		logger.Debug("GITHUB_APP_ID is set; not looking for a saved GitHub App", "error", err)
		return nil
	}

	root, err := credentialsDir()
	if err != nil {
		logger.Debug("no home directory, so no GitHub App saved by schemabot github create-app", "error", err)
		return nil
	}
	saved, err := githubmanifest.FindSaved(root)
	if err != nil {
		return fmt.Errorf("look for a GitHub App saved by schemabot github create-app: %w", err)
	}
	switch len(saved) {
	case 0:
		logger.Debug("no GitHub App saved by schemabot github create-app", "credentials_dir", root)
		return nil
	case 1:
	default:
		return fmt.Errorf("%d GitHub Apps are saved in %s (%s) and the server config names none; set app-id, private-key and webhook-secret in its github: section to name the one to use, or app-id: \"0\" to run without GitHub", len(saved), root, savedSlugs(saved))
	}

	app := saved[0]
	cfg.GitHub.AppID = strconv.FormatInt(app.App.ID, 10)
	cfg.GitHub.PrivateKey = "file:" + app.PrivateKey
	cfg.GitHub.WebhookSecret = "file:" + app.WebhookSecret
	logger.Info("using the GitHub App saved by schemabot github create-app",
		"app_slug", app.App.Slug, "app_id", app.App.ID, "credentials_dir", app.Dir)
	return nil
}

// namesNoGitHubApp reports whether the github: section leaves the App's
// identity and secrets unset. Settings such as the check name do not name an
// App, so they may be set alongside a saved one.
func namesNoGitHubApp(g api.GitHubConfig) bool {
	return g.AppID == "" && g.PrivateKey == "" && g.WebhookSecret == "" && g.PreviousWebhookSecret == ""
}

func savedSlugs(saved []githubmanifest.Saved) string {
	slugs := make([]string, len(saved))
	for i, s := range saved {
		slugs[i] = s.App.Slug
	}
	return strings.Join(slugs, ", ")
}
