package github

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// registerConfigTree lists a complete repository tree holding a schemabot.yaml
// at each of the given paths, and serves the content of those in contents.
// A path with no content answers every read with a server error.
func registerConfigTree(t *testing.T, mux *http.ServeMux, contents map[string]string) {
	t.Helper()
	entries := make([]any, 0, len(contents))
	for configPath, content := range contents {
		entries = append(entries, map[string]any{"path": configPath, "type": "blob", "sha": "blob-" + configPath})
		endpoint := "/repos/octocat/hello-world/contents/" + configPath
		if content == "" {
			mux.HandleFunc("GET "+endpoint, func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "internal server error", http.StatusInternalServerError)
			})
			continue
		}
		registerFileContent(t, mux, endpoint, content)
	}
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": entries}))
	})
}

// A repository with two configs where GitHub fails to return one is not a
// repository with one config. The search fails with the read error, which a
// retry can fix, instead of answering with the config it did read, which would
// hide that another database exists. When every read fails, the answer is
// still the read error and never a claim that the configs are invalid.
func TestFindConfigInRepoFailsWhenAConfigCannotBeRead(t *testing.T) {
	setGitHubUnavailableReadRetryDelay(t, time.Millisecond)

	t.Run("one of two configs", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerConfigTestPullRequest(t, mux)
		registerConfigTree(t, mux, map[string]string{
			"orders/schemabot.yaml":  "database: orders\ntype: mysql\n",
			"billing/schemabot.yaml": "",
		})
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

		config, _, _, err := ic.FindConfigInRepo(t.Context(), "octocat/hello-world", 1)

		assert.Nil(t, config, "the config that was read must not stand in for the one that was not")
		readErr, ok := errors.AsType[*ConfigReadError](err)
		require.True(t, ok, "want a *ConfigReadError, got %v", err)
		assert.Equal(t, "billing/schemabot.yaml", readErr.Path)
		assert.NotErrorIs(t, err, ErrInvalidConfig)
		assert.NotErrorIs(t, err, ErrNoConfig)
	})

	t.Run("every config", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerConfigTestPullRequest(t, mux)
		registerConfigTree(t, mux, map[string]string{
			"orders/schemabot.yaml":  "",
			"billing/schemabot.yaml": "",
		})
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

		_, _, _, err := ic.FindConfigInRepo(t.Context(), "octocat/hello-world", 1)

		_, ok := errors.AsType[*ConfigReadError](err)
		require.True(t, ok, "want a *ConfigReadError, got %v", err)
		assert.NotErrorIs(t, err, ErrInvalidConfig)
	})

	t.Run("a config that does not parse", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerConfigTestPullRequest(t, mux)
		registerConfigTree(t, mux, map[string]string{
			"orders/schemabot.yaml": "database: [orders\n",
		})
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

		_, _, invalid, err := ic.FindConfigInRepo(t.Context(), "octocat/hello-world", 1)

		require.ErrorIs(t, err, ErrInvalidConfig)
		_, isRead := errors.AsType[*ConfigReadError](err)
		assert.False(t, isRead)
		require.Len(t, invalid, 1)
		assert.Equal(t, "orders/schemabot.yaml", invalid[0].Path)
	})

	// A file the tree lists and GitHub answers with not-found is an answer
	// about the file, not a failed read, so it is listed as invalid and the
	// discovery carries on.
	t.Run("a listed config GitHub answers not-found", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerFileContent(t, mux, "/repos/octocat/hello-world/contents/orders/schemabot.yaml", "database: orders\ntype: mysql\n")
		mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
				map[string]any{"path": "orders/schemabot.yaml", "type": "blob", "sha": "blob-orders"},
				map[string]any{"path": "billing/schemabot.yaml", "type": "blob", "sha": "blob-billing"},
			}}))
		})
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

		result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

		require.NoError(t, err)
		require.Len(t, result.ValidConfigs, 1)
		assert.Equal(t, "orders/schemabot.yaml", result.ValidConfigs[0].Path)
		require.Len(t, result.InvalidConfigs, 1)
		assert.Equal(t, "billing/schemabot.yaml", result.InvalidConfigs[0].Path)
		assert.Equal(t, ErrNoConfig.Error(), result.InvalidConfigs[0].Error)
	})
}

// A lookup by database name fails with the read error when the only config
// cannot be read, and never reports the config as invalid. A config that was
// read and does not parse is still reported as invalid.
func TestFindConfigByDatabaseNameInRepoKeepsReadFailuresApartFromInvalidConfigs(t *testing.T) {
	setGitHubUnavailableReadRetryDelay(t, time.Millisecond)

	t.Run("a config that cannot be read", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerConfigTestPullRequest(t, mux)
		registerConfigTree(t, mux, map[string]string{"orders/schemabot.yaml": ""})
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

		_, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "orders")

		readErr, ok := errors.AsType[*ConfigReadError](err)
		require.True(t, ok, "want a *ConfigReadError, got %v", err)
		assert.Equal(t, "orders/schemabot.yaml", readErr.Path)
		assert.NotErrorIs(t, err, ErrInvalidConfig)
		assert.ErrorIs(t, err, ErrGitHubUnavailable)
	})

	t.Run("another config cannot be read", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerConfigTestPullRequest(t, mux)
		registerConfigTree(t, mux, map[string]string{
			"orders/schemabot.yaml":  "database: orders\ntype: mysql\n",
			"billing/schemabot.yaml": "",
		})
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

		config, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "orders")

		assert.Nil(t, config)
		_, ok := errors.AsType[*ConfigReadError](err)
		assert.True(t, ok, "want a *ConfigReadError, got %v", err)
	})

	t.Run("a config that does not parse", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerConfigTestPullRequest(t, mux)
		registerConfigTree(t, mux, map[string]string{"orders/schemabot.yaml": "database: [orders\n"})
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

		_, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "orders")

		require.ErrorIs(t, err, ErrInvalidConfig)
		_, isRead := errors.AsType[*ConfigReadError](err)
		assert.False(t, isRead)
	})
}

// A repository too large for one tree listing is searched through its
// configured schema directories. A config there that GitHub cannot return fails
// the discovery with the read error instead of being listed as invalid.
func TestFindAllConfigsInConfiguredDirsFailsWhenAConfigCannotBeRead(t *testing.T) {
	setGitHubUnavailableReadRetryDelay(t, time.Millisecond)

	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "internal server error", http.StatusInternalServerError)
	})
	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	readErr, ok := errors.AsType[*ConfigReadError](err)
	require.True(t, ok, "want a *ConfigReadError, got %v", err)
	assert.Equal(t, "apps/widgets/schema/schemabot.yaml", readErr.Path)
	assert.Nil(t, result, "no partial discovery is returned, so no config is recorded as invalid")
}
