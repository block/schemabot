package github

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// schemaRequestClient serves a pull request whose schema root holds the given
// namespace directories, each with one schema file.
func schemaRequestClient(t *testing.T, namespaces ...string) *InstallationClient {
	t.Helper()
	const repo = "/repos/octocat/hello-world"
	fileContent := base64.StdEncoding.EncodeToString([]byte("CREATE TABLE t (id INT PRIMARY KEY);"))
	writeJSON := func(w http.ResponseWriter, body any) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+repo+"/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"number": 1, "state": "open",
			"head": map[string]any{"ref": "feature", "sha": quotaReserveTestHeadSHA},
			"base": map[string]any{"ref": "main", "sha": "base-sha"}})
	})
	mux.HandleFunc("GET "+repo+"/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, []any{})
	})
	mux.HandleFunc("GET "+repo+"/contents/{path...}", func(w http.ResponseWriter, r *http.Request) {
		contentPath := r.PathValue("path")
		switch {
		case contentPath == "schema":
			var entries []any
			for _, namespace := range namespaces {
				entries = append(entries, map[string]any{"type": "dir", "name": namespace, "path": "schema/" + namespace})
			}
			writeJSON(w, entries)
		case strings.HasSuffix(contentPath, "/t.sql"):
			writeJSON(w, map[string]any{"type": "file", "name": "t.sql", "path": contentPath, "encoding": "base64", "content": fileContent})
		case strings.Count(contentPath, "/") == 1 && strings.HasPrefix(contentPath, "schema/") && contentPath != "schema/staging":
			writeJSON(w, []any{map[string]any{"type": "file", "name": "t.sql", "path": contentPath + "/t.sql", "sha": "blob-" + contentPath}})
		default:
			http.NotFound(w, r)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(server.Client())
	client.DisableRateLimitCheck = true
	baseURL, err := url.Parse(server.URL + "/")
	require.NoError(t, err)
	client.BaseURL = baseURL
	return NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// The plan request carries the config's ignore_namespaces, resolved for the
// environment, whether or not a directory matched an entry. IgnoredNamespaces
// stays the entries that removed a directory, which is what the plan comment
// discloses.
func TestCreateSchemaRequestForConfigCarriesIgnoreNamespacesWithoutTheirDirectories(t *testing.T) {
	config := &SchemabotConfig{Database: "app", Type: "postgres", IgnoreNamespaces: []string{"ns85", "scratch_{env}"}}

	t.Run("directory gone", func(t *testing.T) {
		ic := schemaRequestClient(t, "keep")
		result, err := ic.CreateSchemaRequestForConfig(t.Context(), "octocat/hello-world", 1, "staging", config, "schema", nil)
		require.NoError(t, err)

		assert.Empty(t, result.IgnoredNamespaces)
		assert.Equal(t, []string{"ns85", "scratch_staging"}, result.IgnoreNamespaces)
		assert.Contains(t, result.SchemaFiles, "keep")
	})

	t.Run("directory present", func(t *testing.T) {
		ic := schemaRequestClient(t, "keep", "ns85")
		result, err := ic.CreateSchemaRequestForConfig(t.Context(), "octocat/hello-world", 1, "staging", config, "schema", nil)
		require.NoError(t, err)

		assert.Equal(t, []string{"ns85"}, result.IgnoredNamespaces)
		assert.Equal(t, []string{"ns85", "scratch_staging"}, result.IgnoreNamespaces)
		assert.NotContains(t, result.SchemaFiles, "ns85")
	})
}
