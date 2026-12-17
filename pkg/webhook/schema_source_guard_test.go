package webhook

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/ui"
)

func guardTestHandler(t *testing.T, databases map[string]api.DatabaseConfig) *Handler {
	t.Helper()
	service := api.New(nil, &api.ServerConfig{Databases: databases}, nil, testLogger())
	return &Handler{service: service, logger: testLogger()}
}

// A directory listed in databases.<db>.allowed_dirs is server-managed. A PR that
// changes schema files there must always be gated by SchemaBot, even if the
// in-repo schemabot.yaml is missing or was removed — otherwise dropping the
// config would silently land DDL ungated. unmanagedServerManagedSchemaChanges
// is the detection that keeps that case failing closed.
func TestUnmanagedServerManagedSchemaChanges(t *testing.T) {
	const repo = "octocat/hello-world"
	managed := map[string]api.DatabaseConfig{
		"orders": {
			Type:         "mysql",
			AllowedRepos: []string{repo},
			AllowedDirs:  []string{"db/orders/schema"},
		},
	}
	coveringConfig := []ghclient.DiscoveredConfig{{SchemaDir: "db/orders/schema"}}
	managedTwoDirs := map[string]api.DatabaseConfig{
		"orders": {
			Type:         "mysql",
			AllowedRepos: []string{repo},
			AllowedDirs:  []string{"db/orders/schema", "db/orders/v2"},
		},
	}

	cases := []struct {
		name      string
		databases map[string]api.DatabaseConfig
		files     []ghclient.PRFile
		configs   []ghclient.DiscoveredConfig
		want      []string
	}{
		{
			name:      "managed dir, no config -> flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/users.sql", Status: "modified"}},
			want:      []string{"db/orders/schema/users.sql"},
		},
		{
			name:      "managed dir descendant, no config -> flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/sub/users.sql", Status: "added"}},
			want:      []string{"db/orders/schema/sub/users.sql"},
		},
		{
			name:      "managed dir, covered by config -> not flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/users.sql", Status: "modified"}},
			configs:   coveringConfig,
			want:      nil,
		},
		{
			name:      "managed dir descendant, covered by ancestor config -> not flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/sub/users.sql", Status: "modified"}},
			configs:   coveringConfig,
			want:      nil,
		},
		{
			// A repo-root schemabot.yaml (SchemaDir ".") is an ancestor of every
			// directory, so discovery resolves it for schema files in managed
			// subdirectories — it must not be flagged as missing config.
			name:      "root config covers managed subdir file -> not flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/users.sql", Status: "modified"}},
			configs:   []ghclient.DiscoveredConfig{{SchemaDir: "."}},
			want:      nil,
		},
		{
			name:      "removed schema file -> not flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/users.sql", Status: "removed"}},
			want:      nil,
		},
		{
			name:      "outside managed dirs -> not flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/other/schema/x.sql", Status: "modified"}},
			want:      nil,
		},
		{
			// Moving a schema directory: the old config and files are removed and
			// the schema files reappear at the destination alongside the moved
			// config. The destination files are covered by the moved config, so the
			// move is not mistaken for an unmanaged schema change.
			name:      "clean move with config moved alongside -> not flagged",
			databases: managedTwoDirs,
			files: []ghclient.PRFile{
				{Filename: "db/orders/schema/schemabot.yaml", Status: "removed"},
				{Filename: "db/orders/schema/users.sql", Status: "removed"},
				{Filename: "db/orders/v2/users.sql", Status: "added"},
			},
			configs: []ghclient.DiscoveredConfig{{SchemaDir: "db/orders/v2"}},
			want:    nil,
		},
		{
			// Moving schema files to another server-managed directory without moving
			// the config leaves the destination files uncovered, which fails closed.
			name:      "move to managed dir without its config -> flagged",
			databases: managedTwoDirs,
			files: []ghclient.PRFile{
				{Filename: "db/orders/schema/users.sql", Status: "removed"},
				{Filename: "db/orders/v2/users.sql", Status: "added"},
			},
			want: []string{"db/orders/v2/users.sql"},
		},
		{
			// Repointing an environment symlink changes the schema the
			// environment plans, so it needs a managing config like a schema
			// file does.
			name:      "managed dir symlink, no config -> flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/staging", Status: "modified", Symlink: true}},
			want:      []string{"db/orders/schema/staging"},
		},
		{
			name:      "managed dir symlink, covered by config -> not flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/staging", Status: "modified", Symlink: true}},
			configs:   coveringConfig,
			want:      nil,
		},
		{
			name:      "non-schema file -> not flagged",
			databases: managed,
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/README.md", Status: "modified"}},
			want:      nil,
		},
		{
			name:      "open mode (no allowlist) -> not flagged",
			databases: map[string]api.DatabaseConfig{"orders": {Type: "mysql"}},
			files:     []ghclient.PRFile{{Filename: "db/orders/schema/users.sql", Status: "modified"}},
			want:      nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := guardTestHandler(t, tc.databases)
			got := h.unmanagedServerManagedSchemaChanges(repo, tc.files, tc.configs)
			assert.Equal(t, tc.want, got)
		})
	}
}

// The block message must name each unmanaged file and the managed database that
// owns its directory so an operator knows exactly what to restore or offboard.
func TestUnmanagedSchemaDirMessage(t *testing.T) {
	const repo = "octocat/hello-world"
	h := guardTestHandler(t, map[string]api.DatabaseConfig{
		"orders": {Type: "mysql", AllowedRepos: []string{repo}, AllowedDirs: []string{"db/orders/schema"}},
	})

	msg := h.unmanagedSchemaDirMessage(repo, []string{"db/orders/schema/users.sql"})
	assert.Contains(t, msg, "db/orders/schema/users.sql")
	assert.Contains(t, msg, "database `orders`")
	assert.Contains(t, msg, "allowed_dirs")
	assert.Contains(t, msg, "schemabot.yaml")
}

// With more unmanaged files than the message lists, it shows the first few by
// name in sorted order, counts the rest, and ends with the whole remedy on its
// own lines. Each name is code-spanned, so a name holding a backtick cannot end
// its span early.
func TestUnmanagedSchemaDirMessageBoundsTheList(t *testing.T) {
	const repo = "octocat/hello-world"
	h := guardTestHandler(t, unmanagedGuardSixDirDatabases(repo))

	msg := h.unmanagedSchemaDirMessage(repo, unmanagedGuardSixFiles)

	want := "This PR changes schema files under directories SchemaBot manages via server config, but no `schemabot.yaml` config resolves for them:\n" +
		"\n" +
		"- `db/billing/schema/invoices.sql` (database `orders`)\n" +
		"- `db/catalog/schema/items.sql` (database `orders`)\n" +
		"- `db/customers/schema/accounts.sql` (database `orders`)\n" +
		"- `db/inventory/schema/stock.sql` (database `orders`)\n" +
		"- `` db/orders/schema/we`ird.sql `` (database `orders`)\n" +
		"- and 1 more, in `db/shipping/schema`\n" +
		"\n" +
		"Restore the `schemabot.yaml` config for these directories, or ask whoever runs SchemaBot to remove the directory from `allowed_dirs` in the server config to offboard it."
	assert.Equal(t, want, msg)
	assert.NotContains(t, msg, "db/shipping/schema/parcels.sql", "the file past the bound is counted, not named")
}

// A message with no more files than it lists names every one and has no
// "and N more" line, whether it lists one file or exactly as many as it shows.
func TestUnmanagedSchemaDirMessageWithinTheBoundCountsNothing(t *testing.T) {
	const repo = "octocat/hello-world"
	h := guardTestHandler(t, unmanagedGuardSixDirDatabases(repo))
	sorted := slices.Sorted(slices.Values(unmanagedGuardSixFiles))

	for _, files := range [][]string{sorted[:1], sorted[:maxUnmanagedSchemaFilesShown]} {
		msg := h.unmanagedSchemaDirMessage(repo, files)

		for _, f := range files {
			assert.Contains(t, msg, ui.CodeSpan(f))
		}
		assert.NotContains(t, msg, "more")
	}
}

// When the files past the list are in directories the list does not show, the
// "and N more" line names those directories, so the remedy for "these
// directories" reaches each of them. It names at most five and counts the rest.
func TestUnmanagedSchemaDirMessageNamesTheDirectoriesOfHiddenFiles(t *testing.T) {
	const repo = "octocat/hello-world"
	h := guardTestHandler(t, unmanagedGuardSixDirDatabases(repo))
	billing := make([]string, 0, 8)
	for i := range 8 {
		billing = append(billing, fmt.Sprintf("db/billing/schema/t%d.sql", i))
	}

	tests := []struct {
		name     string
		files    []string
		wantMore string
	}{
		{
			name:     "a directory past the list",
			files:    append(slices.Clone(billing), "db/shipping/schema/parcels.sql"),
			wantMore: "- and 4 more, in `db/billing/schema` and `db/shipping/schema`\n",
		},
		{
			name: "more directories than it names",
			files: append(slices.Clone(billing[:5]),
				"db/a/schema/x.sql", "db/b/schema/x.sql", "db/c/schema/x.sql",
				"db/d/schema/x.sql", "db/e/schema/x.sql", "db/f/schema/x.sql", "db/g/schema/x.sql", "db/h/schema/x.sql"),
			wantMore: "- and 8 more, in `db/billing/schema`, `db/c/schema`, `db/d/schema`, `db/e/schema`, `db/f/schema` and 2 other directories\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := h.unmanagedSchemaDirMessage(repo, tt.files)

			assert.Contains(t, msg, tt.wantMore)
		})
	}
}

// The block's Check Run summary is the message as built: it keeps its line
// breaks and its whole remedy sentence instead of being flattened to one line
// and cut short, however many directories the PR leaves unmanaged.
func TestUnmanagedSchemaDirCheckRunKeepsListAndRemedy(t *testing.T) {
	const repo = "octocat/hello-world"
	cfg := nonAggregateConfig()
	cfg.Databases = unmanagedGuardSixDirDatabases(repo)
	h, mux, client := newFoldHandler(t, cfg, &foldCheckStore{})
	serveHeadSHA(t, mux, "abc123")
	type checkRun struct {
		Output struct {
			Summary string `json:"summary"`
		} `json:"output"`
	}
	checkRuns := make(chan checkRun, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var posted checkRun
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&posted))
		checkRuns <- posted
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprint(w, `{"id":39}`)
	})

	h.failClosedOnUnmanagedSchemaDir(t.Context(), client, repo, 1, "abc123", "pull_request", unmanagedGuardSixFiles)

	require.Len(t, checkRuns, 1)
	summary := (<-checkRuns).Output.Summary
	assert.Equal(t, h.unmanagedSchemaDirMessage(repo, unmanagedGuardSixFiles), summary)
	assert.Contains(t, summary, "- `db/billing/schema/invoices.sql` (database `orders`)\n- `db/catalog/schema/items.sql`")
	assert.Contains(t, summary, "- and 1 more, in `db/shipping/schema`\n\nRestore the `schemabot.yaml` config for these directories, or ask whoever runs SchemaBot to remove the directory from `allowed_dirs` in the server config to offboard it.")
	assert.NotContains(t, summary, "&#96;", "the summary keeps its code spans instead of escaping their backticks")
}

// unmanagedGuardSixFiles is one schema file in each of six managed
// directories, one with a backtick in its name. Sorted, the last file is past
// the bound on how many the message names.
var unmanagedGuardSixFiles = []string{
	"db/orders/schema/we`ird.sql",
	"db/billing/schema/invoices.sql",
	"db/catalog/schema/items.sql",
	"db/customers/schema/accounts.sql",
	"db/inventory/schema/stock.sql",
	"db/shipping/schema/parcels.sql",
}

// unmanagedGuardSixDirDatabases is a server config whose one database manages
// the directory of each file in unmanagedGuardSixFiles.
func unmanagedGuardSixDirDatabases(repo string) map[string]api.DatabaseConfig {
	return map[string]api.DatabaseConfig{
		"orders": {Type: "mysql", AllowedRepos: []string{repo}, AllowedDirs: []string{
			"db/orders/schema", "db/billing/schema", "db/catalog/schema",
			"db/customers/schema", "db/inventory/schema", "db/shipping/schema",
		}},
	}
}

func TestDatabaseForSchemaPath(t *testing.T) {
	const repo = "octocat/hello-world"
	cfg := &api.ServerConfig{Databases: map[string]api.DatabaseConfig{
		"orders": {Type: "mysql", AllowedRepos: []string{repo}, AllowedDirs: []string{"db/orders/schema"}},
	}}

	name, ok := cfg.DatabaseForSchemaPath(repo, "db/orders/schema/users.sql")
	require.True(t, ok)
	assert.Equal(t, "orders", name)

	_, ok = cfg.DatabaseForSchemaPath(repo, "db/other/schema/x.sql")
	assert.False(t, ok)

	_, ok = cfg.DatabaseForSchemaPath("other/repo", "db/orders/schema/users.sql")
	assert.False(t, ok)
}
