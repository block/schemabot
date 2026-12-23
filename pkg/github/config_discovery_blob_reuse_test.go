package github

import (
	"encoding/base64"
	"encoding/json"
	"maps"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	reuseCommitA = strings.Repeat("a", 40)
	reuseCommitB = strings.Repeat("b", 40)
)

// reuseFile is one schemabot.yaml at one commit of the fake repository.
type reuseFile struct {
	// listed is the blob SHA the tree listing reports for the path.
	listed string
	mode   string
	// served is the content a read of the path returns at the commit.
	served string
}

func regularConfig(content string) reuseFile {
	return reuseFile{listed: gitBlobSHA(content), mode: "100644", served: content}
}

// symlinkConfig is a config that is a symbolic link: the listing names the
// link's own blob, which holds the target path, while a read returns the
// target file's content at the commit.
func symlinkConfig(target, served string) reuseFile {
	return reuseFile{listed: gitBlobSHA(target), mode: gitSymlinkMode, served: served}
}

func configYAML(database string) string {
	return "database: " + database + "\ntype: mysql\n"
}

// serveConfigReads answers Contents reads of the configs in commits and counts
// the reads of each path.
func serveConfigReads(t *testing.T, mux *http.ServeMux, commits map[string]map[string]reuseFile) map[string]*atomic.Int64 {
	t.Helper()
	reads := map[string]*atomic.Int64{}
	for _, files := range commits {
		for configPath := range files {
			reads[configPath] = &atomic.Int64{}
		}
	}
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/{path...}", func(w http.ResponseWriter, r *http.Request) {
		configPath := r.PathValue("path")
		file, ok := commits[r.URL.Query().Get("ref")][configPath]
		if !ok {
			http.NotFound(w, r)
			return
		}
		reads[configPath].Add(1)
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type:     new("file"),
			Path:     new(configPath),
			Encoding: new("base64"),
			Content:  new(base64.StdEncoding.EncodeToString([]byte(file.served))),
			SHA:      new(gitBlobSHA(file.served)),
		}))
	})
	return reads
}

// newReuseClient serves a recursive tree listing and Contents reads of the
// configs in commits, and returns a client for it with the read counts.
func newReuseClient(t *testing.T, commits map[string]map[string]reuseFile) (*InstallationClient, map[string]*atomic.Int64) {
	t.Helper()
	client, mux := setupConfigTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/{commit}", func(w http.ResponseWriter, r *http.Request) {
		var tree []any
		for configPath, file := range commits[r.PathValue("commit")] {
			tree = append(tree, map[string]any{"path": configPath, "type": "blob", "mode": file.mode, "sha": file.listed})
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": tree}))
	})
	reads := serveConfigReads(t, mux, commits)
	return NewInstallationClient(client, discardLogger()), reads
}

func readCounts(reads map[string]*atomic.Int64) map[string]int64 {
	counts := make(map[string]int64, len(reads))
	for configPath, n := range reads {
		counts[configPath] = n.Load()
	}
	return counts
}

func databasesByPath(result *FindAllConfigsResult) map[string]string {
	databases := make(map[string]string, len(result.ValidConfigs))
	for _, discovered := range result.ValidConfigs {
		databases[discovered.Path] = discovered.Config.Database
	}
	return databases
}

// Discovery lists every config in the repository on each default-branch push,
// and each push is a new commit. A config whose blob did not change since an
// earlier commit is served from the blob cache, so the second discovery reads
// only the config whose blob changed and the symbolic link, whose listing
// names the link's own blob and not the content a read returns. An unchanged
// config that is invalid is reported the same way at both commits.
func TestFindAllConfigsReadsAnUnchangedConfigBlobOnlyOnce(t *testing.T) {
	atA := map[string]reuseFile{
		"svc/a/schemabot.yaml":    regularConfig(configYAML("alpha")),
		"svc/b/schemabot.yaml":    regularConfig(configYAML("bravo")),
		"svc/c/schemabot.yaml":    regularConfig(configYAML("charlie")),
		"svc/bad/schemabot.yaml":  regularConfig("database: broken\n"),
		"svc/link/schemabot.yaml": symlinkConfig("../a/schemabot.yaml", configYAML("linked")),
	}
	atB := maps.Clone(atA)
	atB["svc/c/schemabot.yaml"] = regularConfig(configYAML("charlie2"))
	atB["svc/link/schemabot.yaml"] = symlinkConfig("../a/schemabot.yaml", configYAML("linked2"))
	commits := map[string]map[string]reuseFile{reuseCommitA: atA, reuseCommitB: atB}
	ic, reads := newReuseClient(t, commits)

	first, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", reuseCommitA)
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{
		"svc/a/schemabot.yaml": 1, "svc/b/schemabot.yaml": 1, "svc/c/schemabot.yaml": 1,
		"svc/bad/schemabot.yaml": 1, "svc/link/schemabot.yaml": 1,
	}, readCounts(reads), "the first commit reads every config once")
	assert.Equal(t, map[string]string{
		"svc/a/schemabot.yaml": "alpha", "svc/b/schemabot.yaml": "bravo",
		"svc/c/schemabot.yaml": "charlie", "svc/link/schemabot.yaml": "linked",
	}, databasesByPath(first))
	require.Len(t, first.InvalidConfigs, 1)

	second, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", reuseCommitB)
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{
		"svc/a/schemabot.yaml": 1, "svc/b/schemabot.yaml": 1, "svc/c/schemabot.yaml": 2,
		"svc/bad/schemabot.yaml": 1, "svc/link/schemabot.yaml": 2,
	}, readCounts(reads), "the second commit reads only the changed config and the symlink")
	assert.Equal(t, map[string]string{
		"svc/a/schemabot.yaml": "alpha", "svc/b/schemabot.yaml": "bravo",
		"svc/c/schemabot.yaml": "charlie2", "svc/link/schemabot.yaml": "linked2",
	}, databasesByPath(second))
	assert.Equal(t, first.InvalidConfigs, second.InvalidConfigs)
}

// A config that is a symbolic link is always read from GitHub, even when the
// link's own blob is in the blob cache. Resolving symlinks elsewhere caches
// that blob, whose content is the target path, so serving it would parse
// "../a/schemabot.yaml" as the config and report a valid linked config as
// invalid.
func TestFindAllConfigsReadsASymlinkConfigWhoseBlobIsCached(t *testing.T) {
	link := symlinkConfig("../a/schemabot.yaml", configYAML("linked"))
	ic, reads := newReuseClient(t, map[string]map[string]reuseFile{reuseCommitA: {"svc/link/schemabot.yaml": link}})
	ic.blobs.put("octocat/hello-world", link.listed, "../a/schemabot.yaml")

	result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", reuseCommitA)

	require.NoError(t, err)
	assert.Empty(t, result.InvalidConfigs)
	assert.Equal(t, map[string]string{"svc/link/schemabot.yaml": "linked"}, databasesByPath(result))
	assert.Equal(t, map[string]int64{"svc/link/schemabot.yaml": 1}, readCounts(reads), "the link is read from GitHub, never from its cached blob")
}

// A config served from the blob cache during discovery is recorded in the
// commit's config index, so a later read of the same path at that commit
// costs no request (AV-15).
func TestFindAllConfigsIndexesAConfigServedFromTheBlobCache(t *testing.T) {
	config := regularConfig(configYAML("alpha"))
	ic, reads := newReuseClient(t, map[string]map[string]reuseFile{
		reuseCommitA: {"svc/a/schemabot.yaml": config},
		reuseCommitB: {"svc/a/schemabot.yaml": config},
	})
	for _, commit := range []string{reuseCommitA, reuseCommitB} {
		_, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", commit)
		require.NoError(t, err)
	}

	got, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "svc/a/schemabot.yaml", reuseCommitB)

	require.NoError(t, err)
	assert.Equal(t, "alpha", got.Database)
	assert.Equal(t, map[string]int64{"svc/a/schemabot.yaml": 1}, readCounts(reads), "only the first commit's discovery reads the config")
}

// A repository GitHub cannot list in full is searched through its configured
// schema directories. A config there whose blob did not change since an
// earlier commit is not read again.
func TestFindAllConfigsInConfiguredDirsReadsAnUnchangedConfigBlobOnlyOnce(t *testing.T) {
	config := regularConfig(configYAML("widgets"))
	commits := map[string]map[string]reuseFile{
		reuseCommitA: {"apps/schemabot.yaml": config},
		reuseCommitB: {"apps/schemabot.yaml": config},
	}
	client, mux := setupConfigTestGitHubServer(t)
	for commit := range commits {
		appsTree := "tree-apps-" + commit
		mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/"+commit, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("recursive") == "1" {
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"truncated": true, "tree": []any{}}))
				return
			}
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
				map[string]any{"path": "apps", "type": "tree", "sha": appsTree},
			}}))
		})
		mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/"+appsTree, func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
				map[string]any{"path": "schemabot.yaml", "type": "blob", "mode": config.mode, "sha": config.listed},
			}}))
		})
	}
	reads := serveConfigReads(t, mux, commits)
	ic := NewInstallationClient(client, discardLogger())
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps"))

	for _, commit := range []string{reuseCommitA, reuseCommitB} {
		result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", commit)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"apps/schemabot.yaml": "widgets"}, databasesByPath(result))
	}

	assert.Equal(t, map[string]int64{"apps/schemabot.yaml": 1}, readCounts(reads),
		"the config is read at the first commit and served from the blob cache at the second")
}
