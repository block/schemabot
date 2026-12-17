package github

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file run config discovery for a pull request shaped like
// a large onboarding change against a fake GitHub that answers every request
// after a fixed latency, so the number of requests discovery sends decides
// whether it finishes inside the webhook processing deadline (AV-15).
//
// The repository has two schema roots, each with a schemabot.yaml, a shared
// base directory of schema files, and environment directories whose namespace
// entries are symlinks into the base directory. The pull request adds those
// symlinks and deletes a legacy tree of .sql files that sits under no schema
// directory the server manages.

const (
	budgetRepo       = "octocat/hello-world"
	budgetHeadSHA    = "6e4d5c3b2a1f0e9d8c7b6a5f4e3d2c1b0a9f8e7d"
	budgetRootOrders = "svc/app/schema"
	budgetRootLedger = "svc/billing/schema"
	budgetLegacyDir  = "svc/app/resources/legacy-sql"
)

var (
	budgetRoots      = []string{budgetRootOrders, budgetRootLedger}
	budgetEnvs       = []string{"sandbox", "staging", "production"}
	budgetNamespaces = []string{"orders", "users", "ledger", "audit"}
)

// budgetShape is one pull request against the fake repository.
type budgetShape struct {
	files []map[string]any
	// hints is what the server's directory configuration provably covers, or
	// nil when it does not cover the repository. An empty, non-nil list is a
	// server where no database the repository may manage names a directory.
	hints []string
}

// budgetRepoTree is the repository at the pull request head: path to the
// symlink target, or "" for a regular file with the content in contents.
type budgetRepoTree struct {
	targets  map[string]string
	contents map[string]string
}

func newBudgetRepoTree() budgetRepoTree {
	tree := budgetRepoTree{targets: map[string]string{}, contents: map[string]string{}}
	for i, root := range budgetRoots {
		tree.contents[root+"/schemabot.yaml"] = fmt.Sprintf("database: db%d\ntype: mysql\n", i)
		for _, ns := range budgetNamespaces {
			tree.contents[fmt.Sprintf("%s/base/%s/t.sql", root, ns)] = "CREATE TABLE t (id INT);\n"
			for _, env := range budgetEnvs {
				tree.targets[fmt.Sprintf("%s/%s/%s", root, env, ns)] = "../base/" + ns
			}
		}
	}
	return tree
}

func (b budgetRepoTree) blobSHAs() (shaByPath map[string]string, contentBySHA map[string]string) {
	shaByPath, contentBySHA = map[string]string{}, map[string]string{}
	for p, content := range b.contents {
		sha := gitBlobSHA(content)
		shaByPath[p], contentBySHA[sha] = sha, content
	}
	for p, target := range b.targets {
		sha := gitBlobSHA(target)
		shaByPath[p], contentBySHA[sha] = sha, target
	}
	return shaByPath, contentBySHA
}

// symlinkFiles lists the symlinks the pull request adds under roots.
func symlinkFiles(roots []string) []map[string]any {
	var files []map[string]any
	for _, root := range roots {
		for _, env := range budgetEnvs {
			for _, ns := range budgetNamespaces {
				files = append(files, map[string]any{"filename": fmt.Sprintf("%s/%s/%s", root, env, ns), "status": "added", "additions": 1, "deletions": 0})
			}
		}
	}
	return files
}

// legacyFiles lists the .sql files the pull request deletes from a tree under
// no managed schema directory: dirs directories of perDir files each.
func legacyFiles(dirs, perDir int) []map[string]any {
	var files []map[string]any
	for d := range dirs {
		for f := range perDir {
			files = append(files, map[string]any{"filename": fmt.Sprintf("%s/g%d/V%03d__change.sql", budgetLegacyDir, d, f), "status": "removed", "additions": 0, "deletions": 20})
		}
	}
	return files
}

// budgetRequests counts the requests the fake served, by kind.
type budgetRequests struct {
	mu     sync.Mutex
	byKind map[string]int
	probes []string
}

func (r *budgetRequests) record(kind, detail string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byKind[kind]++
	if kind == "contents" {
		r.probes = append(r.probes, detail)
	}
}

func (r *budgetRequests) total() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	total := 0
	for _, n := range r.byKind {
		total += n
	}
	return total
}

func (r *budgetRequests) count(kind string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byKind[kind]
}

func (r *budgetRequests) probed(dir string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.probes, configPathForDir(dir))
}

// serveBudgetRepo serves the pull request and the repository at its head with
// latency on every request. Requests that find the context already ended are
// answered with nothing, as a connection the caller gave up on would be.
func serveBudgetRepo(t *testing.T, tree budgetRepoTree, shape budgetShape, latency time.Duration) (*InstallationClient, *budgetRequests) {
	t.Helper()
	client, mux := setupRateLimitedTestGitHubServer(t)
	requests := &budgetRequests{byKind: map[string]int{}}
	wait := func(w http.ResponseWriter, r *http.Request, kind, detail string) bool {
		requests.record(kind, detail)
		select {
		case <-time.After(latency):
			return true
		case <-r.Context().Done():
			w.WriteHeader(http.StatusRequestTimeout)
			return false
		}
	}
	respond := func(w http.ResponseWriter, v any) {
		require.NoError(t, json.NewEncoder(w).Encode(v))
	}
	shaByPath, contentBySHA := tree.blobSHAs()
	modes := map[string]string{}
	for p := range tree.targets {
		modes[p] = gitSymlinkMode
	}

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, r *http.Request) {
		if !wait(w, r, "pull", "") {
			return
		}
		respond(w, map[string]any{
			"number": 1, "state": "open", "user": map[string]any{"login": "octocat"},
			"head": map[string]any{"sha": budgetHeadSHA, "ref": "feature"},
			"base": map[string]any{"sha": "stale-base-sha", "ref": "main"},
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, r *http.Request) {
		if !wait(w, r, "files", "") {
			return
		}
		respond(w, shape.files)
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, r *http.Request) {
		if !wait(w, r, "ref", "") {
			return
		}
		respond(w, map[string]any{"ref": "refs/heads/main", "object": map[string]any{"type": "commit", "sha": "tip-sha"}})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/{basehead}", func(w http.ResponseWriter, r *http.Request) {
		if !wait(w, r, "compare", "") {
			return
		}
		if strings.Contains(r.Header.Get("Accept"), "diff") {
			var diff strings.Builder
			for _, file := range shape.files {
				name := file["filename"].(string)
				target, isLink := tree.targets[name]
				if !isLink {
					continue
				}
				fmt.Fprintf(&diff, "diff --git a/%[1]s b/%[1]s\nnew file mode 120000\nindex 0000000..1111111\n--- /dev/null\n+++ b/%[1]s\n@@ -0,0 +1 @@\n+%[2]s\n\\ No newline at end of file\n", name, target)
			}
			_, _ = io.WriteString(w, diff.String())
			return
		}
		respond(w, map[string]any{"merge_base_commit": map[string]any{"sha": "merge-base-sha"}})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/{sha}", func(w http.ResponseWriter, r *http.Request) {
		if !wait(w, r, "tree", "") {
			return
		}
		_, dir := splitSyntheticTreeSHA(r.PathValue("sha"))
		respond(w, map[string]any{"tree": treeLevel(budgetHeadSHA, dir, shaByPath, modes), "truncated": false})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/blobs/{sha}", func(w http.ResponseWriter, r *http.Request) {
		if !wait(w, r, "blob", r.PathValue("sha")) {
			return
		}
		content, ok := contentBySHA[r.PathValue("sha")]
		require.True(t, ok, "unknown blob %s", r.PathValue("sha"))
		respond(w, map[string]any{"content": content, "encoding": "utf-8"})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/{path...}", func(w http.ResponseWriter, r *http.Request) {
		p := r.PathValue("path")
		if !wait(w, r, "contents", p) {
			return
		}
		content, ok := tree.contents[p]
		if !ok || path.Base(p) != ConfigFileName {
			w.WriteHeader(http.StatusNotFound)
			respond(w, map[string]any{"message": "Not Found"})
			return
		}
		respond(w, map[string]any{
			"type": "file", "name": path.Base(p), "path": p,
			"encoding": "base64", "content": base64.StdEncoding.EncodeToString([]byte(content)),
			"sha": gitBlobSHA(content),
		})
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if shape.hints != nil {
		ic.SetConfigDirHints(widgetsConfigDirHints(t, shape.hints...))
	}
	return ic, requests
}

// discoverBudgetPR runs the discovery a webhook runs for the pull request:
// the PR's files with their symlinks marked, then the configs that manage them.
func discoverBudgetPR(ctx context.Context, ic *InstallationClient) ([]DiscoveredConfig, error) {
	return ic.FindAllConfigsForPR(ctx, budgetRepo, 1)
}

func largeOnboardingShape(hints []string) budgetShape {
	return budgetShape{files: append(symlinkFiles(budgetRoots), legacyFiles(8, 5)...), hints: hints}
}

// An onboarding pull request adds environment symlinks under two schema roots
// and deletes a legacy tree of .sql files that no schema directory the server
// manages contains. Config discovery must finish well inside the webhook
// processing deadline: it reads each distinct symlink target once, however
// many symlinks name it, and probes only the directories a managed config can
// live in, so the work no longer grows with the legacy tree's depth or the
// number of links. The configs of both roots are found within the budget.
func TestFindAllConfigsForPRFinishesLargeOnboardingWithinTheWebhookDeadline(t *testing.T) {
	const (
		latency = 25 * time.Millisecond
		budget  = 1500 * time.Millisecond
	)
	ic, requests := serveBudgetRepo(t, newBudgetRepoTree(), largeOnboardingShape(budgetRoots), latency)
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()

	configs, err := discoverBudgetPR(ctx, ic)

	require.NoError(t, err, "discovery spent the run's budget after %d requests", requests.total())
	require.Len(t, configs, 2)
	assert.Equal(t, budgetRootOrders, configs[0].SchemaDir)
	assert.Equal(t, budgetRootLedger, configs[1].SchemaDir)
	assert.Equal(t, "db0", configs[0].Config.Database)
	assert.Equal(t, "db1", configs[1].Config.Database)
	assert.Equal(t, len(budgetNamespaces), requests.count("blob"), "one blob read per distinct symlink target")
	assert.Less(t, requests.total(), 40, "requests discovery sent")
}

// A symlink target blob is read once per run, and a second discovery on the
// same client reads none: blob content is addressed by its SHA, so what one
// pass read is what the next pass would read.
func TestSymlinkTargetBlobsAreReadOncePerSHA(t *testing.T) {
	ic, requests := serveBudgetRepo(t, newBudgetRepoTree(), largeOnboardingShape(budgetRoots), 0)

	_, err := discoverBudgetPR(t.Context(), ic)
	require.NoError(t, err)
	first := requests.count("blob")
	_, err = discoverBudgetPR(t.Context(), ic)
	require.NoError(t, err)

	assert.Equal(t, len(budgetNamespaces), first, "24 symlinks name %d distinct targets", len(budgetNamespaces))
	assert.Equal(t, first, requests.count("blob"), "a second pass reads no blob")
}

// One delivery discovers configs at the pull request head through more than
// one lookup on the same installation. At a full commit SHA, each
// schemabot.yaml the first lookup read is served to the next without a
// request, while a directory GitHub answered not-found is asked again, since
// that answer can change for a commit GitHub has just received (AV-15).
func TestFindAllConfigsForPRReadsEachConfigOncePerCommit(t *testing.T) {
	ic, requests := serveBudgetRepo(t, newBudgetRepoTree(), largeOnboardingShape(budgetRoots), 0)
	reads := func() map[string]int {
		requests.mu.Lock()
		defer requests.mu.Unlock()
		byPath := map[string]int{}
		for _, p := range requests.probes {
			byPath[p]++
		}
		return byPath
	}

	_, err := discoverBudgetPR(t.Context(), ic)
	require.NoError(t, err)
	first := reads()
	configs, err := discoverBudgetPR(t.Context(), ic)
	require.NoError(t, err)
	second := reads()

	require.Len(t, configs, 2)
	assert.Equal(t, "db0", configs[0].Config.Database)
	assert.Equal(t, "db1", configs[1].Config.Database)
	for _, root := range budgetRoots {
		config := configPathForDir(root)
		assert.Equal(t, 1, first[config], "first lookup reads %s", config)
		assert.Equal(t, 1, second[config], "the second lookup at the same commit does not read %s again", config)
	}
	for p, n := range first {
		if p == configPathForDir(budgetRootOrders) || p == configPathForDir(budgetRootLedger) {
			continue
		}
		assert.Equal(t, 2*n, second[p], "%s held no config, so the second lookup asks again", p)
	}
}

// With the server's directories covering every config location, a removed
// schema file outside them walks up to no config: whatever it finds could not
// be managed here, and deleting a file outside every managed directory is
// never an unmanaged change. A removed file inside them walks up as before.
// When the server's directories do not cover the repository, every removed
// file walks up as before.
func TestFindConfigsForPRFilesWalksUpOnlyWhereAManagedConfigCanLive(t *testing.T) {
	legacyDirs := func() []string {
		var dirs []string
		for d := range 8 {
			dirs = append(dirs, fmt.Sprintf("%s/g%d", budgetLegacyDir, d))
		}
		return append(dirs, budgetLegacyDir, "svc/app/resources", "svc/app", "svc", ".")
	}

	t.Run("covered", func(t *testing.T) {
		ic, requests := serveBudgetRepo(t, newBudgetRepoTree(), largeOnboardingShape(budgetRoots), 0)
		_, err := discoverBudgetPR(t.Context(), ic)
		require.NoError(t, err)
		for _, dir := range legacyDirs() {
			assert.Falsef(t, requests.probed(dir), "%s is under no directory a managed config can live in", dir)
		}
		assert.True(t, requests.probed(budgetRootOrders+"/sandbox"), "a symlink's own directory is probed")
		assert.True(t, requests.probed(budgetRootOrders))
	})

	t.Run("not covered", func(t *testing.T) {
		ic, requests := serveBudgetRepo(t, newBudgetRepoTree(), largeOnboardingShape(nil), 0)
		_, err := discoverBudgetPR(t.Context(), ic)
		require.NoError(t, err)
		for _, dir := range legacyDirs() {
			assert.Truef(t, requests.probed(dir), "%s is probed when the directories do not cover the repository", dir)
		}
	})

	t.Run("a removed file inside a managed directory", func(t *testing.T) {
		shape := budgetShape{
			files: []map[string]any{{"filename": budgetRootOrders + "/base/orders/gone.sql", "status": "removed", "additions": 0, "deletions": 20}},
			hints: budgetRoots,
		}
		ic, requests := serveBudgetRepo(t, newBudgetRepoTree(), shape, 0)
		configs, err := discoverBudgetPR(t.Context(), ic)
		require.NoError(t, err)
		require.Len(t, configs, 1)
		assert.Equal(t, budgetRootOrders, configs[0].SchemaDir)
		assert.True(t, requests.probed(budgetRootOrders+"/base/orders"))
		assert.True(t, requests.probed(budgetRootOrders+"/base"))
	})

	// When no database the repository may manage names a directory, the source
	// policy keeps every config the repository holds, so a schema file removed
	// or renamed away from anywhere still leads to the config above it.
	noDirectories := map[string]map[string]any{
		"removed": {"filename": budgetRootOrders + "/base/orders/gone.sql", "status": "removed", "additions": 0, "deletions": 20},
		"renamed away": {
			"filename": "archive/gone.sql", "previous_filename": budgetRootOrders + "/base/orders/gone.sql",
			"status": "renamed", "additions": 0, "deletions": 0,
		},
	}
	for name, file := range noDirectories {
		t.Run(name+" with no database naming a directory", func(t *testing.T) {
			shape := budgetShape{files: []map[string]any{file}, hints: []string{}}
			ic, requests := serveBudgetRepo(t, newBudgetRepoTree(), shape, 0)
			configs, err := discoverBudgetPR(t.Context(), ic)
			require.NoError(t, err)
			require.Len(t, configs, 1)
			assert.Equal(t, budgetRootOrders, configs[0].SchemaDir)
			assert.True(t, requests.probed(budgetRootOrders+"/base/orders"))
		})
	}
}

// What discovery costs in GitHub requests for a small pull request, the large
// onboarding one, and the same large one against a repository whose server
// directories do not cover it (AV-15). Every request counts, so a new kind of
// request is caught as surely as an extra probe.
func TestFindAllConfigsForPRRequestCost(t *testing.T) {
	small := budgetShape{
		files: []map[string]any{{"filename": budgetRootOrders + "/base/orders/t.sql", "status": "modified", "additions": 3, "deletions": 3}},
		hints: budgetRoots,
	}
	tests := []struct {
		name  string
		shape budgetShape
		want  map[string]int
	}{
		{
			name:  "one modified schema file",
			shape: small,
			want:  map[string]int{"pull": 1, "files": 1, "contents": 3},
		},
		{
			name:  "large onboarding, directories cover the repository",
			shape: largeOnboardingShape(budgetRoots),
			want:  map[string]int{"pull": 2, "files": 1, "ref": 1, "compare": 2, "blob": 4, "tree": 14, "contents": 8},
		},
		{
			name:  "large onboarding, directories do not cover the repository",
			shape: largeOnboardingShape(nil),
			want:  map[string]int{"pull": 2, "files": 1, "ref": 1, "compare": 2, "blob": 4, "tree": 14, "contents": 21},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ic, requests := serveBudgetRepo(t, newBudgetRepoTree(), tt.shape, 0)
			_, err := discoverBudgetPR(t.Context(), ic)
			require.NoError(t, err)

			requests.mu.Lock()
			got := maps.Clone(requests.byKind)
			requests.mu.Unlock()
			assert.Equal(t, tt.want, got)
			t.Logf("%s: %d requests %v, probes %v", tt.name, requests.total(), got, requests.probes)
		})
	}
}
