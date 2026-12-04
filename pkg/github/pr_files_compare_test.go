package github

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// contentTreeRepo serves a repository at a head and a default branch tip
// whose subtrees are named by their content, as git names them, so a
// directory the two commits hold identically is one tree both of them reach.
// Each commit is a flat map of path to blob SHA. The commits' root trees are
// read by their commit names.
type contentTreeRepo struct {
	head       map[string]string
	defaultTip map[string]string
	// headRef and tipRef name the two commits; they default to "head-sha"
	// and "default-tip-sha". A full object name lets the client's cache keep
	// the commits' root trees across calls, as it does for real commits.
	headRef, tipRef string
	// requests counts every request the client sends, of any kind.
	requests atomic.Int64

	mu sync.Mutex
	// trees maps each minted tree SHA to the commit and directory it lists.
	trees map[string]contentTree
	// reads counts the reads of each tree SHA.
	reads map[string]int

	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	// together names trees that must be read at the same time: each read of
	// one waits until every one has arrived, so a comparison that reads them
	// one after the other fails.
	together map[string]bool
	arrived  sync.WaitGroup
	// failTree, when set, answers that tree's read with an error, after any
	// together wait.
	failTree string
	// failTreeUnavailable answers failTree's read as GitHub being
	// unavailable rather than as an error GitHub returned.
	failTreeUnavailable bool
	// unavailable answers every tree read as GitHub being unavailable.
	unavailable bool
}

type contentTree struct {
	paths map[string]string
	dir   string
}

func (r *contentTreeRepo) headName() string {
	if r.headRef != "" {
		return r.headRef
	}
	return "head-sha"
}

func (r *contentTreeRepo) tipName() string {
	if r.tipRef != "" {
		return r.tipRef
	}
	return "default-tip-sha"
}

func (r *contentTreeRepo) commits() map[string]map[string]string {
	return map[string]map[string]string{r.headName(): r.head, r.tipName(): r.defaultTip}
}

// subtreeSHA names dir at paths by its content: every path and blob under it.
func (r *contentTreeRepo) subtreeSHA(paths map[string]string, dir string) string {
	var listing []string
	for full, blob := range paths {
		if rest, under := strings.CutPrefix(full, dir+"/"); under {
			listing = append(listing, rest+"="+blob)
		}
	}
	sort.Strings(listing)
	sum := sha256.Sum256([]byte(strings.Join(listing, "\n")))
	sha := hex.EncodeToString(sum[:])
	r.mu.Lock()
	r.trees[sha] = contentTree{paths: paths, dir: dir}
	r.mu.Unlock()
	return sha
}

func (r *contentTreeRepo) level(paths map[string]string, dir string) []*gh.TreeEntry {
	prefix := ""
	if dir != "" {
		prefix = dir + "/"
	}
	seen := map[string]bool{}
	var entries []*gh.TreeEntry
	for full, blob := range paths {
		rest, under := strings.CutPrefix(full, prefix)
		if !under || rest == "" {
			continue
		}
		segment, deeper, isDir := strings.Cut(rest, "/")
		if seen[segment] {
			continue
		}
		seen[segment] = true
		if isDir && deeper != "" {
			entries = append(entries, &gh.TreeEntry{Path: new(segment), Type: new("tree"), SHA: new(r.subtreeSHA(paths, prefix+segment))})
			continue
		}
		entries = append(entries, &gh.TreeEntry{Path: new(segment), Mode: new("100644"), Type: new("blob"), SHA: new(blob)})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].GetPath() < entries[j].GetPath() })
	return entries
}

func (r *contentTreeRepo) serve(t *testing.T, mux *http.ServeMux) {
	t.Helper()
	r.trees = map[string]contentTree{}
	r.reads = map[string]int{}
	mux.HandleFunc("/", func(w http.ResponseWriter, req *http.Request) {
		r.requests.Add(1)
		t.Errorf("unexpected GitHub request %s %s", req.Method, req.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	})
	mux.HandleFunc("GET /repos/octocat/hello-world", func(w http.ResponseWriter, _ *http.Request) {
		r.requests.Add(1)
		assert.NoError(t, json.NewEncoder(w).Encode(gh.Repository{DefaultBranch: new("main")}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		r.requests.Add(1)
		assert.NoError(t, json.NewEncoder(w).Encode(gh.Reference{
			Ref:    new("refs/heads/main"),
			Object: &gh.GitObject{Type: new("commit"), SHA: new(r.tipName())},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/{sha}", func(w http.ResponseWriter, req *http.Request) {
		r.requests.Add(1)
		n := r.inFlight.Add(1)
		defer r.inFlight.Add(-1)
		for {
			m := r.maxInFlight.Load()
			if n <= m || r.maxInFlight.CompareAndSwap(m, n) {
				break
			}
		}

		sha := req.PathValue("sha")
		r.mu.Lock()
		r.reads[sha]++
		r.mu.Unlock()
		r.mu.Lock()
		wait := r.together[sha]
		r.mu.Unlock()
		if wait {
			r.arrived.Done()
			waited := make(chan struct{})
			go func() { r.arrived.Wait(); close(waited) }()
			select {
			case <-waited:
			case <-time.After(5 * time.Second):
				t.Errorf("tree %s was read alone: the comparison reads the head and the default branch tip one after the other", sha)
			}
		}
		r.mu.Lock()
		fail, unavailable := sha == r.failTree, r.unavailable
		if fail && r.failTreeUnavailable {
			fail, unavailable = false, true
		}
		r.mu.Unlock()
		if unavailable {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprint(w, `{"message":"unavailable"}`)
			return
		}
		if fail {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = fmt.Fprint(w, `{"message":"tree unreadable"}`)
			return
		}
		var entries []*gh.TreeEntry
		if paths, root := r.commits()[sha]; root {
			entries = r.level(paths, "")
		} else {
			r.mu.Lock()
			tree, ok := r.trees[sha]
			r.mu.Unlock()
			if !assert.True(t, ok, "tree read for unknown SHA %q", sha) {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			entries = r.level(tree.paths, tree.dir)
		}
		assert.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: entries}))
	})
}

func (r *contentTreeRepo) totalReads() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	total := 0
	for _, n := range r.reads {
		total += n
	}
	return total
}

// treesRead returns how many distinct trees have been read.
func (r *contentTreeRepo) treesRead() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.reads)
}

func (r *contentTreeRepo) resetReads() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads = map[string]int{}
}

func (r *contentTreeRepo) readsOf(sha string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reads[sha]
}

func (r *contentTreeRepo) readTwice() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var twice []string
	for sha, n := range r.reads {
		if n > 1 {
			twice = append(twice, sha)
		}
	}
	return twice
}

func newContentTreeClient(t *testing.T, repo *contentTreeRepo) *InstallationClient {
	t.Helper()
	client, mux := setupRateLimitedTestGitHubServer(t)
	repo.serve(t, mux)
	return NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// A pull request that onboards a database touches hundreds of schema files in
// a few deep directories: it edits some, deletes others and adds the rest. The
// comparison reads each directory the files sit in once per commit and never a
// directory twice, however many files share it. It reads the two commits
// together, a depth at a time, so it takes as long as its deepest path rather
// than one read per level after another, and it never holds more than
// proposalComparisonReadsInFlight reads open at once.
func TestPRFilesProposedAgainstDefaultBranchReadsEachLevelOnceAndTogether(t *testing.T) {
	const base = "services/app/src/main/resources/schema"
	repo := &contentTreeRepo{head: map[string]string{}, defaultTip: map[string]string{}}
	var files []PRFile
	for i := range 100 {
		edited := fmt.Sprintf("%s/edited/t%03d.sql", base, i)
		repo.head[edited] = fmt.Sprintf("edited-new-%d", i)
		repo.defaultTip[edited] = fmt.Sprintf("edited-old-%d", i)
		removed := fmt.Sprintf("%s/removed/t%03d.sql", base, i)
		repo.defaultTip[removed] = fmt.Sprintf("removed-%d", i)
		added := fmt.Sprintf("%s/added/t%03d.sql", base, i)
		repo.head[added] = fmt.Sprintf("added-%d", i)
		files = append(files,
			PRFile{Filename: edited, Status: "modified"},
			PRFile{Filename: removed, Status: "removed"},
			PRFile{Filename: added, Status: "added"},
		)
	}
	for i := range 50 {
		files = append(files, PRFile{Filename: fmt.Sprintf("services/app/src/main/java/App%d.java", i), Status: "modified"})
	}
	ic := newContentTreeClient(t, repo)
	repo.together = map[string]bool{repo.subtreeSHA(repo.head, "services"): true, repo.subtreeSHA(repo.defaultTip, "services"): true}
	repo.arrived.Add(len(repo.together))

	proposed, _, err := ic.PRFilesProposedAgainstDefaultBranch(t.Context(), "octocat/hello-world", "head-sha", files)

	require.NoError(t, err)
	assert.Len(t, proposed, len(files), "every schema file differs from the default branch, and the other files pass through")
	// Each commit's root and the six directories down to schema/, then the
	// two of edited/, removed/ and added/ that the commit holds.
	assert.Equal(t, 2*(7+2), repo.totalReads(), "one read per directory the schema files pass through, per commit")
	assert.Empty(t, repo.readTwice(), "no directory is read twice")
	assert.LessOrEqual(t, repo.maxInFlight.Load(), int64(proposalComparisonReadsInFlight))
}

// A pull request whose base lags carries files from a directory the default
// branch already holds exactly as the head does. Once the comparison reaches
// that shared directory at both commits it knows every file below it is
// unchanged, so it drops those files without reading the directory at all.
func TestPRFilesProposedAgainstDefaultBranchStopsAtASharedDirectory(t *testing.T) {
	repo := &contentTreeRepo{
		head:       map[string]string{"schema/orders/orders.sql": "orders-new"},
		defaultTip: map[string]string{"schema/orders/orders.sql": "orders-old"},
	}
	files := []PRFile{{Filename: "schema/orders/orders.sql", Status: "modified"}}
	for i := range 50 {
		inherited := fmt.Sprintf("schema/billing/deep/t%02d.sql", i)
		repo.head[inherited] = fmt.Sprintf("billing-%d", i)
		repo.defaultTip[inherited] = fmt.Sprintf("billing-%d", i)
		files = append(files, PRFile{Filename: inherited, Status: "modified"})
	}
	ic := newContentTreeClient(t, repo)

	proposed, _, err := ic.PRFilesProposedAgainstDefaultBranch(t.Context(), "octocat/hello-world", "head-sha", files)

	require.NoError(t, err)
	assert.Equal(t, []string{"schema/orders/orders.sql"}, filenames(proposed), "the inherited billing files are dropped")
	assert.Equal(t, 2*3, repo.totalReads(), "each commit's root, schema/ and orders/; the shared billing/ is never read")
}

// A tree read that fails fails the whole comparison closed: discovery cannot
// narrow what it could not read, and the error names the file and the side of
// the comparison the read was for.
func TestPRFilesProposedAgainstDefaultBranchFailsWhenALevelCannotBeRead(t *testing.T) {
	repo := &contentTreeRepo{
		head:       map[string]string{"schema/orders/orders.sql": "orders-new", "schema/billing/invoices.sql": "invoices"},
		defaultTip: map[string]string{"schema/orders/orders.sql": "orders-old"},
	}
	ic := newContentTreeClient(t, repo)
	repo.failTree = repo.subtreeSHA(repo.defaultTip, "schema")

	proposed, _, err := ic.PRFilesProposedAgainstDefaultBranch(t.Context(), "octocat/hello-world", "head-sha", []PRFile{
		{Filename: "schema/orders/orders.sql", Status: "modified"},
		{Filename: "schema/billing/invoices.sql", Status: "added"},
	})

	require.Error(t, err)
	assert.Nil(t, proposed)
	assert.Contains(t, err.Error(), "schema/orders/orders.sql at default branch tip default-tip-sha")
}

// A comparison that cannot read the repository at all, because GitHub is
// down or the installation's quota reserve refuses the read, finds that out
// with one request: its first read goes alone, and the comparison stops when
// it fails.
func TestPRFilesProposedAgainstDefaultBranchSpendsOneReadWhenNothingCanBeRead(t *testing.T) {
	repo := &contentTreeRepo{
		head:       map[string]string{"schema/orders/orders.sql": "orders-new"},
		defaultTip: map[string]string{"schema/orders/orders.sql": "orders-old"},
		failTree:   "head-sha",
	}
	ic := newContentTreeClient(t, repo)

	proposed, _, err := ic.PRFilesProposedAgainstDefaultBranch(t.Context(), "octocat/hello-world", "head-sha", []PRFile{
		{Filename: "schema/orders/orders.sql", Status: "modified"},
	})

	require.Error(t, err)
	assert.Nil(t, proposed)
	assert.Contains(t, err.Error(), "schema/orders/orders.sql at head head-sha")
	assert.Equal(t, 1, repo.totalReads(), "the failed first read is the only one sent")
}

// A comparison whose first levels all come from the cache has not yet learned
// whether GitHub answers. When GitHub is unavailable, it spends its retries on
// one read and sends no other, rather than opening a read per slot in flight
// against a GitHub that answers none of them.
func TestPRFilesComparisonProbesBeforeFanningOutPastCachedLevels(t *testing.T) {
	defer SetUnavailableReadRetryDelayForTest(time.Millisecond)()
	repo := &contentTreeRepo{
		head:       map[string]string{"a/x.sql": "x-new", "b/y.sql": "y-new", "c/z.sql": "z-new"},
		defaultTip: map[string]string{"a/x.sql": "x-old", "b/y.sql": "y-old", "c/z.sql": "z-old"},
	}
	ic := newContentTreeClient(t, repo)
	levelCache := make(map[string][]TreeEntry)
	_, err := ic.pathsDifferFromDefaultBranch(t.Context(), "octocat/hello-world", "head-sha", "default-tip-sha", []string{"a/x.sql"}, levelCache)
	require.NoError(t, err, "the first comparison caches both roots")
	repo.resetReads()
	repo.mu.Lock()
	repo.unavailable = true
	repo.mu.Unlock()

	_, err = ic.pathsDifferFromDefaultBranch(t.Context(), "octocat/hello-world", "head-sha", "default-tip-sha", []string{"b/y.sql", "c/z.sql"}, levelCache)

	require.Error(t, err)
	assert.True(t, IsUnavailableError(err), "the failure is reported as GitHub being unavailable: %v", err)
	assert.Equal(t, 1, repo.treesRead(), "only the probe's tree is requested; the other three levels the round needs are never sent")
}

// A round in which one read fails still caches the levels its other reads
// returned, and still fails the comparison closed. A retry then reads only
// what it is still missing.
func TestPRFilesComparisonKeepsTheLevelsAFailedRoundRead(t *testing.T) {
	repo := &contentTreeRepo{
		head:       map[string]string{"schema/orders/orders.sql": "orders-new"},
		defaultTip: map[string]string{"schema/orders/orders.sql": "orders-old"},
	}
	ic := newContentTreeClient(t, repo)
	headSchema := repo.subtreeSHA(repo.head, "schema")
	tipSchema := repo.subtreeSHA(repo.defaultTip, "schema")
	repo.together = map[string]bool{headSchema: true, tipSchema: true}
	repo.arrived.Add(len(repo.together))
	repo.failTree = tipSchema
	files := []PRFile{{Filename: "schema/orders/orders.sql", Status: "modified"}}

	_, _, err := ic.PRFilesProposedAgainstDefaultBranch(t.Context(), "octocat/hello-world", "head-sha", files)
	require.Error(t, err, "the failed read fails the comparison closed")
	assert.Contains(t, err.Error(), "at default branch tip default-tip-sha")

	repo.mu.Lock()
	repo.failTree, repo.together = "", nil
	repo.mu.Unlock()
	proposed, _, err := ic.PRFilesProposedAgainstDefaultBranch(t.Context(), "octocat/hello-world", "head-sha", files)

	require.NoError(t, err)
	assert.Equal(t, []string{"schema/orders/orders.sql"}, filenames(proposed))
	assert.Equal(t, 1, repo.readsOf(headSchema), "the head's schema/ level the failed round read is reused, not read again")
	assert.Equal(t, 2, repo.readsOf(tipSchema), "only the level that failed is read again")
}
