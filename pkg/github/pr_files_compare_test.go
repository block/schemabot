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
	// failTree, when set, answers that tree's read with an error.
	failTree string
}

type contentTree struct {
	paths map[string]string
	dir   string
}

func (r *contentTreeRepo) commits() map[string]map[string]string {
	return map[string]map[string]string{"head-sha": r.head, "default-tip-sha": r.defaultTip}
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
	mux.HandleFunc("GET /repos/octocat/hello-world", func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(gh.Repository{DefaultBranch: new("main")}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(gh.Reference{
			Ref:    new("refs/heads/main"),
			Object: &gh.GitObject{Type: new("commit"), SHA: new("default-tip-sha")},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/{sha}", func(w http.ResponseWriter, req *http.Request) {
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
		if sha == r.failTree {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = fmt.Fprint(w, `{"message":"tree unreadable"}`)
			return
		}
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
