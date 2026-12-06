package github

import (
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file pin what narrowing a pull request to the files it
// proposes costs in GitHub requests (AV-15). They count every request the
// client sends, so a new kind of request is caught as surely as an extra
// tree read.

// defaultTipResolveRequests is what resolving the default branch tip costs:
// the repository, for its default branch, then that branch's ref.
const defaultTipResolveRequests = 2

const (
	costHeadSHA = "1111111111111111111111111111111111111111"
	costTipSHA  = "2222222222222222222222222222222222222222"
)

// costShape is a pull request shape: the repository at its head and at the
// default branch tip, the changed files, and the requests one comparison of
// it costs, both as this comparison makes it and as the serial walk, which
// reads each file's path one level at a time, made it.
type costShape struct {
	name       string
	head, tip  map[string]string
	files      []PRFile
	requests   int64
	serialWalk int64
}

// editedFiles lays out count edited schema files under each of dirs.
func editedFiles(dirs []string, count int) (head, tip map[string]string, files []PRFile) {
	head, tip = map[string]string{}, map[string]string{}
	for _, dir := range dirs {
		for i := range count {
			p := fmt.Sprintf("%s/t%03d.sql", dir, i)
			head[p], tip[p] = "new-"+p, "old-"+p
			files = append(files, PRFile{Filename: p, Status: "modified"})
		}
	}
	return head, tip, files
}

func numberedDirs(prefix string, n int) []string {
	dirs := make([]string, n)
	for i := range dirs {
		dirs[i] = fmt.Sprintf("%s%02d", prefix, i)
	}
	return dirs
}

func costShapes() []costShape {
	var shapes []costShape
	add := func(name string, head, tip map[string]string, files []PRFile, requests, serialWalk int64) {
		shapes = append(shapes, costShape{name: name, head: head, tip: tip, files: files, requests: requests, serialWalk: serialWalk})
	}

	// root, schema/ and orders/ at each commit.
	h, tp, f := editedFiles([]string{"schema/orders"}, 1)
	add("one file", h, tp, f, 2+6, 2+6)

	// root, svc/, schema/ and db/ at each commit.
	h, tp, f = editedFiles([]string{"svc/schema/db"}, 300)
	add("300 files in one directory", h, tp, f, 2+8, 2+8)

	// root, svc/, schema/ and the 50 directories at each commit.
	h, tp, f = editedFiles(numberedDirs("svc/schema/db", 50), 6)
	add("300 files across 50 directories", h, tp, f, 2+106, 2+106)

	// root and the 11 directories at each commit.
	h, tp, f = editedFiles([]string{"d01/d02/d03/d04/d05/d06/d07/d08/d09/d10/d11"}, 1)
	add("one file 11 directories deep", h, tp, f, 2+24, 2+24)

	// A rename between schema directories, a rename that moves a schema file
	// out of every schema directory, and a rename the default branch already
	// holds. The head reads root, schema/ and new/; the tip reads root,
	// schema/ and old/, the directory the renames vacate. docs/ holds no
	// schema file, so it is never read, and the walk stops at the moved/
	// directory both commits hold, which the serial walk read.
	add("renames and vacated paths",
		map[string]string{"schema/new/t.sql": "t", "docs/u.md": "u", "schema/moved/v.sql": "v"},
		map[string]string{"schema/old/t.sql": "t", "schema/old/u.sql": "u", "schema/moved/v.sql": "v"},
		[]PRFile{
			{Filename: "schema/new/t.sql", PreviousFilename: "schema/old/t.sql", Status: "renamed"},
			{Filename: "docs/u.md", PreviousFilename: "schema/old/u.sql", Status: "renamed"},
			{Filename: "schema/moved/v.sql", PreviousFilename: "schema/orig/v.sql", Status: "renamed"},
		},
		2+6, 2+7)

	// A lagging base carries 50 directories the default branch holds exactly
	// as the head does, and one directory the pull request edits. The walk
	// reads root, svc/, schema/ and orders/ at each commit and stops at every
	// shared directory; the serial walk read each shared directory too.
	h, tp, f = editedFiles([]string{"svc/schema/orders"}, 1)
	for _, dir := range numberedDirs("svc/schema/shared", 50) {
		p := dir + "/t.sql"
		h[p], tp[p] = "same-"+p, "same-"+p
		f = append(f, PRFile{Filename: p, Status: "modified"})
	}
	add("most directories shared", h, tp, f, 2+8, 2+58)

	return shapes
}

func newCostRepo(t *testing.T, shape costShape) (*contentTreeRepo, *InstallationClient) {
	t.Helper()
	repo := &contentTreeRepo{head: shape.head, defaultTip: shape.tip, headRef: costHeadSHA, tipRef: costTipSHA}
	return repo, newContentTreeClient(t, repo)
}

// treesOnPaths is every tree either commit holds on the way to a path the
// comparison measures: each commit's root and every directory above the path
// that exists at that commit.
func treesOnPaths(repo *contentTreeRepo, files []PRFile) map[string]bool {
	var paths []string
	for _, file := range files {
		if !isDiscoveryInputPRFile(file) {
			continue
		}
		if comparesCurrentPath(file) {
			paths = append(paths, file.Filename)
		}
		if vacated, ok := renamedAwayDiscoveryInputPath(file); ok {
			paths = append(paths, vacated)
		}
	}
	trees := map[string]bool{}
	for ref, commit := range repo.commits() {
		for _, p := range paths {
			trees[ref] = true
			segments := strings.Split(p, "/")
			for depth := 1; depth < len(segments); depth++ {
				dir := strings.Join(segments[:depth], "/")
				if !dirExists(commit, dir) {
					break
				}
				trees[repo.subtreeSHA(commit, dir)] = true
			}
		}
	}
	return trees
}

func dirExists(commit map[string]string, dir string) bool {
	for p := range commit {
		if strings.HasPrefix(p, dir+"/") {
			return true
		}
	}
	return false
}

// serialWalkRequests replays the walk that resolved each file's path one level
// at a time, sharing one cache across the files, against a fresh client.
func serialWalkRequests(t *testing.T, shape costShape) int64 {
	t.Helper()
	repo, ic := newCostRepo(t, shape)
	ctx, name := t.Context(), "octocat/hello-world"
	tip, err := ic.ResolveDefaultBranchTip(ctx, name)
	require.NoError(t, err)
	levelCache := make(map[string][]TreeEntry)
	for _, file := range shape.files {
		if !isDiscoveryInputPRFile(file) {
			continue
		}
		if comparesCurrentPath(file) {
			_, err := ic.pathDiffersFromDefaultBranch(ctx, name, costHeadSHA, tip, file.Filename, levelCache)
			require.NoError(t, err)
		}
		if vacated, ok := renamedAwayDiscoveryInputPath(file); ok {
			_, err := ic.pathRemovedFromDefaultBranch(ctx, name, costHeadSHA, tip, vacated, levelCache)
			require.NoError(t, err)
		}
	}
	return repo.requests.Load()
}

func compareCostShape(t *testing.T, ic *InstallationClient, shape costShape) {
	t.Helper()
	_, _, err := ic.PRFilesProposedAgainstDefaultBranch(t.Context(), "octocat/hello-world", costHeadSHA, shape.files)
	require.NoError(t, err)
}

func withReadsInFlight(t *testing.T, limit int) {
	t.Helper()
	original := proposalComparisonReadsInFlight
	proposalComparisonReadsInFlight = limit
	t.Cleanup(func() { proposalComparisonReadsInFlight = original })
}

// Narrowing a pull request costs the default branch resolve plus at most one
// read of each tree on the way to the paths it measures, at either commit, and
// it never reads a tree twice. It never costs more than resolving each file's
// path one level at a time did, and costs less where the two commits share a
// directory. The in-flight limit changes only how long the comparison takes:
// with one read at a time or sixteen, every shape costs the same.
func TestPRFilesComparisonCostIsBoundedByDistinctTrees(t *testing.T) {
	for _, shape := range costShapes() {
		t.Run(shape.name, func(t *testing.T) {
			for _, limit := range []int{1, 4, 16} {
				t.Run(fmt.Sprintf("%d in flight", limit), func(t *testing.T) {
					withReadsInFlight(t, limit)
					repo, ic := newCostRepo(t, shape)

					compareCostShape(t, ic, shape)

					assert.Equal(t, shape.requests, repo.requests.Load(), "requests for one comparison")
					assert.LessOrEqual(t, repo.requests.Load(), int64(defaultTipResolveRequests+len(treesOnPaths(repo, shape.files))),
						"at most the default branch resolve and one read per tree on the measured paths")
					assert.Empty(t, repo.readTwice(), "no tree is read twice")
				})
			}

			serial := serialWalkRequests(t, shape)
			assert.Equal(t, shape.serialWalk, serial, "requests for the serial walk")
			assert.LessOrEqual(t, shape.requests, serial, "never more than the serial walk")
		})
	}
}

// A second delivery for the same head and default branch tip on the same
// client reads no tree at all: every level is immutable and already cached,
// so it costs only the default branch resolve.
func TestPRFilesComparisonWarmCacheCostsOnlyTheDefaultTipResolve(t *testing.T) {
	for _, shape := range costShapes() {
		t.Run(shape.name, func(t *testing.T) {
			repo, ic := newCostRepo(t, shape)
			compareCostShape(t, ic, shape)
			repo.resetReads()
			before := repo.requests.Load()

			compareCostShape(t, ic, shape)

			assert.EqualValues(t, defaultTipResolveRequests, repo.requests.Load()-before)
			assert.Zero(t, repo.totalReads(), "no tree read on a warm cache")
		})
	}
}

// When GitHub is unavailable for every tree read, a comparison spends its
// retries on one read and sends no other, however large the pull request.
func TestPRFilesComparisonCostsOnlyTheProbeWhenGitHubIsUnavailable(t *testing.T) {
	defer SetUnavailableReadRetryDelayForTest(time.Millisecond)()
	for _, shape := range costShapes() {
		t.Run(shape.name, func(t *testing.T) {
			repo, ic := newCostRepo(t, shape)
			repo.unavailable = true

			_, _, err := ic.PRFilesProposedAgainstDefaultBranch(t.Context(), "octocat/hello-world", costHeadSHA, shape.files)

			require.Error(t, err)
			assert.True(t, IsUnavailableError(err), "%v", err)
			assert.EqualValues(t, defaultTipResolveRequests+githubUnavailableReadRetryMaxAttempts, repo.requests.Load(),
				"the default branch resolve and the probe's attempts")
			assert.Equal(t, 1, repo.treesRead(), "only the probe's tree is requested")
		})
	}
}

// A pull request whose comparison fails on one tree for several deliveries in
// a row pays for that tree's attempts on each one and nothing more: every
// other level is read once across all of them. The extra cost is the same for
// a pull request with 10 trees as for one with 108.
func TestPRFilesComparisonRetriesReadOnlyWhatTheyAreMissing(t *testing.T) {
	defer SetUnavailableReadRetryDelayForTest(time.Millisecond)()
	const failedDeliveries = 3
	shapes := costShapes()
	for _, shape := range []costShape{shapes[1], shapes[2]} {
		t.Run(shape.name, func(t *testing.T) {
			repo, ic := newCostRepo(t, shape)
			// The directory the tip holds the first file in.
			failing := repo.subtreeSHA(shape.tip, path.Dir(shape.files[0].Filename))
			repo.failTree = failing
			repo.failTreeUnavailable = true

			for range failedDeliveries {
				_, _, err := ic.PRFilesProposedAgainstDefaultBranch(t.Context(), "octocat/hello-world", costHeadSHA, shape.files)
				require.Error(t, err)
			}
			repo.mu.Lock()
			repo.failTree = ""
			repo.mu.Unlock()
			compareCostShape(t, ic, shape)

			extra := repo.requests.Load() - shape.requests
			assert.EqualValues(t, failedDeliveries*(defaultTipResolveRequests+githubUnavailableReadRetryMaxAttempts), extra,
				"each failed delivery costs its default branch resolve and the failing read's attempts, nothing more")
			assert.Equal(t, []string{failing}, repo.readTwice(), "no tree but the failing one is read twice")
		})
	}
}

// The cost grows with the trees a pull request's schema files sit in, never
// with how many files share them: twice the files in the same directories
// cost the same, and twice the directories cost at most twice as much.
func TestPRFilesComparisonCostScalesWithDirectoriesNotFiles(t *testing.T) {
	cost := func(dirs, perDir int) int64 {
		head, tip, files := editedFiles(numberedDirs("svc/schema/db", dirs), perDir)
		repo, ic := newCostRepo(t, costShape{head: head, tip: tip})
		compareCostShape(t, ic, costShape{files: files})
		return repo.requests.Load()
	}

	base := cost(50, 6)
	assert.EqualValues(t, 2+106, base)
	assert.Equal(t, base, cost(50, 12), "twice the files in the same directories")
	doubled := cost(100, 6)
	assert.EqualValues(t, 2+206, doubled, "root, svc/, schema/ and the 100 directories at each commit")
	assert.LessOrEqual(t, doubled, 2*base, "twice the directories cost at most twice as much")
}
