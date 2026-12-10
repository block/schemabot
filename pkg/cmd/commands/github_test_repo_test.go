package commands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/githubmanifest"
)

// fakeGH answers gh the way GitHub would for an owner who already has a
// schemabot-test repository, and records every call.
type fakeGH struct {
	calls  []string
	inputs map[string]map[string]any
	authed bool
	taken  map[string]bool
}

func newFakeGH() *fakeGH {
	return &fakeGH{authed: true, taken: map[string]bool{}, inputs: map[string]map[string]any{}}
}

func (g *fakeGH) run(_ context.Context, stdin []byte, args ...string) ([]byte, error) {
	call := strings.Join(args, " ")
	g.calls = append(g.calls, call)
	if stdin != nil {
		var body map[string]any
		if err := json.Unmarshal(stdin, &body); err != nil {
			return nil, err
		}
		g.inputs[call] = body
	}
	switch {
	case call == "auth status --hostname github.com":
		if !g.authed {
			return nil, errors.New("gh auth status: exit status 1: You are not logged into any GitHub hosts")
		}
		return nil, nil
	case strings.HasPrefix(call, "api --include --silent repos/"):
		if g.taken[strings.TrimPrefix(call, "api --include --silent repos/")] {
			return []byte("HTTP/2.0 200 OK\r\nContent-Type: application/json\r\n\r\n"), nil
		}
		return []byte("HTTP/2.0 404 Not Found\r\n\r\n"), errors.New("gh: Not Found (HTTP 404)")
	case strings.HasPrefix(call, "repo create "):
		return []byte("https://github.com/acme-corp/schemabot-test-2\n"), nil
	case call == "api repos/acme-corp/schemabot-test-2":
		return []byte(`{"id":777,"html_url":"https://github.com/acme-corp/schemabot-test-2","default_branch":"main","owner":{"id":555}}`), nil
	case call == "api repos/acme-corp/schemabot-test-2/git/ref/heads/main":
		return []byte(`{"object":{"sha":"base"}}`), nil
	case call == "api --method POST repos/acme-corp/schemabot-test-2/git/trees --input -":
		return []byte(`{"sha":"tree"}`), nil
	case call == "api --method POST repos/acme-corp/schemabot-test-2/git/commits --input -":
		return []byte(`{"sha":"commit"}`), nil
	case call == "api --method PATCH repos/acme-corp/schemabot-test-2/git/refs/heads/main --input -":
		return []byte(`{}`), nil
	case call == "api --method PATCH repos/acme-corp/schemabot-test-2 --input -":
		return []byte(`{}`), nil
	case call == "api --method PUT user/installations/42/repositories/777":
		return nil, nil
	}
	return nil, errors.New("unexpected gh call: " + call)
}

func ghFound(string) (string, error) { return "/usr/local/bin/gh", nil }

// writeSchemaDir writes the files schemabot init leaves behind.
func writeSchemaDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "schema")
	for name, content := range files {
		path := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
	return dir
}

// The setup page offers a test repository only when it can make one: the
// schema files from schemabot init exist and gh is installed and signed in.
// Otherwise it shows the one step that would make the offer available.
func TestTestRepoOfferExplainsWhatIsMissing(t *testing.T) {
	initialized := map[string]string{"schemabot.yaml": "database: shop\ntype: mysql\n", "shop/orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY);\n"}
	tests := []struct {
		name     string
		files    map[string]string
		noDir    bool
		noGH     bool
		signedIn bool
		want     string
	}{
		{name: "no schema directory", noDir: true, signedIn: true, want: "Run schemabot init first: the test repository starts from its schema files."},
		{name: "no schemabot.yaml", files: map[string]string{"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY);\n"}, signedIn: true, want: "has no schemabot.yaml"},
		{name: "no gh", files: initialized, noGH: true, signedIn: true, want: "Install the GitHub CLI (gh) to create one from here."},
		{name: "gh signed out", files: initialized, want: "Sign in to the GitHub CLI with gh auth login to create one from here."},
		{name: "ready", files: initialized, signedIn: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "schema")
			if !tt.noDir {
				dir = writeSchemaDir(t, tt.files)
			}
			gh := newFakeGH()
			gh.authed = tt.signedIn
			lookPath := ghFound
			if tt.noGH {
				lookPath = func(string) (string, error) { return "", errors.New("executable file not found in $PATH") }
			}
			offer := testRepoOffer(t.Context(), dir, gh.run, lookPath, &bytes.Buffer{})
			require.NotNil(t, offer)
			if tt.want == "" {
				assert.Empty(t, offer.Unavailable)
				assert.NotNil(t, offer.Create)
				return
			}
			assert.Contains(t, offer.Unavailable, tt.want)
			assert.Nil(t, offer.Create)
		})
	}
}

// Creating the test repository picks a name the owner does not have yet,
// creates it private, and commits the README and the schema files under
// schema/ in one commit, without a local git checkout.
func TestCreateTestRepoPushesSchemaFiles(t *testing.T) {
	dir := writeSchemaDir(t, map[string]string{
		"schemabot.yaml":  "database: shop\ntype: mysql\n",
		"shop/orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY);\n",
		"notes.txt":       "not a schema file",
	})
	gh := newFakeGH()
	gh.taken["acme-corp/schemabot-test"] = true
	var out bytes.Buffer
	offer := testRepoOffer(t.Context(), dir, gh.run, ghFound, &out)
	require.Empty(t, offer.Unavailable)

	repo, err := offer.Create(t.Context(), "acme-corp")
	require.NoError(t, err)
	assert.Equal(t, githubmanifest.TestRepo{FullName: "acme-corp/schemabot-test-2", URL: "https://github.com/acme-corp/schemabot-test-2", ID: 777, OwnerID: 555}, repo)
	assert.Equal(t, "Creating the private test repository acme-corp/schemabot-test-2 with your schema files.\n", out.String())

	require.Contains(t, gh.calls, "repo create acme-corp/schemabot-test-2 --private --add-readme --description Try SchemaBot out: open a pull request that changes a schema file")
	tree := gh.inputs["api --method POST repos/acme-corp/schemabot-test-2/git/trees --input -"]
	require.NotNil(t, tree)
	assert.Equal(t, "base", tree["base_tree"])
	paths := map[string]string{}
	for _, e := range tree["tree"].([]any) {
		entry := e.(map[string]any)
		paths[entry["path"].(string)] = entry["content"].(string)
	}
	assert.Equal(t, map[string]string{
		"README.md":              testRepoReadme,
		"schema/schemabot.yaml":  "database: shop\ntype: mysql\n",
		"schema/shop/orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY);\n",
	}, paths)
	commit := gh.inputs["api --method POST repos/acme-corp/schemabot-test-2/git/commits --input -"]
	assert.Equal(t, "tree", commit["tree"])
	assert.Equal(t, []any{"base"}, commit["parents"])
	assert.Equal(t, map[string]any{"sha": "commit"}, gh.inputs["api --method PATCH repos/acme-corp/schemabot-test-2/git/refs/heads/main --input -"])
	assert.Equal(t, map[string]any{"allow_update_branch": true}, gh.inputs["api --method PATCH repos/acme-corp/schemabot-test-2 --input -"], "pull requests offer to update their branch")
}

// An owner with every candidate name taken gets an error naming the range,
// not a repository with a surprising name.
func TestCreateTestRepoGivesUpWhenNamesAreTaken(t *testing.T) {
	gh := newFakeGH()
	gh.taken["acme-corp/schemabot-test"] = true
	for n := 2; n <= maxTestRepoSuffix; n++ {
		gh.taken["acme-corp/schemabot-test-"+string(rune('0'+n))] = true
	}
	_, err := createTestRepo(t.Context(), gh.run, "acme-corp", map[string]string{"schemabot.yaml": "x"}, &bytes.Buffer{})
	require.Error(t, err)
	assert.Equal(t, "acme-corp already has repositories named schemabot-test through schemabot-test-9", err.Error())
}

// A gh that hangs on the sign-in check costs only the test repository
// offer: the check has its own short deadline, not the setup's.
func TestTestRepoOfferTimesOutTheSignInCheck(t *testing.T) {
	dir := writeSchemaDir(t, map[string]string{"schemabot.yaml": "database: shop\ntype: mysql\n"})
	stalled := func(ctx context.Context, _ []byte, args ...string) ([]byte, error) {
		deadline, ok := ctx.Deadline()
		require.True(t, ok, "gh %s ran without a deadline", strings.Join(args, " "))
		assert.LessOrEqual(t, time.Until(deadline), ghAuthCheckTimeout)
		return nil, context.DeadlineExceeded
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	offer := testRepoOffer(ctx, dir, stalled, ghFound, &bytes.Buffer{})
	assert.Equal(t, "The GitHub CLI (gh) did not answer in time, so this setup can't create one.", offer.Unavailable)
	assert.Nil(t, offer.Create)
}

// Once GitHub has created the repository, a later failure names it, so the
// user can finish or delete it instead of getting a second one on retry.
func TestCreateTestRepoNamesARepositoryItCouldNotFinish(t *testing.T) {
	gh := newFakeGH()
	gh.taken["acme-corp/schemabot-test"] = true
	failing := func(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
		if strings.Join(args, " ") == "api --method POST repos/acme-corp/schemabot-test-2/git/trees --input -" {
			return nil, errors.New("gh: Server Error (HTTP 502)")
		}
		return gh.run(ctx, stdin, args...)
	}
	_, err := createTestRepo(t.Context(), failing, "acme-corp", map[string]string{"schemabot.yaml": "x"}, &bytes.Buffer{})
	var incomplete *githubmanifest.IncompleteTestRepoError
	require.ErrorAs(t, err, &incomplete)
	assert.Equal(t, githubmanifest.TestRepo{FullName: "acme-corp/schemabot-test-2", URL: "https://github.com/acme-corp/schemabot-test-2"}, incomplete.Repo)
	assert.Equal(t, "add the schema files: write the file tree: gh: Server Error (HTTP 502)", incomplete.Err.Error())
	assert.Equal(t, "\nTest repository https://github.com/acme-corp/schemabot-test-2 was created, but setting it up failed: add the schema files: write the file tree: gh: Server Error (HTTP 502)\nAdd your schema files under schema/ there yourself, or delete it on GitHub.\n",
		testRepoSummary(githubmanifest.Saved{TestRepoErr: err}))
}

// GitHub writes a new repository's first commit asynchronously, so a branch
// that is not readable yet is read again instead of leaving the repository
// half set up.
func TestCreateTestRepoWaitsForTheFirstCommit(t *testing.T) {
	newBranchRetryDelay = time.Millisecond
	t.Cleanup(func() { newBranchRetryDelay = time.Second })
	gh := newFakeGH()
	gh.taken["acme-corp/schemabot-test"] = true
	misses := 0
	slow := func(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
		if strings.Join(args, " ") == "api repos/acme-corp/schemabot-test-2/git/ref/heads/main" && misses < 2 {
			misses++
			return nil, errors.New("gh: Git Repository is empty. (HTTP 409)")
		}
		return gh.run(ctx, stdin, args...)
	}
	repo, err := createTestRepo(t.Context(), slow, "acme-corp", map[string]string{"schemabot.yaml": "x"}, &bytes.Buffer{})
	require.NoError(t, err)
	assert.Equal(t, 2, misses)
	assert.Equal(t, "https://github.com/acme-corp/schemabot-test-2", repo.URL)
}

// A branch that never becomes readable ends the attempt, naming the
// repository it left behind.
func TestCreateTestRepoGivesUpOnABranchThatNeverAppears(t *testing.T) {
	newBranchRetryDelay = time.Millisecond
	t.Cleanup(func() { newBranchRetryDelay = time.Second })
	gh := newFakeGH()
	gh.taken["acme-corp/schemabot-test"] = true
	reads := 0
	empty := func(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
		if strings.Join(args, " ") == "api repos/acme-corp/schemabot-test-2/git/ref/heads/main" {
			reads++
			return nil, errors.New("gh: Git Repository is empty. (HTTP 409)")
		}
		return gh.run(ctx, stdin, args...)
	}
	_, err := createTestRepo(t.Context(), empty, "acme-corp", map[string]string{"schemabot.yaml": "x"}, &bytes.Buffer{})
	var incomplete *githubmanifest.IncompleteTestRepoError
	require.ErrorAs(t, err, &incomplete)
	assert.Equal(t, newBranchAttempts, reads)
	assert.Equal(t, "add the schema files: read branch main after 5 attempts: gh: Git Repository is empty. (HTTP 409)", incomplete.Err.Error())
}

// An answer for the new repository without its URL leaves it incomplete
// rather than printing an empty link.
func TestCreateTestRepoNeedsTheRepositoryURL(t *testing.T) {
	gh := newFakeGH()
	gh.taken["acme-corp/schemabot-test"] = true
	noURL := func(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
		if strings.Join(args, " ") == "api repos/acme-corp/schemabot-test-2" {
			return []byte(`{"id":777,"default_branch":"main","owner":{"id":555}}`), nil
		}
		return gh.run(ctx, stdin, args...)
	}
	_, err := createTestRepo(t.Context(), noURL, "acme-corp", map[string]string{"schemabot.yaml": "x"}, &bytes.Buffer{})
	var incomplete *githubmanifest.IncompleteTestRepoError
	require.ErrorAs(t, err, &incomplete)
	assert.Equal(t, "https://github.com/acme-corp/schemabot-test-2", incomplete.Repo.URL)
	assert.Contains(t, incomplete.Err.Error(), "default branch, or URL")
}

// A test repository that fails is reported in the terminal as soon as it
// fails, before the user installs the App expecting it.
func TestTestRepoOfferReportsAFailureRightAway(t *testing.T) {
	dir := writeSchemaDir(t, map[string]string{"schemabot.yaml": "database: shop\ntype: mysql\n"})
	gh := newFakeGH()
	failing := func(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
		if strings.HasPrefix(strings.Join(args, " "), "repo create ") {
			return nil, errors.New("gh: Name already exists on this account (HTTP 422)")
		}
		return gh.run(ctx, stdin, args...)
	}
	var out bytes.Buffer
	offer := testRepoOffer(t.Context(), dir, failing, ghFound, &out)
	require.NotNil(t, offer.Create)
	_, err := offer.Create(t.Context(), "acme-corp")
	require.Error(t, err)
	assert.Contains(t, out.String(), "No test repository: create acme-corp/schemabot-test: gh: Name already exists on this account (HTTP 422)\n")
}

// Every gh call goes to github.com, whatever host the user picked for gh.
func TestGitHubDotComEnvReplacesTheHost(t *testing.T) {
	assert.Equal(t, []string{"HOME=/home/ada", "GH_HOST=github.com"}, githubDotComEnv([]string{"GH_HOST=github.example.com", "HOME=/home/ada"}))
	assert.Equal(t, []string{"GH_HOST=github.com"}, githubDotComEnv(nil))
}

func TestHTTPStatus(t *testing.T) {
	code, err := httpStatus([]byte("HTTP/2.0 404 Not Found\r\nX: y\r\n"))
	require.NoError(t, err)
	assert.Equal(t, 404, code)
	code, err = httpStatus([]byte("HTTP/1.1 200 OK\n"))
	require.NoError(t, err)
	assert.Equal(t, 200, code)
	_, err = httpStatus([]byte("gh: Not Found (HTTP 404)"))
	assert.Error(t, err)
	_, err = httpStatus(nil)
	assert.Error(t, err)
}

func TestTestRepoSummary(t *testing.T) {
	assert.Empty(t, testRepoSummary(githubmanifest.Saved{}))
	assert.Equal(t, "\nTest repository: https://github.com/acme-corp/schemabot-test (private). Open a pull request there that edits a file under schema/ to try a schema change.\n",
		testRepoSummary(githubmanifest.Saved{TestRepo: &githubmanifest.TestRepo{FullName: "acme-corp/schemabot-test", URL: "https://github.com/acme-corp/schemabot-test"}}))
	assert.Equal(t, "\nNo test repository: create a test repository under acme-corp: name taken\n",
		testRepoSummary(githubmanifest.Saved{TestRepoErr: errors.New("create a test repository under acme-corp: name taken")}))
}
