package commands

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/githubmanifest"
)

// testRepoName is the name create-app gives the test repository, with a
// numeric suffix when the owner already has one by that name.
const testRepoName = "schemabot-test"

// maxTestRepoSuffix bounds the names tried before giving up.
const maxTestRepoSuffix = 9

// ghAuthCheckTimeout bounds the check that gh is signed in. The check runs
// before the setup page opens, so a gh that hangs costs only the offer.
const ghAuthCheckTimeout = 10 * time.Second

// testRepoReadme opens the test repository, so whoever lands on it knows
// what it is for.
const testRepoReadme = `# SchemaBot test repository

Created by ` + "`schemabot github create-app`" + ` to try SchemaBot out. The schema files are in ` + "`schema/`" + `.

To try a schema change, open a pull request that edits a ` + "`.sql`" + ` file under ` + "`schema/`" + `. SchemaBot comments with the plan when its server is running and the App's webhook URL reaches it.
`

// ghCLI runs the GitHub CLI with stdin, returning its standard output.
type ghCLI func(ctx context.Context, stdin []byte, args ...string) ([]byte, error)

// ghWaitDelay bounds how long a gh call outlives its deadline: a child it
// started, such as a credential helper, can hold its output open after gh
// itself is killed.
const ghWaitDelay = 5 * time.Second

// runGH runs the gh binary on PATH, always against github.com: the App lives
// there, so the test repository has to as well.
func runGH(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "gh", args...)
	cmd.WaitDelay = ghWaitDelay
	cmd.Env = githubDotComEnv(os.Environ())
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.Bytes(), fmt.Errorf("gh %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

// signInCheckTimedOut tells a gh that ran out of time from one that answered
// "not signed in". exec reports a deadline as the process being killed, so
// the context says which it was.
func signInCheckTimedOut(ctx context.Context, err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded)
}

// githubDotComEnv is environ with GH_HOST set to github.com, replacing any
// GitHub Enterprise host the user selected for gh.
func githubDotComEnv(environ []string) []string {
	env := make([]string, 0, len(environ)+1)
	for _, kv := range environ {
		if !strings.HasPrefix(kv, "GH_HOST=") {
			env = append(env, kv)
		}
	}
	return append(env, "GH_HOST=github.com")
}

// testRepoOffer decides whether the setup page can offer a test repository,
// and builds the function that creates it. The repository starts with the
// schema files in schemaDir, so it needs those files and a signed-in gh.
func testRepoOffer(ctx context.Context, schemaDir string, gh ghCLI, lookPath func(string) (string, error), out io.Writer) *githubmanifest.TestRepoOffer {
	unavailable := func(reason string) *githubmanifest.TestRepoOffer {
		return &githubmanifest.TestRepoOffer{Unavailable: reason}
	}
	files, err := initSchemaSnapshot(schemaDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return unavailable("Run schemabot init first: the test repository starts from its schema files.")
		}
		return unavailable(fmt.Sprintf("Could not read the schema files in %s: %v", schemaDir, err))
	}
	if _, ok := files["schemabot.yaml"]; !ok {
		return unavailable(fmt.Sprintf("Run schemabot init first: %s has no schemabot.yaml.", schemaDir))
	}
	return testRepoOfferFor(ctx, files, gh, lookPath, out)
}

// testRepoOfferFor offers a test repository that starts with files, keyed by
// their path under schema/, when gh is installed and signed in.
func testRepoOfferFor(ctx context.Context, files map[string]string, gh ghCLI, lookPath func(string) (string, error), out io.Writer) *githubmanifest.TestRepoOffer {
	unavailable := func(reason string) *githubmanifest.TestRepoOffer {
		return &githubmanifest.TestRepoOffer{Unavailable: reason}
	}
	if _, err := lookPath("gh"); err != nil {
		return unavailable("Install the GitHub CLI (gh) to create one from here.")
	}
	authCtx, cancel := context.WithTimeout(ctx, ghAuthCheckTimeout)
	defer cancel()
	if _, err := gh(authCtx, nil, "auth", "status", "--hostname", "github.com"); err != nil {
		if signInCheckTimedOut(authCtx, err) {
			slog.Warn("gh auth status did not answer in time; not offering a test repository", "timeout", ghAuthCheckTimeout)
			return unavailable("The GitHub CLI (gh) did not answer in time, so this setup can't create one.")
		}
		slog.Debug("gh is not signed in to github.com; not offering a test repository", "error", err)
		return unavailable("Sign in to the GitHub CLI with gh auth login to create one from here.")
	}
	return &githubmanifest.TestRepoOffer{
		Create: func(ctx context.Context, owner string) (githubmanifest.TestRepo, error) {
			repo, err := createTestRepo(ctx, gh, owner, files, out)
			if err != nil {
				// Say so before the browser moves on to the install, so the
				// user does not install the App expecting a repository.
				if _, printErr := fmt.Fprint(out, testRepoFailure(err)); printErr != nil {
					slog.Warn("could not print the test repository failure", "owner", owner, "error", printErr)
				}
			}
			return repo, err
		},
	}
}

// createTestRepo makes a private repository under owner holding the schema
// files under schema/. It writes them as one commit through GitHub's API, so
// it needs no local git checkout or identity.
func createTestRepo(ctx context.Context, gh ghCLI, owner string, files map[string]string, out io.Writer) (githubmanifest.TestRepo, error) {
	name, err := freeTestRepoName(ctx, gh, owner)
	if err != nil {
		return githubmanifest.TestRepo{}, err
	}
	fullName := owner + "/" + name
	if _, err := fmt.Fprintf(out, "Creating the private test repository %s with your schema files.\n", fullName); err != nil {
		return githubmanifest.TestRepo{}, fmt.Errorf("print the test repository step: %w", err)
	}
	if _, err := gh(ctx, nil, "repo", "create", fullName, "--private", "--add-readme",
		"--description", "Try SchemaBot out: open a pull request that changes a schema file"); err != nil {
		return githubmanifest.TestRepo{}, fmt.Errorf("create %s: %w", fullName, err)
	}
	// From here on the repository exists, so a failure names it rather
	// than reading as if nothing was created.
	incomplete := func(err error) (githubmanifest.TestRepo, error) {
		created := githubmanifest.TestRepo{FullName: fullName, URL: githubmanifest.DefaultGitHubURL + "/" + fullName}
		return githubmanifest.TestRepo{}, &githubmanifest.IncompleteTestRepoError{Repo: created, Err: err}
	}

	var repo struct {
		ID            int64  `json:"id"`
		HTMLURL       string `json:"html_url"`
		DefaultBranch string `json:"default_branch"`
		Owner         struct {
			ID int64 `json:"id"`
		} `json:"owner"`
	}
	if err := ghJSON(ctx, gh, nil, &repo, "api", "repos/"+fullName); err != nil {
		return incomplete(fmt.Errorf("look up the new repository: %w", err))
	}
	if repo.ID == 0 || repo.Owner.ID == 0 || repo.DefaultBranch == "" || repo.HTMLURL == "" {
		return incomplete(errors.New("GitHub's answer for it lacks its ID, owner ID, default branch, or URL"))
	}
	if err := pushSchemaFiles(ctx, gh, fullName, repo.DefaultBranch, files); err != nil {
		return incomplete(fmt.Errorf("add the schema files: %w", err))
	}
	// A pull request whose base branch moved on offers to update its branch,
	// so a plan made against an older default branch is a click from being
	// made against the current one.
	if _, err := gh(ctx, []byte(`{"allow_update_branch":true}`), "api", "--method", "PATCH", "repos/"+fullName, "--input", "-"); err != nil {
		return incomplete(fmt.Errorf("turn on suggesting updates to pull request branches: %w", err))
	}
	return githubmanifest.TestRepo{FullName: fullName, URL: repo.HTMLURL, ID: repo.ID, OwnerID: repo.Owner.ID}, nil
}

// freeTestRepoName is the first of schemabot-test, schemabot-test-2, ...
// that owner does not have yet.
func freeTestRepoName(ctx context.Context, gh ghCLI, owner string) (string, error) {
	for n := 1; n <= maxTestRepoSuffix; n++ {
		name := testRepoName
		if n > 1 {
			name = fmt.Sprintf("%s-%d", testRepoName, n)
		}
		taken, err := repoExists(ctx, gh, owner+"/"+name)
		if err != nil {
			return "", err
		}
		if !taken {
			return name, nil
		}
	}
	return "", fmt.Errorf("%s already has repositories named %s through %s-%d", owner, testRepoName, testRepoName, maxTestRepoSuffix)
}

// repoExists asks GitHub for the repository. gh exits non-zero for any
// error, so the answer comes from the HTTP status line --include prints.
func repoExists(ctx context.Context, gh ghCLI, fullName string) (bool, error) {
	stdout, err := gh(ctx, nil, "api", "--include", "--silent", "repos/"+fullName)
	status, statusErr := httpStatus(stdout)
	switch {
	case statusErr != nil && err != nil:
		return false, fmt.Errorf("check whether %s exists: %w", fullName, err)
	case statusErr != nil:
		return false, fmt.Errorf("check whether %s exists: %w", fullName, statusErr)
	case status == 404:
		return false, nil
	case status == 200:
		return true, nil
	default:
		return false, fmt.Errorf("check whether %s exists: GitHub answered HTTP %d", fullName, status)
	}
}

// httpStatus reads the status code from the status line that starts gh's
// --include output, such as "HTTP/2.0 404 Not Found".
func httpStatus(response []byte) (int, error) {
	line, _, _ := bufio.NewReader(bytes.NewReader(response)).ReadLine()
	var proto string
	var code int
	if _, err := fmt.Sscanf(string(line), "%s %d", &proto, &code); err != nil || !strings.HasPrefix(proto, "HTTP/") {
		return 0, fmt.Errorf("gh printed no HTTP status line")
	}
	return code, nil
}

// newBranchAttempts and newBranchRetryDelay bound how long pushSchemaFiles
// waits for a repository created a moment ago: GitHub writes its first
// commit asynchronously, so the branch can be missing at first.
const newBranchAttempts = 5

var newBranchRetryDelay = time.Second

// readNewBranch reads the branch of a repository created a moment ago into
// ref, trying again while GitHub may still be writing its first commit.
func readNewBranch(ctx context.Context, gh ghCLI, fullName, branch string, ref any) error {
	var err error
	for attempt := 1; attempt <= newBranchAttempts; attempt++ {
		if err = ghJSON(ctx, gh, nil, ref, "api", "repos/"+fullName+"/git/ref/heads/"+branch); err == nil {
			return nil
		}
		if attempt == newBranchAttempts {
			break
		}
		slog.Debug("the new repository's branch is not readable yet; trying again", "repository", fullName, "branch", branch, "attempt", attempt, "error", err)
		select {
		case <-ctx.Done():
			return fmt.Errorf("read branch %s: %w", branch, errors.Join(err, ctx.Err()))
		case <-time.After(newBranchRetryDelay):
		}
	}
	return fmt.Errorf("read branch %s after %d attempts: %w", branch, newBranchAttempts, err)
}

// pushSchemaFiles commits the README and the schema files on top of the
// branch's first commit: one tree, one commit, then the branch moves to it.
func pushSchemaFiles(ctx context.Context, gh ghCLI, fullName, branch string, files map[string]string) error {
	var ref struct {
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	if err := readNewBranch(ctx, gh, fullName, branch, &ref); err != nil {
		return err
	}

	type entry struct {
		Path    string `json:"path"`
		Mode    string `json:"mode"`
		Type    string `json:"type"`
		Content string `json:"content"`
	}
	entries := []entry{{Path: "README.md", Mode: "100644", Type: "blob", Content: testRepoReadme}}
	paths := make([]string, 0, len(files))
	for p := range files {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		entries = append(entries, entry{Path: path.Join("schema", filepath.ToSlash(p)), Mode: "100644", Type: "blob", Content: files[p]})
	}
	var tree struct {
		SHA string `json:"sha"`
	}
	if err := ghJSONInput(ctx, gh, &tree, "repos/"+fullName+"/git/trees", map[string]any{"base_tree": ref.Object.SHA, "tree": entries}); err != nil {
		return fmt.Errorf("write the file tree: %w", err)
	}
	var commit struct {
		SHA string `json:"sha"`
	}
	if err := ghJSONInput(ctx, gh, &commit, "repos/"+fullName+"/git/commits", map[string]any{
		"message": "Add schema files", "tree": tree.SHA, "parents": []string{ref.Object.SHA},
	}); err != nil {
		return fmt.Errorf("commit the files: %w", err)
	}
	body, err := json.Marshal(map[string]any{"sha": commit.SHA})
	if err != nil {
		return fmt.Errorf("encode the branch update: %w", err)
	}
	if _, err := gh(ctx, body, "api", "--method", "PATCH", "repos/"+fullName+"/git/refs/heads/"+branch, "--input", "-"); err != nil {
		return fmt.Errorf("move branch %s to the new commit: %w", branch, err)
	}
	return nil
}

// ghJSONInput POSTs body to a GitHub API path through gh and decodes the
// answer into v.
func ghJSONInput(ctx context.Context, gh ghCLI, v any, apiPath string, body any) error {
	input, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode the request to %s: %w", apiPath, err)
	}
	return ghJSON(ctx, gh, input, v, "api", "--method", "POST", apiPath, "--input", "-")
}

// ghJSON runs gh and decodes its JSON output into v.
func ghJSON(ctx context.Context, gh ghCLI, stdin []byte, v any, args ...string) error {
	stdout, err := gh(ctx, stdin, args...)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(stdout, v); err != nil {
		return fmt.Errorf("decode gh %s output: %w", strings.Join(args, " "), err)
	}
	return nil
}
