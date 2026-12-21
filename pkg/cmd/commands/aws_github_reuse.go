package commands

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/githubmanifest"
)

// awsGitHubChoice is what the operator chose in the wizard when an App was
// already saved on this computer: to run SchemaBot as it, and where its demo
// pull request goes. The zero value is create's default, a new App.
type awsGitHubChoice struct {
	// App is the saved App to run SchemaBot as; nil for a new one.
	App *githubmanifest.Saved
	// Repo is the test repository the demo pull request goes in, empty
	// when NewRepo makes one.
	Repo string
	// NewRepo makes a new test repository for App before anything in AWS.
	NewRepo bool
}

// repoNote says where the demo pull request goes, for the wizard's GitHub
// row.
func (c awsGitHubChoice) repoNote() string {
	if c.NewRepo {
		return "a new test repository"
	}
	return "test repository " + c.Repo
}

// newestSavedApp is the App saved last in root, the one the wizard offers
// to reuse; nil when there is none.
func newestSavedApp(root string) (*githubmanifest.Saved, error) {
	saved, err := githubmanifest.FindSaved(root)
	if err != nil {
		return nil, err
	}
	var newest *githubmanifest.Saved
	var newestAt time.Time
	for i := range saved {
		info, err := os.Stat(filepath.Join(saved[i].Dir, githubmanifest.AppFile))
		if err != nil {
			return nil, fmt.Errorf("find when app %s was saved: %w", saved[i].App.Slug, err)
		}
		if newest == nil || info.ModTime().After(newestAt) {
			newest, newestAt = &saved[i], info.ModTime()
		}
	}
	return newest, nil
}

// awsAppCheck is what GitHub says about a saved App the operator chose to
// reuse, and about the test repository its demo pull request would go in.
type awsAppCheck struct {
	// Missing is what keeps the App from running SchemaBot, and FixURL is
	// where on GitHub to fix it.
	Missing []string
	FixURL  string
	// Repo is the newest test repository that still holds the shop sample,
	// or empty when there is none and create makes one.
	Repo string
	// RepoMissing is what keeps the App from running SchemaBot on Repo,
	// and RepoFixURL is where to fix it.
	RepoMissing []string
	RepoFixURL  string
}

// checkSavedApp checks a saved App before create runs SchemaBot as it: the
// App has every event and permission SchemaBot needs and is installed on
// its account, and the newest test repository that still holds the shop
// sample, if any, is one the App can run on.
func checkSavedApp(ctx context.Context, apiURL *url.URL, gh ghCLI, saved githubmanifest.Saved, engine string) (awsAppCheck, error) {
	missing, err := githubmanifest.CheckApp(ctx, apiURL, saved)
	if errors.Is(err, githubmanifest.ErrAppUnknown) {
		slog.Warn("GitHub refused a saved App's key", "app", saved.App.Slug, "app_id", saved.App.ID, "dir", saved.Dir, "error", err)
		return awsAppCheck{Missing: []string{"GitHub refuses its saved key: the App, or the key, was deleted"}}, nil
	}
	if err != nil {
		return awsAppCheck{}, err
	}
	if len(missing) > 0 {
		githubURL, err := saved.App.GitHubURL()
		if err != nil {
			return awsAppCheck{}, err
		}
		return awsAppCheck{Missing: missing, FixURL: saved.App.SettingsURL(githubURL) + "/permissions"}, nil
	}
	_, found, err := githubmanifest.AccountInstallation(ctx, apiURL, saved, saved.App.Owner)
	switch {
	case errors.Is(err, githubmanifest.ErrInstallationSuspended):
		return awsAppCheck{Missing: []string{"its installation on " + saved.App.Owner + " is suspended"}, FixURL: saved.App.InstallURL()}, nil
	case err != nil:
		return awsAppCheck{}, err
	case !found:
		return awsAppCheck{Missing: []string{"it is not installed on " + saved.App.Owner}, FixURL: saved.App.InstallURL()}, nil
	}
	repo, err := findTestRepo(ctx, gh, saved.App.Owner, engine)
	if err != nil || repo == "" {
		return awsAppCheck{}, err
	}
	access, err := githubmanifest.CheckRepo(ctx, apiURL, saved, repo)
	if err != nil {
		return awsAppCheck{}, err
	}
	return awsAppCheck{Repo: repo, RepoMissing: access.Missing, RepoFixURL: access.FixURL}, nil
}

// testRepo is what create reads about a test repository to decide whether
// the demo pull request can go in it.
type testRepo struct {
	FullName      string    `json:"full_name"`
	Archived      bool      `json:"archived"`
	DefaultBranch string    `json:"default_branch"`
	CreatedAt     time.Time `json:"created_at"`
	Permissions   struct {
		Push bool `json:"push"`
	} `json:"permissions"`
}

// findTestRepo finds the newest test repository owner has that still holds
// the engine's shop sample unchanged, so a demo pull request opened there
// adds the same column it adds anywhere. create names them schemabot-test,
// schemabot-test-2 and on, taking the first free name, so a name freed by
// a deleted repository can be newer than the names after it: every name
// is read, and the newest by creation wins. Empty when none qualifies.
func findTestRepo(ctx context.Context, gh ghCLI, owner, engine string) (string, error) {
	var repos []testRepo
	for n := 1; n <= maxTestRepoSuffix; n++ {
		name := testRepoName
		if n > 1 {
			name = fmt.Sprintf("%s-%d", testRepoName, n)
		}
		repo, found, err := readTestRepo(ctx, gh, owner+"/"+name)
		if err != nil {
			return "", err
		}
		if !found {
			slog.Debug("aws create found no test repository by this name", "repository", owner+"/"+name)
			continue
		}
		repos = append(repos, repo)
	}
	slices.SortStableFunc(repos, func(a, b testRepo) int { return b.CreatedAt.Compare(a.CreatedAt) })
	for _, repo := range repos {
		unusable, err := testRepoUnusable(ctx, gh, repo, engine)
		if err != nil {
			return "", err
		}
		if unusable == "" {
			return repo.FullName, nil
		}
		slog.Info("aws create skips a test repository", "repository", repo.FullName, "engine", engine, "reason", unusable)
	}
	return "", nil
}

// readTestRepo reads fullName from GitHub; found is false when there is
// no repository by that name.
func readTestRepo(ctx context.Context, gh ghCLI, fullName string) (repo testRepo, found bool, err error) {
	stdout, ghErr := gh(ctx, nil, "api", "--include", "repos/"+fullName)
	status, body, err := splitGHResponse(stdout)
	switch {
	case err != nil && ghErr != nil:
		return testRepo{}, false, fmt.Errorf("read %s: %w", fullName, ghErr)
	case err != nil:
		return testRepo{}, false, fmt.Errorf("read %s: %w", fullName, err)
	case status == http.StatusNotFound:
		return testRepo{}, false, nil
	case status != http.StatusOK:
		return testRepo{}, false, fmt.Errorf("read %s: GitHub answered HTTP %d", fullName, status)
	}
	if err := json.Unmarshal(body, &repo); err != nil {
		return testRepo{}, false, fmt.Errorf("read %s: %w", fullName, err)
	}
	repo.FullName = fullName
	return repo, true, nil
}

// testRepoUnusable says why the demo pull request cannot go in repo: it is
// archived, you cannot push to it, or its schema directory is no longer
// the engine's shop sample, file for file. Empty when it can.
func testRepoUnusable(ctx context.Context, gh ghCLI, repo testRepo, engine string) (string, error) {
	switch {
	case repo.Archived:
		return "it is archived", nil
	case !repo.Permissions.Push:
		return "you cannot push to it", nil
	}
	sample, err := awsdeploy.SampleSchema(engine)
	if err != nil {
		return "", err
	}
	files, err := schemaFiles(ctx, gh, repo)
	if err != nil {
		return "", err
	}
	for _, file := range slices.Sorted(maps.Keys(sample)) {
		if !slices.Contains(files, file) {
			return path.Join(sampleSchemaDir, file) + " is missing", nil
		}
	}
	for _, file := range files {
		if _, ok := sample[file]; !ok {
			return path.Join(sampleSchemaDir, file) + " is not in the " + engineTitle(engine) + " shop sample", nil
		}
	}
	for _, file := range files {
		filePath := path.Join(sampleSchemaDir, file)
		content, found, err := repoFile(ctx, gh, repo.FullName, filePath, repo.DefaultBranch)
		switch {
		case err != nil:
			return "", err
		case !found:
			return filePath + " is missing", nil
		case strings.TrimSpace(content.Text) != strings.TrimSpace(sample[file]):
			return filePath + " is no longer the " + engineTitle(engine) + " shop sample's", nil
		}
	}
	return "", nil
}

// sampleSchemaDir is the directory create puts the shop sample in.
const sampleSchemaDir = "schema"

// schemaFiles lists every file under the schema directory on repo's
// default branch, relative to that directory and sorted, in one read of
// the branch's tree.
func schemaFiles(ctx context.Context, gh ghCLI, repo testRepo) ([]string, error) {
	var tree struct {
		Truncated bool `json:"truncated"`
		Tree      []struct {
			Path string `json:"path"`
			Type string `json:"type"`
		} `json:"tree"`
	}
	treePath := "repos/" + repo.FullName + "/git/trees/" + url.PathEscape(repo.DefaultBranch) + "?recursive=1"
	if err := ghJSON(ctx, gh, nil, &tree, "api", treePath); err != nil {
		return nil, fmt.Errorf("list the files in %s: %w", repo.FullName, err)
	}
	if tree.Truncated {
		return nil, fmt.Errorf("list the files in %s: GitHub cut the list short, so it holds far more than the shop sample", repo.FullName)
	}
	var files []string
	for _, entry := range tree.Tree {
		if entry.Type != "blob" {
			continue
		}
		if file, ok := strings.CutPrefix(entry.Path, sampleSchemaDir+"/"); ok {
			files = append(files, file)
		}
	}
	slices.Sort(files)
	return files, nil
}

// repoContent is one file as GitHub holds it: its text, and the SHA of the
// blob a commit that replaces it has to name.
type repoContent struct {
	Text string
	SHA  string
}

// repoFile reads one file at ref, a branch or commit, of fullName; found
// is false when the file is not there.
func repoFile(ctx context.Context, gh ghCLI, fullName, filePath, ref string) (file repoContent, found bool, err error) {
	stdout, ghErr := gh(ctx, nil, "api", "--include", "repos/"+fullName+"/contents/"+filePath+"?ref="+url.QueryEscape(ref))
	status, body, err := splitGHResponse(stdout)
	switch {
	case err != nil && ghErr != nil:
		return repoContent{}, false, fmt.Errorf("read %s in %s: %w", filePath, fullName, ghErr)
	case err != nil:
		return repoContent{}, false, fmt.Errorf("read %s in %s: %w", filePath, fullName, err)
	case status == http.StatusNotFound:
		return repoContent{}, false, nil
	case status != http.StatusOK:
		return repoContent{}, false, fmt.Errorf("read %s in %s: GitHub answered HTTP %d", filePath, fullName, status)
	}
	var payload struct {
		Content string `json:"content"`
		SHA     string `json:"sha"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return repoContent{}, false, fmt.Errorf("read %s in %s: %w", filePath, fullName, err)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(payload.Content, "\n", ""))
	if err != nil {
		return repoContent{}, false, fmt.Errorf("decode %s in %s: %w", filePath, fullName, err)
	}
	return repoContent{Text: string(decoded), SHA: payload.SHA}, true, nil
}

// createTestRepoForApp makes a new test repository with the shop sample
// for a saved App, and adds it to the App's installation when the
// installation covers chosen repositories only, so SchemaBot sees the demo
// pull request.
func createTestRepoForApp(ctx context.Context, gh ghCLI, apiURL *url.URL, saved githubmanifest.Saved, engine string, out io.Writer) (string, error) {
	files, err := awsdeploy.SampleSchema(engine)
	if err != nil {
		return "", err
	}
	repo, err := createTestRepo(ctx, gh, saved.App.Owner, files, out)
	if err != nil {
		return "", err
	}
	inst, found, err := githubmanifest.AccountInstallation(ctx, apiURL, saved, saved.App.Owner)
	switch {
	case err != nil:
		return "", fmt.Errorf("created %s, but could not find app %s on %s: %w", repo.FullName, saved.App.Slug, saved.App.Owner, err)
	case !found:
		return "", fmt.Errorf("created %s, but app %s is not installed on %s. Install it on %s at %s and run create again", repo.FullName, saved.App.Slug, saved.App.Owner, repo.FullName, saved.App.InstallURL())
	case inst.AllRepos:
		slog.Info("aws create made a test repository the App's installation already covers", "repository", repo.FullName, "app", saved.App.Slug, "installation_id", inst.ID)
	default:
		githubURL, err := saved.App.GitHubURL()
		if err != nil {
			return "", err
		}
		if _, err := gh(ctx, nil, "api", "--method", "PUT", fmt.Sprintf("user/installations/%d/repositories/%d", inst.ID, repo.ID)); err != nil {
			return "", fmt.Errorf("created %s, but could not add it to app %s (%w). Add it at %s and run create again", repo.FullName, saved.App.Slug, err, inst.SettingsURL(githubURL))
		}
		slog.Info("aws create added the new test repository to the App's installation", "repository", repo.FullName, "app", saved.App.Slug, "installation_id", inst.ID)
	}
	access, err := githubmanifest.CheckRepo(ctx, apiURL, saved, repo.FullName)
	if err != nil {
		return "", fmt.Errorf("created %s, but could not check that app %s can run on it: %w", repo.FullName, saved.App.Slug, err)
	}
	if len(access.Missing) > 0 {
		return "", fmt.Errorf("created %s, but app %s cannot run on it: %s. Fix it at %s and run create again", repo.FullName, saved.App.Slug, strings.Join(access.Missing, ", "), access.FixURL)
	}
	return repo.FullName, nil
}
