package commands

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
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
		return awsAppCheck{Missing: missing, FixURL: saved.App.SettingsURL(githubmanifest.DefaultGitHubURL) + "/permissions"}, nil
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

// findTestRepo finds the newest test repository owner has that still holds
// the engine's shop sample unchanged, so a demo pull request opened there
// adds the same column it adds anywhere. create names them schemabot-test,
// schemabot-test-2 and on, taking the first free name, so the search stops
// at the first name that is free. Empty when none qualifies.
func findTestRepo(ctx context.Context, gh ghCLI, owner, engine string) (string, error) {
	var names []string
	for n := 1; n <= maxTestRepoSuffix; n++ {
		name := testRepoName
		if n > 1 {
			name = fmt.Sprintf("%s-%d", testRepoName, n)
		}
		exists, err := repoExists(ctx, gh, owner+"/"+name)
		if err != nil {
			return "", err
		}
		if !exists {
			break
		}
		names = append(names, owner+"/"+name)
	}
	for i := len(names) - 1; i >= 0; i-- {
		unusable, err := testRepoUnusable(ctx, gh, names[i], engine)
		if err != nil {
			return "", err
		}
		if unusable == "" {
			return names[i], nil
		}
		slog.Info("aws create skips a test repository", "repository", names[i], "engine", engine, "reason", unusable)
	}
	return "", nil
}

// testRepoUnusable says why the demo pull request cannot go in fullName:
// it is archived, you cannot push to it, or its schema files are no longer
// the engine's shop sample. Empty when it can.
func testRepoUnusable(ctx context.Context, gh ghCLI, fullName, engine string) (string, error) {
	var repo struct {
		Archived      bool   `json:"archived"`
		DefaultBranch string `json:"default_branch"`
		Permissions   struct {
			Push bool `json:"push"`
		} `json:"permissions"`
	}
	if err := ghJSON(ctx, gh, nil, &repo, "api", "repos/"+fullName); err != nil {
		return "", fmt.Errorf("read %s: %w", fullName, err)
	}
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
	change, _, err := awsdeploy.SampleChange(engine)
	if err != nil {
		return "", err
	}
	for _, file := range []string{"schemabot.yaml", change} {
		filePath := path.Join("schema", file)
		content, found, err := repoFile(ctx, gh, fullName, filePath, repo.DefaultBranch)
		switch {
		case err != nil:
			return "", err
		case !found:
			return filePath + " is missing", nil
		case strings.TrimSpace(content) != strings.TrimSpace(sample[file]):
			return filePath + " is no longer the " + engineTitle(engine) + " shop sample's", nil
		}
	}
	return "", nil
}

// repoFile reads one file from a branch of fullName; found is false when
// the file is not there.
func repoFile(ctx context.Context, gh ghCLI, fullName, filePath, branch string) (content string, found bool, err error) {
	stdout, ghErr := gh(ctx, nil, "api", "--include", "repos/"+fullName+"/contents/"+filePath+"?ref="+url.QueryEscape(branch))
	status, body, err := splitGHResponse(stdout)
	switch {
	case err != nil && ghErr != nil:
		return "", false, fmt.Errorf("read %s in %s: %w", filePath, fullName, ghErr)
	case err != nil:
		return "", false, fmt.Errorf("read %s in %s: %w", filePath, fullName, err)
	case status == http.StatusNotFound:
		return "", false, nil
	case status != http.StatusOK:
		return "", false, fmt.Errorf("read %s in %s: GitHub answered HTTP %d", filePath, fullName, status)
	}
	var file struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(body, &file); err != nil {
		return "", false, fmt.Errorf("read %s in %s: %w", filePath, fullName, err)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(file.Content, "\n", ""))
	if err != nil {
		return "", false, fmt.Errorf("decode %s in %s: %w", filePath, fullName, err)
	}
	return string(decoded), true, nil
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
		return "", fmt.Errorf("created %s, but app %s is not installed on %s; install it on %s at %s and run create again", repo.FullName, saved.App.Slug, saved.App.Owner, repo.FullName, saved.App.InstallURL())
	case inst.AllRepos:
		return repo.FullName, nil
	}
	if _, err := gh(ctx, nil, "api", "--method", "PUT", fmt.Sprintf("user/installations/%d/repositories/%d", inst.ID, repo.ID)); err != nil {
		return "", fmt.Errorf("created %s, but could not add it to app %s; add it at %s and run create again: %w", repo.FullName, saved.App.Slug, inst.SettingsURL(), err)
	}
	slog.Info("aws create added the new test repository to the App's installation", "repository", repo.FullName, "app", saved.App.Slug, "installation_id", inst.ID)
	return repo.FullName, nil
}
