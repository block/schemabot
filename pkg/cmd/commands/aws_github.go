package commands

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path"
	"path/filepath"
	"time"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/githubmanifest"
)

// demoBranch is the branch the demo pull request changes the schema on.
const demoBranch = "try-schemabot"

// demoCommentTimeout bounds the wait for SchemaBot's first comment on the
// demo pull request. A plan of the sample takes seconds once the webhook
// arrives; the rest is GitHub delivering it.
const demoCommentTimeout = 5 * time.Minute

// connectGitHub creates the GitHub App SchemaBot runs as, pointed at the
// setup's webhook URL, with a test repository holding the shop sample. It
// passes the App to the server, then opens a pull request that changes the
// sample and waits for SchemaBot to comment on it. Steps the user skips in
// the browser end the step early with a note, not an error: the server runs
// either way.
func connectGitHub(ctx context.Context, out io.Writer, setup *awsSetup, dir string, tf awsdeploy.Terraform, outputs awsdeploy.Outputs) error {
	files, err := awsdeploy.SampleSchema(setup.Engine)
	if err != nil {
		return err
	}
	app := &GitHubCreateAppCmd{WebhookURL: outputs.WebhookURL, schemaFiles: files, out: out}
	saved, err := app.create(ctx)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "\nCreated GitHub App %s. Passing it to SchemaBot...\n", saved.App.Slug)

	setup.GitHub = &awsdeploy.GitHubApp{
		AppID:             saved.App.ID,
		PrivateKeyFile:    filepath.Join(saved.Dir, githubmanifest.PrivateKeyFile),
		WebhookSecretFile: filepath.Join(saved.Dir, githubmanifest.WebhookSecretFile),
	}
	if err := awsdeploy.WriteRoot(dir, setup.Settings); err != nil {
		return err
	}
	if err := writeAWSSetup(dir, *setup); err != nil {
		return err
	}
	if err := tf.Apply(ctx); err != nil {
		return err
	}
	healthCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := awsdeploy.WaitHealthy(healthCtx, http.DefaultClient, outputs.URL); err != nil {
		return fmt.Errorf("SchemaBot did not come back after taking the GitHub App; check its logs in %s: %w", outputs.LogGroup, err)
	}

	switch {
	case saved.Installation == nil:
		_, _ = fmt.Fprintf(out, "\nThe App is not installed yet. Install it on the repositories SchemaBot should watch:\n  %s\n", saved.App.InstallURL())
		return nil
	case saved.TestRepoErr != nil:
		_, _ = fmt.Fprint(out, "\n"+testRepoFailure(saved.TestRepoErr))
		return nil
	case saved.TestRepo == nil:
		_, _ = fmt.Fprintln(out, "\nSchemaBot answers pull requests on the repositories you installed the App on. Add a schemabot.yaml there to try a change.")
		return nil
	}

	pr, err := openDemoPR(ctx, runGH, saved.TestRepo.FullName, setup.Engine)
	if err != nil {
		return fmt.Errorf("open the demo pull request in %s: %w", saved.TestRepo.FullName, err)
	}
	_, _ = fmt.Fprintf(out, "\nOpened %s, which adds a note column to orders. Waiting for SchemaBot's plan...\n", pr.URL)
	commentCtx, cancelComment := context.WithTimeout(ctx, demoCommentTimeout)
	defer cancelComment()
	if err := waitForAppComment(commentCtx, runGH, saved.TestRepo.FullName, pr.Number, saved.App.Slug); err != nil {
		slog.Warn("SchemaBot did not comment on the demo pull request in time", "repository", saved.TestRepo.FullName, "pr", pr.Number, "error", err)
		_, _ = fmt.Fprintf(out, "SchemaBot has not commented yet. Its logs are in %s; the pull request is %s\n", outputs.LogGroup, pr.URL)
		return nil
	}
	_, _ = fmt.Fprintf(out, "SchemaBot planned the change: %s\nComment `schemabot apply -e staging` on the pull request to apply it.\n", pr.URL)
	return nil
}

// demoPR is the pull request openDemoPR opened.
type demoPR struct {
	Number int    `json:"number"`
	URL    string `json:"html_url"`
}

// openDemoPR commits the sample's first change on a new branch and opens a
// pull request for it, all through GitHub's API, so it needs no checkout.
func openDemoPR(ctx context.Context, gh ghCLI, fullName, engine string) (demoPR, error) {
	file, content, err := awsdeploy.SampleChange(engine)
	if err != nil {
		return demoPR{}, err
	}
	var repo struct {
		DefaultBranch string `json:"default_branch"`
	}
	if err := ghJSON(ctx, gh, nil, &repo, "api", "repos/"+fullName); err != nil {
		return demoPR{}, fmt.Errorf("read the repository: %w", err)
	}
	var base struct {
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	if err := ghJSON(ctx, gh, nil, &base, "api", "repos/"+fullName+"/git/ref/heads/"+repo.DefaultBranch); err != nil {
		return demoPR{}, fmt.Errorf("read branch %s: %w", repo.DefaultBranch, err)
	}
	var created struct {
		Ref string `json:"ref"`
	}
	if err := ghJSONInput(ctx, gh, &created, "repos/"+fullName+"/git/refs", map[string]any{
		"ref": "refs/heads/" + demoBranch, "sha": base.Object.SHA,
	}); err != nil {
		return demoPR{}, fmt.Errorf("create branch %s: %w", demoBranch, err)
	}
	filePath := path.Join("schema", file)
	var current struct {
		SHA string `json:"sha"`
	}
	if err := ghJSON(ctx, gh, nil, &current, "api", "repos/"+fullName+"/contents/"+filePath+"?ref="+demoBranch); err != nil {
		return demoPR{}, fmt.Errorf("read %s: %w", filePath, err)
	}
	update, err := json.Marshal(map[string]any{
		"message": "Add a note column to orders",
		"content": base64.StdEncoding.EncodeToString([]byte(content)),
		"sha":     current.SHA,
		"branch":  demoBranch,
	})
	if err != nil {
		return demoPR{}, fmt.Errorf("encode the change to %s: %w", filePath, err)
	}
	if _, err := gh(ctx, update, "api", "--method", "PUT", "repos/"+fullName+"/contents/"+filePath, "--input", "-"); err != nil {
		return demoPR{}, fmt.Errorf("commit %s: %w", filePath, err)
	}
	var pr demoPR
	if err := ghJSONInput(ctx, gh, &pr, "repos/"+fullName+"/pulls", map[string]any{
		"title": "Add a note column to orders",
		"head":  demoBranch,
		"base":  repo.DefaultBranch,
		"body":  "Adds a nullable `note` column to `orders`. SchemaBot comments with its plan for the change.",
	}); err != nil {
		return demoPR{}, fmt.Errorf("open the pull request: %w", err)
	}
	return pr, nil
}

// waitForAppComment waits until the App comments on the pull request.
func waitForAppComment(ctx context.Context, gh ghCLI, fullName string, number int, appSlug string) error {
	login := appSlug + "[bot]"
	for {
		var comments []struct {
			User struct {
				Login string `json:"login"`
			} `json:"user"`
		}
		err := ghJSON(ctx, gh, nil, &comments, "api", fmt.Sprintf("repos/%s/issues/%d/comments", fullName, number))
		if err != nil {
			slog.Debug("could not read the demo pull request's comments; trying again", "repository", fullName, "pr", number, "error", err)
		}
		for _, comment := range comments {
			if comment.User.Login == login {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no comment from %s on %s#%d: %w", login, fullName, number, ctx.Err())
		case <-time.After(5 * time.Second):
		}
	}
}

// githubReady reports whether create can connect GitHub from here: someone
// at the terminal to click through the browser, and a signed-in gh for the
// test repository and the demo pull request.
func githubReady(ctx context.Context, lookPath func(string) (string, error)) (bool, string) {
	if _, err := lookPath("gh"); err != nil {
		return false, "install the GitHub CLI (gh)"
	}
	authCtx, cancel := context.WithTimeout(ctx, ghAuthCheckTimeout)
	defer cancel()
	if _, err := runGH(authCtx, nil, "auth", "status", "--hostname", "github.com"); err != nil {
		return false, "sign in with gh auth login"
	}
	return true, ""
}
