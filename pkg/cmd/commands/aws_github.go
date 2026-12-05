package commands

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"time"

	"github.com/google/go-github/v86/github"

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

	// Record the demo before the steps that can fail, so a later create
	// finishes it instead of leaving it half done.
	setup.Demo = &awsDemo{Repo: saved.TestRepo.FullName, AppSlug: saved.App.Slug}
	if err := writeAWSSetup(dir, *setup); err != nil {
		return err
	}
	return runDemo(ctx, out, runGH, setup, dir, outputs.LogGroup)
}

// awsDemo is a demo pull request create has yet to finish: the test
// repository it goes in, the App that plans it, and the pull request once it
// is open.
type awsDemo struct {
	Repo    string  `json:"repo"`
	AppSlug string  `json:"app_slug"`
	PR      *demoPR `json:"pr,omitempty"`
}

// runDemo opens the demo pull request, unless an earlier create already
// did, and waits for SchemaBot's plan of it. The setup's record keeps the
// demo until SchemaBot has planned it, so a create that stops part-way picks
// it up again.
func runDemo(ctx context.Context, out io.Writer, gh ghCLI, setup *awsSetup, dir, logGroup string) error {
	demo := setup.Demo
	if demo.PR == nil {
		pr, err := openDemoPR(ctx, gh, demo.Repo, setup.Engine)
		if err != nil {
			return fmt.Errorf("open the demo pull request in %s: %w", demo.Repo, err)
		}
		demo.PR = &pr
		if err := writeAWSSetup(dir, *setup); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "\nOpened %s, which adds a note column to orders.", pr.URL)
	}
	_, _ = fmt.Fprintf(out, "\nWaiting for SchemaBot's plan of %s...\n", demo.PR.URL)
	planCtx, cancel := context.WithTimeout(ctx, demoCommentTimeout)
	defer cancel()
	conclusion, err := waitForPlan(planCtx, gh, demo.Repo, demo.PR.Number, demo.AppSlug)
	if err != nil {
		slog.Warn("SchemaBot did not plan the demo pull request in time", "repository", demo.Repo, "pr", demo.PR.Number, "error", err)
		_, _ = fmt.Fprintf(out, "SchemaBot has not planned it yet. Its logs are in %s; the pull request is %s\n", logGroup, demo.PR.URL)
		return nil
	}
	url := demo.PR.URL
	setup.Demo = nil
	if err := writeAWSSetup(dir, *setup); err != nil {
		return err
	}
	switch conclusion {
	case checkConclusionActionRequired:
		_, _ = fmt.Fprintf(out, "SchemaBot planned the change: %s\nComment `schemabot apply -e staging` on the pull request to apply it.\n", url)
	case checkConclusionSuccess:
		_, _ = fmt.Fprintf(out, "SchemaBot found nothing to change: %s\n", url)
	default:
		_, _ = fmt.Fprintf(out, "SchemaBot could not plan the change. Its comment on the pull request says why: %s\n", url)
	}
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

// The conclusions SchemaBot's checks end a plan with: changes to apply,
// nothing to change, or a plan that failed.
const (
	checkConclusionActionRequired = "action_required"
	checkConclusionSuccess        = "success"
)

// waitForPlan waits until every check the App runs on the pull request's head
// commit has completed, and returns the worst conclusion among them: a failed
// plan, then changes to apply, then nothing to change. A comment alone does
// not say the plan succeeded, since SchemaBot also comments when planning
// fails.
func waitForPlan(ctx context.Context, gh ghCLI, fullName string, number int, appSlug string) (string, error) {
	for {
		conclusion, done, err := planConclusion(ctx, gh, fullName, number, appSlug)
		switch {
		case err != nil:
			slog.Debug("could not read the demo pull request's checks; trying again", "repository", fullName, "pr", number, "error", err)
		case done:
			return conclusion, nil
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("no completed plan from %s on %s#%d: %w", appSlug, fullName, number, ctx.Err())
		case <-time.After(5 * time.Second):
		}
	}
}

// planConclusion reads the App's checks on the pull request's head commit.
// done is false until there is at least one and all have completed.
func planConclusion(ctx context.Context, gh ghCLI, fullName string, number int, appSlug string) (conclusion string, done bool, err error) {
	var pr struct {
		Head struct {
			SHA string `json:"sha"`
		} `json:"head"`
	}
	if err := ghJSON(ctx, gh, nil, &pr, "api", fmt.Sprintf("repos/%s/pulls/%d", fullName, number)); err != nil {
		return "", false, fmt.Errorf("read the pull request: %w", err)
	}
	var runs struct {
		CheckRuns []struct {
			Status     string `json:"status"`
			Conclusion string `json:"conclusion"`
			App        struct {
				Slug string `json:"slug"`
			} `json:"app"`
		} `json:"check_runs"`
	}
	if err := ghJSON(ctx, gh, nil, &runs, "api", fmt.Sprintf("repos/%s/commits/%s/check-runs", fullName, pr.Head.SHA)); err != nil {
		return "", false, fmt.Errorf("read the checks on %s: %w", pr.Head.SHA, err)
	}
	rank := map[string]int{checkConclusionSuccess: 0, checkConclusionActionRequired: 1}
	worst, found := checkConclusionSuccess, false
	for _, run := range runs.CheckRuns {
		if run.App.Slug != appSlug {
			continue
		}
		found = true
		if run.Status != "completed" {
			return "", false, nil
		}
		r, known := rank[run.Conclusion]
		if !known {
			// Anything else, such as failure, is a plan that did not succeed.
			return run.Conclusion, true, nil
		}
		if r > rank[worst] {
			worst = run.Conclusion
		}
	}
	return worst, found, nil
}

// githubAPIURL is GitHub's API, through which the App's webhook is set.
var githubAPIURL = github.NewClient(nil).BaseURL

// githubWebURL is GitHub's web origin, where an App's settings page lives.
const githubWebURL = "https://github.com"

// pointGitHubApp makes the setup's App send its webhooks to webhookURL.
func pointGitHubApp(ctx context.Context, out io.Writer, apiURL *url.URL, app *awsdeploy.GitHubApp, webhookURL string) error {
	saved, err := githubmanifest.ReadSaved(filepath.Dir(app.PrivateKeyFile))
	if err != nil {
		return fmt.Errorf("read GitHub App %d, which the setup connected: %w", app.AppID, err)
	}
	changed, err := githubmanifest.PointWebhook(ctx, apiURL, saved, webhookURL)
	if err != nil {
		return err
	}
	if !changed {
		slog.Debug("GitHub App already sends its webhooks to the server", "app", saved.App.Slug, "webhook_url", webhookURL)
		return nil
	}
	_, _ = fmt.Fprintf(out, "\nGitHub App %s now sends its webhooks to %s\n", saved.App.Slug, webhookURL)
	return nil
}

// gitHubAppLabel names the setup's App and its settings page, or says why
// its saved credentials cannot be read.
func gitHubAppLabel(app *awsdeploy.GitHubApp) string {
	dir := filepath.Dir(app.PrivateKeyFile)
	saved, err := githubmanifest.ReadSaved(dir)
	if err != nil {
		slog.Warn("could not read the setup's GitHub App", "app_id", app.AppID, "dir", dir, "error", err)
		return fmt.Sprintf("ID %d, whose credentials in %s cannot be read", app.AppID, dir)
	}
	return fmt.Sprintf("%s (%s)", saved.App.Slug, saved.App.SettingsURL(githubWebURL))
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
