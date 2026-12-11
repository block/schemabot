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

	"github.com/google/go-github/v86/github"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/githubmanifest"
)

// demoBranch is the branch the demo pull request changes the schema on.
const demoBranch = "try-schemabot"

// demoCommentTimeout bounds the wait for SchemaBot's first comment on the
// demo pull request. A plan of the sample takes seconds once the webhook
// arrives; the rest is GitHub delivering it. Tests shorten it.
var demoCommentTimeout = 5 * time.Minute

// createGitHubApp creates the GitHub App SchemaBot runs as, with a test
// repository holding the shop sample, before create builds anything in AWS.
// The server has no address yet, so the App starts with a placeholder
// webhook URL that a later step points at the server. Making the App first
// lets the one Terraform apply start SchemaBot with it, instead of deploying
// the server a second time to hand it the App. The App, and the demo pull
// request when the test repository is ready for one, go on the setup.
func createGitHubApp(ctx context.Context, out io.Writer, style awsStyles, setup *awsSetup) (githubmanifest.Saved, error) {
	files, err := awsdeploy.SampleSchema(setup.Engine)
	if err != nil {
		return githubmanifest.Saved{}, err
	}
	app := &GitHubCreateAppCmd{schemaFiles: files, out: out}
	saved, err := app.create(ctx)
	if err != nil {
		return githubmanifest.Saved{}, err
	}
	printCreatedGitHubApp(out, style, saved)
	setup.GitHub = savedGitHubApp(saved)
	if saved.Installation != nil && saved.TestRepoErr == nil && saved.TestRepo != nil {
		setup.Demo = &awsDemo{Repo: saved.TestRepo.FullName, AppSlug: saved.App.Slug}
	}
	return saved, nil
}

// savedGitHubApp is the setup's record of an App create-app saved.
func savedGitHubApp(saved githubmanifest.Saved) *awsdeploy.GitHubApp {
	return &awsdeploy.GitHubApp{
		AppID:             saved.App.ID,
		PrivateKeyFile:    filepath.Join(saved.Dir, githubmanifest.PrivateKeyFile),
		WebhookSecretFile: filepath.Join(saved.Dir, githubmanifest.WebhookSecretFile),
	}
}

// findGitHubApp finds the saved App --github-app names: the folder holding
// its credentials, or the slug of an App saved in ~/.schemabot/credentials.
func findGitHubApp(name, credentialsDir string) (githubmanifest.Saved, error) {
	if info, err := os.Stat(name); err == nil && info.IsDir() {
		return githubmanifest.ReadSaved(name)
	}
	saved, err := githubmanifest.FindSaved(credentialsDir)
	if err != nil {
		return githubmanifest.Saved{}, err
	}
	slugs := make([]string, 0, len(saved))
	for _, app := range saved {
		if app.App.Slug == name {
			return app, nil
		}
		slugs = append(slugs, app.App.Slug)
	}
	if len(slugs) == 0 {
		return githubmanifest.Saved{}, fmt.Errorf("no GitHub App named %s: %s holds no saved Apps; pass the folder that holds its app.json and private-key.pem", name, credentialsDir)
	}
	return githubmanifest.Saved{}, fmt.Errorf("no GitHub App named %s in %s; the saved Apps are %s", name, credentialsDir, strings.Join(slugs, ", "))
}

// pointGitHubAppStep sends the setup's App's webhooks to the server once it
// answers. An App create made this run starts with a placeholder URL, and a
// server create rebuilt, such as after a destroy, has a new address.
func pointGitHubAppStep(setup *awsSetup, outputs *awsdeploy.Outputs) awsStep {
	return awsStep{
		Title: "Point the GitHub App at SchemaBot",
		Run: func(ctx context.Context, r awsStepReport) error {
			changed, err := pointGitHubApp(ctx, githubAPIURL, setup.GitHub, outputs.WebhookURL)
			if err != nil {
				return err
			}
			if !changed {
				r.Note("already there")
			}
			return nil
		},
	}
}

// printNewGitHubApp says what is left on GitHub after create made an App:
// installing it, a test repository that could not be made, or how SchemaBot
// answered the demo pull request.
func printNewGitHubApp(out io.Writer, style awsStyles, saved githubmanifest.Saved, result demoResult, logGroup string) {
	switch {
	case saved.Installation == nil:
		_, _ = fmt.Fprintf(out, "\n  %s %s\n    %s\n", style.amber.Render("!"), style.bold.Render("The App is not installed yet"), style.faint.Render("Install it on the repositories SchemaBot should watch: ")+style.blue.Render(saved.App.InstallURL()))
	case saved.TestRepoErr != nil:
		_, _ = fmt.Fprint(out, "\n"+testRepoFailure(saved.TestRepoErr))
	case saved.TestRepo == nil:
		printGitHubConnected(out, style, saved.App.Slug)
	default:
		printDemoResult(out, style, result, logGroup)
	}
}

// printGitHubConnected says SchemaBot answers pull requests as the App.
func printGitHubConnected(out io.Writer, style awsStyles, slug string) {
	_, _ = fmt.Fprintf(out, "\n  %s %s %s\n    %s\n", style.green.Render("✓"), style.bold.Render("SchemaBot is connected to GitHub as"), style.blue.Render(slug), style.faint.Render("It answers pull requests on the repositories the App is installed on. Add a schemabot.yaml there to try a change."))
}

// printCreatedGitHubApp says the browser part is over.
func printCreatedGitHubApp(out io.Writer, style awsStyles, saved githubmanifest.Saved) {
	_, _ = fmt.Fprintf(out, "  %s %s %s\n", style.green.Render("✓"), style.bold.Render("Created GitHub App"), style.blue.Render(saved.App.Slug))
	if saved.Logo == "" {
		return
	}
	// GitHub takes an App's logo only in its settings page, so the App
	// comments with its owner's avatar until someone uploads one.
	_, _ = fmt.Fprintf(out, "    %s\n      %s\n      %s\n", style.faint.Render("Give it SchemaBot's logo: upload this file under Display information in its settings."), saved.Logo, style.blue.Render(saved.App.SettingsURL(githubmanifest.DefaultGitHubURL)))
}

// awsDemo is a demo pull request create has yet to finish: the test
// repository it goes in, the App that plans it, and the pull request once it
// is open.
type awsDemo struct {
	Repo    string  `json:"repo"`
	AppSlug string  `json:"app_slug"`
	PR      *demoPR `json:"pr,omitempty"`
}

// demoResult is how the demo steps ended: the pull request, and SchemaBot's
// conclusion on it, which is empty when SchemaBot had not planned it in
// time.
type demoResult struct {
	URL        string
	Conclusion string
	// Repo is the test repository.
	Repo string
	// Unenforced is true when GitHub keeps rulesets off the test
	// repository, so merging does not wait for SchemaBot's check.
	Unenforced bool
}

// demoSteps make SchemaBot's check required to merge in the test
// repository, open the demo pull request, and wait for SchemaBot's plan of
// it.
// The setup's record keeps the demo until SchemaBot has planned it, so a
// create that stops part-way picks it up again.
func demoSteps(gh ghCLI, setup *awsSetup, dir string, result *demoResult) []awsStep {
	return []awsStep{
		{
			Title: "Require SchemaBot's check to merge",
			Run: func(ctx context.Context, r awsStepReport) error {
				err := requireSchemaBotCheck(ctx, gh, setup.Demo.Repo, setup.GitHub.AppID)
				if errors.Is(err, errRulesetsUnavailable) {
					// The demo works without the rule; only merging is not
					// held back.
					r.Note("not enforced on a free private repository")
					result.Unenforced = true
					return nil
				}
				return err
			},
		},
		{
			Title: "Open a demo pull request",
			Run: func(ctx context.Context, r awsStepReport) error {
				demo := setup.Demo
				if demo.PR != nil {
					r.Note(fmt.Sprintf("#%d, opened before", demo.PR.Number))
					return nil
				}
				pr, err := openDemoPR(ctx, gh, demo.Repo, setup.Engine)
				if err != nil {
					return fmt.Errorf("open the demo pull request in %s: %w", demo.Repo, err)
				}
				demo.PR = &pr
				r.Note(fmt.Sprintf("#%d adds a note column to orders", pr.Number))
				return writeAWSSetup(dir, *setup)
			},
		},
		{
			Title: "Wait for SchemaBot's plan",
			Hint:  "SchemaBot comments on the pull request with its plan",
			Run: func(ctx context.Context, r awsStepReport) error {
				demo := setup.Demo
				result.URL, result.Repo = demo.PR.URL, demo.Repo
				planCtx, cancel := context.WithTimeout(ctx, demoCommentTimeout)
				defer cancel()
				conclusion, err := waitForPlan(planCtx, gh, demo.Repo, demo.PR.Number, demo.AppSlug)
				if err != nil {
					if ctx.Err() != nil {
						return err
					}
					slog.Warn("SchemaBot did not plan the demo pull request in time", "repository", demo.Repo, "pr", demo.PR.Number, "error", err)
					r.Note("not yet")
					return nil
				}
				result.Conclusion = conclusion
				setup.Demo = nil
				return writeAWSSetup(dir, *setup)
			},
		},
	}
}

// printDemoResult ends create with the demo pull request: how SchemaBot
// answered it, and the comment that applies it.
func printDemoResult(out io.Writer, style awsStyles, result demoResult, logGroup string) {
	var mark, headline, next string
	applies := false
	switch result.Conclusion {
	case checkConclusionActionRequired:
		mark, headline, applies = style.green.Render("✓"), "SchemaBot planned your pull request", true
	case checkConclusionSuccess:
		mark, headline = style.green.Render("✓"), "SchemaBot found nothing to change in your pull request"
	case "":
		mark, headline = style.amber.Render("!"), "SchemaBot has not planned your pull request yet"
		next = "Its logs are in " + logGroup + "."
	default:
		mark, headline = style.red.Render("✗"), "SchemaBot could not plan your pull request"
		next = "Its comment on the pull request says why."
	}
	_, _ = fmt.Fprintf(out, "\n  %s %s\n    %s\n", mark, style.bold.Render(headline), style.blue.Render(result.URL))
	if next != "" {
		_, _ = fmt.Fprintf(out, "    %s\n", style.faint.Render(next))
	}
	if applies {
		// The command is a pull request comment, so it is always
		// "schemabot", whatever this CLI is called.
		_, _ = fmt.Fprintf(out, "\n    %s\n      %s\n", style.faint.Render("To apply it, comment on the pull request:"), style.pink.Render("schemabot apply -e staging"))
	}
	if result.Unenforced && result.Repo != "" {
		printUnenforcedCheck(out, style, result.Repo)
	}
}

// printUnenforcedCheck says that merging in the test repository does not
// wait for SchemaBot's check, and how to change that: GitHub enforces
// required checks on a private repository only on a paid plan, and the test
// repository holds nothing but sample files, so it can be public instead.
func printUnenforcedCheck(out io.Writer, style awsStyles, repo string) {
	_, _ = fmt.Fprintf(out, "\n  %s %s\n", style.amber.Render("!"), style.bold.Render("Merging does not wait for SchemaBot's check"))
	for _, line := range []string{
		"GitHub requires checks on a private repository only with GitHub Pro or Team, from $4 a month.",
		"The test repository holds only sample files, so making it public is free:",
	} {
		_, _ = fmt.Fprintf(out, "    %s\n", style.faint.Render(line))
	}
	_, _ = fmt.Fprintf(out, "    %s\n", style.pink.Render("gh repo edit "+repo+" --visibility public --accept-visibility-change-consequences"))
	_, _ = fmt.Fprintf(out, "    %s %s\n", style.faint.Render("Then require "+demoCheckName+" at"), style.blue.Render("https://github.com/"+repo+"/settings/rules"))
}

// demoPR is the pull request openDemoPR opened.
type demoPR struct {
	Number int    `json:"number"`
	URL    string `json:"html_url"`
}

// openDemoPR commits the sample's first change on a new branch and opens a
// pull request for it, all through GitHub's API, so it needs no checkout.
// The change replaces the whole file, so it goes in only while the file is
// still the shop sample's: anything else someone committed to it would be
// undone by the demo.
func openDemoPR(ctx context.Context, gh ghCLI, fullName, engine string) (demoPR, error) {
	file, content, err := awsdeploy.SampleChange(engine)
	if err != nil {
		return demoPR{}, err
	}
	sample, err := awsdeploy.SampleSchema(engine)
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
	filePath := path.Join(sampleSchemaDir, file)
	current, found, err := repoFile(ctx, gh, fullName, filePath, base.Object.SHA)
	switch {
	case err != nil:
		return demoPR{}, err
	case !found:
		return demoPR{}, fmt.Errorf("%s has no %s, so the demo change has nothing to change. Run create again and choose a new test repository", fullName, filePath)
	case strings.TrimSpace(current.Text) != strings.TrimSpace(sample[file]):
		return demoPR{}, fmt.Errorf("%s in %s is no longer the %s shop sample's, and the demo change would undo the edits. Run create again and choose a new test repository", filePath, fullName, engineTitle(engine))
	}
	branch, err := freeDemoBranch(ctx, gh, fullName)
	if err != nil {
		return demoPR{}, err
	}
	var created struct {
		Ref string `json:"ref"`
	}
	if err := ghJSONInput(ctx, gh, &created, "repos/"+fullName+"/git/refs", map[string]any{
		"ref": "refs/heads/" + branch, "sha": base.Object.SHA,
	}); err != nil {
		return demoPR{}, fmt.Errorf("create branch %s: %w", branch, err)
	}
	// The branch starts at the commit just read, so the file on it is the
	// same blob.
	update, err := json.Marshal(map[string]any{
		"message": "Add a note column to orders",
		"content": base64.StdEncoding.EncodeToString([]byte(content)),
		"sha":     current.SHA,
		"branch":  branch,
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
		"head":  branch,
		"base":  repo.DefaultBranch,
		"body":  "Adds a nullable `note` column to `orders`. SchemaBot comments with its plan for the change.",
	}); err != nil {
		return demoPR{}, fmt.Errorf("open the pull request: %w", err)
	}
	return pr, nil
}

// freeDemoBranch is the branch the demo pull request goes on: try-schemabot,
// or the first free try-schemabot-N in a test repository an earlier demo
// pull request already used.
func freeDemoBranch(ctx context.Context, gh ghCLI, fullName string) (string, error) {
	for n := 1; n <= maxTestRepoSuffix; n++ {
		branch := demoBranch
		if n > 1 {
			branch = fmt.Sprintf("%s-%d", demoBranch, n)
		}
		stdout, ghErr := gh(ctx, nil, "api", "--include", "--silent", "repos/"+fullName+"/git/ref/heads/"+branch)
		status, err := httpStatus(stdout)
		switch {
		case err != nil && ghErr != nil:
			return "", fmt.Errorf("check whether branch %s exists in %s: %w", branch, fullName, ghErr)
		case err != nil:
			return "", fmt.Errorf("check whether branch %s exists in %s: %w", branch, fullName, err)
		case status == http.StatusNotFound:
			return branch, nil
		case status != http.StatusOK:
			return "", fmt.Errorf("check whether branch %s exists in %s: GitHub answered HTTP %d", branch, fullName, status)
		}
		slog.Debug("the demo branch is taken; trying the next name", "repository", fullName, "branch", branch)
	}
	return "", fmt.Errorf("%s already has branches %s through %s-%d", fullName, demoBranch, demoBranch, maxTestRepoSuffix)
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

// pointGitHubApp makes the setup's App send its webhooks to webhookURL,
// and reports whether they went somewhere else before.
func pointGitHubApp(ctx context.Context, apiURL *url.URL, app *awsdeploy.GitHubApp, webhookURL string) (bool, error) {
	saved, err := githubmanifest.ReadSaved(filepath.Dir(app.PrivateKeyFile))
	if err != nil {
		return false, fmt.Errorf("read GitHub App %d, which the setup connected: %w", app.AppID, err)
	}
	changed, err := githubmanifest.PointWebhook(ctx, apiURL, saved, webhookURL)
	if err != nil {
		return false, err
	}
	if changed {
		slog.Info("GitHub App now sends its webhooks to the server", "app", saved.App.Slug, "webhook_url", webhookURL)
	} else {
		slog.Debug("GitHub App already sends its webhooks to the server", "app", saved.App.Slug, "webhook_url", webhookURL)
	}
	return changed, nil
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
