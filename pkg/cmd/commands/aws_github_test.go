package commands

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/block/schemabot/pkg/githubmanifest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
)

// fakeGitHub answers the gh api calls the demo pull request makes, and
// records what was sent.
type fakeGitHub struct {
	calls  []string
	bodies map[string]map[string]any
	// checks are the check runs on the pull request's head commit, as
	// app slug, status and conclusion.
	checks [][3]string
	// rulesets is the test repository's rulesets, as GitHub lists them;
	// rulesetStatus, when set, is the status GitHub answers ruleset calls
	// with instead.
	rulesets      string
	rulesetStatus int
	// branches are the test repository's branches besides main, such as
	// one an earlier demo pull request left.
	branches []string
	// orders is schema/public/orders.sql at main's head; empty means the
	// shop sample's.
	orders string
}

// included answers like gh api --include: a status line, headers, a blank
// line, then the body.
func included(status int, body string) []byte {
	return fmt.Appendf(nil, "HTTP/2.0 %d %s\nContent-Type: application/json\r\n\r\n%s", status, http.StatusText(status), body)
}

func (f *fakeGitHub) gh(_ context.Context, stdin []byte, args ...string) ([]byte, error) {
	call := strings.Join(args, " ")
	f.calls = append(f.calls, call)
	if stdin != nil {
		var body map[string]any
		if err := json.Unmarshal(stdin, &body); err != nil {
			return nil, err
		}
		if f.bodies == nil {
			f.bodies = map[string]map[string]any{}
		}
		f.bodies[call] = body
	}
	if branch, ok := strings.CutPrefix(call, "api --include --silent repos/alex/schemabot-test/git/ref/heads/"); ok {
		if slices.Contains(f.branches, branch) {
			return included(http.StatusOK, `{}`), nil
		}
		return included(http.StatusNotFound, `{"message":"Not Found"}`), fmt.Errorf("gh %s: exit status 1", call)
	}
	if call == "api --include repos/alex/schemabot-test/contents/schema/public/orders.sql?ref=base123" {
		orders := f.orders
		if orders == "" {
			sample, err := awsdeploy.SampleSchema("postgres")
			if err != nil {
				return nil, err
			}
			orders = sample["public/orders.sql"]
		}
		body, err := json.Marshal(map[string]string{"sha": "blob456", "content": base64.StdEncoding.EncodeToString([]byte(orders))})
		if err != nil {
			return nil, err
		}
		return included(http.StatusOK, string(body)), nil
	}
	if strings.HasPrefix(call, "api --include ") {
		if f.rulesetStatus != 0 {
			return included(f.rulesetStatus, `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature."}`), fmt.Errorf("gh %s: exit status 1", call)
		}
		switch call {
		case "api --include --method GET repos/alex/schemabot-test/rulesets":
			rulesets := f.rulesets
			if rulesets == "" {
				rulesets = "[]"
			}
			return included(http.StatusOK, rulesets), nil
		case "api --include --method POST repos/alex/schemabot-test/rulesets --input -":
			return included(http.StatusCreated, `{"id":7}`), nil
		case "api --include --method PUT repos/alex/schemabot-test/rulesets/7 --input -":
			return included(http.StatusOK, `{"id":7}`), nil
		}
	}
	switch call {
	case "api repos/alex/schemabot-test":
		return []byte(`{"default_branch":"main"}`), nil
	case "api repos/alex/schemabot-test/git/ref/heads/main":
		return []byte(`{"object":{"sha":"base123"}}`), nil
	case "api --method POST repos/alex/schemabot-test/git/refs --input -":
		return []byte(`{"ref":"refs/heads/try-schemabot"}`), nil
	case "api --method PUT repos/alex/schemabot-test/contents/schema/public/orders.sql --input -":
		return []byte(`{}`), nil
	case "api --method POST repos/alex/schemabot-test/pulls --input -":
		return []byte(`{"number":1,"html_url":"https://github.com/alex/schemabot-test/pull/1"}`), nil
	case "api repos/alex/schemabot-test/pulls/1":
		return []byte(`{"head":{"sha":"head789"}}`), nil
	case "api repos/alex/schemabot-test/commits/head789/check-runs":
		var runs []map[string]any
		for _, c := range f.checks {
			runs = append(runs, map[string]any{"app": map[string]any{"slug": c[0]}, "status": c[1], "conclusion": c[2]})
		}
		return json.Marshal(map[string]any{"check_runs": runs})
	}
	return nil, fmt.Errorf("unexpected gh call: %s", call)
}

// The demo pull request changes the sample's orders table on a new branch
// and opens a pull request for it, through GitHub's API alone.
func TestOpenDemoPR(t *testing.T) {
	fake := &fakeGitHub{}

	pr, err := openDemoPR(t.Context(), fake.gh, "alex/schemabot-test", "postgres")
	require.NoError(t, err)
	assert.Equal(t, demoPR{Number: 1, URL: "https://github.com/alex/schemabot-test/pull/1"}, pr)

	assert.Equal(t, map[string]any{"ref": "refs/heads/try-schemabot", "sha": "base123"},
		fake.bodies["api --method POST repos/alex/schemabot-test/git/refs --input -"])
	update := fake.bodies["api --method PUT repos/alex/schemabot-test/contents/schema/public/orders.sql --input -"]
	require.NotNil(t, update)
	assert.Equal(t, "blob456", update["sha"])
	assert.Equal(t, "try-schemabot", update["branch"])
	content, err := base64.StdEncoding.DecodeString(update["content"].(string))
	require.NoError(t, err)
	assert.Contains(t, string(content), "note varchar(255)")
	pull := fake.bodies["api --method POST repos/alex/schemabot-test/pulls --input -"]
	assert.Equal(t, "try-schemabot", pull["head"])
	assert.Equal(t, "main", pull["base"])
}

// The wait ends once every check the App runs on the pull request has
// completed, and reports the worst of them. Other apps' checks do not count.
func TestWaitForPlan(t *testing.T) {
	for _, tc := range []struct {
		name   string
		checks [][3]string
		want   string
	}{
		{"changes to apply", [][3]string{{"other-ci", "completed", "failure"}, {"schemabot-alex", "completed", "action_required"}, {"schemabot-alex", "completed", "success"}}, "action_required"},
		{"nothing to change", [][3]string{{"schemabot-alex", "completed", "success"}}, "success"},
		{"a failed plan", [][3]string{{"schemabot-alex", "completed", "action_required"}, {"schemabot-alex", "completed", "failure"}}, "failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeGitHub{checks: tc.checks}
			got, err := waitForPlan(t.Context(), fake.gh, "alex/schemabot-test", 1, "schemabot-alex")
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}

	for name, checks := range map[string][][3]string{
		"no check yet":      {{"other-ci", "completed", "success"}},
		"still in progress": {{"schemabot-alex", "completed", "action_required"}, {"schemabot-alex", "in_progress", ""}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &fakeGitHub{checks: checks}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			_, err := waitForPlan(ctx, fake.gh, "alex/schemabot-test", 1, "schemabot-alex")
			require.ErrorContains(t, err, "no completed plan from schemabot-alex on alex/schemabot-test#1")
		})
	}
}

// The demo change replaces the whole orders file, so a file someone edited
// since create pushed the sample stops the demo before it makes a branch,
// rather than undoing the edits.
func TestOpenDemoPRLeavesAnEditedFileAlone(t *testing.T) {
	fake := &fakeGitHub{orders: "CREATE TABLE orders (id bigint PRIMARY KEY, total numeric);\n"}

	_, err := openDemoPR(t.Context(), fake.gh, "alex/schemabot-test", "postgres")

	require.EqualError(t, err, "schema/public/orders.sql in alex/schemabot-test is no longer the PostgreSQL shop sample's, and the demo change would undo the edits. Run create again and choose a new test repository")
	assert.NotContains(t, fake.calls, "api --method POST repos/alex/schemabot-test/git/refs --input -")
	assert.NotContains(t, fake.calls, "api --method PUT repos/alex/schemabot-test/contents/schema/public/orders.sql --input -")
}

// A test repository an earlier demo pull request used still has its
// branch, so the new pull request goes on the next free name.
func TestOpenDemoPRTakesAFreeBranch(t *testing.T) {
	fake := &fakeGitHub{branches: []string{"try-schemabot"}}

	_, err := openDemoPR(t.Context(), fake.gh, "alex/schemabot-test", "postgres")
	require.NoError(t, err)

	assert.Equal(t, map[string]any{"ref": "refs/heads/try-schemabot-2", "sha": "base123"},
		fake.bodies["api --method POST repos/alex/schemabot-test/git/refs --input -"])
	assert.Equal(t, "try-schemabot-2", fake.bodies["api --method POST repos/alex/schemabot-test/pulls --input -"]["head"])
}

// A demo a create stopped part-way through is kept in the setup's record and
// finished by the next create: a pull request already open is not opened
// again, and the record drops the demo once SchemaBot has planned it.
func TestRunDemoFinishesADemoAnEarlierCreateOpened(t *testing.T) {
	dir := t.TempDir()
	setup := awsSetup{Settings: testDemoSettings(), Demo: &awsDemo{
		Repo: "alex/schemabot-test", AppSlug: "schemabot-alex",
		PR: &demoPR{Number: 1, URL: "https://github.com/alex/schemabot-test/pull/1"},
	}}
	require.NoError(t, writeAWSSetup(dir, setup))
	fake := &fakeGitHub{checks: [][3]string{{"schemabot-alex", "completed", "action_required"}}}
	var out strings.Builder

	require.NoError(t, runDemo(t.Context(), &out, newAWSStyles(&out), plainStepRunner(&out), fake.gh, &setup, dir, "/ecs/schemabot"))

	assert.NotContains(t, fake.calls, "api --method POST repos/alex/schemabot-test/pulls --input -", "the open pull request is reused")
	assert.Contains(t, out.String(), "✓ Open a demo pull request")
	assert.Contains(t, out.String(), "#1, opened before")
	assert.Contains(t, out.String(), "✓ SchemaBot planned your pull request\n    https://github.com/alex/schemabot-test/pull/1\n")
	assert.Contains(t, out.String(), "To apply it, comment on the pull request:\n      schemabot apply -e staging\n")
	assert.NotContains(t, out.String(), "gh repo clone")
	assert.NotContains(t, out.String(), "Merging does not wait", "GitHub enforces the ruleset")
	saved, err := readAWSSetup(dir)
	require.NoError(t, err)
	assert.Nil(t, saved.Demo, "a planned demo leaves the record")
}

// A plan that failed is reported as one, not as a change ready to apply.
func TestRunDemoReportsAFailedPlan(t *testing.T) {
	dir := t.TempDir()
	setup := awsSetup{Settings: testDemoSettings(), Demo: &awsDemo{Repo: "alex/schemabot-test", AppSlug: "schemabot-alex"}}
	fake := &fakeGitHub{checks: [][3]string{{"schemabot-alex", "completed", "failure"}}}
	var out strings.Builder

	require.NoError(t, runDemo(t.Context(), &out, newAWSStyles(&out), plainStepRunner(&out), fake.gh, &setup, dir, "/ecs/schemabot"))

	assert.Contains(t, out.String(), "#1 adds a note column to orders")
	assert.Contains(t, out.String(), "✗ SchemaBot could not plan your pull request\n    https://github.com/alex/schemabot-test/pull/1\n")
	assert.NotContains(t, out.String(), "schemabot apply")
}

// A demo SchemaBot has not planned in time is not an error: create says so,
// points at the logs, and keeps the demo for the next create to finish.
func TestRunDemoKeepsADemoSchemaBotHasNotPlanned(t *testing.T) {
	dir := t.TempDir()
	setup := awsSetup{Settings: testDemoSettings(), Demo: &awsDemo{
		Repo: "alex/schemabot-test", AppSlug: "schemabot-alex",
		PR: &demoPR{Number: 1, URL: "https://github.com/alex/schemabot-test/pull/1"},
	}}
	fake := &fakeGitHub{checks: [][3]string{{"other-ci", "completed", "success"}}}
	var out strings.Builder
	timeout := demoCommentTimeout
	demoCommentTimeout = 100 * time.Millisecond
	t.Cleanup(func() { demoCommentTimeout = timeout })

	require.NoError(t, runDemo(t.Context(), &out, newAWSStyles(&out), plainStepRunner(&out), fake.gh, &setup, dir, "/ecs/schemabot"))

	assert.Contains(t, out.String(), "! SchemaBot has not planned your pull request yet\n    https://github.com/alex/schemabot-test/pull/1\n")
	assert.Contains(t, out.String(), "Its logs are in /ecs/schemabot.")
	assert.NotNil(t, setup.Demo, "the demo stays for the next create")
}

// plainStepRunner runs steps as the plain lines a create prints outside a
// terminal.
func plainStepRunner(out io.Writer) awsStepRunner {
	return func(ctx context.Context, steps []awsStep) error { return runAWSStepsPlain(ctx, out, steps) }
}

// testAWSSettings are the settings of a PostgreSQL setup named schemabot.
func testAWSSettings() awsdeploy.Settings {
	return awsdeploy.Settings{
		Name: "schemabot", Region: "us-west-2", Engine: "postgres", Bucket: "schemabot-tfstate-123456789012-us-west-2",
		ModuleSource: "github.com/block/schemabot//terraform/aws?ref=v1.2.3", Image: "ghcr.io/block/schemabot:v1.2.3",
		DeletionProtection: true,
	}
}

// The command create suggests running again picks up the same setup: it
// carries the setup's name and region when they are not the defaults, and
// the module and image it was given, so it finishes from the same sources.
func TestAWSCreateRerunCommandNamesTheSetup(t *testing.T) {
	cmd := &AWSCreateCmd{}
	cmd.Name = defaultAWSSetupName
	assert.Equal(t, "schemabot aws create", cmd.rerunCommand())

	cmd.Name, cmd.Region = "trial", "eu-west-1"
	assert.Equal(t, "schemabot aws create --name trial --region eu-west-1", cmd.rerunCommand())

	cmd.ModuleSource, cmd.Image = "../schemabot/terraform/aws", "ghcr.io/acme/schemabot:test"
	assert.Equal(t, "schemabot aws create --name trial --region eu-west-1 --module-source ../schemabot/terraform/aws --image ghcr.io/acme/schemabot:test", cmd.rerunCommand())
}

// Status and destroy name the connected App and its settings page.
func TestGitHubAppLabel(t *testing.T) {
	saved := saveApp(t, filepath.Join(t.TempDir(), "credentials"), 123, "schemabot-alex")
	app := &awsdeploy.GitHubApp{AppID: 123, PrivateKeyFile: saved.PrivateKey, WebhookSecretFile: saved.WebhookSecret}
	assert.Equal(t, "schemabot-alex (https://github.com/organizations/acme-corp/settings/apps/schemabot-alex)", gitHubAppLabel(app))
}

// An App whose saved credentials are gone is still named, by its ID.
func TestGitHubAppLabelWithoutCredentials(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "github-app-schemabot-alex")
	app := &awsdeploy.GitHubApp{AppID: 123, PrivateKeyFile: filepath.Join(dir, "private-key.pem")}
	assert.Equal(t, "ID 123, whose credentials in "+dir+" cannot be read", gitHubAppLabel(app))
}

// create stops when it cannot read the App it has to point at the server,
// rather than leave the App sending webhooks to an old address.
func TestPointGitHubAppNeedsTheSavedApp(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "github-app-schemabot-alex")
	app := &awsdeploy.GitHubApp{AppID: 123, PrivateKeyFile: filepath.Join(dir, "private-key.pem")}
	changed, err := pointGitHubApp(t.Context(), githubAPIURL, app, "https://sc-0a1b2c3d.ecs.us-west-2.on.aws/webhook")
	require.ErrorContains(t, err, "read GitHub App 123, which the setup connected")
	assert.False(t, changed)
}

// awsStepRunner runs a list of steps, as plainStepRunner does.
type awsStepRunner func(ctx context.Context, steps []awsStep) error

// runDemo runs the demo steps and says how they went, as create does after
// SchemaBot answers.
func runDemo(ctx context.Context, out io.Writer, style awsStyles, run awsStepRunner, gh ghCLI, setup *awsSetup, dir, logGroup string) error {
	var result demoResult
	if err := run(ctx, demoSteps(gh, setup, dir, &result)); err != nil {
		return err
	}
	printDemoResult(out, style, result, logGroup)
	return nil
}

// writeSavedTestApp saves an App the way create-app does, under root.
func writeSavedTestApp(t *testing.T, root, slug string, id int64) string {
	t.Helper()
	dir := filepath.Join(root, "github-app-"+slug)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	data, err := json.Marshal(githubmanifest.App{ID: id, Slug: slug, Name: slug, Owner: "alex"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, githubmanifest.AppFile), data, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, githubmanifest.PrivateKeyFile), []byte("key"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, githubmanifest.WebhookSecretFile), []byte("secret"), 0o600))
	return dir
}

// --github-app finds a saved App by its slug or by its folder, and names
// the saved Apps when it finds none by that name.
func TestFindGitHubApp(t *testing.T) {
	root := t.TempDir()
	dir := writeSavedTestApp(t, root, "schemabot-alex", 123)
	writeSavedTestApp(t, root, "schemabot-old", 45)

	bySlug, err := findGitHubApp("schemabot-alex", root)
	require.NoError(t, err)
	assert.Equal(t, int64(123), bySlug.App.ID)
	assert.Equal(t, dir, bySlug.Dir)

	byDir, err := findGitHubApp(dir, root)
	require.NoError(t, err)
	assert.Equal(t, "schemabot-alex", byDir.App.Slug)

	app := savedGitHubApp(byDir)
	assert.Equal(t, &awsdeploy.GitHubApp{AppID: 123, PrivateKeyFile: filepath.Join(dir, "private-key.pem"), WebhookSecretFile: filepath.Join(dir, "webhook-secret")}, app)

	_, err = findGitHubApp("schemabot-bob", root)
	require.EqualError(t, err, "no GitHub App named schemabot-bob in "+root+"; the saved Apps are schemabot-alex, schemabot-old")

	_, err = findGitHubApp("schemabot-bob", filepath.Join(root, "none"))
	require.ErrorContains(t, err, "holds no saved Apps; pass the folder that holds its app.json and private-key.pem")
}

// The test repository's default branch takes changes only through a pull
// request whose SchemaBot check passed, pinned to the setup's App. A second
// create updates the ruleset it added rather than adding another.
func TestRequireSchemaBotCheck(t *testing.T) {
	fake := &fakeGitHub{}
	require.NoError(t, requireSchemaBotCheck(t.Context(), fake.gh, "alex/schemabot-test", 123))
	body := fake.bodies["api --include --method POST repos/alex/schemabot-test/rulesets --input -"]
	require.NotNil(t, body)
	assert.Equal(t, "SchemaBot", body["name"])
	assert.Equal(t, "active", body["enforcement"])
	assert.Equal(t, []any{"~DEFAULT_BRANCH"}, body["conditions"].(map[string]any)["ref_name"].(map[string]any)["include"])
	rules := body["rules"].([]any)
	require.Len(t, rules, 2)
	assert.Equal(t, "pull_request", rules[0].(map[string]any)["type"])
	assert.InDelta(t, 0, rules[0].(map[string]any)["parameters"].(map[string]any)["required_approving_review_count"], 0)
	checks := rules[1].(map[string]any)["parameters"].(map[string]any)["required_status_checks"].([]any)
	assert.Equal(t, []any{map[string]any{"context": "SchemaBot (staging)", "integration_id": float64(123)}}, checks)

	again := &fakeGitHub{rulesets: `[{"id":3,"name":"Other"},{"id":7,"name":"SchemaBot"}]`}
	require.NoError(t, requireSchemaBotCheck(t.Context(), again.gh, "alex/schemabot-test", 456))
	assert.NotContains(t, again.calls, "api --include --method POST repos/alex/schemabot-test/rulesets --input -")
	assert.Contains(t, again.calls, "api --include --method PUT repos/alex/schemabot-test/rulesets/7 --input -")
}

// GitHub offers no rulesets on a private repository on a free plan. The demo
// goes on without the rule and says why it is missing.
func TestRunDemoWithoutRulesets(t *testing.T) {
	dir := t.TempDir()
	setup := awsSetup{Settings: testDemoSettings(), Demo: &awsDemo{Repo: "alex/schemabot-test", AppSlug: "schemabot-alex"}}
	fake := &fakeGitHub{rulesetStatus: http.StatusForbidden, checks: [][3]string{{"schemabot-alex", "completed", "action_required"}}}
	var out strings.Builder

	require.NoError(t, runDemo(t.Context(), &out, newAWSStyles(&out), plainStepRunner(&out), fake.gh, &setup, dir, "/ecs/schemabot"))

	assert.Contains(t, out.String(), "Require SchemaBot's check to merge")
	assert.Contains(t, out.String(), "not enforced on a free private repository")
	assert.Contains(t, out.String(), "✓ SchemaBot planned your pull request")
	assert.Contains(t, out.String(), "! Merging does not wait for SchemaBot's check")
	assert.Contains(t, out.String(), "GitHub Pro or Team, from $4 a month")
	assert.Contains(t, out.String(), "gh repo edit alex/schemabot-test --visibility public --accept-visibility-change-consequences")
	assert.Contains(t, out.String(), "Then require SchemaBot (staging) at https://github.com/alex/schemabot-test/settings/rules")
}

// gh api --include output splits into the status and the body after the
// headers, whatever line endings the headers use.
func TestSplitGHResponse(t *testing.T) {
	status, body, err := splitGHResponse(included(http.StatusForbidden, `{"message":"no"}`))
	require.NoError(t, err)
	assert.Equal(t, http.StatusForbidden, status)
	assert.JSONEq(t, `{"message":"no"}`, string(body))

	_, _, err = splitGHResponse([]byte("gh: not signed in"))
	require.ErrorContains(t, err, "gh printed no HTTP status line")
}

// testDemoSettings are testAWSSettings with the GitHub App the demo runs as.
func testDemoSettings() awsdeploy.Settings {
	settings := testAWSSettings()
	settings.GitHub = &awsdeploy.GitHubApp{AppID: 123}
	return settings
}

// Create says where it saved SchemaBot's logo and which settings page takes
// it, since GitHub sets an App's logo only there.
func TestPrintCreatedGitHubAppPointsToTheLogo(t *testing.T) {
	var out bytes.Buffer
	printCreatedGitHubApp(&out, newAWSStyles(&out), githubmanifest.Saved{
		App:  githubmanifest.App{Slug: "schemabot-alex", Owner: "alex"},
		Logo: "/home/alex/.schemabot/credentials/github-app-schemabot-alex/logo.png",
	})
	assert.Contains(t, out.String(), "✓ Created GitHub App schemabot-alex")
	assert.Contains(t, out.String(), "Give it SchemaBot's logo: upload this file under Display information in its settings.\n"+
		"      /home/alex/.schemabot/credentials/github-app-schemabot-alex/logo.png\n"+
		"      https://github.com/settings/apps/schemabot-alex\n")

	out.Reset()
	printCreatedGitHubApp(&out, newAWSStyles(&out), githubmanifest.Saved{App: githubmanifest.App{Slug: "schemabot-alex", Owner: "alex"}})
	assert.NotContains(t, out.String(), "logo")
}
