package commands

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	switch call {
	case "api repos/alex/schemabot-test":
		return []byte(`{"default_branch":"main"}`), nil
	case "api repos/alex/schemabot-test/git/ref/heads/main":
		return []byte(`{"object":{"sha":"base123"}}`), nil
	case "api --method POST repos/alex/schemabot-test/git/refs --input -":
		return []byte(`{"ref":"refs/heads/try-schemabot"}`), nil
	case "api repos/alex/schemabot-test/contents/schema/public/orders.sql?ref=try-schemabot":
		return []byte(`{"sha":"blob456"}`), nil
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

// A demo a create stopped part-way through is kept in the setup's record and
// finished by the next create: a pull request already open is not opened
// again, and the record drops the demo once SchemaBot has planned it.
func TestRunDemoFinishesADemoAnEarlierCreateOpened(t *testing.T) {
	dir := t.TempDir()
	setup := awsSetup{Settings: testAWSSettings(), Demo: &awsDemo{
		Repo: "alex/schemabot-test", AppSlug: "schemabot-alex",
		PR: &demoPR{Number: 1, URL: "https://github.com/alex/schemabot-test/pull/1"},
	}}
	require.NoError(t, writeAWSSetup(dir, setup))
	fake := &fakeGitHub{checks: [][3]string{{"schemabot-alex", "completed", "action_required"}}}
	var out strings.Builder

	require.NoError(t, runDemo(t.Context(), &out, fake.gh, &setup, dir, "/ecs/schemabot"))

	assert.NotContains(t, fake.calls, "api --method POST repos/alex/schemabot-test/pulls --input -", "the open pull request is reused")
	assert.Contains(t, out.String(), "SchemaBot planned the change: https://github.com/alex/schemabot-test/pull/1")
	assert.Contains(t, out.String(), "Comment `schemabot apply -e staging`")
	saved, err := readAWSSetup(dir)
	require.NoError(t, err)
	assert.Nil(t, saved.Demo, "a planned demo leaves the record")
}

// A plan that failed is reported as one, not as a change ready to apply.
func TestRunDemoReportsAFailedPlan(t *testing.T) {
	dir := t.TempDir()
	setup := awsSetup{Settings: testAWSSettings(), Demo: &awsDemo{Repo: "alex/schemabot-test", AppSlug: "schemabot-alex"}}
	fake := &fakeGitHub{checks: [][3]string{{"schemabot-alex", "completed", "failure"}}}
	var out strings.Builder

	require.NoError(t, runDemo(t.Context(), &out, fake.gh, &setup, dir, "/ecs/schemabot"))

	assert.Contains(t, out.String(), "Opened https://github.com/alex/schemabot-test/pull/1")
	assert.Contains(t, out.String(), "SchemaBot could not plan the change")
	assert.NotContains(t, out.String(), "schemabot apply")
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
	var out strings.Builder
	err := pointGitHubApp(t.Context(), &out, githubAPIURL, app, "https://sc-0a1b2c3d.ecs.us-west-2.on.aws/webhook")
	require.ErrorContains(t, err, "read GitHub App 123, which the setup connected")
	assert.Empty(t, out.String())
}
