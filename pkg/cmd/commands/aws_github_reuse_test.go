package commands

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/githubmanifest"
)

// fakeTestRepos answers gh the way GitHub does for alex's test
// repositories: each one in repos exists, with the files files holds on
// main, and any other repository is not found.
type fakeTestRepos struct {
	repos map[string]map[string]any
	files map[string]map[string]string
}

func (f fakeTestRepos) gh(_ context.Context, _ []byte, args ...string) ([]byte, error) {
	call := strings.Join(args, " ")
	if name, ok := strings.CutPrefix(call, "api --include --silent repos/"); ok {
		if _, found := f.repos[name]; found {
			return included(http.StatusOK, `{}`), nil
		}
		return included(http.StatusNotFound, `{"message":"Not Found"}`), fmt.Errorf("gh %s: exit status 1", call)
	}
	if name, ok := strings.CutPrefix(call, "api repos/"); ok {
		repo, found := f.repos[name]
		if !found {
			return nil, fmt.Errorf("gh %s: exit status 1", call)
		}
		return json.Marshal(repo)
	}
	if rest, ok := strings.CutPrefix(call, "api --include repos/"); ok {
		name, filePath, _ := strings.Cut(strings.TrimSuffix(rest, "?ref=main"), "/contents/")
		content, found := f.files[name][filePath]
		if !found {
			return included(http.StatusNotFound, `{"message":"Not Found"}`), fmt.Errorf("gh %s: exit status 1", call)
		}
		body, err := json.Marshal(map[string]string{"content": base64.StdEncoding.EncodeToString([]byte(content))})
		if err != nil {
			return nil, err
		}
		return included(http.StatusOK, string(body)), nil
	}
	return nil, fmt.Errorf("unexpected gh %s", call)
}

// sampleRepoFiles are the schema files create pushes to a new test
// repository for engine.
func sampleRepoFiles(t *testing.T, engine string) map[string]string {
	t.Helper()
	sample, err := awsdeploy.SampleSchema(engine)
	require.NoError(t, err)
	files := map[string]string{}
	for name, content := range sample {
		files["schema/"+name] = content
	}
	return files
}

func pushable() map[string]any {
	return map[string]any{"default_branch": "main", "permissions": map[string]any{"push": true}}
}

// The demo pull request goes in the newest test repository that still holds
// the shop sample. One whose orders table someone changed is passed over,
// since the demo's change would no longer apply to it as shown.
func TestFindTestRepoTakesTheNewestThatStillHoldsTheSample(t *testing.T) {
	changed := sampleRepoFiles(t, "mysql")
	changed["schema/orders.sql"] += "-- edited\nCREATE TABLE notes (id bigint PRIMARY KEY);\n"
	gh := fakeTestRepos{
		repos: map[string]map[string]any{"alex/schemabot-test": pushable(), "alex/schemabot-test-2": pushable()},
		files: map[string]map[string]string{"alex/schemabot-test": sampleRepoFiles(t, "mysql"), "alex/schemabot-test-2": changed},
	}

	repo, err := findTestRepo(t.Context(), gh.gh, "alex", "mysql")

	require.NoError(t, err)
	assert.Equal(t, "alex/schemabot-test", repo)
}

// A test repository that is archived, that you cannot push to, or that
// holds another database's sample is never offered.
func TestFindTestRepoSkipsRepositoriesTheDemoCannotUse(t *testing.T) {
	archived := pushable()
	archived["archived"] = true
	gh := fakeTestRepos{
		repos: map[string]map[string]any{
			"alex/schemabot-test":   archived,
			"alex/schemabot-test-2": {"default_branch": "main", "permissions": map[string]any{"push": false}},
			"alex/schemabot-test-3": pushable(),
		},
		files: map[string]map[string]string{
			"alex/schemabot-test":   sampleRepoFiles(t, "mysql"),
			"alex/schemabot-test-2": sampleRepoFiles(t, "mysql"),
			"alex/schemabot-test-3": sampleRepoFiles(t, "postgres"),
		},
	}

	repo, err := findTestRepo(t.Context(), gh.gh, "alex", "mysql")

	require.NoError(t, err)
	assert.Empty(t, repo)
	for name, want := range map[string]string{
		"alex/schemabot-test":   "it is archived",
		"alex/schemabot-test-2": "you cannot push to it",
		"alex/schemabot-test-3": "schema/schemabot.yaml is no longer the MySQL shop sample's",
	} {
		got, err := testRepoUnusable(t.Context(), gh.gh, name, "mysql")
		require.NoError(t, err)
		assert.Equal(t, want, got, name)
	}
}

// testSavedApp is a saved App for wizard tests; nothing reads its key.
func testSavedApp() *githubmanifest.Saved {
	return &githubmanifest.Saved{App: githubmanifest.App{ID: 123456, Slug: "schemabot-alex", Owner: "alex"}}
}

// With a GitHub App saved on this computer, the wizard asks whether to run
// SchemaBot as it, checks it on GitHub, and offers the test repository
// that still holds the shop sample. Saying yes to both puts the App and the
// repository in the plan.
func TestAWSWizardReusesTheSavedAppAndTestRepository(t *testing.T) {
	var prepared string
	var chosen awsGitHubChoice
	m := newTestAWSWizard(false, &prepared)
	prepare := m.prepare
	m.prepare = func(identity awsIdentity, engine string, github awsGitHubChoice) (awsCreatePlan, error) {
		chosen = github
		return prepare(identity, engine, github)
	}
	m.savedApp = testSavedApp()
	m.checkApp = func(saved githubmanifest.Saved, engine string) (awsAppCheck, error) {
		assert.Equal(t, "schemabot-alex", saved.App.Slug)
		assert.Equal(t, "postgres", engine)
		return awsAppCheck{Repo: "alex/schemabot-test"}, nil
	}

	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	m.run(awsKey("enter"))
	view := trimLineEnds(stripANSI(m.render()))
	assert.Contains(t, view, "Use your GitHub App schemabot-alex?\n")
	assert.Contains(t, view, "SchemaBot comments as it, and its webhooks move to this SchemaBot.\n")
	assert.Contains(t, view, "enter use it · n create a new App · esc cancel")
	assert.Empty(t, prepared, "no plan before the GitHub question is answered")

	m.run(awsKey("enter"))
	view = trimLineEnds(stripANSI(m.render()))
	assert.Contains(t, view, "Open the demo pull request in alex/schemabot-test?\n")
	assert.Contains(t, view, "enter use it · n create a new test repository · esc cancel")

	m.run(awsKey("enter"))
	assert.Equal(t, awsWizardConfirming, m.stage)
	assert.Equal(t, "schemabot-alex", chosen.App.App.Slug)
	assert.Equal(t, "alex/schemabot-test", chosen.Repo)
	assert.False(t, chosen.NewRepo)
	assert.Contains(t, trimLineEnds(stripANSI(m.render())), "✓ GitHub    schemabot-alex  test repository alex/schemabot-test\n")

	m.run(awsKey("shift+tab"))
	assert.Equal(t, awsWizardChoosingDatabase, m.stage)
	m.run(awsKey("enter"))
	assert.Equal(t, awsWizardChoosingGitHubApp, m.stage, "the test repository follows the database, so the question comes again")
}

// When the saved App cannot run SchemaBot, the wizard lists what is missing
// and where to fix it. enter checks again once it is fixed; n makes a new
// App instead.
func TestAWSWizardShowsWhatTheSavedAppIsMissing(t *testing.T) {
	var prepared string
	var chosen awsGitHubChoice
	m := newTestAWSWizard(false, &prepared)
	prepare := m.prepare
	m.prepare = func(identity awsIdentity, engine string, github awsGitHubChoice) (awsCreatePlan, error) {
		chosen = github
		return prepare(identity, engine, github)
	}
	m.savedApp = testSavedApp()
	checks := 0
	m.checkApp = func(githubmanifest.Saved, string) (awsAppCheck, error) {
		checks++
		return awsAppCheck{
			Missing: []string{"the merge_group event", "Merge queues: read"},
			FixURL:  "https://github.com/settings/apps/schemabot-alex/permissions",
		}, nil
	}

	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	m.run(awsKey("enter"))
	m.run(awsKey("y"))
	view := trimLineEnds(stripANSI(m.render()))
	assert.Contains(t, view, "! schemabot-alex cannot run SchemaBot yet\n      the merge_group event\n      Merge queues: read\n")
	assert.Contains(t, view, "Fix it at https://github.com/settings/apps/schemabot-alex/permissions, then check again.\n")
	assert.Contains(t, view, "enter check again · n create a new App · esc cancel")

	m.run(awsKey("enter"))
	assert.Equal(t, 2, checks)
	assert.Equal(t, awsWizardGitHubAppMissing, m.stage)

	m.run(awsKey("n"))
	assert.Equal(t, awsWizardConfirming, m.stage)
	assert.Nil(t, chosen.App, "n makes a new App")
	assert.NotContains(t, stripANSI(m.render()), "✓ GitHub")
}

// A saved App with no test repository left to use gets a new one, and the
// test repository question is never asked.
func TestAWSWizardMakesATestRepositoryWhenNoneIsLeft(t *testing.T) {
	var prepared string
	var chosen awsGitHubChoice
	m := newTestAWSWizard(false, &prepared)
	prepare := m.prepare
	m.prepare = func(identity awsIdentity, engine string, github awsGitHubChoice) (awsCreatePlan, error) {
		chosen = github
		return prepare(identity, engine, github)
	}
	m.savedApp = testSavedApp()
	m.checkApp = func(githubmanifest.Saved, string) (awsAppCheck, error) { return awsAppCheck{}, nil }

	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	m.run(awsKey("enter"))
	m.run(awsKey("enter"))

	assert.Equal(t, awsWizardConfirming, m.stage)
	assert.True(t, chosen.NewRepo)
	assert.Contains(t, trimLineEnds(stripANSI(m.render())), "✓ GitHub    schemabot-alex  a new test repository\n")
}
