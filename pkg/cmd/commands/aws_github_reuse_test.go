package commands

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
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
	if rest, ok := strings.CutPrefix(call, "api --include repos/"); ok {
		name, filePath, isFile := strings.Cut(strings.TrimSuffix(rest, "?ref=main"), "/contents/")
		if !isFile {
			repo, found := f.repos[name]
			if !found {
				return included(http.StatusNotFound, `{"message":"Not Found"}`), fmt.Errorf("gh %s: exit status 1", call)
			}
			body, err := json.Marshal(repo)
			if err != nil {
				return nil, err
			}
			return included(http.StatusOK, string(body)), nil
		}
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
	if name, ok := strings.CutSuffix(strings.TrimPrefix(call, "api repos/"), "/git/trees/main?recursive=1"); ok {
		files, found := f.files[name]
		if !found {
			return nil, fmt.Errorf("gh %s: exit status 1", call)
		}
		tree := []map[string]string{{"path": "README.md", "type": "blob"}, {"path": "schema", "type": "tree"}}
		for filePath := range files {
			tree = append(tree, map[string]string{"path": filePath, "type": "blob"})
		}
		return json.Marshal(map[string]any{"tree": tree, "truncated": false})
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

// pushable is a test repository you can push to, created at created
// (RFC 3339).
func pushable(created string) map[string]any {
	return map[string]any{"default_branch": "main", "created_at": created, "permissions": map[string]any{"push": true}}
}

// The demo pull request goes in the newest test repository that still holds
// the shop sample. One whose orders table someone changed is passed over,
// since the demo's change would no longer apply to it as shown.
func TestFindTestRepoTakesTheNewestThatStillHoldsTheSample(t *testing.T) {
	changed := sampleRepoFiles(t, "mysql")
	changed["schema/orders.sql"] += "-- edited\nCREATE TABLE notes (id bigint PRIMARY KEY);\n"
	gh := fakeTestRepos{
		repos: map[string]map[string]any{
			"alex/schemabot-test":   pushable("2026-01-01T00:00:00Z"),
			"alex/schemabot-test-2": pushable("2026-02-01T00:00:00Z"),
		},
		files: map[string]map[string]string{"alex/schemabot-test": sampleRepoFiles(t, "mysql"), "alex/schemabot-test-2": changed},
	}

	repo, err := findTestRepo(t.Context(), gh.gh, "alex", "mysql")

	require.NoError(t, err)
	assert.Equal(t, "alex/schemabot-test", repo)
}

// Deleting a test repository frees its name, so names can have gaps and a
// lower suffix can be newer. Every name is looked at, and the newest by
// creation wins, not the highest suffix.
func TestFindTestRepoLooksPastGapsAndTakesTheNewestByCreation(t *testing.T) {
	gh := fakeTestRepos{
		repos: map[string]map[string]any{
			"alex/schemabot-test":   pushable("2026-01-01T00:00:00Z"),
			"alex/schemabot-test-3": pushable("2026-03-01T00:00:00Z"),
			"alex/schemabot-test-4": pushable("2026-02-01T00:00:00Z"),
		},
		files: map[string]map[string]string{
			"alex/schemabot-test":   sampleRepoFiles(t, "mysql"),
			"alex/schemabot-test-3": sampleRepoFiles(t, "mysql"),
			"alex/schemabot-test-4": sampleRepoFiles(t, "mysql"),
		},
	}

	repo, err := findTestRepo(t.Context(), gh.gh, "alex", "mysql")

	require.NoError(t, err)
	assert.Equal(t, "alex/schemabot-test-3", repo)
}

// A test repository that is archived, that you cannot push to, or whose
// schema directory is not the shop sample file for file is never offered:
// a file missing, a file added, and another database's sample all count.
func TestFindTestRepoSkipsRepositoriesTheDemoCannotUse(t *testing.T) {
	archived := pushable("2026-01-01T00:00:00Z")
	archived["archived"] = true
	extra := sampleRepoFiles(t, "mysql")
	extra["schema/notes.sql"] = "CREATE TABLE notes (id bigint PRIMARY KEY);\n"
	gh := fakeTestRepos{
		repos: map[string]map[string]any{
			"alex/schemabot-test":   archived,
			"alex/schemabot-test-2": {"default_branch": "main", "permissions": map[string]any{"push": false}},
			"alex/schemabot-test-3": pushable("2026-01-03T00:00:00Z"),
			"alex/schemabot-test-4": pushable("2026-01-04T00:00:00Z"),
		},
		files: map[string]map[string]string{
			"alex/schemabot-test":   sampleRepoFiles(t, "mysql"),
			"alex/schemabot-test-2": sampleRepoFiles(t, "mysql"),
			"alex/schemabot-test-3": sampleRepoFiles(t, "postgres"),
			"alex/schemabot-test-4": extra,
		},
	}

	repo, err := findTestRepo(t.Context(), gh.gh, "alex", "mysql")

	require.NoError(t, err)
	assert.Empty(t, repo)
	for name, want := range map[string]string{
		"alex/schemabot-test":   "it is archived",
		"alex/schemabot-test-2": "you cannot push to it",
		"alex/schemabot-test-3": "schema/customers.sql is missing",
		"alex/schemabot-test-4": "schema/notes.sql is not in the MySQL shop sample",
	} {
		read, found, err := readTestRepo(t.Context(), gh.gh, name)
		require.NoError(t, err)
		require.True(t, found, name)
		got, err := testRepoUnusable(t.Context(), gh.gh, read, "mysql")
		require.NoError(t, err)
		assert.Equal(t, want, got, name)
	}
}

// The PostgreSQL sample keeps its tables in a schema subdirectory, and a
// repository holding it unchanged is offered.
func TestFindTestRepoReadsNestedSampleDirectories(t *testing.T) {
	gh := fakeTestRepos{
		repos: map[string]map[string]any{"alex/schemabot-test": pushable("2026-01-01T00:00:00Z")},
		files: map[string]map[string]string{"alex/schemabot-test": sampleRepoFiles(t, "postgres")},
	}

	repo, err := findTestRepo(t.Context(), gh.gh, "alex", "postgres")

	require.NoError(t, err)
	assert.Equal(t, "alex/schemabot-test", repo)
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

// fakeAppAPI answers, as GitHub's API does for app schemabot-acme, the
// calls create makes as the App: the App itself, its installation on
// acme-corp, and that installation as seen from a repository.
type fakeAppAPI struct {
	// selection is the installation's repository_selection, all or selected.
	selection string
	// granted is the permissions the installation has accepted.
	granted map[string]string
	// events are the events the App subscribes to.
	events []string
}

func (f fakeAppAPI) serve(t *testing.T) *url.URL {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			http.Error(w, "not signed as an App", http.StatusUnauthorized)
			return
		}
		inst := map[string]any{
			"id":                   42,
			"account":              map[string]any{"login": "acme-corp", "type": "Organization"},
			"repository_selection": f.selection,
			"permissions":          f.granted,
		}
		var body any
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/app":
			body = map[string]any{"id": 123456, "slug": "schemabot-acme", "events": f.events, "permissions": f.granted}
		case r.Method == http.MethodGet && r.URL.Path == "/orgs/acme-corp/installation",
			r.Method == http.MethodGet && r.URL.Path == "/repos/acme-corp/schemabot-test-2/installation":
			body = inst
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}))
	t.Cleanup(srv.Close)
	base, err := url.Parse(srv.URL + "/")
	require.NoError(t, err)
	return base
}

// savedAcmeApp is app schemabot-acme, owned by the acme-corp organization
// on htmlHost, with a private key GitHub's JWT signing accepts.
func savedAcmeApp(t *testing.T, htmlHost string) githubmanifest.Saved {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	keyPath := filepath.Join(t.TempDir(), githubmanifest.PrivateKeyFile)
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0o600))
	return githubmanifest.Saved{
		App:        githubmanifest.App{ID: 123456, Slug: "schemabot-acme", Owner: "acme-corp", OwnerIsOrg: true, HTMLURL: htmlHost + "/apps/schemabot-acme"},
		PrivateKey: keyPath,
	}
}

// allPermissions is every permission SchemaBot needs, accepted.
func allPermissions() map[string]string {
	return maps.Clone(githubmanifest.Permissions)
}

// A new test repository for an App installed on chosen repositories is
// added to the installation, and create goes on once GitHub confirms the
// App can run SchemaBot on it.
func TestCreateTestRepoForAppAddsItToTheInstallation(t *testing.T) {
	api := fakeAppAPI{selection: "selected", granted: allPermissions()}.serve(t)
	gh := newFakeGH()
	gh.taken["acme-corp/schemabot-test"] = true

	repo, err := createTestRepoForApp(t.Context(), gh.run, api, savedAcmeApp(t, "https://github.com"), "mysql", &bytes.Buffer{})

	require.NoError(t, err)
	assert.Equal(t, "acme-corp/schemabot-test-2", repo)
	assert.Contains(t, gh.calls, "api --method PUT user/installations/42/repositories/777")
}

// An installation that has not accepted every permission SchemaBot needs
// cannot run on the new repository, so create stops there and says where
// to accept them, rather than opening a demo pull request SchemaBot never
// answers.
func TestCreateTestRepoForAppStopsWhenTheAppCannotRunOnIt(t *testing.T) {
	granted := allPermissions()
	delete(granted, "checks")
	api := fakeAppAPI{selection: "all", granted: granted}.serve(t)
	gh := newFakeGH()
	gh.taken["acme-corp/schemabot-test"] = true

	_, err := createTestRepoForApp(t.Context(), gh.run, api, savedAcmeApp(t, "https://github.com"), "mysql", &bytes.Buffer{})

	require.EqualError(t, err, "created acme-corp/schemabot-test-2, but app schemabot-acme cannot run on it: Checks: write, not yet accepted. Fix it at https://github.com/organizations/acme-corp/settings/installations/42 and run create again")
	assert.NotContains(t, gh.calls, "api --method PUT user/installations/42/repositories/777", "an installation on all repositories already covers it")
}

// An App registered on a GitHub other than github.com is fixed on its own
// GitHub, so the link to its permissions points there.
func TestCheckSavedAppLinksTheAppsOwnGitHub(t *testing.T) {
	api := fakeAppAPI{selection: "all", granted: allPermissions()}.serve(t)

	check, err := checkSavedApp(t.Context(), api, nil, savedAcmeApp(t, "https://github.example.com"), "mysql")

	require.NoError(t, err)
	assert.NotEmpty(t, check.Missing, "the App subscribes to no events")
	assert.Equal(t, "https://github.example.com/organizations/acme-corp/settings/apps/schemabot-acme/permissions", check.FixURL)
}
