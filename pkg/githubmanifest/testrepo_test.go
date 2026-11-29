package githubmanifest

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// postChoice sends the start page's test repository choice and returns the
// status the run answered with.
func postChoice(t *testing.T, target, choice string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodPost, target, strings.NewReader(choice))
	require.NoError(t, err)
	resp, err := (&http.Client{CheckRedirect: noRedirects, Timeout: flowDeadline}).Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	return resp.StatusCode
}

// A user ticks "Also create a private test repository" and clicks Create:
// once GitHub creates the App, the run creates the repository under the
// App's owner and sends the browser to the Install screen with it selected.
// A choice sent after the App exists is refused, so the first one stands.
func TestRunCreatesTestRepoAndPreselectsIt(t *testing.T) {
	client, _ := fakeGitHub(t, "one-time-code")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()

	var owners []string
	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme", Org: "acme-corp"},
		Client:         client,
		CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
		TestRepo: &TestRepoOffer{Create: func(_ context.Context, owner string) (TestRepo, error) {
			owners = append(owners, owner)
			return TestRepo{FullName: owner + "/schemabot-test", URL: "https://github.com/" + owner + "/schemabot-test", ID: 777, OwnerID: 555}, nil
		}},
		Installing: func() error {
			cancel()
			return nil
		},
		Open: func(local string) error {
			body, _ := get(t, local, http.StatusOK)
			assert.Contains(t, body, "Also create a private test repository")
			assert.NotContains(t, body, `id="testrepo" disabled`)

			// The choice needs this run's start token.
			assert.Equal(t, http.StatusNotFound, postChoice(t, origin(t, local)+"/start/not-the-token/test-repo", "1"))
			assert.Equal(t, http.StatusNoContent, postChoice(t, local+"/test-repo", "1"))

			action, m := loadStartPage(t, local)
			_, location := get(t, m.RedirectURL+"?code=one-time-code&state="+action.Query().Get("state"), http.StatusSeeOther)
			assert.Equal(t, "https://github.com/apps/schemabot-acme/installations/new/permissions?repository_ids%5B%5D=777&suggested_target_id=555", location)

			assert.Equal(t, http.StatusConflict, postChoice(t, local+"/test-repo", "0"), "a late choice does not change the run")
			return nil
		},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"acme-corp"}, owners)
	require.NotNil(t, saved.TestRepo)
	assert.Equal(t, "acme-corp/schemabot-test", saved.TestRepo.FullName)
	assert.NoError(t, saved.TestRepoErr)
}

// A test repository that cannot be created does not stop the setup: the App
// is saved, the browser goes to the plain Install screen, and the run
// reports why there is no repository.
func TestRunContinuesWhenTestRepoFails(t *testing.T) {
	client, _ := fakeGitHub(t, "one-time-code")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()

	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme", Org: "acme-corp"},
		Client:         client,
		CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
		TestRepo: &TestRepoOffer{Create: func(context.Context, string) (TestRepo, error) {
			return TestRepo{}, errors.New("name already exists on this account")
		}},
		Installing: func() error {
			cancel()
			return nil
		},
		Open: func(local string) error {
			assert.Equal(t, http.StatusNoContent, postChoice(t, local+"/test-repo", "1"))
			action, m := loadStartPage(t, local)
			_, location := get(t, m.RedirectURL+"?code=one-time-code&state="+action.Query().Get("state"), http.StatusSeeOther)
			assert.Equal(t, "https://github.com/apps/schemabot-acme/installations/new", location)
			return nil
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(123456), saved.App.ID)
	assert.Nil(t, saved.TestRepo)
	require.Error(t, saved.TestRepoErr)
	assert.Contains(t, saved.TestRepoErr.Error(), "create a test repository under acme-corp: name already exists on this account")
}

// A repository GitHub created but setup could not finish reaches the caller
// as itself, so the terminal can name it.
func TestRunKeepsARepositoryItCouldNotFinish(t *testing.T) {
	client, _ := fakeGitHub(t, "one-time-code")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()
	half := TestRepo{FullName: "acme-corp/schemabot-test", URL: "https://github.com/acme-corp/schemabot-test"}
	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme", Org: "acme-corp"},
		Client:         client,
		CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
		TestRepo: &TestRepoOffer{Create: func(context.Context, string) (TestRepo, error) {
			return TestRepo{}, &IncompleteTestRepoError{Repo: half, Err: errors.New("add the schema files: HTTP 502")}
		}},
		Installing: func() error {
			cancel()
			return nil
		},
		Open: func(local string) error {
			assert.Equal(t, http.StatusNoContent, postChoice(t, local+"/test-repo", "1"))
			action, m := loadStartPage(t, local)
			_, location := get(t, m.RedirectURL+"?code=one-time-code&state="+action.Query().Get("state"), http.StatusSeeOther)
			assert.Equal(t, "https://github.com/apps/schemabot-acme/installations/new", location)
			return nil
		},
	})
	require.NoError(t, err)
	assert.Nil(t, saved.TestRepo)
	var incomplete *IncompleteTestRepoError
	require.ErrorAs(t, saved.TestRepoErr, &incomplete)
	assert.Equal(t, half, incomplete.Repo)
	assert.Equal(t, "created acme-corp/schemabot-test but could not finish setting it up: add the schema files: HTTP 502", incomplete.Error())
}

// A user who leaves the box unticked gets no repository, and a run that
// cannot offer one shows the reason and refuses the choice.
func TestRunTestRepoOnlyWhenChosenAndOffered(t *testing.T) {
	tests := []struct {
		name       string
		offer      *TestRepoOffer
		choice     string
		wantStatus int
		wantPage   string
	}{
		{name: "unticked", offer: &TestRepoOffer{}, choice: "0", wantStatus: http.StatusNoContent, wantPage: "Also create a private test repository"},
		{name: "unavailable", offer: &TestRepoOffer{Unavailable: "Sign in to the GitHub CLI with gh auth login to create one from here."}, choice: "1", wantStatus: http.StatusConflict, wantPage: "Sign in to the GitHub CLI with gh auth login"},
		{name: "not offered", offer: nil, choice: "1", wantStatus: http.StatusConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, _ := fakeGitHub(t, "one-time-code")
			ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
			defer cancel()
			created := false
			if tt.offer != nil {
				tt.offer.Create = func(context.Context, string) (TestRepo, error) {
					created = true
					return TestRepo{}, nil
				}
			}
			saved, err := Run(ctx, Config{
				Options:        Options{Name: "schemabot-acme"},
				Client:         client,
				CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
				TestRepo:       tt.offer,
				Installing: func() error {
					cancel()
					return nil
				},
				Open: func(local string) error {
					body, _ := get(t, local, http.StatusOK)
					if tt.wantPage != "" {
						assert.Contains(t, body, tt.wantPage)
					} else {
						assert.NotContains(t, body, "test repository")
					}
					assert.Equal(t, tt.wantStatus, postChoice(t, local+"/test-repo", tt.choice))
					action, m := loadStartPage(t, local)
					get(t, m.RedirectURL+"?code=one-time-code&state="+action.Query().Get("state"), http.StatusSeeOther)
					return nil
				},
			})
			require.NoError(t, err)
			assert.False(t, created)
			assert.Nil(t, saved.TestRepo)
			assert.NoError(t, saved.TestRepoErr)
		})
	}
}
