package githubmanifest

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeInstallationAPI answers, for installation 42 only, the calls GitHub's
// API answers for an App: the installation itself, a token for it, and the
// repositories that token can see.
func fakeInstallationAPI(t *testing.T, selection string) *url.URL {
	t.Helper()
	return fakeInstallationAPIWith(t, fakeInstall{selection: selection, total: 2})
}

// fakeInstall shapes the installation fakeInstallationAPIWith answers for.
type fakeInstall struct {
	selection string
	suspended bool
	// total is the total_count GitHub reports, which can exceed the page.
	total int
}

func fakeInstallationAPIWith(t *testing.T, fake fakeInstall) *url.URL {
	t.Helper()
	srv := httptest.NewServer(installationAPI(t, fake))
	t.Cleanup(srv.Close)
	base, err := url.Parse(srv.URL + "/")
	require.NoError(t, err)
	return base
}

// installationAPI is the handler behind fakeInstallationAPIWith.
func installationAPI(t *testing.T, fake fakeInstall) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		var body any
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/app/installations/42" && strings.HasPrefix(auth, "Bearer "):
			inst := map[string]any{"id": 42, "account": map[string]any{"login": "acme-corp", "type": "Organization"}, "repository_selection": fake.selection}
			if fake.suspended {
				inst["suspended_at"] = "2026-01-01T00:00:00Z"
			}
			body = inst
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/42/access_tokens" && strings.HasPrefix(auth, "Bearer "):
			w.WriteHeader(http.StatusCreated)
			body = map[string]any{"token": "installation-token", "expires_at": "2099-01-01T00:00:00Z"}
		case r.Method == http.MethodGet && r.URL.Path == "/installation/repositories" && auth == "token installation-token":
			body = map[string]any{"total_count": fake.total, "repositories": []map[string]any{
				{"full_name": "acme-corp/api"}, {"full_name": "acme-corp/web"},
			}}
		default:
			http.NotFound(w, r)
			return
		}
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}
}

// realKeyPEM is a private key GitHub's JWT signing accepts.
func realKeyPEM(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
}

// savedWithRealKey is a saved App whose private key GitHub's JWT signing
// accepts.
func savedWithRealKey(t *testing.T) Saved {
	t.Helper()
	path := filepath.Join(t.TempDir(), PrivateKeyFile)
	require.NoError(t, os.WriteFile(path, realKeyPEM(t), 0o600))
	return Saved{App: App{ID: 123456, Slug: "schemabot-acme", HTMLURL: "https://github.com/apps/schemabot-acme"}, PrivateKey: path}
}

// An installation on chosen repositories is confirmed as the App and names
// each repository it can see.
func TestVerifyInstallationListsChosenRepos(t *testing.T) {
	api := fakeInstallationAPI(t, "selected")
	got, err := VerifyInstallation(t.Context(), api, savedWithRealKey(t), 42)
	require.NoError(t, err)
	assert.Equal(t, Installation{ID: 42, Account: "acme-corp", AccountIsOrg: true, Repos: []string{"acme-corp/api", "acme-corp/web"}, RepoCount: 2}, got)
}

// More chosen repositories than one page holds are counted from GitHub's
// total, not from the page.
func TestVerifyInstallationCountsEveryChosenRepo(t *testing.T) {
	api := fakeInstallationAPIWith(t, fakeInstall{selection: "selected", total: 150})
	got, err := VerifyInstallation(t.Context(), api, savedWithRealKey(t), 42)
	require.NoError(t, err)
	assert.Equal(t, 150, got.RepoTotal())
}

// A suspended installation cannot mint tokens, so it is refused whatever
// repositories it covers.
func TestVerifyInstallationRefusesASuspendedInstallation(t *testing.T) {
	for _, selection := range []string{"all", "selected"} {
		api := fakeInstallationAPIWith(t, fakeInstall{selection: selection, suspended: true, total: 2})
		_, err := VerifyInstallation(t.Context(), api, savedWithRealKey(t), 42)
		require.ErrorIs(t, err, ErrInstallationSuspended, selection)
		assert.ErrorContains(t, err, "installation 42 of app schemabot-acme on acme-corp", selection)
	}
}

// An installation on every repository needs no list.
func TestVerifyInstallationOnAllRepos(t *testing.T) {
	api := fakeInstallationAPI(t, "all")
	got, err := VerifyInstallation(t.Context(), api, savedWithRealKey(t), 42)
	require.NoError(t, err)
	assert.Equal(t, Installation{ID: 42, Account: "acme-corp", AccountIsOrg: true, AllRepos: true}, got)
}

// The terminal and the final page name the first few repositories and count
// the rest, including those beyond the listed page.
func TestShownReposNamesTheFirstFewAndCountsTheRest(t *testing.T) {
	repos := []string{"acme-corp/a", "acme-corp/b", "acme-corp/c", "acme-corp/d", "acme-corp/e", "acme-corp/f"}
	names, more := Installation{Repos: repos, RepoCount: 150}.ShownRepos()
	assert.Equal(t, repos[:5], names)
	assert.Equal(t, 145, more)

	names, more = Installation{Repos: repos[:2], RepoCount: 2}.ShownRepos()
	assert.Equal(t, repos[:2], names)
	assert.Equal(t, 0, more)
}

// GitHub answers only for the App's own installations, so another ID fails.
func TestVerifyInstallationRefusesAnotherInstallation(t *testing.T) {
	api := fakeInstallationAPI(t, "selected")
	_, err := VerifyInstallation(t.Context(), api, savedWithRealKey(t), 7)
	require.ErrorContains(t, err, "look up installation 7 of app schemabot-acme")
}
