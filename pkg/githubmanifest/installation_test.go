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
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		var body any
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/app/installations/42" && strings.HasPrefix(auth, "Bearer "):
			body = map[string]any{"id": 42, "account": map[string]any{"login": "acme-corp", "type": "Organization"}, "repository_selection": selection}
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/42/access_tokens" && strings.HasPrefix(auth, "Bearer "):
			w.WriteHeader(http.StatusCreated)
			body = map[string]any{"token": "installation-token", "expires_at": "2099-01-01T00:00:00Z"}
		case r.Method == http.MethodGet && r.URL.Path == "/installation/repositories" && auth == "token installation-token":
			body = map[string]any{"total_count": 2, "repositories": []map[string]any{
				{"full_name": "acme-corp/api"}, {"full_name": "acme-corp/web"},
			}}
		default:
			http.NotFound(w, r)
			return
		}
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}))
	t.Cleanup(srv.Close)
	base, err := url.Parse(srv.URL + "/")
	require.NoError(t, err)
	return base
}

// savedWithRealKey is a saved App whose private key GitHub's JWT signing
// accepts.
func savedWithRealKey(t *testing.T) Saved {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), PrivateKeyFile)
	data := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return Saved{App: App{ID: 123456, Slug: "schemabot-acme"}, PrivateKey: path}
}

// An installation on chosen repositories is confirmed as the App and names
// each repository it can see.
func TestVerifyInstallationListsChosenRepos(t *testing.T) {
	api := fakeInstallationAPI(t, "selected")
	got, err := VerifyInstallation(t.Context(), api, savedWithRealKey(t), 42)
	require.NoError(t, err)
	assert.Equal(t, Installation{ID: 42, Account: "acme-corp", AccountIsOrg: true, Repos: []string{"acme-corp/api", "acme-corp/web"}}, got)
}

// An installation on every repository needs no list.
func TestVerifyInstallationOnAllRepos(t *testing.T) {
	api := fakeInstallationAPI(t, "all")
	got, err := VerifyInstallation(t.Context(), api, savedWithRealKey(t), 42)
	require.NoError(t, err)
	assert.Equal(t, Installation{ID: 42, Account: "acme-corp", AccountIsOrg: true, AllRepos: true}, got)
}

// GitHub answers only for the App's own installations, so another ID fails.
func TestVerifyInstallationRefusesAnotherInstallation(t *testing.T) {
	api := fakeInstallationAPI(t, "selected")
	_, err := VerifyInstallation(t.Context(), api, savedWithRealKey(t), 7)
	require.ErrorContains(t, err, "look up installation 7 of app schemabot-acme")
}
