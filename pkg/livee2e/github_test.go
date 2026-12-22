package livee2e

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestGitHub returns a client for owner/repo whose API calls go to handler.
func newTestGitHub(t *testing.T, owner, repo string, handler http.Handler) *apiGitHub {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := github.NewClient(github.WithHTTPClient(server.Client()), github.WithURLs(new(server.URL+"/"), nil))
	require.NoError(t, err)
	return &apiGitHub{client: client, owner: owner, repo: repo}
}

// Another App can post a Check Run with SchemaBot's name. Only SchemaBot's
// App counts, and among its runs the newest one.
func TestCheckRunReadsOnlyTheAppsNewestRun(t *testing.T) {
	runs := []*github.CheckRun{
		{ID: new(int64(3)), Status: new("completed"), Conclusion: new("success"), App: &github.App{Slug: new("other-app")}},
		{ID: new(int64(1)), Status: new("completed"), Conclusion: new("success"), App: &github.App{Slug: new("schemabot")}},
		{ID: new(int64(2)), Status: new("in_progress"), App: &github.App{Slug: new("schemabot")}},
	}
	gh := newTestGitHub(t, "octo", "schema", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/repos/octo/schema/commits/sha-1/check-runs", r.URL.Path)
		assert.Equal(t, "SchemaBot (development)", r.URL.Query().Get("check_name"))
		assert.NoError(t, json.NewEncoder(w).Encode(github.ListCheckRunsResults{Total: new(len(runs)), CheckRuns: runs}))
	}))

	got, err := gh.CheckRun(t.Context(), "sha-1", "SchemaBot (development)", "schemabot")
	require.NoError(t, err)
	assert.Equal(t, &CheckRun{Status: "in_progress"}, got)

	got, err = gh.CheckRun(t.Context(), "sha-1", "SchemaBot (development)", "missing-app")
	require.NoError(t, err)
	assert.Nil(t, got)
}

// GitHub answers 422 both for a branch that is already gone and for a
// deletion it refuses. Only the first counts as deleted.
func TestDeleteBranchTreatsOnlyAMissingBranchAsDeleted(t *testing.T) {
	for _, tc := range []struct {
		name      string
		refStatus int
		wantErr   bool
	}{
		{name: "branch already gone", refStatus: http.StatusNotFound},
		{name: "deletion refused", refStatus: http.StatusOK, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gh := newTestGitHub(t, "octo", "schema", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodDelete:
					assert.Equal(t, "/repos/octo/schema/git/refs/heads/schemabot-e2e/run", r.URL.Path)
					w.WriteHeader(http.StatusUnprocessableEntity)
					_, err := w.Write([]byte(`{"message":"Reference cannot be deleted"}`))
					assert.NoError(t, err)
				case http.MethodGet:
					assert.Equal(t, "/repos/octo/schema/git/ref/heads/schemabot-e2e/run", r.URL.Path)
					w.WriteHeader(tc.refStatus)
					_, err := w.Write([]byte(`{"ref":"refs/heads/schemabot-e2e/run","object":{"sha":"sha-1"}}`))
					assert.NoError(t, err)
				}
			}))

			err := gh.DeleteBranch(t.Context(), "schemabot-e2e/run")
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

// A path that names a directory has no blob SHA to replace.
func TestPutFileRejectsADirectory(t *testing.T) {
	gh := newTestGitHub(t, "octo", "schema", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		_, err := w.Write([]byte(`[{"type":"file","name":"orders.sql","path":"schema/orders.sql"}]`))
		assert.NoError(t, err)
	}))

	_, err := gh.PutFile(t.Context(), "schemabot-e2e/run", "schema", "add table", []byte("CREATE TABLE t (id int);"))
	require.ErrorContains(t, err, "is a directory")
}

// GitHub can report the repository in a different case than the client was
// configured with. A fork's pull request still stays out.
func TestOpenPullRequestsMatchesTheRepositoryInAnyCase(t *testing.T) {
	prs := []*github.PullRequest{
		{Number: new(1), Head: &github.PullRequestBranch{Ref: new("schemabot-e2e/a"), Repo: &github.Repository{FullName: new("octo/schema")}}},
		{Number: new(2), Head: &github.PullRequestBranch{Ref: new("schemabot-e2e/b"), Repo: &github.Repository{FullName: new("fork/schema")}}},
		{Number: new(3), Head: &github.PullRequestBranch{Ref: new("feature"), Repo: &github.Repository{FullName: new("octo/schema")}}},
	}
	gh := newTestGitHub(t, "Octo", "Schema", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(prs))
	}))

	got, err := gh.OpenPullRequests(t.Context(), "schemabot-e2e/")
	require.NoError(t, err)
	assert.Equal(t, []PullRequest{{Number: 1, Branch: "schemabot-e2e/a"}}, got)
}

// pagedServer serves pages, numbered from 1, and links each to the next the
// way GitHub does. A client that asks for more pages than there are gets an
// empty, unlinked one, so a loop that stops advancing fails instead of
// spinning.
func pagedServer[T any](t *testing.T, pages []T, check func(*http.Request)) http.Handler {
	t.Helper()
	served := 0
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if check != nil {
			check(r)
		}
		served++
		if served > len(pages) {
			t.Errorf("the client asked for %d pages, but there are %d", served, len(pages))
			var empty T
			assert.NoError(t, json.NewEncoder(w).Encode(empty))
			return
		}
		page := 1
		if p := r.URL.Query().Get("page"); p != "" {
			var err error
			page, err = strconv.Atoi(p)
			require.NoError(t, err)
		}
		require.LessOrEqual(t, page, len(pages), "the client asked for a page past the last")
		if page < len(pages) {
			next := *r.URL
			q := next.Query()
			q.Set("page", strconv.Itoa(page+1))
			next.RawQuery = q.Encode()
			w.Header().Set("Link", fmt.Sprintf(`<http://%s%s>; rel="next"`, r.Host, next.RequestURI()))
		}
		assert.NoError(t, json.NewEncoder(w).Encode(pages[page-1]))
	})
}

// A pull request with more than one page of comments still yields the newest
// one, which is the one SchemaBot posted last.
func TestCommentsFollowsEveryPage(t *testing.T) {
	comment := func(id int64, login, kind string) *github.IssueComment {
		return &github.IssueComment{ID: new(id), Body: new(fmt.Sprintf("comment %d", id)), User: &github.User{Login: new(login), Type: new(kind)}}
	}
	pages := [][]*github.IssueComment{
		{comment(1, "octocat", "User"), comment(2, "schemabot[bot]", "Bot")},
		{comment(3, "octocat", "User")},
		{comment(4, "schemabot[bot]", "Bot")},
	}
	gh := newTestGitHub(t, "octo", "schema", pagedServer(t, pages, func(r *http.Request) {
		assert.Equal(t, "/repos/octo/schema/issues/7/comments", r.URL.Path)
	}))

	got, err := gh.Comments(t.Context(), 7)
	require.NoError(t, err)
	require.Len(t, got, 4)
	for i, c := range got {
		assert.Equal(t, int64(i+1), c.ID)
	}
	assert.Equal(t, Comment{ID: 4, Author: "schemabot[bot]", IsBot: true, Body: "comment 4"}, got[3])
}

func TestCheckRunFollowsEveryPage(t *testing.T) {
	run := func(id int64, status string) *github.CheckRun {
		return &github.CheckRun{ID: new(id), Status: new(status), App: &github.App{Slug: new("schemabot")}}
	}
	pages := []github.ListCheckRunsResults{
		{Total: new(2), CheckRuns: []*github.CheckRun{run(1, "in_progress")}},
		{Total: new(2), CheckRuns: []*github.CheckRun{run(2, "completed")}},
	}
	gh := newTestGitHub(t, "octo", "schema", pagedServer(t, pages, nil))

	got, err := gh.CheckRun(t.Context(), "sha-1", "SchemaBot (development)", "schemabot")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "completed", got.Status, "the newest run is on the last page")
}

func TestOpenPullRequestsFollowsEveryPage(t *testing.T) {
	pr := func(number int, branch string) *github.PullRequest {
		return &github.PullRequest{Number: new(number), Head: &github.PullRequestBranch{Ref: new(branch), Repo: &github.Repository{FullName: new("octo/schema")}}}
	}
	pages := [][]*github.PullRequest{
		{pr(1, "schemabot-e2e/a"), pr(2, "feature")},
		{pr(3, "schemabot-e2e/b")},
	}
	gh := newTestGitHub(t, "octo", "schema", pagedServer(t, pages, nil))

	got, err := gh.OpenPullRequests(t.Context(), "schemabot-e2e/")
	require.NoError(t, err)
	assert.Equal(t, []PullRequest{{Number: 1, Branch: "schemabot-e2e/a"}, {Number: 3, Branch: "schemabot-e2e/b"}}, got)
}

// putFileServer serves a contents lookup for schema/orders.sql that finds
// existing, or nothing when existing is nil, and records the write.
func putFileServer(t *testing.T, existing *github.RepositoryContent, written *github.RepositoryContentFileOptions) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/repos/octo/schema/contents/schema/orders.sql", r.URL.Path)
		switch r.Method {
		case http.MethodGet:
			assert.Equal(t, "schemabot-e2e/run", r.URL.Query().Get("ref"))
			if existing == nil {
				w.WriteHeader(http.StatusNotFound)
				_, err := w.Write([]byte(`{"message":"Not Found"}`))
				assert.NoError(t, err)
				return
			}
			assert.NoError(t, json.NewEncoder(w).Encode(existing))
		case http.MethodPut:
			assert.NoError(t, json.NewDecoder(r.Body).Decode(written))
			assert.NoError(t, json.NewEncoder(w).Encode(github.RepositoryContentResponse{Commit: github.Commit{SHA: new("commit-2")}}))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
	})
}

func TestPutFileCreatesAMissingFile(t *testing.T) {
	var written github.RepositoryContentFileOptions
	gh := newTestGitHub(t, "octo", "schema", putFileServer(t, nil, &written))

	sha, err := gh.PutFile(t.Context(), "schemabot-e2e/run", "schema/orders.sql", "add table", []byte("CREATE TABLE t (id int);"))
	require.NoError(t, err)
	assert.Equal(t, "commit-2", sha)
	assert.Nil(t, written.SHA, "creating a file takes no blob SHA")
	assert.Equal(t, "schemabot-e2e/run", written.GetBranch())
	assert.Equal(t, "add table", written.GetMessage())
	assert.Equal(t, "CREATE TABLE t (id int);", string(written.Content))
}

func TestPutFileReplacesAnExistingFile(t *testing.T) {
	existing := &github.RepositoryContent{
		Type:     new("file"),
		Path:     new("schema/orders.sql"),
		SHA:      new("blob-1"),
		Encoding: new("base64"),
		Content:  new(base64.StdEncoding.EncodeToString([]byte("CREATE TABLE t (id int);"))),
	}
	var written github.RepositoryContentFileOptions
	gh := newTestGitHub(t, "octo", "schema", putFileServer(t, existing, &written))

	_, err := gh.PutFile(t.Context(), "schemabot-e2e/run", "schema/orders.sql", "change column", []byte("CREATE TABLE t (id bigint);"))
	require.NoError(t, err)
	assert.Equal(t, "blob-1", written.GetSHA(), "replacing a file names the blob it replaces")
	assert.Equal(t, "CREATE TABLE t (id bigint);", string(written.Content))
}

func TestGitHubUnavailableReadsRateLimitsAndServerErrors(t *testing.T) {
	cases := map[string]struct {
		status int
		header map[string]string
		body   string
		want   bool
	}{
		"primary rate limit": {
			status: http.StatusForbidden,
			header: map[string]string{"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1793900000"},
			body:   `{"message":"API rate limit exceeded"}`,
			want:   true,
		},
		"secondary rate limit": {
			status: http.StatusForbidden,
			header: map[string]string{"Retry-After": "30"},
			body:   `{"message":"You have exceeded a secondary rate limit","documentation_url":"https://docs.github.com/rest/overview/rate-limits-for-the-rest-api#about-secondary-rate-limits"}`,
			want:   true,
		},
		"too many requests":    {status: http.StatusTooManyRequests, body: `{"message":"slow down"}`, want: true},
		"server error":         {status: http.StatusBadGateway, body: `{"message":"Server Error"}`, want: true},
		"missing branch":       {status: http.StatusNotFound, body: `{"message":"Not Found"}`, want: false},
		"forbidden":            {status: http.StatusForbidden, body: `{"message":"Resource not accessible by integration"}`, want: false},
		"unprocessable change": {status: http.StatusUnprocessableEntity, body: `{"message":"Validation Failed"}`, want: false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			gh := newTestGitHub(t, "octo", "schema", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for k, v := range tc.header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tc.status)
				_, err := w.Write([]byte(tc.body))
				assert.NoError(t, err)
			}))
			_, err := gh.BranchHead(t.Context(), "main")
			require.Error(t, err)
			assert.Equal(t, tc.want, githubUnavailable(err), "%v", err)
		})
	}
	assert.False(t, githubUnavailable(errors.New("plain")))
	assert.False(t, githubUnavailable(nil))
}

// testAppKey returns a fresh PEM-encoded RSA private key for a fake App.
func testAppKey(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
}

// dropConnection is a fake answer that closes the connection without
// answering, as a reset or a dropped proxy does.
const dropConnection = -1

// fakeApp is how the fake App API answers each sign-in call.
type fakeApp struct {
	slug         string // the App's slug; "schemabot-e2e" when empty
	appStatus    int    // GET /app; 200 when zero
	lookupStatus int    // GET /repos/octo/schema/installation; 200 when zero
	tokenStatus  int    // POST /app/installations/42/access_tokens; 201 when zero
}

// answer writes status, with a spent rate limit's headers when rateLimited,
// or drops the connection for dropConnection. It reports whether it answered
// with something other than success.
func answer(t *testing.T, w http.ResponseWriter, status, success int, rateLimited bool) bool {
	t.Helper()
	switch status {
	case 0, success:
		return false
	case dropConnection:
		conn, _, err := w.(http.Hijacker).Hijack()
		require.NoError(t, err)
		assert.NoError(t, conn.Close())
	default:
		if rateLimited {
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", "4102444800")
		}
		w.WriteHeader(status)
	}
	return true
}

// serve starts the fake App API for octo/schema and returns its URL. It
// records the Authorization header of the first call made with the
// installation token in tokenAuth.
func (f fakeApp) serve(t *testing.T, rateLimited bool, tokenAuth *string) *url.URL {
	t.Helper()
	slug := f.slug
	if slug == "" {
		slug = "schemabot-e2e"
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/app":
			assert.True(t, strings.HasPrefix(r.Header.Get("Authorization"), "Bearer "), "reading the App signs with its JWT")
			if answer(t, w, f.appStatus, http.StatusOK, rateLimited) {
				return
			}
			_, err := w.Write([]byte(`{"id": 7, "slug": "` + slug + `"}`))
			assert.NoError(t, err)
		case r.Method == http.MethodGet && r.URL.Path == "/repos/octo/schema/installation":
			assert.True(t, strings.HasPrefix(r.Header.Get("Authorization"), "Bearer "), "the lookup signs with the App's JWT")
			if answer(t, w, f.lookupStatus, http.StatusOK, rateLimited) {
				return
			}
			_, err := w.Write([]byte(`{"id": 42}`))
			assert.NoError(t, err)
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/42/access_tokens":
			if answer(t, w, f.tokenStatus, http.StatusCreated, rateLimited) {
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, err := w.Write([]byte(`{"token": "ghs_installation", "expires_at": "2099-01-01T00:00:00Z"}`))
			assert.NoError(t, err)
		case r.Method == http.MethodGet && r.URL.Path == "/repos/octo/schema/git/ref/heads/main":
			*tokenAuth = r.Header.Get("Authorization")
			_, err := w.Write([]byte(`{"ref": "refs/heads/main", "object": {"sha": "sha-main"}}`))
			assert.NoError(t, err)
		default:
			t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	base, err := url.Parse(server.URL + "/")
	require.NoError(t, err)
	return base
}

// signIn checks a fresh App for octo/schema and signs it in against apiURL,
// with "schemabot" as the SchemaBot App under test.
func signIn(t *testing.T, apiURL *url.URL) (GitHub, error) {
	t.Helper()
	app, err := NewGitHubApp("octo/schema", 7, testAppKey(t))
	require.NoError(t, err)
	app.apiURL = apiURL
	return app.SignIn(t.Context(), "schemabot")
}

// The runner acts as its GitHub App: it finds the App's installation on the
// test repository and calls the API with that installation's token, never a
// person's.
func TestAppGitHubCallsWithTheInstallationToken(t *testing.T) {
	var tokenAuth string
	gh, err := signIn(t, fakeApp{}.serve(t, false, &tokenAuth))
	require.NoError(t, err)

	head, err := gh.BranchHead(t.Context(), "main")
	require.NoError(t, err)
	assert.Equal(t, "sha-main", head)
	assert.Equal(t, "token ghs_installation", tokenAuth)
}

// A sign-in GitHub refuses is a setup mistake, so the run fails: a wrong App
// ID or revoked key (401), an App not installed on the test repository (404),
// or a suspended App (403). Sign-in only reads, so GitHub failing, rate
// limiting, or never answering proves nothing, and the run is inconclusive.
func TestAppGitHubSignInFailures(t *testing.T) {
	for _, tt := range []struct {
		name         string
		app          fakeApp
		rateLimited  bool
		want         string
		inconclusive bool
	}{
		{name: "key refused", app: fakeApp{appStatus: http.StatusUnauthorized}, want: "read GitHub App 7"},
		{name: "App suspended", app: fakeApp{appStatus: http.StatusForbidden}, want: "read GitHub App 7"},
		{name: "App rate limited", app: fakeApp{appStatus: http.StatusForbidden}, rateLimited: true, want: "read GitHub App 7", inconclusive: true},
		{name: "App read unanswered", app: fakeApp{appStatus: dropConnection}, want: "read GitHub App 7", inconclusive: true},
		{name: "not installed", app: fakeApp{lookupStatus: http.StatusNotFound}, want: "find the installation of GitHub App 7 on octo/schema"},
		{name: "lookup unavailable", app: fakeApp{lookupStatus: http.StatusServiceUnavailable}, want: "find the installation of GitHub App 7 on octo/schema", inconclusive: true},
		{name: "lookup rate limited", app: fakeApp{lookupStatus: http.StatusForbidden}, rateLimited: true, want: "find the installation of GitHub App 7 on octo/schema", inconclusive: true},
		{name: "lookup unanswered", app: fakeApp{lookupStatus: dropConnection}, want: "find the installation of GitHub App 7 on octo/schema", inconclusive: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var tokenAuth string
			_, err := signIn(t, tt.app.serve(t, tt.rateLimited, &tokenAuth))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
			assert.Equal(t, tt.inconclusive, errors.Is(err, ErrInconclusive))
			assert.Empty(t, tokenAuth, "no call runs without an installation")
		})
	}
}

// SchemaBot never runs its own App's comments as commands, and the runner
// reads that App's comments as SchemaBot's replies, so a runner configured
// with SchemaBot's App would only time out. It fails at sign-in instead.
func TestAppGitHubRefusesSchemaBotsOwnApp(t *testing.T) {
	var tokenAuth string
	_, err := signIn(t, fakeApp{slug: "SchemaBot"}.serve(t, false, &tokenAuth))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "GitHub App 7 is SchemaBot, the SchemaBot App under test")
	assert.False(t, errors.Is(err, ErrInconclusive))
}

// The installation token is minted on the first call after sign-in. GitHub
// failing, rate limiting, or never answering that mint proves nothing, and a
// mint that got no answer sent no API request, so the call is inconclusive.
// A mint GitHub refuses outright, as for a revoked key or a suspended
// installation, fails.
func TestAppGitHubTokenMintFailures(t *testing.T) {
	for _, tt := range []struct {
		name         string
		status       int
		rateLimited  bool
		inconclusive bool
	}{
		{name: "GitHub unavailable", status: http.StatusServiceUnavailable, inconclusive: true},
		{name: "rate limited", status: http.StatusTooManyRequests, inconclusive: true},
		{name: "rate limit spent", status: http.StatusForbidden, rateLimited: true, inconclusive: true},
		{name: "unanswered", status: dropConnection, inconclusive: true},
		{name: "key refused", status: http.StatusUnauthorized},
		{name: "installation suspended", status: http.StatusForbidden},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var tokenAuth string
			gh, err := signIn(t, fakeApp{tokenStatus: tt.status}.serve(t, tt.rateLimited, &tokenAuth))
			require.NoError(t, err)

			_, err = gh.BranchHead(t.Context(), "main")
			require.Error(t, err)
			assert.Contains(t, err.Error(), "read head of branch main in octo/schema")
			assert.Equal(t, tt.inconclusive, githubUnavailable(err))
			assert.Empty(t, tokenAuth, "no call runs without a token")
		})
	}
}

// The App's ID and a key that parses are checked before the run calls
// GitHub or opens the test database.
func TestNewGitHubAppRejectsAnIncompleteApp(t *testing.T) {
	for _, tt := range []struct {
		name  string
		repo  string
		appID int64
		key   []byte
		want  string
	}{
		{name: "repository not owner/name", repo: "schema", appID: 7, key: []byte("k"), want: `repository "schema" is not in owner/name form`},
		{name: "no App ID", repo: "octo/schema", key: []byte("k"), want: "a GitHub App ID is required"},
		{name: "no key", repo: "octo/schema", appID: 7, want: "the GitHub App's private key is required"},
		{name: "key that does not parse", repo: "octo/schema", appID: 7, key: []byte("not a key"), want: "load the private key of GitHub App 7"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewGitHubApp(tt.repo, tt.appID, tt.key)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}
