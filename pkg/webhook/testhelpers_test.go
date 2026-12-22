package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
)

// fakeClientFactory returns a pre-built InstallationClient for any installation ID.
type fakeClientFactory struct {
	client *ghclient.InstallationClient
	// forInstallationErr, when set, makes ForInstallation fail after any
	// configured synchronization hooks run.
	forInstallationErr error
	// forInstallationStarted is closed when ForInstallation is entered.
	forInstallationStarted chan struct{}
	// forInstallationRelease blocks ForInstallation until closed.
	forInstallationRelease <-chan struct{}
	forInstallationOnce    sync.Once
	// repoInstallationID is returned by InstallationIDForRepo. Zero defaults to
	// 12345 so repo-webhook dispatch tests resolve a non-zero installation id.
	repoInstallationID int64
	// installIDErr, when set, makes InstallationIDForRepo fail — used to
	// exercise the fail-closed path of repo-webhook dispatch.
	installIDErr error
}

func (f *fakeClientFactory) ForInstallation(_ int64) (*ghclient.InstallationClient, error) {
	if f.forInstallationStarted != nil {
		f.forInstallationOnce.Do(func() { close(f.forInstallationStarted) })
	}
	if f.forInstallationRelease != nil {
		<-f.forInstallationRelease
	}
	if f.forInstallationErr != nil {
		return nil, f.forInstallationErr
	}
	return f.client, nil
}

func (f *fakeClientFactory) InstallationIDForRepo(_ context.Context, _ string) (int64, error) {
	if f.installIDErr != nil {
		return 0, f.installIDErr
	}
	if f.repoInstallationID != 0 {
		return f.repoInstallationID, nil
	}
	return 12345, nil
}

// setupGitHubServer creates an httptest server and a go-github client pointed at it.
// Uses go-github's own testing pattern: real client, fake server.
//
// A rollback command reads the PR state before it acts, so a test that does
// not register its own route for PR #1 gets an open PR. A test that registers
// the route, or needs the read to fail, keeps full control of the response.
func setupGitHubServer(t *testing.T) (*gh.Client, *http.ServeMux) {
	t.Helper()
	mux := http.NewServeMux()
	server := httptest.NewServer(defaultOpenPullRequest(mux))
	t.Cleanup(server.Close)

	client := newGitHubClient(t, gh.WithURLs(new(server.URL+"/"), nil))
	return client, mux
}

// defaultOpenPullRequest serves PR #1 of octocat/hello-world as open when the
// mux has no route for the request, and leaves every other request to the mux.
// It consults the mux instead of registering a route, so a test that registers
// its own pulls/1 handler never collides with the default.
func defaultOpenPullRequest(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/repos/octocat/hello-world/pulls/1" {
			if _, pattern := mux.Handler(r); pattern == "" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"number":1,"state":"open","merged":false}`))
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

// drainWebhookWorkOnCleanup waits for the handler's detached goSafe goroutines
// to finish before the test's fake GitHub server closes. Register it after
// setupGitHubServer: cleanups run last-in first-out, so the drain runs first.
//
// A command handler that acknowledges a delivery and finishes its work in a
// goroutine keeps running after the test that dispatched it has returned. Once
// that test's server has closed, the goroutine's comment POST dials a freed
// port, and when a later test's server has been bound to that same port the
// comment lands in the later test's channel instead of being refused.
func drainWebhookWorkOnCleanup(t *testing.T, h *Handler) {
	t.Helper()
	t.Cleanup(func() {
		// t.Context() is already cancelled when cleanup runs; detach so the
		// drain waits for its own deadline.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), durableWebhookTestDeadline)
		defer cancel()
		h.DrainInProcessWebhookWork(ctx)
		require.NoError(t, ctx.Err(), "webhook work dispatched by the test was still running when it finished")
	})
}

// prWebhookPayloadOpts configures how buildPRWebhookRequest constructs the payload.
type prWebhookPayloadOpts struct {
	action    string // "opened", "synchronize", "reopened", "closed", etc.
	repo      string
	merged    bool // for "closed": whether the PR merged or was closed without merging
	beforeSHA string
	headSHA   string
	headRef   string
	// baseRefFrom is the branch the PR was retargeted away from. Setting it
	// makes an "edited" delivery a retarget rather than a title or body edit.
	baseRefFrom string
}

type checkRunWebhookPayloadOpts struct {
	action    string
	checkName string
	headSHA   string
	pr        int
}

// buildPRWebhookRequest constructs a valid pull_request webhook POST request with HMAC signature.
func buildPRWebhookRequest(t *testing.T, opts prWebhookPayloadOpts, secret []byte) *http.Request {
	t.Helper()

	if opts.action == "" {
		opts.action = "opened"
	}
	if opts.headSHA == "" {
		opts.headSHA = "abc123"
	}
	if opts.headRef == "" {
		opts.headRef = "feature-branch"
	}
	if opts.repo == "" {
		opts.repo = "octocat/hello-world"
	}

	payload := map[string]any{
		"action": opts.action,
		"pull_request": map[string]any{
			"number": 1,
			"merged": opts.merged,
			"head": map[string]any{
				"sha": opts.headSHA,
				"ref": opts.headRef,
			},
			"user": map[string]any{
				"login": "testuser",
			},
		},
		"repository": map[string]any{
			"full_name": opts.repo,
		},
		"installation": map[string]any{
			"id": 12345,
		},
	}
	if opts.beforeSHA != "" {
		payload["before"] = opts.beforeSHA
	}
	if opts.baseRefFrom != "" {
		payload["changes"] = map[string]any{
			"base": map[string]any{
				"ref": map[string]any{"from": opts.baseRefFrom},
			},
		}
	}

	body, err := json.Marshal(payload)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-GitHub-Event", "pull_request")

	if len(secret) > 0 {
		mac := hmac.New(sha256.New, secret)
		mac.Write(body)
		sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
		req.Header.Set("X-Hub-Signature-256", sig)
	}

	return req
}

// buildCheckRunWebhookRequest constructs a valid check_run webhook POST request with HMAC signature.
func buildCheckRunWebhookRequest(t *testing.T, opts checkRunWebhookPayloadOpts, secret []byte) *http.Request {
	t.Helper()

	if opts.action == "" {
		opts.action = "rerequested"
	}
	if opts.checkName == "" {
		opts.checkName = "SchemaBot"
	}
	if opts.headSHA == "" {
		opts.headSHA = "abc123"
	}
	if opts.pr == 0 {
		opts.pr = 1
	}

	payload := map[string]any{
		"action": opts.action,
		"check_run": map[string]any{
			"id":       123,
			"name":     opts.checkName,
			"head_sha": opts.headSHA,
			"pull_requests": []map[string]any{{
				"number": opts.pr,
			}},
		},
		"repository": map[string]any{
			"full_name": "octocat/hello-world",
		},
		"installation": map[string]any{
			"id": 12345,
		},
	}

	body, err := json.Marshal(payload)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-GitHub-Event", "check_run")

	if len(secret) > 0 {
		mac := hmac.New(sha256.New, secret)
		mac.Write(body)
		sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
		req.Header.Set("X-Hub-Signature-256", sig)
	}

	return req
}

// webhookPayloadOpts configures how buildWebhookRequest constructs the payload.
type webhookPayloadOpts struct {
	comment   string
	repo      string
	userType  string // "User" or "Bot"
	userLogin string
	isPR      bool // whether the issue has a pull_request field
	// createdAt is when the comment was posted. Zero leaves the field out of
	// the payload.
	createdAt time.Time
	// commentID is the comment's GitHub ID. Zero uses 42.
	commentID int64
	// authorAssociation is the commenter's author_association. Empty uses
	// trustedCommenter.
	authorAssociation string
}

// buildWebhookRequest constructs a valid issue_comment webhook POST request with HMAC signature.
func buildWebhookRequest(t *testing.T, opts webhookPayloadOpts, secret []byte) *http.Request {
	t.Helper()

	if opts.userLogin == "" {
		opts.userLogin = "testuser"
	}
	if opts.userType == "" {
		opts.userType = "User"
	}
	if opts.repo == "" {
		opts.repo = "octocat/hello-world"
	}
	if opts.commentID == 0 {
		opts.commentID = 42
	}
	if opts.authorAssociation == "" {
		opts.authorAssociation = trustedCommenter
	}

	comment := map[string]any{
		"id":                 opts.commentID,
		"body":               opts.comment,
		"author_association": opts.authorAssociation,
		"user": map[string]any{
			"login": opts.userLogin,
			"type":  opts.userType,
		},
	}
	if !opts.createdAt.IsZero() {
		comment["created_at"] = opts.createdAt.UTC().Format(time.RFC3339)
	}
	payload := map[string]any{
		"action":  "created",
		"comment": comment,
		"repository": map[string]any{
			"full_name": opts.repo,
		},
		"installation": map[string]any{
			"id": 12345,
		},
	}

	issue := map[string]any{
		"number": 1,
	}
	if opts.isPR {
		issue["pull_request"] = map[string]any{
			"url": "https://api.github.com/repos/octocat/hello-world/pulls/1",
		}
	}
	payload["issue"] = issue

	body, err := json.Marshal(payload)
	require.NoError(t, err)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-GitHub-Event", "issue_comment")

	if len(secret) > 0 {
		mac := hmac.New(sha256.New, secret)
		mac.Write(body)
		sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
		req.Header.Set("X-Hub-Signature-256", sig)
	}

	return req
}
