package webhook

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
)

// signWebhookBody returns the GitHub-style "sha256=<hex>" signature header
// value for the given body and secret. Mirrors what GitHub computes on
// every webhook delivery so multi-App dispatch tests can simulate signed
// requests for any configured App.
func signWebhookBody(secret, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// newMultiAppTestHandler builds a Handler wired for multi-App dispatch
// with two Apps (app-a → ID 1001, app-b → ID 1002) plus a repos map that
// owns org-a/repo-x by app-a and org-b/repo-y by app-b. The returned
// secrets map is keyed by App name so callers can sign requests for a
// specific App.
func newMultiAppTestHandler(t *testing.T) (*Handler, map[string][]byte) {
	t.Helper()
	return newMultiAppTestHandlerWithLogger(t, testLogger())
}

// newMultiAppTestHandlerWithLogger is newMultiAppTestHandler with a
// caller-supplied logger, for tests that assert on emitted log records.
func newMultiAppTestHandlerWithLogger(t *testing.T, logger *slog.Logger) (*Handler, map[string][]byte) {
	t.Helper()
	secrets := map[string][]byte{
		"app-a": []byte("secret-a"),
		"app-b": []byte("secret-b"),
	}
	appByID := map[int64]string{
		1001: "app-a",
		1002: "app-b",
	}
	clients := map[string]ghclient.GitHubClientFactory{
		"app-a": &fakeClientFactory{},
		"app-b": &fakeClientFactory{},
	}
	cfg := &api.ServerConfig{
		Apps: map[string]api.GitHubAppConfig{
			"app-a": {AppID: "1001", PrivateKey: "x", WebhookSecret: "secret-a"},
			"app-b": {AppID: "1002", PrivateKey: "x", WebhookSecret: "secret-b"},
		},
		Repos: map[string]api.RepoConfig{
			"org-a/repo-x": {GitHubApp: "app-a"},
			"org-b/repo-y": {GitHubApp: "app-b"},
		},
	}
	svc := api.New(&emptyStorage{}, cfg, nil, logger)
	h := NewHandlerWithDispatch(svc, ghclient.NewClientSet(clients), secrets, appByID, logger)
	return h, secrets
}

// newPingRequest constructs a minimal signed ping webhook for the given
// App. Ping uses an empty payload so handler routing returns 200 on the
// default case after authentication succeeds — keeps the assertions
// focused on dispatch behaviour rather than handler internals.
func newPingRequest(t *testing.T, appID int64, secret []byte, repo string) *http.Request {
	t.Helper()
	body := []byte(`{"action":"","repository":{"full_name":"` + repo + `"}}`)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-GitHub-Event", "ping")
	req.Header.Set(headerHookTargetType, hookTargetTypeApp)
	if appID != 0 {
		req.Header.Set(headerHookTargetID, strFromInt(appID))
	}
	if len(secret) > 0 {
		req.Header.Set(headerSignature256, signWebhookBody(secret, body))
	}
	return req
}

func strFromInt(n int64) string {
	const digits = "0123456789"
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = digits[n%10]
		n /= 10
	}
	return string(buf[i:])
}

func TestDispatch_HeaderKeyedHMACSuccess(t *testing.T) {
	h, secrets := newMultiAppTestHandler(t)

	req := newPingRequest(t, 1001, secrets["app-a"], "org-a/repo-x")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusOK, rr.Code, "valid signature for the App that owns the repo should be accepted")
}

func TestDispatch_RejectsMissingTargetID(t *testing.T) {
	h, secrets := newMultiAppTestHandler(t)

	req := newPingRequest(t, 0, secrets["app-a"], "org-a/repo-x")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusUnauthorized, rr.Code)
}

func TestDispatch_RejectsInvalidTargetType(t *testing.T) {
	h, secrets := newMultiAppTestHandler(t)

	req := newPingRequest(t, 1001, secrets["app-a"], "org-a/repo-x")
	req.Header.Set(headerHookTargetType, "user")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusUnauthorized, rr.Code)
}

func TestDispatch_RejectsUnknownAppID(t *testing.T) {
	h, secrets := newMultiAppTestHandler(t)

	// 9999 is not in webhookAppByID — must fail closed before HMAC.
	req := newPingRequest(t, 9999, secrets["app-a"], "org-a/repo-x")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusUnauthorized, rr.Code)
}

func TestDispatch_RejectsInvalidSignatureForKnownApp(t *testing.T) {
	h, _ := newMultiAppTestHandler(t)

	// Use the wrong App's secret to sign the body for App A.
	req := newPingRequest(t, 1001, []byte("wrong-secret"), "org-a/repo-x")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusUnauthorized, rr.Code)
}

func TestDispatch_RejectsAppRepoMismatch(t *testing.T) {
	h, secrets := newMultiAppTestHandler(t)

	// App-A signs a delivery for a repo owned by App-B. HMAC succeeds
	// against App-A's secret but the App-mismatch check must fail closed.
	req := newPingRequest(t, 1001, secrets["app-a"], "org-b/repo-y")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusUnauthorized, rr.Code)
}

func TestDispatch_RejectsUnknownRepoInMultiAppMode(t *testing.T) {
	h, secrets := newMultiAppTestHandler(t)

	// A valid signature from App-A for a repo that isn't declared in
	// the repos map must still be rejected — in multi-App mode every
	// webhook must be attributable to a configured repo.
	req := newPingRequest(t, 1001, secrets["app-a"], "unknown-org/unknown-repo")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusUnauthorized, rr.Code)
}

// TestDispatch_OwnershipRejectionSeverity exercises the two causes behind an
// ownership rejection. A delivery for a repo with no config entry at all is
// routine traffic from an unmanaged repository (a shared App forwards
// deliveries for every repo it is installed on) and logs at debug so it never
// floods the warn stream; a delivery signed by the wrong App for a declared
// repo is config drift or a hostile install and logs at warn. Both fail
// closed with the same rejection either way, and both are counted on
// schemabot.webhook.events_total under their own status — the unmanaged one
// without a repository attribute, since unmanaged repo names are unbounded and
// a nonzero app_repo_mismatch must stay an actionable drift signal.
func TestDispatch_OwnershipRejectionSeverity(t *testing.T) {
	scenarios := []struct {
		name           string
		repo           string
		wantLevel      slog.Level
		wantStatus     string
		wantMetricRepo string
	}{
		{
			name:       "unmanaged repo logs at debug and drops the repository attribute",
			repo:       "unknown-org/unknown-repo",
			wantLevel:  slog.LevelDebug,
			wantStatus: "repo_not_configured",
		},
		{
			name:           "declared repo signed by wrong App logs at warn and keeps the repository attribute",
			repo:           "org-b/repo-y",
			wantLevel:      slog.LevelWarn,
			wantStatus:     "app_repo_mismatch",
			wantMetricRepo: "org-b/repo-y",
		},
	}
	for _, tc := range scenarios {
		t.Run(tc.name, func(t *testing.T) {
			reader := newDispatchMetricsReader(t)
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			h, secrets := newMultiAppTestHandlerWithLogger(t, logger)

			req := newPingRequest(t, 1001, secrets["app-a"], tc.repo)
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			require.Equal(t, http.StatusUnauthorized, rr.Code)

			record := findLogRecord(t, logs.Bytes(), "webhook rejected: signing App does not own repo")
			assert.Equal(t, tc.wantLevel.String(), record["level"])
			assert.Equal(t, tc.repo, record["repo"], "the log record must carry the rejected repo for triage")
			assert.Equal(t, "app-a", record["app_name"])

			points := collectCounterPoints(t, reader, "schemabot.webhook.events_total")
			require.Len(t, points, 1, "the rejection must record exactly one webhook event")
			assert.Equal(t, int64(1), points[0].Value)
			assertStringAttr(t, points[0].Attributes, "status", tc.wantStatus)
			assertStringAttr(t, points[0].Attributes, "app_name", "app-a")
			assertStringAttr(t, points[0].Attributes, "event_type", "ping")
			repository, hasRepository := points[0].Attributes.Value(attribute.Key("repository"))
			if tc.wantMetricRepo == "" {
				assert.False(t, hasRepository,
					"unmanaged repo names are unbounded, so the repository attribute must be omitted")
				return
			}
			require.True(t, hasRepository, "a declared repo must be attributed so drift is actionable")
			assert.Equal(t, tc.wantMetricRepo, repository.AsString())
		})
	}
}

// findLogRecord parses JSON-encoded slog output and returns the first record
// with the given message, failing the test when none matches.
func findLogRecord(t *testing.T, logs []byte, msg string) map[string]any {
	t.Helper()
	for line := range strings.Lines(string(logs)) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record), "log output must be one JSON record per line: %s", line)
		if record["msg"] == msg {
			return record
		}
	}
	require.FailNow(t, fmt.Sprintf("no log record with message %q in:\n%s", msg, logs))
	return nil
}

func TestDispatch_LegacySingleAppStillWorks(t *testing.T) {
	// Legacy NewHandler (no webhookAppByID) should accept a signed
	// request without requiring any App-ID header — full back-compat.
	secret := []byte("legacy-secret")
	cfg := &api.ServerConfig{} // no Apps
	svc := api.New(&emptyStorage{}, cfg, nil, testLogger())
	h := NewHandler(svc, &fakeClientFactory{}, secret, testLogger())

	body := []byte(`{"action":"","repository":{"full_name":"some/repo"}}`)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-GitHub-Event", "ping")
	req.Header.Set(headerSignature256, signWebhookBody(secret, body))

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusOK, rr.Code)
}

// TestServeHTTP_SingleAppEventsKeepUnmanagedRepoNamesOff covers a single-App
// deployment, where no apps are configured and so the signing-App ownership
// check lets every repository through. A delivery from a repository missing
// from repos: is still counted on schemabot.webhook.events_total under its
// usual status, but without a repository attribute, because any repository
// that installs the App can deliver and its name would add a series. A
// managed repository keeps its name on the series.
func TestServeHTTP_SingleAppEventsKeepUnmanagedRepoNamesOff(t *testing.T) {
	const (
		managedRepo   = "org/allowed-repo"
		unmanagedRepo = "octocat/hello-world"
	)
	planComment := func(repo, body string) []byte {
		return []byte(`{"action":"created","issue":{"number":7,"pull_request":{"url":"x"}},` +
			`"comment":{"id":1,"body":"` + body + `","user":{"login":"octocat","type":"User"}},` +
			`"repository":{"full_name":"` + repo + `"},"installation":{"id":42}}`)
	}
	ping := func(repo string) []byte {
		return []byte(`{"repository":{"full_name":"` + repo + `"}}`)
	}
	scenarios := []struct {
		name           string
		eventType      string
		body           []byte
		wantMessage    string
		wantStatus     string
		wantMetricRepo string
	}{
		{
			name:        "plan command from an unmanaged repository",
			eventType:   "issue_comment",
			body:        planComment(unmanagedRepo, "schemabot plan"),
			wantMessage: "repository not registered",
			wantStatus:  "processed",
		},
		{
			name:        "unsupported event from an unmanaged repository",
			eventType:   "ping",
			body:        ping(unmanagedRepo),
			wantMessage: "event type 'ping' ignored",
			wantStatus:  "ignored",
		},
		{
			name:           "non-command comment from a managed repository",
			eventType:      "issue_comment",
			body:           planComment(managedRepo, "looks good"),
			wantMessage:    "no SchemaBot command found",
			wantStatus:     "processed",
			wantMetricRepo: managedRepo,
		},
		{
			name:           "unsupported event from a managed repository",
			eventType:      "ping",
			body:           ping(managedRepo),
			wantMessage:    "event type 'ping' ignored",
			wantStatus:     "ignored",
			wantMetricRepo: managedRepo,
		},
	}
	for _, tc := range scenarios {
		t.Run(tc.name, func(t *testing.T) {
			reader := newDispatchMetricsReader(t)
			secret := []byte("single-app-secret")
			cfg := &api.ServerConfig{Repos: map[string]api.RepoConfig{managedRepo: {}}}
			svc := api.New(&emptyStorage{}, cfg, nil, testLogger())
			h := NewHandler(svc, &fakeClientFactory{}, secret, testLogger())

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", bytes.NewReader(tc.body))
			req.Header.Set("X-GitHub-Event", tc.eventType)
			req.Header.Set(headerSignature256, signWebhookBody(secret, tc.body))
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), tc.wantMessage, "the delivery must take the handler path this case is about")

			points := collectCounterPoints(t, reader, "schemabot.webhook.events_total")
			require.Len(t, points, 1, "the delivery must record exactly one webhook event")
			assertStringAttr(t, points[0].Attributes, "status", tc.wantStatus)
			assertStringAttr(t, points[0].Attributes, "event_type", tc.eventType)
			repository, hasRepository := points[0].Attributes.Value(attribute.Key("repository"))
			if tc.wantMetricRepo == "" {
				assert.False(t, hasRepository,
					"an unmanaged repository's name must not become an attribute value, got %q", repository.AsString())
				return
			}
			require.True(t, hasRepository, "a managed repository keeps its name on the series")
			assert.Equal(t, tc.wantMetricRepo, repository.AsString())
		})
	}
}

func TestFactoryForRepo_MultiAppResolution(t *testing.T) {
	h, _ := newMultiAppTestHandler(t)

	// app-a owns org-a/repo-x — factoryForRepo must resolve to app-a's
	// factory (not the default name).
	got, err := h.factoryForRepo("org-a/repo-x")
	require.NoError(t, err)
	assert.NotNil(t, got)

	// Unknown repo in multi-App mode must fail closed.
	_, err = h.factoryForRepo("unknown/repo")
	require.Error(t, err)
}

// A request whose signature does not verify chose its own event header, so the
// rejection counts it under "unknown" rather than under the value it sent, and
// the rejection log keeps only the start of a long header.
func TestDispatch_UnsignedRequestEventHeaderIsFolded(t *testing.T) {
	reader := newDispatchMetricsReader(t)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h, _ := newMultiAppTestHandlerWithLogger(t, logger)

	madeUpEvent := strings.Repeat("événement_", 20)
	req := newPingRequest(t, 1001, []byte("not-the-secret"), "org-a/repo-x")
	req.Header.Set("X-GitHub-Event", madeUpEvent)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusUnauthorized, rr.Code)

	points := collectCounterPoints(t, reader, "schemabot.webhook.events_total")
	require.Len(t, points, 1, "the rejection must record exactly one webhook event")
	assertStringAttr(t, points[0].Attributes, "event_type", metrics.UnknownWebhookLabel)

	record := findLogRecord(t, logs.Bytes(), "webhook rejected")
	assert.Equal(t, longHeaderAsLogged(madeUpEvent), record["event"])
}

// GitHub signs the body but not the headers, so a delivery whose signature
// verifies can still carry any event or delivery header. The log keeps only
// the start of each.
func TestDispatch_VerifiedRequestLogsKeepOnlyTheStartOfLongHeaders(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h, secrets := newMultiAppTestHandlerWithLogger(t, logger)

	longEvent := strings.Repeat("événement_", 20)
	longDelivery := strings.Repeat("livraison-", 20)
	req := newPingRequest(t, 1001, secrets["app-a"], "org-a/repo-x")
	req.Header.Set("X-GitHub-Event", longEvent)
	req.Header.Set(headerDeliveryID, longDelivery)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	record := findLogRecord(t, logs.Bytes(), "webhook ignored")
	assert.Equal(t, longHeaderAsLogged(longEvent), record["event"])
	assert.Equal(t, longHeaderAsLogged(longDelivery), record["delivery_id"])
	assert.NotContains(t, rr.Body.String(), longEvent)
}

// longHeaderAsLogged is how a log shows a header longer than
// maxUnverifiedHeaderLogRunes: cut between runes, with an ellipsis.
func longHeaderAsLogged(header string) string {
	return string([]rune(header)[:maxUnverifiedHeaderLogRunes-1]) + "…"
}

// A request turned away before its signature is checked, because its body is
// too large or could not be read, logs only the start of its long headers.
func TestDispatch_RejectedBodyLogsKeepOnlyTheStartOfLongHeaders(t *testing.T) {
	longEvent := strings.Repeat("événement_", 20)
	longDelivery := strings.Repeat("livraison-", 20)
	tests := []struct {
		name     string
		body     io.Reader
		wantCode int
		wantLog  string
	}{
		{
			name:     "body too large",
			body:     bytes.NewReader(make([]byte, maxWebhookBodyBytes+1)),
			wantCode: http.StatusRequestEntityTooLarge,
			wantLog:  "webhook rejected: request body too large",
		},
		{
			name:     "body read failure",
			body:     iotest.ErrReader(errors.New("connection reset")),
			wantCode: http.StatusBadRequest,
			wantLog:  "webhook rejected: failed to read request body",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			h, _ := newMultiAppTestHandlerWithLogger(t, logger)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", tt.body)
			req.Header.Set("X-GitHub-Event", longEvent)
			req.Header.Set(headerDeliveryID, longDelivery)
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			require.Equal(t, tt.wantCode, rr.Code)

			record := findLogRecord(t, logs.Bytes(), tt.wantLog)
			assert.Equal(t, longHeaderAsLogged(longEvent), record["event"])
			assert.Equal(t, longHeaderAsLogged(longDelivery), record["delivery_id"])
		})
	}
}
