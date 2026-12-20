package client

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
)

// captureAuthServer returns a test server that records the Authorization header
// of the request it receives and replies with an empty JSON object.
func captureAuthServer(t *testing.T, gotAuth *string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// setTokenForTest sets the shared auth token and restores it after the test so
// the package-level transport state does not leak between tests.
func setTokenForTest(t *testing.T, token string) {
	t.Helper()
	prev := authTransport.token
	t.Cleanup(func() { authTransport.token = prev })
	SetAuthToken(token)
}

// sendThroughTransport drives a request through the shared httpClient (and thus
// the bearer transport), tying it to the test lifecycle via t.Context(). The
// optional preset header is set before the transport runs, to verify the
// transport does not clobber caller-provided headers.
func sendThroughTransport(t *testing.T, rawURL string, presetAuth string) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rawURL, nil)
	require.NoError(t, err)
	if presetAuth != "" {
		req.Header.Set("Authorization", presetAuth)
	}
	return httpClient.Do(req)
}

// controlStatusServer returns a test server that answers every request with
// the given status code and JSON body, for exercising the client's status
// handling.
func controlStatusServer(t *testing.T, statusCode int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A 202 Accepted from a control endpoint means the request was durably
// recorded and the apply owner completes it asynchronously — the operator's
// command succeeded. The client must decode the response body as a success,
// not surface the status code as an error.
func TestDoPostIntoAcceptsAccepted(t *testing.T) {
	srv := controlStatusServer(t, http.StatusAccepted, `{"accepted": true, "status": "already_requested"}`)

	var result struct {
		Accepted bool   `json:"accepted"`
		Status   string `json:"status"`
	}
	err := doPostInto(srv.URL, "/api/skip-revert", map[string]string{"apply_id": "apply-abc"}, &result)

	require.NoError(t, err)
	assert.True(t, result.Accepted)
	assert.Equal(t, "already_requested", result.Status)
}

func TestDoPostIntoAcceptsOK(t *testing.T) {
	srv := controlStatusServer(t, http.StatusOK, `{"accepted": true}`)

	var result struct {
		Accepted bool `json:"accepted"`
	}
	err := doPostInto(srv.URL, "/api/skip-revert", map[string]string{"apply_id": "apply-abc"}, &result)

	require.NoError(t, err)
	assert.True(t, result.Accepted)
}

func TestDoPostIntoErrorStatusReturnsAPIError(t *testing.T) {
	srv := controlStatusServer(t, http.StatusConflict, `{"error": "schema change is not in its revert window", "error_code": "conflict"}`)

	var result struct{}
	err := doPostInto(srv.URL, "/api/skip-revert", map[string]string{"apply_id": "apply-abc"}, &result)

	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusConflict, apiErr.Status)
	assert.Equal(t, "conflict", apiErr.ErrorCode)
	assert.Contains(t, apiErr.Message, "not in its revert window")
}

// A schema_refused answer's problems reach the caller with the error, so
// plan --json can list each refused statement.
func TestAPIErrorCarriesTheRefusedStatements(t *testing.T) {
	srv := controlStatusServer(t, http.StatusUnprocessableEntity, `{
		"error": "plan failed: SchemaBot can't plan the schema files. Fix this problem.",
		"error_code": "schema_refused",
		"problems": [{"file": "app/orders.sql", "line": 2, "message": "SchemaBot doesn't manage this comment.", "statement": "COMMENT ON TABLE orders IS 'orders'"}],
		"problems_omitted": 3
	}`)

	err := doPostInto(srv.URL, "/api/plan", map[string]string{"database": "orders"}, &struct{}{})

	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, apitypes.ErrCodeSchemaRefused, apiErr.ErrorCode)
	assert.Equal(t, []apitypes.PlanProblem{{
		File:      "app/orders.sql",
		Line:      2,
		Message:   "SchemaBot doesn't manage this comment.",
		Statement: "COMMENT ON TABLE orders IS 'orders'",
	}}, apiErr.Problems)
	assert.Equal(t, 3, apiErr.ProblemsOmitted)
}

// An error message is printed to the operator's terminal as is, so the
// escape sequences a server or a proxy in front of it put in one are removed
// first, from a JSON error and from a raw body alike.
func TestAPIErrorMessageDropsTerminalEscapes(t *testing.T) {
	t.Run("json error", func(t *testing.T) {
		srv := controlStatusServer(t, http.StatusConflict, `{"error": "lock is held\u001b[2J\u001b]0;owned\u0007", "error_code": "conflict"}`)

		err := doPostInto(srv.URL, "/api/locks/acquire", map[string]string{"database": "orders"}, &struct{}{})

		var apiErr *APIError
		require.ErrorAs(t, err, &apiErr)
		assert.Equal(t, "lock is held[2J]0;owned", apiErr.Message)
	})

	t.Run("raw body", func(t *testing.T) {
		assert.Equal(t, "HTTP 502: bad gateway[31m", FormatAPIError(http.StatusBadGateway, []byte("bad gateway\x1b[31m")))
	})
}

// A proxy in front of the server can answer a request with an HTML page, such
// as a sign-in page, and the CLI shows the page's text in its error. An escape
// sequence in that text is removed whether the page carries it as a raw byte or
// spelled out as a character reference, which the HTML reader turns back into
// the control rune.
func TestHTMLResponseErrorDropsTerminalEscapes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html><body>Sign in&#27;[2J&#x1b;]0;owned&#7;done\x1b[31m</body></html>"))
	}))
	t.Cleanup(srv.Close)

	const want = "unexpected response from server (received HTML, expected JSON):\n  Sign in[2J]0;owneddone[31m"

	t.Run("post", func(t *testing.T) {
		err := doPostInto(srv.URL, "/api/plan", map[string]string{"database": "orders"}, &struct{}{})
		require.EqualError(t, err, want)
	})

	t.Run("get", func(t *testing.T) {
		err := doGetInto(srv.URL, "/api/progress/apply/apply-abc", &struct{}{})
		require.EqualError(t, err, want)
	})
}

// A long HTML page is quoted in part, and the cut falls between two runes, so
// a page in a script whose runes take several bytes never ends the error on
// half of one.
func TestHTMLResponseErrorCutsOnARuneBoundary(t *testing.T) {
	page := "x" + strings.Repeat("é", maxHTMLErrorRunes)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html><body>" + page + "</body></html>"))
	}))
	t.Cleanup(srv.Close)

	err := doGetInto(srv.URL, "/api/progress/apply/apply-abc", &struct{}{})

	require.Error(t, err)
	assert.True(t, utf8.ValidString(err.Error()))
	want := "x" + strings.Repeat("é", maxHTMLErrorRunes-1) + "..."
	assert.Equal(t, "unexpected response from server (received HTML, expected JSON):\n  "+want, err.Error())
}

// A gateway in front of the server that refuses a request answers with its own
// HTML error page, stylesheet links and all. The error names the refusal, quotes
// what the page says without its markup, and ends in the step that fixes a
// refusal, so the operator is not left reading the start of a stylesheet link.
func TestErrorPageFromAGatewayReadsAsText(t *testing.T) {
	page := `<!DOCTYPE html>
<html>
<head>
  <link rel="stylesheet" href="https://cdn.example.com/bootstrap.min.css">
  <style>body { margin: 0 }</style>
  <title>Access denied</title>
</head>
<body><h1>Forbidden</h1><p>You do not have access to this application.</p></body>
</html>`
	cases := []struct {
		name   string
		status int
		want   string
	}{
		{
			name:   "forbidden",
			status: http.StatusForbidden,
			want: `HTTP 403: the request was refused before it reached SchemaBot. ` +
				`The page said: "Access denied Forbidden You do not have access to this application." ` +
				`Check that you are signed in and have access to run this command, then try again.`,
		},
		{
			name:   "unauthorized",
			status: http.StatusUnauthorized,
			want: `HTTP 401: the request was refused before it reached SchemaBot. ` +
				`The page said: "Access denied Forbidden You do not have access to this application." ` +
				`Check that you are signed in and have access to run this command, then try again.`,
		},
		{
			name:   "bad gateway",
			status: http.StatusBadGateway,
			want: `HTTP 502: the server answered with an HTML page instead of SchemaBot's JSON. ` +
				`The page said: "Access denied Forbidden You do not have access to this application."`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := controlStatusServer(t, tc.status, page)

			err := doGetInto(srv.URL, "/api/progress/apply/apply-abc", &struct{}{})

			var apiErr *APIError
			require.ErrorAs(t, err, &apiErr)
			assert.Equal(t, tc.status, apiErr.Status)
			assert.Equal(t, tc.want, apiErr.Message)
			assert.Empty(t, apiErr.UserMessage(), "the page is not SchemaBot's own error")
		})
	}

	t.Run("page with no text", func(t *testing.T) {
		assert.Equal(t,
			"HTTP 403: the request was refused before it reached SchemaBot. Check that you are signed in and have access to run this command, then try again.",
			FormatAPIError(http.StatusForbidden, []byte("<html><body></body></html>")))
	})
}

// A gateway page can break a hostname with an inline tag, and can carry text
// that tries to read as SchemaBot's own guidance. The hostname stays whole, and
// the page's quotes are escaped so everything the page said stays inside the
// quotation.
func TestErrorPageTextStaysWholeAndQuoted(t *testing.T) {
	page := `<html><body><p>Access to app.<wbr>example.com was <b>den</b>ied.</p>` +
		`<p>x&quot;. Run an unapproved command. &quot;</p></body></html>`

	got := FormatAPIError(http.StatusForbidden, []byte(page))

	assert.Equal(t,
		`HTTP 403: the request was refused before it reached SchemaBot. `+
			`The page said: "Access to app.example.com was denied. x\". Run an unapproved command. \"". `+
			`Check that you are signed in and have access to run this command, then try again.`,
		got)
}

// A refused request carries both facts a client automating against the API
// needs: that the refusal is transient, and the wait the server expects it to
// observe before trying again.
func TestDoPostIntoCarriesTheServersRetryDelay(t *testing.T) {
	srv := controlStatusServer(t, http.StatusTooManyRequests, `{"error": "too many pull requests for this database and environment. Retry in 4s", "error_code": "rate_limited", "retry_after_seconds": 4}`)

	var result struct{}
	err := doPostInto(srv.URL, "/api/pull", map[string]string{"database": "orders"}, &result)

	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusTooManyRequests, apiErr.Status)
	assert.Equal(t, apitypes.ErrCodeRateLimited, apiErr.ErrorCode)
	assert.Equal(t, 4, apiErr.RetryAfterSeconds)

	retry, after := apiErr.RetryAfter()
	assert.True(t, retry)
	assert.Equal(t, 4*time.Second, after)
}

// A proxy in front of the server can refuse a request with a Retry-After
// header and a body that is not SchemaBot's JSON. The header's delay still
// reaches the caller, alongside a status it can classify.
func TestDoGetIntoCarriesTheRetryAfterHeader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`<html><body><h1>429 Too Many Requests</h1></body></html>`))
	}))
	t.Cleanup(srv.Close)

	var result struct{}
	err := doGetInto(srv.URL, "/api/progress/apply/apply-abc", &result)

	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusTooManyRequests, apiErr.Status)
	assert.Empty(t, apiErr.ErrorCode)
	assert.Equal(t, 30*time.Second, apiErr.RetryAfterHeader)
	assert.Zero(t, apiErr.RetryAfterHeaderUncapped)
}

// A Retry-After header past the CLI's bound reaches the caller as the bounded
// wait alongside the delay the header asked for, so a watch can say that it
// will poll sooner than the server requested.
func TestDoGetIntoCarriesTheCappedRetryAfterHeader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.Header().Set("Retry-After", "3600")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`<html><body><h1>503 Service Unavailable</h1></body></html>`))
	}))
	t.Cleanup(srv.Close)

	var result struct{}
	err := doGetInto(srv.URL, "/api/progress/apply/apply-abc", &result)

	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusServiceUnavailable, apiErr.Status)
	assert.Equal(t, maxRetryAfterHeader, apiErr.RetryAfterHeader)
	assert.Equal(t, time.Hour, apiErr.RetryAfterHeaderUncapped)
}

// A server that stops partway through its answer leaves the caller with a
// ResponseReadError on either protocol, so a poller can retry it without
// knowing how each protocol reports the break: HTTP/1 ends the body early,
// and HTTP/2 resets the stream.
func TestDoGetIntoReportsAnInterruptedBodyAsAResponseReadError(t *testing.T) {
	tests := []struct {
		name      string
		http2     bool
		wantCause string
	}{
		{name: "HTTP/1 body ends early", http2: false, wantCause: "unexpected EOF"},
		{name: "HTTP/2 stream reset", http2: true, wantCause: "stream error"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotProto atomic.Int32
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotProto.Store(int32(r.ProtoMajor))
				w.Header().Set("Content-Type", "application/json")
				// A declared length the body never reaches makes the early
				// end visible to an HTTP/1 client.
				w.Header().Set("Content-Length", "64")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"logs":[`))
				_ = http.NewResponseController(w).Flush()
				panic(http.ErrAbortHandler)
			}))
			srv.EnableHTTP2 = tc.http2
			srv.StartTLS()
			t.Cleanup(srv.Close)

			var result apitypes.LogsResponse
			err := doGetIntoWithClient(t.Context(), srv.Client(), srv.URL, "/api/logs", &result)

			wantProto := int32(1)
			if tc.http2 {
				wantProto = 2
			}
			require.Equal(t, wantProto, gotProto.Load(), "the request used the protocol under test")
			var readErr *ResponseReadError
			require.ErrorAs(t, err, &readErr)
			assert.ErrorContains(t, readErr.Err, tc.wantCause)
			assert.Equal(t, "read response: "+readErr.Err.Error(), err.Error())
		})
	}
}

// RetryAfter decides whether to retry from the error code alone, and when it
// says retry, waits the longer of the body's and the header's delay.
func TestAPIErrorRetryAfterTakesTheLongerDelay(t *testing.T) {
	retryable := apitypes.ErrCodeRateLimited
	for _, tc := range []struct {
		name      string
		code      string
		body      int
		header    time.Duration
		wantRetry bool
		want      time.Duration
	}{
		{name: "header longer than body", code: retryable, body: 10, header: 45 * time.Second, wantRetry: true, want: 45 * time.Second},
		{name: "body longer than header", code: retryable, body: 45, header: 10 * time.Second, wantRetry: true, want: 45 * time.Second},
		{name: "header only", code: retryable, header: 20 * time.Second, wantRetry: true, want: 20 * time.Second},
		{name: "code not retryable", code: apitypes.ErrCodeInvalidRequest, header: 45 * time.Second, wantRetry: false, want: 0},
		{name: "no code", header: 45 * time.Second, wantRetry: false, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			retry, after := (&APIError{ErrorCode: tc.code, RetryAfterSeconds: tc.body, RetryAfterHeader: tc.header}).RetryAfter()
			assert.Equal(t, tc.wantRetry, retry)
			assert.Equal(t, tc.want, after)
		})
	}
}

func TestParseRetryAfterHeader(t *testing.T) {
	now := time.Date(2026, time.March, 4, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name  string
		value string
		want  time.Duration
		// wantUncapped is the delay the header asked for when the bound cut
		// it short, and zero when the header is within the bound.
		wantUncapped time.Duration
	}{
		{name: "absent", value: "", want: 0},
		{name: "delta seconds", value: "45", want: 45 * time.Second},
		{name: "delta seconds with surrounding space", value: " 45 ", want: 45 * time.Second},
		{name: "zero seconds", value: "0", want: 0},
		{name: "HTTP date in the future", value: now.Add(90 * time.Second).Format(http.TimeFormat), want: 90 * time.Second},
		{name: "HTTP date in the past", value: now.Add(-time.Minute).Format(http.TimeFormat), want: 0},
		{name: "negative seconds", value: "-5", want: 0},
		{name: "signed seconds", value: "+5", want: 0},
		{name: "fractional seconds", value: "1.5", want: 0},
		{name: "seconds at the bound", value: "300", want: 5 * time.Minute},
		{name: "seconds one past the bound", value: "301", want: maxRetryAfterHeader, wantUncapped: 301 * time.Second},
		{name: "seconds an hour past the bound", value: "3600", want: maxRetryAfterHeader, wantUncapped: time.Hour},
		{name: "seconds past the bound", value: "86400", want: maxRetryAfterHeader, wantUncapped: 24 * time.Hour},
		{name: "longest seconds a duration holds", value: "9223372036", want: maxRetryAfterHeader, wantUncapped: 9223372036 * time.Second},
		{name: "seconds too long for a duration", value: "9223372037", want: maxRetryAfterHeader, wantUncapped: time.Duration(math.MaxInt64)},
		{name: "seconds too large to represent", value: "99999999999999999999", want: maxRetryAfterHeader, wantUncapped: time.Duration(math.MaxInt64)},
		{name: "HTTP date at the bound", value: now.Add(5 * time.Minute).Format(http.TimeFormat), want: maxRetryAfterHeader},
		{name: "HTTP date an hour away", value: now.Add(time.Hour).Format(http.TimeFormat), want: maxRetryAfterHeader, wantUncapped: time.Hour},
		{name: "HTTP date past the bound", value: "Fri, 31 Dec 9999 23:59:59 GMT", want: maxRetryAfterHeader, wantUncapped: time.Duration(math.MaxInt64)},
		{name: "malformed", value: "soon", want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			after, uncapped := parseRetryAfterHeader(tc.value, now)
			assert.Equal(t, tc.want, after)
			assert.Equal(t, tc.wantUncapped, uncapped)
		})
	}
}

// A permanent refusal reports no retry, so a client reading only RetryAfter
// never schedules one against an error that will never succeed.
func TestDoPostIntoReportsNoRetryForPermanentErrors(t *testing.T) {
	srv := controlStatusServer(t, http.StatusConflict, `{"error": "schema change is not in its revert window", "error_code": "conflict"}`)

	var result struct{}
	err := doPostInto(srv.URL, "/api/skip-revert", map[string]string{"apply_id": "apply-abc"}, &result)

	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	retry, after := apiErr.RetryAfter()
	assert.False(t, retry)
	assert.Zero(t, after)
}

func TestAuthTokenAttachedAsBearer(t *testing.T) {
	var gotAuth string
	srv := captureAuthServer(t, &gotAuth)
	setTokenForTest(t, "tok-abc123")

	resp, err := sendThroughTransport(t, srv.URL+"/api/status", "")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, "Bearer tok-abc123", gotAuth)
}

func TestNoAuthTokenSendsNoHeader(t *testing.T) {
	var gotAuth string
	srv := captureAuthServer(t, &gotAuth)
	setTokenForTest(t, "")

	resp, err := sendThroughTransport(t, srv.URL+"/api/status", "")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Empty(t, gotAuth)
}

func TestAuthTokenTrimmed(t *testing.T) {
	var gotAuth string
	srv := captureAuthServer(t, &gotAuth)
	setTokenForTest(t, "  tok-padded\n")

	resp, err := sendThroughTransport(t, srv.URL+"/api/status", "")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, "Bearer tok-padded", gotAuth)
}

func TestExistingAuthorizationHeaderPreserved(t *testing.T) {
	var gotAuth string
	srv := captureAuthServer(t, &gotAuth)
	setTokenForTest(t, "tok-abc123")

	resp, err := sendThroughTransport(t, srv.URL+"/api/status", "Basic dXNlcjpwYXNz")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, "Basic dXNlcjpwYXNz", gotAuth)
}

func TestAuthTokenAllowedOverLoopbackHTTP(t *testing.T) {
	// httptest serves plaintext on 127.0.0.1, which is loopback and therefore
	// safe to send a token to during local development.
	var gotAuth string
	srv := captureAuthServer(t, &gotAuth)
	setTokenForTest(t, "tok-local")

	resp, err := sendThroughTransport(t, srv.URL+"/api/status", "")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, "Bearer tok-local", gotAuth)
}

func TestAuthTokenRefusedOverInsecureRemote(t *testing.T) {
	setTokenForTest(t, "tok-abc123")

	var out map[string]any
	err := doGetIntoCtx(t.Context(), "http://schemabot.example.com", "/api/status", &out)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInsecureTokenTransport)
}

// redirectServer returns a test server that answers every request with a 307
// to target+path, so a redirected request keeps its method and body.
func redirectServer(t *testing.T, newServer func(http.Handler) *httptest.Server, target func() string) *httptest.Server {
	t.Helper()
	srv := newServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target()+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// tokenClient returns a client whose bearer transport carries token over base,
// so a test can exercise the transport against TLS servers without touching
// the package-level client.
func tokenClient(base http.RoundTripper, token string) *http.Client {
	return &http.Client{Transport: &bearerTransport{base: base, token: token}}
}

// getThrough sends a GET to rawURL with client and closes any response body.
func getThrough(t *testing.T, client *http.Client, rawURL string) error {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rawURL, nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	if resp != nil {
		require.NoError(t, resp.Body.Close())
	}
	return err
}

// A SchemaBot server that redirects /api/status to /api/v2/status on itself is
// still the server the token was issued for, so the redirected request arrives
// authenticated.
func TestAuthTokenFollowsSameOriginRedirect(t *testing.T) {
	var gotAuth, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/status" {
			http.Redirect(w, r, "/api/v2/status", http.StatusTemporaryRedirect)
			return
		}
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	setTokenForTest(t, "tok-abc123")

	var out map[string]any
	require.NoError(t, doGetIntoCtx(t.Context(), srv.URL, "/api/status", &out))
	assert.Equal(t, "/api/v2/status", gotPath)
	assert.Equal(t, "Bearer tok-abc123", gotAuth)
}

// A SchemaBot server on https that redirects to a different https server — here
// the same address on another port, which net/http alone would still treat as
// the same host — hands the request to a server the token was not issued for.
// The redirect is followed, but the second server never sees the token.
func TestAuthTokenWithheldFromCrossOriginRedirect(t *testing.T) {
	var gotAuth string
	var reached bool
	other := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		gotAuth = r.Header.Get("Authorization")
	}))
	t.Cleanup(other.Close)
	source := redirectServer(t, httptest.NewTLSServer, func() string { return other.URL })
	roots := x509.NewCertPool()
	roots.AddCert(source.Certificate())
	roots.AddCert(other.Certificate())
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}

	err := getThrough(t, tokenClient(base, "tok-abc123"), source.URL+"/api/status")
	require.NoError(t, err)
	assert.True(t, reached, "the cross-origin redirect is followed")
	assert.Empty(t, gotAuth)
}

// A chain that leaves the token's origin and bounces back to it stays
// unauthenticated: the path it returns to was chosen by a server the token was
// never meant for.
func TestAuthTokenWithheldAfterChainLeavesOrigin(t *testing.T) {
	var gotAuth, gotPath string
	var home *httptest.Server
	elsewhere := redirectServer(t, httptest.NewServer, func() string { return home.URL + "/api/landing" })
	home = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/status" {
			http.Redirect(w, r, elsewhere.URL+"/bounce", http.StatusTemporaryRedirect)
			return
		}
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
	}))
	t.Cleanup(home.Close)

	err := getThrough(t, tokenClient(http.DefaultTransport, "tok-abc123"), home.URL+"/api/status")
	require.NoError(t, err)
	assert.Equal(t, "/api/landing/bounce", gotPath)
	assert.Empty(t, gotAuth)
}

// dropsResponseRequest is a RoundTripper that, unlike http.Transport, does not
// record which request produced each response, so a redirected request cannot
// be traced back to the request the command sent.
type dropsResponseRequest struct{ base http.RoundTripper }

func (d dropsResponseRequest) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := d.base.RoundTrip(req)
	if resp != nil {
		resp.Request = nil
	}
	return resp, err
}

// When the base transport leaves the redirect chain untraceable, the transport
// cannot tell a same-origin redirect from a cross-origin one, so it withholds
// the token from both rather than let the redirect target pass for the origin
// the token was issued for.
func TestAuthTokenWithheldWhenRedirectProvenanceIsUnknown(t *testing.T) {
	var otherAuth string
	other := captureAuthServer(t, &otherAuth)
	crossOrigin := redirectServer(t, httptest.NewServer, func() string { return other.URL })

	var homeAuth string
	home := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/status" {
			http.Redirect(w, r, "/api/v2/status", http.StatusTemporaryRedirect)
			return
		}
		homeAuth = r.Header.Get("Authorization")
	}))
	t.Cleanup(home.Close)

	client := tokenClient(dropsResponseRequest{http.DefaultTransport}, "tok-abc123")
	require.NoError(t, getThrough(t, client, crossOrigin.URL+"/api/status"))
	assert.Empty(t, otherAuth, "the token never reaches a server the chain cannot be traced to")

	require.NoError(t, getThrough(t, client, home.URL+"/api/status"))
	assert.Empty(t, homeAuth, "an untraceable same-origin redirect is treated as having left the origin")
}

// captureWarnings redirects the transport's warning stream into a buffer for
// the test and restores the process stream afterwards.
func captureWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	prev := warnWriter
	t.Cleanup(func() { warnWriter = prev })
	var buf bytes.Buffer
	warnWriter = &buf
	return &buf
}

// An https SchemaBot server that redirects to plaintext http has sent the
// request to another origin: the redirect is followed, as any cross-origin
// redirect is, and the plaintext server never sees the token. The operator is
// told on stderr why the request went on unauthenticated.
func TestAuthTokenWithheldFromHTTPSDowngradeRedirect(t *testing.T) {
	var gotAuth string
	var reached bool
	plaintext := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		gotAuth = r.Header.Get("Authorization")
	}))
	t.Cleanup(plaintext.Close)
	source := redirectServer(t, httptest.NewTLSServer, func() string { return plaintext.URL })
	warnings := captureWarnings(t)

	err := getThrough(t, tokenClient(source.Client().Transport, "tok-abc123"), source.URL+"/api/status")
	require.NoError(t, err)
	assert.True(t, reached, "the downgrade redirect is followed")
	assert.Empty(t, gotAuth)
	sourceURL, err := url.Parse(source.URL)
	require.NoError(t, err)
	plaintextURL, err := url.Parse(plaintext.URL)
	require.NoError(t, err)
	assert.Equal(t, "Warning: not sending the auth token for "+RequestOrigin(sourceURL)+
		" to redirect target "+RequestOrigin(plaintextURL)+
		" because it is on another origin. The request continues unauthenticated.\n", warnings.String())
}

// An Authorization header the caller set itself is withheld across the same
// downgrade redirect, so a credential the transport did not attach is not sent
// somewhere the transport's own token would not go.
func TestCallerAuthorizationWithheldFromHTTPSDowngradeRedirect(t *testing.T) {
	var gotAuth string
	plaintext := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
	}))
	t.Cleanup(plaintext.Close)
	source := redirectServer(t, httptest.NewTLSServer, func() string { return plaintext.URL })
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, source.URL+"/api/status", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer caller-token")
	resp, err := tokenClient(source.Client().Transport, "").Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, gotAuth)
}

// Two loopback servers on different ports are two origins. The token may be
// sent to either over plaintext, since both are local, but it belongs to the one
// the command addressed and does not follow a redirect to the other.
func TestAuthTokenWithheldBetweenLoopbackPorts(t *testing.T) {
	var gotAuth string
	var reached bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		gotAuth = r.Header.Get("Authorization")
	}))
	t.Cleanup(other.Close)
	source := redirectServer(t, httptest.NewServer, func() string { return other.URL })

	err := getThrough(t, tokenClient(http.DefaultTransport, "tok-abc123"), source.URL+"/api/status")
	require.NoError(t, err)
	assert.True(t, reached, "the redirect to the other loopback port is followed")
	assert.Empty(t, gotAuth)
}

// The local-runtime credential is bound to the endpoint's origin, so a request
// that spells the same server differently still carries it, and a request to
// any other server is refused before it is sent.
func TestLocalAuthBoundToNormalizedOrigin(t *testing.T) {
	var gotAuth string
	srv := captureAuthServer(t, &gotAuth)
	prevToken, prevOrigin := authTransport.token, authTransport.origin
	t.Cleanup(func() { authTransport.token, authTransport.origin = prevToken, prevOrigin })
	srvURL, err := url.Parse(srv.URL)
	require.NoError(t, err)
	SetLocalAuth("local-tok", "HTTP://"+srvURL.Host+"/")

	resp, err := sendThroughTransport(t, srv.URL+"/api/status", "")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, "Bearer local-tok", gotAuth)

	resp, err = sendThroughTransport(t, "http://127.0.0.1:1/api/status", "")
	if resp != nil {
		require.NoError(t, resp.Body.Close())
	}
	require.ErrorContains(t, err, "refusing to forward local runtime credentials to another endpoint")
}

func TestRequestOriginNormalizesDefaultPortAndCase(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{raw: "https://SchemaBot.example.com/api", want: "https://schemabot.example.com:443"},
		{raw: "https://schemabot.example.com:443/api", want: "https://schemabot.example.com:443"},
		{raw: "http://127.0.0.1:8080/api", want: "http://127.0.0.1:8080"},
		{raw: "http://[::1]/api", want: "http://[::1]:80"},
	} {
		u, err := url.Parse(tc.raw)
		require.NoError(t, err)
		assert.Equal(t, tc.want, RequestOrigin(u), tc.raw)
	}
}

// An empty redirect chain has sent nothing, so it has left no origin; a chain
// that changes port has.
func TestStayedOnFirstOrigin(t *testing.T) {
	assert.True(t, StayedOnFirstOrigin(nil))
	request := func(raw string) *http.Request {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, raw, nil)
		require.NoError(t, err)
		return r
	}
	assert.True(t, StayedOnFirstOrigin([]*http.Request{request("https://a.example/x"), request("https://A.example:443/y")}))
	assert.False(t, StayedOnFirstOrigin([]*http.Request{request("https://a.example/x"), request("https://a.example:8443/y")}))
}

func TestNoTokenAllowedOverInsecureRemote(t *testing.T) {
	// Without a token there is nothing to leak, so the insecure-transport guard
	// must not block ordinary unauthenticated requests: the request proceeds
	// past the guard and fails on connection, not on the token guard.
	setTokenForTest(t, "")

	var out map[string]any
	err := doGetIntoCtx(t.Context(), "http://schemabot.example.com", "/api/status", &out)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrInsecureTokenTransport)
}

// The client that sends plan, apply, and rollback plan waits longer than the
// server's plan budget, so a large schema's plan reaches the operator as the
// server's answer, including its 504 when the budget runs out, rather than as
// a client timeout that cannot say whether anything happened.
func TestPlanClientOutlastsTheServerPlanBudget(t *testing.T) {
	assert.Greater(t, planHTTPClient.Timeout, apitypes.PlanRequestBudget)
	assert.Greater(t, planHTTPClient.Timeout, httpClient.Timeout, "a plan waits longer than an ordinary request")
}

// An error answer prints as SchemaBot's own sentence only when its error code
// marks it as one of SchemaBot's refusals. A gateway's JSON error, a SchemaBot
// answer with a general code whose message carries the failed step, and an
// answer with no code all decline, so the CLI prints them with its own context.
func TestParseAPIErrorTrustsOnlySchemaBotRefusalCodes(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		body        string
		wantMessage string
	}{
		{
			name:        "a SchemaBot refusal",
			status:      http.StatusNotFound,
			body:        `{"error":"no schema change found for apply \"apply-1\" on this server; check the ID against the applies schemabot status lists","error_code":"not_found"}`,
			wantMessage: `no schema change found for apply "apply-1" on this server; check the ID against the applies schemabot status lists.`,
		},
		{
			name:   "a gateway's JSON error",
			status: http.StatusUnauthorized,
			body:   `{"error":"invalid_token","error_description":"The access token expired"}`,
		},
		{
			name:   "a general code whose message names the failed step",
			status: http.StatusBadRequest,
			body:   `{"error":"rollback plan failed: rollback source plan is invalid: no original schema files available","error_code":"invalid_request"}`,
		},
		{
			name:   "no code",
			status: http.StatusInternalServerError,
			body:   `{"error":"pull schema failed"}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			apiErr := parseAPIError(&http.Response{StatusCode: tt.status, Header: http.Header{}}, []byte(tt.body))
			assert.Equal(t, tt.wantMessage, apiErr.UserMessage())
			assert.Equal(t, tt.wantMessage != "", apiErr.Authored)
		})
	}
}
