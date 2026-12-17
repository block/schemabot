package github

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/block/schemabot/pkg/metrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// newGitHubMetricsTestReader installs an isolated manual-reader meter provider
// for the test's lifetime and returns the reader to collect from.
func newGitHubMetricsTestReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	require.NoError(t, metrics.RegisterGitHubRateLimitMetrics(mp))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(context.WithoutCancel(t.Context())))
	})
	return reader
}

// The diff fetch and the GraphQL directory listing only read, so they are
// counted against the read category rather than falling into unknown.
func TestGitHubRequestCategoryClassifiesSymlinkModeOperationsAsReads(t *testing.T) {
	assert.Equal(t, metrics.GitHubRequestCategoryRead, gitHubRequestCategory(metrics.GitHubOperationFetchDiff))
	assert.Equal(t, metrics.GitHubRequestCategoryRead, gitHubRequestCategory(metrics.GitHubOperationGraphQLTreeEntries))
}

func TestGitHubRateLimitTransportRecordsHeaders(t *testing.T) {
	reader := newGitHubMetricsTestReader(t)

	rt := newGitHubMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		header := http.Header{}
		header.Set(headerRateLimitLimit, "15000")
		header.Set(headerRateLimitRemaining, "14991")
		header.Set(headerRateLimitResource, "core")
		header.Set(headerRateLimitUsed, "9")
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     header,
			Body:       io.NopCloser(strings.NewReader("{}")),
			Request:    req,
		}, nil
	}), 12345, func() string { return "schemabot-block" })

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://api.github.com/repos/octocat/hello-world/pulls/1", nil)
	require.NoError(t, err)

	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	values, attrs := collectGitHubRateLimitMetrics(t, reader)
	assert.Equal(t, int64(15000), values["schemabot.github.rate_limit.limit"])
	assert.Equal(t, int64(14991), values["schemabot.github.rate_limit.remaining"])
	assert.Equal(t, int64(9), values["schemabot.github.rate_limit.used"])

	assert.Equal(t, metrics.GitHubOperationFetchPullRequest, attrs["operation"])
	assert.Equal(t, metrics.GitHubRateLimitResourceCore, attrs["resource"])
	assert.Equal(t, "octocat/hello-world", attrs["repository"])
	assert.Equal(t, "schemabot-block", attrs["github_app"])
	assert.Equal(t, "12345", attrs["installation_id"])
}

func TestGitHubRateLimitTransportInfersGraphQLResourceAndUsed(t *testing.T) {
	reader := newGitHubMetricsTestReader(t)

	rt := newGitHubMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		header := http.Header{}
		header.Set(headerRateLimitLimit, "5000")
		header.Set(headerRateLimitRemaining, "4997")
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     header,
			Body:       io.NopCloser(strings.NewReader("{}")),
			Request:    req,
		}, nil
	}), 0, func() string { return "schemabot-block-staging" })

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.github.com/graphql", nil)
	require.NoError(t, err)
	req = req.WithContext(withGitHubRateLimitContext(req.Context(), metrics.GitHubOperationGraphQLStatusCheckRollup, "octocat/hello-world"))

	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	values, attrs := collectGitHubRateLimitMetrics(t, reader)
	assert.Equal(t, int64(5000), values["schemabot.github.rate_limit.limit"])
	assert.Equal(t, int64(4997), values["schemabot.github.rate_limit.remaining"])
	assert.Equal(t, int64(3), values["schemabot.github.rate_limit.used"])

	assert.Equal(t, metrics.GitHubOperationGraphQLStatusCheckRollup, attrs["operation"])
	assert.Equal(t, metrics.GitHubRateLimitResourceGraphQL, attrs["resource"])
	assert.Equal(t, "schemabot-block-staging", attrs["github_app"])
	assert.NotContains(t, attrs, "installation_id")
}

// A request that never produces an HTTP response (dial failure, TLS error,
// context deadline) must still be counted as a GitHub request, with a status
// that distinguishes transport failure from an HTTP error response. Rate-limit
// gauges must not be recorded since no headers exist.
func TestGitHubRateLimitTransportRecordsTransportFailures(t *testing.T) {
	reader := newGitHubMetricsTestReader(t)

	rt := newGitHubMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	}), 12345, func() string { return "schemabot-block" })

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://api.github.com/repos/octocat/hello-world/pulls/1", nil)
	require.NoError(t, err)

	resp, err := rt.RoundTrip(req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	if resp != nil {
		require.NoError(t, resp.Body.Close())
	}
	require.Nil(t, resp)

	count, attrs := collectGitHubRequestCounter(t, reader)
	assert.Equal(t, int64(1), count)
	assert.Equal(t, metrics.GitHubRequestStatusTransportError, attrs["status"])
	assert.Equal(t, metrics.GitHubOperationFetchPullRequest, attrs["operation"])
	assert.Equal(t, metrics.GitHubRequestCategoryRead, attrs["category"])
	assert.Equal(t, metrics.GitHubRateLimitResourceCore, attrs["resource"])
	assert.Equal(t, "octocat/hello-world", attrs["repository"])
	assert.Equal(t, "schemabot-block", attrs["github_app"])

	rateLimitValues := collectGitHubRateLimitMetricValues(t, reader)
	assert.Empty(t, rateLimitValues)
}

// A transport failure on a GraphQL request must be attributed like a
// successful one: the operation and repository come from the rate-limit
// context the caller attached, and the resource is inferred from the request
// path since no rate-limit headers exist.
func TestGitHubRateLimitTransportAttributesTransportFailuresFromContext(t *testing.T) {
	reader := newGitHubMetricsTestReader(t)

	dialErr := errors.New("dial tcp 140.82.112.6:443: connect: connection refused")
	rt := newGitHubMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return nil, dialErr
	}), 0, func() string { return "schemabot-block-staging" })

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.github.com/graphql", nil)
	require.NoError(t, err)
	req = req.WithContext(withGitHubRateLimitContext(req.Context(), metrics.GitHubOperationGraphQLStatusCheckRollup, "octocat/hello-world"))

	resp, err := rt.RoundTrip(req)
	require.ErrorIs(t, err, dialErr)
	if resp != nil {
		require.NoError(t, resp.Body.Close())
	}
	require.Nil(t, resp)

	count, attrs := collectGitHubRequestCounter(t, reader)
	assert.Equal(t, int64(1), count)
	assert.Equal(t, metrics.GitHubRequestStatusTransportError, attrs["status"])
	assert.Equal(t, metrics.GitHubOperationGraphQLStatusCheckRollup, attrs["operation"])
	assert.Equal(t, metrics.GitHubRateLimitResourceGraphQL, attrs["resource"])
	assert.Equal(t, "octocat/hello-world", attrs["repository"])
	assert.Equal(t, "schemabot-block-staging", attrs["github_app"])
}

// A request SchemaBot cancelled itself (context cancellation, e.g. graceful
// shutdown) is not evidence GitHub is unreachable. It must still be counted —
// exactly one sample per attempt — but under its own status so deploys do not
// blip the transport_error signal operators alert on.
func TestGitHubRateLimitTransportRecordsCancelledRequests(t *testing.T) {
	reader := newGitHubMetricsTestReader(t)

	rt := newGitHubMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return nil, context.Canceled
	}), 12345, func() string { return "schemabot-block" })

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://api.github.com/repos/octocat/hello-world/pulls/1", nil)
	require.NoError(t, err)

	resp, err := rt.RoundTrip(req)
	require.ErrorIs(t, err, context.Canceled)
	if resp != nil {
		require.NoError(t, resp.Body.Close())
	}
	require.Nil(t, resp)

	count, attrs := collectGitHubRequestCounter(t, reader)
	assert.Equal(t, int64(1), count)
	assert.Equal(t, metrics.GitHubRequestStatusCancelled, attrs["status"])
	assert.Equal(t, metrics.GitHubOperationFetchPullRequest, attrs["operation"])

	rateLimitValues := collectGitHubRateLimitMetricValues(t, reader)
	assert.Empty(t, rateLimitValues)
}

// A 404 is only a semantic "no" for read operations. On an auth operation it
// is a genuine failure — a suspended App installation answers every token
// exchange with 404 — and must stay labeled error so error-rate alerts see the
// outage.
func TestGitHubRateLimitTransportKeepsAuthNotFoundAsError(t *testing.T) {
	reader := newGitHubMetricsTestReader(t)

	rt := newGitHubMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader(`{"message":"Not Found"}`)),
			Request:    req,
		}, nil
	}), 0, func() string { return "schemabot-block" })

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.github.com/app/installations/123/access_tokens", nil)
	require.NoError(t, err)

	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	count, attrs := collectGitHubRequestCounter(t, reader)
	assert.Equal(t, int64(1), count)
	assert.Equal(t, metrics.GitHubRequestStatusError, attrs["status"])
	assert.Equal(t, metrics.GitHubOperationCreateInstallationAccessToken, attrs["operation"])
	assert.Equal(t, metrics.GitHubRequestCategoryAuth, attrs["category"])
}

// A 404 is a semantic answer, not an API failure: SchemaBot routinely probes
// paths (schemabot.yaml config lookups, reloading deleted PRs) whose expected
// answer is "not there". The request counter must label these not_found so
// error dashboards and alerts see only real GitHub failures.
func TestGitHubRateLimitTransportRecordsNotFoundStatus(t *testing.T) {
	reader := newGitHubMetricsTestReader(t)

	rt := newGitHubMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader(`{"message":"Not Found"}`)),
			Request:    req,
		}, nil
	}), 12345, func() string { return "schemabot-block" })

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://api.github.com/repos/octocat/hello-world/contents/service/schemabot.yaml", nil)
	require.NoError(t, err)

	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	count, attrs := collectGitHubRequestCounter(t, reader)
	assert.Equal(t, int64(1), count)
	assert.Equal(t, metrics.GitHubRequestStatusNotFound, attrs["status"])
	assert.Equal(t, metrics.GitHubOperationFetchFileContent, attrs["operation"])
	assert.Equal(t, metrics.GitHubRequestCategoryRead, attrs["category"])
	assert.Equal(t, "octocat/hello-world", attrs["repository"])
	assert.Equal(t, "schemabot-block", attrs["github_app"])
}

func collectGitHubRequestCounter(t *testing.T, reader *sdkmetric.ManualReader) (int64, map[string]string) {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	attrs := make(map[string]string)
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "schemabot.github.requests_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "%s should be an int64 sum", m.Name)
			require.Len(t, sum.DataPoints, 1, "%s should have one data point", m.Name)
			dp := sum.DataPoints[0]
			total = dp.Value
			for _, kv := range dp.Attributes.ToSlice() {
				attrs[string(kv.Key)] = attributeValueString(kv.Value)
			}
		}
	}
	return total, attrs
}

func TestGitHubRateLimitContextFromRequestClassifiesRESTRoutes(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		url        string
		operation  string
		repository string
	}{
		{
			name:       "fetch repository",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world",
			operation:  metrics.GitHubOperationFetchRepository,
			repository: "octocat/hello-world",
		},
		{
			name:       "fetch repository installation",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/installation",
			operation:  metrics.GitHubOperationFetchRepositoryInstallation,
			repository: "octocat/hello-world",
		},
		{
			name:       "fetch issue comment",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/issues/comments/42",
			operation:  metrics.GitHubOperationFetchIssueComment,
			repository: "octocat/hello-world",
		},
		{
			name:       "list issue timeline",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/issues/7/timeline?per_page=100",
			operation:  metrics.GitHubOperationListIssueTimeline,
			repository: "octocat/hello-world",
		},
		{
			name:       "remove issue label",
			method:     http.MethodDelete,
			url:        "https://api.github.com/repos/octocat/hello-world/issues/7/labels/schema-exception",
			operation:  metrics.GitHubOperationRemoveIssueLabel,
			repository: "octocat/hello-world",
		},
		{
			name:       "remove issue label containing an encoded slash",
			method:     http.MethodDelete,
			url:        "https://api.github.com/repos/octocat/hello-world/issues/7/labels/schema%2Fexception",
			operation:  metrics.GitHubOperationRemoveIssueLabel,
			repository: "octocat/hello-world",
		},
		{
			name:       "list open pull requests",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/pulls?state=open&sort=updated",
			operation:  metrics.GitHubOperationListPullRequests,
			repository: "octocat/hello-world",
		},
		{
			name:       "list pull requests for commit",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/commits/abc123/pulls",
			operation:  metrics.GitHubOperationListPullRequestsForCommit,
			repository: "octocat/hello-world",
		},
		{
			name:       "compare commits across a slashed branch",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/compare/main...feature/add-email",
			operation:  metrics.GitHubOperationCompareCommits,
			repository: "octocat/hello-world",
		},
		{
			name:       "fetch branch ref",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/git/ref/heads/feature/add-email",
			operation:  metrics.GitHubOperationFetchRef,
			repository: "octocat/hello-world",
		},
		{
			name:       "list merge queue refs",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/git/matching-refs/heads/gh-readonly-queue/",
			operation:  metrics.GitHubOperationListMatchingRefs,
			repository: "octocat/hello-world",
		},
		{
			name:       "fetch pull request",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/pulls/1",
			operation:  metrics.GitHubOperationFetchPullRequest,
			repository: "octocat/hello-world",
		},
		{
			name:       "create issue comment",
			method:     http.MethodPost,
			url:        "https://api.github.com/repos/octocat/hello-world/issues/1/comments",
			operation:  metrics.GitHubOperationCreateIssueComment,
			repository: "octocat/hello-world",
		},
		{
			name:       "edit issue comment",
			method:     http.MethodPatch,
			url:        "https://api.github.com/repos/octocat/hello-world/issues/comments/123",
			operation:  metrics.GitHubOperationEditIssueComment,
			repository: "octocat/hello-world",
		},
		{
			name:       "add comment reaction",
			method:     http.MethodPost,
			url:        "https://api.github.com/repos/octocat/hello-world/issues/comments/123/reactions",
			operation:  metrics.GitHubOperationAddCommentReaction,
			repository: "octocat/hello-world",
		},
		{
			name:       "list pull request files",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/pulls/1/files",
			operation:  metrics.GitHubOperationListPRFiles,
			repository: "octocat/hello-world",
		},
		{
			name:       "list pull request commits",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/pulls/1/commits?per_page=100&page=2",
			operation:  metrics.GitHubOperationListPullRequestCommits,
			repository: "octocat/hello-world",
		},
		{
			name:       "list reviews",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/pulls/1/reviews",
			operation:  metrics.GitHubOperationListReviews,
			repository: "octocat/hello-world",
		},
		{
			name:       "request reviewers",
			method:     http.MethodPost,
			url:        "https://api.github.com/repos/octocat/hello-world/pulls/1/requested_reviewers",
			operation:  metrics.GitHubOperationRequestReviewers,
			repository: "octocat/hello-world",
		},
		{
			name:       "create check run",
			method:     http.MethodPost,
			url:        "https://api.github.com/repos/octocat/hello-world/check-runs",
			operation:  metrics.GitHubOperationCreateCheckRun,
			repository: "octocat/hello-world",
		},
		{
			name:       "update check run",
			method:     http.MethodPatch,
			url:        "https://api.github.com/repos/octocat/hello-world/check-runs/123",
			operation:  metrics.GitHubOperationUpdateCheckRun,
			repository: "octocat/hello-world",
		},
		{
			name:       "list check runs",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/commits/main/check-runs",
			operation:  metrics.GitHubOperationListCheckRunsForRef,
			repository: "octocat/hello-world",
		},
		{
			name:       "fetch git tree",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/git/trees/abc123",
			operation:  metrics.GitHubOperationFetchGitTree,
			repository: "octocat/hello-world",
		},
		{
			name:       "fetch blob",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/git/blobs/abc123",
			operation:  metrics.GitHubOperationFetchBlob,
			repository: "octocat/hello-world",
		},
		{
			name:       "fetch file content",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/contents/path/to/file.sql",
			operation:  metrics.GitHubOperationFetchFileContent,
			repository: "octocat/hello-world",
		},
		{
			name:       "fetch root content",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/contents",
			operation:  metrics.GitHubOperationFetchFileContent,
			repository: "octocat/hello-world",
		},
		{
			name:      "get team",
			method:    http.MethodGet,
			url:       "https://api.github.com/orgs/octocat/teams/db-team",
			operation: metrics.GitHubOperationGetTeam,
		},
		{
			name:      "list team members",
			method:    http.MethodGet,
			url:       "https://api.github.com/orgs/octocat/teams/db-team/members",
			operation: metrics.GitHubOperationListTeamMembers,
		},
		{
			name:      "get team membership",
			method:    http.MethodGet,
			url:       "https://api.github.com/orgs/octocat/teams/db-team/memberships/monalisa",
			operation: metrics.GitHubOperationGetTeamMembership,
		},
		{
			name:      "create installation access token",
			method:    http.MethodPost,
			url:       "https://api.github.com/app/installations/123/access_tokens",
			operation: metrics.GitHubOperationCreateInstallationAccessToken,
		},
		{
			name:      "fetch app slug",
			method:    http.MethodGet,
			url:       "https://api.github.com/app",
			operation: metrics.GitHubOperationFetchAppSlug,
		},
		{
			name:       "enterprise api prefix",
			method:     http.MethodGet,
			url:        "https://github.example.com/api/v3/repos/octocat/hello-world/pulls/1",
			operation:  metrics.GitHubOperationFetchPullRequest,
			repository: "octocat/hello-world",
		},
		{
			name:       "unknown repo route preserves repository",
			method:     http.MethodGet,
			url:        "https://api.github.com/repos/octocat/hello-world/actions/runs",
			operation:  metrics.GitHubOperationUnknown,
			repository: "octocat/hello-world",
		},
		{
			name:      "fetch rate limit",
			method:    http.MethodGet,
			url:       "https://api.github.com/rate_limit",
			operation: metrics.GitHubOperationFetchRateLimit,
		},
		{
			name:      "list app installations",
			method:    http.MethodGet,
			url:       "https://api.github.com/app/installations?per_page=100",
			operation: metrics.GitHubOperationListAppInstallations,
		},
		{
			name:      "unknown route",
			method:    http.MethodGet,
			url:       "https://api.github.com/meta",
			operation: metrics.GitHubOperationUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), tt.method, tt.url, nil)
			require.NoError(t, err)

			got := githubRateLimitContextFromRequest(req)
			assert.Equal(t, tt.operation, got.operation)
			assert.Equal(t, tt.repository, got.repository)
		})
	}
}

func TestGitHubRateLimitTransportSkipsGaugeWhenRequiredHeadersAreMissing(t *testing.T) {
	reader := newGitHubMetricsTestReader(t)

	rt := newGitHubMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		header := http.Header{}
		header.Set(headerRateLimitRemaining, "4997")
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     header,
			Body:       io.NopCloser(strings.NewReader("{}")),
			Request:    req,
		}, nil
	}), 0, nil)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.github.com/graphql", nil)
	require.NoError(t, err)
	req = req.WithContext(withGitHubRateLimitContext(req.Context(), metrics.GitHubOperationGraphQLStatusCheckRollup, "octocat/hello-world"))

	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	values := collectGitHubRateLimitMetricValues(t, reader)
	assert.Empty(t, values)
}

func collectGitHubRateLimitMetrics(t *testing.T, reader *sdkmetric.ManualReader) (map[string]int64, map[string]string) {
	t.Helper()

	values, attrs := collectGitHubRateLimitMetricValuesAndAttributes(t, reader)
	require.Contains(t, values, "schemabot.github.rate_limit.limit")
	require.Contains(t, values, "schemabot.github.rate_limit.remaining")
	require.Contains(t, values, "schemabot.github.rate_limit.used")
	return values, attrs
}

func collectGitHubRateLimitMetricValues(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()

	values, _ := collectGitHubRateLimitMetricValuesAndAttributes(t, reader)
	return values
}

func collectGitHubRateLimitMetricValuesAndAttributes(t *testing.T, reader *sdkmetric.ManualReader) (map[string]int64, map[string]string) {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	values := make(map[string]int64)
	attrs := make(map[string]string)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if !strings.HasPrefix(m.Name, "schemabot.github.rate_limit.") {
				continue
			}
			gauge, ok := m.Data.(metricdata.Gauge[int64])
			require.True(t, ok, "%s should be an int64 gauge", m.Name)
			require.Len(t, gauge.DataPoints, 1, "%s should have one data point", m.Name)
			dp := gauge.DataPoints[0]
			values[m.Name] = dp.Value
			for _, kv := range dp.Attributes.ToSlice() {
				attrs[string(kv.Key)] = attributeValueString(kv.Value)
			}
		}
	}

	return values, attrs
}

func attributeValueString(value attribute.Value) string {
	switch value.Type() {
	case attribute.STRING:
		return value.AsString()
	case attribute.INT64:
		return strconv.FormatInt(value.AsInt64(), 10)
	default:
		return value.String()
	}
}

// Paging snapshots require complete, valid quota headers, an installation
// identity, and an HTTP status that can be trusted to describe the caller's
// authenticated quota. Diagnostic samples remain available when reset metadata
// is absent, while 5xx and 401 responses record only the request error.
func TestGitHubTransportQuotaSnapshots(t *testing.T) {
	tests := []struct {
		name              string
		statusCode        int
		change            func(http.Header)
		installation      int64
		app               string
		wantSnapshot      bool
		wantRemaining     int64
		wantNoDiagnostics bool
	}{
		{name: "valid", installation: 42, app: "example-app", wantSnapshot: true, wantRemaining: 1999},
		{name: "zero remaining", installation: 42, app: "example-app", wantSnapshot: true, wantRemaining: 0, change: func(h http.Header) { h.Set(headerRateLimitRemaining, "0") }},
		{name: "403 primary limit exhausted", statusCode: http.StatusForbidden, installation: 42, app: "example-app", wantSnapshot: true, wantRemaining: 0, change: func(h http.Header) { h.Set(headerRateLimitRemaining, "0") }},
		{name: "429 primary limit exhausted", statusCode: http.StatusTooManyRequests, installation: 42, app: "example-app", wantSnapshot: true, wantRemaining: 0, change: func(h http.Header) { h.Set(headerRateLimitRemaining, "0") }},
		{name: "401 unauthorized fallback headers", statusCode: http.StatusUnauthorized, installation: 42, app: "example-app", wantNoDiagnostics: true, change: func(h http.Header) {
			h.Set(headerRateLimitLimit, "60")
			h.Set(headerRateLimitRemaining, "60")
		}},
		{name: "500 internal server error fallback headers", statusCode: http.StatusInternalServerError, installation: 42, app: "example-app", wantNoDiagnostics: true, change: func(h http.Header) {
			h.Set(headerRateLimitLimit, "60")
			h.Set(headerRateLimitRemaining, "60")
		}},
		{name: "502 bad gateway fallback headers", statusCode: http.StatusBadGateway, installation: 42, app: "example-app", wantNoDiagnostics: true, change: func(h http.Header) {
			h.Set(headerRateLimitLimit, "60")
			h.Set(headerRateLimitRemaining, "60")
		}},
		{name: "503 service unavailable fallback headers", statusCode: http.StatusServiceUnavailable, installation: 42, app: "example-app", wantNoDiagnostics: true, change: func(h http.Header) {
			h.Set(headerRateLimitLimit, "60")
			h.Set(headerRateLimitRemaining, "60")
		}},
		{name: "missing reset", installation: 42, app: "example-app", change: func(h http.Header) { h.Del(headerRateLimitReset) }},
		{name: "malformed reset", installation: 42, app: "example-app", change: func(h http.Header) { h.Set(headerRateLimitReset, "tomorrow") }},
		{name: "expired reset", installation: 42, app: "example-app", change: func(h http.Header) { h.Set(headerRateLimitReset, "1") }},
		{name: "malformed remaining", installation: 42, app: "example-app", wantNoDiagnostics: true, change: func(h http.Header) { h.Set(headerRateLimitRemaining, "unknown") }},
		{name: "negative remaining", installation: 42, app: "example-app", change: func(h http.Header) { h.Set(headerRateLimitRemaining, "-1") }},
		{name: "over limit", installation: 42, app: "example-app", change: func(h http.Header) { h.Set(headerRateLimitRemaining, "15001") }},
		{name: "zero limit", installation: 42, app: "example-app", change: func(h http.Header) { h.Set(headerRateLimitLimit, "0") }},
		{name: "zero limit and remaining", installation: 42, app: "example-app", change: func(h http.Header) {
			h.Set(headerRateLimitLimit, "0")
			h.Set(headerRateLimitRemaining, "0")
		}},
		{name: "app JWT", app: "example-app"},
		{name: "missing app", installation: 42},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := newGitHubMetricsTestReader(t)
			statusCode := tt.statusCode
			if statusCode == 0 {
				statusCode = http.StatusOK
			}
			rt := NewMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				header := http.Header{}
				header.Set(headerRateLimitLimit, "15000")
				header.Set(headerRateLimitRemaining, "1999")
				// Use the wire header name independently of the production constant.
				header.Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10))
				header.Set(headerRateLimitResource, "core")
				if tt.change != nil {
					tt.change(header)
				}
				return &http.Response{StatusCode: statusCode, Header: header, Body: io.NopCloser(strings.NewReader("{}")), Request: req}, nil
			}), tt.installation, func() string { return tt.app })
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://api.github.com/repos/octocat/hello-world/pulls/1", nil)
			require.NoError(t, err)
			beforeResponse := time.Now()
			resp, err := rt.RoundTrip(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			var data metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &data))
			maxAge := time.Since(beforeResponse).Seconds()
			var snapshots, ages, diagnostics int
			for _, scope := range data.ScopeMetrics {
				for _, m := range scope.Metrics {
					if m.Name == "schemabot.github.rate_limit.observation_age_seconds" {
						gauge, ok := m.Data.(metricdata.Gauge[float64])
						require.True(t, ok)
						for _, point := range gauge.DataPoints {
							ages++
							op, _ := point.Attributes.Value("operation")
							assert.Equal(t, metrics.GitHubOperationRateLimitSnapshot, op.AsString())
							app, _ := point.Attributes.Value("github_app")
							assert.Equal(t, tt.app, app.AsString())
							installation, _ := point.Attributes.Value("installation_id")
							assert.Equal(t, strconv.FormatInt(tt.installation, 10), installation.AsString())
							resource, _ := point.Attributes.Value("resource")
							assert.Equal(t, "core", resource.AsString())
							_, hasRepository := point.Attributes.Value("repository")
							assert.False(t, hasRepository)
							assert.GreaterOrEqual(t, point.Value, float64(0))
							assert.LessOrEqual(t, point.Value, maxAge)
						}
					}
					if m.Name == "schemabot.github.rate_limit.limit" || m.Name == "schemabot.github.rate_limit.used" {
						gauge, ok := m.Data.(metricdata.Gauge[int64])
						require.True(t, ok)
						diagnostics += len(gauge.DataPoints)
					}
					if m.Name != "schemabot.github.rate_limit.remaining" {
						continue
					}
					gauge, ok := m.Data.(metricdata.Gauge[int64])
					require.True(t, ok)
					for _, point := range gauge.DataPoints {
						op, _ := point.Attributes.Value("operation")
						if op.AsString() != metrics.GitHubOperationRateLimitSnapshot {
							diagnostics++
							continue
						}
						snapshots++
						_, hasRepository := point.Attributes.Value("repository")
						assert.False(t, hasRepository)
						assert.Equal(t, tt.wantRemaining, point.Value)
					}
				}
			}
			if tt.wantSnapshot {
				assert.Equal(t, 1, snapshots)
				assert.Equal(t, 1, ages)
			} else {
				assert.Zero(t, snapshots)
				assert.Zero(t, ages)
			}
			if tt.wantNoDiagnostics {
				assert.Zero(t, diagnostics)
			} else {
				assert.Equal(t, 3, diagnostics)
			}
		})
	}
}

// A 5xx server error or 401 response carrying unauthenticated fallback headers
// (limit 60, remaining 60, unrelated reset window) still increments the request
// error counter, but leaves both the installation quota snapshot and diagnostic
// rate-limit gauges untouched. A later 403 quota exhaustion response still
// updates the snapshot to 0.
func TestGitHubRateLimitTransportIgnoresUntrustworthyStatusQuotaHeaders(t *testing.T) {
	reader := newGitHubMetricsTestReader(t)
	installReset := time.Now().Add(30 * time.Minute).Unix()
	fallbackReset := time.Now().Add(time.Hour).Unix()

	type stubResponse struct {
		statusCode int
		limit      string
		remaining  string
		used       string
		reset      int64
	}
	responses := []stubResponse{
		{statusCode: http.StatusOK, limit: "50000", remaining: "49620", used: "380", reset: installReset},
		{statusCode: http.StatusInternalServerError, limit: "60", remaining: "60", used: "0", reset: fallbackReset},
		{statusCode: http.StatusUnauthorized, limit: "60", remaining: "60", used: "0", reset: fallbackReset},
		{statusCode: http.StatusForbidden, limit: "50000", remaining: "0", used: "50000", reset: installReset},
	}
	var call int
	rt := NewMetricsTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		r := responses[call]
		call++
		header := http.Header{}
		header.Set(headerRateLimitResource, "core")
		header.Set(headerRateLimitLimit, r.limit)
		header.Set(headerRateLimitRemaining, r.remaining)
		header.Set(headerRateLimitUsed, r.used)
		header.Set(headerRateLimitReset, strconv.FormatInt(r.reset, 10))
		return &http.Response{
			StatusCode: r.statusCode,
			Header:     header,
			Body:       io.NopCloser(strings.NewReader("{}")),
			Request:    req,
		}, nil
	}), 42, func() string { return "example-app" })

	send := func() {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://api.github.com/rate_limit", nil)
		require.NoError(t, err)
		resp, err := rt.RoundTrip(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}

	collectGauges := func() (snapshotRemaining int64, diagLimit, diagRemaining, diagUsed int64, requestCounts map[string]int64) {
		t.Helper()
		var data metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(t.Context(), &data))
		requestCounts = make(map[string]int64)
		var sawSnapshot, sawDiagLimit, sawDiagRemaining, sawDiagUsed bool
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				switch m.Name {
				case "schemabot.github.requests_total":
					sum, ok := m.Data.(metricdata.Sum[int64])
					require.True(t, ok)
					for _, dp := range sum.DataPoints {
						st, _ := dp.Attributes.Value("status")
						requestCounts[st.AsString()] += dp.Value
					}
				case "schemabot.github.rate_limit.limit":
					gauge, ok := m.Data.(metricdata.Gauge[int64])
					require.True(t, ok)
					for _, dp := range gauge.DataPoints {
						if op, _ := dp.Attributes.Value("operation"); op.AsString() == metrics.GitHubOperationFetchRateLimit {
							diagLimit = dp.Value
							sawDiagLimit = true
						}
					}
				case "schemabot.github.rate_limit.remaining":
					gauge, ok := m.Data.(metricdata.Gauge[int64])
					require.True(t, ok)
					for _, dp := range gauge.DataPoints {
						op, _ := dp.Attributes.Value("operation")
						switch op.AsString() {
						case metrics.GitHubOperationRateLimitSnapshot:
							snapshotRemaining = dp.Value
							sawSnapshot = true
						case metrics.GitHubOperationFetchRateLimit:
							diagRemaining = dp.Value
							sawDiagRemaining = true
						}
					}
				case "schemabot.github.rate_limit.used":
					gauge, ok := m.Data.(metricdata.Gauge[int64])
					require.True(t, ok)
					for _, dp := range gauge.DataPoints {
						if op, _ := dp.Attributes.Value("operation"); op.AsString() == metrics.GitHubOperationFetchRateLimit {
							diagUsed = dp.Value
							sawDiagUsed = true
						}
					}
				}
			}
		}
		require.True(t, sawSnapshot, "expected installation quota snapshot")
		require.True(t, sawDiagLimit, "expected diagnostic limit gauge")
		require.True(t, sawDiagRemaining, "expected diagnostic remaining gauge")
		require.True(t, sawDiagUsed, "expected diagnostic used gauge")
		return snapshotRemaining, diagLimit, diagRemaining, diagUsed, requestCounts
	}

	// Baseline 200 OK establishes the installation's real quota.
	send()
	// 500 and 401 with unauthenticated 60/60 headers must not overwrite it.
	send()
	send()

	snapshotRemaining, diagLimit, diagRemaining, diagUsed, requestCounts := collectGauges()
	assert.Equal(t, int64(49620), snapshotRemaining)
	assert.Equal(t, int64(50000), diagLimit)
	assert.Equal(t, int64(49620), diagRemaining)
	assert.Equal(t, int64(380), diagUsed)
	assert.Equal(t, map[string]int64{
		metrics.GitHubRequestStatusSuccess: 1,
		metrics.GitHubRequestStatusError:   2,
	}, requestCounts)

	// Genuine 403 primary quota exhaustion must still update the snapshot and gauges.
	send()
	snapshotRemaining, diagLimit, diagRemaining, diagUsed, requestCounts = collectGauges()
	assert.Zero(t, snapshotRemaining)
	assert.Equal(t, int64(50000), diagLimit)
	assert.Zero(t, diagRemaining)
	assert.Equal(t, int64(50000), diagUsed)
	assert.Equal(t, map[string]int64{
		metrics.GitHubRequestStatusSuccess: 1,
		metrics.GitHubRequestStatusError:   3,
	}, requestCounts)
}

// Every route the transport names is counted as a read, a write, or an auth
// request, never as unknown, so its 404s are classified and it lands in the
// right quota dashboards.
func TestGitHubRoutePatternsHaveARequestCategory(t *testing.T) {
	for _, pattern := range githubRoutePatterns {
		assert.NotEqual(t, metrics.GitHubRequestCategoryUnknown, gitHubRequestCategory(pattern.operation),
			"%s %s (%s)", pattern.method, pattern.path, pattern.operation)
	}
}
