package github

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/metrics"
)

const (
	headerRateLimitResource  = "X-RateLimit-Resource"
	headerRateLimitLimit     = "X-RateLimit-Limit"
	headerRateLimitRemaining = "X-RateLimit-Remaining"
	headerRateLimitUsed      = "X-RateLimit-Used"
	headerRateLimitReset     = "X-RateLimit-Reset"
)

type githubRateLimitContextKey struct{}

type githubRateLimitContext struct {
	operation  string
	repository string
}

func withGitHubRateLimitContext(ctx context.Context, operation, repository string) context.Context {
	return context.WithValue(ctx, githubRateLimitContextKey{}, githubRateLimitContext{
		operation:  operation,
		repository: repository,
	})
}

func githubRateLimitContextFrom(ctx context.Context) (githubRateLimitContext, bool) {
	if v, ok := ctx.Value(githubRateLimitContextKey{}).(githubRateLimitContext); ok {
		return v, true
	}
	return githubRateLimitContext{}, false
}

type githubMetricsTransport struct {
	base           http.RoundTripper
	installationID int64
	appSlug        func() string
}

// NewMetricsTransport wraps base so every GitHub request attempt — responses
// and transport failures alike — is recorded in the GitHub request metrics.
// installationID may be zero for App-JWT clients; appSlug supplies the
// github_app label and may be nil when no app identity is available. Compose
// it under retry layers (as the innermost transport) so every attempt is
// counted.
func NewMetricsTransport(base http.RoundTripper, installationID int64, appSlug func() string) http.RoundTripper {
	return newGitHubMetricsTransport(base, installationID, appSlug)
}

func newGitHubMetricsTransport(base http.RoundTripper, installationID int64, appSlug func() string) http.RoundTripper {
	if base == nil {
		base = githubTransport
	}
	return &githubMetricsTransport{
		base:           base,
		installationID: installationID,
		appSlug:        appSlug,
	}
}

func (t *githubMetricsTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if resp != nil {
		recordGitHubResponseHeaders(req.Context(), req, resp, t.installationID, t.githubApp())
	} else if err != nil {
		recordGitHubTransportFailure(req.Context(), req, err, t.installationID, t.githubApp())
	}
	return resp, err
}

func (t *githubMetricsTransport) githubApp() string {
	if t.appSlug == nil {
		return ""
	}
	return t.appSlug()
}

// recordGitHubTransportFailure counts a request that never produced an HTTP
// response, so header-based attribution is unavailable and no rate-limit
// sample exists. Without this sample a GitHub outage would look like a quiet
// period instead of an error spike.
func recordGitHubTransportFailure(ctx context.Context, req *http.Request, rtErr error, installationID int64, githubApp string) {
	metricCtx, hasMetricCtx := githubRateLimitContextFrom(ctx)
	if !hasMetricCtx {
		metricCtx = githubRateLimitContextFromRequest(req)
	}

	metrics.RecordGitHubRequest(ctx, metrics.GitHubRequestSample{
		Operation:      metricCtx.operation,
		Category:       gitHubRequestCategory(metricCtx.operation),
		Resource:       gitHubRateLimitResource(githubRateLimitResourceFromRequest(req)),
		Repository:     metricCtx.repository,
		GitHubApp:      githubApp,
		InstallationID: installationID,
		Status:         gitHubTransportFailureStatus(rtErr),
	})
}

// gitHubTransportFailureStatus separates requests SchemaBot abandoned itself
// (context cancellation, e.g. graceful shutdown) from requests GitHub or the
// network failed. Only the latter signal unreachability; recording
// cancellations under their own status keeps the transport_error signal
// alertable without dropping the sample.
func gitHubTransportFailureStatus(rtErr error) string {
	if errors.Is(rtErr, context.Canceled) {
		return metrics.GitHubRequestStatusCancelled
	}
	return metrics.GitHubRequestStatusTransportError
}

func recordGitHubResponseHeaders(ctx context.Context, req *http.Request, resp *http.Response, installationID int64, githubApp string) {
	observedAt := time.Now()
	metricCtx, hasMetricCtx := githubRateLimitContextFrom(ctx)
	if !hasMetricCtx {
		metricCtx = githubRateLimitContextFromRequest(req)
	}

	resource := gitHubRateLimitResource(githubRateLimitResourceFromHeaders(req, resp))
	metrics.RecordGitHubRequest(ctx, metrics.GitHubRequestSample{
		Operation:      metricCtx.operation,
		Category:       gitHubRequestCategory(metricCtx.operation),
		Resource:       resource,
		Repository:     metricCtx.repository,
		GitHubApp:      githubApp,
		InstallationID: installationID,
		Status:         gitHubResponseStatus(resp, metricCtx.operation),
	})

	if !githubResponseCarriesTrustworthyQuota(resp) {
		return
	}

	limit, hasLimit := parseGitHubRateLimitHeader(resp.Header, headerRateLimitLimit)
	remaining, hasRemaining := parseGitHubRateLimitHeader(resp.Header, headerRateLimitRemaining)
	if !hasLimit || !hasRemaining {
		return
	}

	used, hasUsed := parseGitHubRateLimitHeader(resp.Header, headerRateLimitUsed)
	if !hasUsed {
		used = limit - remaining
	}

	reset, _ := parseGitHubRateLimitHeader(resp.Header, headerRateLimitReset)
	metrics.RecordGitHubRateLimit(ctx, metrics.GitHubRateLimitSample{
		Operation:      metricCtx.operation,
		Resource:       resource,
		Repository:     metricCtx.repository,
		GitHubApp:      githubApp,
		InstallationID: installationID,
		Limit:          limit,
		Remaining:      remaining,
		Used:           used,
		ObservedAt:     observedAt,
		ResetAt:        time.Unix(reset, 0),
	})
}

// githubResponseCarriesTrustworthyQuota reports whether resp's X-RateLimit-*
// headers can be trusted to describe the caller's authenticated quota. Server
// errors (5xx) and rejected credentials (401) can come from an edge or
// pre-authentication path carrying GitHub's unauthenticated IP-bucket headers
// (for example limit 60, remaining 60), which would overwrite the
// installation's quota snapshot or pin the quota reserve to an unrelated reset
// window.
func githubResponseCarriesTrustworthyQuota(resp *http.Response) bool {
	return resp != nil &&
		resp.StatusCode != http.StatusUnauthorized &&
		resp.StatusCode < http.StatusInternalServerError
}

func parseGitHubRateLimitHeader(header http.Header, key string) (int64, bool) {
	raw := header.Get(key)
	if raw == "" {
		return 0, false
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return value, true
}

func githubRateLimitContextFromRequest(req *http.Request) githubRateLimitContext {
	if req.URL == nil {
		return githubRateLimitContext{operation: metrics.GitHubOperationUnknown}
	}
	parts := githubPathSegments(req.URL.Path)
	if len(parts) > 0 && parts[len(parts)-1] == "graphql" {
		return githubRateLimitContext{operation: metrics.GitHubOperationUnknown}
	}

	if metricCtx, ok := githubRateLimitContextFromRoute(req.Method, parts); ok {
		return metricCtx
	}

	return githubRateLimitContext{
		operation:  metrics.GitHubOperationUnknown,
		repository: githubRepositoryFromPathSegments(parts),
	}
}

type githubRoutePattern struct {
	method    string
	path      string
	operation string
}

var githubRoutePatterns = []githubRoutePattern{
	{method: http.MethodGet, path: "/repos/{owner}/{repo}", operation: metrics.GitHubOperationFetchRepository},
	{method: http.MethodGet, path: "/repos/{owner}/{repo}/installation", operation: metrics.GitHubOperationFetchRepositoryInstallation},
	{method: http.MethodGet, path: "/repos/{owner}/{repo}/issues/comments/{comment_id}", operation: metrics.GitHubOperationFetchIssueComment},
	{method: http.MethodGet, path: "/repos/{owner}/{repo}/issues/{issue_number}/timeline", operation: metrics.GitHubOperationListIssueTimeline},
	{method: http.MethodDelete, path: "/repos/{owner}/{repo}/issues/{issue_number}/labels/{name...}", operation: metrics.GitHubOperationRemoveIssueLabel},
	{method: http.MethodGet, path: "/repos/{owner}/{repo}/pulls", operation: metrics.GitHubOperationListPullRequests},
	{method: http.MethodGet, path: "/repos/{owner}/{repo}/commits/{commit_sha}/pulls", operation: metrics.GitHubOperationListPullRequestsForCommit},
	{method: http.MethodGet, path: "/repos/{owner}/{repo}/compare/{basehead...}", operation: metrics.GitHubOperationCompareCommits},
	{method: http.MethodGet, path: "/repos/{owner}/{repo}/git/ref/{ref...}", operation: metrics.GitHubOperationFetchRef},
	{method: http.MethodGet, path: "/repos/{owner}/{repo}/git/matching-refs/{ref...}", operation: metrics.GitHubOperationListMatchingRefs},
	{method: http.MethodGet, path: "/repos/{owner}/{repo}/rules/branches/{branch...}", operation: metrics.GitHubOperationFetchBranchRules},
	{
		method:    http.MethodGet,
		path:      "/app",
		operation: metrics.GitHubOperationFetchAppSlug,
	},
	{
		method:    http.MethodGet,
		path:      "/app/installations",
		operation: metrics.GitHubOperationListAppInstallations,
	},
	{
		method:    http.MethodGet,
		path:      "/rate_limit",
		operation: metrics.GitHubOperationFetchRateLimit,
	},
	{
		method:    http.MethodPost,
		path:      "/app/installations/{installation_id}/access_tokens",
		operation: metrics.GitHubOperationCreateInstallationAccessToken,
	},
	{
		method:    http.MethodPost,
		path:      "/repos/{owner}/{repo}/issues/comments/{comment_id}/reactions",
		operation: metrics.GitHubOperationAddCommentReaction,
	},
	{
		method:    http.MethodPatch,
		path:      "/repos/{owner}/{repo}/issues/comments/{comment_id}",
		operation: metrics.GitHubOperationEditIssueComment,
	},
	{
		method:    http.MethodDelete,
		path:      "/repos/{owner}/{repo}/issues/comments/{comment_id}",
		operation: metrics.GitHubOperationDeleteIssueComment,
	},
	{
		method:    http.MethodPost,
		path:      "/repos/{owner}/{repo}/issues/{issue_number}/comments",
		operation: metrics.GitHubOperationCreateIssueComment,
	},
	{
		method:    http.MethodGet,
		path:      "/repos/{owner}/{repo}/pulls/{pull_number}",
		operation: metrics.GitHubOperationFetchPullRequest,
	},
	{
		method:    http.MethodGet,
		path:      "/repos/{owner}/{repo}/pulls/{pull_number}/files",
		operation: metrics.GitHubOperationListPRFiles,
	},
	{
		method:    http.MethodGet,
		path:      "/repos/{owner}/{repo}/pulls/{pull_number}/commits",
		operation: metrics.GitHubOperationListPullRequestCommits,
	},
	{
		method:    http.MethodGet,
		path:      "/repos/{owner}/{repo}/pulls/{pull_number}/reviews",
		operation: metrics.GitHubOperationListReviews,
	},
	{
		method:    http.MethodPost,
		path:      "/repos/{owner}/{repo}/pulls/{pull_number}/requested_reviewers",
		operation: metrics.GitHubOperationRequestReviewers,
	},
	{
		method:    http.MethodPost,
		path:      "/repos/{owner}/{repo}/check-runs",
		operation: metrics.GitHubOperationCreateCheckRun,
	},
	{
		method:    http.MethodPatch,
		path:      "/repos/{owner}/{repo}/check-runs/{check_run_id}",
		operation: metrics.GitHubOperationUpdateCheckRun,
	},
	{
		method:    http.MethodGet,
		path:      "/repos/{owner}/{repo}/commits/{ref}/check-runs",
		operation: metrics.GitHubOperationListCheckRunsForRef,
	},
	{
		method:    http.MethodGet,
		path:      "/repos/{owner}/{repo}/git/trees/{tree_sha}",
		operation: metrics.GitHubOperationFetchGitTree,
	},
	{
		method:    http.MethodGet,
		path:      "/repos/{owner}/{repo}/git/blobs/{file_sha}",
		operation: metrics.GitHubOperationFetchBlob,
	},
	{
		method:    http.MethodGet,
		path:      "/repos/{owner}/{repo}/contents/{path...}",
		operation: metrics.GitHubOperationFetchFileContent,
	},
	{
		method:    http.MethodGet,
		path:      "/orgs/{org}/teams/{team_slug}",
		operation: metrics.GitHubOperationGetTeam,
	},
	{
		method:    http.MethodGet,
		path:      "/orgs/{org}/teams/{team_slug}/members",
		operation: metrics.GitHubOperationListTeamMembers,
	},
	{
		method:    http.MethodGet,
		path:      "/orgs/{org}/teams/{team_slug}/memberships/{username}",
		operation: metrics.GitHubOperationGetTeamMembership,
	},
}

func githubPathSegments(path string) []string {
	path = strings.Trim(path, "/")
	if path == "" {
		return nil
	}
	parts := strings.Split(path, "/")
	if len(parts) >= 2 && parts[0] == "api" && parts[1] == "v3" {
		return parts[2:]
	}
	return parts
}

func githubRateLimitContextFromRoute(method string, parts []string) (githubRateLimitContext, bool) {
	for _, pattern := range githubRoutePatterns {
		captures, ok := pattern.match(method, parts)
		if !ok {
			continue
		}
		return githubRateLimitContext{
			operation:  pattern.operation,
			repository: githubRepositoryFromRouteCaptures(captures),
		}, true
	}
	return githubRateLimitContext{}, false
}

func (p githubRoutePattern) match(method string, parts []string) (map[string]string, bool) {
	if method != p.method {
		return nil, false
	}

	patternParts := githubPathSegments(p.path)
	captures := make(map[string]string)
	for i, patternPart := range patternParts {
		name, trailing, isCapture := githubRouteCapture(patternPart)
		if trailing {
			if i != len(patternParts)-1 {
				return nil, false
			}
			if len(parts) < i {
				return nil, false
			}
			captures[name] = strings.Join(parts[i:], "/")
			return captures, true
		}
		if len(parts) <= i {
			return nil, false
		}
		if isCapture {
			captures[name] = parts[i]
			continue
		}
		if parts[i] != patternPart {
			return nil, false
		}
	}
	return captures, len(parts) == len(patternParts)
}

func githubRouteCapture(segment string) (string, bool, bool) {
	if !strings.HasPrefix(segment, "{") || !strings.HasSuffix(segment, "}") {
		return "", false, false
	}
	name := strings.TrimSuffix(strings.TrimPrefix(segment, "{"), "}")
	trailing := strings.HasSuffix(name, "...")
	name = strings.TrimSuffix(name, "...")
	if name == "" {
		return "", false, false
	}
	return name, trailing, true
}

func githubRepositoryFromRouteCaptures(captures map[string]string) string {
	owner, hasOwner := captures["owner"]
	repo, hasRepo := captures["repo"]
	if !hasOwner || !hasRepo {
		return ""
	}
	return owner + "/" + repo
}

func githubRepositoryFromPathSegments(parts []string) string {
	repoIndex := githubRepositorySegmentIndex(parts)
	if repoIndex < 0 {
		return ""
	}
	return parts[repoIndex+1] + "/" + parts[repoIndex+2]
}

func githubRepositorySegmentIndex(parts []string) int {
	for i := 0; i+2 < len(parts); i++ {
		if parts[i] == "repos" {
			return i
		}
	}
	return -1
}

func githubRateLimitResourceFromHeaders(req *http.Request, resp *http.Response) string {
	resource := strings.ToLower(resp.Header.Get(headerRateLimitResource))
	if resource != "" {
		return resource
	}
	return githubRateLimitResourceFromRequest(req)
}

func githubRateLimitResourceFromRequest(req *http.Request) string {
	if req.URL != nil && strings.HasSuffix(req.URL.Path, "/graphql") {
		return metrics.GitHubRateLimitResourceGraphQL
	}
	return metrics.GitHubRateLimitResourceCore
}

func gitHubRateLimitResource(resource string) string {
	resource = strings.ToLower(resource)
	if resource == "" {
		return metrics.GitHubRateLimitResourceCore
	}
	return resource
}

func gitHubRequestCategory(operation string) string {
	switch operation {
	case metrics.GitHubOperationAddCommentReaction,
		metrics.GitHubOperationCreateCheckRun,
		metrics.GitHubOperationCreateIssueComment,
		metrics.GitHubOperationDeleteIssueComment,
		metrics.GitHubOperationEditIssueComment,
		metrics.GitHubOperationGraphQLMinimizeComment,
		metrics.GitHubOperationRemoveIssueLabel,
		metrics.GitHubOperationRequestReviewers,
		metrics.GitHubOperationUpdateCheckRun:
		return metrics.GitHubRequestCategoryWrite
	case metrics.GitHubOperationCreateInstallationAccessToken:
		return metrics.GitHubRequestCategoryAuth
	case metrics.GitHubOperationFetchAppSlug,
		metrics.GitHubOperationFetchRepository,
		metrics.GitHubOperationFetchRepositoryInstallation,
		metrics.GitHubOperationFetchIssueComment,
		metrics.GitHubOperationListIssueTimeline,
		metrics.GitHubOperationListPullRequests,
		metrics.GitHubOperationListPullRequestsForCommit,
		metrics.GitHubOperationCompareCommits,
		metrics.GitHubOperationFetchRef,
		metrics.GitHubOperationListMatchingRefs,
		metrics.GitHubOperationFetchBlob,
		metrics.GitHubOperationFetchDiff,
		metrics.GitHubOperationFetchFileContent,
		metrics.GitHubOperationFetchGitTree,
		metrics.GitHubOperationFetchBranchRules,
		metrics.GitHubOperationGraphQLBranchProtection,
		metrics.GitHubOperationFetchPullRequest,
		metrics.GitHubOperationFetchRateLimit,
		metrics.GitHubOperationGetCombinedStatus,
		metrics.GitHubOperationGetTeam,
		metrics.GitHubOperationGetTeamMembership,
		metrics.GitHubOperationGraphQLMergeQueueEntries,
		metrics.GitHubOperationGraphQLStatusCheckRollup,
		metrics.GitHubOperationGraphQLTreeEntries,
		metrics.GitHubOperationListAppInstallations,
		metrics.GitHubOperationListCheckRunsForRef,
		metrics.GitHubOperationListPRFiles,
		metrics.GitHubOperationListPullRequestCommits,
		metrics.GitHubOperationListReviews,
		metrics.GitHubOperationListTeamMembers:
		return metrics.GitHubRequestCategoryRead
	default:
		return metrics.GitHubRequestCategoryUnknown
	}
}

func gitHubResponseStatus(resp *http.Response, operation string) string {
	if resp == nil {
		return metrics.GitHubRequestStatusUnknown
	}
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		return metrics.GitHubRequestStatusSuccess
	}
	if resp.StatusCode == http.StatusNotModified {
		return metrics.GitHubRequestStatusNotModified
	}
	// Only read operations get the not_found relabel: reads routinely probe
	// paths whose expected answer is 404 (schemabot.yaml lookups, deleted
	// PRs). A 404 on an auth or write operation is a genuine failure — a
	// suspended App installation answers every token exchange with 404 — and
	// must stay visible to error-rate alerts.
	if resp.StatusCode == http.StatusNotFound &&
		gitHubRequestCategory(operation) == metrics.GitHubRequestCategoryRead {
		return metrics.GitHubRequestStatusNotFound
	}
	return metrics.GitHubRequestStatusError
}
