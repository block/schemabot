package metrics

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizeGitHubOperation(t *testing.T) {
	assert.Equal(t, GitHubOperationFetchPullRequest, normalizeGitHubOperation(GitHubOperationFetchPullRequest))
	assert.Equal(t, gitHubMetricValueUnknown, normalizeGitHubOperation("new_github_operation"))
}

// The operations the symlink mode reader labels its requests with are known,
// so they are recorded under their own names rather than as unknown.
func TestSymlinkModeOperationsAreKnownGitHubOperations(t *testing.T) {
	assert.Equal(t, "fetch_diff", GitHubOperationFetchDiff)
	assert.Equal(t, "graphql_tree_entries", GitHubOperationGraphQLTreeEntries)
	assert.True(t, isKnownGitHubOperation(GitHubOperationFetchDiff))
	assert.True(t, isKnownGitHubOperation(GitHubOperationGraphQLTreeEntries))
}

func TestNormalizeGitHubRequestCategory(t *testing.T) {
	assert.Equal(t, GitHubRequestCategoryWrite, normalizeGitHubRequestCategory(GitHubRequestCategoryWrite))
	assert.Equal(t, GitHubRequestCategoryUnknown, normalizeGitHubRequestCategory("new_category"))
}

func TestNormalizeGitHubRequestStatus(t *testing.T) {
	assert.Equal(t, GitHubRequestStatusSuccess, normalizeGitHubRequestStatus(GitHubRequestStatusSuccess))
	assert.Equal(t, GitHubRequestStatusUnknown, normalizeGitHubRequestStatus("new_status"))
}

func TestNormalizeGitHubRateLimitResource(t *testing.T) {
	assert.Equal(t, GitHubRateLimitResourceCore, normalizeGitHubRateLimitResource(GitHubRateLimitResourceCore))
	assert.Equal(t, gitHubMetricValueUnknown, normalizeGitHubRateLimitResource("new_resource"))
}

func TestUnknownGitHubMetricLabelsAreTrackedOncePerDistinctValue(t *testing.T) {
	seenUnknownGitHubMetricLabels = sync.Map{}
	t.Cleanup(func() {
		seenUnknownGitHubMetricLabels = sync.Map{}
	})

	assert.Equal(t, gitHubMetricValueUnknown, normalizeGitHubOperation("new_github_operation"))
	assert.Equal(t, gitHubMetricValueUnknown, normalizeGitHubOperation("new_github_operation"))
	assert.Equal(t, gitHubMetricValueUnknown, normalizeGitHubOperation("another_github_operation"))

	var seen int
	seenUnknownGitHubMetricLabels.Range(func(_, _ any) bool {
		seen++
		return true
	})
	assert.Equal(t, 2, seen)
}

// Any repository that installs the App can deliver to it, so the counter emits
// no repository attribute: two ignored deliveries of the same event and action
// land on one series.
func TestRecordUnregisteredRepositoryWebhook(t *testing.T) {
	reader := metric.NewManualReader()
	mp := metric.NewMeterProvider(metric.WithReader(reader))
	previousProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	defer func() {
		otel.SetMeterProvider(previousProvider)
		require.NoError(t, mp.Shutdown(t.Context()))
	}()

	RecordUnregisteredRepositoryWebhook(t.Context(), "default", "issue_comment", "created")
	RecordUnregisteredRepositoryWebhook(t.Context(), "default", "issue_comment", "created")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var found bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "schemabot.webhook.unregistered_repository_ignored_total" {
				continue
			}
			found = true
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			require.Len(t, sum.DataPoints, 1)
			assert.Equal(t, int64(2), sum.DataPoints[0].Value)
			assertMetricAttribute(t, sum.DataPoints[0].Attributes, "environment", "unknown")
			assertMetricAttribute(t, sum.DataPoints[0].Attributes, "app_name", "default")
			assertMetricAttribute(t, sum.DataPoints[0].Attributes, "event_type", "issue_comment")
			assertMetricAttribute(t, sum.DataPoints[0].Attributes, "action", "created")
			_, hasRepository := sum.DataPoints[0].Attributes.Value("repository")
			assert.False(t, hasRepository, "the repository belongs in the caller's log, not a label")
		}
	}
	assert.True(t, found)
}

// An event type the counter folds to "unknown" is warned about once for the
// App. The warning has no repo field, because the counter records no
// repository.
func TestRecordUnregisteredRepositoryWebhookWarnsOnceWithoutRepo(t *testing.T) {
	seenUnknownWebhookMetricLabels = newUnknownLabelWarnings(maxUnknownWebhookMetricLabelWarnings)
	t.Cleanup(func() {
		seenUnknownWebhookMetricLabels = newUnknownLabelWarnings(maxUnknownWebhookMetricLabelWarnings)
	})

	var logs bytes.Buffer
	previousLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() {
		slog.SetDefault(previousLogger)
	})

	RecordUnregisteredRepositoryWebhook(t.Context(), "default", "new_event_type", "created")
	RecordUnregisteredRepositoryWebhook(t.Context(), "default", "new_event_type", "created")

	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	require.Len(t, lines, 1, "a value already warned about is not warned about again")
	var entry map[string]any
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &entry))
	assert.Equal(t, "webhook metric label normalized to unknown", entry["msg"])
	assert.Equal(t, "schemabot.webhook.unregistered_repository_ignored_total", entry["metric"])
	assert.Equal(t, "event_type", entry["label"])
	assert.Equal(t, "new_event_type", entry["value"])
	assert.Equal(t, "default", entry["app_name"])
	assert.Equal(t, "ignored", entry["event_status"])
	assert.NotContains(t, entry, "repo", "an empty repository is left out of the warning")
}

func TestRecordWebhookEventKnownObservedGitHubLabels(t *testing.T) {
	seenUnknownWebhookMetricLabels = newUnknownLabelWarnings(maxUnknownWebhookMetricLabelWarnings)
	t.Cleanup(func() {
		seenUnknownWebhookMetricLabels = newUnknownLabelWarnings(maxUnknownWebhookMetricLabelWarnings)
	})

	reader := metric.NewManualReader()
	mp := metric.NewMeterProvider(metric.WithReader(reader))
	previousProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	defer func() {
		otel.SetMeterProvider(previousProvider)
		require.NoError(t, mp.Shutdown(t.Context()))
	}()

	RecordWebhookEvent(t.Context(), "default", "check_suite", "requested", "octocat/hello-world", "ignored")
	RecordWebhookEvent(t.Context(), "default", "pull_request", "enqueued", "octocat/hello-world", "processed")
	RecordWebhookEvent(t.Context(), "default", "pull_request", "dequeued", "octocat/hello-world", "processed")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "schemabot.webhook.events_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				key := metricAttributeString(t, dp.Attributes, "event_type") + ":" +
					metricAttributeString(t, dp.Attributes, "action") + ":" +
					metricAttributeString(t, dp.Attributes, "status")
				got[key] = dp.Value
			}
		}
	}
	assert.Equal(t, map[string]int64{
		"check_suite:requested:ignored":   1,
		"pull_request:enqueued:processed": 1,
		"pull_request:dequeued:processed": 1,
	}, got)

	assert.Zero(t, len(seenUnknownWebhookMetricLabels.seen))
}

// Unknown event types come from request headers, so the set that keeps each
// one to a single warning stops growing at its limit. Past the limit the
// values are still counted under "unknown", the limit is logged once, and no
// value gets a warning of its own.
func TestUnknownWebhookLabelWarningsStayBounded(t *testing.T) {
	logs := captureUnknownLabelWarnings(t, 3)

	for i := range 10 {
		RecordWebhookEvent(t.Context(), "default", fmt.Sprintf("made_up_event_%d", i), "", "", "invalid_signature")
	}

	assert.Equal(t, 3, len(seenUnknownWebhookMetricLabels.seen), "the set stops growing at its limit")
	var perValue, limitReached int
	for line := range strings.Lines(logs.String()) {
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		switch entry["msg"] {
		case "webhook metric label normalized to unknown":
			perValue++
		case "webhook metric labels normalized to unknown reached the warning limit; later values are folded without a warning":
			limitReached++
		}
	}
	assert.Equal(t, 3, perValue, "only the values the set remembers get a warning")
	assert.Equal(t, 1, limitReached, "reaching the limit is logged once")
}

// A request whose origin is not proven chose its own event header, so its
// event type is counted under "unknown" without being remembered or logged.
func TestRecordUnverifiedWebhookEventFoldsWithoutAWarning(t *testing.T) {
	logs := captureUnknownLabelWarnings(t, maxUnknownWebhookMetricLabelWarnings)

	RecordUnverifiedWebhookEvent(t.Context(), "default", "made_up_event", "invalid_signature")
	RecordUnverifiedWebhookEvent(t.Context(), "default", "pull_request", "invalid_signature")

	assert.Zero(t, len(seenUnknownWebhookMetricLabels.seen), "an unverified event type is not remembered")
	assert.Empty(t, logs.String(), "an unverified event type is not logged")
}

// A verified delivery whose event header is literally "unknown" is still an
// event type the metrics do not know, so it gets the same single warning as
// any other.
func TestVerifiedWebhookEventNamedUnknownIsWarnedAbout(t *testing.T) {
	logs := captureUnknownLabelWarnings(t, maxUnknownWebhookMetricLabelWarnings)

	RecordWebhookEvent(t.Context(), "default", UnknownWebhookLabel, "", "org/repo", "accepted")

	assert.Equal(t, 1, strings.Count(logs.String(), "webhook metric label normalized to unknown"))
}

// A value is warned about once, however many repositories, Apps, and
// statuses it arrives with, and it takes one entry in the set. The warning
// keeps only the start of a long value, cut between runes.
func TestUnknownWebhookLabelIsWarnedAboutOncePerValue(t *testing.T) {
	logs := captureUnknownLabelWarnings(t, maxUnknownWebhookMetricLabelWarnings)
	longEvent := strings.Repeat("événement_", 20)

	for i := range 5 {
		RecordWebhookEvent(t.Context(), fmt.Sprintf("app-%d", i), longEvent, "", fmt.Sprintf("org/repo-%d", i), fmt.Sprintf("status_%d", i))
	}

	assert.Equal(t, 1, len(seenUnknownWebhookMetricLabels.seen))
	var warnings []map[string]any
	for line := range strings.Lines(logs.String()) {
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		warnings = append(warnings, entry)
	}
	require.Len(t, warnings, 1)
	assert.Equal(t, string([]rune(longEvent)[:maxLoggedUnknownLabelRunes-1])+"…", warnings[0]["value"])
	assert.Equal(t, "org/repo-0", warnings[0]["repo"])
}

// captureUnknownLabelWarnings gives the test a fresh warning set of the given
// size and returns the buffer the default logger writes to.
func captureUnknownLabelWarnings(t *testing.T, maxEntries int) *bytes.Buffer {
	t.Helper()
	seenUnknownWebhookMetricLabels = newUnknownLabelWarnings(maxEntries)
	t.Cleanup(func() {
		seenUnknownWebhookMetricLabels = newUnknownLabelWarnings(maxUnknownWebhookMetricLabelWarnings)
	})
	var logs bytes.Buffer
	previousLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() {
		slog.SetDefault(previousLogger)
	})
	return &logs
}

func assertMetricAttribute(t *testing.T, attrs attribute.Set, key string, want string) {
	t.Helper()
	got := metricAttributeString(t, attrs, key)
	assert.Equal(t, want, got)
}

func metricAttributeString(t *testing.T, attrs attribute.Set, key string) string {
	t.Helper()
	got, ok := attrs.Value(attribute.Key(key))
	require.True(t, ok)
	return got.AsString()
}
