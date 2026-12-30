package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
)

func TestSetupTelemetry(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	tel, err := SetupTelemetry(logger)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tel.Shutdown(t.Context())) })

	require.NotNil(t, tel.MetricsHandler)
	assert.Nil(t, tel.tracerProvider, "tracerProvider should be nil without OTLP endpoint")
}

func TestTelemetryResourceToleratesForeignSchemaURL(t *testing.T) {
	// A host binary embedding this server builds the base resource with its
	// own SDK, whose semantic-convention schema URL may differ from the one
	// this module pins. The service-name override must merge cleanly against
	// any such base instead of failing on a schema URL conflict.
	base := resource.NewWithAttributes(
		"https://opentelemetry.io/schemas/1.99.0",
		attribute.String("host.attr", "host-value"),
	)

	res, err := telemetryResource(base)
	require.NoError(t, err)
	require.NotNil(t, res)

	attrs := make(map[attribute.Key]string)
	for _, kv := range res.Attributes() {
		attrs[kv.Key] = kv.Value.String()
	}
	assert.Equal(t, "schemabot", attrs[semconv.ServiceNameKey], "service-name override must survive the merge")
	assert.Equal(t, "host-value", attrs["host.attr"], "base resource attributes must survive the merge")
	assert.Equal(t, "https://opentelemetry.io/schemas/1.99.0", res.SchemaURL(), "the base resource's schema URL is authoritative")
}

func TestSetupTelemetryWithOTLP(t *testing.T) {
	// Start a fake OTLP endpoint that records which paths receive data.
	var mu sync.Mutex
	receivedPaths := make(map[string]int)
	fakeOTLP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		receivedPaths[r.URL.Path]++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", fakeOTLP.URL)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	tel, err := SetupTelemetry(logger)
	require.NoError(t, err)

	require.NotNil(t, tel.MetricsHandler)
	assert.NotNil(t, tel.tracerProvider, "tracerProvider should be set with OTLP endpoint")

	// Record a metric so there's data to push.
	metrics.RecordPlan(t.Context(), "testrepo", "testdb", "pie", "staging", "success")

	// Create a trace span so there's trace data to push.
	tracer := otel.Tracer("test")
	_, span := tracer.Start(t.Context(), "test-span")
	span.End()

	// Shutdown flushes all pending data to the OTLP endpoint.
	require.NoError(t, tel.Shutdown(t.Context()))
	fakeOTLP.Close()

	mu.Lock()
	defer mu.Unlock()

	// OTLP HTTP exporter POSTs to /v1/metrics and /v1/traces.
	assert.Greater(t, receivedPaths["/v1/traces"], 0,
		"expected OTLP trace export to /v1/traces, got paths: %v", receivedPaths)
	assert.Greater(t, receivedPaths["/v1/metrics"], 0,
		"expected OTLP metric export to /v1/metrics, got paths: %v", receivedPaths)
}

func TestMetricsEndpoint(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	tel, err := SetupTelemetry(logger)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tel.Shutdown(t.Context())) })

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", tel.MetricsHandler)

	req := httptest.NewRequestWithContext(t.Context(), "GET", "/metrics", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Header().Get("Content-Type"), "text/plain")

	body := w.Body.String()
	assert.Contains(t, body, "target_info")
}

// A server managing a large fleet records one attribute set per repository on
// the GitHub rate limit gauges. Every set must reach the exporter: folding the
// excess into a single otel.metric.overflow series would leave an operator
// reading remaining budget during an incident with one arbitrary repository's
// value rather than the repository they asked about.
func TestMetricsCollectEveryAttributeSet(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	tel, err := SetupTelemetry(logger)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tel.Shutdown(t.Context())) })

	const repositories = 2500
	for i := range repositories {
		metrics.RecordGitHubRateLimit(t.Context(), metrics.GitHubRateLimitSample{
			Operation:  metrics.GitHubOperationFetchPullRequest,
			Resource:   metrics.GitHubRateLimitResourceCore,
			Repository: "org/repo-" + strconv.Itoa(i),
			Limit:      5000,
			Remaining:  int64(i),
			Used:       5000 - int64(i),
		})
	}

	req := httptest.NewRequestWithContext(t.Context(), "GET", "/metrics", nil)
	w := httptest.NewRecorder()
	tel.MetricsHandler.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)

	body := w.Body.String()
	assert.NotContains(t, body, "otel_metric_overflow",
		"attribute sets were folded into an overflow series instead of being collected")
	assert.Equal(t, repositories, strings.Count(body, "schemabot_github_rate_limit_remaining{"),
		"every repository should collect as its own series")
}

func TestRecordPlanMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordPlan(t.Context(), "testrepo", "testdb", "pie", "staging", "success")
	metrics.RecordPlan(t.Context(), "testrepo", "testdb", "pie", "staging", "success")
	metrics.RecordPlan(t.Context(), "testrepo", "testdb", "pie", "staging", "error")
	metrics.RecordPlan(t.Context(), "testrepo", "other", "bakery", "production", "success")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	// Find the plans counter and assert with metricdatatest (the OTel-recommended pattern).
	var plansMetric metricdata.Metrics
	var found bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "schemabot.plans.total" {
				plansMetric = m
				found = true
			}
		}
	}
	require.True(t, found, "schemabot.plans.total metric not found")

	want := metricdata.Metrics{
		Name:        "schemabot.plans.total",
		Description: "Total number of plan operations",
		Unit:        "{plan}",
		Data: metricdata.Sum[int64]{
			IsMonotonic: true,
			Temporality: metricdata.CumulativeTemporality,
			DataPoints: []metricdata.DataPoint[int64]{
				{
					Value:      2,
					Attributes: attribute.NewSet(attribute.String("repository", "testrepo"), attribute.String("database", "testdb"), attribute.String("deployment", "pie"), attribute.String("environment", "staging"), attribute.String("status", "success")),
				},
				{
					Value:      1,
					Attributes: attribute.NewSet(attribute.String("repository", "testrepo"), attribute.String("database", "testdb"), attribute.String("deployment", "pie"), attribute.String("environment", "staging"), attribute.String("status", "error")),
				},
				{
					Value:      1,
					Attributes: attribute.NewSet(attribute.String("repository", "testrepo"), attribute.String("database", "other"), attribute.String("deployment", "bakery"), attribute.String("environment", "production"), attribute.String("status", "success")),
				},
			},
		},
	}
	metricdatatest.AssertEqual(t, want, plansMetric, metricdatatest.IgnoreTimestamp())
}

func TestOtelHTTPMetrics(t *testing.T) {
	// otelhttp records body sizes only when the environment asks for them.
	t.Setenv("OTEL_GO_X_HTTP_METRICS_OPTIN", "http.server.request.body.size,http.server.response.body.size")
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	svc := newTestService()
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	handler := otelhttp.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		labeler, _ := otelhttp.LabelerFromContext(r.Context())
		labeler.Add(metrics.EnvironmentAttribute(""))
		mux.ServeHTTP(w, r)
	}), "schemabot")

	// Hit /health — the one route guaranteed to work with mock storage.
	req := httptest.NewRequestWithContext(t.Context(), "GET", "/health", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	// Verify otelhttp produced the standard HTTP server metrics.
	metricNames := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			metricNames[m.Name] = true
		}
	}
	assert.True(t, metricNames["http.server.request.duration"], "expected http.server.request.duration metric")
	assert.True(t, metricNames["http.server.request.body.size"], "expected http.server.request.body.size metric")
	assert.True(t, metricNames["http.server.response.body.size"], "expected http.server.response.body.size metric")

	// Verify HTTP server metrics have expected attributes.
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if !strings.HasPrefix(m.Name, "http.server.") {
				continue
			}
			assertMetricDataPointsHaveEnvironment(t, m)
			if m.Name != "http.server.request.duration" {
				continue
			}
			hist, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			assert.GreaterOrEqual(t, len(hist.DataPoints), 1, "expected at least one data point for %s", m.Name)

			for _, dp := range hist.DataPoints {
				_, hasMethod := dp.Attributes.Value(attribute.Key("http.request.method"))
				assert.True(t, hasMethod, "expected http.request.method attribute on %s data point", m.Name)
				_, hasStatus := dp.Attributes.Value(attribute.Key("http.response.status_code"))
				assert.True(t, hasStatus, "expected http.response.status_code attribute on %s data point", m.Name)
			}
		}
	}
}

// collectMetricNames returns all metric names from the reader.
func collectMetricNames(t *testing.T, reader *sdkmetric.ManualReader) map[string]bool {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	names := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			names[m.Name] = true
		}
	}
	return names
}

func TestSchemaBotMetricsIncludeEnvironmentAttribute(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordPlan(t.Context(), "org/repo", "mydb", "pie", "staging", "success")
	metrics.RecordPlanDuration(t.Context(), time.Second, "org/repo", "mydb", "pie", "staging", "success")
	metrics.RecordApply(t.Context(), "org/repo", "mydb", "pie", "staging", "success")
	metrics.RecordApplyDuration(t.Context(), time.Second, "org/repo", "mydb", "pie", "staging", "success")
	metrics.RecordSchemaFreshnessRejected(t.Context(), "apply", "staging")
	metrics.RecordStalePlanRejected(t.Context(), "staging")
	metrics.RecordSourcePolicyBlock(t.Context(), "plan", "mydb", "staging", "unauthorized_repo")
	metrics.RecordPRCommandActorAuthorization(t.Context(), "apply", "mydb", "staging", "org/repo", "allowed", "allowed_admin_user")
	metrics.RecordCheckOwnershipMiss(t.Context(), "apply_finished", "org/repo", "mydb", "mysql", "pie", "staging")
	metrics.AdjustActiveApplies(t.Context(), 1, "mydb", "pie", "staging")
	metrics.RecordControlOperation(t.Context(), "stop", "mydb", "pie", "staging", "success")
	metrics.RecordRemoteDeploymentHealth(t.Context(), "pie", "staging", true)
	metrics.RecordRemoteDeploymentHealthCheck(t.Context(), "pie", "staging", "success", "healthy")
	metrics.RecordLockOperation(t.Context(), "acquire", "mydb", "success")
	metrics.RecordOperatorResume(t.Context(), "mydb", "pie", "staging", "running")
	metrics.RecordOperatorResumeFailure(t.Context(), "mydb", "pie", "staging", "no_client")
	metrics.RecordOperatorClaimFailure(t.Context(), "expire_retryable_error")
	metrics.RecordOperatorClaimDuration(t.Context(), time.Second, "mydb", "pie", "staging", "running")
	metrics.RecordSchemaRequestError(t.Context(), "org/repo", "apply", "mydb", "staging", "invalid_config")
	metrics.RecordGitHubRequest(t.Context(), metrics.GitHubRequestSample{
		Operation:  metrics.GitHubOperationFetchPullRequest,
		Category:   metrics.GitHubRequestCategoryRead,
		Resource:   metrics.GitHubRateLimitResourceCore,
		Status:     metrics.GitHubRequestStatusSuccess,
		Repository: "org/repo",
	})
	metrics.RecordGitHubRateLimit(t.Context(), metrics.GitHubRateLimitSample{
		Operation:  metrics.GitHubOperationFetchPullRequest,
		Resource:   metrics.GitHubRateLimitResourceCore,
		Repository: "org/repo",
		Limit:      100,
		Remaining:  99,
		Used:       1,
	})
	metrics.RecordWebhookEvent(t.Context(), "default", "issue_comment", "created", "org/repo", "processed")
	metrics.RecordStatusCheckOperation(t.Context(), metrics.StatusCheckOperation{
		Operation:  "aggregate_check_sync",
		Repository: "org/repo",
		Status:     "blocked",
	})

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var checked int
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if !strings.HasPrefix(m.Name, "schemabot.") {
				continue
			}
			checked++
			assertMetricDataPointsHaveEnvironment(t, m)
			if metricHasDeploymentAttribute(m.Name) {
				assertMetricDataPointsHaveDeployment(t, m)
			}
		}
	}
	require.NotZero(t, checked, "expected SchemaBot metrics to be collected")
}

func metricHasDeploymentAttribute(metricName string) bool {
	switch metricName {
	case "schemabot.plans.total",
		"schemabot.plan.duration_seconds",
		"schemabot.applies.total",
		"schemabot.apply.duration_seconds",
		"schemabot.check_ownership_misses_total",
		"schemabot.active_applies",
		"schemabot.control_operations_total",
		"schemabot.remote_deployment.health",
		"schemabot.remote_deployment.health_checks_total",
		"schemabot.operator.resumed_total",
		"schemabot.operator.resume_failures_total",
		"schemabot.operator.claim_duration_seconds",
		"schemabot.scheduler.resumed_total",
		"schemabot.scheduler.resume_failures_total",
		"schemabot.scheduler.claim_duration_seconds":
		return true
	default:
		return false
	}
}

func assertMetricDataPointsHaveEnvironment(t *testing.T, m metricdata.Metrics) {
	t.Helper()
	switch data := m.Data.(type) {
	case metricdata.Sum[int64]:
		for _, dp := range data.DataPoints {
			assertMetricAttributesHaveEnvironment(t, m.Name, dp.Attributes)
		}
	case metricdata.Gauge[int64]:
		for _, dp := range data.DataPoints {
			assertMetricAttributesHaveEnvironment(t, m.Name, dp.Attributes)
		}
	case metricdata.Histogram[float64]:
		for _, dp := range data.DataPoints {
			assertMetricAttributesHaveEnvironment(t, m.Name, dp.Attributes)
		}
	case metricdata.Histogram[int64]:
		for _, dp := range data.DataPoints {
			assertMetricAttributesHaveEnvironment(t, m.Name, dp.Attributes)
		}
	default:
		t.Fatalf("unsupported metric data type %T for %s", m.Data, m.Name)
	}
}

func assertMetricAttributesHaveEnvironment(t *testing.T, metricName string, attrs attribute.Set) {
	t.Helper()
	environment, ok := attrs.Value(attribute.Key("environment"))
	require.True(t, ok, "%s metric data point missing environment attribute: %v", metricName, attrs)
	assert.NotEmpty(t, environment.AsString(), "%s metric environment attribute must be non-empty", metricName)
}

func assertMetricDataPointsHaveDeployment(t *testing.T, m metricdata.Metrics) {
	t.Helper()
	switch data := m.Data.(type) {
	case metricdata.Sum[int64]:
		for _, dp := range data.DataPoints {
			assertMetricAttributesHaveDeployment(t, m.Name, dp.Attributes)
		}
	case metricdata.Gauge[int64]:
		for _, dp := range data.DataPoints {
			assertMetricAttributesHaveDeployment(t, m.Name, dp.Attributes)
		}
	case metricdata.Histogram[float64]:
		for _, dp := range data.DataPoints {
			assertMetricAttributesHaveDeployment(t, m.Name, dp.Attributes)
		}
	case metricdata.Histogram[int64]:
		for _, dp := range data.DataPoints {
			assertMetricAttributesHaveDeployment(t, m.Name, dp.Attributes)
		}
	default:
		t.Fatalf("unsupported metric data type %T for %s", m.Data, m.Name)
	}
}

func assertMetricAttributesHaveDeployment(t *testing.T, metricName string, attrs attribute.Set) {
	t.Helper()
	deployment, ok := attrs.Value(attribute.Key("deployment"))
	require.True(t, ok, "%s metric data point missing deployment attribute: %v", metricName, attrs)
	assert.NotEmpty(t, deployment.AsString(), "%s metric deployment attribute must be non-empty", metricName)
}

func TestRecordApplyMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordApply(t.Context(), "testrepo", "mydb", "pie", "staging", "success")
	metrics.RecordApply(t.Context(), "testrepo", "mydb", "pie", "staging", "error")
	metrics.RecordApply(t.Context(), "testrepo", "mydb", "pie", "staging", "conflict")
	metrics.RecordApplyDuration(t.Context(), 2*time.Second, "testrepo", "mydb", "pie", "staging", "success")

	names := collectMetricNames(t, reader)
	assert.True(t, names["schemabot.applies.total"], "expected schemabot.applies.total")
	assert.True(t, names["schemabot.apply.duration_seconds"], "expected schemabot.apply.duration_seconds")
}

func TestRecordCheckOwnershipMissMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordCheckOwnershipMiss(t.Context(), "apply_finished", "org/repo", "mydb", "mysql", "pie", "staging")
	metrics.RecordCheckOwnershipMiss(t.Context(), "rollback_finished", "org/repo", "mydb", "mysql", "pie", "staging")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var found bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "schemabot.check_ownership_misses_total" {
				found = true
				sum, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				assert.Len(t, sum.DataPoints, 2, "expected one data point per operation")
			}
		}
	}
	assert.True(t, found, "schemabot.check_ownership_misses_total metric not found")
}

func TestRecordSourcePolicyBlockMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordSourcePolicyBlock(t.Context(), "plan", "mydb", "staging", "unauthorized_repo")
	metrics.RecordSourcePolicyBlock(t.Context(), "apply", "mydb", "production", "missing_database_config")
	metrics.RecordSourcePolicyBlock(t.Context(), "not_real", "mydb", "staging", "not_real")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var found bool
	var sawUnknown bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "schemabot.source_policy.blocks_total" {
				continue
			}
			found = true
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			assert.Len(t, sum.DataPoints, 3, "expected one data point per operation/reason attribute set")
			for _, dp := range sum.DataPoints {
				operation, hasOperation := dp.Attributes.Value(attribute.Key("operation"))
				reason, hasReason := dp.Attributes.Value(attribute.Key("reason"))
				require.True(t, hasOperation)
				require.True(t, hasReason)
				if operation.AsString() == "unknown" && reason.AsString() == "unknown" {
					sawUnknown = true
				}
			}
		}
	}
	assert.True(t, found, "schemabot.source_policy.blocks_total metric not found")
	assert.True(t, sawUnknown, "expected unknown operation and reason to be normalized")
}

func TestRecordPRCommandActorAuthorizationMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordPRCommandActorAuthorization(t.Context(), "apply", "mydb", "staging", "org/repo", "allowed", "allowed_admin_user")
	metrics.RecordPRCommandActorAuthorization(t.Context(), "apply_confirm", "mydb", "production", "org/repo", "denied", "not_authorized")
	metrics.RecordPRCommandActorAuthorization(t.Context(), "not_real", "mydb", "staging", "org/repo", "not_real", "not_real")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var found bool
	var sawUnknown bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "schemabot.pr_command_actor_authorization.total" {
				continue
			}
			found = true
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			assert.Len(t, sum.DataPoints, 3, "expected one data point per command/status/reason attribute set")
			for _, dp := range sum.DataPoints {
				command, hasCommand := dp.Attributes.Value(attribute.Key("command"))
				status, hasStatus := dp.Attributes.Value(attribute.Key("status"))
				reason, hasReason := dp.Attributes.Value(attribute.Key("reason"))
				require.True(t, hasCommand)
				require.True(t, hasStatus)
				require.True(t, hasReason)
				if command.AsString() == "unknown" && status.AsString() == "unknown" && reason.AsString() == "unknown" {
					sawUnknown = true
				}
			}
		}
	}
	assert.True(t, found, "schemabot.pr_command_actor_authorization.total metric not found")
	assert.True(t, sawUnknown, "expected unknown command, status, and reason to be normalized")
}

func TestRecordStatusCheckOperationMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordStatusCheckOperation(t.Context(), metrics.StatusCheckOperation{
		Operation:   "aggregate_check_sync",
		Repository:  "org/repo",
		Environment: "staging",
		Status:      "blocked",
	})
	metrics.RecordStatusCheckOperation(t.Context(), metrics.StatusCheckOperation{
		Operation:    "stale_check_cleanup",
		Repository:   "org/repo",
		Database:     "mydb",
		DatabaseType: "mysql",
		Environment:  "staging",
		Status:       "success",
	})
	metrics.RecordStatusCheckOperation(t.Context(), metrics.StatusCheckOperation{
		Operation:   "schema_config_environment_validation",
		Repository:  "org/repo",
		Environment: "staging",
		Status:      "error",
	})
	metrics.RecordStatusCheckOperation(t.Context(), metrics.StatusCheckOperation{
		Operation:    "not_real",
		Repository:   "org/repo",
		Database:     "mydb",
		DatabaseType: "mysql",
		Environment:  "staging",
		Status:       "not_real",
	})

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var found bool
	var sawUnknown bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "schemabot.status_check_operations_total" {
				continue
			}
			found = true
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			assert.Len(t, sum.DataPoints, 4, "expected one data point per operation/status attribute set")
			for _, dp := range sum.DataPoints {
				operation, hasOperation := dp.Attributes.Value(attribute.Key("operation"))
				status, hasStatus := dp.Attributes.Value(attribute.Key("status"))
				require.True(t, hasOperation)
				require.True(t, hasStatus)
				if operation.AsString() == "unknown" && status.AsString() == "unknown" {
					sawUnknown = true
				}
			}
		}
	}
	assert.True(t, found, "schemabot.status_check_operations_total metric not found")
	assert.True(t, sawUnknown, "expected unknown operation and status to be normalized")
}

func TestRecordPlanDurationMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordPlanDuration(t.Context(), 500*time.Millisecond, "testrepo", "mydb", "pie", "staging", "success")

	names := collectMetricNames(t, reader)
	assert.True(t, names["schemabot.plan.duration_seconds"], "expected schemabot.plan.duration_seconds")
}

func TestRecordWebhookEventMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordWebhookEvent(t.Context(), "default", "issue_comment", "created", "org/repo", "processed")
	metrics.RecordWebhookEvent(t.Context(), "default", "pull_request", "opened", "org/repo", "processed")
	metrics.RecordWebhookEvent(t.Context(), "default", "pull_request", "closed", "org/repo", "processed")
	metrics.RecordWebhookEvent(t.Context(), "default", "push", "", "org/repo", "ignored")
	metrics.RecordWebhookEvent(t.Context(), "default", "pull_request_review", "submitted", "org/repo", "ignored")
	metrics.RecordWebhookEvent(t.Context(), "default", "issues", "edited", "org/repo", "ignored")
	metrics.RecordWebhookEvent(t.Context(), "default", "ping", "", "", "ignored")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var found bool
	var sawPush, sawPullRequestReview, sawIssues bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "schemabot.webhook.events_total" {
				found = true
				sum, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				assert.Len(t, sum.DataPoints, 7, "expected 7 data points (one per event_type/action/status combo)")
				for _, dp := range sum.DataPoints {
					eventType, ok := dp.Attributes.Value("event_type")
					require.True(t, ok)
					action, _ := dp.Attributes.Value("action")
					switch eventType.AsString() {
					case "push":
						sawPush = true
						assert.Empty(t, action.AsString())
					case "pull_request_review":
						sawPullRequestReview = true
						assert.Equal(t, "submitted", action.AsString())
					case "issues":
						sawIssues = true
						assert.Equal(t, "edited", action.AsString())
					case "unknown":
						t.Fatalf("expected subscribed webhook events to keep their event_type label: %+v", dp.Attributes)
					}
				}
			}
		}
	}
	assert.True(t, found, "schemabot.webhook.events_total metric not found")
	assert.True(t, sawPush, "push event should not be normalized to unknown")
	assert.True(t, sawPullRequestReview, "pull_request_review event should not be normalized to unknown")
	assert.True(t, sawIssues, "issues event should not be normalized to unknown")
}

func TestRecordControlOperationMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordControlOperation(t.Context(), "cutover", "mydb", "pie", "staging", "success")
	metrics.RecordControlOperation(t.Context(), "stop", "mydb", "pie", "staging", "success")
	metrics.RecordControlOperation(t.Context(), "start", "mydb", "pie", "staging", "error")

	names := collectMetricNames(t, reader)
	assert.True(t, names["schemabot.control_operations_total"], "expected schemabot.control_operations_total")
}

func TestRecordLockOperationMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordLockOperation(t.Context(), "acquire", "mydb", "success")
	metrics.RecordLockOperation(t.Context(), "acquire", "mydb", "conflict")
	metrics.RecordLockOperation(t.Context(), "release", "mydb", "success")

	names := collectMetricNames(t, reader)
	assert.True(t, names["schemabot.lock_operations_total"], "expected schemabot.lock_operations_total")
}

func TestRecordOperatorMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordOperatorResume(t.Context(), "testdb", "pie", "staging", "running")
	metrics.RecordOperatorResumeFailure(t.Context(), "testdb", "pie", "staging", "no_client")
	metrics.RecordOperatorResumeFailure(t.Context(), "testdb", "pie", "staging", "lease_lost")
	metrics.RecordOperatorClaimFailure(t.Context(), "expire_retryable_error")
	metrics.RecordOperatorClaimFailure(t.Context(), "missing_lease_token")
	metrics.RecordOperatorClaimFailure(t.Context(), "operation_parent_not_claimable")
	metrics.RecordOperatorClaimFailure(t.Context(), "operation_lease_release_error")
	metrics.RecordOperatorClaimFailure(t.Context(), "stranded_reaper_error")
	metrics.RecordOperatorClaimDuration(t.Context(), 50*time.Millisecond, "testdb", "pie", "staging", "running")
	metrics.RecordOperatorStrandedOperationReaped(t.Context(), "testdb", "pie", "staging", state.Apply.Completed)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	names := make(map[string]bool)
	var sawExpireRetryableError bool
	var sawStrandedReaperError bool
	var sawMissingLeaseToken bool
	var sawLeaseLost bool
	var sawOperationParentNotClaimable bool
	var sawOperationLeaseReleaseError bool
	var sawStrandedParentState bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			names[m.Name] = true
			if m.Name == "schemabot.operator.stranded_operations_reaped_total" {
				sum, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				for _, dp := range sum.DataPoints {
					parentState, hasParentState := dp.Attributes.Value(attribute.Key("parent_state"))
					require.True(t, hasParentState, "a reaped stranded operation must say which parent outcome it mirrored")
					if parentState.AsString() == state.Apply.Completed {
						sawStrandedParentState = true
					}
				}
				continue
			}
			if m.Name != "schemabot.operator.claim_failures_total" && m.Name != "schemabot.operator.resume_failures_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				reason, hasReason := dp.Attributes.Value(attribute.Key("reason"))
				require.True(t, hasReason)
				switch reason.AsString() {
				case "expire_retryable_error":
					sawExpireRetryableError = true
				case "stranded_reaper_error":
					sawStrandedReaperError = true
				case "missing_lease_token":
					sawMissingLeaseToken = true
				case "lease_lost":
					sawLeaseLost = true
				case "operation_parent_not_claimable":
					sawOperationParentNotClaimable = true
				case "operation_lease_release_error":
					sawOperationLeaseReleaseError = true
				}
			}
		}
	}
	assert.True(t, names["schemabot.operator.resumed_total"], "expected schemabot.operator.resumed_total")
	assert.True(t, names["schemabot.operator.resume_failures_total"], "expected schemabot.operator.resume_failures_total")
	assert.True(t, names["schemabot.operator.claim_failures_total"], "expected schemabot.operator.claim_failures_total")
	assert.True(t, names["schemabot.operator.claim_duration_seconds"], "expected schemabot.operator.claim_duration_seconds")
	// Deprecated scheduler-named aliases are dual-emitted for one release.
	assert.True(t, names["schemabot.scheduler.resumed_total"], "expected deprecated schemabot.scheduler.resumed_total alias")
	assert.True(t, names["schemabot.scheduler.resume_failures_total"], "expected deprecated schemabot.scheduler.resume_failures_total alias")
	assert.True(t, names["schemabot.scheduler.claim_failures_total"], "expected deprecated schemabot.scheduler.claim_failures_total alias")
	assert.True(t, names["schemabot.scheduler.claim_duration_seconds"], "expected deprecated schemabot.scheduler.claim_duration_seconds alias")
	assert.True(t, names["schemabot.operator.stranded_operations_reaped_total"], "expected schemabot.operator.stranded_operations_reaped_total")
	assert.True(t, sawStrandedParentState, "expected the reaped stranded operation to carry its parent's outcome as parent_state")
	assert.True(t, sawExpireRetryableError, "expected expire_retryable_error claim failure reason to be preserved")
	assert.True(t, sawStrandedReaperError, "expected stranded_reaper_error claim failure reason to be preserved")
	assert.True(t, sawMissingLeaseToken, "expected missing_lease_token claim failure reason to be preserved")
	assert.True(t, sawLeaseLost, "expected lease_lost resume failure reason to be recorded")
	assert.True(t, sawOperationParentNotClaimable, "expected operation_parent_not_claimable claim failure reason to be preserved, not collapsed to unknown")
	assert.True(t, sawOperationLeaseReleaseError, "expected operation_lease_release_error claim failure reason to be preserved, not collapsed to unknown")
}

func TestRecordRemoteDeploymentHealthMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	metrics.RecordRemoteDeploymentHealth(t.Context(), "pie", "staging", true)
	metrics.RecordRemoteDeploymentHealth(t.Context(), "sled", "staging", false)
	metrics.RecordRemoteDeploymentHealthCheck(t.Context(), "pie", "staging", "success", "healthy")
	metrics.RecordRemoteDeploymentHealthCheck(t.Context(), "sled", "staging", "error", "unavailable")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var sawHealthyGauge, sawUnhealthyGauge, sawHealthCheckCounter bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch m.Name {
			case "schemabot.remote_deployment.health":
				gauge, ok := m.Data.(metricdata.Gauge[int64])
				require.True(t, ok)
				for _, dp := range gauge.DataPoints {
					deployment, hasDeployment := dp.Attributes.Value(attribute.Key("deployment"))
					require.True(t, hasDeployment)
					environment, hasEnvironment := dp.Attributes.Value(attribute.Key("environment"))
					require.True(t, hasEnvironment)
					assert.Equal(t, "staging", environment.AsString())
					switch deployment.AsString() {
					case "pie":
						assert.Equal(t, int64(1), dp.Value)
						sawHealthyGauge = true
					case "sled":
						assert.Equal(t, int64(0), dp.Value)
						sawUnhealthyGauge = true
					}
				}
			case "schemabot.remote_deployment.health_checks_total":
				sum, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				assert.Len(t, sum.DataPoints, 2)
				sawHealthCheckCounter = true
			}
		}
	}
	assert.True(t, sawHealthyGauge, "expected healthy deployment gauge")
	assert.True(t, sawUnhealthyGauge, "expected unhealthy deployment gauge")
	assert.True(t, sawHealthCheckCounter, "expected health check counter")
}

// setupTraceTest creates an in-memory trace exporter and configures the global
// TracerProvider. Returns the exporter for span inspection.
func setupTraceTest(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	prevTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		if err := tp.Shutdown(t.Context()); err != nil {
			t.Logf("tracer shutdown: %v", err)
		}
	})
	return exporter
}

// findSpan returns the first span with the given name, or nil.
func findSpan(spans tracetest.SpanStubs, name string) *tracetest.SpanStub {
	for i := range spans {
		if spans[i].Name == name {
			return &spans[i]
		}
	}
	return nil
}

// spanAttrs returns a map of string attribute values from a span.
func spanAttrs(s *tracetest.SpanStub) map[string]string {
	attrs := make(map[string]string)
	for _, a := range s.Attributes {
		attrs[string(a.Key)] = a.Value.String()
	}
	return attrs
}

func TestExecutePlanTrace(t *testing.T) {
	exporter := setupTraceTest(t)

	svc := newTestService()

	// ExecutePlan will fail (mock tern client), but the span is still recorded.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, _ = svc.ExecutePlan(ctx, PlanRequest{
		Database:    "testdb",
		Environment: "staging",
		Type:        "mysql",
	})

	s := findSpan(exporter.GetSpans(), "ExecutePlan")
	require.NotNil(t, s, "expected ExecutePlan span")

	attrs := spanAttrs(s)
	assert.Equal(t, "testdb", attrs["database"])
	assert.Equal(t, "staging", attrs["environment"])
	assert.Equal(t, "mysql", attrs["type"])
}

// mockPlanStore returns nil for all lookups, simulating "plan not found".
type mockPlanStore struct{}

func (m *mockPlanStore) Create(context.Context, *storage.Plan) (int64, error)      { return 0, nil }
func (m *mockPlanStore) Get(context.Context, string) (*storage.Plan, error)        { return nil, nil }
func (m *mockPlanStore) GetByID(context.Context, int64) (*storage.Plan, error)     { return nil, nil }
func (m *mockPlanStore) GetByLock(context.Context, int64) ([]*storage.Plan, error) { return nil, nil }
func (m *mockPlanStore) GetByPR(context.Context, string, int) ([]*storage.Plan, error) {
	return nil, nil
}
func (m *mockPlanStore) List(context.Context, storage.ListPlansOptions) ([]*storage.Plan, error) {
	return nil, nil
}
func (m *mockPlanStore) UpdateRoute(context.Context, string, string, string, string) error {
	return nil
}
func (m *mockPlanStore) MarkShown(context.Context, []string) error   { return nil }
func (m *mockPlanStore) MarkPosting(context.Context, []string) error { return nil }
func (m *mockPlanStore) MarkPostingUnlessNewerPosting(context.Context, []string, *storage.Plan) (string, error) {
	return "", nil
}
func (m *mockPlanStore) ClearPosting(context.Context, []string) error  { return nil }
func (m *mockPlanStore) Delete(context.Context, int64) error           { return nil }
func (m *mockPlanStore) DeleteByPR(context.Context, string, int) error { return nil }

// mockStorageWithPlans wraps mockStorage but returns a real PlanStore.
type mockStorageWithPlans struct {
	mockStorage
}

func (m *mockStorageWithPlans) Plans() storage.PlanStore { return &mockPlanStore{} }

func TestExecuteApplyTrace(t *testing.T) {
	exporter := setupTraceTest(t)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithPlans{}, testServerConfig(), nil, logger)

	// ExecuteApply returns "plan not found" — no panic, span is recorded cleanly.
	_, _, err := svc.ExecuteApply(t.Context(), ApplyRequest{
		PlanID:      "nonexistent",
		Environment: "staging",
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "plan not found")

	s := findSpan(exporter.GetSpans(), "ExecuteApply")
	require.NotNil(t, s, "expected ExecuteApply span")

	attrs := spanAttrs(s)
	assert.Equal(t, "nonexistent", attrs["plan_id"])
	assert.Equal(t, "staging", attrs["environment"])
}

// A drive that could not record a task's terminal outcome wrote nothing on top
// of it, and the next claim settles the apply from the stored task rows. The
// operator counts that exit under its own resume failure reason, so a verdict
// write storage keeps refusing shows as a rate of task_verdict_refused rather
// than blending into resume_error. The same refusal caused by a lost lease is
// the lost lease, and one during shutdown is not counted.
func TestResumeClaimedApplyCountsARefusedTaskVerdict(t *testing.T) {
	refused := fmt.Errorf("%w: record cancelled task verdicts for apply apply-42 (database appdb): storage unavailable", tern.ErrTaskVerdictRefused)
	cases := []struct {
		name        string
		resumeErr   error
		cancelCtx   bool
		wantReasons []string
	}{
		{
			name:        "a refused task verdict",
			resumeErr:   refused,
			wantReasons: []string{"task_verdict_refused"},
		},
		{
			name:        "a refusal caused by a lost lease is counted as the lost lease",
			resumeErr:   fmt.Errorf("%w: record failed task verdicts for apply apply-42 (database appdb): %w", tern.ErrTaskVerdictRefused, storage.ErrApplyLeaseLost),
			wantReasons: []string{"lease_lost"},
		},
		{
			name:      "a refusal during shutdown is not counted",
			resumeErr: refused,
			cancelCtx: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			prevMP := otel.GetMeterProvider()
			otel.SetMeterProvider(mp)
			cleanupCtx := context.WithoutCancel(t.Context())
			t.Cleanup(func() {
				otel.SetMeterProvider(prevMP)
				require.NoError(t, mp.Shutdown(cleanupCtx))
			})
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			svc := New(&mockStorageWithApplyStores{
				plans:   &staticPlanStore{},
				applies: &staticApplyStore{},
			}, &ServerConfig{}, map[string]tern.Client{
				"east/staging": &mockTernClient{resumeErr: tc.resumeErr},
			}, logger)
			apply := &storage.Apply{
				ID: 42, ApplyIdentifier: "apply-42", Database: "appdb",
				Deployment: "east", Environment: "staging", State: state.Apply.Running,
			}
			ctx := t.Context()
			if tc.cancelCtx {
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelled
			}

			resumed, err := svc.resumeClaimedApply(ctx, 1, apply, 0, "")

			require.ErrorIs(t, err, tern.ErrTaskVerdictRefused)
			assert.False(t, resumed)
			var rm metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &rm))
			var reasons []string
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if m.Name != "schemabot.operator.resume_failures_total" {
						continue
					}
					sum, ok := m.Data.(metricdata.Sum[int64])
					require.True(t, ok)
					for _, dp := range sum.DataPoints {
						reason, _ := dp.Attributes.Value(attribute.Key("reason"))
						reasons = append(reasons, reason.AsString())
					}
				}
			}
			assert.Equal(t, tc.wantReasons, reasons)
		})
	}
}

// A drive whose finalizer paused for a retry stored the pause on the operation
// row and returned without error, so the operator counts it as a resume of the
// state it was claimed from and records no resume failure: a pause is the
// rollout waiting, not the drive failing, and a dashboard must not show a
// retrying finalizer as a resume_error rate.
func TestResumeClaimedApplyCountsAStoredFinalizerPauseAsAResume(t *testing.T) {
	cases := []struct {
		name          string
		previousState string
	}{
		{name: "first claim of a running rollout", previousState: state.Apply.Running},
		{name: "retry claim of a paused rollout", previousState: state.Apply.FailedRetryable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			prevMP := otel.GetMeterProvider()
			otel.SetMeterProvider(mp)
			cleanupCtx := context.WithoutCancel(t.Context())
			t.Cleanup(func() {
				otel.SetMeterProvider(prevMP)
				require.NoError(t, mp.Shutdown(cleanupCtx))
			})
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			svc := New(&mockStorageWithApplyStores{
				plans:   &staticPlanStore{},
				applies: &staticApplyStore{},
			}, &ServerConfig{}, map[string]tern.Client{
				"east/staging": &mockTernClient{},
			}, logger)
			apply := &storage.Apply{
				ID: 42, ApplyIdentifier: "apply-42", Database: "appdb",
				Deployment: "east", Environment: "staging", State: tc.previousState,
			}

			resumed, err := svc.resumeClaimedApply(t.Context(), 1, apply, 0, "")

			require.NoError(t, err)
			assert.True(t, resumed)
			var rm metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &rm))
			var resumedPrevious []string
			var failureReasons []string
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					switch m.Name {
					case "schemabot.operator.resumed_total":
						sum, ok := m.Data.(metricdata.Sum[int64])
						require.True(t, ok)
						for _, dp := range sum.DataPoints {
							previous, _ := dp.Attributes.Value(attribute.Key("previous_state"))
							resumedPrevious = append(resumedPrevious, previous.AsString())
							assert.Equal(t, int64(1), dp.Value)
						}
					case "schemabot.operator.resume_failures_total":
						sum, ok := m.Data.(metricdata.Sum[int64])
						require.True(t, ok)
						for _, dp := range sum.DataPoints {
							reason, _ := dp.Attributes.Value(attribute.Key("reason"))
							failureReasons = append(failureReasons, reason.AsString())
						}
					}
				}
			}
			assert.Equal(t, []string{tc.previousState}, resumedPrevious)
			assert.Empty(t, failureReasons)
		})
	}
}

// A drive that stored the apply's terminal outcome and then could not answer a
// request owed after it is counted under its own resume failure reason, so a
// settlement storage keeps refusing shows as a rate of post_terminal_reconcile
// rather than blending into resume_error. The same failure caused by a lost
// lease is the lost lease, and one during shutdown is not counted.
func TestResumeClaimedApplyCountsAPostTerminalReconcile(t *testing.T) {
	refused := fmt.Errorf("%w: complete start of apply apply-42: storage unavailable", tern.ErrPostTerminalReconcile)
	cases := []struct {
		name        string
		resumeErr   error
		cancelCtx   bool
		wantReasons []string
	}{
		{
			name:        "a refused post-terminal answer",
			resumeErr:   refused,
			wantReasons: []string{"post_terminal_reconcile"},
		},
		{
			name:        "a refusal caused by a lost lease is counted as the lost lease",
			resumeErr:   fmt.Errorf("%w: complete start of apply apply-42: %w", tern.ErrPostTerminalReconcile, storage.ErrApplyLeaseLost),
			wantReasons: []string{"lease_lost"},
		},
		{
			name:      "a refusal during shutdown is not counted",
			resumeErr: refused,
			cancelCtx: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			prevMP := otel.GetMeterProvider()
			otel.SetMeterProvider(mp)
			cleanupCtx := context.WithoutCancel(t.Context())
			t.Cleanup(func() {
				otel.SetMeterProvider(prevMP)
				require.NoError(t, mp.Shutdown(cleanupCtx))
			})
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			svc := New(&mockStorageWithApplyStores{
				plans:   &staticPlanStore{},
				applies: &staticApplyStore{},
			}, &ServerConfig{}, map[string]tern.Client{
				"east/staging": &mockTernClient{resumeErr: tc.resumeErr},
			}, logger)
			apply := &storage.Apply{
				ID: 42, ApplyIdentifier: "apply-42", Database: "appdb",
				Deployment: "east", Environment: "staging", State: state.Apply.Running,
			}
			ctx := t.Context()
			if tc.cancelCtx {
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelled
			}

			resumed, err := svc.resumeClaimedApply(ctx, 1, apply, 0, "")

			require.ErrorIs(t, err, tern.ErrPostTerminalReconcile)
			assert.False(t, resumed)
			var rm metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &rm))
			var reasons []string
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if m.Name != "schemabot.operator.resume_failures_total" {
						continue
					}
					sum, ok := m.Data.(metricdata.Sum[int64])
					require.True(t, ok)
					for _, dp := range sum.DataPoints {
						reason, _ := dp.Attributes.Value(attribute.Key("reason"))
						reasons = append(reasons, reason.AsString())
					}
				}
			}
			assert.Equal(t, tc.wantReasons, reasons)
		})
	}
}

// A drive that re-sent a lost dispatch and got no verdict wrote nothing, and
// the next claim re-sends the same idempotency key. The operator counts that
// exit under its own resume failure reason, so a data plane that keeps giving
// no answer shows as a rate of remote_dispatch_unresolved rather than blending
// into resume_error. One during shutdown is not counted.
func TestResumeClaimedApplyCountsAnUnresolvedDispatchReplay(t *testing.T) {
	unresolved := fmt.Errorf("%w: apply queued gRPC apply apply-42: rpc error: code = Unavailable desc = data plane restarting", tern.ErrRemoteDispatchUnresolved)
	cases := []struct {
		name        string
		cancelCtx   bool
		wantReasons []string
	}{
		{
			name:        "a replay without a verdict",
			wantReasons: []string{"remote_dispatch_unresolved"},
		},
		{
			name:      "a replay during shutdown is not counted",
			cancelCtx: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			prevMP := otel.GetMeterProvider()
			otel.SetMeterProvider(mp)
			cleanupCtx := context.WithoutCancel(t.Context())
			t.Cleanup(func() {
				otel.SetMeterProvider(prevMP)
				require.NoError(t, mp.Shutdown(cleanupCtx))
			})
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			svc := New(&mockStorageWithApplyStores{
				plans:   &staticPlanStore{},
				applies: &staticApplyStore{},
			}, &ServerConfig{}, map[string]tern.Client{
				"east/staging": &mockTernClient{resumeErr: unresolved},
			}, logger)
			apply := &storage.Apply{
				ID: 42, ApplyIdentifier: "apply-42", Database: "appdb",
				Deployment: "east", Environment: "staging", State: state.Apply.Running,
			}
			ctx := t.Context()
			if tc.cancelCtx {
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelled
			}

			resumed, err := svc.resumeClaimedApply(ctx, 1, apply, 0, "")

			require.ErrorIs(t, err, tern.ErrRemoteDispatchUnresolved)
			assert.False(t, resumed)
			var rm metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &rm))
			var reasons []string
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if m.Name != "schemabot.operator.resume_failures_total" {
						continue
					}
					sum, ok := m.Data.(metricdata.Sum[int64])
					require.True(t, ok)
					for _, dp := range sum.DataPoints {
						reason, _ := dp.Attributes.Value(attribute.Key("reason"))
						reasons = append(reasons, reason.AsString())
					}
				}
			}
			assert.Equal(t, tc.wantReasons, reasons)
		})
	}
}

// A resume whose task requeue storage refuses starts nothing, and the next
// claim repeats it. The operator counts that exit under its own resume failure
// reason, so a requeue storage keeps refusing shows as a rate of
// task_requeue_refused rather than blending into resume_error.
func TestResumeClaimedApplyCountsARefusedTaskRequeue(t *testing.T) {
	refused := fmt.Errorf("%w: stopped task task_email for start of apply apply-42: storage unavailable", tern.ErrTaskRequeueRefused)
	cases := []struct {
		name        string
		applyState  string
		resumeErr   error
		cancelCtx   bool
		wantReasons []string
		// wantGaugeSeries asserts that the active-applies gauge has a series
		// for the apply, which only a retryable claim creates.
		wantGaugeSeries bool
	}{
		{
			name:        "a stopped apply's refused start requeue",
			applyState:  state.Apply.Stopped,
			resumeErr:   refused,
			wantReasons: []string{"task_requeue_refused"},
		},
		{
			name:            "a retryable apply's refused retry requeue releases the active-applies gauge",
			applyState:      state.Apply.FailedRetryable,
			resumeErr:       refused,
			wantReasons:     []string{"task_requeue_refused"},
			wantGaugeSeries: true,
		},
		{
			name:        "a refusal caused by a lost lease is counted as the lost lease",
			applyState:  state.Apply.Stopped,
			resumeErr:   fmt.Errorf("%w: stopped task task_email for start of apply apply-42: %w", tern.ErrTaskRequeueRefused, storage.ErrApplyLeaseLost),
			wantReasons: []string{"lease_lost"},
		},
		{
			name:       "a refusal during shutdown is not counted",
			applyState: state.Apply.Stopped,
			resumeErr:  refused,
			cancelCtx:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			prevMP := otel.GetMeterProvider()
			otel.SetMeterProvider(mp)
			cleanupCtx := context.WithoutCancel(t.Context())
			t.Cleanup(func() {
				otel.SetMeterProvider(prevMP)
				require.NoError(t, mp.Shutdown(cleanupCtx))
			})
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			svc := New(&mockStorageWithApplyStores{
				plans:   &staticPlanStore{},
				applies: &staticApplyStore{},
			}, &ServerConfig{}, map[string]tern.Client{
				"east/staging": &mockTernClient{resumeErr: tc.resumeErr},
			}, logger)
			apply := &storage.Apply{
				ID: 42, ApplyIdentifier: "apply-42", Database: "appdb",
				Deployment: "east", Environment: "staging", State: tc.applyState,
			}
			ctx := t.Context()
			if tc.cancelCtx {
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelled
			}

			resumed, err := svc.resumeClaimedApply(ctx, 1, apply, 0, "")

			require.ErrorIs(t, err, tern.ErrTaskRequeueRefused)
			assert.False(t, resumed)
			var rm metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &rm))
			var reasons []string
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if m.Name != "schemabot.operator.resume_failures_total" {
						continue
					}
					sum, ok := m.Data.(metricdata.Sum[int64])
					require.True(t, ok)
					for _, dp := range sum.DataPoints {
						reason, _ := dp.Attributes.Value(attribute.Key("reason"))
						reasons = append(reasons, reason.AsString())
					}
				}
			}
			assert.Equal(t, tc.wantReasons, reasons)
			active, found := activeAppliesValue(t, reader, "appdb", "east", "staging")
			assert.Equal(t, tc.wantGaugeSeries, found)
			assert.Zero(t, active, "a refused requeue must not leave a unit on the active-applies gauge")
		})
	}
}

func (*mockPlanStore) GetListAnchor(context.Context, string) (*storage.PlanListAnchor, error) {
	return nil, nil
}

// The real telemetry registry exports counters and histogram sums/counts with
// units intact, so collectors can map one export path without double counting.
func TestGitHubThrottlingPrometheusExports(t *testing.T) {
	previous := otel.GetMeterProvider()
	tel, err := SetupTelemetry(slog.Default())
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, tel.Shutdown(context.WithoutCancel(t.Context())))
		otel.SetMeterProvider(previous)
	})
	sample := metrics.GitHubClientMetricContext{Operation: metrics.GitHubOperationFetchPullRequest, Resource: metrics.GitHubRateLimitResourceCore, GitHubApp: "test-app", InstallationID: 42}
	metrics.RecordGitHubPrimaryRateLimitRejection(t.Context(), sample, metrics.GitHubRejectionOriginLocal)
	metrics.RecordGitHubSecondaryCooldownReport(t.Context(), sample, metrics.GitHubCooldownAccepted)
	metrics.RecordGitHubSecondaryCooldownReport(t.Context(), sample, metrics.GitHubCooldownSingleSleepLimitExceeded)
	metrics.RecordGitHubWait(t.Context(), sample, metrics.GitHubWaitLayerReadRetry, metrics.GitHubWaitReasonTransientError, 250*time.Millisecond)
	recorder := httptest.NewRecorder()
	tel.MetricsHandler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	text := recorder.Body.String()
	for _, expected := range []string{
		"schemabot_github_primary_rate_limit_rejections_total",
		"schemabot_github_secondary_rate_limit_cooldown_reports_total",
		"schemabot_github_wait_duration_seconds_sum",
		"schemabot_github_wait_duration_seconds_count",
		`disposition="accepted"`, `disposition="single_sleep_limit_exceeded"`,
		`origin="local"`, `layer="read_retry"`, `installation_id="42"`,
	} {
		assert.Contains(t, text, expected)
	}
	for line := range strings.SplitSeq(text, "\n") {
		if strings.HasPrefix(line, "schemabot_github_wait_duration_seconds_sum{") {
			assert.True(t, strings.HasSuffix(line, " 0.25"), line)
		}
		if strings.HasPrefix(line, "schemabot_github_wait_duration_seconds_count{") {
			assert.True(t, strings.HasSuffix(line, " 1"), line)
		}
	}
}
