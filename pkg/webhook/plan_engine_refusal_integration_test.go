//go:build integration

package webhook

import (
	"fmt"
	"html"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	mysql "github.com/block/mysql"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
)

// A pull request declares the `orders` table in two schema files, so the
// Spirit engine has no single desired definition to diff and refuses the plan.
// The refusal fails closed: the environment's stored check state and the
// aggregate Check Run on the PR commit are both failures, never a pass, so the
// merge stays blocked until the schema files change. The PR comment carries
// the engine's own refusal, naming the table and both files so the author
// knows which declaration to remove, and nothing about the target it was
// planned against. Because the schema files cause it and SchemaBot does not,
// the plan failure is logged as a warning rather than an error.
func TestE2EPlanEngineRefusalFailsCheckAndExplainsOnComment(t *testing.T) {
	dbName := "webhook_plan_engine_refusal"
	svc := setupE2EService(t, dbName)
	dbConfig := svc.Config().Databases[dbName]
	dbConfig.AllowedRepos = []string{"octocat/hello-world"}
	dbConfig.AllowedDirs = []string{"schema"}
	svc.Config().Databases[dbName] = dbConfig

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	orders := "CREATE TABLE `orders` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"
	ordersWithNote := "CREATE TABLE `orders` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `note` varchar(255) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"orders.sql":        orders,
		"orders_extras.sql": ordersWithNote,
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)

	logs := &syncBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	factory := &fakeClientFactory{client: ghclient.NewInstallationClient(client, logger)}
	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())
	drainWebhookWorkOnCleanup(t, h)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "plan failed")

	// The PR comment shows the engine's refusal, not the fixed line an
	// unrecognized failure gets, and no detail of the target. The comment
	// shows the quoted table name as inline code and escapes the quotes
	// around each file path as HTML entities, which GitHub renders as quotes.
	refusal := fmt.Sprintf("table `orders` is declared by both schema files \"%[1]s/orders.sql\" and \"%[1]s/orders_extras.sql\". Declare each table in exactly one schema file", dbName)
	comment := awaitCommentContaining(t, result, "> "+html.EscapeString(refusal))
	assert.Contains(t, comment, "## ❌ Plan Failed")
	assert.NotContains(t, comment, unexpectedFailureMessage)
	// The refusal is the whole of the Error section, so no raw error text
	// follows it.
	_, errorSection, found := strings.Cut(comment, "### Error\n\n")
	require.True(t, found, "the comment has an Error section")
	errorSection, _, _ = strings.Cut(errorSection, "\n<!--")
	assert.Equal(t, "> "+html.EscapeString(refusal), errorSection)
	targetCfg, err := mysql.ParseDSN(e2eTargetDSN)
	require.NoError(t, err)
	assert.NotContains(t, comment, targetCfg.Addr, "the comment must not name the target's address")
	assert.NotContains(t, comment, "rpc error")

	// Stored check state fails closed for the environment that could not plan.
	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check, "the refused plan must store a check row")
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionFailure, check.Conclusion, "a refused plan must block the merge")

	// The aggregate Check Run on the PR commit fails too.
	aggregate := awaitCompletedAggregateCheckRun(t, result)
	assert.Equal(t, "abc123", aggregate.HeadSHA)
	assert.Equal(t, checkConclusionFailure, aggregate.Conclusion)
	require.NotNil(t, aggregate.Output)
	assert.Equal(t, planFailedCheckText, aggregate.Output.Title)
	assert.NotContains(t, aggregate.Output.Summary, targetCfg.Addr, "the Check Run must not name the target's address")
	assert.Contains(t, aggregate.Output.Summary,
		fmt.Sprintf("| `%s` | mysql | %s | Failed |", dbName, planFailedCheckSummary),
		"the Check Run names the database that could not plan and points at the plan comment")

	// The refusal is the operator's to fix, so it is a warning, not an error.
	failures := logRecordsContaining(t, logs, "plan execution failed")
	require.Len(t, failures, 1, "the plan failure is logged exactly once")
	assert.Equal(t, "WARN", failures[0]["level"])
	assert.Equal(t, dbName, failures[0]["database"])
	assert.Equal(t, "staging", failures[0]["environment"])
	assert.Equal(t, "abc123", failures[0]["head_sha"])
}
