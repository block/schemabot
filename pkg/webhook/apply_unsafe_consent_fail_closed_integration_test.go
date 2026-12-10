//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/block/spirit/pkg/utils"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// legacyAuditTable is a table no PR schema file declares, so every plan of
// these tests drops it.
const legacyAuditTable = "CREATE TABLE `legacy_audit` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

// couldNotCompareUnsafeConsent is the footer sentence of a paused comment that
// leaves --allow-unsafe out because it could not compare its plan's unsafe
// changes with the plan the flag was given against.
const couldNotCompareUnsafeConsent = "SchemaBot could not check this plan's unsafe changes against the plan the `--allow-unsafe` on this apply was given for, so the command below leaves it out."

// execOnTarget runs each statement on the test database.
func execOnTarget(t *testing.T, dbName string, statements ...string) {
	t.Helper()
	db, err := sql.Open("block-mysql", driftDSN(t, dbName))
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()), "connect to target")
	for _, statement := range statements {
		_, err := db.ExecContext(t.Context(), statement)
		require.NoError(t, err, "seed the target")
	}
}

// unsafeConsentFixture is a PR whose schema files declare `users` as the
// target already has it, against a target that also has `legacy_audit`, so the
// PR's plan drops that table.
type unsafeConsentFixture struct {
	svc     *api.Service
	result  *planFlowResult
	handler *Handler
	client  *gh.Client
	comment func(command string)
}

func newUnsafeConsentFixture(t *testing.T, dbName string, wrapStorage func(storage.Storage) storage.Storage) *unsafeConsentFixture {
	t.Helper()
	svc := setupE2EServiceWithStorage(t, dbName, wrapStorage)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})
	execOnTarget(t, dbName, usersWithoutAuthorsSchema, legacyAuditTable)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": usersWithoutAuthorsSchema},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	handler := newE2EHandler(t, svc, client)
	return &unsafeConsentFixture{svc: svc, result: result, handler: handler, client: client, comment: func(command string) {
		t.Helper()
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: command, isPR: true}, nil))
		require.Equal(t, http.StatusOK, rr.Code)
	}}
}

// An automatic apply was started from a plan with no table drop, given
// --allow-unsafe for it. Just before dispatch its re-plan also drops
// `legacy_audit`, so the statements differ and the apply stops for
// confirmation. The stop compares the re-plan's unsafe changes with the plan
// the apply was started from, names the drop as not in that plan, and offers
// an apply-confirm without --allow-unsafe, so the flag typed for one plan
// never consents to a drop only the next one has.
func TestE2EReplanDDLDriftWithGainedDropAsksForUnsafeConsentAgain(t *testing.T) {
	const dbName = "webhook_replan_ddl_drift_gained_drop"
	f := newUnsafeConsentFixture(t, dbName, nil)
	installClient := ghclient.NewInstallationClientWithSlug(f.client, testLogger(), "schemabot")
	schemaResult, err := f.handler.createManagedSchemaRequestFromPR(t.Context(), installClient, "octocat/hello-world", 1, "staging", "", action.Apply)
	require.NoError(t, err)
	prNumber := int32(1)
	_, planResp, _, err := f.handler.executePlanProtoWithTransientRetry(t.Context(), api.PlanRequest{
		Database: schemaResult.Database, Environment: "staging", Type: schemaResult.Type,
		SchemaFiles: schemaResult.SchemaFiles, Repository: "octocat/hello-world", PullRequest: &prNumber,
		HeadSHA: &schemaResult.HeadSHA, SchemaPath: schemaResult.SchemaPath,
		IgnoredNamespaces: schemaResult.IgnoredNamespaces, SourceTrusted: true,
	}, "octocat/hello-world", 1)
	require.NoError(t, err)

	// The plan the apply was started from has no drop; the re-plan drops
	// legacy_audit.
	startedFrom, err := f.svc.Storage().Plans().Get(t.Context(), planResp.PlanID)
	require.NoError(t, err)
	require.NotNil(t, startedFrom)
	for _, ns := range startedFrom.Namespaces {
		ns.Tables = slices.DeleteFunc(ns.Tables, func(tc storage.TableChange) bool { return strings.EqualFold(tc.Operation, "drop") })
		ns.Tables = append(ns.Tables, storage.TableChange{Table: "users", DDL: "ALTER TABLE `users` ADD COLUMN `note` text", Operation: "alter"})
	}
	require.NoError(t, f.svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName, DatabaseType: "mysql", Owner: "octocat/hello-world#1",
		Repository: "octocat/hello-world", PullRequest: 1, PendingPlanID: planResp.PlanID,
	}))
	f.handler.executeApply(t.Context(), installClient, "octocat/hello-world", 1, schemaResult, nil, "staging", 1, "testuser",
		CommandResult{Action: action.Apply, Environment: "staging", Found: true, IsMention: true, AllowUnsafe: true},
		startedFrom, startedFrom, planResp.PlanID, nil, nil)

	body := awaitCommentContaining(t, f.result, "Confirmation required")
	assert.Contains(t, body, "Schema changes differ from the plan this apply was started from")
	assert.Contains(t, body, "⚠️ **Not in the plan this apply was started from**: 1 unsafe change\n1. `legacy_audit`: ",
		"the stop names the drop the plan the apply was started from did not have")
	assert.Contains(t, body, "listed under **Not in the plan this apply was started from**, so the command below leaves it out.")
	assert.Contains(t, body, "   schemabot apply-confirm -e staging\n")
	assert.NotContains(t, body, "schemabot apply-confirm -e staging --allow-unsafe", "a drop the posted plan never had must ask for the flag again")
}

// shownPlanReadFailureStorage fails listing the PR's plans while fail is set,
// as a storage outage would, so the apply cannot read which plan the PR
// showed.
type shownPlanReadFailureStorage struct {
	storage.Storage
	fail *atomic.Bool
}

func (s *shownPlanReadFailureStorage) Plans() storage.PlanStore {
	return &shownPlanReadFailurePlans{PlanStore: s.Storage.Plans(), fail: s.fail}
}

type shownPlanReadFailurePlans struct {
	storage.PlanStore
	fail *atomic.Bool
}

func (p *shownPlanReadFailurePlans) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Plan, error) {
	if p.fail.Load() {
		return nil, errors.New("plans store unavailable")
	}
	return p.PlanStore.GetByPR(ctx, repo, pr)
}

// The PR shows a plan that drops `legacy_audit`, and the operator runs
// `apply --allow-unsafe`. Reading the plans the PR was shown fails, so the
// apply cannot tell whether its plan has an unsafe change the PR's plan did
// not. It waits for apply-confirm and fails closed: the apply-confirm it
// offers leaves the flag out, and the footer says why and counts the unsafe
// change the reader consents to by typing it.
func TestE2EPausedApplyLeavesUnsafeConsentOutWhenTheShownPlanCannotBeRead(t *testing.T) {
	failGetByPR := &atomic.Bool{}
	f := newUnsafeConsentFixture(t, "webhook_unsafe_consent_shown_unreadable", func(inner storage.Storage) storage.Storage {
		return &shownPlanReadFailureStorage{Storage: inner, fail: failGetByPR}
	})

	f.comment("schemabot plan -e staging")
	planned := awaitCommentContaining(t, f.result, "## Schema Change Plan")
	require.Contains(t, planned, "DROP TABLE `legacy_audit`", "the PR's plan shows the table drop")

	failGetByPR.Store(true)
	f.comment("schemabot apply -e staging --allow-unsafe")
	paused := awaitCommentContaining(t, f.result, "## Schema Change Apply")
	failGetByPR.Store(false)
	assert.Contains(t, paused, "**The plan this PR showed before this apply could not be read**", "the comment says why the apply waits")
	assert.NotContains(t, paused, "Not in the plan", "nothing was compared, so nothing is named as new")
	assert.Contains(t, paused, couldNotCompareUnsafeConsent)
	assert.Contains(t, paused, "Add `--allow-unsafe` to confirm 1 unsafe change on `legacy_audit`:\n   ```\n   schemabot apply-confirm -e staging\n   ```\n")
	assert.NotContains(t, paused, "schemabot apply-confirm -e staging --allow-unsafe", "an unknown comparison never carries the earlier consent")
}

// The target holds an unfinished copy of `events` the PR's plan would discard,
// and a `legacy_audit` table the plan drops. The operator runs
// `apply --allow-unsafe`. The apply pauses to disclose the copy before it
// compares its plan with the one the PR showed, so it fails closed on the
// unsafe opt-in too: the apply-confirm it offers leaves the flag out.
func TestE2EDiscardingCopyPauseLeavesUnsafeConsentOut(t *testing.T) {
	const dbName = "webhook_copy_discard_unsafe_consent"
	f := setupDiscardGate(t, dbName)
	execOnTarget(t, dbName, legacyAuditTable)

	rr := httptest.NewRecorder()
	f.handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot apply -e staging --allow-unsafe", isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)

	paused := awaitCommentContaining(t, f.result, "## Schema Change Apply")
	assert.Contains(t, paused, "⚠️ **Applying destroys work in progress**", "the comment discloses the copy the apply would destroy")
	assert.Contains(t, paused, couldNotCompareUnsafeConsent)
	assert.Contains(t, paused, "Add `--allow-unsafe` to confirm 1 unsafe change on `legacy_audit`:\n   ```\n   schemabot apply-confirm -e staging\n   ```\n")
	assert.NotContains(t, paused, "schemabot apply-confirm -e staging --allow-unsafe", "the copy-discard pause never carries the earlier consent")
	requireCopyIntact(t, dbName)
}
