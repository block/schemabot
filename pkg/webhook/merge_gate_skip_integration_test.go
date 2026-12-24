//go:build integration

// Merge gate skip and retry paths. A sibling PR is left alone when it closed,
// when it changes no schema for the target, or when a newer head replaced
// the one the re-plan ran on; each leaves the stored check state as it was and
// completes the request. A sibling PR whose state cannot be read keeps the
// request retryable instead of guessing, until the final attempt fails its
// stored check state closed.

package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// mergeGateSkipHarness is a sibling PR (#1) with stored check state against
// one target, served by a fake GitHub whose PR state each test shapes.
type mergeGateSkipHarness struct {
	svc     *api.Service
	handler *Handler
	github  *planFlowResult
	dbName  string
	seeded  *storage.Check
	logs    *syncBuffer
}

func newMergeGateSkipHarness(t *testing.T, dbName, configDatabase string) *mergeGateSkipHarness {
	t.Helper()
	return newMergeGateSkipHarnessWithPRFiles(t, dbName, configDatabase, nil)
}

// newMergeGateSkipHarnessWithPRFiles is newMergeGateSkipHarness with the PR's
// changed files under test control. Nil serves the schema files as the PR's
// own changes.
func newMergeGateSkipHarnessWithPRFiles(t *testing.T, dbName, configDatabase string, prFiles []*gh.CommitFile) *mergeGateSkipHarness {
	t.Helper()
	return newMergeGateSkipHarnessInRepository(t, dbName, configDatabase, prFiles, nil)
}

// newMergeGateSkipHarnessInRepository is newMergeGateSkipHarnessWithPRFiles in
// a repository that also holds otherFiles outside the schema directory, at a
// different blob on the PR's branch than on the default branch.
func newMergeGateSkipHarnessInRepository(t *testing.T, dbName, configDatabase string, prFiles []*gh.CommitFile, otherFiles []string) *mergeGateSkipHarness {
	t.Helper()
	clearMergeGateRequests(t)
	return newMergeGateSkipHarnessOn(t, setupE2EService(t, dbName), dbName, configDatabase, prFiles, otherFiles)
}

// newMergeGateSkipHarnessWithInboxSwitch is newMergeGateSkipHarness whose
// durable webhook inbox refuses every insert while the returned switch is on,
// so a test can lose the catch-up re-plan a failed Check Run update queues.
func newMergeGateSkipHarnessWithInboxSwitch(t *testing.T, dbName string) (*mergeGateSkipHarness, *atomic.Bool) {
	t.Helper()
	clearMergeGateRequests(t)
	down := &atomic.Bool{}
	svc := setupE2EServiceWithStorage(t, dbName, func(s storage.Storage) storage.Storage { return inboxSwitchStorage{s, down} })
	return newMergeGateSkipHarnessOn(t, svc, dbName, dbName, nil, nil), down
}

func newMergeGateSkipHarnessOn(t *testing.T, svc *api.Service, dbName, configDatabase string, prFiles []*gh.CommitFile, otherFiles []string) *mergeGateSkipHarness {
	t.Helper()

	mux, client := newFakeGitHub(t)

	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	configs := map[string]string{"schema/schemabot.yaml": fmt.Sprintf("database: %s\ntype: mysql\n", configDatabase)}
	github := setupFakeGitHubForPlanInRepository(t, mux, schemaFiles, configs, configDatabase, prFiles, otherFiles)

	seeded := seedRefreshTargetCheck(t, svc, 1, "staging", dbName,
		checkStatusCompleted, checkConclusionSuccess, "planned before the schema change")
	// The drive's logs name the branch it took, which is the only thing that
	// tells the skip paths apart: each leaves the stored check as it was.
	logs := &syncBuffer{}
	handler := newE2EHandler(t, svc, client)
	handler.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	return &mergeGateSkipHarness{svc: svc, handler: handler, github: github, dbName: dbName, seeded: seeded, logs: logs}
}

// drain records one request for the target and drives it, returning the
// request as storage holds it afterwards.
func (m *mergeGateSkipHarness) drain(t *testing.T, applyID int64) *storage.MergeGateRequest {
	t.Helper()
	m.record(t, applyID)
	return m.drainRecorded(t, applyID)
}

// record records one request for the target without driving it.
func (m *mergeGateSkipHarness) record(t *testing.T, applyID int64) {
	t.Helper()
	recordRefreshRequest(t, m.svc, &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_skip_%d_%d", applyID, time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    m.dbName,
		RequestedBy:     "cli:tester@host",
	})
}

// drainRecorded drives the claimable requests and returns the one for an
// apply as storage holds it afterwards.
func (m *mergeGateSkipHarness) drainRecorded(t *testing.T, applyID int64) *storage.MergeGateRequest {
	t.Helper()
	m.handler.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)
	finished, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	return finished
}

// assertCheckUntouched verifies the sibling PR's stored check state is still
// the plan seeded before the schema change.
func (m *mergeGateSkipHarness) assertCheckUntouched(t *testing.T) {
	t.Helper()
	after, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, after)
	assert.Equal(t, m.seeded.HeadSHA, after.HeadSHA)
	assert.Equal(t, m.seeded.Conclusion, after.Conclusion)
	assert.Equal(t, m.seeded.ChangeSummary, after.ChangeSummary)
	assert.Empty(t, after.BlockingReason)
}

// A closed sibling PR no longer gates a merge, so the request completes
// without re-planning it or failing its stored check closed.
func TestE2EMergeGateSkipsClosedSiblingPR(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_closed", "webhook_mergegate_closed")
	closed := "closed"
	m.github.PRState.Store(&closed)

	finished := m.drain(t, 91000101)

	assert.Contains(t, m.logs.String(), "merge gate skipping closed PR")
	m.assertCheckUntouched(t)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// A merged sibling PR's change is already on the default branch, so its stored
// plan no longer gates anything. The request completes without re-planning it,
// even though its stored plan predates the schema change.
func TestE2EMergeGateSkipsMergedSiblingPR(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_merged", "webhook_mergegate_merged")
	closed := "closed"
	m.github.PRState.Store(&closed)
	m.github.PRMerged.Store(true)

	finished := m.drain(t, 91000102)

	assert.Contains(t, m.logs.String(), "merge gate skipping closed PR")
	assert.Contains(t, m.logs.String(), "merged=true")
	m.assertCheckUntouched(t)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// A sibling PR whose changes are all to another database has nothing to
// re-plan for the target. That is a determinate answer, not uncertainty, so its
// stored check state is left alone and the request completes.
func TestE2EMergeGateSkipsSiblingPRThatChangesAnotherDatabase(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_unmanaged", "webhook_mergegate_other")

	finished := m.drain(t, 91000102)

	assert.Contains(t, m.logs.String(), "merge gate skipping PR that changes no schema for the target")
	m.assertCheckUntouched(t)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// A PR once changed the target's schema, so it holds a passing check for it,
// and a later commit took that change out: the PR now only edits a README. The
// target's config and schema files are still on the PR's branch, from before
// the apply that triggers the fan-out. Merging the PR cannot change the
// target's schema, so its check stays green and nothing is re-planned. A
// re-plan of the branch's files would read as reverting the apply and block a
// PR that changes no schema.
func TestE2EMergeGateLeavesPRThatNoLongerChangesTheSchemaGreen(t *testing.T) {
	readmeOnly := []*gh.CommitFile{{Filename: new("README.md"), Status: new("modified"), Additions: new(1), Deletions: new(1)}}
	m := newMergeGateSkipHarnessWithPRFiles(t, "webhook_mergegate_nochange", "webhook_mergegate_nochange", readmeOnly)

	finished := m.drain(t, 91000108)

	logs := m.logs.String()
	assert.Contains(t, logs, "merge gate skipping PR that changes no schema for the target")
	assert.NotContains(t, logs, "merge gate re-planned")
	m.assertCheckUntouched(t)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// A namespace of the target can be a symlink to a directory outside every
// config, such as schema/shard_001 pointing at canonical/shard. A PR that only
// edits canonical/shard/orders.sql finds no config by walking up from that
// file, yet it can change the target's schema. Discovery cannot rule the
// target out, so the PR is re-planned rather than left on its passing check.
func TestE2EMergeGateReplansPRThatChangesSchemaFilesOutsideEveryConfig(t *testing.T) {
	const canonical = "canonical/shard/orders.sql"
	canonicalOnly := []*gh.CommitFile{{Filename: new(canonical), Status: new("modified"), Additions: new(1), Deletions: new(1)}}
	m := newMergeGateSkipHarnessInRepository(t, "webhook_mergegate_outside", "webhook_mergegate_outside", canonicalOnly, []string{canonical})

	finished := m.drain(t, 91000109)

	logs := m.logs.String()
	assert.Contains(t, logs, "merge gate re-planning PR that changes schema files outside every config")
	assert.Contains(t, logs, canonical)
	assert.NotContains(t, logs, "merge gate skipping PR that changes no schema for the target")
	assert.Contains(t, logs, "merge gate re-planned")
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// A PR that edits a schema file outside every config is re-planned, because
// discovery cannot rule the target out. When the re-plan then finds that no
// config on the PR's branch manages the target, that is a determinate answer,
// not uncertainty: the stored check state is left alone and the request
// completes.
func TestE2EMergeGateSkipsReplannedPRThatDoesNotManageTheTarget(t *testing.T) {
	const canonical = "canonical/shard/orders.sql"
	canonicalOnly := []*gh.CommitFile{{Filename: new(canonical), Status: new("modified"), Additions: new(1), Deletions: new(1)}}
	m := newMergeGateSkipHarnessInRepository(t, "webhook_mergegate_unmanaged_replan", "webhook_mergegate_other_replan", canonicalOnly, []string{canonical})

	finished := m.drain(t, 91000110)

	logs := m.logs.String()
	assert.Contains(t, logs, "merge gate re-planning PR that changes schema files outside every config")
	assert.Contains(t, logs, "merge gate skipping PR that no longer manages the target")
	assert.NotContains(t, logs, "merge gate re-planned")
	m.assertCheckUntouched(t)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// A push that lands while the sibling PR re-plans makes the re-plan's head
// stale. The newer head's own plan is authoritative, so the stale result is
// not stored, the check is not failed closed, and the request completes.
func TestE2EMergeGateSupersededByNewerSiblingHead(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_superseded", "webhook_mergegate_superseded")
	m.github.HeadSHAs = []string{"abc123", "abc123", "newsha456"}

	finished := m.drain(t, 91000103)

	assert.Contains(t, m.logs.String(), "merge gate superseded by a newer PR head")
	m.assertCheckUntouched(t)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// When the sibling PR's state cannot be read, the drive cannot tell whether
// the PR still needs a re-plan. The request is recorded as failed with a retry
// time and stays claimable, and the stored check state is left alone.
func TestE2EMergeGateRetriesWhenSiblingPRCannotBeRead(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_retry", "webhook_mergegate_retry")
	m.github.FailFirstPRRead.Store(true)

	finished := m.drain(t, 91000104)

	assert.Contains(t, m.logs.String(), "merge gate driver recorded a fan-out failure")
	m.assertCheckUntouched(t)
	assert.Equal(t, storage.MergeGateFailed, finished.State)
	assert.Equal(t, 1, finished.Attempts)
	require.NotNil(t, finished.RetryAfter, "a failure under the attempt cap is retryable")
	assert.True(t, finished.RetryAfter.After(time.Now()))
	assert.Contains(t, finished.LastError, "verify PR state for merge gate")
}

// When the sibling PR's state still cannot be read on the request's final
// attempt, no retry is left to re-plan it. Its stored check state is failed
// closed with a storage write, so a stale plan never keeps passing because
// GitHub stayed unavailable for the whole retry budget, and the request
// completes.
func TestE2EMergeGateFinalAttemptFailsUnreadableSiblingClosed(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_final", "webhook_mergegate_final")
	m.github.FailFirstPRRead.Store(true)
	applyID := int64(91000105)
	recordRefreshRequest(t, m.svc, &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_final_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    m.dbName,
		RequestedBy:     "cli:tester@host",
	})
	setMergeGateAttempts(t, applyID, maxMergeGateAttempts-1)

	m.handler.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	finished, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
	assert.Equal(t, maxMergeGateAttempts, finished.Attempts)
	assert.Contains(t, m.logs.String(), "retry budget exhausted")

	after, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, after)
	assert.Equal(t, m.seeded.HeadSHA, after.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, after.Conclusion)
	assert.Equal(t, schemaChangedReplanFailedBlock.blockingReason, after.BlockingReason)
	assert.Contains(t, after.ChangeSummary, "re-planning failed")
	assert.Equal(t, finished.ID, after.PlannedThroughRequestID, "the block stands for the request, so a plan that started before it cannot replace it")
}

// When GitHub stays unavailable through the request's final attempt, the
// sibling's stored check state still fails closed, but the Check Run that
// branch protection reads cannot be updated. A durable re-plan of the PR head
// is queued so the Check Run catches up once GitHub answers, and the request
// fails instead of recording a completion the Check Run does not reflect.
func TestE2EMergeGateFinalAttemptQueuesCheckRunCatchUpWhenPublishFails(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_catchup", "webhook_mergegate_catchup")
	m.github.FailAllPRReads.Store(true)
	applyID := int64(91000106)
	req := &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_catchup_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    m.dbName,
		RequestedBy:     "cli:tester@host",
	}
	recordRefreshRequest(t, m.svc, req)
	setMergeGateAttempts(t, applyID, maxMergeGateAttempts-1)

	m.handler.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	finished, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateFailed, finished.State)
	assert.Equal(t, maxMergeGateAttempts, finished.Attempts)
	assert.Nil(t, finished.RetryAfter, "the final attempt's failure is terminal")
	assert.Contains(t, finished.LastError, "its Check Run was not updated")

	after, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, after)
	assert.Equal(t, checkConclusionActionRequired, after.Conclusion)
	assert.Equal(t, schemaChangedReplanFailedBlock.blockingReason, after.BlockingReason)

	guid := synthesizedDeliveryGUID("octocat/hello-world", 1, m.seeded.HeadSHA, mergeGateCatchUpIdentity(req))
	assert.Contains(t, finished.LastError, guid)
	queued, err := m.svc.Storage().WebhookEvents().GetByDeliveryID(t.Context(), storage.ProviderGitHub, guid)
	require.NoError(t, err)
	require.NotNil(t, queued, "a durable re-plan of the sibling's head is queued")
	assert.Equal(t, "pull_request", queued.Event)
	assert.Equal(t, 1, queued.PullRequest)
	assert.Equal(t, m.seeded.HeadSHA, queued.HeadSHA)
	assert.NotEmpty(t, queued.TenantID)

	// Once GitHub answers again, the queued delivery re-plans the head against
	// the changed schema and the Check Run shows that result, not the stale pass.
	m.github.FailAllPRReads.Store(false)
	retry, err := m.handler.processDurableWebhookEvent(t.Context(), queued)
	require.NoError(t, err)
	assert.False(t, retry)

	caughtUp := awaitCompletedAggregateCheckRun(t, m.github)
	assert.Equal(t, m.seeded.HeadSHA, caughtUp.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, caughtUp.Conclusion)
	replanned, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, replanned)
	assert.NotEqual(t, schemaChangedReplanFailedBlock.blockingReason, replanned.BlockingReason, "the re-plan replaced the fail-closed block")
	assert.NotEqual(t, m.seeded.ChangeSummary, replanned.ChangeSummary, "the re-plan stored a fresh result")
}

// A sibling deferred past the re-plan cap is blocked in storage, but its Check
// Run update fails while GitHub is unavailable. The deferral queues a durable
// re-plan of the PR head so the Check Run catches up, and fails the attempt.
// The block it stored stands for the block, not for a plan, so the request's
// retry does not skip the sibling as current: it re-plans it once GitHub
// answers, and the Check Run shows that result rather than the stale pass.
func TestE2EMergeGateDeferralQueuesCheckRunCatchUpWhenPublishFails(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_defer_catchup", "webhook_mergegate_defer_catchup")
	applyID := int64(91000108)
	recordRefreshRequest(t, m.svc, &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_defer_catchup_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    m.dbName,
		RequestedBy:     "cli:tester@host",
	})
	req, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, req)

	sibling, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, sibling)
	require.Equal(t, checkConclusionSuccess, sibling.Conclusion, "the sibling starts on a passing plan")

	prCtx, cancel, client, err := m.handler.bootstrapMergeGateSibling(t.Context(), req, sibling)
	t.Cleanup(cancel)
	require.NoError(t, err)
	m.github.FailAllPRReads.Store(true)
	err = m.handler.deferSiblingReplan(prCtx, client, req, sibling)
	require.ErrorIs(t, err, errCheckRunCatchUpQueued, "the attempt fails while the Check Run may still pass")

	deferred, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, deferred)
	assert.Equal(t, checkConclusionActionRequired, deferred.Conclusion)
	assert.Equal(t, schemaChangedReplanDeferredBlock.blockingReason, deferred.BlockingReason)
	assert.Equal(t, req.ID, deferred.PlannedThroughRequestID)
	assert.False(t, plannedThroughCoveredRequests(deferred, req), "the block's position does not make the row current")
	assert.False(t, deferredByEarlierRequest(deferred, req), "this request deferred the row, so its retry acts on it")

	guid := synthesizedDeliveryGUID("octocat/hello-world", 1, sibling.HeadSHA, mergeGateCatchUpIdentity(req))
	queued, err := m.svc.Storage().WebhookEvents().GetByDeliveryID(t.Context(), storage.ProviderGitHub, guid)
	require.NoError(t, err)
	require.NotNil(t, queued, "a durable re-plan of the sibling's head is queued")
	assert.Equal(t, "pull_request", queued.Event)
	assert.Equal(t, sibling.HeadSHA, queued.HeadSHA)

	// The retry finds the sibling again and, with a re-plan slot free,
	// re-plans it against the changed schema.
	m.github.FailAllPRReads.Store(false)
	require.NoError(t, m.handler.fanOutMergeGate(t.Context(), req, false))
	caughtUp := awaitCompletedAggregateCheckRun(t, m.github)
	assert.Equal(t, sibling.HeadSHA, caughtUp.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, caughtUp.Conclusion)
	replanned, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, replanned)
	assert.NotEqual(t, schemaChangedReplanDeferredBlock.blockingReason, replanned.BlockingReason, "the re-plan replaced the deferred block")
	assert.Contains(t, m.logs.String(), "merge gate re-planned")
}

// A sibling PR holds a passing plan and a passing Check Run. The apply changes
// the target schema, so the sibling's re-plan now reports changes and the stored
// check state blocks. GitHub refuses the aggregate Check Run write that would
// show it. The request fails instead of completing, a durable re-plan of the
// sibling's head is queued, and once GitHub answers the Check Run shows the
// block rather than the old pass.
func TestMergeGateReplanFoldFailureKeepsRequestRetryable(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_replan_fold", "webhook_mergegate_replan_fold")
	require.Equal(t, checkConclusionSuccess, m.seeded.Conclusion, "the sibling starts on a passing plan")
	// The request names no originating PR, so the only Check Run write in the
	// drain is the sibling's fold, and that is the write refused.
	m.github.RefuseCheckRunWrites.Store(1)
	applyID := int64(91000120)

	finished := m.drain(t, applyID)

	assert.Zero(t, m.github.RefuseCheckRunWrites.Load(), "the sibling's fold attempted its write")
	assert.Empty(t, m.github.checkRuns, "no Check Run write landed before the catch-up")
	assert.Equal(t, storage.MergeGateFailed, finished.State, "the request is not recorded as completed")
	require.NotNil(t, finished.RetryAfter, "the failure is retryable")
	assert.Contains(t, finished.LastError, errCheckRunCatchUpQueued.Error())
	assert.Contains(t, m.logs.String(), "merge gate re-planned sibling PR against the changed schema",
		"the re-plan's log, metric and plan comment still run when its publish fails")

	after, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, after)
	assert.Equal(t, checkConclusionActionRequired, after.Conclusion, "the re-plan stored a block")
	assert.NotEqual(t, m.seeded.ChangeSummary, after.ChangeSummary, "the re-plan stored a fresh result")

	req, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, req)
	guid := synthesizedDeliveryGUID("octocat/hello-world", 1, after.HeadSHA, mergeGateCatchUpIdentity(req))
	assert.Contains(t, finished.LastError, guid)
	queued, err := m.svc.Storage().WebhookEvents().GetByDeliveryID(t.Context(), storage.ProviderGitHub, guid)
	require.NoError(t, err)
	require.NotNil(t, queued, "a durable re-plan of the sibling's head is queued")
	assert.Equal(t, "pull_request", queued.Event)
	assert.Equal(t, 1, queued.PullRequest)
	assert.Equal(t, after.HeadSHA, queued.HeadSHA)

	retry, err := m.handler.processDurableWebhookEvent(t.Context(), queued)
	require.NoError(t, err)
	assert.False(t, retry)
	caughtUp := awaitCompletedAggregateCheckRun(t, m.github)
	assert.Equal(t, after.HeadSHA, caughtUp.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, caughtUp.Conclusion)
}

// The first attempt's re-plan stores a block, GitHub refuses the Check Run
// write, and the durable inbox refuses the catch-up too. The retry finds the
// sibling already re-planned, so it does not re-plan it again. It publishes
// the stored block instead and completes only once the Check Run shows it
// (MG-1, MG-10).
func TestMergeGateReplanRetryRepublishesWhenNoCatchUpWasQueued(t *testing.T) {
	m, inboxDown := newMergeGateSkipHarnessWithInboxSwitch(t, "webhook_mergegate_replan_nocatchup")
	applyID := int64(91000121)
	m.github.RefuseCheckRunWrites.Store(1)
	inboxDown.Store(true)

	first := m.drain(t, applyID)

	require.Equal(t, storage.MergeGateFailed, first.State)
	require.Empty(t, m.github.checkRuns, "the first attempt's write is refused")
	stored, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.Equal(t, checkConclusionActionRequired, stored.Conclusion, "the re-plan stored a block")

	inboxDown.Store(false)
	makeMergeGateRequestClaimable(t, applyID)
	second := m.drainRecorded(t, applyID)

	assert.Equal(t, storage.MergeGateCompleted, second.State)
	published := awaitCompletedAggregateCheckRun(t, m.github)
	assert.Equal(t, stored.HeadSHA, published.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, published.Conclusion, "the retry published the stored block")
	assert.Contains(t, m.logs.String(), "merge gate publishing a sibling PR's stored block again on a retry")
}

// On the request's final attempt the re-plan stores a block, GitHub refuses
// its Check Run write, and the inbox refuses the catch-up. The re-plan did not
// fail, so the row is not overwritten with a generic "re-plan failed" block:
// it keeps the re-plan's own summary, and its Check Run is published again on
// a detached context. When that publish lands the request completes. When it
// is refused too, the request fails rather than completing with the Check
// Run still passing.
func TestMergeGateReplanFinalAttemptPublishesTheStoredBlock(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refused int64
		want    string
	}{
		{name: "RepublishLands", refused: 1, want: storage.MergeGateCompleted},
		{name: "RepublishRefused", refused: 2, want: storage.MergeGateFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, inboxDown := newMergeGateSkipHarnessWithInboxSwitch(t, "webhook_mergegate_replan_final")
			applyID := int64(91000122)
			m.record(t, applyID)
			setMergeGateAttempts(t, applyID, maxMergeGateAttempts-1)
			m.github.RefuseCheckRunWrites.Store(tc.refused)
			inboxDown.Store(true)

			finished := m.drainRecorded(t, applyID)

			assert.Equal(t, tc.want, finished.State)
			assert.Zero(t, m.github.RefuseCheckRunWrites.Load(), "the final attempt published the stored block again")
			stored, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
			require.NoError(t, err)
			assert.Equal(t, checkConclusionActionRequired, stored.Conclusion)
			assert.NotContains(t, stored.ChangeSummary, "retry budget exhausted", "the row keeps the re-plan's own result")
			assert.NotContains(t, m.logs.String(), "merge gate re-plan failed")
		})
	}
}

// A sibling's re-plan finds its PR already matches the changed schema, so the
// stored result passes. GitHub refuses that Check Run write. A passing result
// cannot let a merge through that storage blocks, so the request completes and
// leaves the Check Run to the fold's own re-fold, but the write is attempted.
func TestMergeGatePassingReplanWithRefusedWriteCompletes(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_replan_passes", "webhook_mergegate_replan_passes")
	targetDB, err := sql.Open("block-mysql", strings.Replace(e2eTargetDSN, "/target_test", "/"+m.dbName, 1))
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	_, err = targetDB.ExecContext(t.Context(), "CREATE TABLE IF NOT EXISTS `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
	require.NoError(t, err)
	m.github.RefuseCheckRunWrites.Store(1)

	finished := m.drain(t, 91000123)

	assert.Equal(t, storage.MergeGateCompleted, finished.State)
	assert.Zero(t, m.github.RefuseCheckRunWrites.Load(), "the passing re-plan still updated its Check Run")
	stored, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	assert.Equal(t, checkConclusionSuccess, stored.Conclusion, "the re-plan stored a passing result")
	assert.Contains(t, m.logs.String(), "merge gate re-planned sibling PR against the changed schema")
}

// makeMergeGateRequestClaimable moves the retry time of the request for an
// apply into the past, so the next drain claims it.
func makeMergeGateRequestClaimable(t *testing.T, applyID int64) {
	t.Helper()
	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	_, err = db.ExecContext(t.Context(), "UPDATE merge_gate_requests SET retry_after = NOW() - INTERVAL 1 MINUTE WHERE apply_id = ?", applyID)
	require.NoError(t, err)
}

// inboxSwitchStorage refuses every durable webhook inbox insert while down is
// on.
type inboxSwitchStorage struct {
	storage.Storage
	down *atomic.Bool
}

func (s inboxSwitchStorage) WebhookEvents() storage.WebhookEventStore {
	return switchedInbox{s.Storage.WebhookEvents(), s.down}
}

type switchedInbox struct {
	storage.WebhookEventStore
	down *atomic.Bool
}

func (i switchedInbox) Create(ctx context.Context, event *storage.WebhookEvent) (bool, error) {
	if i.down.Load() {
		return false, errors.New("webhook inbox unavailable")
	}
	return i.WebhookEventStore.Create(ctx, event)
}

// A sibling PR is pushed after the fan-out read it, and the new head's plan
// read the schema before this apply ran. The deferral does not block the new
// head blind: storage refuses it and the request fails so its retry
// re-evaluates the new head, which leaves the new head's row as it was.
func TestE2EMergeGateDeferralRetriesWhenSiblingMovedToUnplannedHead(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_defer_moved", "webhook_mergegate_defer_moved")
	applyID := int64(91000109)
	recordRefreshRequest(t, m.svc, &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_defer_moved_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    m.dbName,
		RequestedBy:     "cli:tester@host",
	})
	req, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, req)

	sibling, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, sibling)
	prCtx, cancel, client, err := m.handler.bootstrapMergeGateSibling(t.Context(), req, sibling)
	t.Cleanup(cancel)
	require.NoError(t, err)

	pushed := *sibling
	pushed.ID = 0
	pushed.HeadSHA = "pushedsha789"
	pushed.PlannedThroughRequestID = 0
	require.NoError(t, m.svc.Storage().Checks().Upsert(t.Context(), &pushed))

	err = m.handler.deferSiblingReplan(prCtx, client, req, sibling)
	require.ErrorIs(t, err, storage.ErrCheckHeadMovedPastBlock, "the request retries and re-evaluates the new head")

	got, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "pushedsha789", got.HeadSHA)
	assert.Equal(t, checkConclusionSuccess, got.Conclusion, "the new head is not blocked blind")
	assert.Empty(t, got.BlockingReason)
	assert.Zero(t, got.PlannedThroughRequestID)
	assert.Contains(t, m.logs.String(), "merge gate re-evaluating: a sibling PR moved to a newer head")
}

// A sibling PR is pushed while the request's final attempt fails it closed,
// and the new head's plan read the schema before this apply ran. No retry
// follows, so the final attempt reads the row again and blocks the new head
// instead of leaving it passing on a plan older than the schema change.
func TestE2EMergeGateFinalAttemptFailsMovedSiblingHeadClosed(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_final_moved", "webhook_mergegate_final_moved")
	applyID := int64(91000112)
	recordRefreshRequest(t, m.svc, &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_final_moved_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    m.dbName,
		RequestedBy:     "cli:tester@host",
	})
	req, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, req)

	sibling, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, sibling)
	pushed := *sibling
	pushed.ID = 0
	pushed.HeadSHA = "pushedsha789"
	pushed.PlannedThroughRequestID = 0
	require.NoError(t, m.svc.Storage().Checks().Upsert(t.Context(), &pushed))
	m.github.HeadSHAs = []string{"pushedsha789"}

	err = m.handler.failClosedOnFinalAttempt(t.Context(), req, sibling, errors.New("re-plan failed on the final attempt"))
	require.NoError(t, err)

	got, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "pushedsha789", got.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, got.Conclusion, "the new head is failed closed")
	assert.Equal(t, schemaChangedReplanFailedBlock.blockingReason, got.BlockingReason)
	assert.Equal(t, req.ID, got.PlannedThroughRequestID)
	published := awaitCompletedAggregateCheckRun(t, m.github)
	assert.Equal(t, "pushedsha789", published.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, published.Conclusion)
	assert.Contains(t, m.logs.String(), "merge gate final attempt failing the sibling PR's newer head closed")
}

// An apply defers a sibling PR's re-plan, and a later apply to the same
// database finds that block without a re-plan slot to spare. The later apply
// raises the block's position to its own request, so a plan of the sibling
// that read the schema between the two applies cannot replace the block.
func TestE2EMergeGateLaterApplyRaisesDeferredSiblingPosition(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_defer_raise", "webhook_mergegate_defer_raise")
	record := func(applyID int64) *storage.MergeGateRequest {
		recordRefreshRequest(t, m.svc, &storage.MergeGateRequest{
			ApplyID:         applyID,
			ApplyIdentifier: fmt.Sprintf("apply_mergegate_defer_raise_%d_%d", applyID, time.Now().UnixNano()),
			Environment:     "staging",
			DatabaseType:    "mysql",
			DatabaseName:    m.dbName,
			RequestedBy:     "cli:tester@host",
		})
		req, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
		require.NoError(t, err)
		require.NotNil(t, req)
		return req
	}
	readSibling := func() *storage.Check {
		check, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
		require.NoError(t, err)
		require.NotNil(t, check)
		return check
	}

	first := record(91000110)
	sibling := readSibling()
	prCtx, cancel, client, err := m.handler.bootstrapMergeGateSibling(t.Context(), first, sibling)
	t.Cleanup(cancel)
	require.NoError(t, err)
	require.NoError(t, m.handler.deferSiblingReplan(prCtx, client, first, sibling))
	deferred := readSibling()
	require.Equal(t, schemaChangedReplanDeferredBlock.blockingReason, deferred.BlockingReason)
	require.Equal(t, first.ID, deferred.PlannedThroughRequestID)

	second := record(91000111)
	require.Greater(t, second.ID, first.ID)
	require.True(t, deferredByEarlierRequest(deferred, second))
	raised, err := m.handler.raiseDeferredBlock(t.Context(), second, deferred)
	require.NoError(t, err)
	assert.True(t, raised)

	got := readSibling()
	assert.Equal(t, second.ID, got.PlannedThroughRequestID, "the block now covers the later apply")
	assert.Equal(t, schemaChangedReplanDeferredBlock.blockingReason, got.BlockingReason)
	assert.Equal(t, checkConclusionActionRequired, got.Conclusion)

	between := *got
	between.Conclusion = checkConclusionSuccess
	between.BlockingReason = ""
	stored, err := m.svc.Storage().Checks().UpsertPlanResult(t.Context(), &between, storage.PlanDriftClean, storage.OrderedPlan(first.ID))
	require.ErrorIs(t, err, storage.ErrCheckPlannedThroughNewerRequest)
	assert.False(t, stored, "a plan that read the schema before the later apply cannot pass the sibling")
	assert.Equal(t, checkConclusionActionRequired, readSibling().Conclusion)
}

// A later apply's final attempt cannot raise the position of a block an
// earlier apply deferred, here because its context ended. No attempt follows,
// so the sibling is failed closed at the later apply's position instead of
// keeping a block that a plan made between the two applies could replace. An
// attempt that is not final returns the error and is retried.
func TestE2EMergeGateFinalAttemptFailsDeferredSiblingClosedWhenRaiseFails(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_raise_final", "webhook_mergegate_raise_final")
	record := func(applyID int64) *storage.MergeGateRequest {
		recordRefreshRequest(t, m.svc, &storage.MergeGateRequest{
			ApplyID:         applyID,
			ApplyIdentifier: fmt.Sprintf("apply_mergegate_raise_final_%d_%d", applyID, time.Now().UnixNano()),
			Environment:     "staging",
			DatabaseType:    "mysql",
			DatabaseName:    m.dbName,
			RequestedBy:     "cli:tester@host",
		})
		req, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
		require.NoError(t, err)
		require.NotNil(t, req)
		return req
	}
	readSibling := func() *storage.Check {
		check, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
		require.NoError(t, err)
		require.NotNil(t, check)
		return check
	}

	first := record(91000113)
	sibling := readSibling()
	prCtx, cancel, client, err := m.handler.bootstrapMergeGateSibling(t.Context(), first, sibling)
	t.Cleanup(cancel)
	require.NoError(t, err)
	require.NoError(t, m.handler.deferSiblingReplan(prCtx, client, first, sibling))
	deferred := readSibling()
	require.Equal(t, first.ID, deferred.PlannedThroughRequestID)

	second := record(91000114)
	require.True(t, deferredByEarlierRequest(deferred, second))
	ended, end := context.WithCancel(t.Context())
	end()

	kept, err := m.handler.keepDeferredBlock(ended, second, deferred, false)
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, kept)
	assert.Equal(t, first.ID, readSibling().PlannedThroughRequestID, "an attempt that is not final leaves the row for its retry")

	kept, err = m.handler.keepDeferredBlock(ended, second, deferred, true)
	require.NoError(t, err)
	assert.True(t, kept)
	got := readSibling()
	assert.Equal(t, second.ID, got.PlannedThroughRequestID, "the block now covers the later apply")
	assert.Equal(t, schemaChangedReplanFailedBlock.blockingReason, got.BlockingReason)
	assert.Equal(t, checkConclusionActionRequired, got.Conclusion)
	assert.Contains(t, m.logs.String(), "merge gate final attempt could not raise a deferred sibling PR's block")
}

// A final attempt whose context ends while it re-plans a sibling, because the
// driver lost its lease or the process is shutting down, still fails the
// sibling's stored check state closed. No driver claims the request again, so
// skipping the flip would leave the sibling passing on a stale plan.
func TestE2EMergeGateFinalAttemptFailsSiblingClosedAfterContextEnds(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_final_cancel", "webhook_mergegate_final_cancel")
	m.github.FailAllPRReads.Store(true)
	applyID := int64(91000107)
	req := &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_final_cancel_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    m.dbName,
		RequestedBy:     "cli:tester@host",
	}
	recordRefreshRequest(t, m.svc, req)
	setMergeGateAttempts(t, applyID, maxMergeGateAttempts-1)

	driveCtx, cancelDrive := context.WithCancel(t.Context())
	t.Cleanup(cancelDrive)
	cancelOnRead := func() { cancelDrive() }
	m.github.BeforePRRead.Store(&cancelOnRead)
	m.handler.drainMergeGateRequests(driveCtx, mergeGateTestLeaseOwner)
	m.github.BeforePRRead.Store(nil)

	after, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, after)
	assert.Equal(t, checkConclusionActionRequired, after.Conclusion)
	assert.Equal(t, schemaChangedReplanFailedBlock.blockingReason, after.BlockingReason)
	assert.Contains(t, m.logs.String(), "settling the sibling's stored check state on a detached context")
}

// awaitCompletedAggregateCheckRun returns the next completed aggregate Check
// Run the fake GitHub receives.
func awaitCompletedAggregateCheckRun(t *testing.T, github *planFlowResult) checkRunCapture {
	t.Helper()
	deadline := time.After(webhookIntegrationPollDeadline)
	for {
		select {
		case cr := <-github.checkRuns:
			if cr.Name == "SchemaBot" && cr.Status == checkStatusCompleted {
				return cr
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for a completed aggregate Check Run")
		}
	}
}

// setMergeGateAttempts sets the attempts already spent on the request for an
// apply, so a test can drive the request's final attempt.
func setMergeGateAttempts(t *testing.T, applyID int64, attempts int) {
	t.Helper()
	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()))
	_, err = db.ExecContext(t.Context(), "UPDATE merge_gate_requests SET attempts = ? WHERE apply_id = ?", attempts, applyID)
	require.NoError(t, err)
}
