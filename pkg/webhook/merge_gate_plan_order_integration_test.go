//go:build integration

// Merge gate plan ordering. Every plan records the newest merge gate request
// it saw for its target before it read the schema, and storage refuses a plan
// result older than the one it holds. A fan-out skips a sibling PR whose
// stored plan already started after every covered apply, which keeps a retry
// to the siblings that failed.

package webhook

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// recordPlanOrderRequest records a pending merge gate request for the
// harness target and returns it with its id.
func (m *mergeGateSkipHarness) recordPlanOrderRequest(t *testing.T, applyID int64) *storage.MergeGateRequest {
	t.Helper()
	return recordRefreshRequest(t, m.svc, &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_order_%d_%d", applyID, time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    m.dbName,
		RequestedBy:     "cli:tester@host",
	})
}

func (m *mergeGateSkipHarness) storedCheck(t *testing.T) *storage.Check {
	t.Helper()
	after, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, after)
	return after
}

// A sibling PR's re-plan records the request it was planned through. A plan
// for the same head that read the schema before the apply completed then
// lands after it, and storage refuses it, so the re-planned result stays.
func TestE2EMergeGateReplanRefusesOlderPlan(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_order", "webhook_mergegate_order")

	finished := m.drain(t, 91000201)

	require.Equal(t, storage.MergeGateCompleted, finished.State)
	refreshed := m.storedCheck(t)
	require.NotEqual(t, m.seeded.ChangeSummary, refreshed.ChangeSummary, "the fan-out re-planned the sibling")
	assert.Equal(t, finished.ID, refreshed.PlannedThroughRequestID)

	stale := *m.seeded
	stored, err := m.svc.Storage().Checks().UpsertPlanResult(t.Context(), &stale, storage.PlanDriftClean, storage.OrderedPlan(finished.ID-1))
	require.ErrorIs(t, err, storage.ErrCheckPlannedThroughNewerRequest)
	assert.False(t, stored)
	after := m.storedCheck(t)
	assert.Equal(t, refreshed.ChangeSummary, after.ChangeSummary, "the older plan does not replace the re-planned result")
	assert.Equal(t, finished.ID, after.PlannedThroughRequestID)
}

// A sibling PR whose stored plan started after the apply completed already
// reflects the schema change. The fan-out leaves it alone and completes.
func TestE2EMergeGateSkipsSiblingAlreadyPlannedThroughRequest(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_current", "webhook_mergegate_current")
	applyID := int64(91000202)
	req := m.recordPlanOrderRequest(t, applyID)

	current := *m.seeded
	current.ChangeSummary = "planned after the schema change"
	stored, err := m.svc.Storage().Checks().UpsertPlanResult(t.Context(), &current, storage.PlanDriftClean, storage.OrderedPlan(req.ID))
	require.NoError(t, err)
	require.True(t, stored)

	m.handler.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	finished, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
	assert.Contains(t, m.logs.String(), "merge gate skipping sibling PR whose stored plan already reflects the schema change")
	after := m.storedCheck(t)
	assert.Equal(t, "planned after the schema change", after.ChangeSummary)
	assert.Equal(t, req.ID, after.PlannedThroughRequestID)
}

// A row the merge gate failed closed carries the marker of the requests it
// stands for, yet a later fan-out still re-plans it so it can be released.
// When a plan that started after a newer apply has already stored its result,
// the re-plan yields to it instead of replacing it.
func TestE2EMergeGateReplansFailedClosedSiblingAndYieldsToNewerPlan(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_flipped", "webhook_mergegate_flipped")
	applyID := int64(91000203)
	req := m.recordPlanOrderRequest(t, applyID)

	newer := req.ID + 1000
	blocked := *m.seeded
	blocked.Conclusion = checkConclusionActionRequired
	blocked.BlockingReason = schemaChangedReplanFailedBlock.blockingReason
	blocked.ChangeSummary = "failed closed by an earlier fan-out"
	stored, err := m.svc.Storage().Checks().UpsertPlanResult(t.Context(), &blocked, storage.PlanDriftClean, storage.OrderedPlan(newer))
	require.NoError(t, err)
	require.True(t, stored)

	m.handler.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	finished, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
	logs := m.logs.String()
	assert.NotContains(t, logs, "merge gate skipping sibling PR whose stored plan already reflects the schema change",
		"a failed-closed row is re-planned, never skipped as current")
	assert.Contains(t, logs, "merge gate re-plan not stored: a plan that started after a newer apply on the target already stored its result")
	after := m.storedCheck(t)
	assert.Equal(t, "failed closed by an earlier fan-out", after.ChangeSummary)
	assert.Equal(t, newer, after.PlannedThroughRequestID)
}

// A plan from the plan command records the newest merge gate request for its
// target, so a later fan-out can tell its result already reflects that apply.
func TestE2EPlanCommandRecordsPlanPosition(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_order_plancmd", "webhook_order_plancmd")
	req := m.recordPlanOrderRequest(t, 91000301)

	m.handler.handlePlanCommand(httptest.NewRecorder(), "octocat/hello-world", 1, 12345, "", "alice", CommandResult{Environment: "staging", Database: m.dbName})

	after := m.storedCheck(t)
	assert.NotEqual(t, m.seeded.ChangeSummary, after.ChangeSummary, "the plan command stored a new result")
	assert.Equal(t, req.ID, after.PlannedThroughRequestID)
}

// The multi-environment plan that runs on a push records the plan position
// the same way.
func TestE2EAutoPlanRecordsPlanPosition(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_order_autoplan", "webhook_order_autoplan")
	req := m.recordPlanOrderRequest(t, 91000302)

	m.handler.handleMultiEnvPlan("octocat/hello-world", 1, m.dbName, "", 12345, "hubot", true, 0, true, 0, nil, prSchemaAdmission{})

	after := m.storedCheck(t)
	assert.NotEqual(t, m.seeded.ChangeSummary, after.ChangeSummary, "the auto-plan stored a new result")
	assert.Equal(t, req.ID, after.PlannedThroughRequestID)
}

// An apply started from a PR comment stores the plan it runs with that plan's
// position, and the apply's own lifecycle keeps it.
func TestE2EApplyCommandRecordsPlanPosition(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_order_apply", "webhook_order_apply")
	req := m.recordPlanOrderRequest(t, 91000303)
	t.Cleanup(func() {
		_ = m.svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), m.dbName, "mysql")
	})

	rr := httptest.NewRecorder()
	m.handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot apply -e staging", isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	require.Contains(t, rr.Body.String(), "apply started")

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		applies, err := m.svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
		if !assert.NoError(collect, err) {
			return
		}
		for _, a := range applies {
			if a.Database == m.dbName && state.IsState(a.State, state.Apply.Completed) {
				return
			}
		}
		assert.Fail(collect, "no completed apply for the target database yet")
	}, webhookIntegrationPollDeadline, 100*time.Millisecond)

	assert.Equal(t, req.ID, m.storedCheck(t).PlannedThroughRequestID)
}

// A request whose driver stopped on its final attempt never finished its
// fan-out. The stuck sweep fails the sibling's stored check state closed with
// the request's position, so a plan that read the schema before the apply
// cannot replace it, and only then terminates the request.
func TestE2EMergeGateStuckSweepFailsSiblingsClosedBeforeTerminating(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_stuck", "webhook_mergegate_stuck")
	applyID := int64(91000304)
	req := m.recordPlanOrderRequest(t, applyID)
	wedgeMergeGateRequest(t, applyID)

	m.handler.terminateStuckMergeGateRequests(t.Context())

	finished, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateFailed, finished.State)
	assert.Equal(t, stuckMergeGateReason, finished.LastError)

	after := m.storedCheck(t)
	assert.Equal(t, checkConclusionActionRequired, after.Conclusion)
	assert.Equal(t, schemaChangedReplanFailedBlock.blockingReason, after.BlockingReason)
	assert.Equal(t, req.ID, after.PlannedThroughRequestID)

	stale := *m.seeded
	stored, err := m.svc.Storage().Checks().UpsertPlanResult(t.Context(), &stale, storage.PlanDriftClean, storage.OrderedPlan(req.ID-1))
	require.ErrorIs(t, err, storage.ErrCheckPlannedThroughNewerRequest)
	assert.False(t, stored, "a plan older than the request does not lift the block")
}

// When the sibling's stored check state cannot be failed closed, the stuck
// request is left wedged so the next sweep tries again.
func TestE2EMergeGateStuckSweepKeepsRequestWhenSiblingCannotFailClosed(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_mergegate_stuck_keep", "webhook_mergegate_stuck_keep")
	applyID := int64(91000305)
	m.recordPlanOrderRequest(t, applyID)
	wedgeMergeGateRequest(t, applyID)
	// With no GitHub App configured the sweep fails the stored check state
	// closed but cannot update the Check Run or queue a re-plan.
	m.handler.ghClients = ghclient.ClientSet{}

	m.handler.terminateStuckMergeGateRequests(t.Context())

	still, err := m.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, still)
	assert.Equal(t, storage.MergeGateProcessing, still.State, "the request stays wedged for the next sweep")
	assert.Contains(t, m.logs.String(), "the request stays wedged and the next sweep retries")
}

// wedgeMergeGateRequest leaves the request for an apply as a driver that
// stopped on its final attempt would: processing, at the attempt cap, with an
// expired lease.
func wedgeMergeGateRequest(t *testing.T, applyID int64) {
	t.Helper()
	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()))
	_, err = db.ExecContext(t.Context(), `
		UPDATE merge_gate_requests
		SET state = ?, attempts = ?, lease_owner = 'stopped-driver', lease_token = 'stopped-token',
		    lease_expires_at = NOW(6) - INTERVAL 1 MINUTE
		WHERE apply_id = ?`, storage.MergeGateProcessing, maxMergeGateAttempts, applyID)
	require.NoError(t, err)
}
