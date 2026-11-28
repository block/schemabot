//go:build integration

// Merge gate plan ordering. Every plan records the newest merge gate request
// it saw for its target before it read the schema, and storage refuses a plan
// result older than the one it holds. A fan-out skips a sibling PR whose
// stored plan already started after every covered apply, which keeps a retry
// to the siblings that failed.

package webhook

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
