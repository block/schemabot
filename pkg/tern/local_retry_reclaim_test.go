package tern

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A driver re-claims a local-mode apply paused for an automatic retry. The
// claim stored it running, but the driver reasons from the apply as it was
// before the claim, failed_retryable. When the retried table reaches the
// engine, the stored apply must still read running: writing the pre-claim copy
// back would show the apply as retrying for as long as the copy runs.
func TestResumeApplyWithTasks_ReclaimedRetryStaysRunningWhileTheEngineRuns(t *testing.T) {
	taskStore := &exactProgressTaskStore{}
	c, sibling, apply, applies, tasks := newLandedSiblingResume(t, taskStore, &mockApplyLogStore{})
	eng := &storedStateAtApplyEngine{landedSiblingEngine: sibling, applies: applies}
	c.spiritEngine = eng
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	applies.stored = *apply
	apply.State = state.Apply.FailedRetryable
	c.storage.(*exactProgressStorage).plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	landed, retried := tasks[0], tasks[1]
	now := time.Now()
	landed.State = state.Task.Completed
	landed.CompletedAt = &now
	retried.State = state.Task.FailedRetryable
	retried.ErrorMessage = "lost connection to the target during the copy"
	taskStore.tasks = tasks

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	require.Equal(t, []string{"ALTER TABLE `users` ADD COLUMN `name` varchar(255)"}, eng.applied, "the retried task runs")
	assert.Equal(t, []string{state.Apply.Running}, eng.storedAtApply, "the stored apply reads running while the retried table runs")
	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.Equal(t, state.Apply.Completed, stored.State)
}

// storedStateAtApplyEngine records the stored apply state each time a table
// reaches the engine.
type storedStateAtApplyEngine struct {
	*landedSiblingEngine
	applies       *snapshotApplyStore
	storedAtApply []string
}

func (e *storedStateAtApplyEngine) Apply(ctx context.Context, req *engine.ApplyRequest) (*engine.ApplyResult, error) {
	e.storedAtApply = append(e.storedAtApply, e.applies.stored.State)
	return e.landedSiblingEngine.Apply(ctx, req)
}
