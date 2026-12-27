//go:build integration

package api

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/tern"
)

// An apply or operation paused for retry is waiting for a driver. Once a driver
// claims it, the work is running again, so neither the operation row nor the
// apply row may still read failed_retryable when the drive begins: operators
// would see the apply as retrying for as long as the drive lasts, and the
// leased row would stay claimable to another driver. Every claim path that
// hands out retryable work is covered: a single deployment driven under its
// parent's lease, a rollout member redispatched under its own lease, and a
// retry whose driver crashed, recovered under either lease.
func TestOperator_ReclaimedRetryableWorkIsRunningWhenItsDriveBegins(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	tests := []struct {
		name string
		seed multiOpSeed
		// crashed backdates the parent and its operations past the staleness
		// window, as a driver that died mid-retry leaves them.
		crashed bool
		// driven is the member whose drive the test watches.
		driven string
	}{
		{
			name:   "single deployment retried under its parent's lease",
			seed:   retryPausedSingleDeployment(state.Apply.FailedRetryable),
			driven: "region-a",
		},
		{
			name:   "rollout member redispatched under its own lease",
			seed:   retryPausedRolloutMember(state.Apply.FailedRetryable),
			driven: "region-b",
		},
		{
			name:    "single deployment whose retry driver crashed",
			seed:    retryPausedSingleDeployment(state.Apply.Running),
			crashed: true,
			driven:  "region-a",
		},
		{
			name:    "rollout member whose retry driver crashed",
			seed:    retryPausedRolloutMember(state.Apply.Running),
			crashed: true,
			driven:  "region-b",
		},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db := openMatrixStorage(t)
			stor := mysqlstore.New(db)

			tc.seed.applyIdentifier = fmt.Sprintf("retry-reclaim-%d", i)
			tc.seed.cutoverPolicy = storage.CutoverPolicyRolling
			tc.seed.onFailure = storage.OnFailureHalt
			seed := seedGroupedApply(t, ctx, stor, tc.seed)
			if tc.crashed {
				_, err := db.ExecContext(ctx, "UPDATE applies SET updated_at = NOW() - INTERVAL 2 MINUTE WHERE id = ?", seed.applyID)
				require.NoError(t, err, "backdate the parent apply heartbeat")
				stalenessBackdate(t, ctx, db, seed.applyID)
			}

			probe := &driveStartProbe{stor: stor}
			clients := make(map[string]tern.Client, len(tc.seed.deployments))
			for _, dep := range tc.seed.deployments {
				clients[dep+"/staging"] = probe
			}
			svc := newMatrixService(t, stor, clients)
			driveNextOperation(t, ctx, svc, 1)

			started, ok := probe.startOf(seed.opID(tc.driven))
			require.True(t, ok, "the retryable member must be driven")
			assert.NotEqual(t, state.ApplyOperation.FailedRetryable, started.operation,
				"the driven operation must not read as retrying")
			assert.NotEqual(t, state.Apply.FailedRetryable, started.apply,
				"the apply must not read as retrying while its only paused work is driven")
		})
	}
}

// retryPausedSingleDeployment seeds an apply with one deployment whose
// operation is paused for retry.
func retryPausedSingleDeployment(parentState string) multiOpSeed {
	return multiOpSeed{
		parentState: parentState,
		deployments: []string{"region-a"},
		opState:     state.ApplyOperation.FailedRetryable,
		taskState:   state.Task.FailedRetryable,
	}
}

// retryPausedRolloutMember seeds a rollout whose first member completed and
// whose second, region-b, is paused for retry.
func retryPausedRolloutMember(parentState string) multiOpSeed {
	return multiOpSeed{
		parentState: parentState,
		deployments: []string{"region-a", "region-b"},
		perOpState: map[string]string{
			"region-a": state.ApplyOperation.Completed,
			"region-b": state.ApplyOperation.FailedRetryable,
		},
		perTaskState: map[string]string{
			"region-a": state.Task.Completed,
			"region-b": state.Task.FailedRetryable,
		},
	}
}

// driveStartProbe is a tern.Client that records the stored apply and
// operation states each drive starts from, and then ends the drive without
// changing anything.
type driveStartProbe struct {
	*mockTernClient
	stor storage.Storage

	mu     sync.Mutex
	starts map[int64]storedDriveStart
}

type storedDriveStart struct {
	apply, operation string
}

func (p *driveStartProbe) ResumeApplyOperation(ctx context.Context, apply *storage.Apply, applyOperationID int64) error {
	op, err := p.stor.ApplyOperations().Get(ctx, applyOperationID)
	if err != nil {
		return fmt.Errorf("probe: load operation %d: %w", applyOperationID, err)
	}
	parent, err := p.stor.Applies().Get(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("probe: load apply %d: %w", apply.ID, err)
	}
	if op == nil || parent == nil {
		return fmt.Errorf("probe: operation %d or apply %d not found", applyOperationID, apply.ID)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.starts == nil {
		p.starts = map[int64]storedDriveStart{}
	}
	p.starts[applyOperationID] = storedDriveStart{apply: parent.State, operation: op.State}
	return nil
}

func (p *driveStartProbe) startOf(operationID int64) (storedDriveStart, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	start, ok := p.starts[operationID]
	return start, ok
}
