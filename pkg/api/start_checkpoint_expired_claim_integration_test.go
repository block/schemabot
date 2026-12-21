//go:build integration

package api

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/clock"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
)

// An operator sends start to a stopped schema change whose window to resume is
// still open, and the start waits for a driver. The window closes before a
// driver claims the start. The driver does not resume the change, since its
// engine would begin the row copy over under an apply that reads as resumed.
// It fails the start with the reason the record-time refusal gives and leaves
// the operation stopped for a new apply (CO-12). A start claimed while the
// window is still open resumes the change.
func TestClaimedStartIsRefusedWhenTheResumeWindowClosedWhileItWaited(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	ctx := t.Context()
	db := openMatrixStorage(t)
	stor := mysqlstore.New(db)

	setup := func(t *testing.T, identifier string) (seededMultiOpApply, *matrixService, *driveRecorder, *clock.Fake, time.Time) {
		t.Helper()
		resetMatrixTables(t, ctx, db)
		seed := seedGroupedApply(t, ctx, stor, multiOpSeed{
			applyIdentifier: identifier,
			parentState:     state.Apply.Stopped,
			cutoverPolicy:   storage.CutoverPolicyParallel,
			onFailure:       storage.OnFailureHalt,
			deployments:     []string{"eu"},
			opState:         state.ApplyOperation.Stopped,
			taskState:       state.Task.Stopped,
		})
		now := time.Now().UTC().Truncate(time.Second)
		resumeBy := now.Add(time.Minute)
		require.NoError(t, stor.ApplyOperations().SaveProgressMetadata(ctx, seed.opID("eu"),
			apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy}.Metadata()))

		rec := &driveRecorder{}
		svc := newMatrixService(t, stor, matrixClients(stor, rec, map[string]matrixOutcome{"eu": {taskState: state.Task.Completed}}))
		fake := clock.NewFake(now)
		svc.clock = fake

		_, err := svc.ExecuteStart(ctx, apitypes.ControlRequest{
			ApplyID: identifier, Environment: "staging", Caller: "cli:alice", SentAt: now,
		})
		require.NoError(t, err, "the start is accepted while the window is open")
		pending, err := stor.ControlRequests().GetPending(ctx, seed.applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, pending, "the accepted start waits for a driver")
		return seed, svc, rec, fake, resumeBy
	}

	t.Run("ClosedBeforeTheClaim", func(t *testing.T) {
		seed, svc, rec, fake, resumeBy := setup(t, "claim-window-closed")
		fake.Set(resumeBy.Add(time.Second))

		driveNextOperation(t, ctx, svc, 1)

		assert.Empty(t, rec.resumeOrder(), "the engine's start is never called")
		start, err := stor.ControlRequests().GetByOperation(ctx, seed.applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, start)
		assert.Equal(t, storage.ControlRequestFailed, start.Status, "the start is failed")
		assert.Equal(t, (&CheckpointExpiredError{ExpiredAt: resumeBy}).Error(), start.ErrorMessage, "with the reason the record-time refusal gives")
		op, err := stor.ApplyOperations().Get(ctx, seed.opID("eu"))
		require.NoError(t, err)
		assert.Equal(t, state.ApplyOperation.Stopped, op.State, "the operation stays stopped")
		assert.Empty(t, op.LeaseToken, "the claim was handed back")
		assert.Equal(t, state.Apply.Stopped, getApply(t, ctx, stor, seed.applyID).State, "the apply stays stopped")

		driveNextOperation(t, ctx, svc, 1)

		assert.Empty(t, rec.resumeOrder(), "the failed start is not claimed again")
	})

	t.Run("OpenAtTheClaim", func(t *testing.T) {
		seed, svc, rec, _, _ := setup(t, "claim-window-open")

		driveNextOperation(t, ctx, svc, 1)

		assert.Equal(t, []string{"eu"}, rec.resumeOrder(), "the change resumes while its window is open")
		start, err := stor.ControlRequests().GetByOperation(ctx, seed.applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, start)
		assert.NotEqual(t, storage.ControlRequestFailed, start.Status)
	})
}
