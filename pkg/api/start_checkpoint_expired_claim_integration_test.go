//go:build integration

package api

import (
	"context"
	"database/sql"
	"errors"
	"sync"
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

	t.Run("ClosedBeforeTheClaim", func(t *testing.T) {
		f := seedStartWaitingForAClaim(t, ctx, db, stor, nil, "claim-window-closed", "eu")
		f.fake.Set(f.resumeBy.Add(time.Second))

		driveNextOperation(t, ctx, f.svc, 1)

		assert.Empty(t, f.rec.resumeOrder(), "the engine's start is never called")
		start := f.start(t, ctx)
		assert.Equal(t, storage.ControlRequestFailed, start.Status, "the start is failed")
		assert.Equal(t, (&CheckpointExpiredError{ExpiredAt: f.resumeBy}).Error(), start.ErrorMessage, "with the reason the record-time refusal gives")
		f.requireStoppedAndUnclaimed(t, ctx, "eu")
		assert.Equal(t, state.Apply.Stopped, getApply(t, ctx, stor, f.seed.applyID).State, "the apply stays stopped")

		driveNextOperation(t, ctx, f.svc, 1)

		assert.Empty(t, f.rec.resumeOrder(), "the failed start is not claimed again")
	})

	t.Run("OpenAtTheClaim", func(t *testing.T) {
		f := seedStartWaitingForAClaim(t, ctx, db, stor, nil, "claim-window-open", "eu")

		driveNextOperation(t, ctx, f.svc, 1)

		assert.Equal(t, []string{"eu"}, f.rec.resumeOrder(), "the change resumes while its window is open")
		assert.NotEqual(t, storage.ControlRequestFailed, f.start(t, ctx).Status)
	})
}

// The claim checkpoint cannot decide the start: a read or write it needs fails,
// or a read before it fails. The driver does not drive the operation. It hands
// the claim back to stopped, so the next claim is again a claim from stopped
// and is checked again, rather than leaving the operation resuming for the
// next claim to recover as started work past the checkpoint (CO-12).
func TestClaimCheckpointThatCannotDecideReturnsTheClaimToStopped(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	ctx := t.Context()
	db := openMatrixStorage(t)
	real := mysqlstore.New(db)

	t.Run("ReadBeforeTheCheckpointFails", func(t *testing.T) {
		faults := &claimFaults{}
		f := seedStartWaitingForAClaim(t, ctx, db, real, faults, "claim-list-fails", "eu")
		faults.set(func(c *claimFaults) { c.listOnce = true })

		driveNextOperation(t, ctx, f.svc, 1)

		assert.Empty(t, f.rec.resumeOrder())
		f.requireStoppedAndUnclaimed(t, ctx, "eu")
		f.fake.Set(f.resumeBy.Add(time.Second))
		driveNextOperation(t, ctx, f.svc, 1)
		assert.Empty(t, f.rec.resumeOrder(), "the next claim, after the window closed, is checked and not resumed")
		assert.Equal(t, storage.ControlRequestFailed, f.start(t, ctx).Status)
	})

	t.Run("ShutdownEndsTheStartRead", func(t *testing.T) {
		faults := &claimFaults{}
		f := seedStartWaitingForAClaim(t, ctx, db, real, faults, "claim-shutdown", "eu")
		driverCtx, shutdown := context.WithCancel(ctx)
		defer shutdown()
		faults.set(func(c *claimFaults) { c.startRead, c.onStartRead = true, shutdown })

		driveNextOperation(t, driverCtx, f.svc, 1)

		assert.Empty(t, f.rec.resumeOrder())
		f.requireStoppedAndUnclaimed(t, ctx, "eu")
		assert.Equal(t, storage.ControlRequestPending, f.start(t, ctx).Status, "the start waits for the next claim")
	})

	t.Run("FailingTheStartFails", func(t *testing.T) {
		faults := &claimFaults{}
		f := seedStartWaitingForAClaim(t, ctx, db, real, faults, "claim-fail-start-fails", "eu")
		faults.set(func(c *claimFaults) { c.failStart = true })
		f.fake.Set(f.resumeBy.Add(time.Second))

		driveNextOperation(t, ctx, f.svc, 1)

		assert.Empty(t, f.rec.resumeOrder(), "the engine's start is never called")
		f.requireStoppedAndUnclaimed(t, ctx, "eu")
		assert.Equal(t, storage.ControlRequestPending, f.start(t, ctx).Status, "the start waits for the next claim, which checks it again")
	})
}

// A rollout's start resumed one member inside its window, and a driver holds
// it. Another member is claimed after the window closed, and the claim
// checkpoint of a driver holding a third member fails the shared start between
// this claim and its read of the start. This driver reads no pending start. It
// does not drive the member, which would resume it past its window with no
// start to answer, and the member stays stopped (CO-12).
func TestSecondClaimOfAFailedStartIsNotDriven(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	ctx := t.Context()
	db := openMatrixStorage(t)
	real := mysqlstore.New(db)
	faults := &claimFaults{}
	f := seedStartWaitingForAClaim(t, ctx, db, real, faults, "peer-failed-start", "eu", "us")
	_, err := db.ExecContext(ctx, "UPDATE apply_operations SET state = ?, lease_owner = 'peer', lease_token = 'peer-token', updated_at = NOW() WHERE id = ?",
		state.ApplyOperation.Running, f.seed.opID("us"))
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "UPDATE applies SET state = ? WHERE id = ?", state.Apply.Running, f.seed.applyID)
	require.NoError(t, err)
	faults.set(func(c *claimFaults) { c.peerFailsStart = true })
	f.fake.Set(f.resumeBy.Add(time.Second))

	driveNextOperation(t, ctx, f.svc, 1)

	assert.Empty(t, f.rec.resumeOrder(), "the engine's start is never called for a failed start")
	f.requireStoppedAndUnclaimed(t, ctx, "eu")
}

// claimWindowFixture is a stopped apply whose operations each stored a window
// to resume that closes at resumeBy, with an accepted start waiting for a
// driver. The service runs on the clock fake.
type claimWindowFixture struct {
	stor     storage.Storage
	seed     seededMultiOpApply
	svc      *matrixService
	rec      *driveRecorder
	fake     *clock.Fake
	resumeBy time.Time
}

// seedStartWaitingForAClaim builds a claimWindowFixture. Its operations record
// a start time, as an operation that ran before its stop does. When faults is
// not nil the service reads storage through it, and its faults are armed only
// after the start is accepted.
func seedStartWaitingForAClaim(t *testing.T, ctx context.Context, db *sql.DB, real storage.Storage, faults *claimFaults, identifier string, deployments ...string) claimWindowFixture {
	t.Helper()
	resetMatrixTables(t, ctx, db)
	seed := seedGroupedApply(t, ctx, real, multiOpSeed{
		applyIdentifier: identifier,
		parentState:     state.Apply.Stopped,
		cutoverPolicy:   storage.CutoverPolicyParallel,
		onFailure:       storage.OnFailureHalt,
		deployments:     deployments,
		opState:         state.ApplyOperation.Stopped,
		taskState:       state.Task.Stopped,
	})
	_, err := db.ExecContext(ctx, "UPDATE apply_operations SET started_at = NOW() - INTERVAL 10 MINUTE WHERE apply_id = ?", seed.applyID)
	require.NoError(t, err)
	now := time.Now().UTC().Truncate(time.Second)
	resumeBy := now.Add(time.Minute)
	outcomes := map[string]matrixOutcome{}
	for _, d := range deployments {
		require.NoError(t, real.ApplyOperations().SaveProgressMetadata(ctx, seed.opID(d),
			apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy}.Metadata()))
		outcomes[d] = matrixOutcome{taskState: state.Task.Completed}
	}
	var stor = real
	if faults != nil {
		stor = claimFaultStorage{Storage: real, faults: faults}
	}
	rec := &driveRecorder{}
	svc := newMatrixService(t, stor, matrixClients(stor, rec, outcomes))
	fake := clock.NewFake(now)
	svc.clock = fake

	_, err = svc.ExecuteStart(ctx, apitypes.ControlRequest{ApplyID: identifier, Environment: "staging", Caller: "cli:alice", SentAt: now})
	require.NoError(t, err, "the start is accepted while the window is open")
	pending, err := real.ControlRequests().GetPending(ctx, seed.applyID, storage.ControlOperationStart)
	require.NoError(t, err)
	require.NotNil(t, pending, "the accepted start waits for a driver")
	return claimWindowFixture{stor: real, seed: seed, svc: svc, rec: rec, fake: fake, resumeBy: resumeBy}
}

func (f claimWindowFixture) start(t *testing.T, ctx context.Context) *storage.ApplyControlRequest {
	t.Helper()
	start, err := f.stor.ControlRequests().GetByOperation(ctx, f.seed.applyID, storage.ControlOperationStart)
	require.NoError(t, err)
	require.NotNil(t, start)
	return start
}

func (f claimWindowFixture) requireStoppedAndUnclaimed(t *testing.T, ctx context.Context, deployment string) {
	t.Helper()
	op, err := f.stor.ApplyOperations().Get(ctx, f.seed.opID(deployment))
	require.NoError(t, err)
	assert.Equal(t, state.ApplyOperation.Stopped, op.State, "the operation is back in stopped, not left resuming")
	assert.Empty(t, op.LeaseToken, "the claim was handed back")
}

var errInjectedClaimRead = errors.New("injected storage failure")

// claimFaults are the storage failures a test arms after its start is
// accepted.
type claimFaults struct {
	mu sync.Mutex
	// listOnce fails the next read of an apply's operations.
	listOnce bool
	// startRead fails every read of a pending start, after running onStartRead.
	startRead   bool
	onStartRead func()
	// failStart fails every write that fails a pending start.
	failStart bool
	// peerFailsStart fails the pending start just before the next read of it,
	// as the claim checkpoint of a driver holding another rollout member does.
	peerFailsStart bool
}

func (c *claimFaults) set(arm func(*claimFaults)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	arm(c)
}

func (c *claimFaults) take(read func(*claimFaults) bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return read(c)
}

type claimFaultStorage struct {
	storage.Storage
	faults *claimFaults
}

func (s claimFaultStorage) ApplyOperations() storage.ApplyOperationStore {
	return claimFaultOperations{s.Storage.ApplyOperations(), s.faults}
}

func (s claimFaultStorage) ControlRequests() storage.ControlRequestStore {
	return claimFaultControls{s.Storage.ControlRequests(), s.faults}
}

type claimFaultOperations struct {
	storage.ApplyOperationStore
	faults *claimFaults
}

func (o claimFaultOperations) ListByApply(ctx context.Context, applyID int64) ([]*storage.ApplyOperation, error) {
	if o.faults.take(func(c *claimFaults) bool {
		fail := c.listOnce
		c.listOnce = false
		return fail
	}) {
		return nil, errInjectedClaimRead
	}
	return o.ApplyOperationStore.ListByApply(ctx, applyID)
}

type claimFaultControls struct {
	storage.ControlRequestStore
	faults *claimFaults
}

func (c claimFaultControls) GetPending(ctx context.Context, applyID int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op == storage.ControlOperationStart {
		var onRead func()
		fail := c.faults.take(func(f *claimFaults) bool { onRead = f.onStartRead; return f.startRead })
		if fail {
			if onRead != nil {
				onRead()
			}
			return nil, errInjectedClaimRead
		}
		if c.faults.take(func(f *claimFaults) bool {
			peer := f.peerFailsStart
			f.peerFailsStart = false
			return peer
		}) {
			if err := c.ControlRequestStore.FailPending(ctx, applyID, op, "window closed"); err != nil {
				return nil, err
			}
		}
	}
	return c.ControlRequestStore.GetPending(ctx, applyID, op)
}

func (c claimFaultControls) FailPending(ctx context.Context, applyID int64, op storage.ControlOperation, message string) error {
	if op == storage.ControlOperationStart && c.faults.take(func(f *claimFaults) bool { return f.failStart }) {
		return errInjectedClaimRead
	}
	return c.ControlRequestStore.FailPending(ctx, applyID, op, message)
}
