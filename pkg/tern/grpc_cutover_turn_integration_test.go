//go:build integration

package tern

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// cutoverTurnMember is one operation of a seeded multi-operation apply: its
// deployment, the shard work key that tells same-deployment operations apart,
// the remote apply it was dispatched to, and the state of it and its task.
type cutoverTurnMember struct {
	deployment string
	// target defaults to one target per deployment.
	target       string
	operationKey string
	remoteID     string
	// remoteOperationID is the remote operation a dispatch returned for a
	// target that shares its deployment's remote apply with sibling targets.
	remoteOperationID string
	opState           string
	taskState         string
}

// seedCutoverTurnApply stores a running multi-operation apply started with
// manual --defer-cutover, one task per operation, and a pending operator
// cutover request. It returns the apply and its operations in member order.
func seedCutoverTurnApply(t *testing.T, stor storage.Storage, identifier, cutoverPolicy string, members []cutoverTurnMember) (*storage.Apply, []*storage.ApplyOperation) {
	t.Helper()
	ctx := t.Context()
	now := time.Now()
	options := storage.MarshalApplyOptions(storage.ApplyOptions{DeferCutover: true})
	apply := &storage.Apply{
		ApplyIdentifier: identifier,
		Database:        "payments",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Deployment:      members[0].deployment,
		Caller:          "cutover-turn-test",
		Engine:          storage.EngineForType(storage.DatabaseTypeMySQL),
		State:           state.Apply.Running,
		Options:         options,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	groups := make([]*storage.ApplyOperationWithTasks, 0, len(members))
	for _, m := range members {
		target := m.target
		if target == "" {
			target = "payments-" + m.deployment
		}
		groups = append(groups, &storage.ApplyOperationWithTasks{
			Operation: &storage.ApplyOperation{
				Deployment:          m.deployment,
				OperationKey:        m.operationKey,
				Target:              target,
				ExternalID:          m.remoteID,
				ExternalOperationID: m.remoteOperationID,
				State:               m.opState,
				CutoverPolicy:       cutoverPolicy,
				OnFailure:           storage.OnFailureHalt,
				CreatedAt:           now,
				UpdatedAt:           now,
			},
			Tasks: []*storage.Task{{
				TaskIdentifier: identifier + "-" + m.deployment + "-" + m.operationKey,
				Database:       "payments",
				DatabaseType:   storage.DatabaseTypeMySQL,
				Engine:         storage.EngineForType(storage.DatabaseTypeMySQL),
				Repository:     "octocat/hello-world",
				PullRequest:    1,
				Environment:    "staging",
				State:          m.taskState,
				Options:        options,
				Namespace:      "payments",
				TableName:      "widgets",
				DDL:            "ALTER TABLE widgets ADD COLUMN c int",
				DDLAction:      "alter",
				CreatedAt:      now,
				UpdatedAt:      now,
			}},
		})
	}
	applyID, err := stor.Applies().CreateWithGroupedOperations(ctx, apply, groups)
	require.NoError(t, err, "seed multi-operation apply")
	apply.ID = applyID

	ops := make([]*storage.ApplyOperation, 0, len(groups))
	for _, group := range groups {
		op, err := stor.ApplyOperations().Get(ctx, group.Operation.ID)
		require.NoError(t, err)
		require.NotNil(t, op)
		ops = append(ops, op)
	}
	requestCutover(t, stor, applyID)
	return apply, ops
}

// requestCutover records a pending operator cutover request for the apply.
func requestCutover(t *testing.T, stor storage.Storage, applyID int64) {
	t.Helper()
	requestCutoverBoundTo(t, stor, applyID, 0)
}

// requestCutoverBoundTo records a pending operator cutover request bound to
// one operation, as intake binds it to the first parked member nothing holds.
// A zero operation ID records an unbound request.
func requestCutoverBoundTo(t *testing.T, stor storage.Storage, applyID, operationID int64) {
	t.Helper()
	req := &storage.ApplyControlRequest{
		ApplyID:     applyID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}
	if operationID != 0 {
		req.Metadata = storage.CutoverRequestMetadata(operationID)
	}
	_, alreadyPending, err := stor.ControlRequests().RequestPending(t.Context(), req)
	require.NoError(t, err)
	require.False(t, alreadyPending)
}

// driveCutoverRequestAs runs one pass of the pending-cutover handling as the
// drive of op would: an operation-scoped drive holding its own copy of the
// parent apply, loaded the way the operator loads it.
func driveCutoverRequestAs(t *testing.T, client *GRPCClient, apply *storage.Apply, op *storage.ApplyOperation) {
	t.Helper()
	driveApply := *apply
	driveApply.Deployment = op.Deployment
	scope, err := client.loadOperationApplyTaskScope(t.Context(), &driveApply, op.ID)
	require.NoError(t, err)
	require.NoError(t, client.processPendingCutoverControlRequest(t.Context(), &driveApply, scope))
}

// setMemberState moves one operation and its tasks to a new state, as the
// data plane's progress would.
func setMemberState(t *testing.T, stor storage.Storage, op *storage.ApplyOperation, opState, taskState string) {
	t.Helper()
	ctx := t.Context()
	tasks, err := stor.Tasks().GetByApplyOperationID(ctx, op.ID)
	require.NoError(t, err)
	for _, task := range tasks {
		task.State = taskState
		require.NoError(t, stor.Tasks().Update(ctx, task))
	}
	if opState == state.ApplyOperation.Completed {
		require.NoError(t, stor.ApplyOperations().MarkCompleted(ctx, op.ID))
		return
	}
	require.NoError(t, stor.ApplyOperations().UpdateState(ctx, op.ID, opState))
}

// requireCutoverRequestPending asserts whether the apply has a pending cutover
// request.
func requireCutoverRequestPending(t *testing.T, stor storage.Storage, applyID int64, pending bool, msg string) {
	t.Helper()
	req, err := stor.ControlRequests().GetPending(t.Context(), applyID, storage.ControlOperationCutover)
	require.NoError(t, err)
	if pending {
		require.NotNil(t, req, msg)
		return
	}
	require.Nil(t, req, msg)
}

// A barrier rollout started with --defer-cutover has two later deployments
// parked while the first is still copying. The operator's single cutover
// request must not be taken by a parked later deployment, whose drive would
// cut over its own target out of deployment order, nor by the copying
// deployment, which has nothing to cut over. It waits until the first
// deployment parks and is then cut over there; the next request goes to the
// next deployment in order, never past it.
func TestGRPCClient_CutoverRequestWaitsForTheDeploymentWhoseTurnItIs(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-turn-order", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", remoteID: "remote-eu", opState: state.ApplyOperation.Running, taskState: state.Task.Running},
		{deployment: "us", remoteID: "remote-us", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "au", remoteID: "remote-au", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	eu, us, au := ops[0], ops[1], ops[2]

	driveCutoverRequestAs(t, client, apply, us)
	driveCutoverRequestAs(t, client, apply, au)
	driveCutoverRequestAs(t, client, apply, eu)
	assert.Empty(t, server.getCutoverApplyID(), "no deployment may cut over while the first in order is still copying")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the request waits for the deployment whose turn it is")

	setMemberState(t, stor, eu, state.ApplyOperation.WaitingForCutover, state.Task.WaitingForCutover)
	driveCutoverRequestAs(t, client, apply, au)
	assert.Empty(t, server.getCutoverApplyID(), "a later parked deployment still waits for the first")
	driveCutoverRequestAs(t, client, apply, eu)
	assert.Equal(t, "remote-eu", server.getCutoverApplyID(), "the first deployment takes the request once it parks")
	requireCutoverRequestPending(t, stor, apply.ID, false, "the request is completed by the deployment that took it")

	setMemberState(t, stor, eu, state.ApplyOperation.Completed, state.Task.Completed)
	requestCutover(t, stor, apply.ID)
	driveCutoverRequestAs(t, client, apply, au)
	assert.Equal(t, "remote-eu", server.getCutoverApplyID(), "the third deployment may not skip past the second")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the next request waits for the second deployment")
	driveCutoverRequestAs(t, client, apply, us)
	assert.Equal(t, "remote-us", server.getCutoverApplyID(), "the second deployment takes the next request")
	requireCutoverRequestPending(t, stor, apply.ID, false, "the second deployment completes the request")
}

// Under the parallel policy every deployment copies at once, so the first
// deployment can park while a later one is still copying. The copying
// deployment's drive sees the apply as ready for cutover — a sibling is
// parked — but has nothing of its own to cut over, so it must leave the
// request for the parked deployment rather than send the cutover to its own
// still-copying remote apply.
func TestGRPCClient_CopyingDeploymentLeavesCutoverRequestForParkedDeployment(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-turn-copying", storage.CutoverPolicyParallel, []cutoverTurnMember{
		{deployment: "eu", remoteID: "remote-eu", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "us", remoteID: "remote-us", opState: state.ApplyOperation.Running, taskState: state.Task.Running},
	})

	driveCutoverRequestAs(t, client, apply, ops[1])
	assert.Empty(t, server.getCutoverApplyID(), "a copying deployment must not take the cutover request")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the request stays pending for the parked deployment")

	driveCutoverRequestAs(t, client, apply, ops[0])
	assert.Equal(t, "remote-eu", server.getCutoverApplyID())
	requireCutoverRequestPending(t, stor, apply.ID, false, "the parked deployment completes the request")
}

// The shard work operations of one deployment share its remote apply and cut
// over together. A shard still copying ahead of a parked one in the same
// deployment therefore does not hold the parked shard's turn, and the parked
// shard's drive cuts over the deployment's remote apply.
func TestGRPCClient_ShardSiblingDoesNotHoldCutoverRequest(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-turn-shards", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", operationKey: "commerce/-80/widgets", remoteID: "remote-eu", opState: state.ApplyOperation.Running, taskState: state.Task.Running},
		{deployment: "eu", operationKey: "commerce/80-/widgets", remoteID: "remote-eu", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})

	driveCutoverRequestAs(t, client, apply, ops[1])
	assert.Equal(t, "remote-eu", server.getCutoverApplyID(), "a parked shard cuts over its deployment's batch")
	requireCutoverRequestPending(t, stor, apply.ID, false, "the parked shard completes the request")
}

// A rolling rollout serializes whole deployments, so the one member that has
// parked is the only one active. Its drive takes the cutover request exactly
// as before: the turn gate applies only where the automatic cutover claim
// orders the swaps.
func TestGRPCClient_RollingDeploymentTakesCutoverRequestUnchanged(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-turn-rolling", storage.CutoverPolicyRolling, []cutoverTurnMember{
		{deployment: "eu", remoteID: "remote-eu", opState: state.ApplyOperation.Completed, taskState: state.Task.Completed},
		{deployment: "us", remoteID: "remote-us", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "au", opState: state.ApplyOperation.Pending, taskState: state.Task.Pending},
	})

	driveCutoverRequestAs(t, client, apply, ops[1])
	assert.Equal(t, "remote-us", server.getCutoverApplyID())
	requireCutoverRequestPending(t, stor, apply.ID, false, "the parked rolling deployment completes the request")
}

// A rolling rollout started with --defer-cutover runs a deployment's two
// shards as sibling operations of its one remote apply, each with its own
// remote operation there. Shard 80- has parked while shard -80 is still
// copying, so the apply is ready for cutover. A cutover call is scoped to the
// calling shard's remote operation, so the copying shard's drive leaves the
// request for the parked shard rather than spending it on a shard that has
// nothing to cut over, and the parked shard's drive cuts over its own remote
// operation.
func TestGRPCClient_CopyingShardLeavesRollingCutoverRequestForParkedShard(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-turn-rolling-shards", storage.CutoverPolicyRolling, []cutoverTurnMember{
		{deployment: "eu", operationKey: "commerce/-80/widgets", remoteID: "remote-eu", remoteOperationID: "901", opState: state.ApplyOperation.Running, taskState: state.Task.Running},
		{deployment: "eu", operationKey: "commerce/80-/widgets", remoteID: "remote-eu", remoteOperationID: "902", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	copying, parked := ops[0], ops[1]

	driveCutoverRequestAs(t, client, apply, copying)
	assert.Nil(t, server.getCutoverRequest(), "the copying shard sends no cutover")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the copying shard leaves the request for the parked shard")

	driveCutoverRequestAs(t, client, apply, parked)
	cutoverReq := server.getCutoverRequest()
	require.NotNil(t, cutoverReq, "the parked shard sends the cutover")
	assert.Equal(t, "remote-eu", cutoverReq.ApplyId)
	assert.Equal(t, "902", cutoverReq.ApplyOperationId, "the cutover is scoped to the parked shard's own remote operation")
	requireCutoverRequestPending(t, stor, apply.ID, false, "the parked shard completes the request")
}

// Two targets listed under one deployment are separate rollout members, each
// its own database with its own cutover, sharing the deployment's one remote
// apply as their own remote operations. A barrier rollout started with
// --defer-cutover whose first target is stopped therefore holds the second
// target's cutover, even though both targets belong to the same deployment.
// Once the first target is copying again it holds nothing, unlike an earlier
// deployment, and the second target cuts over, naming its own remote
// operation.
func TestGRPCClient_StoppedEarlierTargetOfTheSameDeploymentHoldsCutoverRequest(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-turn-targets", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "primary", target: "orders-001", operationKey: "orders-001", remoteID: "remote-primary", remoteOperationID: "remote-op-001", opState: state.ApplyOperation.Stopped, taskState: state.Task.Stopped},
		{deployment: "primary", target: "orders-002", operationKey: "orders-002", remoteID: "remote-primary", remoteOperationID: "remote-op-002", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})

	driveCutoverRequestAs(t, client, apply, ops[1])
	assert.Empty(t, server.getCutoverApplyID(), "a later target may not cut over while an earlier target is stopped")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the request waits while the earlier target is stopped")

	setMemberState(t, stor, ops[0], state.ApplyOperation.Running, state.Task.Running)
	driveCutoverRequestAs(t, client, apply, ops[1])
	cutoverReq := server.getCutoverRequest()
	require.NotNil(t, cutoverReq, "the later target takes the request while the earlier one is copying again")
	assert.Equal(t, "remote-primary", cutoverReq.ApplyId)
	assert.Equal(t, "remote-op-002", cutoverReq.ApplyOperationId, "the later target cuts over only its own remote operation")
	requireCutoverRequestPending(t, stor, apply.ID, false, "the later target completes the request")
}

// One cutover command cuts over one member. A request accepted for eu is bound
// to eu, so us's drive leaves it alone while eu can still take it. If eu then
// completes while the request is still pending, as happens when the data plane
// took eu's cutover but its answer never came back, the request is settled as
// landed rather than taken by us: us cuts over only on a command of its own.
func TestGRPCClient_BoundCutoverRequestNeverPassesToTheNextMember(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-turn-bound", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", remoteID: "remote-eu", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "us", remoteID: "remote-us", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	eu, us := ops[0], ops[1]
	require.NoError(t, stor.ControlRequests().CompletePending(t.Context(), apply.ID, storage.ControlOperationCutover))
	requestCutoverBoundTo(t, stor, apply.ID, eu.ID)

	driveCutoverRequestAs(t, client, apply, us)
	assert.Empty(t, server.getCutoverApplyID(), "a request bound to eu is not us's to take")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the request waits for eu")

	setMemberState(t, stor, eu, state.ApplyOperation.Completed, state.Task.Completed)
	driveCutoverRequestAs(t, client, apply, us)
	assert.Empty(t, server.getCutoverApplyID(), "eu's command must not cut over us")
	requireCutoverRequestPending(t, stor, apply.ID, false, "the request settles once eu has cut over")
	settled, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, storage.ControlRequestCompleted, settled.Status, "eu's cutover landed, so its command completed")

	requestCutoverBoundTo(t, stor, apply.ID, us.ID)
	driveCutoverRequestAs(t, client, apply, us)
	assert.Equal(t, "remote-us", server.getCutoverApplyID(), "us cuts over on its own command")
}

// A request bound to a member that ended without cutting over had no effect,
// so it is failed rather than left pending for a member that will never take
// it, or passed to the next one.
func TestGRPCClient_CutoverRequestBoundToAFailedMemberFails(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-turn-bound-failed", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", remoteID: "remote-eu", opState: state.ApplyOperation.Failed, taskState: state.Task.Failed},
		{deployment: "us", remoteID: "remote-us", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	require.NoError(t, stor.ControlRequests().CompletePending(t.Context(), apply.ID, storage.ControlOperationCutover))
	requestCutoverBoundTo(t, stor, apply.ID, ops[0].ID)

	driveCutoverRequestAs(t, client, apply, ops[1])
	assert.Empty(t, server.getCutoverApplyID(), "a request bound to a failed member cuts nothing over")
	settled, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, storage.ControlRequestFailed, settled.Status)
	assert.Equal(t, "cutover request was not applied because the member it was accepted for is failed", settled.ErrorMessage)
}

func (s *capturingTernServer) getCutoverCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cutoverCalls
}

// requestCutoverSet records a pending operator cutover request bound to every
// operation in ids, as intake binds a deferred apply's command to every member
// free to cut over.
func requestCutoverSet(t *testing.T, stor storage.Storage, applyID int64, ids ...int64) {
	t.Helper()
	metadata, err := storage.CutoverRequestSetMetadata(ids)
	require.NoError(t, err)
	_, alreadyPending, err := stor.ControlRequests().RequestPending(t.Context(), &storage.ApplyControlRequest{
		ApplyID:     applyID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
		Metadata:    metadata,
	})
	require.NoError(t, err)
	require.False(t, alreadyPending)
}

// Two shards of the eu deployment share its remote apply and both wait at
// their cutover when the operator sends one cutover for the apply started
// with --defer-cutover. Each shard's drive sends the command to the remote
// apply once, naming both remote operations, so the data plane records one
// request for both shards whichever drive reaches it first. The request stays
// pending until both shards have cut over, and completes then.
func TestGRPCClient_DeferredCutoverSetIsSentToTheRemoteApplyForEveryShard(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-set-shards", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", operationKey: "commerce/-80/widgets", remoteID: "remote-eu", remoteOperationID: "41", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "eu", operationKey: "commerce/80-/widgets", remoteID: "remote-eu", remoteOperationID: "42", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	first, second := ops[0], ops[1]
	require.NoError(t, stor.ControlRequests().CompletePending(t.Context(), apply.ID, storage.ControlOperationCutover))
	requestCutoverSet(t, stor, apply.ID, first.ID, second.ID)

	driveCutoverRequestAs(t, client, apply, first)
	sent := server.getCutoverRequest()
	require.NotNil(t, sent)
	assert.Equal(t, "remote-eu", sent.GetApplyId())
	assert.Equal(t, "41", sent.GetApplyOperationId(), "the drive names its own remote operation")
	assert.Equal(t, []string{"41", "42"}, sent.GetApplyOperationIds(), "the drive names every shard of the set on its remote apply")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the request waits for both shards to cut over")

	driveCutoverRequestAs(t, client, apply, first)
	assert.Equal(t, 1, server.getCutoverCalls(), "a drive sends its share once to a data plane that does not echo the command id")

	driveCutoverRequestAs(t, client, apply, second)
	assert.Equal(t, 2, server.getCutoverCalls())
	sent = server.getCutoverRequest()
	assert.Equal(t, "42", sent.GetApplyOperationId())
	assert.Equal(t, []string{"41", "42"}, sent.GetApplyOperationIds(), "every drive sends the same set, so the data plane holds one request")

	setMemberState(t, stor, first, state.ApplyOperation.Completed, state.Task.Completed)
	driveCutoverRequestAs(t, client, apply, second)
	requireCutoverRequestPending(t, stor, apply.ID, true, "one shard cut over and the other is still swapping")

	setMemberState(t, stor, second, state.ApplyOperation.Completed, state.Task.Completed)
	driveCutoverRequestAs(t, client, apply, second)
	requireCutoverRequestPending(t, stor, apply.ID, false, "the request settles once both shards cut over")
	settled, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, storage.ControlRequestCompleted, settled.Status)
	assert.Equal(t, 2, server.getCutoverCalls(), "settling sends nothing more")
}

// The eu data plane accepts the operator's cutover for both shards, then its
// engine fails the swap. The control plane re-sends the command on every drive
// tick with the same command id, so the data plane answers the re-send with
// the failure it settled instead of recording the cutover again, and the
// operator's command fails with how many shards cut over. The re-send never
// retries the cutover the data plane failed.
func TestGRPCClient_DeferredCutoverSetFailedByTheDataPlaneAfterAcceptingFails(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: true, cutoverEchoesCommandID: true}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-set-failed-remotely", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", operationKey: "commerce/-80/widgets", remoteID: "remote-eu", remoteOperationID: "41", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "eu", operationKey: "commerce/80-/widgets", remoteID: "remote-eu", remoteOperationID: "42", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	first := ops[0]
	require.NoError(t, stor.ControlRequests().CompletePending(t.Context(), apply.ID, storage.ControlOperationCutover))
	requestCutoverSet(t, stor, apply.ID, ops[0].ID, ops[1].ID)
	pending, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, pending)

	driveCutoverRequestAs(t, client, apply, first)
	sent := server.getCutoverRequest()
	require.NotNil(t, sent)
	assert.Equal(t, fmt.Sprintf("%d.%d", pending.ID, pending.Revision), sent.GetCommandId(), "the send names the operator's command")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the data plane took the command")

	driveCutoverRequestAs(t, client, apply, first)
	assert.Equal(t, 2, server.getCutoverCalls(), "a drive re-sends its share to a data plane that echoes the command id")
	assert.Equal(t, sent.GetCommandId(), server.getCutoverRequest().GetCommandId(), "a re-send carries the same command id")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the data plane still holds the command")

	server.answerCutover(false, "engine refused the cutover")
	driveApply := *apply
	driveApply.Deployment = first.Deployment
	scope, err := client.loadOperationApplyTaskScope(t.Context(), &driveApply, first.ID)
	require.NoError(t, err)
	err = client.processPendingCutoverControlRequest(t.Context(), &driveApply, scope)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "engine refused the cutover")

	settled, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, storage.ControlRequestFailed, settled.Status)
	assert.Equal(t, "cutover reached 0 of the 2 operations it was sent for. Engine refused the cutover", settled.ErrorMessage)
	assert.Equal(t, pending.Revision, settled.Revision, "the failure settles the command that was sent")
}

// A data plane that refuses the set, as one that predates sets does for the
// second shard's send while the first shard's single-operation request is
// still pending, fails the operator's command with the refusal instead of
// leaving it pending for a send that will never be taken.
func TestGRPCClient_DeferredCutoverSetRefusedByTheDataPlaneFails(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverAccepted: false, cutoverMessage: "a cutover of apply remote-eu for operation 41 is still pending. This cutover for operation 42 was not queued"}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-set-refused", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", operationKey: "commerce/-80/widgets", remoteID: "remote-eu", remoteOperationID: "41", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "eu", operationKey: "commerce/80-/widgets", remoteID: "remote-eu", remoteOperationID: "42", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	require.NoError(t, stor.ControlRequests().CompletePending(t.Context(), apply.ID, storage.ControlOperationCutover))
	requestCutoverSet(t, stor, apply.ID, ops[0].ID, ops[1].ID)

	driveApply := *apply
	driveApply.Deployment = ops[1].Deployment
	scope, err := client.loadOperationApplyTaskScope(t.Context(), &driveApply, ops[1].ID)
	require.NoError(t, err)
	err = client.processPendingCutoverControlRequest(t.Context(), &driveApply, scope)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "was not queued")

	requireCutoverRequestPending(t, stor, apply.ID, false, "a refused send settles the command")
	settled, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, storage.ControlRequestFailed, settled.Status)
	assert.Contains(t, settled.ErrorMessage, "for operation 42 was not queued")
}

// answerCutover sets how later Cutover calls are answered.
func (s *capturingTernServer) answerCutover(accepted bool, message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cutoverAccepted = accepted
	s.cutoverMessage = message
}

// A shard's share of a cutover set whose call ends with a dropped connection
// may still have reached the data plane, which records the request before it
// answers. The request stays pending with the loss stamped for that shard's
// operation instead of failing the operator's command, and the shard's next
// drive sends its share again once the data plane answers.
func TestGRPCClient_DeferredCutoverSetShareThatLosesItsAnswerStaysPending(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverErr: status.Error(codes.Unavailable, "answer lost")}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-set-unanswered", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", operationKey: "commerce/-80/widgets", remoteID: "remote-eu", remoteOperationID: "41", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "eu", operationKey: "commerce/80-/widgets", remoteID: "remote-eu", remoteOperationID: "42", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	first := ops[0]
	require.NoError(t, stor.ControlRequests().CompletePending(t.Context(), apply.ID, storage.ControlOperationCutover))
	requestCutoverSet(t, stor, apply.ID, ops[0].ID, ops[1].ID)

	driveApply := *apply
	driveApply.Deployment = first.Deployment
	scope, err := client.loadOperationApplyTaskScope(t.Context(), &driveApply, first.ID)
	require.NoError(t, err)
	err = client.processPendingCutoverControlRequest(t.Context(), &driveApply, scope)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "outcome unknown, request left pending")
	requireCutoverRequestPending(t, stor, apply.ID, true, "a send that lost its answer does not fail the command")
	held, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, held)
	assert.Equal(t, storage.ControlRequestPending, held.Status)
	since, err := held.CutoverOutcomeUnknownSince(first.ID)
	require.NoError(t, err)
	assert.False(t, since.IsZero(), "the lost answer is stamped for the shard's operation")

	server.mu.Lock()
	server.cutoverErr = nil
	server.cutoverAccepted = true
	server.mu.Unlock()
	driveCutoverRequestAs(t, client, apply, first)
	assert.Equal(t, 2, server.getCutoverCalls(), "the shard's next drive sends its share again")
	requireCutoverRequestPending(t, stor, apply.ID, true, "the command waits for both shards to cut over")
	answered, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	since, err = answered.CutoverOutcomeUnknownSince(first.ID)
	require.NoError(t, err)
	assert.True(t, since.IsZero(), "an answered send clears the record of the earlier lost answer")
}

// A shard's share of a cutover set that has lost its answer for the whole
// window settles the command as unconfirmed. The timeline says the outcome
// could not be confirmed, not that the data plane refused the cutover. A
// server error is held the same way as a dropped connection, since the data
// plane may have recorded the request before it failed.
func TestGRPCClient_DeferredCutoverSetShareUnansweredForTheWindowSettlesAsUnconfirmed(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverErr: status.Error(codes.Internal, "data plane storage failed")}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-set-unconfirmed", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", operationKey: "commerce/-80/widgets", remoteID: "remote-eu", remoteOperationID: "41", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "eu", operationKey: "commerce/80-/widgets", remoteID: "remote-eu", remoteOperationID: "42", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	first := ops[0]
	require.NoError(t, stor.ControlRequests().CompletePending(t.Context(), apply.ID, storage.ControlOperationCutover))
	requestCutoverSet(t, stor, apply.ID, ops[0].ID, ops[1].ID)
	_, err := stor.ControlRequests().UpdateMetadata(t.Context(), apply.ID, storage.ControlOperationCutover, func(req *storage.ApplyControlRequest) ([]byte, error) {
		return req.WithCutoverOutcomeUnknownSince(first.ID, time.Now().Add(-cutoverOutcomeUnknownWindow-time.Minute))
	})
	require.NoError(t, err)

	driveApply := *apply
	driveApply.Deployment = first.Deployment
	scope, err := client.loadOperationApplyTaskScope(t.Context(), &driveApply, first.ID)
	require.NoError(t, err)
	err = client.processPendingCutoverControlRequest(t.Context(), &driveApply, scope)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not confirm the cutover")
	settled, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	assert.Equal(t, storage.ControlRequestFailed, settled.Status)
	assert.Equal(t, "cutover reached 0 of the 2 operations it was sent for. "+ui.CapitalizeFirst(remoteCutoverOutcomeUnconfirmedMessage), settled.ErrorMessage)
	logs, err := stor.ApplyLogs().List(t.Context(), storage.ApplyLogFilter{ApplyID: apply.ID})
	require.NoError(t, err)
	var messages []string
	for _, entry := range logs {
		messages = append(messages, entry.Message)
	}
	assert.Contains(t, messages, remoteCutoverOutcomeUnconfirmedMessage)
	for _, message := range messages {
		assert.NotContains(t, message, "was not accepted", "the timeline does not claim a refusal")
	}
}

// A cutover bound to one member of a multi-deployment apply is sent by that
// member's drive alone. A send that lost its answer is stamped for that
// member's operation, so a sibling's window is not opened or closed by it.
func TestGRPCClient_BoundCutoverThatLosesItsAnswerIsStampedForItsOperation(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	_, dsn := setupMySQLContainer(t)
	stor := createControlPlaneStorage(t, dsn)
	server := &capturingTernServer{cutoverErr: status.Error(codes.Unavailable, "answer lost")}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	apply, ops := seedCutoverTurnApply(t, stor, "apply-cutover-bound-unanswered", storage.CutoverPolicyBarrier, []cutoverTurnMember{
		{deployment: "eu", remoteID: "remote-eu", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
		{deployment: "us", remoteID: "remote-us", opState: state.ApplyOperation.WaitingForCutover, taskState: state.Task.WaitingForCutover},
	})
	eu := ops[0]
	require.NoError(t, stor.ControlRequests().CompletePending(t.Context(), apply.ID, storage.ControlOperationCutover))
	requestCutoverBoundTo(t, stor, apply.ID, eu.ID)

	driveApply := *apply
	driveApply.Deployment = eu.Deployment
	scope, err := client.loadOperationApplyTaskScope(t.Context(), &driveApply, eu.ID)
	require.NoError(t, err)
	err = client.processPendingCutoverControlRequest(t.Context(), &driveApply, scope)
	require.ErrorContains(t, err, "outcome unknown, request left pending")
	held, err := stor.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	since, err := held.CutoverOutcomeUnknownSince(eu.ID)
	require.NoError(t, err)
	assert.False(t, since.IsZero(), "the lost answer is stamped for eu's operation")
	unbound, err := held.CutoverOutcomeUnknownSince(0)
	require.NoError(t, err)
	assert.True(t, unbound.IsZero(), "nothing is stamped for a send not bound to an operation")
}
