//go:build e2e

package k8s

import (
	"context"
	"database/sql"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/block/schemabot/e2e/testutil"
	"github.com/block/schemabot/pkg/state"
	"github.com/stretchr/testify/require"
)

// TestK8s_DataPlaneFinishesSchemaChangeWhileControlPlaneIsDown verifies that a
// data plane drives a schema change it has accepted to completion with no
// control plane running. The control plane goes down as soon as the data plane
// has accepted the apply, before any row is known to be copied. While no
// control-plane process exists, the index lands on the target, the data plane
// records the apply and its task as completed in its own storage, and nothing
// writes the control plane's record of the apply. Once the control plane is
// back, it reads the finished apply from the data plane and reports it as
// completed.
//
// The test fails rather than passes when the data plane finishes before the
// outage starts, since the control plane would then report a completion it
// watched happen.
func TestK8s_DataPlaneFinishesSchemaChangeWhileControlPlaneIsDown(t *testing.T) {
	fixture := startIndexAddApply(t, "k8s_cp_down", false)

	controlPlanePods := stopControlPlane(t)
	writesAtOutage := controlPlaneApplyWrites(t, fixture.ApplyID)

	// Spirit builds the index on a shadow table and moves it onto the target
	// table only at cutover, so an index already present means the schema
	// change finished while a control plane was still running.
	require.False(t, indexExists(t, fixture.TargetDSN, fixture.TableName, "idx_account_created"),
		"the schema change finished before the control plane went down; seed more rows")

	waitForIndexWithoutControlPlane(t, fixture.TargetDSN, fixture.TableName, "idx_account_created", 3*time.Minute)
	waitForDataPlaneCompletionWithoutControlPlane(t, fixture.DataPlaneApplyID)
	require.Equal(t, writesAtOutage, controlPlaneApplyWrites(t, fixture.ApplyID),
		"a control-plane process wrote its record of the apply during the outage")

	startControlPlane(t, controlPlanePods)

	// The restarted control plane claims its stale apply row and reads the
	// finished apply from the data plane. Aging the heartbeat avoids waiting
	// out the production staleness threshold.
	markControlPlaneHeartbeatStale(t, fixture.ApplyID)
	recoveredEndpoint := controlPlaneEndpoint(t)
	testutil.WaitForState(t, recoveredEndpoint, fixture.ApplyID, state.Apply.Completed, 3*time.Minute)
}

// waitForIndexWithoutControlPlane waits for the index to land on the target
// and fails the moment a control-plane pod exists, so the index cannot land
// during a window the outage did not cover.
func waitForIndexWithoutControlPlane(t *testing.T, dsn, tableName, indexName string, timeout time.Duration) {
	t.Helper()
	testutil.Poll(t, timeout, time.Second,
		func() bool {
			pods := podNamesForInstance(t, "control-plane")
			require.Empty(t, pods, "a control-plane pod exists during the outage")
			return indexExists(t, dsn, tableName, indexName)
		},
		func() string {
			return fmt.Sprintf("timeout waiting for index %s on %s with the control plane down", indexName, tableName)
		})
}

// waitForDataPlaneCompletionWithoutControlPlane waits for the data plane to
// record the apply and its task as completed in its own storage, and fails the
// moment a control-plane pod exists. The control plane comes back only after
// this, so the completion it later reports is one the data plane recorded on
// its own.
func waitForDataPlaneCompletionWithoutControlPlane(t *testing.T, dataPlaneApplyID string) {
	t.Helper()
	dataPlaneDB := testutil.OpenMySQL(t, storageDSNs(t)[0])
	var applyState, taskState string
	testutil.Poll(t, testutil.PollDeadline, time.Second,
		func() bool {
			require.Empty(t, podNamesForInstance(t, "control-plane"), "a control-plane pod exists during the outage")
			applyState, taskState = storedApplyAndTaskStates(t, dataPlaneDB, dataPlaneApplyID)
			return state.IsState(applyState, state.Apply.Completed) && state.IsState(taskState, state.Task.Completed)
		},
		func() string {
			return fmt.Sprintf("timeout waiting for the data plane to record apply %s as completed with the control plane down: apply=%s task=%s",
				dataPlaneApplyID, applyState, taskState)
		})
}

// controlPlaneApplyWrites returns when the control plane last wrote the apply,
// its operations and its tasks. Whatever drives an apply heartbeats these
// rows, so the value stays fixed only while no control-plane process acts on
// the apply.
func controlPlaneApplyWrites(t *testing.T, applyID string) string {
	t.Helper()
	db := testutil.OpenMySQL(t, testutil.SchemabotDSN(t))
	var applyWrite, operationWrite, taskWrite sql.NullTime
	err := db.QueryRowContext(t.Context(), `SELECT a.updated_at,
			(SELECT MAX(ao.updated_at) FROM apply_operations ao WHERE ao.apply_id = a.id),
			(SELECT MAX(tk.updated_at) FROM tasks tk WHERE tk.apply_id = a.id)
		FROM applies a WHERE a.apply_identifier = ?`, applyID).Scan(&applyWrite, &operationWrite, &taskWrite)
	require.NoError(t, err, "read control-plane writes for apply %s", applyID)
	return fmt.Sprintf("apply=%v operations=%v tasks=%v", applyWrite.Time, operationWrite.Time, taskWrite.Time)
}

// controlPlaneScale records the control plane's replica count before a test
// scales it to zero, so startControlPlane and the cleanup restore it.
type controlPlaneScale struct {
	replicas int
	pods     []string
}

// stopControlPlane scales the control plane to zero and deletes its pods, then
// waits until none is left. The delete is graceful, with a short grace period:
// Kubernetes removes a pod only once its container has stopped, so no pod left
// means no control-plane process left. A forced delete would remove the pod
// while its container could still be running. A cleanup restores the replica count if the
// test ends before startControlPlane runs, so later tests still have a control
// plane.
func stopControlPlane(t *testing.T) controlPlaneScale {
	t.Helper()
	scale := controlPlaneScale{
		replicas: desiredReplicasForInstance(t, "control-plane"),
		pods:     podNamesForInstance(t, "control-plane"),
	}
	t.Cleanup(func() {
		restoreControlPlaneReplicas(t, scale.replicas)
	})

	runKubectl(t, "scale", "deployment", "-n", k8sNamespace, "-l", "app.kubernetes.io/instance=control-plane",
		"--replicas=0")
	// Shorten the scale-down's grace period so the outage starts now, not after
	// a full drain. A pod the scale-down already removed is not an error.
	deleteArgs := append([]string{"delete", "pod", "-n", k8sNamespace}, scale.pods...)
	runKubectl(t, append(deleteArgs, "--grace-period=1", "--wait=true", "--ignore-not-found")...)

	var remaining []string
	testutil.Poll(t, testutil.PollDeadline, 500*time.Millisecond,
		func() bool {
			remaining = podNamesForInstance(t, "control-plane")
			return len(remaining) == 0
		},
		func() string {
			return fmt.Sprintf("timeout waiting for control-plane pods to go away, remaining: %s", strings.Join(remaining, ","))
		})
	return scale
}

// startControlPlane scales the control plane back to its recorded replica
// count and waits for the new pods to be ready.
func startControlPlane(t *testing.T, scale controlPlaneScale) {
	t.Helper()
	runKubectl(t, "scale", "deployment", "-n", k8sNamespace, "-l", "app.kubernetes.io/instance=control-plane",
		"--replicas="+strconv.Itoa(scale.replicas))
	waitForPodsReadyAfterDeletion(t, "control-plane", scale.pods, 2*time.Minute)
}

// restoreControlPlaneReplicas runs during cleanup, after t.Context() is
// cancelled, so it detaches from that cancellation and bounds kubectl itself.
func restoreControlPlaneReplicas(t *testing.T, replicas int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "kubectl", "scale", "deployment", "-n", k8sNamespace,
		"-l", "app.kubernetes.io/instance=control-plane", "--replicas="+strconv.Itoa(replicas)).CombinedOutput()
	require.NoErrorf(t, err, "restore control-plane replicas to %d: %s", replicas, string(output))
}
