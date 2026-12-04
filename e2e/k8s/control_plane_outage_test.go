//go:build e2e

package k8s

import (
	"context"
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
// control plane running. The control plane is scaled to zero while the data
// plane is still copying rows, and the index lands on the target while no
// control-plane pod exists. Once the control plane is back, it reads the
// finished apply from the data plane and reports it as completed.
func TestK8s_DataPlaneFinishesSchemaChangeWhileControlPlaneIsDown(t *testing.T) {
	fixture := startRunningIndexAddApply(t, "k8s_cp_down")

	controlPlanePods := stopControlPlane(t)

	// The index must not be on the target yet, or the rest of the test would
	// prove nothing about the data plane running without a control plane.
	require.False(t, indexExists(t, fixture.TargetDSN, fixture.TableName, "idx_account_created"),
		"the schema change finished before the control plane went down; seed more rows")

	waitForIndex(t, fixture.TargetDSN, fixture.TableName, "idx_account_created", 3*time.Minute)
	require.Empty(t, podNamesForInstance(t, "control-plane"),
		"the index must have landed while no control-plane pod existed")

	startControlPlane(t, controlPlanePods)

	// The restarted control plane claims its stale apply row and reads the
	// finished apply from the data plane. Aging the heartbeat avoids waiting
	// out the production staleness threshold.
	markControlPlaneHeartbeatStale(t, fixture.ApplyID)
	recoveredEndpoint := controlPlaneEndpoint(t)
	testutil.WaitForState(t, recoveredEndpoint, fixture.ApplyID, state.Apply.Completed, 3*time.Minute)
}

// controlPlaneScale records the control plane's replica count before a test
// scales it to zero, so startControlPlane and the cleanup restore it.
type controlPlaneScale struct {
	replicas int
	pods     []string
}

// stopControlPlane scales the control plane to zero and force-deletes its pods,
// then waits until none is left. A cleanup restores the replica count if the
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
	// Force the delete so the outage starts now, not after a graceful drain.
	// A pod the scale-down already removed is not an error.
	deleteArgs := append([]string{"delete", "pod", "-n", k8sNamespace}, scale.pods...)
	runKubectl(t, append(deleteArgs, "--grace-period=0", "--force", "--wait=false", "--ignore-not-found")...)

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
