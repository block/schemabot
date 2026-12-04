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
	"github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestK8s_DataPlaneFinishesSchemaChangeWhileControlPlaneIsDown verifies that a
// data plane drives a schema change it has accepted to completion with no
// control plane running. The control plane is scaled to zero while the data
// plane is copying rows. With no control-plane pod in existence, the data
// plane's own progress reaches completed and the index lands on the target.
// Once the control plane is back, it reads the finished apply from the data
// plane and settles its own record as completed.
func TestK8s_DataPlaneFinishesSchemaChangeWhileControlPlaneIsDown(t *testing.T) {
	fixture := startRunningIndexAddApply(t, "k8s_cp_down")

	conn, err := grpc.NewClient(startDataPlaneServiceGRPCPortForward(t), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	dataPlaneClient := ternv1.NewTernClient(conn)
	waitForDataPlaneHealthRPC(t, dataPlaneClient)

	controlPlanePods := stopControlPlane(t)

	// The data plane must still be copying now that the control plane is gone,
	// or the rest of the test would prove nothing about running without it.
	atOutage := dataPlaneApplyProgress(t, dataPlaneClient, fixture.DataPlaneApplyID)
	require.Equal(t, ternv1.State_STATE_RUNNING, atOutage.GetState(),
		"data plane must still be running the schema change when the control plane goes down; seed more rows if it finished first (summary: %s)", atOutage.GetSummary())

	waitForDataPlaneApplyState(t, dataPlaneClient, fixture.DataPlaneApplyID, ternv1.State_STATE_COMPLETED, 3*time.Minute)
	waitForIndex(t, fixture.TargetDSN, fixture.TableName, "idx_account_created", testutil.PollDeadline)
	require.Empty(t, podNamesForInstance(t, "control-plane"),
		"the schema change must have completed while no control-plane pod existed")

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

func dataPlaneApplyProgress(t *testing.T, client ternv1.TernClient, applyID string) *ternv1.ProgressResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testutil.ProgressTimeout)
	defer cancel()
	resp, err := client.Progress(ctx, &ternv1.ProgressRequest{ApplyId: applyID, Environment: "staging"})
	require.NoError(t, err, "read data-plane progress for %s", applyID)
	return resp
}

func waitForDataPlaneApplyState(t *testing.T, client ternv1.TernClient, applyID string, want ternv1.State, timeout time.Duration) {
	t.Helper()
	var (
		last    *ternv1.ProgressResponse
		lastErr error
	)
	testutil.Poll(t, timeout, testutil.PollInterval,
		func() bool {
			ctx, cancel := context.WithTimeout(t.Context(), testutil.ProgressTimeout)
			last, lastErr = client.Progress(ctx, &ternv1.ProgressRequest{ApplyId: applyID, Environment: "staging"})
			cancel()
			return lastErr == nil && last.GetState() == want
		},
		func() string {
			return fmt.Sprintf("timeout waiting for data-plane apply %s to reach %s: state=%s summary=%q error=%q last_err=%v",
				applyID, want, last.GetState(), last.GetSummary(), last.GetErrorMessage(), lastErr)
		})
}
