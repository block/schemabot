// local_expired_artifacts.go reclaims what an apply left on the target when
// operator recovery gave up on it.
//
// A drive that fails an apply for good releases the constraints it added before
// it stores the outcome. A drive whose failure is retryable keeps them, because
// its resume builds on them. When the retry budget runs out, the operator
// settles the apply failed in storage without a drive, so nothing reaches the
// release a failed drive runs. This is that release, run by the operator after
// the settlement.
package tern

import (
	"context"
	"fmt"
	"slices"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// ExpiredApplyReleaser is the client capability that reclaims what an apply
// left on the target after operator recovery settled it failed. A client that
// executes against the target has it, and a router that hands the release to
// such a client does too. A client that runs the schema change somewhere else
// does not, since that plane settles its own apply.
type ExpiredApplyReleaser interface {
	ReleaseExpiredApplyArtifacts(ctx context.Context, apply *storage.Apply) error
}

var (
	_ ExpiredApplyReleaser = (*LocalClient)(nil)
	_ ExpiredApplyReleaser = (*TargetRouter)(nil)
)

// ReleaseExpiredApplyArtifacts runs the failed apply's release for each table
// the settlement failed, as the drive that failed it would have. It runs under
// the same hold on the target as every release, and the constraints it cannot
// drop are recorded as a pending release the operator retries.
//
// The settlement has already freed the target, so a later apply may have been
// planned against the table with the constraint on it. The release checks for
// one under the hold and leaves the constraint when it finds one.
//
// A release that does not complete is logged on the server log and the apply
// log and does not fail the call. Its error is only the stored tasks it could
// not read.
func (c *LocalClient) ReleaseExpiredApplyArtifacts(ctx context.Context, apply *storage.Apply) error {
	if apply == nil {
		return fmt.Errorf("release expired apply artifacts: apply is required")
	}
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("read the tasks of expired apply %s: %w", apply.ApplyIdentifier, err)
	}
	var released []*storage.Task
	for _, task := range tasks {
		if task == nil || !state.IsState(task.State, state.Task.Failed) {
			continue
		}
		if slices.ContainsFunc(released, func(done *storage.Task) bool { return sameTaskTable(done, task) }) {
			continue
		}
		released = append(released, task)
		kind := failedRelease
		kind.beforeRelease = c.requireNoLaterApply(apply, taskOperationID(task))
		c.releaseFailedApply(ctx, failedApplyRelease{apply: apply, tasks: tasks, failedTask: task, kind: kind})
	}
	return nil
}

// requireNoLaterApply returns the check that stops a release when another
// apply was created on the deployment of apply's operation after it.
func (c *LocalClient) requireNoLaterApply(apply *storage.Apply, operationID int64) func(context.Context) error {
	return func(ctx context.Context) error {
		deployment, err := c.releaseDeployment(ctx, apply, operationID)
		if err != nil {
			return err
		}
		next, err := c.storage.Applies().GetNextOnDeployment(ctx, apply, deployment)
		if err != nil {
			return fmt.Errorf("check for a later apply on %s deployment %q before releasing %s's artifacts: %w", apply.Database, deployment, apply.ApplyIdentifier, err)
		}
		if next != nil {
			return &releaseSupersededError{later: next}
		}
		return nil
	}
}
