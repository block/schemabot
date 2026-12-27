// local_expired_artifacts.go reclaims what an apply left on the target when
// operator recovery gave up on it.
//
// A drive that fails an apply for good releases the constraints it added before
// it stores the outcome. A drive whose failure is retryable keeps them, because
// its resume builds on them. When the retry budget runs out, the operator
// settles the apply, or one deployment of a degraded rollout, failed in storage
// without a drive, so nothing reaches the release a failed drive runs. This is
// that release, run by the operator after the settlement.
package tern

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// ExpiredApplyReleaser is the client capability that reclaims what one
// operation of an apply left on the target after operator recovery settled it
// failed. A client that executes against the target has it, and a router that
// hands the release to such a client does too. A client that runs the schema
// change somewhere else does not, since that plane settles its own apply.
//
// The caller resolves the client for the operation's own deployment, as the
// artifact release retry does, so each deployment's release runs against that
// deployment's target and reads only that operation's tasks. An apply with no
// operations is released with operationID zero, on the apply's deployment.
type ExpiredApplyReleaser interface {
	ReleaseExpiredOperationArtifacts(ctx context.Context, apply *storage.Apply, operationID int64) error
}

var (
	_ ExpiredApplyReleaser = (*LocalClient)(nil)
	_ ExpiredApplyReleaser = (*TargetRouter)(nil)
)

// ReleaseExpiredOperationArtifacts runs the failed apply's release for each
// table of operationID that the settlement failed, as the drive that failed it
// would have. It runs under the same hold on the target as every release, and
// the constraints it finds and cannot drop are recorded as a pending release
// the operator retries.
//
// A release that cannot reach the target, or cannot read the apply's stored
// steps, finds no constraints, so it records no pending release. The apply is
// already settled failed and the reaper does not return to it, so what it
// left stays until an operator drops it. The server log and the apply log say
// the release failed.
//
// It refuses an operation outside this client's database scope, as a drive
// does: a shared storage database can resolve a fallback client bound to
// another database, and the release would run the apply's drops there.
//
// The settlement has already freed the target, so a later apply may have been
// planned against the table with the constraint on it. The release checks for
// one under the hold and leaves the constraint when it finds one.
//
// A release that does not complete is logged on the server log and the apply
// log and does not fail the call. Its error is a refused scope, or the stored
// rows it could not read.
func (c *LocalClient) ReleaseExpiredOperationArtifacts(ctx context.Context, apply *storage.Apply, operationID int64) error {
	if apply == nil {
		return fmt.Errorf("release expired apply artifacts: apply is required")
	}
	deployment, err := c.releaseDeployment(ctx, apply, operationID)
	if err != nil {
		return err
	}
	if deployment != c.config.Database && apply.Database != c.config.Database {
		return fmt.Errorf("apply %s operation %d (database %q, deployment %q) is outside this client's database scope (%q), so SchemaBot will not release its artifacts on the wrong target",
			apply.ApplyIdentifier, operationID, apply.Database, deployment, c.config.Database)
	}
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("read the tasks of expired apply %s: %w", apply.ApplyIdentifier, err)
	}
	tasks = slices.DeleteFunc(tasks, func(task *storage.Task) bool {
		return task == nil || taskOperationID(task) != operationID
	})
	failed := firstFailedTaskPerTable(tasks)
	if _, ok := c.getEngine().(engine.FailedArtifactReleaser); !ok || len(failed) == 0 {
		return nil
	}

	// A later apply that is still active holds the target, so the release
	// could not take the hold, and the apply log would say only that another
	// schema change is running. Check before the hold as well as under it, as
	// the artifact release retry does: the check under the hold covers an
	// apply created in between.
	noLaterApply := c.requireNoLaterApply(apply, deployment)
	err = noLaterApply(ctx)
	var superseded *releaseSupersededError
	if errors.As(err, &superseded) {
		c.logSkippedArtifactRelease(ctx, apply, failedRelease, err)
		return nil
	}
	if err != nil {
		return err
	}
	kind := failedRelease
	kind.beforeRelease = noLaterApply
	for _, task := range failed {
		c.releaseFailedApply(ctx, failedApplyRelease{apply: apply, tasks: tasks, failedTask: task, kind: kind})
	}
	return nil
}

// firstFailedTaskPerTable returns the first failed task of each table in
// tasks, since one release covers every task of its table.
func firstFailedTaskPerTable(tasks []*storage.Task) []*storage.Task {
	var failed []*storage.Task
	for _, task := range tasks {
		if !state.IsState(task.State, state.Task.Failed) {
			continue
		}
		if !slices.ContainsFunc(failed, func(done *storage.Task) bool { return sameTaskTable(done, task) }) {
			failed = append(failed, task)
		}
	}
	return failed
}

// requireNoLaterApply returns the check that stops a release when another
// apply was created on deployment after apply.
func (c *LocalClient) requireNoLaterApply(apply *storage.Apply, deployment string) func(context.Context) error {
	return func(ctx context.Context) error {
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
