// local_expired_artifacts.go reclaims what an apply left on the target when
// operator recovery gave up on it.
//
// A drive that fails an apply for good releases the constraints it added before
// it stores the outcome. A drive whose failure is retryable keeps them, because
// its resume builds on them. When the retry budget runs out, the operator
// settles the apply, or one deployment of a degraded rollout, failed in storage
// without a drive, so nothing reaches the release a failed drive runs. The
// settlement therefore records that release as owed, in the same transaction,
// and this is the release it owes: the instance that settled it runs it
// straight away, and the artifact release retry pass runs it if that instance
// could not.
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

// expiredInspection is what the first release of an expired operation found
// on its target.
type expiredInspection struct {
	// remaining is every constraint the release found and could not drop.
	remaining []engine.EngineConstraint
	// err is what stopped the release on the tables it did not finish.
	err error
	// reachedEveryTable is false when the release stopped before it could
	// name what one of its tables still holds, so it cannot say what is left.
	reachedEveryTable bool
	// superseded is set when a later apply exists on the deployment, which
	// leaves the release nothing to drop.
	superseded *releaseSupersededError
}

// inspectExpiredRelease runs the first release of what an expired operation
// left on its target, under release's claim. It is the failed apply's own
// release, for each table that failed, as the drive that failed the apply would
// have run it, and it holds the target as every release does.
//
// The row it runs for names no constraint yet, so it records what the release
// found: nothing left completes the row, and constraints a drop could not
// reach, such as ones a transaction holding the table blocked, are recorded
// for the retries every other release gets. A release that could not reach
// every table records nothing, so the row stays owed and a later claim runs
// the release again, because a partial list would lose the tables it never
// reached. The target is released only while no later apply exists on the
// deployment, since that apply was planned against the table with the
// constraint on it.
//
// It refuses an operation outside this client's database scope and leaves the
// row owed, as a drive refuses one: a shared storage database can resolve a
// fallback client bound to another database, and an instance whose client owns
// the target claims the row once this claim passes.
func (c *LocalClient) inspectExpiredRelease(ctx context.Context, apply *storage.Apply, release *storage.ArtifactRelease, attrs []any) error {
	if err := c.requireReleaseScope(apply, release); err != nil {
		c.logger.Warn("this client does not own the target of an expired apply's artifact release, so it leaves the release for the client that does",
			append(attrs, "error", err)...)
		return err
	}
	if _, ok := c.getEngine().(engine.FailedArtifactReleaser); !ok {
		// The engine adds no constraint a failure strands, so there is
		// nothing to release, and no later apply could be planned against one.
		return c.completeRelease(ctx, apply, release, attrs)
	}
	// A later apply that is still active holds the target, so the release
	// could not take the hold and the row would only stay owed until that
	// apply ends. Check before the hold as well as under it, as a retry does.
	var superseded *releaseSupersededError
	if err := c.requireNoLaterApply(apply, release.Deployment)(ctx); errors.As(err, &superseded) {
		c.logSkippedArtifactRelease(ctx, apply, failedRelease, superseded)
		return c.abandonSupersededRelease(ctx, apply, superseded.later, release, attrs)
	} else if err != nil {
		return err
	}
	tasks, err := c.releaseOperationTasks(ctx, apply, release.ApplyOperationID)
	if err != nil {
		return err
	}
	found := c.releaseExpiredTables(ctx, apply, release, tasks)
	switch {
	case found.superseded != nil:
		// The tables released before the later apply appeared may have left
		// constraints, which the abandoned row keeps so progress and the PR
		// summary still name them.
		c.logSkippedArtifactRelease(ctx, apply, failedRelease, found.superseded)
		release.Remaining = releaseConstraints(found.remaining)
		return c.abandonSupersededRelease(ctx, apply, found.superseded.later, release, attrs)
	case !found.reachedEveryTable:
		c.logger.Warn("the first artifact release of an expired apply did not reach every table; it stays owed and runs again once its claim passes",
			append(attrs, "error", found.err)...)
		return fmt.Errorf("release the artifacts of expired apply %s operation %d: %w", apply.ApplyIdentifier, release.ApplyOperationID, found.err)
	case len(found.remaining) > 0:
		recorded, err := c.recordRetry(ctx, release, found.remaining, found.err, attrs)
		if recorded {
			c.logRetryScheduled(ctx, apply, found.remaining, artifactReleaseRetryDelay(release.Attempts))
		}
		return err
	}
	return c.completeRelease(ctx, apply, release, attrs)
}

// releaseExpiredTables runs the failed apply's release for each table of tasks
// that a task of the operation failed on, and gathers what it found.
func (c *LocalClient) releaseExpiredTables(ctx context.Context, apply *storage.Apply, release *storage.ArtifactRelease, tasks []*storage.Task) expiredInspection {
	found := expiredInspection{reachedEveryTable: true}
	kind := failedRelease
	kind.beforeRelease = c.requireNoLaterApply(apply, release.Deployment)
	var released []*storage.Task
	for _, task := range tasks {
		if !state.IsState(task.State, state.Task.Failed) {
			continue
		}
		if slices.ContainsFunc(released, func(done *storage.Task) bool { return sameTaskTable(done, task) }) {
			continue
		}
		released = append(released, task)
		left, err := c.releaseFailedTable(ctx, failedApplyRelease{apply: apply, tasks: tasks, failedTask: task, kind: kind})
		found.remaining = append(found.remaining, left...)
		if err == nil {
			continue
		}
		if errors.As(err, &found.superseded) {
			return found
		}
		c.logSkippedArtifactRelease(ctx, apply, kind, err)
		found.err = errors.Join(found.err, err)
		found.reachedEveryTable = found.reachedEveryTable && tableInspected(err)
	}
	return found
}

// tableInspected reports whether a release that returned err for a table
// still looked at all of it. It did when the engine ran on the table and read
// every constraint it holds, as when a drop cannot get its lock, or an invalid
// index will not drop. An error raised before the engine ran, such as an
// unread task history, or one from an engine that could not read a table's
// constraints, says nothing complete about what the table holds, even when
// the engine named some constraints first.
func tableInspected(err error) bool {
	var ran *engineReleaseError
	return errors.As(err, &ran) && ran.readEveryTable
}

// requireReleaseScope refuses a release whose operation is outside this
// client's database scope, so a client bound to another database never runs
// the apply's drops on the wrong target.
func (c *LocalClient) requireReleaseScope(apply *storage.Apply, release *storage.ArtifactRelease) error {
	if release.Deployment == c.config.Database || apply.Database == c.config.Database {
		return nil
	}
	return fmt.Errorf("apply %s operation %d (database %q, deployment %q) is outside this client's database scope (%q), so SchemaBot will not release its artifacts on the wrong target",
		apply.ApplyIdentifier, release.ApplyOperationID, apply.Database, release.Deployment, c.config.Database)
}

// releaseOperationTasks returns the apply's tasks that belong to one operation, or to
// the apply itself when operationID is zero.
func (c *LocalClient) releaseOperationTasks(ctx context.Context, apply *storage.Apply, operationID int64) ([]*storage.Task, error) {
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("load %s's tasks to release its artifacts: %w", apply.ApplyIdentifier, err)
	}
	return slices.DeleteFunc(tasks, func(task *storage.Task) bool {
		return task == nil || taskOperationID(task) != operationID
	}), nil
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
