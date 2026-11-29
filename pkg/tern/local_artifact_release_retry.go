// local_artifact_release_retry.go retries an artifact release that left a
// constraint it added on a live table.
//
// A cancel drops the helper constraints its apply added, but the drop needs a
// brief exclusive lock, and a transaction holding the table keeps it from
// getting one. The cancel cannot wait for that transaction: it would hold the
// operator's command, and the apply's target, for as long as the holder runs.
// So the release records what it left, and the operator retries it until the
// constraint is gone. Until then the constraint goes on rejecting the
// application's writes that break it, which the apply log says.
package tern

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
)

const (
	// artifactReleaseFirstRetry is how long after a release that left a
	// constraint the first retry runs. A lock holder is usually a
	// transaction that ends within minutes.
	artifactReleaseFirstRetry = time.Minute
	// artifactReleaseMaxRetry caps the doubling delay between retries, so a
	// holder that runs for hours is retried a few times an hour rather than
	// on every operator pass.
	artifactReleaseMaxRetry = 30 * time.Minute
)

// artifactReleaseRetryDelay is the delay before the retry that follows the
// given number of attempts that left a constraint behind.
func artifactReleaseRetryDelay(attempts int) time.Duration {
	delay := artifactReleaseFirstRetry
	for range attempts {
		delay *= 2
		if delay >= artifactReleaseMaxRetry {
			return artifactReleaseMaxRetry
		}
	}
	return delay
}

// retryableReleases are the releases RetryArtifactRelease re-runs, by the
// outcome a pending release records.
var retryableReleases = map[string]artifactRelease{
	cancelledRelease.outcome: cancelledRelease,
}

// recordPendingRelease records that kind's release of apply's artifacts left
// remaining on the target, so the operator retries it. The release has
// already run and its outcome is on the apply log, so a record that cannot be
// written is logged rather than returned: the constraints stay, and the apply
// log already names the statement that drops each one.
func (c *LocalClient) recordPendingRelease(ctx context.Context, apply *storage.Apply, kind artifactRelease, remaining []engine.EngineConstraint, releaseErr error) {
	releases := c.storage.ArtifactReleases()
	existing, err := releases.Get(ctx, apply.ID)
	if err != nil {
		c.logger.Error("cannot read the apply's pending artifact release; SchemaBot will not retry dropping the constraints it left, which go on checking writes until an operator drops them",
			append(apply.LogAttrs(), "outcome", kind.outcome, "error", err)...)
		return
	}
	attempts := 0
	if existing != nil && existing.Status == storage.ArtifactReleasePending {
		attempts = existing.Attempts
	}
	lastError := ""
	if releaseErr != nil {
		lastError = releaseErr.Error()
	}
	delay := artifactReleaseRetryDelay(attempts)
	if err := releases.RecordPending(ctx, &storage.ArtifactRelease{
		ApplyID:   apply.ID,
		Outcome:   kind.outcome,
		Remaining: releaseConstraints(remaining),
		LastError: lastError,
	}, delay); err != nil {
		c.logger.Error("cannot record the apply's pending artifact release; SchemaBot will not retry dropping the constraints it left, which go on checking writes until an operator drops them",
			append(apply.LogAttrs(), "outcome", kind.outcome, "constraints", remainingConstraintNames(remaining), "error", err)...)
		return
	}
	c.logger.Info("recorded a pending artifact release; the operator retries dropping the constraints it left",
		append(apply.LogAttrs(), "outcome", kind.outcome, "constraints", remainingConstraintNames(remaining), "attempts", attempts+1, "next_attempt_in", delay)...)
	if attempts == 0 {
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
			fmt.Sprintf("SchemaBot retries dropping %s until the drop succeeds, starting in %s", strings.Join(remainingConstraintNames(remaining), ", "), delay), "", "")
	}
}

// RetryArtifactRelease re-runs the release that left release's constraints
// on the target, under the same exclusive hold on the apply's target as the
// first release. A release that removes every constraint completes; one that
// leaves any is recorded again for a later retry, further off each time.
//
// Once a later apply exists on the same target, the release is abandoned
// instead: that apply was planned against the table with the constraint on
// it, so the constraint may be part of what it expects, and dropping it is
// the operator's decision. The apply log says so and names the statement.
func (c *LocalClient) RetryArtifactRelease(ctx context.Context, release *storage.ArtifactRelease) error {
	if release == nil {
		return fmt.Errorf("retry artifact release: release is required")
	}
	releases := c.storage.ArtifactReleases()
	kind, ok := retryableReleases[release.Outcome]
	if !ok {
		reason := fmt.Sprintf("SchemaBot does not retry a release for a %q schema change", release.Outcome)
		if _, err := releases.Settle(ctx, release.ApplyID, storage.ArtifactReleaseAbandoned, reason); err != nil {
			return fmt.Errorf("abandon artifact release for apply %d: %w", release.ApplyID, err)
		}
		c.logger.Warn("abandoned an artifact release SchemaBot does not retry; the constraints it left stay until an operator drops them",
			"apply_row_id", release.ApplyID, "outcome", release.Outcome, "constraints", releaseConstraintNames(release.Remaining))
		return nil
	}

	apply, err := c.storage.Applies().Get(ctx, release.ApplyID)
	if err != nil {
		return fmt.Errorf("load apply %d to retry its artifact release: %w", release.ApplyID, err)
	}
	if apply == nil {
		if _, err := releases.Settle(ctx, release.ApplyID, storage.ArtifactReleaseAbandoned, "the apply no longer exists"); err != nil {
			return fmt.Errorf("abandon artifact release for missing apply %d: %w", release.ApplyID, err)
		}
		c.logger.Warn("abandoned an artifact release whose apply no longer exists; the constraints it left stay until an operator drops them",
			"apply_row_id", release.ApplyID, "outcome", release.Outcome, "constraints", releaseConstraintNames(release.Remaining))
		return nil
	}

	later, err := c.storage.Applies().GetLatestByDatabase(ctx, apply.Database, apply.DatabaseType, apply.Environment)
	if err != nil {
		return fmt.Errorf("check for a later apply on %s before retrying %s's artifact release: %w", apply.Database, apply.ApplyIdentifier, err)
	}
	if later != nil && later.ID > apply.ID {
		return c.abandonSupersededRelease(ctx, apply, later, release)
	}

	tasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("load %s's tasks to retry its artifact release: %w", apply.ApplyIdentifier, err)
	}
	kind.reported = make(map[string]bool, len(release.Remaining))
	for _, constraint := range release.Remaining {
		kind.reported[constraintKey(constraint.Table, constraint.Name)] = true
	}
	remaining, releaseErr := c.releaseArtifacts(ctx, c.getEngine(), apply, tasks, kind)
	if len(remaining) > 0 || releaseErr != nil {
		if len(remaining) == 0 {
			// The release failed before it reached the constraints, such as
			// when another apply holds the target, so they are where they
			// were.
			remaining = engineConstraints(release.Remaining)
		}
		c.recordPendingRelease(ctx, apply, kind, remaining, releaseErr)
		return nil
	}

	settled, err := releases.Settle(ctx, apply.ID, storage.ArtifactReleaseCompleted, "")
	if err != nil {
		return fmt.Errorf("complete %s's artifact release: %w", apply.ApplyIdentifier, err)
	}
	if !settled {
		c.logger.Info("artifact release retry removed every constraint, but its record was already settled",
			append(apply.LogAttrs(), "outcome", kind.outcome)...)
		return nil
	}
	c.logger.Info("artifact release retry removed every constraint the schema change left",
		append(apply.LogAttrs(), "outcome", kind.outcome, "constraints", releaseConstraintNames(release.Remaining), "attempts", release.Attempts+1)...)
	return nil
}

// abandonSupersededRelease stops retrying apply's release because later was
// created on the same target, and tells the operator which constraints are
// still there and how to drop them.
func (c *LocalClient) abandonSupersededRelease(ctx context.Context, apply, later *storage.Apply, release *storage.ArtifactRelease) error {
	reason := fmt.Sprintf("%s was created on the same target, and it was planned against the table with the constraint on it", later.ApplyIdentifier)
	settled, err := c.storage.ArtifactReleases().Settle(ctx, apply.ID, storage.ArtifactReleaseAbandoned, reason)
	if err != nil {
		return fmt.Errorf("abandon %s's artifact release after %s: %w", apply.ApplyIdentifier, later.ApplyIdentifier, err)
	}
	if !settled {
		c.logger.Info("artifact release was already settled when a later apply superseded it",
			append(apply.LogAttrs(), "later_apply_id", later.ApplyIdentifier)...)
		return nil
	}
	c.logger.Warn("stopped retrying an artifact release because a later apply was planned against the target; the constraints it left stay until an operator drops them",
		append(apply.LogAttrs(), "later_apply_id", later.ApplyIdentifier, "constraints", releaseConstraintNames(release.Remaining))...)
	for _, constraint := range release.Remaining {
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
			fmt.Sprintf("SchemaBot stopped retrying the drop of constraint %s on %s because %s. It %s until it is dropped. Drop it with: %s",
				constraint.Name, constraint.Table, reason, constraint.Effect, constraint.Removal), "", "")
	}
	return nil
}

func releaseConstraints(constraints []engine.EngineConstraint) []storage.ReleaseConstraint {
	out := make([]storage.ReleaseConstraint, 0, len(constraints))
	for _, constraint := range constraints {
		out = append(out, storage.ReleaseConstraint{Table: constraint.Table, Name: constraint.Name, Effect: constraint.Effect, Removal: constraint.Removal})
	}
	return out
}

func engineConstraints(constraints []storage.ReleaseConstraint) []engine.EngineConstraint {
	out := make([]engine.EngineConstraint, 0, len(constraints))
	for _, constraint := range constraints {
		out = append(out, engine.EngineConstraint{Table: constraint.Table, Name: constraint.Name, Effect: constraint.Effect, Removal: constraint.Removal})
	}
	return out
}

func remainingConstraintNames(constraints []engine.EngineConstraint) []string {
	names := make([]string, 0, len(constraints))
	for _, constraint := range constraints {
		names = append(names, constraint.Name+" on "+constraint.Table)
	}
	return names
}

func releaseConstraintNames(constraints []storage.ReleaseConstraint) []string {
	return remainingConstraintNames(engineConstraints(constraints))
}
