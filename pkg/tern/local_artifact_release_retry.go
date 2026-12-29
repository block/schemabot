// local_artifact_release_retry.go retries an artifact release that left a
// constraint it added on a live table.
//
// A cancel, or an apply that fails for good, drops the helper constraints its
// apply added, but the drop needs a brief exclusive lock, and a transaction
// holding the table keeps it from getting one. The release cannot wait for
// that transaction: it would hold the operator's command, or the failed
// apply's drive, and the apply's target, for as long as the holder runs.
// So the release records what it left, and the operator retries it until the
// constraint is gone. Until then the constraint goes on rejecting the
// application's writes that break it, which the apply log says.
package tern

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
//
// An expired release is the failed apply's release: operator recovery settled
// the apply failed with no drive, and it runs the release a failed drive would
// have.
var retryableReleases = map[string]artifactRelease{
	cancelledRelease.outcome:              cancelledRelease,
	failedRelease.outcome:                 failedRelease,
	storage.ArtifactReleaseOutcomeExpired: failedRelease,
}

// ArtifactReleaseRetrier is the client capability that re-runs an artifact
// release which left a constraint on a live table. A client that executes
// against the target has it, and a router that hands a release to such a
// client does too.
type ArtifactReleaseRetrier interface {
	RetryArtifactRelease(ctx context.Context, release *storage.ArtifactRelease) error
}

var (
	_ ArtifactReleaseRetrier = (*LocalClient)(nil)
	_ ArtifactReleaseRetrier = (*TargetRouter)(nil)
)

// ErrArtifactReleaseNotLocal reports that the client for a release's target
// runs its schema changes on a remote data plane, which releases its own
// artifacts, so this server has nothing to retry.
var ErrArtifactReleaseNotLocal = errors.New("the target's client cannot retry artifact releases")

// recordPendingRelease records that kind's first release of an apply
// operation's artifacts left remaining on the target, so the operator retries
// it. The release has already run and its outcome is on the apply log, so a
// record that cannot be written is logged rather than returned: the
// constraints stay, and the apply log already names the statement that drops
// each one.
func (c *LocalClient) recordPendingRelease(ctx context.Context, apply *storage.Apply, operationID int64, kind artifactRelease, remaining []engine.EngineConstraint, releaseErr error) {
	attrs := append(apply.LogAttrs(), "apply_operation_id", operationID, "outcome", kind.outcome, "constraints", remainingConstraintNames(remaining))
	deployment, err := c.releaseDeployment(ctx, apply, operationID)
	if err != nil {
		c.logger.Error("cannot resolve the deployment of the apply operation whose release left constraints; SchemaBot will not retry dropping them, and they go on checking writes until an operator drops them",
			append(attrs, "error", err)...)
		return
	}
	delay := artifactReleaseRetryDelay(0)
	recorded, err := c.storage.ArtifactReleases().RecordPending(ctx, &storage.ArtifactRelease{
		ApplyID:          apply.ID,
		ApplyOperationID: operationID,
		Deployment:       deployment,
		Outcome:          kind.outcome,
		Remaining:        releaseConstraints(remaining),
		LastError:        errorText(releaseErr),
	}, delay)
	if err != nil {
		c.logger.Error("cannot record the apply operation's pending artifact release; SchemaBot will not retry dropping the constraints it left, which go on checking writes until an operator drops them",
			append(attrs, "error", err)...)
		return
	}
	if !recorded {
		c.logger.Info("the apply operation already has a pending artifact release, whose retries cover the constraints this release left",
			append(attrs, "operation_deployment", deployment)...)
		return
	}
	c.logger.Info("recorded a pending artifact release; the operator retries dropping the constraints it left",
		append(attrs, "operation_deployment", deployment, "next_attempt_in", delay)...)
	c.logRetryScheduled(ctx, apply, remaining, delay)
}

// logRetryScheduled tells the apply log that SchemaBot retries dropping
// remaining, the first time in delay.
func (c *LocalClient) logRetryScheduled(ctx context.Context, apply *storage.Apply, remaining []engine.EngineConstraint, delay time.Duration) {
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
		fmt.Sprintf("SchemaBot retries dropping %s until the drop succeeds, starting in %s", strings.Join(remainingConstraintNames(remaining), ", "), delay), "", "")
}

// releaseDeployment is the deployment an apply operation's release ran
// against: the operation's own, or the apply's when it has no operations.
func (c *LocalClient) releaseDeployment(ctx context.Context, apply *storage.Apply, operationID int64) (string, error) {
	if operationID == 0 {
		return apply.Deployment, nil
	}
	op, err := c.storage.ApplyOperations().Get(ctx, operationID)
	if err != nil {
		return "", fmt.Errorf("load apply %s operation %d: %w", apply.ApplyIdentifier, operationID, err)
	}
	if op == nil {
		return "", fmt.Errorf("load apply %s operation %d: %w", apply.ApplyIdentifier, operationID, storage.ErrApplyOperationNotFound)
	}
	return op.Deployment, nil
}

// RetryArtifactRelease re-runs the claimed release that left release's
// constraints on the target, for the same apply operation's tasks and under
// the same exclusive hold on the apply's target as the first release. It
// drops only the constraints the earlier release left, and only while each
// one's definition is the one recorded then. A release that removes every
// constraint completes; one that leaves any is recorded again for a later
// retry, further off each time. Every outcome is written under the release's
// claim, so a retry whose claim another instance has since taken records
// nothing.
//
// Once a later apply exists on the release's deployment, the release is
// abandoned instead: that apply was planned against the table with the
// constraint on it, so the constraint may be part of what it expects, and
// dropping it is the operator's decision. The check runs under the hold, so
// no apply can be created between it and the drop. The apply log says so and
// names the statement.
//
// A release an expiry owes that no release has inspected yet is not a retry of
// anything: its first release runs as the failed apply's own, and records what
// it found (inspectExpiredRelease).
func (c *LocalClient) RetryArtifactRelease(ctx context.Context, release *storage.ArtifactRelease) error {
	if release == nil {
		return fmt.Errorf("retry artifact release: release is required")
	}
	attrs := []any{"apply_row_id", release.ApplyID, "apply_operation_id", release.ApplyOperationID, "operation_deployment", release.Deployment,
		"outcome", release.Outcome, "constraints", releaseConstraintNames(release.Remaining)}
	kind, ok := retryableReleases[release.Outcome]
	if !ok {
		return c.abandonRelease(ctx, release, fmt.Sprintf("SchemaBot does not retry a release for a %q schema change", release.Outcome), attrs)
	}

	apply, err := c.storage.Applies().Get(ctx, release.ApplyID)
	if err != nil {
		return fmt.Errorf("load apply %d to retry its artifact release: %w", release.ApplyID, err)
	}
	if apply == nil {
		return c.abandonRelease(ctx, release, "the apply no longer exists", attrs)
	}
	attrs = append(apply.LogAttrs(), attrs[2:]...)

	if release.AwaitsFirstInspection() {
		return c.inspectExpiredRelease(ctx, apply, release, attrs)
	}

	tasks, err := c.releaseOperationTasks(ctx, apply, release.ApplyOperationID)
	if err != nil {
		return err
	}
	kind.reported = make(map[string]bool, len(release.Remaining))
	kind.left = make(map[string]string, len(release.Remaining))
	kind.settled = make(map[string]bool, len(release.Remaining))
	for _, constraint := range release.Remaining {
		key := constraintKey(constraint.Table, constraint.Name)
		kind.reported[key] = true
		kind.left[key] = constraint.Definition
	}
	kind.beforeRelease = c.requireNoLaterApply(apply, release.Deployment)

	// A later apply that is still active holds the target, so the release
	// could not take the hold and would only be retried again. Check before
	// the hold as well as under it: the check under the hold covers an apply
	// created in between.
	var superseded *releaseSupersededError
	if err := kind.beforeRelease(ctx); err != nil {
		if errors.As(err, &superseded) {
			return c.abandonSupersededRelease(ctx, apply, superseded.later, release, attrs)
		}
		return err
	}
	remaining, releaseErr := c.releaseArtifacts(ctx, c.getEngine(), apply, tasks, kind)
	if errors.As(releaseErr, &superseded) {
		return c.abandonSupersededRelease(ctx, apply, superseded.later, release, attrs)
	}
	if releaseErr != nil {
		// A release that fails stops short of some tables, or of all of them
		// when another apply holds the target, so what it reports leaving is
		// not everything still there.
		remaining = carriedForward(release.Remaining, remaining, kind.settled)
	}
	if len(remaining) > 0 || releaseErr != nil {
		_, err := c.recordRetry(ctx, release, remaining, releaseErr, attrs)
		return err
	}
	return c.completeRelease(ctx, apply, release, attrs)
}

// completeRelease records that a release removed every constraint it left, or
// that the first release of an expired operation found none.
func (c *LocalClient) completeRelease(ctx context.Context, apply *storage.Apply, release *storage.ArtifactRelease, attrs []any) error {
	settled, err := c.storage.ArtifactReleases().Settle(ctx, release, storage.ArtifactReleaseCompleted, "")
	if err != nil {
		return fmt.Errorf("complete %s's artifact release: %w", apply.ApplyIdentifier, err)
	}
	if !settled {
		c.logger.Warn("artifact release retry removed every constraint, but another instance had claimed the release since, so this retry records nothing",
			attrs...)
		return nil
	}
	c.logger.Info("artifact release removed every constraint the schema change left",
		append(attrs, "attempts", release.Attempts+1)...)
	return nil
}

// recordRetry records that release's retry left remaining on the target,
// with the next attempt further off. It reports whether the release's claim
// still held, and records nothing when it did not.
func (c *LocalClient) recordRetry(ctx context.Context, release *storage.ArtifactRelease, remaining []engine.EngineConstraint, releaseErr error, attrs []any) (bool, error) {
	delay := artifactReleaseRetryDelay(release.Attempts)
	recorded, err := c.storage.ArtifactReleases().RecordRetry(ctx, release, releaseConstraints(remaining), errorText(releaseErr), delay)
	if err != nil {
		return false, fmt.Errorf("record the retry of apply %d operation %d's artifact release: %w", release.ApplyID, release.ApplyOperationID, err)
	}
	if !recorded {
		c.logger.Warn("artifact release retry left constraints, but another instance had claimed the release since, so this retry records nothing",
			append(attrs, "left", remainingConstraintNames(remaining), "error", releaseErr)...)
		return false, nil
	}
	c.logger.Info("artifact release retry left constraints on the target; the operator retries it later",
		append(attrs, "left", remainingConstraintNames(remaining), "attempts", release.Attempts+1, "next_attempt_in", delay, "error", releaseErr)...)
	return true, nil
}

// abandonRelease stops retrying release for reason when its apply cannot be
// retried at all.
func (c *LocalClient) abandonRelease(ctx context.Context, release *storage.ArtifactRelease, reason string, attrs []any) error {
	settled, err := c.storage.ArtifactReleases().Settle(ctx, release, storage.ArtifactReleaseAbandoned, reason)
	if err != nil {
		return fmt.Errorf("abandon apply %d operation %d's artifact release: %w", release.ApplyID, release.ApplyOperationID, err)
	}
	if !settled {
		c.logger.Warn("another instance claimed the artifact release before this retry could abandon it, so this retry records nothing",
			append(attrs, "reason", reason)...)
		return nil
	}
	c.logger.Warn("abandoned an artifact release; the constraints it left stay until an operator drops them",
		append(attrs, "reason", reason)...)
	return nil
}

// releaseSupersededError stops a retry under the target hold because a later
// apply exists on the release's deployment.
type releaseSupersededError struct {
	later *storage.Apply
}

func (e *releaseSupersededError) Error() string {
	return fmt.Sprintf("%s was created on the same target", e.later.ApplyIdentifier)
}

// abandonSupersededRelease stops retrying apply's release because later was
// created on the same deployment, and tells the operator which constraints
// are still there and how to drop them.
func (c *LocalClient) abandonSupersededRelease(ctx context.Context, apply, later *storage.Apply, release *storage.ArtifactRelease, attrs []any) error {
	reason := fmt.Sprintf("%s was created on the same target, and it was planned against the table with the constraint on it", later.ApplyIdentifier)
	settled, err := c.storage.ArtifactReleases().Settle(ctx, release, storage.ArtifactReleaseAbandoned, reason)
	if err != nil {
		return fmt.Errorf("abandon %s's artifact release after %s: %w", apply.ApplyIdentifier, later.ApplyIdentifier, err)
	}
	if !settled {
		c.logger.Warn("another instance claimed the artifact release before this retry could abandon it for a later apply, so this retry records nothing",
			append(attrs, "later_apply_id", later.ApplyIdentifier)...)
		return nil
	}
	c.logger.Warn("stopped retrying an artifact release because a later apply was planned against the target; the constraints it left stay until an operator drops them",
		append(attrs, "later_apply_id", later.ApplyIdentifier)...)
	for _, constraint := range release.Remaining {
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
			fmt.Sprintf("SchemaBot stopped retrying the drop of constraint %s on %s because %s. It %s until it is dropped. Once %s finishes, if its schema does not keep the constraint, drop it with: %s",
				constraint.Name, constraint.Table, reason, constraint.Effect, later.ApplyIdentifier, constraint.Removal), "", "")
	}
	return nil
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func releaseConstraints(constraints []engine.EngineConstraint) []storage.ReleaseConstraint {
	out := make([]storage.ReleaseConstraint, 0, len(constraints))
	for _, constraint := range constraints {
		out = append(out, storage.ReleaseConstraint{Table: constraint.Table, Name: constraint.Name, Definition: constraint.Definition, Effect: constraint.Effect, Removal: constraint.Removal})
	}
	return out
}

// carriedForward returns what a retry that failed part-way still has to
// track: every constraint it reports leaving, and every constraint the
// earlier release left that the retry did not report and did not settle,
// because it never reached that constraint's table.
func carriedForward(recorded []storage.ReleaseConstraint, remaining []engine.EngineConstraint, settled map[string]bool) []engine.EngineConstraint {
	carried := slices.Clone(remaining)
	seen := make(map[string]bool, len(remaining))
	for _, constraint := range remaining {
		seen[constraintKey(constraint.Table, constraint.Name)] = true
	}
	for _, constraint := range engineConstraints(recorded) {
		key := constraintKey(constraint.Table, constraint.Name)
		if seen[key] || settled[key] {
			continue
		}
		carried = append(carried, constraint)
	}
	return carried
}

func engineConstraints(constraints []storage.ReleaseConstraint) []engine.EngineConstraint {
	out := make([]engine.EngineConstraint, 0, len(constraints))
	for _, constraint := range constraints {
		out = append(out, engine.EngineConstraint{Table: constraint.Table, Name: constraint.Name, Definition: constraint.Definition, Effect: constraint.Effect, Removal: constraint.Removal})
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
