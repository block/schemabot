package api

import (
	"context"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// LeftConstraints reads the constraints a cancelled or failed schema change added and
// could not remove from its artifact releases, one per deployment it ran on,
// for the apply's progress and its PR summary. It returns nil when the apply
// left nothing, and leaves out a release that was retried until every
// constraint was gone. It is best effort: a read that fails is logged and the
// surfaces render without the section, and the apply log still names each
// constraint and the statement that drops it.
func LeftConstraints(ctx context.Context, stor storage.Storage, logger interface {
	Warn(msg string, args ...any)
}, apply *storage.Apply) []apitypes.LeftConstraint {
	if apply == nil {
		return nil
	}
	releases := stor.ArtifactReleases()
	if releases == nil {
		return nil
	}
	recorded, err := releases.ListByApply(ctx, apply.ID)
	if err != nil {
		logger.Warn("could not read the constraints a cancelled or failed schema change left; progress and the PR summary do not name them, the apply log does",
			append(apply.LogAttrs(), "error", err)...)
		return nil
	}
	var left []apitypes.LeftConstraint
	for _, release := range recorded {
		constraints := releaseLeftConstraints(release, apply, logger)
		if len(constraints) > 0 && release.Status == storage.ArtifactReleaseAbandoned {
			markLaterApply(ctx, stor, logger, apply, release.Deployment, constraints)
		}
		left = append(left, constraints...)
	}
	return left
}

// markLaterApply records on constraints the first apply created after apply
// on deployment. SchemaBot stops retrying a drop once such an apply exists,
// because it was planned with the constraint in place, so the operator
// checks that apply before dropping it. A read that fails marks the
// constraints unchecked, so the surfaces still ask the operator to check.
func markLaterApply(ctx context.Context, stor storage.Storage, logger interface {
	Warn(msg string, args ...any)
}, apply *storage.Apply, deployment string, constraints []apitypes.LeftConstraint) {
	later, err := stor.Applies().GetNextOnDeployment(ctx, apply, deployment)
	if err != nil {
		logger.Warn("could not read whether a later apply exists on the deployment of a constraint a cancelled or failed schema change left; progress and the PR summary ask the operator to check for one before dropping it",
			append(apply.LogAttrs(), "operation_deployment", deployment, "error", err)...)
		for i := range constraints {
			constraints[i].LaterApplyUnchecked = true
		}
		return
	}
	if later == nil {
		return
	}
	finished := state.IsTerminalApplyState(later.State)
	for i := range constraints {
		constraints[i].LaterApply = later.ApplyIdentifier
		constraints[i].LaterApplyFinished = finished
	}
}

// namesNothingByDesign reports whether an unsettled release names no
// constraint because of what it is, not because something went wrong. A
// release an expiry owes has not looked at the target yet, so it has nothing
// to name until its first release runs, and an abandoned one with an empty
// list is a release that was never run, such as one left to a remote data
// plane. Neither is an operator's to-do, and neither is a malformed row.
func namesNothingByDesign(release *storage.ArtifactRelease) bool {
	return release.AwaitsFirstInspection() || release.Status == storage.ArtifactReleaseAbandoned
}

// leftConstraintOutcome is how the apply that left a release's constraints
// ended, as LeftConstraint.Outcome states it: "cancelled" or "failed". An
// expiry settled the apply failed, so a release an expiry owes reads as a
// failed schema change's, such as one abandoned for a later apply.
func leftConstraintOutcome(release *storage.ArtifactRelease) string {
	if release.Outcome == storage.ArtifactReleaseOutcomeExpired {
		return storage.ArtifactReleaseOutcomeFailed
	}
	return release.Outcome
}

// releaseLeftConstraints returns the constraints one release still leaves on
// its deployment's target, with whether SchemaBot still retries dropping
// them, or nothing once the release dropped them all.
func releaseLeftConstraints(release *storage.ArtifactRelease, apply *storage.Apply, logger interface {
	Warn(msg string, args ...any)
}) []apitypes.LeftConstraint {
	var retrying bool
	var nextAttemptAt, stoppedBecause string
	switch release.Status {
	case storage.ArtifactReleasePending:
		retrying = true
		nextAttemptAt = release.NextAttemptAt.UTC().Format(time.RFC3339)
	case storage.ArtifactReleaseAbandoned:
		stoppedBecause = release.LastError
	default:
		return nil
	}
	if len(release.Remaining) == 0 && namesNothingByDesign(release) {
		return nil
	}
	if len(release.Remaining) == 0 {
		logger.Warn("an unsettled artifact release names no constraint; progress and the PR summary show nothing left for its deployment",
			append(apply.LogAttrs(), "operation_deployment", release.Deployment, "release_status", release.Status)...)
		return nil
	}
	left := make([]apitypes.LeftConstraint, 0, len(release.Remaining))
	for _, c := range release.Remaining {
		left = append(left, apitypes.LeftConstraint{
			Deployment: release.Deployment, Table: c.Table, Name: c.Name, Effect: c.Effect, Removal: c.Removal, Outcome: leftConstraintOutcome(release),
			Retrying: retrying, NextAttemptAt: nextAttemptAt, StoppedBecause: stoppedBecause,
		})
	}
	return left
}
