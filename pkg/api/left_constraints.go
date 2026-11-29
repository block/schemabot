package api

import (
	"context"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/storage"
)

// LeftConstraints reads the constraints a cancelled schema change added and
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
		logger.Warn("could not read the constraints a cancelled schema change left; progress and the PR summary do not name them, the apply log does",
			append(apply.LogAttrs(), "error", err)...)
		return nil
	}
	var left []apitypes.LeftConstraint
	for _, release := range recorded {
		left = append(left, releaseLeftConstraints(release, apply, logger)...)
	}
	return left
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
	if len(release.Remaining) == 0 {
		logger.Warn("an unsettled artifact release names no constraint; progress and the PR summary show nothing left for its deployment",
			append(apply.LogAttrs(), "operation_deployment", release.Deployment, "release_status", release.Status)...)
		return nil
	}
	left := make([]apitypes.LeftConstraint, 0, len(release.Remaining))
	for _, c := range release.Remaining {
		left = append(left, apitypes.LeftConstraint{
			Deployment: release.Deployment, Table: c.Table, Name: c.Name, Effect: c.Effect, Removal: c.Removal,
			Retrying: retrying, NextAttemptAt: nextAttemptAt, StoppedBecause: stoppedBecause,
		})
	}
	return left
}
