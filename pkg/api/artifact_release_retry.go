package api

import (
	"context"
	"errors"
	"time"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

const (
	// ArtifactReleaseRetryInterval is how often the operator looks for
	// artifact releases due a retry. Each release carries its own next
	// attempt, which backs off on its own, so this only bounds how late a
	// due retry can start.
	ArtifactReleaseRetryInterval = time.Minute

	// artifactReleaseBatch bounds the releases one pass retries. Each retry
	// holds its apply's target, so a pass works through a backlog over
	// several minutes rather than all at once.
	artifactReleaseBatch = 10

	// artifactReleaseClaimHold is how long a claimed release stays out of
	// every instance's claim while this one retries it. A pass claims each
	// release only when it is ready to retry it, and one retry ends within
	// its own bound on the target hold, so the claim outlasts it. A release
	// whose instance died mid-retry is claimed again once the hold passes,
	// and the dead retry's writes, should it wake, carry a claim that is no
	// longer the release's and change nothing.
	artifactReleaseClaimHold = 15 * time.Minute
)

// runArtifactReleasePass retries the artifact releases that are due, one at a
// time and up to artifactReleaseBatch per pass. A release left a constraint
// it added on a live table, such as a helper a cancel could not drop while
// another transaction held the table, and the constraint goes on rejecting
// writes that break it until a retry drops it. Each release is its own
// outcome: one that cannot be retried is logged and offered again once its
// claim passes, and the rest still run.
//
// One instance claims at a time. Losing that election is the expected outcome
// on every instance but one, so it is not an error.
func (s *Service) runArtifactReleasePass(ctx context.Context) {
	for range artifactReleaseBatch {
		release, err := s.storage.ArtifactReleases().ClaimNext(ctx, artifactReleaseClaimHold)
		if errors.Is(err, storage.ErrArtifactReleaseRetryBusy) {
			s.logger.Debug("operator: another instance is claiming artifact releases due a retry")
			return
		}
		if err != nil {
			s.logger.Error("operator: cannot claim an artifact release due a retry; constraints a cancel left on live tables stay until a later pass claims them", "error", err)
			return
		}
		if release == nil {
			s.logger.Debug("operator: no artifact release is due a retry")
			return
		}
		s.retryArtifactRelease(ctx, release)
	}
}

func (s *Service) retryArtifactRelease(ctx context.Context, release *storage.ArtifactRelease) {
	attrs := []any{"apply_row_id", release.ApplyID, "apply_operation_id", release.ApplyOperationID, "operation_deployment", release.Deployment, "outcome", release.Outcome}
	apply, err := s.storage.Applies().Get(ctx, release.ApplyID)
	if err != nil {
		s.logger.Error("operator: cannot load the apply of an artifact release due a retry; it is retried once its claim passes",
			append(attrs, "error", err)...)
		return
	}
	if apply == nil {
		settled, err := s.storage.ArtifactReleases().Settle(ctx, release, storage.ArtifactReleaseAbandoned, "the apply no longer exists")
		if err != nil {
			s.logger.Error("operator: cannot abandon an artifact release whose apply no longer exists; it is offered again once its claim passes",
				append(attrs, "error", err)...)
			return
		}
		if !settled {
			s.logger.Warn("operator: another instance claimed an artifact release whose apply no longer exists before this one abandoned it", attrs...)
			return
		}
		s.logger.Warn("operator: abandoned an artifact release whose apply no longer exists; the constraints it left stay until an operator drops them",
			append(attrs, "remaining", len(release.Remaining))...)
		return
	}
	attrs = append(apply.LogAttrs(), attrs[2:]...)
	client, err := s.TernClient(release.Deployment, apply.Environment)
	if err != nil {
		s.logger.Warn("operator: cannot resolve the client for an artifact release due a retry; it is retried once its claim passes",
			append(attrs, "error", err)...)
		return
	}
	retrier, ok := client.(tern.ArtifactReleaseRetrier)
	if !ok {
		// Only a client that executes against the target records a pending
		// release, so one that cannot retry it here means the deployment's
		// routing changed since the cancel.
		s.logger.Warn("operator: the release's deployment is no longer executed by this server, so it cannot retry the artifact release; the constraints it left stay until an operator drops them or routing returns here",
			append(attrs, "remaining", len(release.Remaining))...)
		return
	}
	if err := retrier.RetryArtifactRelease(ctx, release); err != nil {
		s.logger.Error("operator: artifact release retry failed; it is retried once its claim passes",
			append(attrs, "error", err)...)
	}
}
