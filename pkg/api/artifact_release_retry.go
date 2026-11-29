package api

import (
	"context"
	"errors"
	"time"

	"github.com/block/schemabot/pkg/storage"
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
	// every instance's claim while this one retries it. A drop that waits on
	// a lock holder gives up within the engine's statement limit, so a batch
	// finishes well inside it, and a release whose instance died mid-retry
	// is claimed again once it passes.
	artifactReleaseClaimHold = 15 * time.Minute
)

// artifactReleaseRetrier is the tern client capability that re-runs an
// artifact release which left a constraint on a live table. Only a client
// that executes against the target has it.
type artifactReleaseRetrier interface {
	RetryArtifactRelease(ctx context.Context, release *storage.ArtifactRelease) error
}

// runArtifactReleasePass retries each artifact release that is due. A
// release left a constraint it added on a live table, such as a helper a
// cancel could not drop while another transaction held the table, and the
// constraint goes on rejecting writes that break it until a retry drops it.
// Each release is its own outcome: one that cannot be retried is logged and
// offered again next pass, and the rest still run.
//
// One instance claims per pass. Losing that election is the expected outcome
// on every instance but one, so it is not an error.
func (s *Service) runArtifactReleasePass(ctx context.Context) {
	due, err := s.storage.ArtifactReleases().ClaimDue(ctx, artifactReleaseBatch, artifactReleaseClaimHold)
	if errors.Is(err, storage.ErrArtifactReleaseRetryBusy) {
		s.logger.Debug("operator: another instance is retrying artifact releases this pass")
		return
	}
	if err != nil {
		s.logger.Error("operator: cannot claim artifact releases due a retry; constraints a cancel left on live tables stay until a later pass claims them", "error", err)
		return
	}
	for _, release := range due {
		s.retryArtifactRelease(ctx, release)
	}
}

func (s *Service) retryArtifactRelease(ctx context.Context, release *storage.ArtifactRelease) {
	apply, err := s.storage.Applies().Get(ctx, release.ApplyID)
	if err != nil {
		s.logger.Error("operator: cannot load the apply of an artifact release due a retry; it is retried next pass",
			"apply_row_id", release.ApplyID, "outcome", release.Outcome, "error", err)
		return
	}
	if apply == nil {
		if _, err := s.storage.ArtifactReleases().Settle(ctx, release.ApplyID, storage.ArtifactReleaseAbandoned, "the apply no longer exists"); err != nil {
			s.logger.Error("operator: cannot abandon an artifact release whose apply no longer exists; it is offered again next pass",
				"apply_row_id", release.ApplyID, "outcome", release.Outcome, "error", err)
			return
		}
		s.logger.Warn("operator: abandoned an artifact release whose apply no longer exists; the constraints it left stay until an operator drops them",
			"apply_row_id", release.ApplyID, "outcome", release.Outcome, "remaining", len(release.Remaining))
		return
	}
	client, err := s.TernClient(apply.Deployment, apply.Environment)
	if err != nil {
		s.logger.Warn("operator: cannot resolve the client for an artifact release due a retry; it is retried next pass",
			append(apply.LogAttrs(), "error", err)...)
		return
	}
	retrier, ok := client.(artifactReleaseRetrier)
	if !ok {
		// Only a local client records a pending release, so a remote client
		// here means the deployment's routing changed since the cancel.
		s.logger.Warn("operator: the apply's deployment is no longer executed by this server, so it cannot retry the artifact release; the constraints it left stay until an operator drops them or routing returns here",
			append(apply.LogAttrs(), "remaining", len(release.Remaining))...)
		return
	}
	if err := retrier.RetryArtifactRelease(ctx, release); err != nil {
		s.logger.Error("operator: artifact release retry failed; it is retried next pass",
			append(apply.LogAttrs(), "error", err)...)
	}
}
