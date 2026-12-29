package api

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
	client, err := s.TernClient(release.Deployment, apply.Environment)
	if err != nil {
		s.logger.Warn("operator: cannot resolve the client for an artifact release due a retry; it is retried once its claim passes",
			append(apply.LogAttrs(), append(attrs[2:], "error", err)...)...)
		return
	}
	s.runClaimedRelease(ctx, apply, release, client)
}

// runClaimedRelease runs the claimed release on its deployment's client.
func (s *Service) runClaimedRelease(ctx context.Context, apply *storage.Apply, release *storage.ArtifactRelease, client tern.Client) {
	attrs := append(apply.LogAttrs(), "apply_operation_id", release.ApplyOperationID, "operation_deployment", release.Deployment, "outcome", release.Outcome)
	retrier, ok := client.(tern.ArtifactReleaseRetrier)
	if !ok {
		s.releaseNotExecutedHere(ctx, release, attrs)
		return
	}
	err := retrier.RetryArtifactRelease(ctx, release)
	if errors.Is(err, tern.ErrArtifactReleaseNotLocal) {
		s.releaseNotExecutedHere(ctx, release, attrs)
		return
	}
	if err != nil {
		s.logger.Error("operator: artifact release retry failed; it is retried once its claim passes",
			append(attrs, "error", err)...)
	}
}

// releaseNotExecutedHere handles a claimed release whose deployment's client
// does not execute against its target. A release that recorded constraints
// stays as it is, because routing may return here and the constraints it names
// are still the operator's to drop. A release an expiry owes names nothing and
// would otherwise wait for a client that never comes, so it is abandoned: with
// a remote data plane, that plane settles its own apply and releases there.
func (s *Service) releaseNotExecutedHere(ctx context.Context, release *storage.ArtifactRelease, attrs []any) {
	if !release.AwaitsFirstInspection() {
		// Only a client that executes against the target records a pending
		// release, so one that cannot retry it here means the deployment's
		// routing changed since the cancel.
		s.logger.Warn("operator: the release's deployment is no longer executed by this server, so it cannot retry the artifact release; the constraints it left stay until an operator drops them or routing returns here",
			append(attrs, "remaining", len(release.Remaining))...)
		return
	}
	reason := fmt.Sprintf("deployment %q runs its schema changes on a remote data plane, which releases the artifacts of its own applies", release.Deployment)
	settled, err := s.storage.ArtifactReleases().Settle(ctx, release, storage.ArtifactReleaseAbandoned, reason)
	if err != nil {
		s.logger.Error("operator: cannot abandon the expired release of a remote data plane's apply; it is offered again once its claim passes",
			append(attrs, "error", err)...)
		return
	}
	if !settled {
		s.logger.Warn("operator: another instance claimed the expired release of a remote data plane's apply before this one abandoned it", attrs...)
		return
	}
	s.logger.Info("operator: abandoned the expired release of a remote data plane's apply, which that plane releases itself",
		append(attrs, "reason", reason)...)
}

// owedReleases returns the releases an expiry owes apply that no release has
// inspected yet. A read that fails is logged and returns none: the rows stay
// owed, and the retry pass takes them once their grace passes.
func (s *Service) owedReleases(ctx context.Context, apply *storage.Apply) []*storage.ArtifactRelease {
	recorded, err := s.storage.ArtifactReleases().ListByApply(ctx, apply.ID)
	if err != nil {
		s.logger.Error("operator: cannot list the artifact releases an expired apply owes; the retry pass runs them once their grace passes",
			append(apply.LogAttrs(), "error", err)...)
		return nil
	}
	return slices.DeleteFunc(recorded, func(release *storage.ArtifactRelease) bool { return !release.AwaitsFirstInspection() })
}

// runOwedRelease runs the release an expiry owes one operation of apply, at
// once, through the claim and the code the retry pass uses, so that the apply's
// summary reads what the release did. A client that cannot be resolved leaves
// the row unclaimed, for the retry pass to run once its grace passes.
func (s *Service) runOwedRelease(ctx context.Context, apply *storage.Apply, owed *storage.ArtifactRelease) {
	attrs := append(apply.LogAttrs(), "apply_operation_id", owed.ApplyOperationID, "operation_deployment", owed.Deployment)
	client, err := s.TernClient(owed.Deployment, apply.Environment)
	if err != nil {
		s.logger.Warn("operator: cannot resolve the client to release an expired apply's artifacts; the retry pass runs the release once its grace passes",
			append(attrs, "error", err)...)
		return
	}
	claimed, err := s.storage.ArtifactReleases().ClaimOwed(ctx, apply.ID, owed.ApplyOperationID, artifactReleaseClaimHold)
	if err != nil {
		s.logger.Error("operator: cannot claim the release an expired apply owes; the retry pass runs it once its grace passes",
			append(attrs, "error", err)...)
		return
	}
	if claimed == nil {
		s.logger.Info("operator: another instance already holds the release an expired apply owes", attrs...)
		return
	}
	s.runClaimedRelease(ctx, apply, claimed, client)
}
