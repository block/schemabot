package api

import (
	"context"
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/storage"
)

// CutoverFreezeHold is what the freezes say about an apply's deferred cutover
// now, for the PR comment that offers the cutover command.
type CutoverFreezeHold struct {
	// Held says a freeze in effect would refuse the cutover.
	Held bool
	// ApprovedFor is the GitHub login whose override, approved by a freeze
	// approver on the pull request, covers every freeze that holds the
	// cutover. The cutover gate lets that login's cutover through. Empty when
	// there is none.
	ApprovedFor string
}

// CutoverHeldByFreeze reports whether a freeze in effect would refuse apply's
// deferred cutover now, from the freezes the cutover change gate reads on the
// deployments it checks, and whose approved override from the pull request
// would let it through, as the gate's approvedOverride finds it. The PR comment
// uses it to offer the cutover command that gets through. It only informs,
// because the cutover runs the gate again (AZ-10). A pinned PR rollback passes
// the gate, so nothing holds its cutover.
func (s *Service) CutoverHeldByFreeze(ctx context.Context, apply *storage.Apply) (CutoverFreezeHold, error) {
	if s.storage == nil || apply.GetOptions().PinnedRollback {
		return CutoverFreezeHold{}, nil
	}
	freezes := s.storage.Freezes()
	if freezes == nil {
		return CutoverFreezeHold{}, nil
	}
	deployments, err := s.applyChangeGateDeployments(ctx, apply)
	if err != nil {
		return CutoverFreezeHold{}, fmt.Errorf("list the deployments the cutover of apply %s runs on: %w", apply.ApplyIdentifier, err)
	}
	blockers, err := freezeGate{freezes: freezes}.Blockers(ctx, changeGateInput{
		Checkpoint:  changeGateCheckpointCutover,
		Environment: apply.Environment,
		Deployments: deployments,
		Database:    apply.Database,
	})
	if err != nil {
		return CutoverFreezeHold{}, fmt.Errorf("read the freezes that hold the cutover of apply %s: %w", apply.ApplyIdentifier, err)
	}
	if len(blockers) == 0 {
		return CutoverFreezeHold{}, nil
	}
	hold := CutoverFreezeHold{Held: true}
	overrides := s.storage.FreezeOverrides()
	if overrides == nil {
		return hold, nil
	}
	approved, err := overrides.ListApproved(ctx, storage.FreezeOverrideTarget{
		Environment: apply.Environment, Action: storage.FreezeOverrideActionCutover, TargetID: apply.ApplyIdentifier,
	})
	if err != nil {
		return hold, fmt.Errorf("list the approved overrides for the cutover of apply %s: %w", apply.ApplyIdentifier, err)
	}
	ids := changeGateBlockerIDs(blockers)
	for _, request := range approved {
		// An override admitted on its requester's reason admits only the
		// command that gave it, and one asked for from the CLI is not run
		// from the pull request, so neither lets a pasted command through.
		if request.OnReason() || !request.Covers(ids) || !storage.IsGitHubIdentity(request.RequestedBy) {
			continue
		}
		hold.ApprovedFor = strings.TrimSpace(request.RequestedBy)[len(storage.GitHubIdentityPrefix):]
		break
	}
	return hold, nil
}
