package api

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/storage"
)

// CutoverHeldByFreeze reports whether a freeze in effect would refuse apply's
// deferred cutover now: the freezes the cutover change gate reads, on the
// deployments it checks. The PR comment uses it to offer the cutover command
// that gets through. It only informs, because the cutover runs the gate again
// (AZ-10). A pinned PR rollback passes the gate, so nothing holds its cutover.
func (s *Service) CutoverHeldByFreeze(ctx context.Context, apply *storage.Apply) (bool, error) {
	if s.storage == nil || apply.GetOptions().PinnedRollback {
		return false, nil
	}
	freezes := s.storage.Freezes()
	if freezes == nil {
		return false, nil
	}
	deployments, err := s.applyChangeGateDeployments(ctx, apply)
	if err != nil {
		return false, fmt.Errorf("list the deployments the cutover of apply %s runs on: %w", apply.ApplyIdentifier, err)
	}
	blockers, err := freezeGate{freezes: freezes}.Blockers(ctx, changeGateInput{
		Checkpoint:  changeGateCheckpointCutover,
		Environment: apply.Environment,
		Deployments: deployments,
		Database:    apply.Database,
	})
	if err != nil {
		return false, fmt.Errorf("read the freezes that hold the cutover of apply %s: %w", apply.ApplyIdentifier, err)
	}
	return len(blockers) > 0, nil
}
