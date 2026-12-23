package presentation

import "github.com/block/schemabot/pkg/storage"

// StoredOperation maps a stored operation row to the presentation input, the
// one mapping every surface reading stored rows uses. Key, kind and start come
// from storage.RolloutOperation, so the header settles as applies.state does.
// An on_failure other than continue or pause leaves both flags false (halt).
// Callers that hold the row's tasks and sibling rows set Retrying and EndedBy.
func StoredOperation(op *storage.ApplyOperation, released bool) Operation {
	rollout := op.RolloutOperation(released)
	return Operation{
		Deployment:          op.Deployment,
		Target:              op.Target,
		State:               op.State,
		OperationKey:        rollout.OperationKey,
		Work:                rollout.Work,
		Finalizer:           rollout.Finalizer,
		NeverStarted:        rollout.NeverStarted,
		AlreadyConverged:    op.AlreadyConverged,
		RolloutStep:         op.RolloutStep,
		Barrier:             op.CutoverPolicy == storage.CutoverPolicyBarrier,
		Parallel:            op.CutoverPolicy == storage.CutoverPolicyParallel,
		ContinueOnFailure:   op.OnFailure == storage.OnFailureContinue,
		PauseOnFailure:      op.OnFailure == storage.OnFailurePause,
		Released:            released,
		Error:               op.ErrorMessage,
		ExternalID:          op.ExternalID,
		ExternalOperationID: op.ExternalOperationID,
	}
}
