package presentation

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A stored row carries every field it holds into the presentation input, and
// the apply-level release latch rides along.
func TestStoredOperationCarriesTheRow(t *testing.T) {
	started := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)
	op := &storage.ApplyOperation{
		Deployment: "eu", Target: "orders-eu", State: state.ApplyOperation.Failed,
		OperationKey: "orders-eu", OperationKind: storage.ApplyOperationKindWork, StartedAt: &started,
		AlreadyConverged: true, RolloutStep: 2, CutoverPolicy: storage.CutoverPolicyParallel,
		OnFailure: storage.OnFailurePause, ErrorMessage: "copy failed",
		ExternalID: "apply-123", ExternalOperationID: "op-456",
	}
	assert.Equal(t, Operation{
		Deployment: "eu", Target: "orders-eu", State: state.ApplyOperation.Failed,
		OperationKey: "orders-eu", Work: true, AlreadyConverged: true, RolloutStep: 2,
		Parallel: true, PauseOnFailure: true, Released: true, Error: "copy failed",
		ExternalID: "apply-123", ExternalOperationID: "op-456",
	}, StoredOperation(op, true))
}

// on_failure becomes ContinueOnFailure or PauseOnFailure only when it is
// exactly that value; unset leaves both false, which halts. A barrier
// cutover_policy sets Barrier.
func TestStoredOperationResolvesPolicies(t *testing.T) {
	cases := map[string]struct{ continues, pauses bool }{
		"":                        {false, false},
		storage.OnFailureContinue: {true, false},
		storage.OnFailurePause:    {false, true},
	}
	for onFailure, want := range cases {
		got := StoredOperation(&storage.ApplyOperation{OnFailure: onFailure}, false)
		assert.Equal(t, want.continues, got.ContinueOnFailure, "on_failure %q", onFailure)
		assert.Equal(t, want.pauses, got.PauseOnFailure, "on_failure %q", onFailure)
	}
	assert.True(t, StoredOperation(&storage.ApplyOperation{CutoverPolicy: storage.CutoverPolicyBarrier}, false).Barrier)
}
