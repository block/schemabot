package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// The storage→presentation boundary resolves the rollout policies: barrier flips
// the Barrier flag, and on_failure becomes the ContinueOnFailure / PauseOnFailure
// pair — each true only when on_failure is exactly that value, so an unset value
// leaves both false (halt, the safe default).
func TestStoredOperationResolvesPolicies(t *testing.T) {
	halting := StoredOperation(&storage.ApplyOperation{
		Deployment: "eu", State: state.ApplyOperation.Running, CutoverPolicy: storage.CutoverPolicyBarrier,
	}, false)
	assert.True(t, halting.Barrier)
	assert.False(t, halting.ContinueOnFailure, "unset on_failure does not continue")
	assert.False(t, halting.PauseOnFailure, "unset on_failure does not pause")

	rolling := StoredOperation(&storage.ApplyOperation{
		Deployment: "us", State: state.ApplyOperation.Running,
		CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureContinue,
	}, false)
	assert.False(t, rolling.Barrier)
	assert.True(t, rolling.ContinueOnFailure)
	assert.False(t, rolling.PauseOnFailure)

	paused := StoredOperation(&storage.ApplyOperation{
		Deployment: "au", State: state.ApplyOperation.Running,
		CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailurePause,
	}, false)
	assert.True(t, paused.PauseOnFailure)
	assert.False(t, paused.ContinueOnFailure)
	assert.False(t, paused.Released, "unreleased pause stays held")

	// A released pause carries the apply-level release latch, so it behaves like
	// continue: held siblings proceed and the aggregate runs degraded, not paused.
	released := StoredOperation(&storage.ApplyOperation{
		Deployment: "au", State: state.ApplyOperation.Running,
		CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailurePause,
	}, true)
	assert.True(t, released.PauseOnFailure)
	assert.True(t, released.Released)
}
