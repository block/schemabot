package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
)

func shardsIn(states ...PresentationState) []PresentationState { return states }

// A retrying sharded apply with three shards waiting to retry while another
// copies reads as running, with the retries beside it. When no other shard is
// doing work now, or nothing is retrying, the apply's own state label stands.
func TestPartlyRetryingLabel(t *testing.T) {
	tests := []struct {
		name   string
		shards []PresentationState
		want   string
	}{
		{"retries beside copying and queued shards", shardsIn(StateRetrying, StateRetrying, StateRetrying, StateRunningCopy, StateQueuedNext), "Running · 3 shards waiting to retry"},
		{"one retry beside a copying shard", shardsIn(StateRetrying, StateRunningCopy, StateCompleted), "Running · 1 shard waiting to retry"},
		{"retry beside shards that are only queued", shardsIn(StateRetrying, StateQueuedNext, StateWaiting), ""},
		{"only retries and finished shards", shardsIn(StateRetrying, StateCompleted, StateCompleted), ""},
		{"retry beside a shard parked for a cutover command", shardsIn(StateRetrying, StateReadyForCutoverWaiting), ""},
		{"retry beside a shard ready for its cutover", shardsIn(StateRetrying, StateReadyForCutoverNext), ""},
		{"no retry", shardsIn(StateRunningCopy, StateQueuedNext), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, PartlyRetryingLabel(state.Apply.FailedRetryable, tt.shards))
		})
	}
}

// Only a retrying apply reads as partly retrying: a running apply whose shard
// waits to retry already reads as running.
func TestPartlyRetryingLabelNeedsARetryingApply(t *testing.T) {
	assert.Empty(t, PartlyRetryingLabel(state.Apply.Running, shardsIn(StateRetrying, StateRunningCopy)))
}
