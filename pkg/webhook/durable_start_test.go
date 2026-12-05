package webhook

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// durableStartControlStore serves the start and stop requests an apply
// already has, with nothing pending, and counts metadata writes, which is how
// a start acknowledgement is recorded.
type durableStartControlStore struct {
	storage.ControlRequestStore
	start          *storage.ApplyControlRequest
	stop           *storage.ApplyControlRequest
	metadataWrites atomic.Int32
}

func (s *durableStartControlStore) GetByOperation(_ context.Context, _ int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	switch op {
	case storage.ControlOperationStart:
		return s.start, nil
	case storage.ControlOperationStop:
		return s.stop, nil
	default:
		return nil, nil
	}
}

func (s *durableStartControlStore) GetPending(context.Context, int64, storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	return nil, nil
}

func (s *durableStartControlStore) UpdateMetadata(context.Context, int64, storage.ControlOperation, func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	s.metadataWrites.Add(1)
	return true, nil
}

// durableStartCommentEvent is a queued `schemabot start apply-123 -e staging`
// comment that GitHub stamped as posted at posted.
func durableStartCommentEvent(t *testing.T, posted time.Time) *storage.WebhookEvent {
	t.Helper()
	event := durableIssueCommentEvent("schemabot start apply-123 -e staging")
	var payload map[string]any
	require.NoError(t, json.Unmarshal(event.Payload, &payload))
	comment, ok := payload["comment"].(map[string]any)
	require.True(t, ok, "the queued payload carries its comment")
	comment["created_at"] = posted.UTC().Format(time.RFC3339)
	encoded, err := json.Marshal(payload)
	require.NoError(t, err)
	event.Payload = encoded
	return event
}

// durableStartTestApply is the apply the queued start comment names, on the
// pull request the comment was posted on.
func durableStartTestApply(applyState string) *storage.Apply {
	apply := commandIDTestApply()
	apply.PullRequest = 7
	apply.State = applyState
	return apply
}

// The driver re-drives a start delivery whose earlier attempt already ran the
// start but did not complete the delivery, and the pod that ran it is gone.
// The re-drive carries the same comment, so it is the same command: it answers
// with how the first run ended instead of starting the schema change again,
// records no second acknowledgement, and the delivery completes.
func TestDurableIssueCommentDriverAnswersAReDrivenStartWithTheFirstRun(t *testing.T) {
	store := newScriptedWebhookEventStore(durableStartCommentEvent(t, time.Now().Add(-time.Minute)))
	apply := durableStartTestApply(state.Apply.Running)
	metadata, err := storage.WithControlCommandID(nil, storage.NewControlCommandID(apply.ID, 42))
	require.NoError(t, err)
	controls := &durableStartControlStore{start: &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStart,
		Status:      storage.ControlRequestCompleted,
		RequestedBy: formatGitHubCaller("testuser", "octocat/hello-world", 7),
		Metadata:    metadata,
	}}
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		applies:       &planControlApplyStore{apply: apply},
		controls:      controls,
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)
	h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the re-driven start command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "start already handled answer")
	assert.Contains(t, body, "## Start Already Handled")
	assert.Contains(t, body, "SchemaBot already handled this start command. The schema change is now `running`")
	assert.NotContains(t, body, "Request Accepted", "the re-drive does not acknowledge the start again")
	assert.Zero(t, controls.metadataWrites.Load(), "the re-drive records no start acknowledgement")
	assert.Empty(t, comments, "the re-drive must post only one answer")
}

// A start comment waits in the inbox, and before a driver runs it the operator
// stops the schema change from the CLI. The driver runs the start after the
// stop arrived, but the comment was posted before it, so the stop wins: the
// start is refused, the reply names the new start that resumes the schema
// change, and the delivery completes rather than retrying a refusal.
func TestDurableIssueCommentDriverRefusesAStartPostedBeforeALaterStop(t *testing.T) {
	posted := time.Now().Add(-10 * time.Minute)
	event := durableStartCommentEvent(t, posted)
	event.ReceivedAt = posted.Add(5 * time.Minute)
	store := newScriptedWebhookEventStore(event)
	apply := durableStartTestApply(state.Apply.Stopped)
	stopMetadata, _, err := storage.WithStopSentAt(nil, posted.Add(time.Minute))
	require.NoError(t, err)
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		applies:       &planControlApplyStore{apply: apply},
		controls: &durableStartControlStore{stop: &storage.ApplyControlRequest{
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationStop,
			Status:      storage.ControlRequestCompleted,
			RequestedBy: "cli:alice",
			Metadata:    stopMetadata,
		}},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)
	h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the refused start command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "start refused answer")
	assert.Contains(t, body, "A stop sent after this start keeps apply `apply-123` stopped. To resume it, comment `schemabot start apply-123 -e staging` again.")
	assert.Empty(t, comments, "the refusal must post only one answer")
}
