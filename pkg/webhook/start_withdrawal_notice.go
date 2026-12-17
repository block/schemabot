package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/block/schemabot/pkg/storage"
)

// prNoticeMetadataKey names the PR notice state the webhook keeps in a control
// request's metadata, beside the fields the API stores there. A later request
// that re-arms a settled one carries fresh metadata, which clears it.
const prNoticeMetadataKey = "pr_notice"

// prNotice records which PR comments a control request has had. Its comments
// are posted by different handlers and different deliveries, possibly on
// different pods, so the state lives on the request and every change to it is
// made under the request's row lock.
//
// Every PR control command records its acknowledgement here once it lands, so
// a re-drive of the same command finds the PR already answered. A start also
// orders its acknowledgement against the withdrawal notice, posted when a stop
// from outside the PR withdraws the start.
type prNotice struct {
	// Withdrawn records that a stop withdrew this start before any driver acted
	// on it. Only the withdrawal itself sets it, so a start a driver ran is
	// never reported as withdrawn.
	Withdrawn bool `json:"withdrawn,omitempty"`
	// Acknowledged records that the PR has the start's acknowledgement, or that
	// none is owed because the start was not a command on the PR.
	Acknowledged bool `json:"acknowledged,omitempty"`
	// Notified records that the withdrawal notice was claimed for posting.
	Notified bool `json:"notified,omitempty"`
	// AcknowledgedCommands lists the PR commands (prControlCommandID) whose
	// answer landed on the PR while the request was armed.
	AcknowledgedCommands []string `json:"acknowledged_commands,omitempty"`
}

// noticeDue reports whether the withdrawal notice should be posted now: the
// start was withdrawn, the PR already has whatever acknowledgement it was owed,
// so the notice lands after it, and no one has claimed the notice yet.
func (n prNotice) noticeDue() bool {
	return n.Withdrawn && n.Acknowledged && !n.Notified
}

// acknowledgeCommand records that commandID's answer is on the PR. It reports
// false when there is nothing to record: no command, or one already recorded.
func (n *prNotice) acknowledgeCommand(commandID string) bool {
	if commandID == "" || slices.Contains(n.AcknowledgedCommands, commandID) {
		return false
	}
	n.AcknowledgedCommands = append(n.AcknowledgedCommands, commandID)
	return true
}

// decodePRNotice reads the PR notice state from a control request's metadata.
// A request without one has the zero state.
func decodePRNotice(req *storage.ApplyControlRequest) (prNotice, map[string]json.RawMessage, error) {
	var notice prNotice
	fields := map[string]json.RawMessage{}
	if len(req.Metadata) > 0 {
		if err := json.Unmarshal(req.Metadata, &fields); err != nil {
			return prNotice{}, nil, fmt.Errorf("decode %s control request metadata: %w", req.Operation, err)
		}
	}
	if raw, ok := fields[prNoticeMetadataKey]; ok {
		if err := json.Unmarshal(raw, &notice); err != nil {
			return prNotice{}, nil, fmt.Errorf("decode %s control request %s: %w", req.Operation, prNoticeMetadataKey, err)
		}
	}
	return notice, fields, nil
}

// prNoticeUpdate is what one change to a request's notice state found.
type prNoticeUpdate struct {
	// found is false when the apply has no request for the operation.
	found bool
	// applied is false when mark declined to change the request.
	applied bool
	// claimed is true when this change made the withdrawal notice due and
	// claimed it, so the caller posts it.
	claimed bool
	// notice is the state the change left.
	notice prNotice
}

// updatePRNotice applies mark to the notice state of the apply's request for
// operation under the request's row lock, and claims the withdrawal notice if
// the change made it due. mark returns false to leave the request unchanged.
// mark runs again if a lock conflict retries the write, so it decides from its
// arguments alone.
func updatePRNotice(ctx context.Context, controls storage.ControlRequestStore, applyID int64, operation storage.ControlOperation, mark func(*storage.ApplyControlRequest, *prNotice) bool) (prNoticeUpdate, error) {
	var update prNoticeUpdate
	found, err := controls.UpdateMetadata(ctx, applyID, operation, func(req *storage.ApplyControlRequest) ([]byte, error) {
		notice, fields, err := decodePRNotice(req)
		if err != nil {
			return nil, err
		}
		update = prNoticeUpdate{found: true, notice: notice}
		if !mark(req, &update.notice) {
			return nil, nil
		}
		update.applied = true
		if update.notice.noticeDue() {
			update.notice.Notified = true
			update.claimed = true
		}
		raw, err := json.Marshal(update.notice)
		if err != nil {
			return nil, fmt.Errorf("encode %s control request %s: %w", operation, prNoticeMetadataKey, err)
		}
		fields[prNoticeMetadataKey] = raw
		metadata, err := json.Marshal(fields)
		if err != nil {
			return nil, fmt.Errorf("encode %s control request metadata: %w", operation, err)
		}
		return metadata, nil
	})
	if err != nil {
		return prNoticeUpdate{}, fmt.Errorf("update PR notice state of the %s request for apply %d: %w", operation, applyID, err)
	}
	if !found {
		return prNoticeUpdate{}, nil
	}
	return update, nil
}
