package tern

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/storage"
)

// clearOutcomeUnknown removes the stamp that records when controlReq's send
// for operationID lost its answer, once a later send for it was answered. The
// window then measures an unbroken run of lost answers, so a single lost
// answer long after an answered one starts a fresh window instead of closing
// an old one. A row that has since been settled or re-armed is left alone.
func clearOutcomeUnknown(ctx context.Context, store storage.Storage, apply *storage.Apply, controlReq *storage.ApplyControlRequest, operationID int64, logger *slog.Logger) error {
	since, err := controlReq.CutoverOutcomeUnknownSince(operationID)
	if err != nil {
		return fmt.Errorf("read the unknown %s outcome of apply %s: %w", controlReq.Operation, apply.ApplyIdentifier, err)
	}
	if since.IsZero() {
		return nil
	}
	controlStore := store.ControlRequests()
	if controlStore == nil {
		return fmt.Errorf("clear unknown %s outcome for apply %s: control request store is not available", controlReq.Operation, apply.ApplyIdentifier)
	}
	// cleared is set by the callback's last run, since a lock conflict runs it
	// again.
	cleared := false
	found, err := controlStore.UpdateMetadata(ctx, apply.ID, controlReq.Operation, func(req *storage.ApplyControlRequest) ([]byte, error) {
		cleared = false
		if req.ID != controlReq.ID || req.Revision != controlReq.Revision || req.Status != storage.ControlRequestPending {
			logger.DebugContext(ctx, "control request was settled or re-armed after it was sent; its answered send leaves the row alone",
				append(apply.MutableLogAttrs(), "operation", req.Operation, "status", req.Status, "revision", req.Revision, "operation_id", operationID)...)
			return nil, nil
		}
		metadata, err := req.WithoutOutcomeUnknownSince(operationID)
		if err != nil {
			return nil, err
		}
		cleared = true
		return metadata, nil
	})
	if err != nil {
		return fmt.Errorf("clear unknown %s outcome for apply %s: %w", controlReq.Operation, apply.ApplyIdentifier, err)
	}
	if !found {
		logger.DebugContext(ctx, "control request no longer exists; its answered send has no stamp to clear",
			append(apply.MutableLogAttrs(), "operation", controlReq.Operation, "operation_id", operationID)...)
		return nil
	}
	if !cleared {
		return nil
	}
	logger.InfoContext(ctx, "a send of the control request was answered; the record of its earlier lost answer is cleared",
		append(apply.MutableLogAttrs(), "operation", controlReq.Operation, "operation_id", operationID, "outcome_unknown_since", since)...)
	return nil
}
