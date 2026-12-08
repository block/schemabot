package api

import (
	"context"
	"fmt"
	"net/http"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/storage"
)

// indexedPendingDrop returns the index row of the copy a restore by drop ID
// names, so the restore knows its database and the one target that holds it.
//
// The row is where SchemaBot recorded the copy, as an apply is found in
// applies: its database comes from the apply that quarantined the copy, and
// its target from the server that listed it. Restoring still checks the copy
// against that server's quarantine log, which decides whether it can be
// restored. A row that is not quarantined names a copy that left the target,
// and is refused without asking any target.
func (s *Service) indexedPendingDrop(ctx context.Context, req apitypes.PendingDropRestoreRequest) (*storage.PendingDrop, error) {
	row, err := s.storage.PendingDrops().Get(ctx, req.DropID)
	if err != nil {
		return nil, fmt.Errorf("read the index row of pending drop %s: %w", req.DropID, err)
	}
	if row == nil {
		s.logger.Warn("restore by drop ID refused because the index has no row for the ID",
			"environment", req.Environment, "drop_id", req.DropID)
		return nil, refuseRestore(apitypes.ErrCodeNotFound, http.StatusNotFound,
			"No quarantined table has ID %s in %s. Run 'schemabot pending-drops -d <database> -e %s' to list them.",
			req.DropID, req.Environment, req.Environment)
	}
	database, environment := storage.CanonicalKey(row.Database), storage.CanonicalKey(row.Environment)
	if environment != req.Environment {
		return nil, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s was quarantined in %s, not %s. Restore it with -e %s.", req.DropID, row.Environment, req.Environment, row.Environment)
	}
	if req.Database != "" && database != req.Database {
		return nil, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s holds a table of %s, not %s. Restore it with -d %s, or pass only the drop ID.", req.DropID, row.Database, req.Database, row.Database)
	}
	if err := refuseRestoreOfIndexedState(row); err != nil {
		return nil, err
	}
	return row, nil
}

// refuseRestoreOfIndexedState refuses a row whose copy is no longer in the
// quarantine: it was restored, dropped after its retention, or found gone.
func refuseRestoreOfIndexedState(row *storage.PendingDrop) error {
	source := row.SourceSchema + "." + row.SourceTable
	switch row.State {
	case storage.PendingDropQuarantined:
		return nil
	case storage.PendingDropRestored:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s was already restored to %s%s.", row.DropIdentifier, source, restoredByClause(row))
	case storage.PendingDropDropped:
		return refuseRestore(apitypes.ErrCodeNotFound, http.StatusNotFound,
			"%s was dropped after its retention expired, so %s cannot be restored.", row.DropIdentifier, source)
	case storage.PendingDropMissing:
		return refuseRestore(apitypes.ErrCodeNotFound, http.StatusNotFound,
			"%s is no longer in the quarantine of %s, so it cannot be restored. Run 'schemabot pending-drops -d %s -e %s' to list what is there.",
			row.DropIdentifier, row.Target, row.Database, row.Environment)
	default:
		return fmt.Errorf("pending drop %s has index state %q, which this version does not know", row.DropIdentifier, row.State)
	}
}

// restoredByClause says who restored a copy and when, for messages.
func restoredByClause(row *storage.PendingDrop) string {
	clause := ""
	if row.RestoredBy != "" {
		clause += " by " + row.RestoredBy
	}
	if row.RestoredAt != nil {
		clause += " at " + row.RestoredAt.UTC().Format("2006-01-02 15:04:05 UTC")
	}
	return clause
}

// markPendingDropRestored moves the restored copy's index row to restored. The
// table is already back when this runs, so a failure is logged and the restore
// still succeeds: the sweep then finds the copy gone and marks the row missing.
func (s *Service) markPendingDropRestored(ctx context.Context, req apitypes.PendingDropRestoreRequest, dropID, restoredBy string) {
	attrs := []any{"database", req.Database, "environment", req.Environment, "drop_id", dropID, "restored_by", restoredBy}
	if dropID == "" {
		s.logger.Debug("restored copy has no drop ID, so it has no index row to mark restored", attrs...)
		return
	}
	marked, err := s.storage.PendingDrops().MarkRestored(ctx, dropID, restoredBy)
	if err != nil {
		s.logger.Error("restored the table, but its index row could not be marked restored; the sweep will mark it missing",
			append(attrs, "error", err)...)
		return
	}
	if !marked {
		s.logger.Warn("restored the table, but the index held no quarantined row for its drop ID", attrs...)
		return
	}
	s.logger.Info("marked pending drop restored in the index", attrs...)
}
