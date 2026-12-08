package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/auth"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// pendingDropRestoreHoldTimeout bounds how long a restore holds the apply
// target. Every apply competing for the target waits behind it, and a restore
// is a lookup and a RENAME TABLE.
const pendingDropRestoreHoldTimeout = 30 * time.Second

// pendingDropRestoreRefusal is a restore SchemaBot declined because the copy
// or the database is in a state that makes the rename unsafe. Nothing changed.
type pendingDropRestoreRefusal struct {
	status  int
	code    string
	message string
}

func (r *pendingDropRestoreRefusal) Error() string { return r.message }

func refuseRestore(code string, status int, format string, args ...any) error {
	return &pendingDropRestoreRefusal{status: status, code: code, message: fmt.Sprintf(format, args...)}
}

// handlePendingDropRestore handles POST /api/pending-drops/restore. It renames
// a quarantined table back to the table its quarantine log record names.
func (s *Service) handlePendingDropRestore(w http.ResponseWriter, r *http.Request) {
	var req apitypes.PendingDropRestoreRequest
	if err := decodeStrictJSONBody(r, &req); err != nil {
		s.writeBodyDecodeError(w, err)
		return
	}
	req.Database = storage.CanonicalKey(req.Database)
	req.Environment = storage.CanonicalKey(req.Environment)
	req.Table = strings.TrimSpace(req.Table)
	req.DropID = strings.TrimSpace(req.DropID)
	if message := invalidRestoreRequest(req); message != "" {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, message)
		return
	}
	var indexed *storage.PendingDrop
	if req.DropID != "" {
		row, err := s.indexedPendingDrop(r.Context(), req)
		if err != nil {
			s.writeRestoreError(w, req, err)
			return
		}
		indexed = row
		req.Database = storage.CanonicalKey(row.Database)
	}
	if !s.authorizeDirectWrite(w, r, "restore_pending_drop", req.Database, req.Environment) {
		return
	}

	restoredBy, _ := auth.AuthenticatedSubject(r.Context())
	resp, err := s.restorePendingDrop(r.Context(), req, indexed, restoredBy)
	if err != nil {
		s.writeRestoreError(w, req, err)
		return
	}
	s.writeJSON(w, http.StatusOK, resp)
}

// invalidRestoreRequest says what is wrong with a restore request, or returns
// "" for a valid one. A copy is named by its table or by its drop ID, and only
// a drop ID can find its own database.
func invalidRestoreRequest(req apitypes.PendingDropRestoreRequest) string {
	switch {
	case req.Environment == "":
		return "environment is required"
	case req.Table == "" && req.DropID == "":
		return "name the quarantined table by its drop ID or its table name"
	case req.Table != "" && req.DropID != "":
		return "name the quarantined table by its drop ID or its table name, not both"
	case req.Table != "" && req.Database == "":
		return "database is required to restore by table name; pass the drop ID to restore without it"
	default:
		return ""
	}
}

// restoreSubject names the copy a restore request asks for, for messages.
func restoreSubject(req apitypes.PendingDropRestoreRequest) string {
	if req.DropID != "" {
		return req.DropID
	}
	return req.Table
}

// restoreScope names where a restore request looks, for messages: the
// database's environment, or the environment alone before the database is
// known.
func restoreScope(req apitypes.PendingDropRestoreRequest) string {
	if req.Database == "" {
		return req.Environment
	}
	return req.Database + "/" + req.Environment
}

func (s *Service) writeRestoreError(w http.ResponseWriter, req apitypes.PendingDropRestoreRequest, err error) {
	subject, scope := restoreSubject(req), restoreScope(req)
	attrs := []any{"database", req.Database, "environment", req.Environment, "quarantine_table", req.Table, "drop_id", req.DropID, "error", err}
	if refusal, ok := errors.AsType[*pendingDropRestoreRefusal](err); ok {
		s.logger.Warn("restore pending drop refused", attrs...)
		s.writeErrorCode(w, refusal.status, refusal.code, refusal.message)
		return
	}
	switch {
	case requestedRouteNotConfigured(err):
		s.logger.Warn("restore pending drop rejected for unconfigured database route", attrs...)
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeRouteNotConfigured, s.unconfiguredRouteMessage(err))
	case isRemoteDeploymentUnavailable(err):
		s.logger.Error("restore pending drop failed because the remote deployment is unavailable", attrs...)
		s.writeErrorCode(w, http.StatusServiceUnavailable, apitypes.ErrCodeEngineUnavailable,
			fmt.Sprintf("The deployment for %s is unavailable. Nothing was restored. Try again shortly.", scope))
	case errors.Is(err, tern.ErrPendingDropsUnsupported):
		s.logger.Warn("restore pending drop rejected for a database without the quarantine", attrs...)
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest,
			fmt.Sprintf("Database %s does not quarantine dropped tables, because its engine has no pending drops quarantine. Nothing was restored.", req.Database))
	case errors.Is(err, tern.ErrPendingDropsUnimplemented), errors.Is(err, tern.ErrPendingDropRestoreUnimplemented):
		s.logger.Warn("restore pending drop failed because the data plane predates it", attrs...)
		s.writeError(w, http.StatusNotImplemented,
			fmt.Sprintf("The data plane for %s runs a SchemaBot version that cannot restore pending drops. Upgrade it and try again.", scope))
	default:
		s.logger.Error("restore pending drop failed", attrs...)
		s.writeError(w, http.StatusInternalServerError,
			fmt.Sprintf("Restoring %s for %s failed. See the server logs, then list the quarantine to see whether the table moved.", subject, scope))
	}
}

// restorePendingDrop restores a quarantined table of database's environment.
// A restore by drop ID carries the copy's index row, and only the target the
// row names is searched. The restored copy's index row is marked restored.
//
// It holds the environment's apply target throughout, so no apply is created
// or claimed until it returns, and refuses while any apply of the database in
// the environment is unsettled: a DROP phase that ran again would drop the
// restored table. The copy must be recorded in the quarantine log, and the
// apply the record names must belong to this database and environment, so a
// grant on one database never restores another database's table that shares
// its server.
func (s *Service) restorePendingDrop(ctx context.Context, req apitypes.PendingDropRestoreRequest, indexed *storage.PendingDrop, restoredBy string) (*apitypes.PendingDropRestoreResponse, error) {
	targets, err := s.config.ResolveDatabaseTargets(req.Database, req.Environment)
	if err != nil {
		return nil, fmt.Errorf("resolve targets for %s/%s: %w", req.Database, req.Environment, err)
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("database %s has no targets in %s", req.Database, req.Environment)
	}
	databaseType := targets[0].DatabaseType
	if indexed != nil {
		targets, err = indexedTarget(req, indexed, targets)
		if err != nil {
			return nil, err
		}
	}

	holdCtx, cancel := context.WithTimeout(ctx, pendingDropRestoreHoldTimeout)
	defer cancel()
	var resp *apitypes.PendingDropRestoreResponse
	err = s.storage.Applies().WithTargetHeld(holdCtx, req.Database, databaseType, req.Environment, func(ctx context.Context) error {
		var restoreErr error
		resp, restoreErr = s.restorePendingDropHeld(ctx, req, databaseType, targets)
		return restoreErr
	})
	if err != nil {
		return nil, err
	}
	s.markPendingDropRestored(ctx, req, resp.DropID, restoredBy)
	return resp, nil
}

// indexedTarget returns the one target of the database that the index row
// says holds the copy, or refuses when the config no longer routes the
// database there.
func indexedTarget(req apitypes.PendingDropRestoreRequest, indexed *storage.PendingDrop, targets []routing.ExecutionTarget) ([]routing.ExecutionTarget, error) {
	for _, target := range targets {
		if storage.CanonicalKey(target.Deployment) == storage.CanonicalKey(indexed.Deployment) && target.Target == indexed.Target {
			return []routing.ExecutionTarget{target}, nil
		}
	}
	return nil, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
		"%s is on target %s of deployment %s, which %s/%s no longer routes to, so SchemaBot cannot reach it to restore.",
		indexed.DropIdentifier, indexed.Target, indexed.Deployment, req.Database, req.Environment)
}

func (s *Service) restorePendingDropHeld(ctx context.Context, req apitypes.PendingDropRestoreRequest, databaseType string, targets []routing.ExecutionTarget) (*apitypes.PendingDropRestoreResponse, error) {
	if err := s.refuseRestoreWhileApplyUnsettled(ctx, req, databaseType); err != nil {
		return nil, err
	}

	target, copied, err := s.findPendingDrop(ctx, req, targets)
	if err != nil {
		return nil, err
	}
	if copied.SourceTable == "" {
		return nil, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s has no quarantine log record, so SchemaBot does not know which table it came from and cannot restore it.", copied.Table)
	}
	if err := s.refuseRestoreOfOtherDatabase(ctx, req, copied); err != nil {
		return nil, err
	}
	if copied.Reason == apitypes.PendingDropReasonCancel {
		return nil, refuseRestoreOfCancelledCopy(req, copied)
	}

	client, err := s.ternClientContext(ctx, target.Deployment, req.Environment)
	if err != nil {
		return nil, fmt.Errorf("database %q (%s) deployment %q: %w", req.Database, req.Environment, target.Deployment, err)
	}
	restored, err := tern.RestorePendingDropWith(ctx, client, &ternv1.RestorePendingDropRequest{
		Database:        req.Database,
		Type:            target.DatabaseType,
		Environment:     req.Environment,
		Target:          target.Target,
		Table:           copied.Table,
		SourceSchema:    copied.SourceSchema,
		SourceTable:     copied.SourceTable,
		ApplyIdentifier: copied.ApplyID,
		DropId:          copied.DropID,
	})
	if errors.Is(err, tern.ErrSourceSchemaNotServed) {
		s.logger.Warn("target refused to restore pending drop into a schema it does not serve",
			"database", req.Database, "environment", req.Environment, "deployment", target.Deployment, "target", target.Target,
			"quarantine_table", copied.Table, "source_schema", copied.SourceSchema, "error", err)
		return nil, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusForbidden,
			"%s came from schema %s, which target %s does not serve for %s, so SchemaBot will not restore it there.",
			copied.Table, copied.SourceSchema, target.Target, req.Database)
	}
	if err != nil {
		return nil, fmt.Errorf("restore pending drop %s for %s/%s deployment %q target %q: %w", copied.Table, req.Database, req.Environment, target.Deployment, target.Target, err)
	}
	if refusal := restored.GetRefusal(); refusal != ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_UNSPECIFIED {
		return nil, restoreRefusalError(refusal, req, copied)
	}
	s.logger.Info("restored pending drop",
		"database", req.Database, "environment", req.Environment, "deployment", target.Deployment, "target", target.Target,
		"quarantine_table", copied.Table, "drop_id", copied.DropID, "source_schema", copied.SourceSchema, "source_table", copied.SourceTable,
		"apply_id", copied.ApplyID, "log_record_kept", restored.GetLogRecordKept())
	return &apitypes.PendingDropRestoreResponse{
		Database:      req.Database,
		Environment:   req.Environment,
		Deployment:    target.Deployment,
		Target:        target.Target,
		Table:         copied.Table,
		DropID:        copied.DropID,
		SourceSchema:  copied.SourceSchema,
		SourceTable:   copied.SourceTable,
		ApplyID:       copied.ApplyID,
		LogRecordKept: restored.GetLogRecordKept(),
	}, nil
}

// refuseRestoreWhileApplyUnsettled refuses while an apply of the database in
// the environment can still change it. Terminal is not enough: a stopped apply
// can be started again, and a settled parent's operation can still be running
// and reopen it. It reads under the held target, so no apply is created or
// claimed between the read and the rename.
func (s *Service) refuseRestoreWhileApplyUnsettled(ctx context.Context, req apitypes.PendingDropRestoreRequest, databaseType string) error {
	work, err := s.storage.Applies().UnsettledWorkOnTarget(ctx, req.Database, databaseType, req.Environment)
	if err != nil {
		return fmt.Errorf("read unsettled applies of %s/%s to restore %s: %w", req.Database, req.Environment, restoreSubject(req), err)
	}
	if work == nil {
		return nil
	}
	s.logger.Info("refused to restore pending drop while an apply can still change the database",
		"database", req.Database, "environment", req.Environment, "quarantine_table", req.Table, "drop_id", req.DropID,
		"apply_id", work.ApplyIdentifier, "apply_state", work.ApplyState,
		"operation_deployment", work.OperationDeployment, "operation_state", work.OperationState)
	if work.OperationDeployment != "" {
		return refuseRestore(apitypes.ErrCodeActiveApplyExists, http.StatusConflict,
			"Apply %s is %s, but its work on deployment %s is still %s on %s/%s. A table cannot be restored while an apply can still run, because the apply could drop it again. Wait for that work to finish or cancel the apply, then try again.",
			work.ApplyIdentifier, work.ApplyState, work.OperationDeployment, work.OperationState, req.Database, req.Environment)
	}
	return refuseRestore(apitypes.ErrCodeActiveApplyExists, http.StatusConflict,
		"Apply %s is %s on %s/%s. A table cannot be restored while an apply can still run, because the apply could drop it again. Wait for the apply to finish or cancel it, then try again.",
		work.ApplyIdentifier, work.ApplyState, req.Database, req.Environment)
}

// findPendingDrop lists the quarantine of every target and returns the one copy
// named by the request.
func (s *Service) findPendingDrop(ctx context.Context, req apitypes.PendingDropRestoreRequest, targets []routing.ExecutionTarget) (routing.ExecutionTarget, apitypes.PendingDropCopy, error) {
	var foundTarget routing.ExecutionTarget
	var found apitypes.PendingDropCopy
	matches := 0
	for _, target := range targets {
		listed, err := s.listTargetPendingDrops(ctx, req.Database, req.Environment, target)
		if err != nil {
			return routing.ExecutionTarget{}, apitypes.PendingDropCopy{}, err
		}
		for _, copied := range listed.Copies {
			if restoreRequestNames(req, copied) {
				foundTarget, found = target, copied
				matches++
			}
		}
	}
	switch matches {
	case 0:
		if req.DropID != "" {
			return routing.ExecutionTarget{}, apitypes.PendingDropCopy{}, refuseRestore(apitypes.ErrCodeNotFound, http.StatusNotFound,
				"No quarantined table has ID %s for %s/%s. Run 'schemabot pending-drops -d %s -e %s' to list them.",
				req.DropID, req.Database, req.Environment, req.Database, req.Environment)
		}
		return routing.ExecutionTarget{}, apitypes.PendingDropCopy{}, refuseRestore(apitypes.ErrCodeNotFound, http.StatusNotFound,
			"No quarantined table named %s for %s/%s. Run 'schemabot pending-drops -d %s -e %s' to list them.",
			req.Table, req.Database, req.Environment, req.Database, req.Environment)
	case 1:
		return foundTarget, found, nil
	default:
		return routing.ExecutionTarget{}, apitypes.PendingDropCopy{}, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s is quarantined on %d targets of %s/%s, so SchemaBot cannot tell which copy to restore.",
			restoreSubject(req), matches, req.Database, req.Environment)
	}
}

// restoreRequestNames reports whether the request names the listed copy: by
// its drop ID exactly, or by its table name without regard to case, since
// MySQL may fold table names and the quarantine log matches them that way.
func restoreRequestNames(req apitypes.PendingDropRestoreRequest, copied apitypes.PendingDropCopy) bool {
	if req.DropID != "" {
		return copied.DropID == req.DropID
	}
	return strings.EqualFold(copied.Table, req.Table)
}

// refuseRestoreOfOtherDatabase refuses a copy the request's database did not
// make. The pending drops database belongs to the server, so it can hold the
// copies of every database that shares it. The record names the apply as the
// executing server knows it, which in split mode is the data plane's
// identifier, so it is mapped back the way the sweep maps it.
func (s *Service) refuseRestoreOfOtherDatabase(ctx context.Context, req apitypes.PendingDropRestoreRequest, copied apitypes.PendingDropCopy) error {
	apply, err := s.applyOfQuarantineRecord(ctx, copied.ApplyID)
	if err != nil {
		return fmt.Errorf("find the apply %s that quarantined %s: %w", copied.ApplyID, copied.Table, err)
	}
	if apply == nil {
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s was quarantined by apply %s, which SchemaBot has no record of, so it cannot confirm which database the table belongs to.", copied.Table, copied.ApplyID)
	}
	if storage.CanonicalKey(apply.Database) != req.Database || storage.CanonicalKey(apply.Environment) != req.Environment {
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s was quarantined by apply %s on %s/%s, not %s/%s. Restore it through %s.",
			copied.Table, copied.ApplyID, apply.Database, apply.Environment, req.Database, req.Environment, apply.Database)
	}
	return nil
}

// applyOfQuarantineRecord returns the apply a quarantine log record names, or
// nil when this server has no record of it. The log carries the identifier of
// the apply on the server that executed it: this server's own when it
// executes against the target, and the data plane's when it dispatched the
// apply over Tern, which external_id on the apply or its operation maps back.
func (s *Service) applyOfQuarantineRecord(ctx context.Context, identifier string) (*storage.Apply, error) {
	if identifier == "" {
		return nil, nil
	}
	apply, err := s.storage.Applies().GetByApplyIdentifier(ctx, identifier)
	if err != nil {
		return nil, fmt.Errorf("read apply %s: %w", identifier, err)
	}
	if apply != nil {
		return apply, nil
	}
	local, err := s.storage.ApplyOperations().ApplyIdentifierForRemoteApply(ctx, identifier)
	if err != nil {
		return nil, fmt.Errorf("map remote apply %s: %w", identifier, err)
	}
	if local == "" {
		return nil, nil
	}
	apply, err = s.storage.Applies().GetByApplyIdentifier(ctx, local)
	if err != nil {
		return nil, fmt.Errorf("read apply %s dispatched as remote apply %s: %w", local, identifier, err)
	}
	return apply, nil
}

// restoreRefusalError says why the target refused a restore and what to do.
func restoreRefusalError(refusal ternv1.RestorePendingDropRefusal, req apitypes.PendingDropRestoreRequest, copied apitypes.PendingDropCopy) error {
	source := copied.SourceSchema + "." + copied.SourceTable
	switch refusal {
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_FOUND:
		return refuseRestore(apitypes.ErrCodeNotFound, http.StatusNotFound,
			"%s left the quarantine before it could be restored. The cleaner may have dropped it. List the quarantine to check.", copied.Table)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_RECORDED:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s has no quarantine log record, so SchemaBot does not know which table it came from and cannot restore it.", copied.Table)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_RECORD_CHANGED:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"The quarantine log record of %s changed during the restore. List the quarantine again, then retry.", copied.Table)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_SCHEMA_MISSING:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"Schema %s, which %s came from, no longer exists. Create the schema again, then retry.", copied.SourceSchema, copied.Table)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"Table %s already exists, so %s was not restored. Check whether %s holds rows you need. Then remove %s.sql from the schema repository, apply that change, and retry.", source, copied.Table, source, copied.SourceTable)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_CANCELLED_COPY:
		return refuseRestoreOfCancelledCopy(req, copied)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_CLEANUP_RUNNING:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"The pending drops cleaner is running on %s/%s. Try again in a minute.", req.Database, req.Environment)
	default:
		return fmt.Errorf("restore %s for %s/%s: target refused with unknown reason %s", copied.Table, req.Database, req.Environment, refusal)
	}
}

// refuseRestoreOfCancelledCopy refuses a copy a cancelled schema change left.
// Its source is the change's working table, not a table anyone dropped, so
// there is nothing to put it back as. The control plane refuses on the listed
// reason, and the target refuses again on its own record. Whether the copy is
// ever dropped depends on the cleanup of the deployment that holds it, which
// the listing reports, so the operator is sent there.
func refuseRestoreOfCancelledCopy(req apitypes.PendingDropRestoreRequest, copied apitypes.PendingDropCopy) error {
	return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
		"%s holds the unfinished work of cancelled apply %s, not a dropped table, so there is no table to restore it to. Run 'schemabot pending-drops -d %s -e %s' to see when its retention expires and whether this deployment's cleanup drops it.",
		copied.Table, copied.ApplyID, req.Database, req.Environment)
}
