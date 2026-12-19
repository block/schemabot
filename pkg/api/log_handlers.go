package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// handleLogs returns apply logs for a database or apply.
// GET /api/logs/{database}?environment=staging&limit=50
// GET /api/logs/{database}?apply_id=apply_abc123&limit=50
// GET /api/logs/{database}?apply_id=apply_abc123&target=shop-002
// GET /api/logs/{database}?apply_id=apply_abc123&target=shop-002&shard=-80
func (s *Service) handleLogs(w http.ResponseWriter, r *http.Request) {
	database := storage.CanonicalKey(r.PathValue("database"))
	environment := storage.CanonicalKey(r.URL.Query().Get("environment"))
	applyID := r.URL.Query().Get("apply_id")
	limitStr := r.URL.Query().Get("limit")
	deployment := storage.CanonicalKey(r.URL.Query().Get("deployment"))
	scope := logScope{target: r.URL.Query().Get("target"), shard: r.URL.Query().Get("shard")}

	if database == "" {
		s.writeError(w, http.StatusBadRequest, "database is required")
		return
	}

	s.handleLogsCommon(w, r, database, environment, applyID, deployment, scope, limitStr)
}

// handleLogsWithoutDatabase returns apply logs for a specific apply ID.
// GET /api/logs?apply_id=apply_abc123&limit=50
func (s *Service) handleLogsWithoutDatabase(w http.ResponseWriter, r *http.Request) {
	applyID := r.URL.Query().Get("apply_id")
	limitStr := r.URL.Query().Get("limit")
	deployment := storage.CanonicalKey(r.URL.Query().Get("deployment"))
	scope := logScope{target: r.URL.Query().Get("target"), shard: r.URL.Query().Get("shard")}

	if applyID == "" {
		s.writeError(w, http.StatusBadRequest, "apply_id is required")
		return
	}

	s.handleLogsCommon(w, r, "", "", applyID, deployment, scope, limitStr)
}

// handleLogsCommon is the shared implementation for log handlers.
func (s *Service) handleLogsCommon(w http.ResponseWriter, r *http.Request, database, environment, applyID, deployment string, scope logScope, limitStr string) {

	limit := 50
	if limitStr != "" {
		// A number past the integer range parses to the range's edge with
		// ErrRange, so an overflowing window narrows to the maximum below like
		// any other oversized one.
		if l, err := strconv.Atoi(limitStr); (err == nil || errors.Is(err, strconv.ErrRange)) && l > 0 {
			limit = l
		}
	}
	if limit > maxLogWindow {
		s.logger.Debug("narrowing the requested log window to the most one read returns",
			"apply_id", applyID, "database", database, "environment", environment, "deployment", deployment,
			"requested_limit", limit, "window", maxLogWindow)
		limit = maxLogWindow
	}
	if deployment != "" && applyID == "" {
		s.writeError(w, http.StatusBadRequest, "deployment requires an explicit apply_id")
		return
	}

	var apply *storage.Apply

	if applyID != "" {
		// Get specific apply by ID
		var err error
		apply, err = s.storage.Applies().GetByApplyIdentifier(r.Context(), applyID)
		if err != nil {
			s.logger.Error("failed to get apply", "apply_id", applyID, "error", err)
			s.writeError(w, http.StatusInternalServerError, "failed to get apply")
			return
		}
		if apply == nil {
			s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeNotFound,
				fmt.Sprintf("no schema change found for apply %q on this server", applyID))
			return
		}
		if database != "" && storage.CanonicalKey(apply.Database) != database {
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest,
				fmt.Sprintf("apply %s belongs to database %s, not %s. Ask for its logs without a database, or with database %s",
					apply.ApplyIdentifier, apply.Database, database, apply.Database))
			return
		}
	} else {
		// Get the most recent apply for this database/environment
		if environment == "" {
			s.writeError(w, http.StatusBadRequest, "environment or apply_id is required")
			return
		}

		var err error
		apply, err = s.storage.Applies().GetLatestByDatabase(r.Context(), database, "", environment)
		if err != nil {
			s.logger.Error("failed to get latest apply", "database", database, "environment", environment, "error", err)
			s.writeError(w, http.StatusInternalServerError, "failed to get applies")
			return
		}

		if apply == nil {
			if database != "" {
				if unknown := s.unknownApplyScope(r.Context(), database, environment); unknown != "" {
					s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeNotFound, unknown)
					return
				}
			}
			s.logger.Debug("no applies for database; returning no logs", "database", database, "environment", environment)
			s.writeJSON(w, http.StatusOK, withLogScope(map[string]any{
				"logs": []any{},
			}, scope))
			return
		}
	}
	if deployment != "" {
		s.handleDeploymentLogs(w, r, apply, deployment, scope, limit)
		return
	}

	var operationIDs []int64
	if !scope.wholeApply() {
		ops, err := s.storage.ApplyOperations().ListByApply(r.Context(), apply.ID)
		if err != nil {
			s.logger.Error("failed to list apply operations for scoped logs",
				append(apply.LogAttrs(), "target", scope.target, "shard", scope.shard, "error", err)...)
			s.writeError(w, http.StatusInternalServerError, "failed to list apply operations")
			return
		}
		var refusal string
		operationIDs, refusal = scope.operations(fmt.Sprintf("apply %q", apply.ApplyIdentifier), ops)
		if refusal != "" {
			s.writeError(w, http.StatusBadRequest, refusal)
			return
		}
	}

	logs, err := s.storage.ApplyLogs().List(r.Context(), storage.ApplyLogFilter{
		ApplyID:      apply.ID,
		OperationIDs: operationIDs,
		Limit:        logFetchLimit(limit),
	})
	if err != nil {
		s.logger.Error("failed to get logs", append(apply.LogAttrs(), "error", err)...)
		s.writeError(w, http.StatusInternalServerError, "failed to get logs")
		return
	}
	logs, truncated := clampLogWindow(logs, limit)

	// Convert to response format
	logEntries := make([]map[string]any, len(logs))
	for i, log := range logs {
		entry := map[string]any{
			"id":         log.ID,
			"apply_id":   apply.ApplyIdentifier,
			"level":      log.Level,
			"event_type": log.EventType,
			"message":    log.Message,
			"created_at": log.CreatedAt,
		}
		if log.TaskID != nil {
			entry["task_id"] = *log.TaskID
		}
		if log.OldState != "" {
			entry["old_state"] = log.OldState
		}
		if log.NewState != "" {
			entry["new_state"] = log.NewState
		}
		logEntries[i] = entry
	}

	s.writeJSON(w, http.StatusOK, withLogScope(map[string]any{
		"logs":      logEntries,
		"apply_id":  apply.ApplyIdentifier,
		"truncated": truncated,
	}, scope))
}

// withLogScope echoes the target and shard a read was narrowed to. A server
// that predates scoped reads ignores the parameters and serves the whole log,
// so the echo is how a client tells a scoped read from an unscoped one.
func withLogScope(body map[string]any, scope logScope) map[string]any {
	if scope.target != "" {
		body["target"] = scope.target
	}
	if scope.shard != "" {
		body["shard"] = scope.shard
	}
	return body
}

// maxLogWindow is the most entries one log read returns, from SchemaBot's own
// storage and from each data-plane source alike, so a read costs the server a
// bounded amount whatever limit the caller asks for. The data plane serves at
// most tern.MaxLogsLimit entries per read and silently serves the cap to larger
// requests, which would swallow the over-fetch probe: the probe entry is
// exactly the one clamped away, and a partial window at the cap would read as
// the complete history. The window sits one below that cap so the probe
// survives it. The last entry of a cap-sized window is the price of never
// reporting a partial lifecycle as complete.
const maxLogWindow = tern.MaxLogsLimit - 1

// logFetchLimit is how many entries to read for a requested window of limit
// entries. Reads take one extra entry so a full window can report that older
// entries exist beyond it: an operator triaging an apply needs to know the
// lifecycle they are looking at is partial, not that nothing else happened.
// handleLogsCommon narrows every window to maxLogWindow first, so the extra
// entry also fits under the data plane's per-read cap.
func logFetchLimit(limit int) int {
	return limit + 1
}

// clampLogWindow trims an over-fetched read down to limit and reports whether
// older entries were left behind. Reads are ordered oldest to newest, so the
// entries beyond the window are at the front.
func clampLogWindow[T any](logs []T, limit int) ([]T, bool) {
	if limit <= 0 || len(logs) <= limit {
		return logs, false
	}
	return logs[len(logs)-limit:], true
}

// logScope is the part of an apply a log read covers: one target, one shard of
// a sharded apply, or one shard of one target, since shard names repeat across
// targets. The zero scope is the whole apply.
type logScope struct {
	target string
	shard  string
}

func (sc logScope) wholeApply() bool {
	return sc.target == "" && sc.shard == ""
}

// operations returns the ApplyLogFilter.OperationIDs of a read of this scope
// over ops. When the scope covers none of them, it returns instead a refusal
// naming the targets or shards the operations do run on, so a mistyped name can
// be corrected from the error alone; where names whose operations ops belong
// to, such as `apply "apply-a"`.
func (sc logScope) operations(where string, ops []*storage.ApplyOperation) ([]int64, string) {
	var operationIDs []int64
	if sc.target != "" {
		onTarget := storage.OperationsOnTarget(ops, sc.target)
		if len(onTarget) == 0 {
			return nil, targetNotInApplyMessage(where, ops, sc.target)
		}
		operationIDs = storage.LogOperationsOnTarget(onTarget, sc.target)
		ops = onTarget
		where = fmt.Sprintf("target %q of %s", sc.target, where)
	}
	if sc.shard == "" {
		return operationIDs, ""
	}
	if operationIDs = storage.LogOperationsOnShard(ops, sc.shard); len(operationIDs) > 0 {
		return operationIDs, ""
	}
	shards := storage.DistinctOperationShards(ops)
	if len(shards) == 0 {
		return nil, fmt.Sprintf("%s runs no per-shard operations. Omit shard", where)
	}
	return nil, fmt.Sprintf("shard %q has no operations in %s. Its shards are %s", sc.shard, where, strings.Join(shards, ", "))
}

// targetNotInApplyMessage names the targets ops do run on, so a mistyped
// target can be corrected from the error alone. where names the part of the
// apply ops belong to, such as `apply "apply-a"`.
func targetNotInApplyMessage(where string, ops []*storage.ApplyOperation, target string) string {
	targets := storage.DistinctOperationTargets(ops)
	if len(targets) == 0 {
		return fmt.Sprintf("%s has no per-target operations. Omit target", where)
	}
	return fmt.Sprintf("target %q has no operations in %s. Its targets are %s", target, where, strings.Join(targets, ", "))
}

type deploymentLogFetch struct {
	target     string
	externalID string
	operations []*apitypes.LogOperationProvenance
}

// deploymentLogFetches groups one deployment's operations of an apply into the
// distinct data-plane reads they need: one per (target, data-plane apply id)
// pair, since a deployment can drive several targets and each read is scoped
// to one remote apply on one target. It also returns the operations that carry
// no data-plane apply id — those have not been dispatched yet, so their logs
// live in control-plane storage rather than behind this fan-out, and the
// caller logs them rather than the shared grouping guessing at the wording.
//
// Callers must have proven the deployment remote before calling: on a locally
// driven operation the recorded id is engine resume state, not an apply id
// (see storage.ApplyOperation.RemoteApplyID).
func deploymentLogFetches(apply *storage.Apply, ops []*storage.ApplyOperation, deployment string) (map[string]*deploymentLogFetch, []*storage.ApplyOperation) {
	fetches := make(map[string]*deploymentLogFetch)
	var undispatched []*storage.ApplyOperation
	for _, op := range ops {
		if op.Deployment != deployment {
			continue
		}
		externalID := op.RemoteApplyID()
		if externalID == "" && len(ops) == 1 {
			externalID = apply.ExternalID
		}
		if externalID == "" {
			undispatched = append(undispatched, op)
			continue
		}
		key := op.Target + "\x00" + externalID
		fetch := fetches[key]
		if fetch == nil {
			fetch = &deploymentLogFetch{target: op.Target, externalID: externalID}
			fetches[key] = fetch
		}
		fetch.operations = append(fetch.operations, &apitypes.LogOperationProvenance{OperationKey: op.OperationKey, Target: op.Target, OperationKind: op.OperationKind})
	}
	return fetches, undispatched
}

// fetchesOnTarget keeps the reads and undispatched operations of one target,
// so a deployment read scoped to that target fetches only its sources.
func fetchesOnTarget(fetches map[string]*deploymentLogFetch, undispatched []*storage.ApplyOperation, target string) (map[string]*deploymentLogFetch, []*storage.ApplyOperation) {
	kept := make(map[string]*deploymentLogFetch, len(fetches))
	for key, fetch := range fetches {
		if fetch.target == target {
			kept[key] = fetch
		}
	}
	var keptUndispatched []*storage.ApplyOperation
	for _, op := range undispatched {
		if op.Target == target {
			keptUndispatched = append(keptUndispatched, op)
		}
	}
	return kept, keptUndispatched
}

// fetchesOnShard keeps the reads and undispatched operations of one shard, and
// within each kept read only the operations keyed to it, so a deployment read
// scoped to that shard fetches only its sources and credits only its
// operations.
func fetchesOnShard(fetches map[string]*deploymentLogFetch, undispatched []*storage.ApplyOperation, shard string) (map[string]*deploymentLogFetch, []*storage.ApplyOperation) {
	kept := make(map[string]*deploymentLogFetch, len(fetches))
	for key, fetch := range fetches {
		var onShard []*apitypes.LogOperationProvenance
		for _, op := range fetch.operations {
			if opShard, ok := storage.OperationShard(op.OperationKind, op.OperationKey, op.Target); ok && opShard == shard {
				onShard = append(onShard, op)
			}
		}
		if len(onShard) > 0 {
			kept[key] = &deploymentLogFetch{target: fetch.target, externalID: fetch.externalID, operations: onShard}
		}
	}
	var keptUndispatched []*storage.ApplyOperation
	for _, op := range undispatched {
		if opShard, ok := storage.OperationShard(op.OperationKind, op.OperationKey, op.Target); ok && opShard == shard {
			keptUndispatched = append(keptUndispatched, op)
		}
	}
	return kept, keptUndispatched
}

// sortedFetchKeys orders the grouped reads deterministically, so a fan-out
// across several targets renders in the same order on every read.
func sortedFetchKeys(fetches map[string]*deploymentLogFetch) []string {
	keys := make([]string, 0, len(fetches))
	for key := range fetches {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (s *Service) handleDeploymentLogs(w http.ResponseWriter, r *http.Request, apply *storage.Apply, deployment string, scope logScope, limit int) {
	ops, err := s.storage.ApplyOperations().ListByApply(r.Context(), apply.ID)
	if err != nil {
		s.logger.Error("failed to list apply operations for data-plane logs",
			append(apply.LogAttrs(),
				"operation", deploymentLogsOperation, "operation_deployment", deployment, "error", err)...)
		s.writeError(w, http.StatusInternalServerError, "failed to list apply operations")
		return
	}
	matched := false
	for _, op := range ops {
		if op.Deployment == deployment {
			matched = true
			break
		}
	}
	if !matched {
		s.writeError(w, http.StatusBadRequest, fmt.Sprintf("deployment %q has no operations for apply %q", deployment, apply.ApplyIdentifier))
		return
	}
	client, err := s.TernClient(deployment, apply.Environment)
	if err != nil {
		s.logger.Error("failed to resolve deployment for data-plane logs",
			append(apply.LogAttrs(),
				"operation", deploymentLogsOperation, "operation_deployment", deployment, "error", err)...)
		s.writeError(w, http.StatusBadRequest, fmt.Sprintf("cannot resolve deployment %q. Check server logs", deployment))
		return
	}
	if !client.IsRemote() {
		s.writeError(w, http.StatusBadRequest, fmt.Sprintf("deployment %q is local-only. Omit --deployment to read control-plane logs", deployment))
		return
	}
	fetches, undispatched := deploymentLogFetches(apply, ops, deployment)
	if !scope.wholeApply() {
		onDeployment := make([]*storage.ApplyOperation, 0, len(ops))
		for _, op := range ops {
			if op.Deployment == deployment {
				onDeployment = append(onDeployment, op)
			}
		}
		if _, refusal := scope.operations(fmt.Sprintf("deployment %q of apply %q", deployment, apply.ApplyIdentifier), onDeployment); refusal != "" {
			s.writeError(w, http.StatusBadRequest, refusal)
			return
		}
		// Narrow after grouping, not before: grouping reads the apply's own
		// remote id when the apply has a single operation, and dropping the
		// other targets' operations first would fake that case.
		if scope.target != "" {
			fetches, undispatched = fetchesOnTarget(fetches, undispatched, scope.target)
		}
		if scope.shard != "" {
			fetches, undispatched = fetchesOnShard(fetches, undispatched, scope.shard)
		}
	}
	for _, op := range undispatched {
		// An operation without a remote apply id has not been dispatched to
		// the data plane; its logs live in control-plane storage, not behind
		// this fan-out.
		s.logger.Debug("skipping operation without a remote apply id for data-plane logs",
			append(apply.LogAttrs(),
				"operation", deploymentLogsOperation, "operation_deployment", deployment, "operation_key", op.OperationKey, "target", op.Target)...)
	}
	if len(fetches) == 0 {
		s.writeError(w, http.StatusBadRequest, fmt.Sprintf("deployment %q has no remote operation logs. Omit --deployment to read control-plane logs", deployment))
		return
	}
	result := &apitypes.DeploymentLogsResponse{ApplyID: apply.ApplyIdentifier, Deployment: deployment, Target: scope.target, Shard: scope.shard, Sources: []*apitypes.DeploymentLogSource{}, Errors: []*apitypes.DeploymentLogError{}}
	keys := sortedFetchKeys(fetches)
	// limit is at most maxLogWindow, so the over-fetch probe fits under the
	// data plane's per-read cap.
	requestLimit := int32(logFetchLimit(limit))
	for _, key := range keys {
		fetch := fetches[key]
		resp, fetchErr := client.Logs(r.Context(), &ternv1.LogsRequest{ApplyId: fetch.externalID, Target: fetch.target, Shard: scope.shard, Database: apply.Database, Type: apply.DatabaseType, Environment: apply.Environment, Limit: requestLimit})
		if fetchErr != nil {
			s.recordDeploymentLogFailure(apply, deploymentLogsOperation, deployment, fetch, fetchErr)
			result.Errors = append(result.Errors, deploymentLogError(fetch, scope, fetchErr))
			continue
		}
		if scope.target != "" && resp.GetTarget() != scope.target {
			// A data plane that predates target reads ignores the target and
			// returns every target's entries, which must not be shown as one
			// target's log.
			s.logger.Warn("data plane did not narrow a log read to the requested target; refusing its entries",
				append(apply.LogAttrs(),
					"operation", deploymentLogsOperation, "operation_deployment", deployment, "target", scope.target, "external_id", fetch.externalID, "echoed_target", resp.GetTarget())...)
			result.Errors = append(result.Errors, deploymentLogTargetUnsupportedError(fetch))
			continue
		}
		if resp.GetShard() != scope.shard {
			// A data plane that predates shard reads ignores the shard and
			// returns every shard's entries, which must not be shown as one
			// shard's log.
			s.logger.Warn("data plane did not narrow a log read to the requested shard; refusing its entries",
				append(apply.LogAttrs(),
					"operation", deploymentLogsOperation, "operation_deployment", deployment, "target", fetch.target, "external_id", fetch.externalID, "shard", scope.shard, "echoed_shard", resp.GetShard())...)
			result.Errors = append(result.Errors, deploymentLogShardUnsupportedError(fetch))
			continue
		}
		remoteLogs, truncated := clampLogWindow(resp.Logs, limit)
		source := &apitypes.DeploymentLogSource{ExternalID: fetch.externalID, Operations: fetch.operations, Logs: []*apitypes.LogEntry{}, Truncated: truncated}
		for _, log := range remoteLogs {
			entry, convertErr := deploymentLogEntry(fetch.externalID, log)
			if convertErr != nil {
				s.recordDeploymentLogFailure(apply, deploymentLogsOperation, deployment, fetch, convertErr)
				result.Errors = append(result.Errors, deploymentLogRecordError(fetch))
				source = nil
				break
			}
			source.Logs = append(source.Logs, entry)
		}
		if source != nil {
			result.Sources = append(result.Sources, source)
		}
	}
	s.writeJSON(w, http.StatusOK, result)
}

func deploymentLogEntry(applyID string, log *ternv1.ApplyLog) (*apitypes.LogEntry, error) {
	createdAt, err := time.Parse(time.RFC3339Nano, log.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("parse remote log created_at: %w", err)
	}
	var metadata json.RawMessage
	if len(log.MetadataJson) > 0 {
		if !json.Valid(log.MetadataJson) {
			return nil, fmt.Errorf("remote log metadata is not valid JSON")
		}
		metadata = append(metadata, log.MetadataJson...)
	}
	return &apitypes.LogEntry{ID: log.Id, ApplyID: applyID, TaskID: log.TaskId, Level: log.Level, EventType: log.EventType, Source: log.Source, Message: log.Message, OldState: log.OldState, NewState: log.NewState, Metadata: metadata, CreatedAt: createdAt}, nil
}

// deploymentLogError reports a source whose data-plane read failed. Only a
// transport or storage failure is worth retrying: a data plane that predates
// log reads needs an upgrade, and one that finds nothing to read for the
// requested scope will answer the same way every time.
func deploymentLogError(fetch *deploymentLogFetch, scope logScope, err error) *apitypes.DeploymentLogError {
	result := &apitypes.DeploymentLogError{ExternalID: fetch.externalID, Target: fetch.target, Operations: fetch.operations, Code: apitypes.DeploymentLogCodeReadFailed, Reason: apitypes.DeploymentLogReasonReadFailed, Message: "Data-plane logs could not be read. Check server logs and retry."}
	switch status.Code(err) {
	case codes.Unimplemented:
		result.Code = apitypes.DeploymentLogCodeUnsupported
		result.Reason = apitypes.DeploymentLogReasonUpgradeRequired
		result.Message = "The selected data plane does not support log reads. Upgrade it and retry."
	case codes.NotFound:
		result.Code = apitypes.DeploymentLogCodeNotFound
		result.Reason = apitypes.DeploymentLogReasonNotFound
		result.Message = remoteLogNotFoundMessage(scope)
	}
	return result
}

// remoteLogNotFoundMessage says what an operator can do when the data plane has
// nothing to read. A shard read fails this way when the data plane records no
// operation on that shard, even though the control plane does, so reading
// without the shard is the way to see the source's entries.
func remoteLogNotFoundMessage(scope logScope) string {
	if scope.shard != "" {
		return "The selected data plane records no operation on this shard. Read the log without --shard."
	}
	return "The selected data plane has no log for this apply. Check server logs."
}

// deploymentLogsOperation and engineLogsOperation name the two callers of the
// data-plane log read in a log line's "operation" attribute: an operator
// driving the logs endpoint, and the engine group a failed apply's summary
// comment renders. The read is the same; the triage question is not.
const (
	deploymentLogsOperation = "read_deployment_logs"
	engineLogsOperation     = "read_engine_logs"
)

// deploymentLogTargetUnsupportedError reports a source whose data plane did
// not narrow a target-scoped read, because it predates target reads.
func deploymentLogTargetUnsupportedError(fetch *deploymentLogFetch) *apitypes.DeploymentLogError {
	return &apitypes.DeploymentLogError{ExternalID: fetch.externalID, Target: fetch.target, Operations: fetch.operations, Code: apitypes.DeploymentLogCodeUnsupported, Reason: apitypes.DeploymentLogReasonUpgradeRequired, Message: "The selected data plane does not support reading one target's logs. Upgrade it or omit --target."}
}

// deploymentLogShardUnsupportedError reports a source whose data plane did
// not narrow a shard-scoped read, because it predates shard reads.
func deploymentLogShardUnsupportedError(fetch *deploymentLogFetch) *apitypes.DeploymentLogError {
	return &apitypes.DeploymentLogError{ExternalID: fetch.externalID, Target: fetch.target, Operations: fetch.operations, Code: apitypes.DeploymentLogCodeUnsupported, Reason: apitypes.DeploymentLogReasonUpgradeRequired, Message: "The selected data plane does not support reading one shard's logs. Upgrade it or omit --shard."}
}

// deploymentLogRecordError reports a source whose log records could not be
// decoded. Unlike a transport failure, retrying cannot help — the data plane
// returned records the control plane does not understand.
func deploymentLogRecordError(fetch *deploymentLogFetch) *apitypes.DeploymentLogError {
	return &apitypes.DeploymentLogError{ExternalID: fetch.externalID, Target: fetch.target, Operations: fetch.operations, Code: apitypes.DeploymentLogCodeMalformed, Reason: apitypes.DeploymentLogReasonMalformed, Message: "The data plane returned log records SchemaBot could not decode. Check server logs."}
}

// recordDeploymentLogFailure logs a data-plane read that failed. The caller
// names the operation it was performing: the same read backs the logs endpoint
// an operator drives and the engine group in a failed apply's summary comment,
// and an operator asking why a summary carried no engine lines has to be able
// to filter out the reads someone ran from the CLI.
func (s *Service) recordDeploymentLogFailure(apply *storage.Apply, operation, deployment string, fetch *deploymentLogFetch, err error) {
	attrs := append(apply.LogAttrs(), "operation", operation, "operation_deployment", deployment, "target", fetch.target, "external_id", fetch.externalID, "error", err)
	s.logger.Error("failed to read data-plane logs", attrs...)
}
