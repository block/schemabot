package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/proto/ternconv"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

const (
	defaultStatusLimit = 20
	maxStatusLimit     = 1000
	// defaultHistoryLimit is the cap itself, so a client that does not page
	// the history still receives a database's whole history unless it runs
	// past one full page; has_more then tells it there is more to read.
	defaultHistoryLimit = maxStatusLimit
)

// progressEngineUnavailableMessage is what a progress request for an active
// apply answers when its engine's client cannot be built or the engine fails
// the progress read. The cause can carry connection details, so it goes to the
// server log and never to the client. The message does not promise that a
// retry will succeed, because the cause can also be a configuration error that
// only an operator can fix.
const progressEngineUnavailableMessage = "SchemaBot could not read this apply's progress from its schema change engine. " +
	"Retry in a moment. If it keeps failing, whoever runs SchemaBot can find the cause in the server log."

// progressApplyLookupFailedMessage is what a progress request answers when
// SchemaBot cannot read the apply from storage. The storage error can carry
// connection details, so it goes to the server log and never to the client.
func progressApplyLookupFailedMessage(applyID string) string {
	return fmt.Sprintf("progress for apply %s failed: could not read the apply from storage. See server logs, then retry", applyID)
}

// progressTasksReadFailedMessage is what a progress request answers when
// SchemaBot cannot read an apply's tasks from storage. The storage error stays
// in the server log.
func progressTasksReadFailedMessage(applyID string) string {
	return fmt.Sprintf("progress for apply %s failed: could not read its tasks from storage. See server logs, then retry", applyID)
}

// progressDeploymentMissingMessage is what a progress request answers when an
// active apply has no stored deployment to route to. The answer keeps the
// retryable storage_error code it has always carried, so the message names the
// cause and who can fix it without telling the client whether to retry.
func progressDeploymentMissingMessage(applyID string) string {
	return fmt.Sprintf("progress for apply %s is unavailable: SchemaBot has no deployment recorded for it. Whoever runs SchemaBot can find the cause in the server log", applyID)
}

// changeTypeToString converts a proto change type for progress responses.
// Unmapped values stay empty because progress omits unavailable change types.
func changeTypeToString(ct ternv1.ChangeType) string {
	if op, ok := ternconv.ChangeTypeToOp(ct); ok {
		return op
	}
	return ""
}

// deriveErrorCode returns an error code based on apply state
// and error message. Returns empty string when no error code applies.
func deriveErrorCode(applyState, errorMessage string) string {
	if errorMessage == "" {
		return ""
	}
	if state.IsState(applyState, state.Apply.FailedRetryable) {
		return apitypes.ErrCodeEngineErrorRetryable
	}
	if state.IsState(applyState, state.Apply.Failed) {
		return apitypes.ErrCodeEngineError
	}
	return ""
}

// shouldServeProgressFromStorage returns true when storage has the authoritative
// progress state and there is no active Tern work to poll. Resuming is included
// because the apply has been stopped and a start has been requested but the data
// plane has not yet left the stopped state; serving live remote progress in that
// window would surface the stopped state to operators who already asked to start.
func shouldServeProgressFromStorage(applyState string) bool {
	return state.IsTerminalApplyState(applyState) ||
		state.IsState(applyState, state.Apply.FailedRetryable) ||
		state.IsState(applyState, state.Apply.Resuming)
}

// A remote apply may be accepted into control-plane storage before an operator
// driver dispatches it and stores the data-plane ID. During that handoff window,
// progress must use local storage instead of asking the data plane about a
// control-plane apply identifier it cannot know.
func shouldServeRemoteProgressFromStorage(apply *storage.Apply, client tern.Client) bool {
	if apply == nil {
		return false
	}
	if client == nil || !client.IsRemote() {
		return false
	}
	return apply.ExternalID == ""
}

// queuedRemoteProgressApply returns the user-visible apply state while a gRPC
// apply is claimed by an operator driver but has not been accepted by the
// remote data plane yet. The storage row is already running for recovery
// purposes, but operators should still see pending until external_id exists.
func queuedRemoteProgressApply(apply *storage.Apply) *storage.Apply {
	if apply == nil {
		return nil
	}
	queued := *apply
	if state.IsState(queued.State, state.Apply.Running) {
		queued.State = state.Apply.Pending
	}
	return &queued
}

// engineName converts a protobuf Engine enum to a display-friendly name.
func engineName(e ternv1.Engine) string {
	switch e {
	case ternv1.Engine_ENGINE_SPIRIT:
		return "Spirit"
	case ternv1.Engine_ENGINE_PLANETSCALE:
		return "PlanetScale"
	case ternv1.Engine_ENGINE_STRATA:
		return "Strata"
	case ternv1.Engine_ENGINE_POSTGRES:
		return "PostgreSQL"
	default:
		return "Unknown"
	}
}

// applyHasMultipleOperations reports whether an apply fanned out to more than
// one deployment operation. A multi-operation apply has no single data-plane
// apply id — each operation carries its own — and its aggregate state is
// derived by the operator from the operation rows, so apply-scoped routing to a
// single primary remote id (progress, immediate control) must be avoided.
func (s *Service) applyHasMultipleOperations(ctx context.Context, apply *storage.Apply) (bool, error) {
	if apply == nil {
		return false, fmt.Errorf("apply is required")
	}
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return false, fmt.Errorf("list apply operations for apply %d (%s): %w", apply.ID, apply.ApplyIdentifier, err)
	}
	return len(ops) > 1, nil
}

func storedDeploymentForApply(apply *storage.Apply) (string, error) {
	if apply == nil {
		return "", fmt.Errorf("apply is required")
	}
	if apply.Deployment == "" {
		return "", fmt.Errorf("apply %q is missing stored deployment metadata", apply.ApplyIdentifier)
	}
	return apply.Deployment, nil
}

// deploymentForDatabaseEnvironment resolves the Tern deployment that owns a
// database/environment. The apply's stored deployment is authoritative for
// existing work because it records the route used when the apply started.
func (s *Service) deploymentForDatabaseEnvironment(database, deployment, environment string) (string, error) {
	if deployment != "" {
		return deployment, nil
	}
	resolved, err := s.config.ResolvePrimaryDatabaseTarget(database, environment)
	if err != nil {
		return "", err
	}
	return resolved.Deployment, nil
}

// progressResponseFromProto converts a protobuf ProgressResponse to an HTTP ProgressResponse.
func progressResponseFromProto(resp *ternv1.ProgressResponse) *apitypes.ProgressResponse {
	progressState := tern.ProtoStateToStorage(resp.State)
	httpResp := &apitypes.ProgressResponse{
		State:        progressState,
		Engine:       engineName(resp.Engine),
		ApplyID:      resp.ApplyId,
		StartedAt:    resp.StartedAt,
		CompletedAt:  resp.CompletedAt,
		ErrorCode:    deriveErrorCode(progressState, resp.ErrorMessage),
		ErrorMessage: resp.ErrorMessage,
		Summary:      resp.Summary,
	}

	for _, t := range resp.Tables {
		tpr := &apitypes.TableProgressResponse{
			TableName:           t.TableName,
			Keyspace:            t.Namespace,
			ChangeType:          changeTypeToString(t.ChangeType),
			DDL:                 t.Ddl,
			Status:              t.Status,
			RowsCopied:          t.RowsCopied,
			RowsTotal:           t.RowsTotal,
			EstimatedBytes:      t.EstimatedBytes,
			EstimatedRows:       t.EstimatedRows,
			PercentComplete:     t.PercentComplete,
			ETASeconds:          t.EtaSeconds,
			ChecksumRowsChecked: t.ChecksumRowsChecked,
			ChecksumRowsTotal:   t.ChecksumRowsTotal,
			Throttled:           t.Throttled,
			ThrottleReason:      t.ThrottleReason,
			IsInstant:           t.IsInstant,
			ConstraintsRemoved:  t.ConstraintsRemoved,
			ProgressDetail:      t.ProgressDetail,
			TaskID:              t.TaskId,
		}
		for _, sh := range t.Shards {
			var pct int32
			if sh.RowsTotal > 0 {
				pct = int32(sh.RowsCopied * 100 / sh.RowsTotal)
			}
			tpr.Shards = append(tpr.Shards, &apitypes.ShardProgressResponse{
				Shard:           sh.Shard,
				Status:          state.NormalizeShardStatus(sh.Status),
				RowsCopied:      sh.RowsCopied,
				RowsTotal:       sh.RowsTotal,
				ETASeconds:      sh.EtaSeconds,
				PercentComplete: pct,
				CutoverAttempts: sh.CutoverAttempts,
				// The data plane reports one statement per table, which
				// every shard it lists runs.
				CopiesNoRows: !presentation.ChangeCopiesRows(tpr.ChangeType, tpr.IsInstant),
			})
		}
		httpResp.Tables = append(httpResp.Tables, tpr)
	}

	// Carry the engine's display metadata (branch_name, deploy_request_url,
	// is_instant, deferred_deploy) from the progress projection to the response.
	if len(resp.Metadata) > 0 {
		httpResp.Metadata = make(map[string]string, len(resp.Metadata))
		maps.Copy(httpResp.Metadata, resp.Metadata)
	}

	return httpResp
}

func progressOperationResponseFromStorage(op *storage.ApplyOperation) *apitypes.ProgressOperationResponse {
	resp := &apitypes.ProgressOperationResponse{
		Deployment:          op.Deployment,
		OperationKey:        op.OperationKey,
		ExternalID:          op.ExternalID,
		ExternalOperationID: op.ExternalOperationID,
		OperationKind:       op.OperationKind,
		Target:              op.Target,
		State:               op.State,
		CutoverPolicy:       op.CutoverPolicy,
		OnFailure:           op.OnFailure,
		ErrorCode:           deriveErrorCode(op.State, op.ErrorMessage),
		ErrorMessage:        op.ErrorMessage,
		AlreadyConverged:    op.AlreadyConverged,
		RolloutStep:         op.RolloutStep,
	}
	metadata, err := op.ParseProgressMetadata()
	if err != nil {
		slog.Warn("progress response will omit the operation's progress metadata: failed to decode it",
			append(op.LogAttrs(), "error", err)...)
	} else if len(metadata) > 0 {
		resp.Metadata = metadata
	}
	if op.StartedAt != nil {
		resp.StartedAt = op.StartedAt.Format(time.RFC3339)
	}
	if op.CompletedAt != nil {
		resp.CompletedAt = op.CompletedAt.Format(time.RFC3339)
	}
	return resp
}

func (s *Service) progressOperationsForApply(ctx context.Context, apply *storage.Apply) ([]*apitypes.ProgressOperationResponse, map[int64]*storage.ApplyOperation, []*storage.ApplyOperation, error) {
	if apply == nil {
		return nil, nil, nil, fmt.Errorf("apply is required")
	}
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("list apply operations for apply %d (%s): %w", apply.ID, apply.ApplyIdentifier, err)
	}
	responses, operationByID := ProgressOperationsFromRows(ops)
	return responses, operationByID, ops, nil
}

// resolveReleaseLatch best-effort reports whether a paused rollout has been
// released open, for progress enrichment. Release state is observability, not
// an apply safety gate, so a latch read failure is logged and treated as
// unreleased (fail-closed) rather than failing the progress response.
func (s *Service) resolveReleaseLatch(ctx context.Context, apply *storage.Apply, ops []*storage.ApplyOperation) bool {
	released, err := storage.ReleaseLatched(ctx, s.storage, apply.ID, ops)
	if err != nil {
		s.logger.Warn("progress response will treat rollout as unreleased: failed to load release latch",
			append(apply.LogAttrs(),
				"error", err)...)
		return false
	}
	return released
}

// ProgressOperationsFromRows projects already-fetched operation rows into the
// API response shape and an index of the rows by id. Keeping the
// transformation separate from the storage read lets a single ListByApply
// result feed both multi-operation detection and per-member enrichment on the
// polled progress path. The index carries the whole row rather than the
// deployment alone, because a deployment can address several targets, and a
// target can run several operations, so a task attributed to the deployment
// would not say which of them ran it.
func ProgressOperationsFromRows(ops []*storage.ApplyOperation) ([]*apitypes.ProgressOperationResponse, map[int64]*storage.ApplyOperation) {
	responses := make([]*apitypes.ProgressOperationResponse, 0, len(ops))
	operationByID := make(map[int64]*storage.ApplyOperation, len(ops))
	for _, op := range ops {
		responses = append(responses, progressOperationResponseFromStorage(op))
		operationByID[op.ID] = op
	}
	setProgressEndedBy(responses, ops)
	return responses, operationByID
}

// setProgressOperationErrors gives each operation entry the reason it failed
// for as every surface reads it (storage.ApplyOperation.FailureMessage): a row
// with no error of its own takes its first task's, so the CLI names the reason
// the PR comment names instead of reading "no reason recorded" (UX-9).
// responses is index-parallel to ops.
func setProgressOperationErrors(responses []*apitypes.ProgressOperationResponse, ops []*storage.ApplyOperation, tasks []*storage.Task) {
	if len(responses) != len(ops) {
		slog.Warn("progress response keeps each operation's own error: operation entries do not line up with their rows",
			"responses", len(responses), "operations", len(ops))
		return
	}
	tasksByOp := storage.TasksByOperation(tasks)
	for i, op := range ops {
		if op.ErrorMessage != "" {
			continue
		}
		msg := op.FailureMessage(tasksByOp[op.ID])
		if msg == "" {
			continue
		}
		responses[i].ErrorMessage = msg
		responses[i].ErrorCode = deriveErrorCode(op.State, msg)
	}
}

// setProgressEndedBy names, on each response whose row was failed for
// another row of the apply (ended_by_operation_id), that row by deployment
// and operation key. responses is index-parallel to ops. A row the apply no
// longer lists is not named, so the client reads the operation as stopped at
// the cutover without placing the row that ended.
func setProgressEndedBy(responses []*apitypes.ProgressOperationResponse, ops []*storage.ApplyOperation) {
	byID := make(map[int64]*storage.ApplyOperation, len(ops))
	for _, op := range ops {
		byID[op.ID] = op
	}
	for i, op := range ops {
		if op.EndedByOperationID == 0 {
			continue
		}
		ended, ok := byID[op.EndedByOperationID]
		if !ok {
			slog.Warn("progress response names no operation for a row failed for another: the ended operation is not listed",
				append(op.LogAttrs(), "ended_by_operation_id", op.EndedByOperationID)...)
			responses[i].EndedBy = &apitypes.ProgressOperationRef{}
			continue
		}
		responses[i].EndedBy = &apitypes.ProgressOperationRef{Deployment: ended.Deployment, OperationKey: ended.OperationKey}
	}
}

// storedProgressOperations is every projection the storage-served progress
// response needs from an apply's operation rows.
type storedProgressOperations struct {
	// responses are the API operation entries.
	responses []*apitypes.ProgressOperationResponse
	// operationByID indexes the operation rows by id, for attributing each
	// task to the operation that runs it.
	operationByID map[int64]*storage.ApplyOperation
	// rows are the raw operation rows, for the stored engine metadata overlay.
	rows []*storage.ApplyOperation
	// released is the rollout's release latch.
	released bool
	// listed is false when the rows could not be read, so the fields above say
	// nothing about which operations the apply has.
	listed bool
}

// bestEffortProgressOperations loads the apply's operation rows once and
// returns every projection the storage-served progress response needs from
// them, or none, with listed false, when they cannot be read.
func (s *Service) bestEffortProgressOperations(ctx context.Context, apply *storage.Apply) storedProgressOperations {
	if apply == nil {
		s.logger.Warn("progress response will omit per-deployment operations: apply is nil")
		return storedProgressOperations{}
	}
	operations, operationByID, ops, err := s.progressOperationsForApply(ctx, apply)
	if err != nil {
		// Operation rows are observability enrichment, not an apply safety gate.
		// Serve progress without the enrichment and log the storage uncertainty.
		s.logger.Warn("progress response will omit per-deployment operations and serve each task row as stored",
			append(apply.LogAttrs(),
				"error", err)...)
		return storedProgressOperations{}
	}
	return storedProgressOperations{
		responses:     operations,
		operationByID: operationByID,
		rows:          ops,
		released:      s.resolveReleaseLatch(ctx, apply, ops),
		listed:        true,
	}
}

// isMultiOperationApply reports whether an apply is made of more than one
// operation: more than one is attached, or its generation manifest declares
// more than one, of which some are still to attach one dispatch at a time.
func isMultiOperationApply(apply *storage.Apply, ops []*storage.ApplyOperation) bool {
	return len(ops) > 1 || len(apply.ExpectedOperationKeys) > 1
}

// handleProgressByApplyID handles GET /api/progress/apply/{apply_id} requests.
// Returns progress for a specific apply by its external identifier.
func (s *Service) handleProgressByApplyID(w http.ResponseWriter, r *http.Request) {
	applyID := r.PathValue("apply_id")
	if applyID == "" {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply_id is required")
		return
	}

	s.logger.Info("progress by apply-id", "apply_id", applyID)

	// Look up the apply by its external identifier
	apply, err := s.storage.Applies().GetByApplyIdentifier(r.Context(), applyID)
	if err != nil {
		s.logger.Error("failed to get apply", "apply_id", applyID, "error", err)
		s.writeErrorCode(w, http.StatusInternalServerError, apitypes.ErrCodeStorageError, progressApplyLookupFailedMessage(applyID))
		return
	}
	if apply == nil {
		s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeNotFound, applyNotFoundMessage(applyID))
		return
	}

	if shouldServeProgressFromStorage(apply.State) {
		httpResp, err := s.progressFromLocalStorage(r.Context(), apply)
		if err != nil {
			s.logger.Error("failed to read apply progress from storage",
				append(apply.LogAttrs(),
					"error", err)...)
			s.writeErrorCode(w, http.StatusInternalServerError, apitypes.ErrCodeStorageError, progressTasksReadFailedMessage(applyID))
			return
		}
		s.writeJSON(w, http.StatusOK, httpResp)
		return
	}

	// List the operation rows once: the result drives both multi-operation
	// detection here and the per-deployment enrichment on the single-deployment
	// path below, so a polled progress read hits apply_operations a single time.
	ops, opsErr := s.storage.ApplyOperations().ListByApply(r.Context(), apply.ID)
	if opsErr != nil {
		path := "the single-deployment path"
		if isMultiOperationApply(apply, nil) {
			path = "storage, as its generation manifest declares several operations"
		}
		s.logger.Warn("failed to list apply operations; serving progress from "+path,
			append(apply.LogAttrs(),
				"error", opsErr)...)
	}

	// A multi-operation apply has no single remote data-plane id — each
	// operation carries its own — and its aggregate state is derived by the
	// operator from the operation rows. Serve it from storage so operators see
	// the real aggregate state and the per-deployment breakdown, not a
	// single-deployment remote view keyed on a parent id that does not exist
	// (which would also rewrite a running aggregate to pending). When the
	// operation rows cannot be listed, the generation manifest alone still says
	// whether the apply declares several operations; only an apply without one
	// falls back to the single-deployment path, which describes one operation.
	if isMultiOperationApply(apply, ops) {
		httpResp, err := s.progressFromLocalStorage(r.Context(), apply)
		if err != nil {
			s.logger.Warn("failed to read multi-operation apply progress from storage; falling back to the single-deployment path",
				append(apply.LogAttrs(),
					"error", err)...)
		} else {
			s.writeJSON(w, http.StatusOK, httpResp)
			return
		}
	}

	// Active apply — use the deployment stored on the apply record.
	deployment, err := storedDeploymentForApply(apply)
	if err != nil {
		s.logger.Error("active apply is missing stored deployment metadata",
			append(apply.LogAttrs(),
				"error", err)...)
		s.writeErrorCode(w, http.StatusInternalServerError, apitypes.ErrCodeStorageError, progressDeploymentMissingMessage(applyID))
		return
	}
	s.logger.Debug("progress by apply-id: resolving client", apply.LogAttrs()...)

	client, err := s.TernClient(deployment, apply.Environment)
	if err != nil {
		if errors.Is(err, errTernDeploymentNotConfigured) {
			s.logger.Error("no tern client for active apply — server is misconfigured",
				append(apply.LogAttrs(),
					"error", err)...)
			s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeDeploymentNotFound,
				fmt.Sprintf("no tern client configured for database %q (deployment=%q, environment=%q) — add this database to the server config", apply.Database, deployment, apply.Environment))
			return
		}
		s.logger.Error("tern client for active apply could not be built; progress is unavailable",
			append(apply.LogAttrs(),
				"error", err)...)
		s.writeErrorCode(w, http.StatusServiceUnavailable, apitypes.ErrCodeEngineUnavailable, progressEngineUnavailableMessage)
		return
	}
	s.logger.Debug("progress by apply-id: got client",
		append(apply.LogAttrs(),
			"is_remote", client.IsRemote())...)

	if shouldServeRemoteProgressFromStorage(apply, client) {
		httpResp, err := s.progressFromLocalStorage(r.Context(), queuedRemoteProgressApply(apply))
		if err != nil {
			s.logger.Error("failed to read queued remote apply progress from storage",
				append(apply.LogAttrs(),
					"error", err)...)
			s.writeErrorCode(w, http.StatusInternalServerError, apitypes.ErrCodeStorageError, progressTasksReadFailedMessage(applyID))
			return
		}
		s.writeJSON(w, http.StatusOK, httpResp)
		return
	}

	resp, err := client.Progress(r.Context(), &ternv1.ProgressRequest{
		ApplyId:     ternApplyIDForStoredApply(apply),
		Environment: apply.Environment,
	})
	if err != nil {
		s.logger.Error("progress failed", append(apply.LogAttrs(), "error", err)...)
		s.writeErrorCode(w, http.StatusServiceUnavailable, apitypes.ErrCodeEngineUnavailable, progressEngineUnavailableMessage)
		return
	}

	httpResp := progressResponseFromProto(resp)
	// Reuse the operation rows already listed above for multi-op detection.
	// Operation rows are observability enrichment, not an apply safety gate, so
	// a storage error (already logged) just omits the per-deployment breakdown.
	var operationByID map[int64]*storage.ApplyOperation
	if opsErr == nil {
		httpResp.Operations, operationByID = ProgressOperationsFromRows(ops)
		httpResp.Released = s.resolveReleaseLatch(r.Context(), apply, ops)
	}
	httpResp.ApplyID = apply.ApplyIdentifier
	httpResp.Database = apply.Database
	httpResp.DatabaseType = apply.DatabaseType
	httpResp.Environment = apply.Environment
	httpResp.Caller = apply.Caller
	if apply.Repository != "" && apply.PullRequest > 0 {
		httpResp.PullRequest = caller.PullRequestURL(apply.Repository, apply.PullRequest)
	}

	// Re-read the apply record — the tern client's Progress call may have
	// updated state and timestamps (e.g., CompletedAt set when engine reports
	// terminal state).
	if freshApply, err := s.storage.Applies().GetByApplyIdentifier(r.Context(), applyID); err == nil && freshApply != nil {
		apply = freshApply
	}
	// The displayed apply state is always the stored apply state — the single
	// source of truth shared with the PR comment observer and the status list.
	// The live engine progress (resp) drives per-table detail and percentages,
	// but never the headline state: sourcing state from the engine here would
	// let this endpoint disagree with the comment, which renders stored state.
	httpResp.State = apply.State
	// A freeze can stop the apply while this poll runs, so the reread apply
	// says which freeze stopped it, as the stored path does.
	httpResp.StoppedByFreeze = s.StoppedByFreeze(r.Context(), apply)
	httpResp.ControlRequests = s.progressControlRequests(r.Context(), apply)
	httpResp.LeftConstraints = LeftConstraints(r.Context(), s.storage, s.logger, apply)
	if apply.StartedAt != nil {
		httpResp.StartedAt = apply.StartedAt.Format(time.RFC3339)
	}
	if apply.CompletedAt != nil {
		httpResp.CompletedAt = apply.CompletedAt.Format(time.RFC3339)
	}

	overlayApplyOptions(httpResp, apply)

	setRevertSkippedMetadata(httpResp, apply)

	// Overlay each table row with its stored task. The data plane mints its
	// own task identifiers and knows nothing of the control plane's operation
	// rows, so a proxied row carries the control-plane task identity and
	// rollout member only once its stored task is matched; polls answered from
	// storage already carry both, and a watcher keying on task_id must see the
	// same identity whichever source answered. The proto response also
	// doesn't carry task timestamps, but storage has them from engine
	// progress polling (e.g., SHOW VITESS_MIGRATIONS started_timestamp).
	if tasks, err := s.storage.Tasks().GetByApplyID(r.Context(), apply.ID); err == nil {
		if opsErr == nil {
			setProgressOperationErrors(httpResp.Operations, ops, tasks)
		}
		// The routed projection reports each statement as its deployment
		// spells it, so a stored task is matched by canonical form rather than
		// by the reviewed text it carries.
		canon, canonErr := tern.StatementCanonicalizerForDatabaseType(apply.DatabaseType, s.logger)
		if canonErr != nil {
			s.logger.Warn("progress response matches task timestamps by statement text only",
				append(apply.LogAttrs(), "error", canonErr)...)
		}
		taskIndex := tern.NewCanonicalStatementIndex[storage.Task](len(tasks), canon)
		for _, t := range tasks {
			taskIndex.Add(t.Namespace, t.TableName, t.DDL, t)
		}
		for _, tpr := range httpResp.Tables {
			task, ok := taskIndex.Lookup(tpr.Keyspace, tpr.TableName, tpr.DDL)
			if !ok {
				s.logger.Debug("progress row keeps the data plane's task identifier: no stored task matches its statement",
					append(apply.LogAttrs(),
						"namespace", tpr.Keyspace,
						"table", tpr.TableName,
						"ddl", tpr.DDL)...)
				continue
			}
			attributeStoredTask(tpr, task, operationByID)
			if task.StartedAt != nil && tpr.StartedAt == "" {
				tpr.StartedAt = task.StartedAt.Format(time.RFC3339)
			}
			if task.CompletedAt != nil && tpr.CompletedAt == "" {
				tpr.CompletedAt = task.CompletedAt.Format(time.RFC3339)
			}
		}
	}

	s.writeJSON(w, http.StatusOK, httpResp)
}

// setRevertSkippedMetadata surfaces the skip-revert flag from the apply's stored
// revert_skipped_at, so progress consumers can show that revert was skipped and
// finalization is in progress. It reads apply state — no engine-specific side
// table — and is a no-op until skip-revert has been dispatched.
func setRevertSkippedMetadata(resp *apitypes.ProgressResponse, apply *storage.Apply) {
	if apply == nil || apply.RevertSkippedAt == nil {
		return
	}
	if resp.Metadata == nil {
		resp.Metadata = make(map[string]string)
	}
	resp.Metadata["revert_skipped"] = "true"
}

// overlayStoredDisplayMetadata populates the engine's display metadata on a
// progress response served from storage. On the live path these fields arrive
// from the engine's progress projection; terminal, stopped, and resuming
// applies are served from storage without polling the engine, so they are read
// from the apply's operation rows: the progress metadata the driver persisted
// as the engine reported it (phase, step, statement position), and for
// PlanetScale the deploy display fields (branch_name, deploy_request_url,
// is_instant, deferred_deploy) decoded from the durable engine resume state,
// which stay authoritative where both sources carry the same key. Best-effort:
// a value already set by the caller is never overwritten, and applies that
// predate persistence simply render without these fields.
//
// ops is the apply's operation rows in creation order, as ListByApply returns
// them. The top-level metadata has one slot per key, so on a multi-operation
// apply the first-created operation supplies the generic position fields and
// later operations fill only the keys it left empty — the same operation wins
// on every poll, so consecutive reads never flip between deployments.
func overlayStoredDisplayMetadata(resp *apitypes.ProgressResponse, apply *storage.Apply, ops []*storage.ApplyOperation) {
	if apply == nil {
		return
	}
	for _, op := range ops {
		metadata, err := op.ParseProgressMetadata()
		if err != nil {
			slog.Warn("progress response will omit persisted progress fields: failed to decode progress metadata",
				append(apply.LogAttrs(), "apply_operation_id", op.ID, "operation_deployment", op.Deployment, "error", err)...)
			metadata = make(map[string]string)
		}
		if apply.Engine == storage.EnginePlanetScale && op.EngineResumeMetadata != "" {
			display, err := tern.PSDisplayMetadata(op.EngineResumeMetadata)
			if err != nil {
				slog.Warn("progress response will omit engine display fields: failed to decode engine resume state",
					append(apply.LogAttrs(), "apply_operation_id", op.ID, "operation_deployment", op.Deployment, "error", err)...)
			} else {
				maps.Copy(metadata, display)
			}
		}
		if len(metadata) == 0 {
			continue
		}
		if resp.Metadata == nil {
			resp.Metadata = make(map[string]string, len(metadata))
		}
		for k, v := range metadata {
			if resp.Metadata[k] == "" {
				resp.Metadata[k] = v
			}
		}
	}
}

// handleDatabaseHistory handles GET /api/history/{database} requests.
// Returns one page of a database's applies, newest first, in the same order
// and with the same starting_after paging as the status list.
func (s *Service) handleDatabaseHistory(w http.ResponseWriter, r *http.Request) {
	database := storage.CanonicalKey(r.PathValue("database"))
	if database == "" {
		s.writeError(w, http.StatusBadRequest, "database is required")
		return
	}
	limit, err := parseApplyListLimit(r, defaultHistoryLimit)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	filter := storage.RecentAppliesFilter{
		Limit:       limit + 1,
		Environment: storage.CanonicalKey(r.URL.Query().Get("environment")),
		Database:    database,
	}
	startingAfter := r.URL.Query().Get("starting_after")
	if startingAfter != "" {
		anchorID, status, err := s.statusListAnchor(r.Context(), startingAfter, filter)
		if err != nil {
			s.writeError(w, status, err.Error())
			return
		}
		filter.AfterID = anchorID
	}
	applies, err := s.storage.Applies().GetRecent(r.Context(), filter)
	if err != nil {
		s.logger.Error("get apply history failed",
			"database", database,
			"environment", filter.Environment,
			"starting_after", startingAfter,
			"error", err)
		s.writeError(w, http.StatusInternalServerError, "failed to get apply history")
		return
	}
	if len(applies) == 0 && startingAfter == "" {
		if unknown := s.unknownApplyScope(r.Context(), database, filter.Environment); unknown != "" {
			s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeNotFound, unknown)
			return
		}
	}
	hasMore := len(applies) > limit
	if hasMore {
		applies = applies[:limit]
	}

	resp := &apitypes.DatabaseHistoryResponse{
		Database:      database,
		Limit:         limit,
		MaxLimit:      maxStatusLimit,
		HasMore:       hasMore,
		StartingAfter: startingAfter,
		Applies:       make([]*apitypes.ApplyHistoryResponse, 0, len(applies)),
	}

	for _, apply := range applies {
		caller := apply.Caller
		if caller == "" {
			caller = "cli"
			if apply.PullRequest > 0 && apply.Repository != "" {
				caller = fmt.Sprintf("%s#%d", apply.Repository, apply.PullRequest)
			} else if apply.PullRequest > 0 {
				caller = fmt.Sprintf("PR %d", apply.PullRequest)
			}
		}
		applyResp := &apitypes.ApplyHistoryResponse{
			ApplyID:     apply.ApplyIdentifier,
			Environment: apply.Environment,
			State:       apply.State,
			Engine:      apply.Engine,
			Caller:      caller,
			Error:       apply.ErrorMessage,
			ErrorCode:   deriveErrorCode(apply.State, apply.ErrorMessage),
		}
		if apply.StartedAt != nil {
			applyResp.StartedAt = apply.StartedAt.Format(time.RFC3339)
		}
		if apply.CompletedAt != nil {
			applyResp.CompletedAt = apply.CompletedAt.Format(time.RFC3339)
		}
		resp.Applies = append(resp.Applies, applyResp)
	}

	s.writeJSON(w, http.StatusOK, resp)
}

// unknownApplyScope returns the 404 text for a history or logs request that
// found no applies because its database or environment does not exist here,
// and "" when "no applies" is the true answer. A database counts as known when
// this server configures it or any apply names it, so a database removed from
// the config keeps its history. An environment counts as known when the
// database configures it; the caller has already found no applies in it. A
// server that configures no databases cannot tell a typo from a database it
// has not seen yet, so it returns "".
//
// A failed lookup is logged and returns "", since "no applies" is still true
// for the request.
func (s *Service) unknownApplyScope(ctx context.Context, database, environment string) string {
	config := s.config.withDatabaseSnapshot()
	if len(config.DatabaseConfigs()) == 0 {
		s.logger.Debug("found no applies; this server configures no databases to check the name against",
			"database", database, "environment", environment)
		return ""
	}
	environments, err := config.DatabaseEnvironments(database)
	if _, unconfigured := errors.AsType[*DatabaseNotConfiguredError](err); unconfigured {
		recorded, err := s.storage.Applies().GetRecent(ctx, storage.RecentAppliesFilter{Database: database, Limit: 1})
		if err != nil {
			s.logger.Warn("could not check whether an unconfigured database has applies; answering with no applies",
				"database", database, "environment", environment, "error", err)
			return ""
		}
		if len(recorded) > 0 {
			s.logger.Debug("found no applies in the environment of a database this server no longer configures",
				"database", database, "environment", environment)
			return ""
		}
		return fmt.Sprintf("database %q is not configured on this server and has no recorded applies. Run schemabot databases to list the configured ones", database)
	}
	if err != nil {
		s.logger.Warn("could not read the database's environments; answering with no applies",
			"database", database, "environment", environment, "error", err)
		return ""
	}
	if environment != "" && !slices.Contains(environments, environment) {
		return fmt.Sprintf("database %q has no environment %q. Its environments are %s", database, environment, strings.Join(environments, ", "))
	}
	return ""
}

// handleDatabaseEnvironments returns the list of environments for a database.
// This is used by the CLI to discover environments when -e flag is not specified.
func (s *Service) handleDatabaseEnvironments(w http.ResponseWriter, r *http.Request) {
	config := s.config.withDatabaseSnapshot()
	database := storage.CanonicalKey(r.PathValue("database"))
	if database == "" {
		s.writeError(w, http.StatusBadRequest, "database is required")
		return
	}

	environments, err := config.DatabaseEnvironments(database)
	if err != nil {
		available := make([]string, 0, len(config.DatabaseConfigs()))
		for name := range config.DatabaseConfigs() {
			available = append(available, name)
		}
		sort.Strings(available)
		s.logger.Warn("database environments not found",
			"database", database,
			"available_databases", available,
			"error", err)
		if len(available) > 0 {
			s.writeError(w, http.StatusNotFound,
				fmt.Sprintf("no environments found for database %q - configure this database in the SchemaBot server config (available: %v)", database, available))
		} else {
			s.writeError(w, http.StatusNotFound,
				fmt.Sprintf("no environments found for database %q - no databases configured on this server", database))
		}
		return
	}

	if len(environments) == 0 {
		available := make([]string, 0, len(config.DatabaseConfigs()))
		for name := range config.DatabaseConfigs() {
			available = append(available, name)
		}
		sort.Strings(available)
		s.logger.Warn("no environments found for database",
			"database", database,
			"available_databases", available)
		if len(available) > 0 {
			s.writeError(w, http.StatusNotFound,
				fmt.Sprintf("no environments found for database %q - configure this database in the SchemaBot server config (available: %v)", database, available))
		} else {
			s.writeError(w, http.StatusNotFound,
				fmt.Sprintf("no environments found for database %q - no databases configured on this server", database))
		}
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"database":     database,
		"environments": environments,
	})
}

// handleDatabaseList returns the sanitized databases registered on this
// server. It intentionally exposes topology metadata only; connection
// strings, opaque execution targets, and endpoint addresses stay server-side.
func (s *Service) handleDatabaseList(w http.ResponseWriter, r *http.Request) {
	config := s.config.withDatabaseSnapshot()
	databaseType, err := parseDatabaseListTypeFilter(r, config)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	app, err := parseDatabaseListAppFilter(r, config)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	resp, err := databaseListResponse(config, databaseType, name, app)
	if err != nil {
		s.logger.Error("database list failed",
			"database_type", databaseType,
			"app", app,
			"name", name,
			"error", err)
		s.writeError(w, http.StatusInternalServerError, "failed to list databases. See server logs")
		return
	}
	s.writeJSON(w, http.StatusOK, resp)
}

// parseDatabaseListTypeFilter validates the optional ?type= filter against the
// types actually present in server config — the one source of truth for the
// type vocabulary — so typos are still caught while embedder-supplied engine
// types filter the same way as the built-ins.
func parseDatabaseListTypeFilter(r *http.Request, config *ServerConfig) (string, error) {
	databaseType := r.URL.Query().Get("type")
	if databaseType == "" {
		return "", nil
	}
	configured := configuredDatabaseTypes(config)
	if slices.Contains(configured, databaseType) {
		return databaseType, nil
	}
	if len(configured) == 0 {
		return "", fmt.Errorf("type %q matches no configured database type: no databases are configured on this server", databaseType)
	}
	return "", fmt.Errorf("type %q matches no configured database type (configured: %s)", databaseType, strings.Join(configured, ", "))
}

// parseDatabaseListAppFilter validates the optional ?app= filter against the
// apps configured databases actually declare. Like the type filter and
// app-scoped commands, an app no database declares is rejected rather than
// silently matching nothing.
func parseDatabaseListAppFilter(r *http.Request, config *ServerConfig) (string, error) {
	app := storage.CanonicalKey(strings.TrimSpace(r.URL.Query().Get("app")))
	if app == "" {
		return "", nil
	}
	if _, err := config.DatabasesForApp(app); err != nil {
		return "", err
	}
	return app, nil
}

// configuredDatabaseTypes returns the distinct database types present in
// server config, sorted for deterministic error messages.
func configuredDatabaseTypes(config *ServerConfig) []string {
	if config == nil {
		return nil
	}
	dbs := config.DatabaseConfigs()
	seen := make(map[string]bool, len(dbs))
	types := make([]string, 0, len(dbs))
	for _, dbConfig := range dbs {
		if !seen[dbConfig.Type] {
			seen[dbConfig.Type] = true
			types = append(types, dbConfig.Type)
		}
	}
	sort.Strings(types)
	return types
}

// databaseListResponse builds the sanitized database list, keeping only
// databases matching the optional type, name, and app filters. The name
// filter is a case-insensitive substring match so one query covers a sharded
// family (omnibus matches omnibus_001, omnibus_002, ...); the app filter is a
// whole-identifier match against the canonical value its parser produced.
func databaseListResponse(config *ServerConfig, databaseType, name, app string) (*apitypes.DatabaseListResponse, error) {
	if config == nil {
		return nil, fmt.Errorf("server config is nil")
	}
	config = config.withDatabaseSnapshot()
	dbs := config.DatabaseConfigs()
	nameFilter := storage.CanonicalKey(name)
	databaseNames := make([]string, 0, len(dbs))
	for database, dbConfig := range dbs {
		if databaseType != "" && dbConfig.Type != databaseType {
			continue
		}
		if app != "" && dbConfig.App != app {
			continue
		}
		if nameFilter != "" && !strings.Contains(storage.CanonicalKey(database), nameFilter) {
			continue
		}
		databaseNames = append(databaseNames, database)
	}
	sort.Strings(databaseNames)

	resp := &apitypes.DatabaseListResponse{Databases: make([]*apitypes.DatabaseResponse, 0, len(databaseNames))}
	for _, database := range databaseNames {
		dbConfig := dbs[database]
		environments, err := config.DatabaseEnvironments(database)
		if err != nil {
			return nil, fmt.Errorf("list database environments for database %q: %w", database, err)
		}
		databaseResp := &apitypes.DatabaseResponse{
			Database:     database,
			Type:         dbConfig.Type,
			App:          dbConfig.App,
			Environments: make([]*apitypes.DatabaseEnvironmentResponse, 0, len(environments)),
		}
		for _, environment := range environments {
			envRoute, err := databaseEnvironmentResponse(database, dbConfig, environment)
			if err != nil {
				return nil, err
			}
			databaseResp.Environments = append(databaseResp.Environments, envRoute)
		}
		resp.Databases = append(resp.Databases, databaseResp)
	}
	return resp, nil
}

func databaseEnvironmentResponse(database string, dbConfig DatabaseConfig, environment string) (*apitypes.DatabaseEnvironmentResponse, error) {
	envConfig, ok := dbConfig.Environments[environment]
	if !ok {
		return nil, fmt.Errorf("database %q environment %q is not configured on this server", database, environment)
	}
	deployments, err := sanitizedDatabaseDeployments(database, environment, envConfig)
	if err != nil {
		return nil, err
	}
	return &apitypes.DatabaseEnvironmentResponse{
		Environment: environment,
		Deployments: deployments,
	}, nil
}

func sanitizedDatabaseDeployments(database, environment string, envConfig EnvironmentConfig) ([]string, error) {
	if envConfig.HasLocalDSN() {
		return nil, nil
	}
	if envConfig.Deployments != nil {
		if len(envConfig.Deployments) == 0 {
			return nil, fmt.Errorf("database %q environment %q deployments map is empty", database, environment)
		}
		deployments, err := orderedDeploymentKeys(envConfig.Deployments, envConfig.DeploymentOrder, fmt.Sprintf("database %q environment %q", database, environment))
		if err != nil {
			return nil, err
		}
		return deployments, nil
	}
	if envConfig.Deployment == "" {
		return nil, fmt.Errorf("database %q environment %q missing server-side deployment", database, environment)
	}
	return []string{envConfig.Deployment}, nil
}

// handleStatus handles GET /api/status requests.
// Returns recent schema changes.
func (s *Service) handleStatus(w http.ResponseWriter, r *http.Request) {
	limit, err := parseApplyListLimit(r, defaultStatusLimit)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	failuresOnly, err := parseStatusFailuresOnly(r)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	last, err := parseStatusLast(r)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	stateFilter, err := parseStatusState(r, failuresOnly)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	activeFilter, err := parseStatusActive(r)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	filter := storage.RecentAppliesFilter{
		Limit:       limit + 1,
		Environment: storage.CanonicalKey(r.URL.Query().Get("environment")),
		Deployment:  storage.CanonicalKey(r.URL.Query().Get("deployment")),
		Database:    storage.CanonicalKey(r.URL.Query().Get("database")),
	}
	if failuresOnly {
		filter.States = []string{state.Apply.Failed, state.Apply.FailedRetryable}
	}
	if stateFilter != "" {
		filter.States = []string{stateFilter}
	}
	if activeFilter != nil {
		filter.ActiveOnly = *activeFilter
		filter.FinishedOnly = !*activeFilter
	}
	if last > 0 {
		filter.UpdatedSince = time.Now().Add(-last)
	}
	startingAfter := r.URL.Query().Get("starting_after")
	if startingAfter != "" {
		anchorID, status, err := s.statusListAnchor(r.Context(), startingAfter, filter)
		if err != nil {
			s.writeError(w, status, err.Error())
			return
		}
		filter.AfterID = anchorID
	}
	applies, err := s.storage.Applies().GetRecent(r.Context(), filter)
	if err != nil {
		s.logger.Error("get recent applies failed",
			"environment", filter.Environment,
			"deployment", filter.Deployment,
			"database", filter.Database,
			"starting_after", startingAfter,
			"error", err)
		s.writeError(w, http.StatusInternalServerError, "failed to get recent applies")
		return
	}
	hasMore := len(applies) > limit
	if hasMore {
		applies = applies[:limit]
	}
	stateCounts, err := s.storage.Applies().CountRecentByState(r.Context(), filter)
	if err != nil {
		s.logger.Error("count recent applies by state failed", "error", err)
		s.writeError(w, http.StatusInternalServerError, "failed to count recent applies by state")
		return
	}

	resp := &apitypes.StatusResponse{
		Limit:         limit,
		MaxLimit:      maxStatusLimit,
		HasMore:       hasMore,
		FailuresOnly:  failuresOnly,
		StartingAfter: startingAfter,
		Active:        activeFilter,
		StateCounts:   stateCounts,
		Applies:       make([]*apitypes.ActiveApplyResponse, 0, len(applies)),
	}
	if last > 0 {
		resp.Last = last.String()
	}
	resp.State = stateFilter
	operationsByApply := map[int64][]*storage.ApplyOperation{}
	if filter.Deployment != "" {
		applyIDs := make([]int64, 0, len(applies))
		for _, apply := range applies {
			applyIDs = append(applyIDs, apply.ID)
		}
		ops, err := s.storage.ApplyOperations().ListByApplies(r.Context(), applyIDs)
		if err != nil {
			s.logger.Error("get deployment operations for status failed",
				"environment", filter.Environment,
				"deployment", filter.Deployment,
				"apply_count", len(applies),
				"error", err)
			s.writeError(w, http.StatusInternalServerError, "failed to get deployment operations for status")
			return
		}
		for _, op := range ops {
			operationsByApply[op.ApplyID] = append(operationsByApply[op.ApplyID], op)
		}
	}

	for _, apply := range applies {
		var opSummary *storage.ApplyOperation
		if filter.Deployment != "" {
			opSummary = s.statusOperationForDeployment(apply, operationsByApply[apply.ID], filter.Deployment)
		}
		active := activeApplyResponseFromStorage(apply, opSummary, filter.Deployment)
		if !failuresOnly && !state.IsTerminalApplyState(active.State) {
			resp.ActiveCount++
		}
		resp.Applies = append(resp.Applies, active)
	}

	s.writeJSON(w, http.StatusOK, resp)
}

// statusListAnchor resolves the starting_after apply of a status or history
// page to its row id. The apply must exist and match the request's environment, database,
// and deployment, which never change for an apply, so a page continues the
// list the anchor came from rather than one with different filters. The
// state, failed, active, and last filters are not checked: the anchor's state
// and activity may have moved since the page that showed it. It returns the
// HTTP status to answer with alongside any error.
func (s *Service) statusListAnchor(ctx context.Context, applyIdentifier string, filter storage.RecentAppliesFilter) (int64, int, error) {
	anchor, err := s.storage.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	if err != nil {
		s.logger.Error("look up status page anchor failed",
			"apply_id", applyIdentifier,
			"environment", filter.Environment,
			"deployment", filter.Deployment,
			"database", filter.Database,
			"error", err)
		return 0, http.StatusInternalServerError, fmt.Errorf("failed to look up starting_after apply %s", applyIdentifier)
	}
	if anchor == nil {
		return 0, http.StatusBadRequest, fmt.Errorf("starting_after apply %s does not exist. Pass the last apply ID from the previous page", applyIdentifier)
	}
	if filter.Environment != "" && storage.CanonicalKey(anchor.Environment) != filter.Environment {
		return 0, http.StatusBadRequest, fmt.Errorf("starting_after apply %s is in environment %s, not %s. Repeat the previous page's filters",
			applyIdentifier, anchor.Environment, filter.Environment)
	}
	if filter.Database != "" && storage.CanonicalKey(anchor.Database) != filter.Database {
		return 0, http.StatusBadRequest, fmt.Errorf("starting_after apply %s is for database %s, not %s. Repeat the previous page's filters",
			applyIdentifier, anchor.Database, filter.Database)
	}
	if filter.Deployment != "" {
		inDeployment, err := s.applyTouchesDeployment(ctx, anchor, filter.Deployment)
		if err != nil {
			s.logger.Error("check status page anchor deployment failed",
				append(anchor.LogAttrs(), "requested_deployment", filter.Deployment, "error", err)...)
			return 0, http.StatusInternalServerError, fmt.Errorf("failed to check the deployments of starting_after apply %s", applyIdentifier)
		}
		if !inDeployment {
			return 0, http.StatusBadRequest, fmt.Errorf("starting_after apply %s does not touch deployment %s. Repeat the previous page's filters",
				applyIdentifier, filter.Deployment)
		}
	}
	return anchor.ID, http.StatusOK, nil
}

// applyTouchesDeployment reports whether an apply runs in a deployment, by the
// same rule the deployment filter of the status list applies: the apply's own
// deployment, or any of its operations'.
func (s *Service) applyTouchesDeployment(ctx context.Context, apply *storage.Apply, deployment string) (bool, error) {
	if storage.CanonicalKey(apply.Deployment) == deployment {
		return true, nil
	}
	ops, err := s.storage.ApplyOperations().ListByApplies(ctx, []int64{apply.ID})
	if err != nil {
		return false, fmt.Errorf("list operations of apply %s: %w", apply.ApplyIdentifier, err)
	}
	for _, op := range ops {
		if storage.CanonicalKey(op.Deployment) == deployment {
			return true, nil
		}
	}
	return false, nil
}

// statusOperationForDeployment narrows an apply's operations to the requested
// deployment for the status list. A single matching operation is returned
// as-is. Multiple matches (a deployment applied per shard, or per target when
// it addresses several) fold into a synthetic summary row: aggregated state
// and timestamps, plus the deployment's one shared data-plane apply id as the
// external id — every operation of a deployment, whichever shard or target it
// covers, attaches into the same data-plane apply, so the deployment has
// exactly one. Per-operation external operation ids stay out of the summary;
// they belong to the per-shard and per-target detail views.
func (s *Service) statusOperationForDeployment(apply *storage.Apply, ops []*storage.ApplyOperation, deployment string) *storage.ApplyOperation {
	if apply == nil {
		return nil
	}
	if deployment == "" {
		return nil
	}
	var matches []*storage.ApplyOperation
	for _, op := range ops {
		if op.Deployment != deployment {
			continue
		}
		matches = append(matches, op)
	}
	if len(matches) == 0 {
		return nil
	}
	if len(matches) == 1 {
		return matches[0]
	}
	states := make([]string, 0, len(matches))
	summary := &storage.ApplyOperation{
		ApplyID:    apply.ID,
		Deployment: deployment,
		CreatedAt:  matches[0].CreatedAt,
		UpdatedAt:  matches[0].UpdatedAt,
	}
	externalID, err := storage.DeploymentExternalID(matches, deployment)
	if err != nil {
		s.logger.Warn("deployment operations record more than one data-plane apply id; status omits the external id",
			append(apply.LogAttrs(), "operation_deployment", deployment, "error", err)...)
	} else {
		summary.ExternalID = externalID
	}
	for _, op := range matches {
		states = append(states, op.State)
		if summary.StartedAt == nil || (op.StartedAt != nil && op.StartedAt.Before(*summary.StartedAt)) {
			summary.StartedAt = op.StartedAt
		}
		if op.CompletedAt != nil && (summary.CompletedAt == nil || op.CompletedAt.After(*summary.CompletedAt)) {
			summary.CompletedAt = op.CompletedAt
		}
		if op.UpdatedAt.After(summary.UpdatedAt) {
			summary.UpdatedAt = op.UpdatedAt
		}
		if summary.ErrorMessage == "" && state.IsState(op.State, state.ApplyOperation.Failed) {
			summary.ErrorMessage = op.ErrorMessage
		}
	}
	summary.State = state.DeriveApplyState(states)
	return summary
}

func activeApplyResponseFromStorage(apply *storage.Apply, op *storage.ApplyOperation, deployment string) *apitypes.ActiveApplyResponse {
	caller := apply.Caller
	if caller == "" {
		caller = "cli"
		if apply.PullRequest > 0 && apply.Repository != "" {
			caller = fmt.Sprintf("%s#%d", apply.Repository, apply.PullRequest)
		}
	}

	active := &apitypes.ActiveApplyResponse{
		ApplyID:      apply.ApplyIdentifier,
		ExternalID:   apply.ExternalID,
		Database:     apply.Database,
		Environment:  apply.Environment,
		Deployment:   deployment,
		State:        apply.State,
		Engine:       apply.Engine,
		Caller:       caller,
		ErrorMessage: apply.ErrorMessage,
		UpdatedAt:    apply.UpdatedAt.Format("2006-01-02T15:04:05Z07:00"),
	}
	if apply.StartedAt != nil {
		active.StartedAt = apply.StartedAt.Format("2006-01-02T15:04:05Z07:00")
	}
	if apply.CompletedAt != nil {
		active.CompletedAt = apply.CompletedAt.Format("2006-01-02T15:04:05Z07:00")
	}
	if op != nil {
		active.Deployment = op.Deployment
		// A drive that is not operation-scoped records the remote apply id on
		// the parent apply row, not the operation, so an empty operation-level
		// id keeps the parent's rather than hiding the deployment's one remote
		// handle.
		if op.ExternalID != "" {
			active.ExternalID = op.ExternalID
		}
		active.ExternalOperationID = op.ExternalOperationID
		active.State = op.State
		active.ApplyState = apply.State
		active.ErrorMessage = op.ErrorMessage
		active.UpdatedAt = op.UpdatedAt.Format("2006-01-02T15:04:05Z07:00")
		if op.StartedAt != nil {
			active.StartedAt = op.StartedAt.Format("2006-01-02T15:04:05Z07:00")
		}
		if op.CompletedAt != nil {
			active.CompletedAt = op.CompletedAt.Format("2006-01-02T15:04:05Z07:00")
		}
	}
	return active
}

// parseApplyListLimit parses the optional limit of an apply list page: the
// status list and the database history share the cap, and each passes its own
// default for a request that names no limit.
func parseApplyListLimit(r *http.Request, defaultLimit int) (int, error) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return defaultLimit, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit <= 0 {
		return 0, fmt.Errorf("limit must be a positive integer")
	}
	if limit > maxStatusLimit {
		return maxStatusLimit, nil
	}
	return limit, nil
}

// parseStatusLast parses the optional `last` query parameter bounding the status
// list to applies whose latest activity — on the apply row or any of its
// operations — falls within the window. Zero means unbounded.
func parseStatusLast(r *http.Request) (time.Duration, error) {
	raw := r.URL.Query().Get("last")
	if raw == "" {
		return 0, nil
	}
	last, err := time.ParseDuration(raw)
	if err != nil || last <= 0 {
		return 0, fmt.Errorf("last must be a positive duration such as 30m or 24h")
	}
	return last, nil
}

// parseStatusActive parses the optional `active` query parameter. true restricts
// the status list to applies that have not reached a terminal state, which is
// how a caller asks whether a target is busy without paging through settled
// history; false restricts it to the terminal ones, so a caller can list the
// two halves separately. nil means no filter.
func parseStatusActive(r *http.Request) (*bool, error) {
	raw := r.URL.Query().Get("active")
	if raw == "" {
		return nil, nil
	}
	active, err := strconv.ParseBool(raw)
	if err != nil {
		return nil, fmt.Errorf("active must be a boolean")
	}
	return &active, nil
}

func parseStatusFailuresOnly(r *http.Request) (bool, error) {
	raw := r.URL.Query().Get("failed")
	if raw == "" {
		return false, nil
	}
	failed, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("failed must be a boolean")
	}
	return failed, nil
}

// parseStatusState parses the optional `state` query parameter restricting the
// status list to one apply state. The value is normalized to canonical
// lowercase and must name a known apply state, so a typo returns an error
// instead of a silently empty list. It cannot be combined with `failed`, which
// is its own state filter.
func parseStatusState(r *http.Request, failuresOnly bool) (string, error) {
	raw := r.URL.Query().Get("state")
	if raw == "" {
		return "", nil
	}
	if failuresOnly {
		return "", fmt.Errorf("state cannot be combined with failed")
	}
	normalized := state.NormalizeState(raw)
	if _, ok := state.LookupApply(normalized); !ok {
		return "", fmt.Errorf("unknown state %q", raw)
	}
	return normalized, nil
}

// progressFromLocalStorage builds a ProgressResponse from local apply + task
// records when there is no active Tern work to poll.
//
// Reading progress never writes, and never rewrites either: a task row left
// non-terminal under a settled apply is reported exactly as stored. Repairing
// it belongs to a driver or to a reaper holding a lease, never to a request
// goroutine serving a GET, and papering over it here would make a genuinely
// running table read as finished. A settled apply is not a promise that its
// tasks have stopped — one failed task settles the apply to failed while its
// siblings are still copying — so the stored state is the only honest answer,
// and the reaper is what settles the rows that really are stranded.
func (s *Service) progressFromLocalStorage(ctx context.Context, apply *storage.Apply) (*apitypes.ProgressResponse, error) {
	tasks, err := s.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("get tasks for apply %d: %w", apply.ID, err)
	}

	// Build response from local records
	httpResp := &apitypes.ProgressResponse{
		State:        apply.State,
		Engine:       apply.Engine,
		ApplyID:      apply.ApplyIdentifier,
		Database:     apply.Database,
		DatabaseType: apply.DatabaseType,
		Environment:  apply.Environment,
		Caller:       apply.Caller,
	}
	if apply.Repository != "" && apply.PullRequest > 0 {
		httpResp.PullRequest = caller.PullRequestURL(apply.Repository, apply.PullRequest)
	}
	if apply.StartedAt != nil {
		httpResp.StartedAt = apply.StartedAt.Format(time.RFC3339)
	}
	if apply.CompletedAt != nil {
		httpResp.CompletedAt = apply.CompletedAt.Format(time.RFC3339)
	}
	if apply.ErrorMessage != "" {
		httpResp.ErrorCode = deriveErrorCode(apply.State, apply.ErrorMessage)
		httpResp.ErrorMessage = apply.ErrorMessage
	}
	overlayApplyOptions(httpResp, apply)
	setRevertSkippedMetadata(httpResp, apply)
	stored := s.bestEffortProgressOperations(ctx, apply)
	setProgressOperationErrors(stored.responses, stored.rows, tasks)
	httpResp.Operations = stored.responses
	httpResp.Released = stored.released
	if isMultiOperationApply(apply, stored.rows) {
		// This server's drivers, and its peers' sharing its config, claim the
		// apply's operations, and a remote deployment's own cap can hold its
		// share lower.
		httpResp.MaxOperationsAtOnce = s.OperationsAtOnceForApply(apply, stored.rows)
	}
	overlayStoredDisplayMetadata(httpResp, apply, stored.rows)
	httpResp.StoppedByFreeze = s.StoppedByFreeze(ctx, apply)
	httpResp.ControlRequests = s.progressControlRequests(ctx, apply)
	httpResp.LeftConstraints = LeftConstraints(ctx, s.storage, s.logger, apply)

	rows := make([]*apitypes.TableProgressResponse, 0, len(tasks))
	for _, task := range tasks {
		rows = append(rows, StoredTableProgress(task, stored.operationByID))
	}
	if !stored.listed {
		// Without the operation rows nothing says which shards the apply has
		// attached, so a declared shard cannot be told from a running one; the
		// task rows are served as they are.
		httpResp.Tables = rows
		return httpResp, nil
	}
	s.rollUpShardedProgress(ctx, httpResp, apply, stored.rows, tasks, rows)

	return httpResp, nil
}

// StoredTableProgress is the progress row the API serves for one stored task,
// attributed to the rollout member and operation that ran it. The PR comment
// reads the same stored task, so every progress fact the driver saved on it
// reaches this row, and the CLI shows what the comment shows (UX-7).
func StoredTableProgress(task *storage.Task, operationByID map[int64]*storage.ApplyOperation) *apitypes.TableProgressResponse {
	tpr := &apitypes.TableProgressResponse{
		TableName:           task.TableName,
		Keyspace:            task.Namespace,
		ChangeType:          task.DDLAction,
		DDL:                 task.DDL,
		Status:              task.State,
		RowsCopied:          task.RowsCopied,
		RowsTotal:           task.RowsTotal,
		EstimatedBytes:      task.EstimatedBytes,
		EstimatedRows:       task.EstimatedRows,
		PercentComplete:     int32(task.ProgressPercent),
		ETASeconds:          int64(task.ETASeconds),
		ChecksumRowsChecked: task.ChecksumRowsChecked,
		ChecksumRowsTotal:   task.ChecksumRowsTotal,
		Throttled:           task.Throttled,
		ThrottleReason:      task.ThrottleReason,
		IsInstant:           task.IsInstant,
		ConstraintsRemoved:  task.ConstraintsRemoved,
	}
	attributeStoredTask(tpr, task, operationByID)
	if task.StartedAt != nil {
		tpr.StartedAt = task.StartedAt.Format(time.RFC3339)
	}
	if task.CompletedAt != nil {
		tpr.CompletedAt = task.CompletedAt.Format(time.RFC3339)
	}
	return tpr
}

// attributeStoredTask stamps a table row with the control-plane identity of
// its stored task: the task identifier, and the rollout member and operation
// that run it when the task belongs to an operation row the caller has loaded.
// Every progress source hands its rows through here so one task reads under
// one task_id, deployment, target, and operation key on every poll.
func attributeStoredTask(tpr *apitypes.TableProgressResponse, task *storage.Task, operationByID map[int64]*storage.ApplyOperation) {
	tpr.TaskID = task.TaskIdentifier
	if task.ApplyOperationID == nil {
		return
	}
	if op, ok := operationByID[*task.ApplyOperationID]; ok {
		tpr.Deployment = op.Deployment
		tpr.Target = op.Target
		tpr.OperationKey = op.OperationKey
	}
}

// overlayApplyOptions populates the options map on the response from the apply record.
func overlayApplyOptions(resp *apitypes.ProgressResponse, apply *storage.Apply) {
	opts := storage.ParseApplyOptions(apply.Options)
	optMap := make(map[string]string)
	if opts.DeferCutover {
		optMap["defer_cutover"] = "true"
	}
	if opts.DeferDeploy {
		optMap["defer_deploy"] = "true"
	}
	if opts.SkipRevert {
		optMap["skip_revert"] = "true"
	}
	if opts.AllowUnsafe {
		optMap["allow_unsafe"] = "true"
	}
	if opts.Rollback {
		optMap["rollback"] = "true"
	}
	if len(optMap) > 0 {
		resp.Options = optMap
	}
}
