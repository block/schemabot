package planetscale

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	ps "github.com/planetscale/planetscale-go/planetscale"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/psclient"
	"github.com/block/schemabot/pkg/state"
)

// Progress polls deploy request status from PlanetScale's API and optionally queries
// SHOW VITESS_MIGRATIONS for per-table, per-shard row counts and ETA.
func (e *Engine) Progress(ctx context.Context, req *engine.ProgressRequest) (*engine.ProgressResult, error) {
	r := *req
	r.Database = e.resolveDatabase(req.Credentials, req.Database)
	req = &r

	if req.ResumeState == nil || req.ResumeState.Metadata == "" {
		return &engine.ProgressResult{
			State:   engine.StatePending,
			Message: "No active schema change",
		}, nil
	}

	meta, err := decodePSMetadata(req.ResumeState.Metadata)
	if err != nil {
		return nil, fmt.Errorf("decode resume state: %w", err)
	}

	if meta.DeployRequestID == 0 {
		return &engine.ProgressResult{
			State:    engine.StatePending,
			Message:  fmt.Sprintf("Setting up branch %s", meta.BranchName),
			Metadata: psDisplayMetadata(meta),
		}, nil
	}

	client, err := e.getClient(req.Credentials)
	if err != nil {
		return nil, fmt.Errorf("get planetscale client: %w", err)
	}

	dr, err := e.getDeployRequest(ctx, client, credOrg(req.Credentials), req.Database, meta.DeployRequestID)
	if err != nil {
		return nil, deployRequestReadError(meta.DeployRequestID, err)
	}

	engineState, knownState := deployStateToEngineState(dr.DeploymentState)
	if !knownState {
		e.logger.Warn("unknown planetscale deploy request state; reporting the apply as running until planetscale reports a known state",
			"database", req.Database, "deploy_request", dr.Number, "deployment_state", dr.DeploymentState)
	}
	message := deployStateToMessage(dr.DeploymentState)

	// Deferred deploy: the deploy request is ready but hasn't been triggered yet.
	if meta.DeferredDeploy && dr.DeploymentState == deployState.Ready {
		engineState = engine.StateWaitingForDeploy
	}

	// A deploy request closed before it was deployed keeps the deployment state
	// it had (pending or ready), so read from that alone it would still look
	// like a deploy waiting to start. Nothing can start it any more: a cancel
	// or stop retires an undeployed deploy request by closing it, and so does
	// an operator closing it in the PlanetScale UI. It is the cancelled outcome,
	// and reporting it as such is what lets the apply settle — the
	// waiting-for-deploy timeout stops the deploy request and then relies on
	// this poll to read the result, as the cutover timeout does.
	if deployRequestClosedUndeployed(dr) {
		engineState = engine.StateCancelled
		message = fmt.Sprintf("Deploy request #%d closed before it was deployed", dr.Number)
	}

	if dr.DeploymentState == deployState.InProgressCancel {
		e.warnOnCancelInFlightTooLong(req.Database, dr)
	}

	// Recover the instant DDL flag for an apply whose metadata was persisted
	// before the deploy decision was made.
	//
	// The deploy request reports both what it could have done and what it did,
	// and only the second one is the flag: an eligible change is deployed with a
	// row copy whenever the cutover is held for the operator, and a change
	// reported as instant on that basis renders as already swapped while it is
	// still copying rows and waiting at the gate. What the deployment ran as is
	// the only thing worth reading here.
	if !meta.IsInstant && dr.Deployment != nil && dr.Deployment.InstantDDL {
		meta.IsInstant = true
	}

	// Update metadata with DeployedAt when available (used by tern layer for
	// revert window timeout calculation).
	metaChanged := false
	if dr.DeployedAt != nil && meta.DeployedAt == nil {
		meta.DeployedAt = dr.DeployedAt
		metaChanged = true
	}

	// Track the VSchema-application phase so it can be surfaced from stored state
	// without a synthetic task row. Persisting it through the resume state lets a
	// progress read served from storage project it via PSDisplayMetadata.
	if vs := nextVSchemaStatus(meta.VSchemaStatus, dr.DeploymentState); vs != meta.VSchemaStatus {
		meta.VSchemaStatus = vs
		metaChanged = true
	}

	// Re-encode once if anything changed. A failed encode would desync the live
	// progress projection from what persists to storage, so surface it rather
	// than continuing with stale resume state.
	if metaChanged {
		encoded, err := encodePSMetadata(meta)
		if err != nil {
			return nil, fmt.Errorf("encode planetscale resume metadata for deploy request #%d: %w", meta.DeployRequestID, err)
		}
		req.ResumeState = &engine.ResumeState{
			MigrationContext: req.ResumeState.MigrationContext,
			Metadata:         encoded,
		}
	}

	// Late recovery of the schema change context. A progress poll can run in a process
	// that never captured the pre-deploy baseline — a different replica, or an
	// apply whose deploy was created before Vitess exposed its context — so the
	// stored context is empty even though the deploy is live and producing
	// per-shard migrations. Rediscover it, diffing against whatever baseline is
	// persisted in engine resume metadata (possibly empty on a fresh database, in
	// which case every in-flight context is a candidate) and anchored to the
	// deploy's creation time; selection stays ambiguous and keeps the empty value
	// when it can't safely choose. Keep the rest of the resume state intact so the
	// per-shard query below can attach progress.
	if req.ResumeState.MigrationContext == "" {
		recovered := e.discoverMigrationContext(ctx, client, req.Database, req.Credentials, meta.ExistingMigrationCtxs, dr.CreatedAt)
		if recovered != "" {
			e.logger.Info("recovered migration context on progress poll",
				"database", req.Database, "deploy_request", meta.DeployRequestID, "context", recovered)
			req.ResumeState = &engine.ResumeState{
				MigrationContext: recovered,
				Metadata:         req.ResumeState.Metadata,
			}
		}
	}

	e.logger.Debug("progress poll",
		"database", req.Database,
		"deploy_request", meta.DeployRequestID,
		"deploy_state", dr.DeploymentState,
		"engine_state", engineState,
		"is_instant", meta.IsInstant,
		"has_migration_context", req.ResumeState != nil && req.ResumeState.MigrationContext != "",
		"has_vtgate_dsn", req.Credentials.DSN != "",
	)

	result := &engine.ProgressResult{
		State:       engineState,
		Message:     message,
		ResumeState: req.ResumeState,
		Metadata:    psDisplayMetadata(meta),
	}

	// Enrich with per-shard progress from SHOW VITESS_MIGRATIONS.
	// Requires a vtgate DSN (Credentials.DSN) and a migration context
	// (from the engine resume state) to query per-shard state.
	hasVtgateDSN := req.Credentials.DSN != ""
	hasMigrationContext := req.ResumeState != nil && req.ResumeState.MigrationContext != ""
	if hasVtgateDSN && hasMigrationContext {
		tables, overallProgress, failure, shardFailed := e.queryVitessMigrations(ctx, client, req.Database, req.Credentials, req.ResumeState.MigrationContext)
		e.logger.Debug("vitess migrations queried",
			"database", req.Database,
			"table_count", len(tables),
			"overall_progress", overallProgress,
		)
		// The deploy request reports that the schema change failed but never why.
		// The shard rows carry the reason, so attach it to the failure the drive
		// is about to record; without it the pull request and the CLI show a
		// state and nothing an operator can act on.
		if reason := adoptedFailureReason(engineState, failure, shardFailed, meta.IsInstant); reason != "" {
			failed := failure.row
			result.ErrorMessage = reason
			// The target's own words are the triage detail and stay server-side.
			// The rendered reason names this log, so it carries them at the
			// severity of the failure rather than behind a debug level an
			// operator would have to turn on after the fact.
			e.logger.Warn("schema change failed on the target",
				"database", req.Database,
				"deploy_request", meta.DeployRequestID,
				"keyspace", failed.Keyspace,
				"shard", failed.Shard,
				"table", failed.Table,
				"reason", reason,
				"completed_shards", failure.completedShards,
				"target_message", clampTargetMessage(failed.Message),
			)
		}
		if len(tables) > 0 {
			result.Tables = tables
			if overallProgress > 0 {
				result.Progress = overallProgress
			}
		} else {
			// The query ran for a live schema change but returned no shard rows.
			// The drive surfaces this once per apply so the gap is visible
			// without reading per-poll debug.
			result.PerShardProgressUnavailable = engine.PerShardUnavailableNoShardRows
		}
	} else {
		// No per-shard/row-copy progress this poll. A missing vtgate DSN is a target
		// resolution gap that persists for the whole apply; a missing schema change
		// context is transient during setup/recovery. Either way the comment and CLI
		// fall back to deploy-request state, and the drive surfaces the reason once
		// per apply.
		if !hasVtgateDSN {
			result.PerShardProgressUnavailable = engine.PerShardUnavailableNoVtgateDSN
		} else {
			result.PerShardProgressUnavailable = engine.PerShardUnavailableNoChangeContext
		}
		e.logger.Debug("skipping per-shard progress",
			"database", req.Database,
			"has_vtgate_dsn", hasVtgateDSN,
			"has_migration_context", hasMigrationContext,
		)
	}

	// Propagate instant DDL flag to all tables. Instant DDL may complete
	// before migration context discovery, so we use the flag from deploy
	// metadata as the authoritative source.
	if meta.IsInstant {
		e.logger.Debug("marking tables as instant DDL",
			"database", req.Database,
			"table_count", len(result.Tables),
		)
		for i := range result.Tables {
			result.Tables[i].IsInstant = true
		}
	}

	return result, nil
}

// deployRequestReadError classifies a failed read of the deploy request that
// Progress follows. A deploy request PlanetScale no longer has is permanent,
// as when the server restarted with fresh LocalScale state but a stale apply
// record. A provider that could not be reached, or answered as unavailable or
// throttled, is reported as an engine.OutageError. Anything else is retryable.
func deployRequestReadError(deployRequestID uint64, err error) error {
	var psErr *ps.Error
	if errors.As(err, &psErr) && psErr.Code == ps.ErrNotFound {
		return engine.NewPermanentError("deploy request #%d not found: %w", deployRequestID, err)
	}
	if isProviderOutage(err) {
		return engine.NewOutageError(fmt.Errorf("get deploy request: %w", err))
	}
	return fmt.Errorf("get deploy request: %w", err)
}

// cancelInFlightWarnAfter is how long a deploy request may sit in
// in_progress_cancel before each progress poll warns that the cancel has not
// settled. The apply stays active for as long as the cancel is in flight, and
// nothing on SchemaBot's side ends that wait, so the warning is what makes a
// stuck cancel visible to an operator.
const cancelInFlightWarnAfter = 15 * time.Minute

const cancelInFlightTooLongLog = "deploy request cancel has not settled. The apply stays active until PlanetScale reports the deploy request cancelled or failed. Check the deploy request's deployment status in PlanetScale"

// warnOnCancelInFlightTooLong warns when a deploy request has stayed in
// in_progress_cancel for longer than cancelInFlightWarnAfter. The outcome is
// unchanged: the deploy request keeps reading as running until it settles on
// cancelled or failed. The elapsed time is measured from the deploy request's
// last update, which for a request sitting in in_progress_cancel is no
// earlier than when it entered that state, so the warning never fires early.
func (e *Engine) warnOnCancelInFlightTooLong(database string, dr *ps.DeployRequest) {
	if dr.UpdatedAt.IsZero() {
		e.logger.Debug("deploy request reports no update time; cannot tell how long its cancel has been in flight",
			"database", database,
			"deploy_request", dr.Number,
			"deployment_state", dr.DeploymentState)
		return
	}
	elapsed := e.clock().Sub(dr.UpdatedAt)
	if elapsed <= cancelInFlightWarnAfter {
		e.logger.Debug("deploy request cancel in flight",
			"database", database,
			"deploy_request", dr.Number,
			"deployment_state", dr.DeploymentState,
			"elapsed", elapsed.Round(time.Second).String())
		return
	}
	e.logger.Warn(cancelInFlightTooLongLog,
		"database", database,
		"deploy_request", dr.Number,
		"deployment_state", dr.DeploymentState,
		"elapsed", elapsed.Round(time.Second).String(),
		"warn_after", cancelInFlightWarnAfter.String())
}

// baselineContextRetention bounds how much terminal history
// captureExistingContexts keeps in the pre-deploy context baseline. SHOW
// VITESS_MIGRATIONS retains every schema change ever run against the target,
// and the baseline is persisted into durable engine resume state on every
// apply, so an unbounded capture grows linearly with the target's lifetime.
const baselineContextRetention = 24 * time.Hour

// captureExistingContexts returns the set of migration_context values currently
// in SHOW VITESS_MIGRATIONS. Used as a baseline before deploying so that new
// contexts can be identified after deploy. The baseline is bounded: contexts
// with a non-terminal row are always kept (they are live work that discovery
// must not attach to), while purely terminal history is kept only when active
// within baselineContextRetention. A terminal context that ages out and is
// later resurrected by a Vitess retry keeps its original requested_timestamp,
// so the requested-at-or-after-deploy check in selectSchemaChangeContext still
// excludes it.
func (e *Engine) captureExistingContexts(ctx context.Context, client psclient.PSClient, database string, creds *engine.Credentials) map[string]MigrationContextTimestamps {
	existing := make(map[string]MigrationContextTimestamps)
	if creds.DSN == "" {
		return existing
	}

	branch := mainBranch(creds)
	keyspaces, err := client.ListKeyspaces(ctx, &ps.ListKeyspacesRequest{
		Organization: credOrg(creds),
		Database:     database,
		Branch:       branch,
	})
	if err != nil {
		e.logger.Warn("captureExistingContexts: failed to list keyspaces", "error", err)
		return existing
	}

	cutoff := time.Now().Add(-baselineContextRetention)
	var skippedRows int
	for _, ks := range keyspaces {
		rows, err := e.showVitessMigrationsForKeyspace(ctx, creds.DSN, ks.Name, "")
		if err != nil {
			e.logger.Debug("capture existing contexts: query failed", "keyspace", ks.Name, "error", err)
			continue
		}
		for _, r := range rows {
			if r.MigrationContext == "" {
				continue
			}
			if !baselineContextRow(r, cutoff) {
				skippedRows++
				continue
			}
			existing[r.MigrationContext] = migrationRowTimestamps(r)
		}
	}

	e.logger.Info("captured schema change context baseline",
		"count", len(existing), "skipped_old_terminal_rows", skippedRows)
	return existing
}

// baselineContextRow reports whether a SHOW VITESS_MIGRATIONS row belongs in
// the pre-deploy context baseline. Non-terminal rows always do. Terminal rows
// qualify only when active at or after cutoff; a terminal row with no
// timestamps at all is kept because its age cannot be proven.
func baselineContextRow(r vitessMigrationRow, cutoff time.Time) bool {
	if !state.IsTerminalVitessState(r.Status) {
		return true
	}
	latest := latestMigrationRowTime(r)
	if latest == nil {
		return true
	}
	return !latest.Before(cutoff)
}

// latestMigrationRowTime returns the most recent of a row's requested, started,
// and completed timestamps, or nil when none is set.
func latestMigrationRowTime(r vitessMigrationRow) *time.Time {
	var latest *time.Time
	for _, ts := range []*time.Time{r.RequestedAt, r.StartedAt, r.CompletedAt} {
		if ts != nil && (latest == nil || ts.After(*latest)) {
			latest = ts
		}
	}
	return latest
}

// migrationRowTimestamps snapshots a baseline row's Vitess timestamp fields for
// durable storage. The values are diagnostic; baseline membership is keyed by
// migration_context.
func migrationRowTimestamps(row vitessMigrationRow) MigrationContextTimestamps {
	return MigrationContextTimestamps{
		RequestedTimestamp: formatMigrationTimestamp(row.RequestedAt),
		StartedTimestamp:   formatMigrationTimestamp(row.StartedAt),
		CompletedTimestamp: formatMigrationTimestamp(row.CompletedAt),
	}
}

func formatMigrationTimestamp(ts *time.Time) string {
	if ts == nil {
		return ""
	}
	return ts.UTC().Format(time.RFC3339)
}

// discoverMigrationContext finds the schema change context that this apply's
// deploy created. It collects current SHOW VITESS_MIGRATIONS rows across all
// keyspaces and selects the single non-baseline, non-terminal context via
// selectSchemaChangeContext. Returns "" when no unambiguous candidate exists
// (zero or multiple), so the caller keeps the stored identifier rather than
// attaching progress to the wrong context.
func (e *Engine) discoverMigrationContext(ctx context.Context, client psclient.PSClient, database string, creds *engine.Credentials, existingContexts map[string]MigrationContextTimestamps, deployCreatedAt time.Time) string {
	if creds.DSN == "" {
		e.logger.Debug("skipping schema change context discovery, no DSN configured")
		return ""
	}

	e.logger.Info("discovering schema change context", "database", database, "baseline_count", len(existingContexts), "deploy_created_at", deployCreatedAt)

	branch := mainBranch(creds)
	keyspaces, err := client.ListKeyspaces(ctx, &ps.ListKeyspacesRequest{
		Organization: credOrg(creds),
		Database:     database,
		Branch:       branch,
	})
	if err != nil {
		e.logger.Warn("failed to list keyspaces for schema change context discovery", "error", err)
		return ""
	}

	var rows []vitessMigrationRow
	for _, ks := range keyspaces {
		ksRows, err := e.showVitessMigrationsForKeyspace(ctx, creds.DSN, ks.Name, "")
		if err != nil {
			e.logger.Debug("failed to query schema changes for keyspace", "keyspace", ks.Name, "error", err)
			continue
		}
		rows = append(rows, ksRows...)
	}

	discovered, candidates := selectSchemaChangeContext(rows, existingContexts, deployCreatedAt)
	switch {
	case discovered != "":
		e.logger.Info("discovered schema change context", "database", database, "context", discovered)
		return discovered
	case len(candidates) > 1:
		// Multiple in-flight contexts not in the baseline, and the
		// requested-at/after-deploy tie-break could not isolate one. Attaching to
		// any one could render the wrong change's progress, so keep the stored
		// identifier.
		e.logger.Warn("multiple in-flight schema change contexts; keeping stored identifier to avoid attaching to the wrong change",
			"database", database, "candidate_count", len(candidates), "candidates", candidates)
		return ""
	case len(candidates) == 1:
		// The sole in-flight context was requested before this deploy was
		// created, so it is another change's work — typically an old change
		// resurrected by a Vitess retry. Keep the stored identifier.
		e.logger.Warn("sole in-flight schema change context predates this deploy; keeping stored identifier to avoid attaching to a resurrected change",
			"database", database, "candidate", candidates[0], "deploy_created_at", deployCreatedAt)
		return ""
	default:
		e.logger.Warn("schema change context not discovered yet", "database", database)
		return ""
	}
}

// selectSchemaChangeContext picks the schema change context created by this
// apply's deploy from a set of SHOW VITESS_MIGRATIONS rows. Candidates are the
// distinct contexts that are NOT in the pre-deploy baseline AND are still
// non-terminal — a freshly started change is queued or running, whereas the
// completed history that SHOW VITESS_MIGRATIONS retains is terminal and must be
// ignored so an empty-baseline rediscovery never attaches to an old, unrelated
// change. It returns the single context when exactly one candidate remains and
// its requested_timestamp is at or after the deploy, plus the full candidate
// list so the caller can distinguish the zero and multiple cases (both
// ambiguous, both must keep the stored identifier).
func selectSchemaChangeContext(rows []vitessMigrationRow, existingContexts map[string]MigrationContextTimestamps, deployCreatedAt time.Time) (string, []string) {
	// A context is a candidate if it is absent from the pre-deploy baseline and
	// any of its shards is still non-terminal: the change is in flight even when
	// some shards have already finished. earliestRequested tracks each candidate's
	// earliest requested_timestamp for the multi-candidate tie-break below.
	nonTerminal := make(map[string]bool)
	earliestRequested := make(map[string]*time.Time)
	for _, r := range rows {
		if r.MigrationContext == "" {
			continue
		}
		if _, inBaseline := existingContexts[r.MigrationContext]; inBaseline {
			continue
		}
		if !state.IsTerminalVitessState(r.Status) {
			nonTerminal[r.MigrationContext] = true
		}
		if earlierTime(r.RequestedAt, earliestRequested[r.MigrationContext]) {
			earliestRequested[r.MigrationContext] = r.RequestedAt
		}
	}

	candidates := make([]string, 0, len(nonTerminal))
	for c := range nonTerminal {
		candidates = append(candidates, c)
	}
	sort.Strings(candidates)

	if len(candidates) == 0 {
		return "", candidates
	}
	if len(candidates) == 1 {
		// Even a sole candidate must prove it is this deploy's work: a
		// pre-deploy change resurrected by a Vitess retry re-enters SHOW
		// VITESS_MIGRATIONS as non-terminal, and the bounded baseline no longer
		// remembers old terminal history. Retries preserve the original
		// requested_timestamp, so the requested-at-or-after-deploy check
		// excludes such a change; when the check fails, stay ambiguous so the
		// caller keeps the stored identifier.
		if requestedAtOrAfterDeploy(earliestRequested[candidates[0]], deployCreatedAt) {
			return candidates[0], candidates
		}
		return "", candidates
	}

	// More than one in-flight, non-baseline candidate. This deploy's context was
	// requested at or after the deploy was created, so prefer the earliest such
	// candidate; ties break deterministically on the context string. If no
	// candidate has a requested timestamp at/after the deploy — including when
	// timestamps are unavailable — stay ambiguous so the caller keeps the stored
	// identifier rather than attaching to the wrong change.
	best := ""
	var bestRequested *time.Time
	for _, c := range candidates {
		requested := earliestRequested[c]
		if !requestedAtOrAfterDeploy(requested, deployCreatedAt) {
			continue
		}
		if best == "" || requested.Before(*bestRequested) || (requested.Equal(*bestRequested) && c < best) {
			best = c
			bestRequested = requested
		}
	}
	if best != "" {
		return best, candidates
	}
	return "", candidates
}

// requestedAtOrAfterDeploy reports whether a candidate context's earliest
// requested_timestamp shows it was created by this apply's deploy. Vitess
// stamps requested_timestamp when a change is submitted and preserves it
// across retries, so a resurrected pre-deploy change always fails this check
// regardless of baseline membership. A nil requested timestamp proves
// nothing, and a zero deploy creation time gives the comparison no anchor —
// both fail closed so discovery keeps the stored identifier rather than
// attaching on evidence it does not have.
func requestedAtOrAfterDeploy(requested *time.Time, deployCreatedAt time.Time) bool {
	if deployCreatedAt.IsZero() {
		return false
	}
	return requested != nil && !requested.Before(deployCreatedAt)
}

// earlierTime reports whether candidate is strictly earlier than current,
// treating a nil current as "unset" (any real candidate is earlier) and a nil
// candidate as never earlier. Used to track the earliest requested_timestamp
// seen for a context.
func earlierTime(candidate, current *time.Time) bool {
	if candidate == nil {
		return false
	}
	if current == nil {
		return true
	}
	return candidate.Before(*current)
}

// migrationContextDiscoveryAttempts and migrationContextDiscoveryInterval bound
// how long discoverSchemaChangeContextWithRetry waits for Vitess to create
// migrations after a deploy request is submitted. Vitess does not always create
// them immediately, so the first poll can legitimately return nothing.
const (
	migrationContextDiscoveryAttempts = 10
	migrationContextDiscoveryInterval = 500 * time.Millisecond
)

// discoverSchemaChangeContextWithRetry polls discoverMigrationContext until a new
// Vitess context appears or the bounded attempts are exhausted. Vitess may not
// have created migrations immediately after the deploy request is submitted, so
// a single poll can miss the context. Returns "" if no new context was found
// within the window; respects ctx cancellation between attempts.
func (e *Engine) discoverSchemaChangeContextWithRetry(ctx context.Context, client psclient.PSClient, database string, creds *engine.Credentials, existingContexts map[string]MigrationContextTimestamps, deployCreatedAt time.Time) string {
	// Without a vtgate DSN there is nothing to poll; retrying would only burn the
	// discovery window on a query that can never succeed.
	if creds.DSN == "" {
		e.logger.Debug("skipping schema change context discovery, no DSN configured", "database", database)
		return ""
	}

	for attempt := range migrationContextDiscoveryAttempts {
		migrationContext := e.discoverMigrationContext(ctx, client, database, creds, existingContexts, deployCreatedAt)
		if migrationContext != "" {
			return migrationContext
		}
		if attempt < migrationContextDiscoveryAttempts-1 {
			select {
			case <-ctx.Done():
				e.logger.Debug("schema change context discovery cancelled", "database", database, "error", ctx.Err())
				return ""
			case <-time.After(migrationContextDiscoveryInterval):
			}
		}
	}
	return ""
}

// vitessMigrationRow holds a single row from SHOW VITESS_MIGRATIONS.
type vitessMigrationRow struct {
	MigrationUUID    string
	MigrationContext string
	Keyspace         string
	Shard            string
	Table            string
	Status           string // queued, running, ready_to_complete, complete, failed, cancelled
	ReadyToComplete  bool
	DDLAction        string
	Progress         int
	ETASeconds       int64
	RowsCopied       int64
	TableRows        int64
	IsImmediate      bool
	CutoverAttempts  int
	RequestedAt      *time.Time
	StartedAt        *time.Time
	CompletedAt      *time.Time
	// Message is Vitess's own account of what happened to this shard. On a
	// failed shard it carries the reason the schema change stopped, which is
	// the only place that reason exists: the deploy request reports a state
	// and no cause.
	Message string
}

// queryVitessMigrations queries SHOW VITESS_MIGRATIONS across all keyspaces via vtgate
// and aggregates per-shard results into per-table TableProgress entries. The
// last two returns are the shard failure the apply should report and whether
// there was one.
func (e *Engine) queryVitessMigrations(ctx context.Context, client psclient.PSClient, database string, creds *engine.Credentials, migrationContext string) ([]engine.TableProgress, int, shardFailure, bool) {
	branch := mainBranch(creds)
	keyspaces, err := client.ListKeyspaces(ctx, &ps.ListKeyspacesRequest{
		Organization: credOrg(creds),
		Database:     database,
		Branch:       branch,
	})
	if err != nil {
		e.logger.Warn("queryVitessMigrations: failed to list keyspaces", "error", err)
		return nil, 0, shardFailure{}, false
	}

	var allRows []vitessMigrationRow
	for _, ks := range keyspaces {
		rows, err := e.showVitessMigrationsForKeyspace(ctx, creds.DSN, ks.Name, migrationContext)
		if err != nil {
			e.logger.Error("per-shard progress query failed", "keyspace", ks.Name, "database", database, "error", err)
			continue
		}
		allRows = append(allRows, rows...)
	}

	if len(allRows) == 0 {
		return nil, 0, shardFailure{}, false
	}

	for _, r := range allRows {
		if !state.IsKnownVitessState(r.Status) {
			e.logger.Warn("unknown vitess schema change status; showing the table as running until vitess reports a known status",
				"database", database, "keyspace", r.Keyspace, "shard", r.Shard, "table", r.Table, "vitess_status", r.Status)
		}
	}

	tables, overallProgress := aggregateShardProgress(allRows)
	failed, shardFailed := failedShard(allRows)
	if !shardFailed {
		return tables, overallProgress, shardFailure{}, false
	}
	return tables, overallProgress, shardFailure{row: failed, completedShards: completedShards(allRows, failed)}, true
}

// shardFailure is the shard whose failure the apply reports, together with the
// shards of the same keyspace that already finished changing the same table. A
// change that failed on some shards and finished on others has left them with
// different schemas, which the reason has to say.
type shardFailure struct {
	row             vitessMigrationRow
	completedShards []string
}

// completedShards returns, in shard order, the shards that finished changing
// the failed shard's table in its keyspace.
func completedShards(rows []vitessMigrationRow, failed vitessMigrationRow) []string {
	var shards []string
	for _, r := range rows {
		if r.Keyspace == failed.Keyspace && r.Table == failed.Table && state.IsState(r.Status, state.Vitess.Complete) {
			shards = append(shards, r.Shard)
		}
	}
	sort.Slice(shards, func(i, j int) bool { return shardLess(shards[i], shards[j]) })
	return shards
}

// failedShard returns the shard whose failure the apply should report, or false
// when no shard failed or Vitess recorded nothing about the one that did.
// Shards that fail together almost always fail for the same reason, so the
// first failure in a stable ordering is representative, and ordering by
// keyspace, table and shard keeps successive polls reporting the same one
// rather than alternating between them.
func failedShard(rows []vitessMigrationRow) (vitessMigrationRow, bool) {
	failed := make([]vitessMigrationRow, 0, len(rows))
	for _, r := range rows {
		if state.IsState(r.Status, state.Vitess.Failed) && strings.TrimSpace(r.Message) != "" {
			failed = append(failed, r)
		}
	}
	if len(failed) == 0 {
		return vitessMigrationRow{}, false
	}
	sort.Slice(failed, func(i, j int) bool {
		if failed[i].Keyspace != failed[j].Keyspace {
			return failed[i].Keyspace < failed[j].Keyspace
		}
		if failed[i].Table != failed[j].Table {
			return failed[i].Table < failed[j].Table
		}
		return shardLess(failed[i].Shard, failed[j].Shard)
	})
	return failed[0], true
}

// showVitessMigrationsForKeyspace connects to vtgate and runs
// SHOW VITESS_MIGRATIONS FROM `<keyspace>` LIKE '<context>' for a single keyspace.
// If migrationContext is empty, returns all migrations.
func (e *Engine) showVitessMigrationsForKeyspace(ctx context.Context, dsn, keyspace, migrationContext string) ([]vitessMigrationRow, error) {
	if migrationContext != "" {
		if err := validateMigrationContext(migrationContext); err != nil {
			return nil, fmt.Errorf("validate context for keyspace %s: %w", keyspace, err)
		}
	}

	db, err := e.getVtgateDB(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("get vtgate connection for keyspace %s: %w", keyspace, err)
	}

	query := showVitessMigrationsQuery(keyspace, migrationContext)
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("show vitess_migrations for keyspace %s: %w", keyspace, err)
	}
	defer utils.CloseAndLog(rows)

	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("get columns: %w", err)
	}

	var result []vitessMigrationRow
	for rows.Next() {
		colValues := make([]sql.NullString, len(columns))
		colPtrs := make([]any, len(columns))
		for i := range colValues {
			colPtrs[i] = &colValues[i]
		}
		if err := rows.Scan(colPtrs...); err != nil {
			return nil, fmt.Errorf("scan vitess_migrations row for keyspace %s: %w", keyspace, err)
		}
		colMap := make(map[string]string)
		for i, col := range columns {
			if colValues[i].Valid {
				colMap[col] = colValues[i].String
			}
		}

		row := vitessMigrationRow{
			MigrationUUID:    colMap["migration_uuid"],
			MigrationContext: colMap["migration_context"],
			Keyspace:         colMap["keyspace"],
			Shard:            colMap["shard"],
			Table:            colMap["mysql_table"],
			Status:           colMap["migration_status"],
			ReadyToComplete:  colMap["ready_to_complete"] == "1",
			DDLAction:        colMap["ddl_action"],
			IsImmediate:      colMap["is_immediate_operation"] == "1",
			Message:          colMap["message"],
		}
		if v, err := parseProgressPercent(colMap["progress"]); err != nil {
			e.logger.Debug("parse vitess_migrations field", "field", "progress", "value", colMap["progress"], "error", err)
		} else {
			row.Progress = v
		}
		if v, err := parseInt64(colMap["eta_seconds"]); err != nil {
			e.logger.Debug("parse vitess_migrations field", "field", "eta_seconds", "value", colMap["eta_seconds"], "error", err)
		} else {
			row.ETASeconds = v
		}
		if v, err := parseInt64(colMap["rows_copied"]); err != nil {
			e.logger.Debug("parse vitess_migrations field", "field", "rows_copied", "value", colMap["rows_copied"], "error", err)
		} else {
			row.RowsCopied = v
		}
		if v, err := parseInt64(colMap["table_rows"]); err != nil {
			e.logger.Debug("parse vitess_migrations field", "field", "table_rows", "value", colMap["table_rows"], "error", err)
		} else {
			row.TableRows = v
		}
		if v, err := parseInt64(colMap["cutover_attempts"]); err == nil {
			row.CutoverAttempts = int(v)
		}

		if ts, parseErr := time.Parse("2006-01-02 15:04:05", colMap["requested_timestamp"]); parseErr == nil {
			row.RequestedAt = &ts
		}
		if ts, parseErr := time.Parse("2006-01-02 15:04:05", colMap["started_timestamp"]); parseErr == nil {
			row.StartedAt = &ts
		}
		if ts, parseErr := time.Parse("2006-01-02 15:04:05", colMap["completed_timestamp"]); parseErr == nil {
			row.CompletedAt = &ts
		}

		result = append(result, row)
	}
	return result, rows.Err()
}

// showVitessMigrationsQuery builds the SHOW VITESS_MIGRATIONS statement for one
// keyspace. The keyspace is named in the statement rather than selected with
// USE, so the query leaves no session state on the pooled vtgate connection:
// the pool is shared with other readers, and a connection handed back still
// switched to this keyspace would silently point the next reader at the wrong
// keyspace. migrationContext must already have passed validateMigrationContext.
func showVitessMigrationsQuery(keyspace, migrationContext string) string {
	query := "SHOW VITESS_MIGRATIONS FROM `" + strings.ReplaceAll(keyspace, "`", "``") + "`"
	if migrationContext != "" {
		query += " LIKE '" + migrationContext + "'"
	}
	return query
}

// validateMigrationContext rejects migration context strings containing unsafe characters.
func validateMigrationContext(s string) error {
	if strings.ContainsAny(s, "'\"\\`") {
		return fmt.Errorf("invalid context: contains unsafe characters")
	}
	return nil
}

// psDisplayMetadata projects the engine's deploy metadata into the progress
// result's display fields, so the renderer gets branch / deploy-request URL /
// instant / deferred status straight from the progress result — no core decoding
// of the opaque resume state and no engine-specific side table.
func psDisplayMetadata(meta *psMetadata) map[string]string {
	if meta == nil {
		return nil
	}
	// Allocate lazily: most polls set at least one field, but a bare metadata
	// blob should return nil without allocating on the hot progress path.
	var m map[string]string
	set := func(k, v string) {
		if m == nil {
			m = make(map[string]string, 4)
		}
		m[k] = v
	}
	if meta.BranchName != "" {
		set("branch_name", meta.BranchName)
	}
	if meta.DeployRequestURL != "" {
		set("deploy_request_url", meta.DeployRequestURL)
	}
	if meta.IsInstant {
		set("is_instant", "true")
	}
	if meta.DeferredDeploy {
		set("deferred_deploy", "true")
	}
	if meta.RevertExpiresAt != nil {
		set("revert_expires_at", meta.RevertExpiresAt.UTC().Format(time.RFC3339))
	}
	// Project per-keyspace VSchema state. A PlanetScale deploy has a single
	// VSchema phase, so every changed keyspace carries the same deploy-level
	// status; the per-keyspace shape lets engines that apply VSchema per keyspace
	// (and the renderers) track them independently.
	if changes := vschemaChangesForDisplay(meta); len(changes) > 0 {
		if encoded, err := apitypes.EncodeVSchemaChanges(changes); err != nil {
			slog.Warn("failed to encode VSchema changes for display metadata", "error", err)
		} else if encoded != "" {
			set(apitypes.VSchemaChangesMetadataKey, encoded)
		}
	}
	return m
}

// vschemaChangesForDisplay builds the per-keyspace VSchema display entries from
// stored metadata, stamping each keyspace with the deploy-level VSchema status.
func vschemaChangesForDisplay(meta *psMetadata) []apitypes.VSchemaChange {
	if len(meta.VSchemaDiffs) == 0 {
		return nil
	}
	changes := make([]apitypes.VSchemaChange, 0, len(meta.VSchemaDiffs))
	for _, d := range meta.VSchemaDiffs {
		changes = append(changes, apitypes.VSchemaChange{
			Namespace: d.Namespace,
			Status:    meta.VSchemaStatus,
			Diff:      d.Diff,
		})
	}
	return changes
}

// parseProgressPercent parses the Vitess schema_migrations.progress column,
// which is a float percentage (e.g. "54.35"), rounds it to the nearest int,
// and clamps the result to [0, 100].
func parseProgressPercent(s string) (int, error) {
	if s == "" {
		return 0, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("parse progress percent %q: %w", s, err)
	}
	pct := int(math.Round(f))
	if pct < 0 {
		return 0, nil
	}
	return min(pct, 100), nil
}

func parseInt64(s string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	return strconv.ParseInt(s, 10, 64)
}

// aggregateShardProgress groups SHOW VITESS_MIGRATIONS rows by migration_uuid
// and produces per-table progress with per-shard breakdown.
func aggregateShardProgress(rows []vitessMigrationRow) ([]engine.TableProgress, int) {
	type tableKey struct {
		keyspace string
		table    string
		uuid     string
	}
	type shardData struct {
		shard           string
		status          string
		readyToComplete bool
		progress        int
		rowsCopied      int64
		tableRows       int64
		etaSeconds      int64
		isImmediate     bool
		cutoverAttempts int
		startedAt       *time.Time
		completedAt     *time.Time
	}

	tableShards := make(map[tableKey][]shardData)
	tableOrder := make([]tableKey, 0)

	for _, r := range rows {
		key := tableKey{keyspace: r.Keyspace, table: r.Table, uuid: r.MigrationUUID}
		if _, exists := tableShards[key]; !exists {
			tableOrder = append(tableOrder, key)
		}
		tableShards[key] = append(tableShards[key], shardData{
			shard:           r.Shard,
			status:          r.Status,
			readyToComplete: r.ReadyToComplete,
			progress:        r.Progress,
			rowsCopied:      r.RowsCopied,
			tableRows:       r.TableRows,
			etaSeconds:      r.ETASeconds,
			isImmediate:     r.IsImmediate,
			cutoverAttempts: r.CutoverAttempts,
			startedAt:       r.StartedAt,
			completedAt:     r.CompletedAt,
		})
	}

	var totalRowsCopied, totalTableRows int64
	var tables []engine.TableProgress

	for _, key := range tableOrder {
		shards := tableShards[key]

		// Sort shards by Vitess key range for consistent ordering
		sort.Slice(shards, func(i, j int) bool {
			return shardLess(shards[i].shard, shards[j].shard)
		})

		var tblRowsCopied, tblTableRows, maxETA int64
		var tblProgress int
		var tblStartedAt *time.Time
		var latestCompletedAt *time.Time
		allShardsCompleted := true
		shardProgress := make([]engine.ShardProgress, len(shards))
		isInstant := true

		// Determine aggregate table state from shard states
		tableState := state.Vitess.Complete
		for i, sh := range shards {
			tblTableRows += sh.tableRows
			if sh.etaSeconds > maxETA {
				maxETA = sh.etaSeconds
			}
			if !sh.isImmediate {
				isInstant = false
			}
			// Table started_at = earliest shard started_at
			if sh.startedAt != nil && (tblStartedAt == nil || sh.startedAt.Before(*tblStartedAt)) {
				tblStartedAt = sh.startedAt
			}
			// Track latest completed_at across shards
			if sh.completedAt == nil {
				allShardsCompleted = false
			} else if latestCompletedAt == nil || sh.completedAt.After(*latestCompletedAt) {
				latestCompletedAt = sh.completedAt
			}

			// Resolve effective shard state from Vitess's authoritative readiness signal.
			// The flag can be stale on a non-terminal shard: a Vitess retry re-queues a
			// failed schema change without clearing ready_to_complete, so a retried shard
			// briefly renders as ready for cutover until Vitess recomputes the flag once
			// the copy restarts. This affects display only — apply state comes from the
			// deploy request.
			shardState := effectiveShardState(sh.status, sh.readyToComplete)

			shardPct := min(sh.progress, 100)
			shardCopied := sh.rowsCopied
			// When a shard is ready for cutover, the copy phase is complete.
			// Clamp to 100% since Vitess row counts can lag behind slightly.
			if shardState == state.Vitess.ReadyToComplete || shardState == state.Vitess.Complete {
				shardPct = 100
				if sh.tableRows > 0 && shardCopied < sh.tableRows {
					shardCopied = sh.tableRows
				}
			}

			tblRowsCopied += shardCopied

			shardProgress[i] = engine.ShardProgress{
				Shard:           sh.shard,
				State:           shardState,
				Progress:        shardPct,
				RowsCopied:      shardCopied,
				RowsTotal:       sh.tableRows,
				ETASeconds:      sh.etaSeconds,
				CutoverAttempts: sh.cutoverAttempts,
			}

			tableState = resolveTableState(tableState, shardState)
		}

		if tblTableRows > 0 {
			// rows_copied can momentarily exceed table_rows (concurrent inserts
			// during copy), so clamp to 100.
			tblProgress = min(int(tblRowsCopied*100/tblTableRows), 100)
		} else if tableState == state.Vitess.Complete || tableState == state.Vitess.ReadyToComplete {
			tblProgress = 100
		}

		totalRowsCopied += tblRowsCopied
		totalTableRows += tblTableRows

		// Table completed_at is only set when all shards have completed.
		var tblCompletedAt *time.Time
		if allShardsCompleted {
			tblCompletedAt = latestCompletedAt
		}

		tables = append(tables, engine.TableProgress{
			Namespace:   key.keyspace,
			Table:       key.table,
			State:       tableState,
			Progress:    tblProgress,
			RowsCopied:  tblRowsCopied,
			RowsTotal:   tblTableRows,
			ETASeconds:  maxETA,
			Shards:      shardProgress,
			IsInstant:   isInstant,
			StartedAt:   tblStartedAt,
			CompletedAt: tblCompletedAt,
		})
	}

	overallProgress := 0
	if totalTableRows > 0 {
		overallProgress = min(int(totalRowsCopied*100/totalTableRows), 100)
	} else if len(tables) > 0 {
		allDone := true
		for _, t := range tables {
			if t.State != state.Vitess.Complete && t.State != state.Vitess.ReadyToComplete {
				allDone = false
				break
			}
		}
		if allDone {
			overallProgress = 100
		}
	}

	return tables, overallProgress
}

// effectiveShardState resolves the state a shard is shown in. A status
// SchemaBot recognizes is resolved with the ready_to_complete flag. A status it
// does not recognize is kept as Vitess reported it, even with the flag set:
// the flag says the copy has finished, and nothing says what the unrecognized
// status means for the cutover.
func effectiveShardState(status string, readyToComplete bool) string {
	if !state.IsKnownVitessState(status) {
		return state.EffectiveVitessState(status, false)
	}
	return state.EffectiveVitessState(status, readyToComplete)
}

// resolveTableState merges a shard's state into the current table state.
// A table has one Vitess migration per shard, each in a different state.
// This picks the "worst" state so the table reflects the least-progressed shard:
//
//	failed            — any shard failed, table is failed
//	running           — at least one shard still copying rows
//	queued            — at least one shard not started, none running or failed
//	ready_to_complete — all shards done copying, waiting for cutover
//	complete          — all shards finished (initial value)
//
// A status Vitess reports that SchemaBot does not recognize counts as running:
// nothing says that shard is done, so the table must not read as complete.
func resolveTableState(tableState, shardState string) string {
	switch shardState {
	case state.Vitess.Failed, state.Vitess.Cancelled:
		return state.Vitess.Failed
	case state.Vitess.Running:
		if tableState != state.Vitess.Failed {
			return state.Vitess.Running
		}
	case state.Vitess.Queued, state.Vitess.Ready, state.Vitess.Requested:
		if tableState != state.Vitess.Failed && tableState != state.Vitess.Running {
			return state.Vitess.Queued
		}
	case state.Vitess.ReadyToComplete:
		if tableState == state.Vitess.Complete {
			return state.Vitess.ReadyToComplete
		}
	case state.Vitess.Complete:
		// A finished shard leaves the table state as the other shards set it.
	default:
		if tableState != state.Vitess.Failed {
			return state.Vitess.Running
		}
	}
	return tableState
}

// shardLess compares two Vitess shard key ranges for sorting.
func shardLess(a, b string) bool {
	aStart := ""
	bStart := ""
	if idx := strings.Index(a, "-"); idx > 0 {
		aStart = a[:idx]
	}
	if idx := strings.Index(b, "-"); idx > 0 {
		bStart = b[:idx]
	}
	if aStart == "" && bStart != "" {
		return true
	}
	if aStart != "" && bStart == "" {
		return false
	}
	return aStart < bStart
}
