package templates

import (
	"time"

	"github.com/block/schemabot/pkg/ui"
)

// previewTime is a fixed reference time used in all preview output so that
// TEMPLATES.md doesn't produce diffs on every regeneration.
var previewTime = time.Date(2026, 1, 15, 14, 30, 0, 0, time.UTC)

// previewZone is the reader's time zone in preview output: not UTC, so the
// previews show a local time with UTC beside it.
var previewZone = time.FixedZone("UTC-5", -5*60*60)

// SetPreviewMode configures the package to use fixed timestamps for
// deterministic output, and returns a function that puts the real clocks back.
func SetPreviewMode() (restore func()) {
	prevNow, prevUINow, prevZone := nowFunc, ui.NowFunc, ui.LocalZone
	nowFunc = func() time.Time { return previewTime }
	ui.NowFunc = func() time.Time { return previewTime }
	ui.LocalZone = func() *time.Location { return previewZone }
	return func() {
		nowFunc, ui.NowFunc, ui.LocalZone = prevNow, prevUINow, prevZone
	}
}

// PreviewType represents the type of preview to show.
type PreviewType string

const (
	PreviewPlan              PreviewType = "plan"
	PreviewProgress          PreviewType = "progress"
	PreviewWaitingForDeploy  PreviewType = "waiting_for_deploy"
	PreviewWaitingForCutover PreviewType = "waiting_for_cutover"
	PreviewCuttingOver       PreviewType = "cutting_over"
	PreviewCompleted         PreviewType = "completed"
	PreviewFailed            PreviewType = "failed"
	PreviewStopped           PreviewType = "stopped"
	PreviewStates            PreviewType = "states"
	PreviewLockAcquired      PreviewType = "lock_acquired"
	PreviewLockConflict      PreviewType = "lock_conflict"
	PreviewLockConflictCLI   PreviewType = "lock_conflict_cli"
	PreviewLockReleased      PreviewType = "lock_released"
	PreviewLocksList         PreviewType = "locks_list"
	PreviewNoLockFound       PreviewType = "no_lock_found"
	PreviewLockOtherType     PreviewType = "lock_other_type"
	PreviewUnlockNotOwned    PreviewType = "unlock_not_owned"
	PreviewAll               PreviewType = "all"

	// Paired aggregate previews (PR + CLI subsections under shared headings)
	PreviewCommentPlanAll      PreviewType = "comment_plan_all"       // PR: plan, multi-env, help, errors
	PreviewCommentLockingAll   PreviewType = "comment_locking_all"    // PR: blocked, unlock, no lock, in progress
	PreviewCommentApplyFlowAll PreviewType = "comment_apply_flow_all" // PR: apply plan, started, progress, completed, etc.
	PreviewCLIPlanAll          PreviewType = "cli_plan_all"           // CLI: plan, progress states, status
	PreviewCLILockingAll       PreviewType = "cli_locking_all"        // CLI: lock acquired, conflict, released, list
	PreviewCLIApplyAll         PreviewType = "cli_apply_all"          // CLI: apply watch, stop/start

	// Apply watch mode previews
	PreviewApplyWatch    PreviewType = "apply_watch"    // Running with footer controls
	PreviewApplyStopped  PreviewType = "apply_stopped"  // Stopped by user
	PreviewBranchRefresh PreviewType = "branch_refresh" // Reusing branch with --branch flag

	// Sequential mode previews (multi-table, one at a time)
	PreviewSeqPending    PreviewType = "seq_pending"    // All tables pending (just started)
	PreviewSeqFirstRun   PreviewType = "seq_first_run"  // First table running, others pending
	PreviewSeqSecondRun  PreviewType = "seq_second_run" // First complete, second running
	PreviewSeqThirdRun   PreviewType = "seq_third_run"  // First two complete, third running
	PreviewSeqAllDone    PreviewType = "seq_all_done"   // All tables completed
	PreviewSeqFirstFail  PreviewType = "seq_first_fail" // First table failed, others never started
	PreviewSeqMidFail    PreviewType = "seq_mid_fail"   // Middle table failed
	PreviewSeqStopped    PreviewType = "seq_stopped"    // User stopped mid-apply
	PreviewSequentialAll PreviewType = "sequential_all" // Show all sequential mode previews

	// Defer cutover previews (--defer-cutover / atomic mode)
	PreviewDeferRunning    PreviewType = "defer_running"  // All tables copy rows, cutover together
	PreviewDeferSingle     PreviewType = "defer_single"   // Single table waiting for cutover
	PreviewDeferWaiting    PreviewType = "defer_waiting"  // Multiple tables waiting for cutover
	PreviewDeferSeqWait    PreviewType = "defer_seq_wait" // Sequential: first complete, second waiting
	PreviewDeferStopped    PreviewType = "defer_stopped"  // Stopped mid-apply (all tables show stopped)
	PreviewDeferDetached   PreviewType = "defer_detached" // Detached state with reconnect instructions
	PreviewDeferCuttingAll PreviewType = "defer_cutting"  // Cutting over in progress
	PreviewDeferAll        PreviewType = "defer_all"      // Show all defer cutover previews

	// Stop/Start command output previews
	PreviewStopCommand  PreviewType = "stop_command"  // Output when user runs 'schemabot stop'
	PreviewStartCommand PreviewType = "start_command" // Output when user runs 'schemabot start'

	// Status previews
	PreviewStatusList         PreviewType = "status_list"          // List of active and recent applies
	PreviewStatusDeployment   PreviewType = "status_deployment"    // Deployment-scoped schema change status
	PreviewStatusHistory      PreviewType = "status_history"       // Database apply history
	PreviewPlansList          PreviewType = "plans_list"           // List of recently generated plans
	PreviewPullSchema         PreviewType = "pull_schema"          // Pulled live schema rendered as readable SQL
	PreviewPullSchemaDetailed PreviewType = "pull_schema_detailed" // Pulled live schema with the detailed catalog's estimates
	PreviewPullVitessSchema   PreviewType = "pull_schema_vitess"   // Multi-keyspace Vitess pull with VSchema artifacts

	// Rate limit previews (pull refused for exceeding a request budget)
	PreviewPullRateLimitedCaller   PreviewType = "pull_rate_limited_caller"   // CLI: caller spent its own request budget
	PreviewPullRateLimitedShared   PreviewType = "pull_rate_limited_shared"   // CLI: budget shared by every client because auth is disabled
	PreviewPullRateLimitedTarget   PreviewType = "pull_rate_limited_target"   // CLI: the target database is absorbing every client's reads
	PreviewPullRateLimitedResponse PreviewType = "pull_rate_limited_response" // API: the 429 a service caller reads off the wire
	PreviewRateLimitAll            PreviewType = "rate_limit_all"             // Show all rate limit previews

	// Pending drops previews
	PreviewPendingDropsAll PreviewType = "pending_drops_all" // CLI: the tables a database's servers hold in quarantine, and restores from it

	// Lint and unsafe previews
	PreviewLintViolations PreviewType = "lint_violations" // Lint violations output
	PreviewUnsafeBlocked  PreviewType = "unsafe_blocked"  // Unsafe changes blocked
	PreviewUnsafeAllowed  PreviewType = "unsafe_allowed"  // Unsafe changes with --allow-unsafe
	PreviewLintAll        PreviewType = "lint_all"        // All lint/unsafe previews

	// Log output mode previews (-o log)
	PreviewLogSmall    PreviewType = "log_small"    // Small/instant tables (start + complete only)
	PreviewLogLarge    PreviewType = "log_large"    // Large table with row copy heartbeats
	PreviewLogFailed   PreviewType = "log_failed"   // Failed apply with error
	PreviewLogStopped  PreviewType = "log_stopped"  // Stopped mid-apply
	PreviewLogMulti    PreviewType = "log_multi"    // Mixed: small + large tables
	PreviewLogAll      PreviewType = "log_all"      // Show all log output previews
	PreviewLogCutover  PreviewType = "log_cutover"  // Waiting for cutover + cutover
	PreviewLogDetailed PreviewType = "log_detailed" // Detailed with task_id and all fields

	// Exit context previews (printed on TUI exit)
	PreviewExitDetachMySQL  PreviewType = "exit_detach_mysql"  // MySQL apply: user detaches mid-progress
	PreviewExitDetachVitess PreviewType = "exit_detach_vitess" // Vitess apply: user detaches mid-progress
	PreviewExitErrorMySQL   PreviewType = "exit_error_mysql"   // MySQL apply: connection lost during progress
	PreviewExitErrorVitess  PreviewType = "exit_error_vitess"  // Vitess apply: connection lost during progress
	PreviewExitAll          PreviewType = "exit_all"           // Show all exit context previews

	// Comment template previews (GitHub PR comments)
	PreviewCommentPlan                         PreviewType = "comment_plan"                            // Plan comment with DDL changes + lint violations
	PreviewCommentPlanIgnoredNamespaces        PreviewType = "comment_plan_ignored_namespaces"         // Plan with namespaces withheld by ignore_namespaces
	PreviewCommentPlanUnmanagedSchema          PreviewType = "comment_plan_unmanaged_schema"           // Environment-scoped plan naming schema directories it does not manage
	PreviewCommentPlanExemptTables             PreviewType = "comment_plan_exempt_tables"              // Plan with ignored live tables disclosed
	PreviewCommentPlanUnmanagedNamespace       PreviewType = "comment_plan_unmanaged_namespace"        // PostgreSQL plan with nothing to run for a namespace whose schema directory is gone
	PreviewCommentPlanInvalidIndexUndeclared   PreviewType = "comment_plan_invalid_index_undeclared"   // PostgreSQL plan with nothing to run whose table carries an invalid index no file declares
	PreviewCommentPlanEnumLabelKept            PreviewType = "comment_plan_enum_label_kept"            // PostgreSQL plan with nothing to run that keeps a dropped enum label
	PreviewCommentPlanRollbackBlockers         PreviewType = "comment_plan_rollback_blockers"          // PostgreSQL plan whose apply cannot be rolled back, and why
	PreviewCommentPlanIgnoreTables             PreviewType = "comment_plan_ignore_tables"              // Clean plan with a live table withheld by ignore_tables
	PreviewCommentPlanIgnoreTablesSharded      PreviewType = "comment_plan_ignore_tables_sharded"      // Clean plan whose shard schemas share one ignore_tables line
	PreviewCommentPlanDropTables               PreviewType = "comment_plan_drop_tables"                // Plan dropping a leftover "_" table named by drop_tables
	PreviewCommentPlanDropTablesUnmatched      PreviewType = "comment_plan_drop_tables_unmatched"      // Clean plan whose drop_tables entry names no table
	PreviewCommentPlanWhoCanApply              PreviewType = "comment_plan_who_can_apply"              // Plan listing who can run the apply under PR command authorization
	PreviewCommentPlanColumnOnlyAlter          PreviewType = "comment_plan_column_only_alter"          // Plan whose alter is metadata-only, so no table-size section renders
	PreviewCommentPlanManyTables               PreviewType = "comment_plan_many_tables"                // Plan touching more tables than the size section lists inline
	PreviewCommentPlanCollationChanges         PreviewType = "comment_plan_collation_changes"          // Plan that moves existing columns onto another collation
	PreviewCommentPlanAcrossSchemas            PreviewType = "comment_plan_across_schemas"             // Plan changing the same tables in every schema of a database
	PreviewCommentPlanBlocked                  PreviewType = "comment_plan_blocked"                    // Plan with a statement the engine refuses (blocked verdict)
	PreviewCommentPlanBlockedPrivilege         PreviewType = "comment_plan_blocked_privilege"          // Plan with a new table whose foreign key needs a privilege the target's user lacks
	PreviewCommentPlanBlockedPostgres          PreviewType = "comment_plan_blocked_postgres"           // PostgreSQL plan with a refused statement carrying two independent causes
	PreviewCommentPlanDirect                   PreviewType = "comment_plan_direct"                     // Locked plan with a statement routed to direct execution (direct verdict)
	PreviewCommentPlanCopyDiscarded            PreviewType = "comment_plan_copy_discarded"             // Plan whose apply would throw away an unfinished copy on the target
	PreviewCommentPlanCopyDiscardedApplying    PreviewType = "comment_plan_copy_discarded_applying"    // Running apply recording the unfinished copy it threw away
	PreviewCommentPlanCopyDiscardedPaused      PreviewType = "comment_plan_copy_discarded_paused"      // Automatic apply paused because applying would throw away an unfinished copy
	PreviewCommentPlanCopyDiscardedStopped     PreviewType = "comment_plan_copy_discarded_stopped"     // A confirmed apply stopped because a copy appeared after the comment it confirmed
	PreviewCommentPlanCopyAdopted              PreviewType = "comment_plan_copy_adopted"               // Plan whose apply resumes an unfinished copy on the target
	PreviewCommentPlanCopyRunning              PreviewType = "comment_plan_copy_running"               // Plan whose apply joins a copy still being made on the target
	PreviewCommentApplyBlockedRejected         PreviewType = "comment_apply_blocked_rejected"          // Apply rejected: plan contains engine-blocked statements
	PreviewCommentPlanTenant                   PreviewType = "comment_plan_tenant"                     // Tenant-targeted plan comment
	PreviewCommentPlanEmpty                    PreviewType = "comment_plan_empty"                      // Plan comment with no changes
	PreviewCommentNoManagedSchema              PreviewType = "comment_no_managed_schema"               // No managed schema changes in current PR
	PreviewCommentChecksRefreshed              PreviewType = "comment_checks_refreshed"                // Plan on a PR with no schema changes recreated passing checks
	PreviewCommentChecksRefreshedTenant        PreviewType = "comment_checks_refreshed_tenant"         // Checks refreshed but gated on tenant deployments
	PreviewCommentReconcileInProgress          PreviewType = "comment_reconcile_in_progress"           // Empty diff with in-progress apply-owned state
	PreviewCommentReconcileCompleted           PreviewType = "comment_reconcile_completed"             // Empty diff with completed apply-owned state
	PreviewCommentMultiEnv                     PreviewType = "comment_multi_env"                       // Multi-env plan (identical, deduplicated)
	PreviewCommentMultiEnvDiff                 PreviewType = "comment_multi_env_diff"                  // Multi-env plan (different per env)
	PreviewCommentMultiEnvLint                 PreviewType = "comment_multi_env_lint"                  // Multi-env plan with lint violations
	PreviewCommentVitessPlan                   PreviewType = "comment_vitess_plan"                     // Vitess plan with keyspaces + VSchema
	PreviewCommentVitessPlanVSchemaRemoval     PreviewType = "comment_vitess_plan_vschema_removal"     // Vitess plan with unsafe VSchema removals
	PreviewCommentVitessApplyPlan              PreviewType = "comment_vitess_apply_plan"               // Locked Vitess apply-plan with options
	PreviewCommentMySQLMultiSchema             PreviewType = "comment_mysql_multi_schema"              // MySQL plan with multiple schema names
	PreviewCommentHelp                         PreviewType = "comment_help"                            // Help command reference comment
	PreviewCommentSupportChannel               PreviewType = "comment_support_channel"                 // Comment with support-channel footer
	PreviewCommentOversized                    PreviewType = "comment_oversized"                       // Notice posted in place of a comment over GitHub's size cap
	PreviewCommentErrors                       PreviewType = "comment_errors"                          // All error comment templates
	PreviewCommentUnsafeBlocked                PreviewType = "comment_unsafe_blocked"                  // Unsafe changes blocked (no --allow-unsafe)
	PreviewCommentDropColumnBlocked            PreviewType = "comment_drop_column_blocked"             // Drop column blocked with destructive-drop guidance
	PreviewCommentDropIndexBlocked             PreviewType = "comment_drop_index_blocked"              // Drop index blocked with destructive-drop guidance
	PreviewCommentLintErrorsBlocked            PreviewType = "comment_lint_errors_blocked"             // Error-severity schema lint violations block apply
	PreviewCommentApplyPlan                    PreviewType = "comment_apply_plan"                      // Locked apply-plan comment
	PreviewCommentApplyPlanOptions             PreviewType = "comment_apply_plan_options"              // Locked apply-plan with options
	PreviewCommentApplyPlanUnsafe              PreviewType = "comment_apply_plan_unsafe"               // Locked apply-plan with unsafe warning
	PreviewCommentApplyPlanDowngraded          PreviewType = "comment_apply_plan_downgraded"           // Locked apply-plan downgraded to manual confirmation
	PreviewCommentApplyPlanGainedUnsafe        PreviewType = "comment_apply_plan_gained_unsafe"        // Locked apply-plan paused on a plan that gained unsafe changes
	PreviewCommentApplyPlanUnsafeUnchecked     PreviewType = "comment_apply_plan_unsafe_unchecked"     // Locked apply-plan paused without comparing its unsafe changes
	PreviewCommentApplyPlanChangeGateRefused   PreviewType = "comment_apply_plan_change_gate_refused"  // Locked apply-plan edited after a change gate refused the apply
	PreviewCommentApplyPlanRefusalUnposted     PreviewType = "comment_apply_plan_refusal_unposted"     // Same, when the refusal comment did not post
	PreviewCommentApplyProgress                PreviewType = "comment_apply_progress"                  // Apply in progress (1 done, 1 running, 1 pending)
	PreviewCommentApplyEstimateExceeded        PreviewType = "comment_apply_estimate_exceeded"         // Apply in progress after row estimate was exceeded
	PreviewCommentApplyCompleted               PreviewType = "comment_apply_completed"                 // Apply completed (all tables done)
	PreviewCommentApplyFailed                  PreviewType = "comment_apply_failed"                    // Apply failed (1 done, 1 failed, 1 cancelled)
	PreviewCommentApplyFailedBeforeRowCopy     PreviewType = "comment_apply_failed_before_row_copy"    // Apply failed before row copy (preflight rejection, per-table error)
	PreviewCommentApplyRetrying                PreviewType = "comment_apply_retrying"                  // Apply interrupted, retrying automatically (attempt counter)
	PreviewCommentApplyRunningDegraded         PreviewType = "comment_apply_running_degraded"          // Apply still copying while a deployment has failed (In Progress (degraded))
	PreviewCommentApplyRemoteRetryablePause    PreviewType = "comment_apply_remote_retryable_pause"    // Active apply paused by a data-plane retry (Retrying derived from task rows, no attempt counter)
	PreviewCommentApplyStopped                 PreviewType = "comment_apply_stopped"                   // Apply stopped (1 done, 1 stopped)
	PreviewCommentApplyWaitingCutover          PreviewType = "comment_apply_waiting_cutover"           // Waiting for cutover (deferred, operator triggers)
	PreviewCommentApplyWaitingCutoverAutomatic PreviewType = "comment_apply_waiting_cutover_automatic" // Waiting for cutover (non-deferred, drive triggers)
	PreviewCommentApplyWaitingCutoverLanded    PreviewType = "comment_apply_waiting_cutover_landed"    // Waiting for cutover after one table has completed
	PreviewCommentApplyCuttingOver             PreviewType = "comment_apply_cutting_over"              // Cutting over

	// Multi-deployment apply comment previews (one apply fanned out across deployments)
	PreviewCommentMultiDeployInProgress PreviewType = "comment_multi_deploy_in_progress" // Barrier rollout mid-flight
	PreviewCommentMultiDeployFailed     PreviewType = "comment_multi_deploy_failed"      // Halt-on-failure: one deployment failed
	PreviewCommentMultiDeployCompleted  PreviewType = "comment_multi_deploy_completed"   // All deployments completed
	PreviewCommentMultiDeployAll        PreviewType = "comment_multi_deploy_all"         // Show all multi-deployment apply previews
	PreviewCLIMultiDeployInProgress     PreviewType = "cli_multi_deploy_in_progress"     // Barrier rollout mid-flight
	PreviewCLIMultiDeployFailed         PreviewType = "cli_multi_deploy_failed"          // Halt-on-failure: one deployment failed
	PreviewCLIMultiDeployHalted         PreviewType = "cli_multi_deploy_halted"          // Halt-on-failure while a sibling deployment is still running
	PreviewCLIMultiDeployCompleted      PreviewType = "cli_multi_deploy_completed"       // All deployments completed
	PreviewCLIMultiDeployAll            PreviewType = "cli_multi_deploy_all"             // Show all CLI multi-deployment apply previews
	PreviewCommentShardedAll            PreviewType = "comment_sharded_all"              // Show all sharded apply + plan previews
	PreviewAggregateCheckSummary        PreviewType = "aggregate_check_summary"          // Aggregate check Details summary (own databases + tenant deployments)
	PreviewAggregateCheckFileCapBlocked PreviewType = "aggregate_check_file_cap_blocked" // Failing aggregate when the PR exceeds GitHub's changed-file cap
	PreviewAggregateCheckQuotaReserved  PreviewType = "aggregate_check_quota_reserved"   // Failing aggregate when the GitHub quota reserve refused discovery reads
	PreviewCommentQuotaWait             PreviewType = "comment_quota_wait"               // PR comment command deferred until the GitHub quota resets
	PreviewAggregateCheckStopped        PreviewType = "aggregate_check_stopped"          // Aggregate check while a stopped apply holds the PR
	PreviewAggregateCheckPlanBlocked    PreviewType = "aggregate_check_plan_blocked"     // Aggregate check when the plan names a change the engine refuses to run
	PreviewAggregateCheckRollout        PreviewType = "aggregate_check_rollout"          // Aggregate check naming the targets a multi-target rollout still needs

	// Single-table apply comment previews (most common case)
	PreviewCommentSingleProgress           PreviewType = "comment_single_progress"             // Single table running
	PreviewCommentSingleComplete           PreviewType = "comment_single_complete"             // Single table completed
	PreviewCommentSingleFailed             PreviewType = "comment_single_failed"               // Single table failed
	PreviewCommentSingleStopped            PreviewType = "comment_single_stopped"              // Single table stopped
	PreviewCommentSummaryCompleted         PreviewType = "comment_summary_completed"           // Summary: completed
	PreviewCommentSummaryFailed            PreviewType = "comment_summary_failed"              // Summary: failed
	PreviewCommentSummaryStopped           PreviewType = "comment_summary_stopped"             // Summary: stopped
	PreviewCommentSummaryCompletedLarge    PreviewType = "comment_summary_completed_large"     // Summary: completed (8 tables, rollup)
	PreviewCommentSummaryDroppedTable      PreviewType = "comment_summary_dropped_table"       // Summary: completed, a dropped table kept in quarantine
	PreviewCommentSummaryVitessVSchema     PreviewType = "comment_summary_vitess_vschema"      // Summary: completed Vitess DDL + VSchema
	PreviewCommentSummaryVitessVSchemaOnly PreviewType = "comment_summary_vitess_vschema_only" // Summary: completed Vitess VSchema-only
	PreviewCommentSummaryFailedLarge       PreviewType = "comment_summary_failed_large"        // Summary: failed (8 tables, rollup)
	PreviewCommentSummaryFailedEngineLogs  PreviewType = "comment_summary_failed_engine_logs"  // Summary: failed on a data plane, with the engine-logs fold
	PreviewCommentSummaryMultiNSFailed     PreviewType = "comment_summary_multi_ns_failed"     // Summary: failed (multi-namespace)
	PreviewCommentSummaryMultiNSCompleted  PreviewType = "comment_summary_multi_ns_completed"  // Summary: completed (multi-namespace)
	PreviewCommentAll                      PreviewType = "comment_all"                         // Show all comment template previews

	// Apply command comment previews (GitHub PR apply commands)
	PreviewCommentApplyStartedType      PreviewType = "comment_apply_started"                // Apply started notification
	PreviewCommentApplyWaiting          PreviewType = "comment_apply_waiting"                // Waiting for cutover notification
	PreviewCommentUnlock                PreviewType = "comment_unlock"                       // Lock released confirmation
	PreviewCommentApplyBlocked          PreviewType = "comment_apply_blocked"                // Apply blocked by another PR
	PreviewCommentApplyBlockedCLI       PreviewType = "comment_apply_blocked_cli"            // Apply blocked by CLI session
	PreviewCommentApplyActive           PreviewType = "comment_apply_active"                 // Apply already in progress
	PreviewCommentApplyNoLock           PreviewType = "comment_apply_no_lock"                // No lock found
	PreviewCommentBaseSchemaStale       PreviewType = "comment_base_schema_stale"            // Base schema changed after PR divergence
	PreviewCommentPendingPriorTenant    PreviewType = "comment_pending_prior_tenant"         // One verified pending tenant database
	PreviewCommentBlockedByPriorCheck   PreviewType = "comment_blocked_prior_check"          // Link to the blocking check
	PreviewCommentBlockedByPriorEnv     PreviewType = "comment_blocked_prior_env"            // Blocked by staging (pending)
	PreviewCommentBlockedByPriorFailed  PreviewType = "comment_blocked_prior_env_failed"     // Blocked by staging (failed)
	PreviewCommentBlockedByPriorInProg  PreviewType = "comment_blocked_prior_env_inprogress" // Blocked by staging (in progress)
	PreviewCommentBlockedByPriorStopped PreviewType = "comment_blocked_prior_env_stopped"    // Blocked by staging (apply stopped)
	PreviewCommentReviewRequired        PreviewType = "comment_review_required"              // Review gate: approval needed
	PreviewCommentReviewGateError       PreviewType = "comment_review_gate_error"            // Review gate: fail-closed error
	PreviewCommentChecksGateNotPassing  PreviewType = "comment_checks_gate_not_passing"      // Checks gate: non-passing CI/lint
	PreviewCommentChecksGateInProgress  PreviewType = "comment_checks_gate_in_progress"      // Checks gate: CI still running
	PreviewCommentActorNotAuthorized    PreviewType = "comment_actor_not_authorized"         // Actor authorization: user is not allowed
	PreviewCommentActorAuthUnavailable  PreviewType = "comment_actor_auth_unavailable"       // Actor authorization: fail-closed error
	PreviewCommentDatabaseNotConfigured PreviewType = "comment_database_not_configured"      // Actor authorization: database not configured on this instance
	PreviewCommentStartAccepted         PreviewType = "comment_start_accepted"               // Start command accepted
	PreviewCommentStartPending          PreviewType = "comment_start_pending"                // Start command when start is already pending
	PreviewCommentCutoverAccepted       PreviewType = "comment_cutover_accepted"             // Cutover command accepted
	PreviewCommentCutoverActive         PreviewType = "comment_cutover_active"               // Cutover command when cutover is already in progress
)
