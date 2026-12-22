package commands

import (
	"fmt"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// PreviewCmd previews CLI output templates without running schema changes.
type PreviewCmd struct {
	Type string `arg:"" optional:"" help:"Preview type (run '${cli_name} preview' for valid types)"`
	Live bool   `help:"Run interactive preview for TUI preview types"`
}

// Run executes the preview command.
func (cmd *PreviewCmd) Run(g *Globals) error {
	// Pin the render clock so TEMPLATES.md doesn't change on every regeneration.
	// The rendered timestamps and the clock that durations are measured
	// against read the same instant, so a preview never shows a comment
	// updated before the apply it describes started.
	// The clocks stay pinned only while the preview renders, so nothing that
	// runs after it in the same process sees a stopped clock.
	previewNow := time.Date(2026, 3, 15, 14, 30, 0, 0, time.UTC)
	prevTimestamp, prevNow := webhooktemplates.TimestampFunc, webhooktemplates.NowFunc
	webhooktemplates.TimestampFunc = func() string { return previewNow.Format("2006-01-02 15:04:05 UTC") }
	webhooktemplates.NowFunc = func() time.Time { return previewNow }
	restoreTemplates := templates.SetPreviewMode()
	defer func() {
		webhooktemplates.TimestampFunc, webhooktemplates.NowFunc = prevTimestamp, prevNow
		restoreTemplates()
	}()

	if cmd.Type == "" {
		printPreviewUsage()
		return nil
	}
	if strings.HasPrefix(cmd.Type, "tui_") {
		return previewTUI(cmd.Type, cmd.Live)
	}

	previewType := templates.PreviewType(cmd.Type)
	switch previewType {
	// Basic types
	case templates.PreviewPlan, templates.PreviewProgress, templates.PreviewWaitingForDeploy, templates.PreviewWaitingForCutover,
		templates.PreviewCuttingOver, templates.PreviewCompleted, templates.PreviewFailed,
		templates.PreviewStopped, templates.PreviewStates:
		templates.PreviewCLIOutput(previewType)
	// Lock types
	case templates.PreviewLockAcquired, templates.PreviewLockConflict,
		templates.PreviewLockConflictCLI, templates.PreviewNoLockFound,
		templates.PreviewLockOtherType, templates.PreviewUnlockNotOwned,
		templates.PreviewLockReleased, templates.PreviewLocksList:
		templates.PreviewCLIOutput(previewType)
	// Sequential mode types
	case templates.PreviewSeqPending, templates.PreviewSeqFirstRun, templates.PreviewSeqSecondRun,
		templates.PreviewSeqThirdRun, templates.PreviewSeqAllDone, templates.PreviewSeqFirstFail,
		templates.PreviewSeqMidFail, templates.PreviewSeqStopped, templates.PreviewSequentialAll:
		templates.PreviewCLIOutput(previewType)
	// Defer cutover types (atomic mode)
	case templates.PreviewDeferRunning, templates.PreviewDeferWaiting, templates.PreviewDeferSingle,
		templates.PreviewDeferSeqWait, templates.PreviewDeferStopped, templates.PreviewDeferDetached,
		templates.PreviewDeferCuttingAll, templates.PreviewDeferAll:
		templates.PreviewCLIOutput(previewType)
	// Apply watch mode types
	case templates.PreviewApplyWatch, templates.PreviewApplyStopped, templates.PreviewBranchRefresh:
		templates.PreviewCLIOutput(previewType)
	// Stop/Start command types
	case templates.PreviewStopCommand, templates.PreviewStartCommand:
		templates.PreviewCLIOutput(previewType)
	// Status types
	case templates.PreviewStatusList, templates.PreviewStatusDeployment, templates.PreviewStatusHistory,
		templates.PreviewPlansList, templates.PreviewPullSchema, templates.PreviewPullSchemaDetailed,
		templates.PreviewPullVitessSchema:
		templates.PreviewCLIOutput(previewType)
	// Rate limit types
	case templates.PreviewPullRateLimitedCaller, templates.PreviewPullRateLimitedShared,
		templates.PreviewPullRateLimitedTarget,
		templates.PreviewPullRateLimitedResponse, templates.PreviewRateLimitAll:
		templates.PreviewCLIOutput(previewType)
	// Pending drops types
	case templates.PreviewPendingDropsAll:
		templates.PreviewCLIOutput(previewType)
	// Lint and unsafe types
	case templates.PreviewLintViolations, templates.PreviewUnsafeBlocked,
		templates.PreviewUnsafeAllowed, templates.PreviewLintAll:
		templates.PreviewCLIOutput(previewType)
	// Comment template types
	case templates.PreviewCommentPlan, templates.PreviewCommentPlanBlocked, templates.PreviewCommentPlanBlockedPrivilege,
		templates.PreviewCommentPlanBlockedPostgres,
		templates.PreviewCommentPlanIgnoredNamespaces, templates.PreviewCommentPlanExemptTables,
		templates.PreviewCommentPlanUnmanagedNamespace,
		templates.PreviewCommentPlanRollbackBlockers,
		templates.PreviewCommentPlanUnmanagedSchema,
		templates.PreviewCommentPlanIgnoreTables,
		templates.PreviewCommentPlanIgnoreTablesSharded,
		templates.PreviewCommentPlanDropTables,
		templates.PreviewCommentPlanDropTablesUnmatched,
		templates.PreviewCommentPlanWhoCanApply,
		templates.PreviewCommentPlanDirect,
		templates.PreviewCommentPlanCopyDiscarded, templates.PreviewCommentPlanCopyDiscardedApplying,
		templates.PreviewCommentPlanCopyDiscardedPaused,
		templates.PreviewCommentPlanCopyDiscardedStopped,
		templates.PreviewCommentPlanCopyAdopted, templates.PreviewCommentPlanCopyRunning,
		templates.PreviewCommentApplyBlockedRejected,
		templates.PreviewCommentPlanTenant,
		templates.PreviewCommentPlanColumnOnlyAlter, templates.PreviewCommentPlanManyTables,
		templates.PreviewCommentPlanCollationChanges, templates.PreviewCommentPlanAcrossSchemas,
		templates.PreviewCommentPlanEmpty,
		templates.PreviewCommentNoManagedSchema,
		templates.PreviewCommentReconcileInProgress,
		templates.PreviewCommentReconcileCompleted,
		templates.PreviewCommentMultiEnv, templates.PreviewCommentMultiEnvDiff,
		templates.PreviewCommentMultiEnvLint,
		templates.PreviewCommentVitessPlan, templates.PreviewCommentVitessApplyPlan,
		templates.PreviewCommentMySQLMultiSchema,
		templates.PreviewCommentHelp, templates.PreviewCommentSupportChannel, templates.PreviewCommentOversized,
		templates.PreviewCommentErrors, templates.PreviewCommentUnsafeBlocked,
		templates.PreviewCommentDropColumnBlocked, templates.PreviewCommentDropIndexBlocked,
		templates.PreviewCommentLintErrorsBlocked,
		templates.PreviewCommentApplyPlan, templates.PreviewCommentApplyPlanOptions,
		templates.PreviewCommentApplyPlanUnsafe, templates.PreviewCommentApplyPlanChangeGateRefused,
		templates.PreviewCommentApplyPlanRefusalUnposted,
		templates.PreviewCommentApplyProgress, templates.PreviewCommentApplyCompleted,
		templates.PreviewCommentApplyEstimateExceeded,
		templates.PreviewCommentApplyFailed,
		templates.PreviewCommentApplyFailedBeforeRowCopy,
		templates.PreviewCommentApplyRetrying,
		templates.PreviewCommentApplyRunningDegraded,
		templates.PreviewCommentApplyRemoteRetryablePause,
		templates.PreviewCommentApplyStopped,
		templates.PreviewCommentApplyWaitingCutover, templates.PreviewCommentApplyWaitingCutoverAutomatic,
		templates.PreviewCommentApplyWaitingCutoverLanded, templates.PreviewCommentApplyCuttingOver,
		templates.PreviewCommentMultiDeployInProgress, templates.PreviewCommentMultiDeployFailed,
		templates.PreviewCommentMultiDeployCompleted, templates.PreviewCommentMultiDeployAll,
		templates.PreviewCLIMultiDeployInProgress, templates.PreviewCLIMultiDeployFailed,
		templates.PreviewCLIMultiDeployHalted,
		templates.PreviewCLIMultiDeployCompleted, templates.PreviewCLIMultiDeployAll,
		templates.PreviewCommentShardedAll, templates.PreviewAggregateCheckSummary,
		templates.PreviewAggregateCheckFileCapBlocked, templates.PreviewAggregateCheckQuotaReserved,
		templates.PreviewCommentQuotaWait,
		templates.PreviewAggregateCheckStopped, templates.PreviewAggregateCheckPlanBlocked,
		templates.PreviewAggregateCheckRollout,
		templates.PreviewCommentSingleProgress, templates.PreviewCommentSingleComplete,
		templates.PreviewCommentSingleFailed, templates.PreviewCommentSingleStopped,
		templates.PreviewCommentSummaryCompleted, templates.PreviewCommentSummaryFailed,
		templates.PreviewCommentSummaryStopped,
		templates.PreviewCommentSummaryCompletedLarge, templates.PreviewCommentSummaryDroppedTable,
		templates.PreviewCommentSummaryVitessVSchema,
		templates.PreviewCommentSummaryVitessVSchemaOnly,
		templates.PreviewCommentSummaryFailedLarge, templates.PreviewCommentSummaryFailedEngineLogs,
		templates.PreviewCommentSummaryMultiNSFailed, templates.PreviewCommentSummaryMultiNSCompleted,
		templates.PreviewCommentAll:
		templates.PreviewCLIOutput(previewType)
	// Apply command comment types
	case templates.PreviewCommentApplyStartedType,
		templates.PreviewCommentApplyWaiting, templates.PreviewCommentUnlock,
		templates.PreviewCommentApplyBlocked, templates.PreviewCommentApplyBlockedCLI,
		templates.PreviewCommentApplyActive,
		templates.PreviewCommentApplyNoLock, templates.PreviewCommentBaseSchemaStale,
		templates.PreviewCommentPendingPriorTenant, templates.PreviewCommentBlockedByPriorCheck,
		templates.PreviewCommentChecksGateNotPassing, templates.PreviewCommentChecksGateInProgress,
		templates.PreviewCommentActorNotAuthorized, templates.PreviewCommentActorAuthUnavailable,
		templates.PreviewCommentDatabaseNotConfigured,
		templates.PreviewCommentStartAccepted, templates.PreviewCommentStartPending,
		templates.PreviewCommentCutoverAccepted, templates.PreviewCommentCutoverActive:
		templates.PreviewCLIOutput(previewType)
	// Paired aggregate types (PR + CLI subsections)
	case templates.PreviewCommentPlanAll, templates.PreviewCommentLockingAll,
		templates.PreviewCommentApplyFlowAll, templates.PreviewCLIPlanAll,
		templates.PreviewCLILockingAll, templates.PreviewCLIApplyAll:
		templates.PreviewCLIOutput(previewType)
	// Log output mode types (-o log)
	case templates.PreviewLogSmall, templates.PreviewLogLarge, templates.PreviewLogFailed,
		templates.PreviewLogStopped, templates.PreviewLogMulti, templates.PreviewLogAll,
		templates.PreviewLogCutover, templates.PreviewLogDetailed:
		previewLogOutput(previewType)
	// Exit context previews (printed on TUI exit)
	case templates.PreviewExitDetachMySQL, templates.PreviewExitDetachVitess,
		templates.PreviewExitErrorMySQL, templates.PreviewExitErrorVitess,
		templates.PreviewExitAll:
		previewExitContext(previewType)
	// Meta
	case templates.PreviewAll:
		templates.PreviewCLIOutput(previewType)
		fmt.Println()
		fmt.Println("=" + strings.Repeat("=", 70))
		fmt.Println("LOG OUTPUT MODE PREVIEWS (-o log)")
		fmt.Println("=" + strings.Repeat("=", 70))
		previewLogAll()
		fmt.Println()
		fmt.Println("=" + strings.Repeat("=", 70))
		fmt.Println("EXIT CONTEXT PREVIEWS")
		fmt.Println("=" + strings.Repeat("=", 70))
		previewExitAll()
	default:
		return fmt.Errorf("unknown preview type: %s (run '%s preview' for valid types)", cmd.Type, cliname.Name())
	}

	return nil
}

func printPreviewUsage() {
	fmt.Printf(`Preview CLI output templates without running schema changes.

Usage:
  %[1]s preview <type>

Basic Types:
  plan                  Show sample plan output
  progress              Show sample progress output (running state)
  waiting_for_deploy    Show sample waiting for deploy output (PlanetScale)
  waiting_for_cutover   Show sample waiting for cutover output
  cutting_over          Show sample cutting over output
  completed             Show sample completed output
  failed                Show sample failed output
  stopped               Show sample stopped output (mid-apply stop)
  states                Show state display formatting

Lock Types:
  lock_acquired         Show lock acquired message
  lock_conflict         Show lock conflict error
  lock_conflict_cli     Show lock conflict by CLI session
  lock_released         Show lock released messages
  locks_list            Show locks list output
  no_lock_found         Show no lock found message
  lock_other_type       Show lock exists under another database type message
  unlock_not_owned      Show unlock not owned message

Sequential Mode (multi-table, one at a time):
  seq_pending           All tables pending (just started, shows queued DDLs)
  seq_first_run         First table running, others queued
  seq_second_run        First complete, second running
  seq_third_run         First two complete, third running
  seq_all_done          All tables completed
  seq_first_fail        First table failed, others never started
  seq_mid_fail          Middle table failed
  seq_stopped           User stopped mid-apply
  sequential_all        Show all sequential mode previews

Atomic Mode (--defer-cutover flag):
  defer_running         All tables copy rows, cutover together
  defer_waiting         Multiple tables waiting for cutover
  defer_single          Single table waiting for cutover
  defer_seq_wait        Sequential: first complete, second waiting
  defer_stopped         User stopped mid-apply (all tables stopped)
  defer_detached        Detached state with reconnect instructions
  defer_cutting         Cutting over in progress
  defer_all             Show all defer cutover previews

Apply Watch Mode:
  apply_watch           Running with footer controls
  apply_stopped         Stopped by user
  branch_refresh        Reusing branch with --branch flag

Stop/Start Commands:
  stop_command          Output when user runs 'schemabot stop'
  start_command         Output when user runs 'schemabot start'

Status:
  status_list           List of active and recent applies
  status_deployment     Deployment-scoped schema change status
  status_history        Database apply history
  plans_list            List of recently generated plans
  pull_schema           Pulled live schema rendered as readable SQL
  pull_schema_detailed  Pulled live schema with the detailed catalog's estimates
  pull_schema_vitess    Multi-keyspace Vitess pull with VSchema artifacts

Rate Limits:
  pull_rate_limited_caller    Pull refused: caller spent its own request budget
  pull_rate_limited_shared    Pull refused: budget shared by every client because auth is disabled
  pull_rate_limited_target    Pull refused: target database is absorbing every client's reads
  pull_rate_limited_response  The 429 a service caller reads off the wire
  rate_limit_all              Show all rate limit previews

Pending Drops:
  pending_drops_all  The tables a database's servers hold in quarantine, and restores from it

Lint and Unsafe:
  lint_violations         Lint violations output
  unsafe_blocked        Unsafe changes blocked (need --allow-unsafe)
  unsafe_allowed        Unsafe changes with --allow-unsafe enabled
  lint_all              Show all lint/unsafe previews

Log Output Mode (-o log):
  log_small             Small/instant tables (start + complete, no progress noise)
  log_large             Large table with 30s row copy heartbeats
  log_failed            Failed apply with error details
  log_stopped           Stopped mid-apply
  log_multi             Mixed scenario: small + large tables
  log_cutover           Waiting for cutover + cutting over
  log_detailed          All fields including task_id
  log_all               Show all log output previews

Interactive TUI:
  tui_estimate_exceeded Show a TUI snapshot for an estimate-exceeded apply
  tui_multi_deploy      Show a TUI snapshot for a multi-deployment apply
  --live                Run TUI previews against a fake in-process API

Comment Templates (GitHub PR comments):
  comment_plan                  Plan comment with DDL changes + lint violations
  comment_plan_blocked          Plan with a statement the engine refuses (blocked verdict)
  comment_plan_blocked_postgres PostgreSQL plan with a refused statement carrying two causes
  comment_plan_blocked_privilege Plan with a new table whose foreign key needs a privilege the target's user lacks
  comment_plan_direct           Locked plan with a statement routed to direct execution
  comment_apply_blocked_rejected Apply rejected: plan contains engine-blocked statements
  comment_plan_tenant           Tenant-targeted plan comment
  comment_plan_empty            Plan comment with no changes
  comment_no_managed_schema     No schema files changed in current PR
  comment_reconcile_in_progress Empty diff with an in-progress apply
  comment_reconcile_completed   Empty diff with a completed apply
  comment_plan_copy_discarded   Plan whose apply would throw away an unfinished copy
  comment_plan_copy_discarded_applying Running apply recording the unfinished copy it threw away
  comment_plan_copy_discarded_paused Automatic apply paused because applying would discard a copy
  comment_plan_copy_discarded_stopped Confirmed apply stopped because a copy appeared after the comment
  comment_plan_copy_adopted     Plan whose apply resumes an unfinished copy
  comment_plan_copy_running     Plan whose apply joins a copy still being made
  comment_multi_env             Multi-env plan (identical plans, deduplicated)
  comment_multi_env_diff        Multi-env plan (different plans per environment)
  comment_multi_env_lint        Multi-env plan with lint violations
  comment_help                  Help command reference comment
  comment_support_channel       Comment with support-channel footer
  comment_errors                All error comment templates
  comment_unsafe_blocked        Unsafe changes blocked (no --allow-unsafe)
  comment_drop_column_blocked   Drop column blocked with destructive-drop guidance
  comment_drop_index_blocked    Drop index blocked with destructive-drop guidance
  comment_lint_errors_blocked   Error-severity schema lint violations block apply
  comment_single_progress       Single table: running (most common case)
  comment_single_complete       Single table: completed
  comment_single_failed         Single table: failed
  comment_single_stopped        Single table: stopped
  comment_apply_progress        Multi-table: in progress (per-table progress bars)
  comment_apply_estimate_exceeded Multi-table: running after MySQL row estimate was exceeded
  comment_apply_completed       Multi-table: completed (all tables done)
  comment_apply_failed          Multi-table: failed (with error and cancelled tables)
  comment_apply_failed_before_row_copy Multi-table: failed before row copy (preflight rejection, per-table error)
  comment_apply_retrying        Multi-table: interrupted, retrying automatically (attempt counter)
  comment_apply_remote_retryable_pause Multi-table: active apply paused by a data-plane retry (no attempt counter)
  comment_apply_stopped         Multi-table: stopped (partial progress)
  comment_apply_waiting_cutover Waiting for cutover (deferred, operator triggers)
  comment_apply_waiting_cutover_automatic Waiting for cutover (non-deferred, drive triggers)
  comment_apply_waiting_cutover_landed Waiting for cutover after one table has completed
  comment_apply_cutting_over    Cutting over
  cli_multi_deploy_in_progress  CLI multi-deployment apply in progress
  cli_multi_deploy_failed       CLI multi-deployment apply with one failed deployment
  cli_multi_deploy_completed    CLI multi-deployment apply completed
  cli_multi_deploy_all          Show all CLI multi-deployment apply previews
  comment_summary_completed       Summary: apply completed
  comment_summary_failed          Summary: apply failed (with error)
  comment_summary_stopped         Summary: apply stopped
  comment_summary_completed_large Summary: completed (8 tables, rollup format)
  comment_summary_vitess_vschema  Summary: completed Vitess DDL + VSchema
  comment_summary_vitess_vschema_only Summary: completed Vitess VSchema-only
  comment_summary_failed_large    Summary: failed (8 tables, rollup format)
  comment_summary_multi_ns_failed Summary: failed across multiple namespaces
  comment_summary_multi_ns_completed Summary: completed across multiple namespaces
  comment_all                   Show all comment template previews

Apply Command Comments (GitHub PR apply commands):
  comment_apply_plan            Apply plan with lock + confirmation footer
  comment_apply_plan_options    Apply plan with options (defer cutover, revert)
  comment_apply_plan_unsafe     Apply plan with unsafe changes warning

Apply Command Comments (GitHub PR apply commands):
  comment_apply_plan            Apply plan with lock + confirmation footer
  comment_apply_started         Apply started notification
  comment_apply_waiting         Waiting for cutover notification
  comment_unlock                Lock released confirmation
  comment_apply_blocked         Apply blocked by another PR
  comment_apply_blocked_cli     Apply blocked by CLI session
  comment_apply_active          Apply already in progress
  comment_apply_no_lock         No lock found (need apply first)
  comment_base_schema_stale     Base schema changed after PR divergence
  comment_pending_prior_tenant  One verified pending database in a tenant
  comment_blocked_prior_check   Link to the check blocking promotion
  comment_actor_not_authorized  Actor authorization denied
  comment_actor_auth_unavailable Actor authorization fail-closed error
  comment_database_not_configured Actor authorization database missing from this instance
  comment_start_accepted        Start request accepted
  comment_start_pending         Start already pending
  comment_cutover_accepted      Cutover request accepted
  comment_cutover_active        Cutover already in progress

Aggregate Types (grouped PR + CLI pairs):
  comment_plan_all              PR plan & status comments
  cli_plan_all                  CLI plan & status output
  comment_locking_all           PR locking comments
  cli_locking_all               CLI locking output
  comment_apply_flow_all        PR apply flow comments
  cli_apply_all                 CLI apply flow output

Meta:
  all                   Show all preview types

Examples:
  %[1]s preview plan
  %[1]s preview sequential_all
  %[1]s preview comment_plan_all
  %[1]s preview all
`, cliname.Name())
}
