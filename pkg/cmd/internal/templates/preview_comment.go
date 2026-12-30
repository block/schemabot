package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/webhook"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

func previewCommentErrorsOutput() {
	sections := []struct {
		name string
		fn   func() string
	}{
		{"NO CONFIG (no -d flag)", webhooktemplates.PreviewCommentErrorNoConfig},
		{"MULTIPLE DATABASES", webhooktemplates.PreviewCommentErrorMultiple},
		{"DATABASE NOT FOUND", webhooktemplates.PreviewCommentErrorNotFound},
		{"DATABASE NOT FOUND (REPOSITORY TOO LARGE TO SEARCH IN FULL)", webhooktemplates.PreviewCommentErrorNotFoundScoped},
		{"DATABASE NOT CONFIGURED", webhooktemplates.PreviewCommentErrorDatabaseNotConfigured},
		{"DATABASE NOT REGISTERED", webhooktemplates.PreviewCommentErrorDatabaseNotRegistered},
		{"DATABASES NOT REGISTERED", webhooktemplates.PreviewCommentErrorDatabasesNotRegistered},
		{"DATABASE NOT AVAILABLE TO THIS REPOSITORY", webhooktemplates.PreviewCommentErrorDatabaseRepoNotAllowed},
		{"REPOSITORY TOO LARGE TO SEARCH", webhooktemplates.PreviewCommentErrorRepositoryTruncated},
		{"INVALID CONFIG", webhooktemplates.PreviewCommentErrorInvalid},
		{"UNMANAGED SCHEMA CONFIGS NOTICE", webhooktemplates.PreviewCommentUnmanagedSchemaConfigsNotice},
		{"GENERIC ERROR", webhooktemplates.PreviewCommentErrorGeneric},
		{"AUTO-PLAN: GENERIC ERROR", webhooktemplates.PreviewCommentErrorGenericAutoPlan},
		{"NOTHING TO CANCEL", webhooktemplates.PreviewCommentNothingToCancel},
		{"NOTHING TO STOP", webhooktemplates.PreviewCommentNothingToStop},
		{"START SENT BEFORE A LATER STOP", webhooktemplates.PreviewCommentStoppedAfterStart},
		{"START SENT BEFORE A LATER STOP, ALREADY RESUMED", webhooktemplates.PreviewCommentStoppedAfterStartResumed},
		{"COMMAND OUTCOME UNKNOWN", webhooktemplates.PreviewCommentCommandOutcomeUnknown},
		{"START AFTER THE CHECKPOINT EXPIRED", webhooktemplates.PreviewCommentStartCheckpointExpired},
		{"FREEZE: APPLY REFUSED", webhooktemplates.PreviewCommentFreezeRefused},
		{"FREEZE: APPLY REFUSED BY A FREEZE OF ITS DATABASE", webhooktemplates.PreviewCommentFreezeRefusedDatabase},
		{"FREEZE: CUTOVER REFUSED BY FREEZES OF DIFFERENT PARTS", webhooktemplates.PreviewCommentFreezeRefusedParts},
		{"FREEZE: CUTOVER REFUSED BY TWO FREEZES", webhooktemplates.PreviewCommentFreezeRefusedSeveral},
		{"FREEZE: OVERRIDE REQUESTED", webhooktemplates.PreviewCommentFreezeOverrideRequested},
		{"FREEZE: APPLY-CONFIRM REFUSED", webhooktemplates.PreviewCommentFreezeApplyConfirmRefused},
		{"OVERRIDE: NO REASON", webhooktemplates.PreviewCommentOverrideReasonMissing},
		{"OVERRIDE: PLACEHOLDER LEFT IN", webhooktemplates.PreviewCommentOverrideReasonPlaceholder},
		{"OVERRIDE: REASON TOO LONG", webhooktemplates.PreviewCommentOverrideReasonTooLong},
		{"MISSING -e FLAG", webhooktemplates.PreviewCommentMissingEnv},
		{"MISSING -e FLAG ON A CONTROL COMMAND", webhooktemplates.PreviewCommentControlMissingEnv},
		{"INVALID COMMAND", webhooktemplates.PreviewCommentInvalidCmd},
	}

	for i, s := range sections {
		if i > 0 {
			fmt.Println()
		}
		fmt.Println("---", s.name, strings.Repeat("-", max(50-len(s.name), 3)))
		fmt.Println()
		fmt.Print(s.fn())
		fmt.Println()
	}
}

func previewCommentAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"PLAN COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentPlan()) }},
		{"PLAN COMMENT (COLUMN-ONLY ALTER, NO TABLE SIZES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanColumnOnlyAlter()) }},
		{"PLAN COMMENT (MANY TABLES, FOLDED TABLE SIZES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanManyTables()) }},
		{"PLAN COMMENT (COLLATION CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCollationChanges()) }},
		{"PLAN COMMENT (SAME TABLES ACROSS SCHEMAS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanAcrossSchemas()) }},
		{"PLAN COMMENT (IGNORED NAMESPACES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanIgnoredNamespaces()) }},
		{"PLAN COMMENT (UNMANAGED SCHEMA ALONGSIDE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanUnmanagedSchema()) }},
		{"PLAN COMMENT (WHO CAN APPLY)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanWhoCanApply()) }},
		{"PLAN COMMENT (EXEMPT TABLES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanExemptTables()) }},
		{"PLAN COMMENT (NO ROLLBACK)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRollbackBlockers()) }},
		{"PLAN COMMENT (IGNORE TABLES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanIgnoreTables()) }},
		{"PLAN COMMENT (IGNORE TABLES ACROSS SHARDS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanIgnoreTablesSharded()) }},
		{"PLAN COMMENT (DROP TABLES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDropTables()) }},
		{"PLAN COMMENT (DROP TABLES ENTRY NAMES NO TABLE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDropTablesUnmatched()) }},
		{"PLAN COMMENT (MANY LINT WARNINGS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanManyLintWarnings()) }},
		{"PLAN COMMENT (EXISTING PRIMARY KEY WARNING)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanPrimaryKeyWarning()) }},
		{"PLAN COMMENT (COLLATION TIE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCollationTie()) }},
		{"PLAN COMMENT (NEW PRIMARY KEY ISSUE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanPrimaryKeyIssue()) }},
		{"PLAN COMMENT (RELATED GUIDANCE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRelatedGuidance()) }},
		{"PLAN COMMENT (ENGINE-BLOCKED CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBlocked()) }},
		{"PLAN COMMENT (MISSING PRIVILEGE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBlockedPrivilege()) }},
		{"PLAN COMMENT (ENGINE-BLOCKED CHANGE, TWO CAUSES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBlockedPostgres()) }},
		{"PLAN COMMENT (ONE REFUSED STATEMENT AMONG OTHERS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBlockedOneOfSeveral()) }},
		{"PLAN COMMENT (REFUSED SCHEMA FILES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRefusedSchemaFiles()) }},
		{"PLAN COMMENT (DIRECT-EXECUTION CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDirect()) }},
		{"PLAN COMMENT (EXISTING COPY DISCARDED)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCopyDiscarded()) }},
		{"PLAN COMMENT (EXISTING COPY DISCARDED, APPLYING)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanCopyDiscardedApplying())
		}},
		{"PLAN COMMENT (EXISTING COPY DISCARDED, PAUSED)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanCopyDiscardedPaused())
		}},
		{"PLAN COMMENT (EXISTING COPY DISCARDED, CONFIRM STOPPED)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanCopyDiscardedStopped())
		}},
		{"PLAN COMMENT (EXISTING COPY ADOPTED)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCopyAdopted()) }},
		{"PLAN COMMENT (EXISTING COPY RUNNING)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCopyRunning()) }},
		{"APPLY REJECTED (ENGINE-BLOCKED CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedRejected()) }},
		{"PLAN COMMENT (TENANT TARGET)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanTenant()) }},
		{"PLAN COMMENT (NO CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanNoChanges()) }},
		{"NO SCHEMA FILES CHANGED", func() { fmt.Print(webhooktemplates.PreviewCommentNoManagedSchemaChanges()) }},
		{"NO SCHEMA FILES CHANGED (CHECKS REFRESHED)", func() { fmt.Print(webhooktemplates.PreviewCommentNoManagedSchemaChangesChecksRefreshed()) }},
		{"NO SCHEMA FILES CHANGED (GATED ON TENANTS)", func() {
			fmt.Print(webhooktemplates.PreviewCommentNoManagedSchemaChangesChecksRefreshedGatedOnTenants())
		}},
		{"RECONCILIATION REQUIRED (IN PROGRESS)", func() { fmt.Print(webhooktemplates.PreviewCommentSchemaReconciliationInProgress()) }},
		{"RECONCILIATION REQUIRED (COMPLETED)", func() { fmt.Print(webhooktemplates.PreviewCommentSchemaReconciliationCompleted()) }},
		{"PLAN NOT GENERATED (PR FROM A FORK)", func() { fmt.Print(webhooktemplates.PreviewCommentAutoPlanNotRunForFork()) }},
		{"SCHEMA CHANGE APPLY (AUTOMATIC)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlan()) }},
		{"SCHEMA CHANGE APPLY (DOWNGRADED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanDowngraded()) }},
		{"SCHEMA CHANGE APPLY (GAINED UNSAFE CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanGainedUnsafeChanges()) }},
		{"SCHEMA CHANGE APPLY (UNSAFE CHANGES NOT CHECKED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanUnsafeConsentUnchecked()) }},
		{"SCHEMA CHANGE APPLY (REFUSED BY A CHANGE GATE)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanChangeGateRefused()) }},
		{"SCHEMA CHANGE APPLY (REFUSED BY A CHANGE GATE, REFUSAL NOT POSTED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanRefusalUnposted()) }},
		{"SCHEMA CHANGE APPLY (AUTOMATIC APPLY INTERRUPTED BEFORE IT STARTED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanInterruptedAutomaticApply()) }},
		{"SCHEMA CHANGE APPLY (AUTOMATIC APPLY INTERRUPTED, PLAN WITHDRAWN)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanWithdrawnAutomaticApply()) }},
		{"SCHEMA CHANGE APPLY (UNSAFE + ALLOWED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanUnsafe()) }},
		{"UNSAFE CHANGES BLOCKED", func() { fmt.Print(webhooktemplates.PreviewCommentUnsafeBlocked()) }},
		{"DROP COLUMN BLOCKED", func() { fmt.Print(webhooktemplates.PreviewCommentDropColumnBlocked()) }},
		{"DROP INDEX BLOCKED", func() { fmt.Print(webhooktemplates.PreviewCommentDropIndexBlocked()) }},
		{"SCHEMA LINT ERRORS BLOCKED", func() { fmt.Print(webhooktemplates.PreviewCommentLintErrorsBlocked()) }},
		{"MULTI-ENV PLAN (IDENTICAL)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlan()) }},
		{"MULTI-ENV PLAN (DIFFERENT)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlanDiff()) }},
		{"MULTI-ENV PLAN (ERROR)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlanError()) }},
		{"MULTI-ENV PLAN (REFUSED STATEMENTS)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlanRefusedStatements()) }},
		{"MULTI-ENV PLAN (LINT WARNINGS)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlanLint()) }},
		{"DEPLOYMENT DRIFT (CLEAN)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDriftClean()) }},
		{"DEPLOYMENT DRIFT (CLEAN, BLOCKED)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDriftCleanBlocked()) }},
		{"DEPLOYMENT DRIFT (DETECTED)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDriftDetected()) }},
		{"DEPLOYMENT DRIFT (COULD NOT VERIFY)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDriftUnverified()) }},
		{"PLAN OF A BRANCH MISSING NEWER BASE SCHEMA CHANGES", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBaseSchemaChanged()) }},
		{"PLAN POSTED AGAIN AFTER ANOTHER APPLY CHANGED IT", func() { fmt.Print(webhooktemplates.PreviewCommentPlanReplanChanged()) }},
		{"PLAN WHOSE BASE SCHEMA COULD NOT BE CHECKED", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBaseSchemaUnverified()) }},
		{"PLAN OF A FROZEN CHANGE", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFrozen()) }},
		{"PLAN OF A CHANGE A FREEZE OF ITS DATABASE COVERS", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFrozenDatabase()) }},
		{"PLAN OF A CHANGE A SCHEDULED FREEZE COVERS", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFreezeScheduled()) }},
		{"PLAN OF A FROZEN CHANGE (APPROVAL POLICY)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFrozenApproval()) }},
		{"PLAN OF A FROZEN CHANGE WITH AN UNSAFE CHANGE", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFrozenUnsafe()) }},
		{"PLAN WHILE AN APPLY IS RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRunningApply()) }},
		{"PLAN NARROWED TO SOME SHARDS", func() { fmt.Print(webhooktemplates.PreviewCommentPlanNarrowedToShards()) }},
		{"ROLLOUT PLANS (CONVERGING)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutConverging()) }},
		{"ROLLOUT PLANS (REVIEWED TARGET ALREADY THERE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutConvergedPrimary()) }},
		{"ROLLOUT PLANS (DISTINCT PLANS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutDistinctPlans()) }},
		{"ROLLOUT PLANS (WIDE ROLLOUT)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutWide()) }},
		{"ROLLOUT PLANS (WIDE ROLLOUT, 128 TARGETS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutWider()) }},
		{"ROLLOUT PLANS (200 TARGETS, ONE ROW EACH)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutTargetRows()) }},
		{"ROLLOUT PLANS (40 TARGETS, EACH UNDER ITS OWN SCHEMA)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutOwnSchemas()) }},
		{"ROLLOUT PLANS (SEVERAL SCHEMAS ON ONE TARGET)", planShapePreview("ROLLOUT PLANS (SEVERAL SCHEMAS ON ONE TARGET)")},
		{"ROLLOUT PLANS (ONE SCHEMA PER TARGET)", planShapePreview("ROLLOUT PLANS (ONE SCHEMA PER TARGET)")},
		{"ROLLOUT PLANS (SHARDED SCHEMAS, FINDINGS ON SOME TARGETS)", planShapePreview("ROLLOUT PLANS (SHARDED SCHEMAS, FINDINGS ON SOME TARGETS)")},
		{"ROLLOUT PLANS (GROUPS THAT SHARE MOST STATEMENTS)", planShapePreview("ROLLOUT PLANS (GROUPS THAT SHARE MOST STATEMENTS)")},
		{"ROLLOUT PLANS (COPY DISCARDED ON ANOTHER TARGET, PAUSED)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanRolloutCopyDiscardedPaused())
		}},
		{"ROLLOUT PLANS (TABLE SIZES, TWO TARGETS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutTwoTargetTableSizes()) }},
		{"ROLLOUT PLANS (TABLE SIZES, THREE TARGETS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutTableSizes()) }},
		{"ROLLOUT PLANS (TABLE SIZES, REVIEWED TARGET ONLY)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanRolloutPrimaryTargetTableSizes())
		}},
		{"HELP COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentHelp()) }},
		{"SUPPORT CHANNEL FOOTER", func() { fmt.Print(webhooktemplates.PreviewCommentSupportChannel()) }},
		{"OVERSIZED COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentOversized()) }},
		{"AGENT HINT FOOTER", func() { fmt.Print(webhooktemplates.PreviewCommentAgentHint()) }},
		{"NO CONFIG (NO -D FLAG)", func() { fmt.Print(webhooktemplates.PreviewCommentErrorNoConfig()) }},
		{"MULTIPLE DATABASES", func() { fmt.Print(webhooktemplates.PreviewCommentErrorMultiple()) }},
		{"DATABASE NOT FOUND", func() { fmt.Print(webhooktemplates.PreviewCommentErrorNotFound()) }},
		{"DATABASE NOT FOUND (REPOSITORY TOO LARGE TO SEARCH IN FULL)", func() { fmt.Print(webhooktemplates.PreviewCommentErrorNotFoundScoped()) }},
		{"DATABASE NOT CONFIGURED", func() { fmt.Print(webhooktemplates.PreviewCommentErrorDatabaseNotConfigured()) }},
		{"DATABASE NOT REGISTERED", func() { fmt.Print(webhooktemplates.PreviewCommentErrorDatabaseNotRegistered()) }},
		{"DATABASES NOT REGISTERED", func() { fmt.Print(webhooktemplates.PreviewCommentErrorDatabasesNotRegistered()) }},
		{"DATABASE NOT AVAILABLE TO THIS REPOSITORY", func() { fmt.Print(webhooktemplates.PreviewCommentErrorDatabaseRepoNotAllowed()) }},
		{"REPOSITORY TOO LARGE TO SEARCH", func() { fmt.Print(webhooktemplates.PreviewCommentErrorRepositoryTruncated()) }},
		{"INVALID CONFIG", func() { fmt.Print(webhooktemplates.PreviewCommentErrorInvalid()) }},
		{"UNMANAGED SCHEMA CONFIGS NOTICE", func() { fmt.Print(webhooktemplates.PreviewCommentUnmanagedSchemaConfigsNotice()) }},
		{"GENERIC ERROR", func() { fmt.Print(webhooktemplates.PreviewCommentErrorGeneric()) }},
		{"AUTO-PLAN: GENERIC ERROR", func() { fmt.Print(webhooktemplates.PreviewCommentErrorGenericAutoPlan()) }},
		{"NOTHING TO CANCEL", func() { fmt.Print(webhooktemplates.PreviewCommentNothingToCancel()) }},
		{"NOTHING TO STOP", func() { fmt.Print(webhooktemplates.PreviewCommentNothingToStop()) }},
		{"START SENT BEFORE A LATER STOP", func() { fmt.Print(webhooktemplates.PreviewCommentStoppedAfterStart()) }},
		{"START SENT BEFORE A LATER STOP, ALREADY RESUMED", func() { fmt.Print(webhooktemplates.PreviewCommentStoppedAfterStartResumed()) }},
		{"COMMAND OUTCOME UNKNOWN", func() { fmt.Print(webhooktemplates.PreviewCommentCommandOutcomeUnknown()) }},
		{"START AFTER THE CHECKPOINT EXPIRED", func() { fmt.Print(webhooktemplates.PreviewCommentStartCheckpointExpired()) }},
		{"FREEZE: APPLY REFUSED", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeRefused()) }},
		{"FREEZE: APPLY REFUSED BY A FREEZE OF ITS DATABASE", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeRefusedDatabase()) }},
		{"FREEZE: CUTOVER REFUSED BY FREEZES OF DIFFERENT PARTS", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeRefusedParts()) }},
		{"FREEZE: CUTOVER REFUSED BY TWO FREEZES", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeRefusedSeveral()) }},
		{"FREEZE: OVERRIDE REQUESTED", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeOverrideRequested()) }},
		{"FREEZE: APPLY-CONFIRM REFUSED", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeApplyConfirmRefused()) }},
		{"OVERRIDE: NO REASON", func() { fmt.Print(webhooktemplates.PreviewCommentOverrideReasonMissing()) }},
		{"OVERRIDE: PLACEHOLDER LEFT IN", func() { fmt.Print(webhooktemplates.PreviewCommentOverrideReasonPlaceholder()) }},
		{"OVERRIDE: REASON TOO LONG", func() { fmt.Print(webhooktemplates.PreviewCommentOverrideReasonTooLong()) }},
		{"MISSING -E FLAG", func() { fmt.Print(webhooktemplates.PreviewCommentMissingEnv()) }},
		{"MISSING -E FLAG ON A CONTROL COMMAND", func() { fmt.Print(webhooktemplates.PreviewCommentControlMissingEnv()) }},
		{"INVALID COMMAND", func() { fmt.Print(webhooktemplates.PreviewCommentInvalidCmd()) }},
		{"APPLY IN PROGRESS", func() { fmt.Print(webhooktemplates.PreviewCommentApplyProgress()) }},
		{"APPLY ESTIMATE EXCEEDED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyEstimateExceeded()) }},
		{"APPLY COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyCompleted()) }},
		{"APPLY RETRYING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyRetrying()) }},
		{"APPLY RETRYING (REMOTE DATA-PLANE PAUSE)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyRemoteRetryablePause()) }},
		{"APPLY FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyFailed()) }},
		{"APPLY FAILED (BEFORE ROW COPY)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyFailedBeforeRowCopy()) }},
		{"APPLY STOPPED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyStopped()) }},
		{"APPLY WAITING FOR CUTOVER", func() { fmt.Print(webhooktemplates.PreviewCommentApplyWaitingForCutover()) }},
		{"APPLY WAITING FOR CUTOVER WHILE A FREEZE HOLDS IT", func() { fmt.Print(webhooktemplates.PreviewCommentApplyWaitingForCutoverFrozen()) }},
		{"APPLY WAITING FOR CUTOVER (AUTOMATIC)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyWaitingForCutoverAutomatic()) }},
		{"APPLY WAITING FOR CUTOVER: FIRST TABLE LANDED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyWaitingForCutoverFirstLanded()) }},
		{"APPLY CUTTING OVER", func() { fmt.Print(webhooktemplates.PreviewCommentApplyCuttingOver()) }},
		{"CUTOVER COMMAND ACCEPTED", func() { fmt.Print(webhooktemplates.PreviewCommentCutoverCommandAccepted()) }},
		{"CUTOVER COMMAND ALREADY IN PROGRESS", func() { fmt.Print(webhooktemplates.PreviewCommentCutoverCommandAlreadyInProgress()) }},
		{"RESUMED: SUPERSEDED PROGRESS COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentResumeSupersededProgress()) }},
		{"REVERT: SUPERSEDED PROGRESS COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentRevertSupersededProgress()) }},
		{"SKIP REVERT: SUPERSEDED PROGRESS COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentSkipRevertSupersededProgress()) }},
		{"CUTOVER STARTED: SUPERSEDED PROGRESS COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentCutoverCommandSupersededProgress()) }},
		{"CUTOVER COMPLETE: SUPERSEDED CUTOVER PROMPT", func() { fmt.Print(webhooktemplates.PreviewCommentCutoverSuperseded()) }},
		{"RETRY: SUPERSEDED PROGRESS COMMENT (GENERIC)", func() { fmt.Print(webhooktemplates.PreviewCommentSupersededProgress()) }},
		{"SUMMARY: COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompleted()) }},
		{"SUMMARY: FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryFailed()) }},
		{"SUMMARY: FAILED ON A DATA PLANE (ENGINE LOGS)", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryFailedEngineLogs()) }},
		{"SUMMARY: STOPPED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryStopped()) }},
		{"SUMMARY: COMPLETED (LARGE)", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompletedLarge()) }},
		{"SUMMARY: COMPLETED, DROPPED TABLE KEPT IN QUARANTINE", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompletedDroppedTable()) }},
		{"SUMMARY: VITESS DDL + VSCHEMA", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompletedVitessDDLWithVSchema()) }},
		{"SUMMARY: VITESS VSCHEMA ONLY", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompletedVitessVSchemaOnly()) }},
		{"SUMMARY: FAILED (LARGE)", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryFailedLarge()) }},
		{"SUMMARY: MULTI-NAMESPACE FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryMultiNamespaceFailed()) }},
		{"SUMMARY: MULTI-NAMESPACE COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryMultiNamespaceCompleted()) }},
		{"ROLLBACK PLAN (UNSAFE CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanUnsafe()) }},
		{"ROLLBACK PLAN (DIRECT EXECUTION)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanDirect()) }},
		{"ROLLBACK PLAN (LEAVES TABLES ALONE)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanLeavesTablesAlone()) }},
		{"ROLLBACK PLAN (RESTORES A DROPPED TABLE)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanRestores()) }},
		{"ROLLBACK PLAN (A DROPPED TABLE COMES BACK EMPTY)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanEmptyTables()) }},
		{"ROLLBACK CONFIRM: TABLES RESTORED", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackTablesRestored()) }},
		{"ROLLBACK CONFIRM: RESTORED ONLY", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackRestoredOnly()) }},
		{"ROLLBACK REJECTED (ENGINE-BLOCKED CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedRejected()) }},
		{"ROLLBACK REJECTED (KEPT ENUM LABEL)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedRejectedKeptLabel()) }},
		{"ROLLBACK CONFIRM BLOCKED (UNSAFE CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackUnsafeBlocked()) }},
		{"ROLLBACK STATUS: RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackStatus()) }},
		{"SUMMARY: ROLLBACK COMPLETE", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackSummaryCompleted()) }},
		{"SUMMARY: ROLLBACK FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackSummaryFailed()) }},
		{"ROLLBACK REFUSED: MULTIPLE TARGETS", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackOfRolloutUnsupported()) }},
		{"ROLLBACK REFUSED: PR IS MERGED", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedMergedPR()) }},
		{"ROLLBACK REFUSED: PR IS MERGED, LOCK HELD", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedMergedPRLockHeld()) }},
		{"ROLLBACK REFUSED: PR IS MERGED, LOCK UNKNOWN", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedMergedPRLockUnknown()) }},
		{"ROLLBACK: NOTHING ELSE TO ROLL BACK", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackNothingElse()) }},
		{"ROLLBACK REFUSED: NOT THE LATEST APPLY", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackNotLatestApply()) }},
	}

	for i, s := range sections {
		if i > 0 {
			fmt.Println()
		}
		fmt.Println("---", s.name, strings.Repeat("-", max(50-len(s.name), 3)))
		fmt.Println()
		s.fn()
		fmt.Println()
	}
}

// =============================================================================
// Paired Aggregate Previews (used by update-templates.sh for grouped sections)
// =============================================================================

func previewCommentPlanAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"MYSQL PLAN", func() { fmt.Print(webhooktemplates.PreviewCommentPlan()) }},
		{"MYSQL PLAN (COLUMN-ONLY ALTER, NO TABLE SIZES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanColumnOnlyAlter()) }},
		{"MYSQL PLAN (MANY TABLES, FOLDED TABLE SIZES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanManyTables()) }},
		{"MYSQL PLAN (COLLATION CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCollationChanges()) }},
		{"MYSQL PLAN (SAME TABLES ACROSS SCHEMAS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanAcrossSchemas()) }},
		{"MYSQL PLAN (PARTITIONED TABLES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanPartitionedTables()) }},
		{"MYSQL PLAN (IGNORED NAMESPACES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanIgnoredNamespaces()) }},
		{"MYSQL PLAN (UNMANAGED SCHEMA ALONGSIDE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanUnmanagedSchema()) }},
		{"MYSQL PLAN (WHO CAN APPLY)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanWhoCanApply()) }},
		{"POSTGRES PLAN (EXEMPT TABLES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanExemptTables()) }},
		{"POSTGRES PLAN (UNMANAGED NAMESPACE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanUnmanagedNamespace()) }},
		{"POSTGRES PLAN (NO CHANGES, ENUM LABEL KEPT)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanNoChangesEnumLabelKept()) }},
		{"POSTGRES PLAN (NO CHANGES, UNDECLARED INVALID INDEX)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanNoChangesInvalidIndexUndeclared()) }},
		{"POSTGRES PLAN (NO ROLLBACK)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRollbackBlockers()) }},
		{"POSTGRES PLAN (CATALOG-ONLY CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCatalogOnly()) }},
		{"POSTGRES PLAN (SET NOT NULL)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanSetNotNull()) }},
		{"POSTGRES PLAN (INVALID INDEX REBUILD)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanInvalidIndexRebuild()) }},
		{"POSTGRES PLAN (ENUM LABELS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanEnumLabels()) }},
		{"MYSQL PLAN (IGNORE TABLES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanIgnoreTables()) }},
		{"MYSQL PLAN (IGNORE TABLES ACROSS SHARDS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanIgnoreTablesSharded()) }},
		{"MYSQL PLAN (DROP TABLES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDropTables()) }},
		{"MYSQL PLAN (DROP TABLES ENTRY NAMES NO TABLE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDropTablesUnmatched()) }},
		{"MYSQL PLAN (MANY LINT WARNINGS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanManyLintWarnings()) }},
		{"MYSQL PLAN (EXISTING PRIMARY KEY WARNING)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanPrimaryKeyWarning()) }},
		{"MYSQL PLAN (COLLATION TIE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCollationTie()) }},
		{"MYSQL PLAN (NEW PRIMARY KEY ISSUE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanPrimaryKeyIssue()) }},
		{"MYSQL PLAN (RELATED GUIDANCE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRelatedGuidance()) }},
		{"MYSQL PLAN (ENGINE-BLOCKED CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBlocked()) }},
		{"MYSQL PLAN (MISSING PRIVILEGE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBlockedPrivilege()) }},
		{"POSTGRES PLAN (ENGINE-BLOCKED CHANGE, TWO CAUSES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBlockedPostgres()) }},
		{"POSTGRES PLAN (ONE REFUSED STATEMENT AMONG OTHERS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBlockedOneOfSeveral()) }},
		{"POSTGRES PLAN (REFUSED SCHEMA FILES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRefusedSchemaFiles()) }},
		{"MYSQL PLAN (DIRECT-EXECUTION CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDirect()) }},
		{"MYSQL PLAN (UNSAFE CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanUnsafe()) }},
		{"MYSQL PLAN (MANY UNSAFE CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanManyUnsafeChanges()) }},
		{"MYSQL PLAN (CHANGE ATTRIBUTED TO ANOTHER PR)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanAttributedChange()) }},
		{"MYSQL PLAN (EXISTING COPY DISCARDED)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCopyDiscarded()) }},
		{"MYSQL PLAN (EXISTING COPY DISCARDED, APPLYING)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanCopyDiscardedApplying())
		}},
		{"MYSQL PLAN (EXISTING COPY DISCARDED, PAUSED)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanCopyDiscardedPaused())
		}},
		{"MYSQL PLAN (EXISTING COPY DISCARDED, CONFIRM STOPPED)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanCopyDiscardedStopped())
		}},
		{"MYSQL PLAN (EXISTING COPY ADOPTED)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCopyAdopted()) }},
		{"MYSQL PLAN (EXISTING COPY RUNNING)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanCopyRunning()) }},
		{"APPLY REJECTED (ENGINE-BLOCKED CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedRejected()) }},
		{"MYSQL PLAN (TENANT TARGET)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanTenant()) }},
		{"MYSQL PLAN (NO CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanNoChanges()) }},
		{"NO SCHEMA FILES CHANGED", func() { fmt.Print(webhooktemplates.PreviewCommentNoManagedSchemaChanges()) }},
		{"NO SCHEMA FILES CHANGED (CHECKS REFRESHED)", func() { fmt.Print(webhooktemplates.PreviewCommentNoManagedSchemaChangesChecksRefreshed()) }},
		{"NO SCHEMA FILES CHANGED (GATED ON TENANTS)", func() {
			fmt.Print(webhooktemplates.PreviewCommentNoManagedSchemaChangesChecksRefreshedGatedOnTenants())
		}},
		{"RECONCILIATION REQUIRED (IN PROGRESS)", func() { fmt.Print(webhooktemplates.PreviewCommentSchemaReconciliationInProgress()) }},
		{"RECONCILIATION REQUIRED (COMPLETED)", func() { fmt.Print(webhooktemplates.PreviewCommentSchemaReconciliationCompleted()) }},
		{"PLAN NOT GENERATED (PR FROM A FORK)", func() { fmt.Print(webhooktemplates.PreviewCommentAutoPlanNotRunForFork()) }},
		{"VITESS PLAN", func() { fmt.Print(webhooktemplates.PreviewCommentVitessPlan()) }},
		{"VITESS PLAN: VSCHEMA REMOVAL (UNSAFE)", func() { fmt.Print(webhooktemplates.PreviewCommentVitessPlanVSchemaRemoval()) }},
		{"POSTGRES PLAN", func() { fmt.Print(webhooktemplates.PreviewCommentPostgresPlan()) }},
		{"SCHEMA CHANGE APPLY (LOCKED + OPTIONS)", func() { fmt.Print(webhooktemplates.PreviewCommentVitessApplyPlan()) }},
		{"MYSQL MULTI-SCHEMA PLAN", func() { fmt.Print(webhooktemplates.PreviewCommentMySQLMultiSchema()) }},
		{"MULTI-ENV PLAN (IDENTICAL)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlan()) }},
		{"MULTI-ENV PLAN (DIFFERENT)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlanDiff()) }},
		{"MULTI-ENV PLAN (ERROR)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlanError()) }},
		{"MULTI-ENV PLAN (REFUSED STATEMENTS)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlanRefusedStatements()) }},
		{"MULTI-ENV PLAN (LINT WARNINGS)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiEnvPlanLint()) }},
		{"DEPLOYMENT DRIFT (CLEAN)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDriftClean()) }},
		{"DEPLOYMENT DRIFT (CLEAN, BLOCKED)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDriftCleanBlocked()) }},
		{"DEPLOYMENT DRIFT (DETECTED)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDriftDetected()) }},
		{"DEPLOYMENT DRIFT (COULD NOT VERIFY)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanDriftUnverified()) }},
		{"PLAN OF A BRANCH MISSING NEWER BASE SCHEMA CHANGES", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBaseSchemaChanged()) }},
		{"PLAN POSTED AGAIN AFTER ANOTHER APPLY CHANGED IT", func() { fmt.Print(webhooktemplates.PreviewCommentPlanReplanChanged()) }},
		{"PLAN WHOSE BASE SCHEMA COULD NOT BE CHECKED", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBaseSchemaUnverified()) }},
		{"PLAN OF A FROZEN CHANGE", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFrozen()) }},
		{"PLAN OF A CHANGE A FREEZE OF ITS DATABASE COVERS", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFrozenDatabase()) }},
		{"PLAN OF A CHANGE A SCHEDULED FREEZE COVERS", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFreezeScheduled()) }},
		{"PLAN OF A FROZEN CHANGE (APPROVAL POLICY)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFrozenApproval()) }},
		{"PLAN OF A FROZEN CHANGE WITH AN UNSAFE CHANGE", func() { fmt.Print(webhooktemplates.PreviewCommentPlanFrozenUnsafe()) }},
		{"PLAN WHILE AN APPLY IS RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRunningApply()) }},
		{"PLAN NARROWED TO SOME SHARDS", func() { fmt.Print(webhooktemplates.PreviewCommentPlanNarrowedToShards()) }},
		{"ROLLOUT PLANS (CONVERGING)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutConverging()) }},
		{"ROLLOUT PLANS (REVIEWED TARGET ALREADY THERE)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutConvergedPrimary()) }},
		{"ROLLOUT PLANS (DISTINCT PLANS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutDistinctPlans()) }},
		{"ROLLOUT PLANS (WIDE ROLLOUT)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutWide()) }},
		{"ROLLOUT PLANS (WIDE ROLLOUT, 128 TARGETS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutWider()) }},
		{"ROLLOUT PLANS (200 TARGETS, ONE ROW EACH)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutTargetRows()) }},
		{"ROLLOUT PLANS (40 TARGETS, EACH UNDER ITS OWN SCHEMA)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutOwnSchemas()) }},
		{"ROLLOUT PLANS (SEVERAL SCHEMAS ON ONE TARGET)", planShapePreview("ROLLOUT PLANS (SEVERAL SCHEMAS ON ONE TARGET)")},
		{"ROLLOUT PLANS (ONE SCHEMA PER TARGET)", planShapePreview("ROLLOUT PLANS (ONE SCHEMA PER TARGET)")},
		{"ROLLOUT PLANS (SHARDED SCHEMAS, FINDINGS ON SOME TARGETS)", planShapePreview("ROLLOUT PLANS (SHARDED SCHEMAS, FINDINGS ON SOME TARGETS)")},
		{"ROLLOUT PLANS (GROUPS THAT SHARE MOST STATEMENTS)", planShapePreview("ROLLOUT PLANS (GROUPS THAT SHARE MOST STATEMENTS)")},
		{"ROLLOUT PLANS (COPY DISCARDED ON ANOTHER TARGET, PAUSED)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanRolloutCopyDiscardedPaused())
		}},
		{"ROLLOUT PLANS (TABLE SIZES, TWO TARGETS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutTwoTargetTableSizes()) }},
		{"ROLLOUT PLANS (TABLE SIZES, THREE TARGETS)", func() { fmt.Print(webhooktemplates.PreviewCommentPlanRolloutTableSizes()) }},
		{"ROLLOUT PLANS (TABLE SIZES, REVIEWED TARGET ONLY)", func() {
			fmt.Print(webhooktemplates.PreviewCommentPlanRolloutPrimaryTargetTableSizes())
		}},
		{"DROP COLUMN BLOCKED", func() { fmt.Print(webhooktemplates.PreviewCommentDropColumnBlocked()) }},
		{"DROP INDEX BLOCKED", func() { fmt.Print(webhooktemplates.PreviewCommentDropIndexBlocked()) }},
		{"SCHEMA LINT ERRORS BLOCKED", func() { fmt.Print(webhooktemplates.PreviewCommentLintErrorsBlocked()) }},
		{"HELP COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentHelp()) }},
		{"SUPPORT CHANNEL FOOTER", func() { fmt.Print(webhooktemplates.PreviewCommentSupportChannel()) }},
		{"OVERSIZED COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentOversized()) }},
		{"AGENT HINT FOOTER", func() { fmt.Print(webhooktemplates.PreviewCommentAgentHint()) }},
		{"NO CONFIG (NO -D FLAG)", func() { fmt.Print(webhooktemplates.PreviewCommentErrorNoConfig()) }},
		{"MULTIPLE DATABASES", func() { fmt.Print(webhooktemplates.PreviewCommentErrorMultiple()) }},
		{"DATABASE NOT FOUND", func() { fmt.Print(webhooktemplates.PreviewCommentErrorNotFound()) }},
		{"DATABASE NOT FOUND (REPOSITORY TOO LARGE TO SEARCH IN FULL)", func() { fmt.Print(webhooktemplates.PreviewCommentErrorNotFoundScoped()) }},
		{"DATABASE NOT CONFIGURED", func() { fmt.Print(webhooktemplates.PreviewCommentErrorDatabaseNotConfigured()) }},
		{"DATABASE NOT REGISTERED", func() { fmt.Print(webhooktemplates.PreviewCommentErrorDatabaseNotRegistered()) }},
		{"DATABASES NOT REGISTERED", func() { fmt.Print(webhooktemplates.PreviewCommentErrorDatabasesNotRegistered()) }},
		{"DATABASE NOT AVAILABLE TO THIS REPOSITORY", func() { fmt.Print(webhooktemplates.PreviewCommentErrorDatabaseRepoNotAllowed()) }},
		{"REPOSITORY TOO LARGE TO SEARCH", func() { fmt.Print(webhooktemplates.PreviewCommentErrorRepositoryTruncated()) }},
		{"INVALID CONFIG", func() { fmt.Print(webhooktemplates.PreviewCommentErrorInvalid()) }},
		{"UNMANAGED SCHEMA CONFIGS NOTICE", func() { fmt.Print(webhooktemplates.PreviewCommentUnmanagedSchemaConfigsNotice()) }},
		{"GENERIC ERROR", func() { fmt.Print(webhooktemplates.PreviewCommentErrorGeneric()) }},
		{"AUTO-PLAN: GENERIC ERROR", func() { fmt.Print(webhooktemplates.PreviewCommentErrorGenericAutoPlan()) }},
		{"NOTHING TO CANCEL", func() { fmt.Print(webhooktemplates.PreviewCommentNothingToCancel()) }},
		{"NOTHING TO STOP", func() { fmt.Print(webhooktemplates.PreviewCommentNothingToStop()) }},
		{"START SENT BEFORE A LATER STOP", func() { fmt.Print(webhooktemplates.PreviewCommentStoppedAfterStart()) }},
		{"START SENT BEFORE A LATER STOP, ALREADY RESUMED", func() { fmt.Print(webhooktemplates.PreviewCommentStoppedAfterStartResumed()) }},
		{"COMMAND OUTCOME UNKNOWN", func() { fmt.Print(webhooktemplates.PreviewCommentCommandOutcomeUnknown()) }},
		{"START AFTER THE CHECKPOINT EXPIRED", func() { fmt.Print(webhooktemplates.PreviewCommentStartCheckpointExpired()) }},
		{"FREEZE: APPLY REFUSED", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeRefused()) }},
		{"FREEZE: APPLY REFUSED BY A FREEZE OF ITS DATABASE", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeRefusedDatabase()) }},
		{"FREEZE: CUTOVER REFUSED BY FREEZES OF DIFFERENT PARTS", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeRefusedParts()) }},
		{"FREEZE: CUTOVER REFUSED BY TWO FREEZES", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeRefusedSeveral()) }},
		{"FREEZE: OVERRIDE REQUESTED", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeOverrideRequested()) }},
		{"FREEZE: APPLY-CONFIRM REFUSED", func() { fmt.Print(webhooktemplates.PreviewCommentFreezeApplyConfirmRefused()) }},
		{"OVERRIDE: NO REASON", func() { fmt.Print(webhooktemplates.PreviewCommentOverrideReasonMissing()) }},
		{"OVERRIDE: PLACEHOLDER LEFT IN", func() { fmt.Print(webhooktemplates.PreviewCommentOverrideReasonPlaceholder()) }},
		{"OVERRIDE: REASON TOO LONG", func() { fmt.Print(webhooktemplates.PreviewCommentOverrideReasonTooLong()) }},
		{"MISSING -E FLAG", func() { fmt.Print(webhooktemplates.PreviewCommentMissingEnv()) }},
		{"MISSING -E FLAG ON A CONTROL COMMAND", func() { fmt.Print(webhooktemplates.PreviewCommentControlMissingEnv()) }},
		{"INVALID COMMAND", func() { fmt.Print(webhooktemplates.PreviewCommentInvalidCmd()) }},
	}
	printSections(sections)
}

func previewCommentLockingAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"UNLOCK SUCCESS", func() { fmt.Print(webhooktemplates.PreviewCommentUnlockSuccess()) }},
		{"UNLOCK SUCCESS (APPLIED CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentUnlockAppliedChange()) }},
		{"UNLOCK SUCCESS (ROLLBACK KEPT A TYPE)", func() { fmt.Print(webhooktemplates.PreviewCommentUnlockRollbackKept()) }},
		{"NO LOCK FOUND", func() { fmt.Print(webhooktemplates.PreviewCommentApplyConfirmNoLock()) }},
	}
	printSections(sections)
}

func previewCommentApplyFlowAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"SCHEMA CHANGE APPLY (AUTOMATIC)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlan()) }},
		{"SCHEMA CHANGE APPLY (WITH OPTIONS)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanOptions()) }},
		{"SCHEMA CHANGE APPLY (DOWNGRADED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanDowngraded()) }},
		{"SCHEMA CHANGE APPLY (GAINED UNSAFE CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanGainedUnsafeChanges()) }},
		{"SCHEMA CHANGE APPLY (UNSAFE CHANGES NOT CHECKED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanUnsafeConsentUnchecked()) }},
		{"SCHEMA CHANGE APPLY (REFUSED BY A CHANGE GATE)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanChangeGateRefused()) }},
		{"SCHEMA CHANGE APPLY (REFUSED BY A CHANGE GATE, REFUSAL NOT POSTED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanRefusalUnposted()) }},
		{"SCHEMA CHANGE APPLY (AUTOMATIC APPLY INTERRUPTED BEFORE IT STARTED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanInterruptedAutomaticApply()) }},
		{"SCHEMA CHANGE APPLY (AUTOMATIC APPLY INTERRUPTED, PLAN WITHDRAWN)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPlanWithdrawnAutomaticApply()) }},
		{"SCHEMA CHANGE APPLY (VITESS + OPTIONS)", func() { fmt.Print(webhooktemplates.PreviewCommentVitessApplyPlan()) }},
		{"APPLY STARTED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyStarted()) }},
		// Blocked applies: the apply command was rejected before starting
		{"APPLY BLOCKED BY OTHER PR", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByOtherPR()) }},
		{"APPLY BLOCKED BY CLI", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByCLI()) }},
		{"APPLY BLOCKED: ALREADY IN PROGRESS", func() { fmt.Print(webhooktemplates.PreviewCommentApplyInProgress()) }},
		{"APPLY BLOCKED: ALREADY APPLYING THE LATEST COMMIT", func() { fmt.Print(webhooktemplates.PreviewCommentApplyInProgressLatestCommit()) }},
		{"APPLY BLOCKED: PR CLOSED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedClosedPR()) }},
		{"APPLY BLOCKED: PR MERGED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedMergedPR()) }},
		{"APPLY BLOCKED: PR DRAFT", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedDraftPR()) }},
		{"PLAN BLOCKED: PR FROM A FORK", func() { fmt.Print(webhooktemplates.PreviewCommentPlanBlockedForkPR()) }},
		{"APPLY BLOCKED: PR FROM A FORK", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedForkPR()) }},
		{"APPLY BLOCKED: BASE SCHEMA CHANGED SINCE PR DIVERGED", func() { fmt.Print(webhooktemplates.PreviewCommentBaseSchemaFreshnessRejected()) }},
		{"APPLY BLOCKED: SYMLINK TARGET CHANGED SINCE PR DIVERGED", func() {
			fmt.Print(webhooktemplates.PreviewCommentBaseSchemaFreshnessRejectedLinkTarget())
		}},
		{"APPLY BLOCKED: SHARED SCHEMA CHANGED SINCE PR DIVERGED", func() {
			fmt.Print(webhooktemplates.PreviewCommentBaseSchemaFreshnessRejectedSharedSchemaPeer())
		}},
		{"APPLY BLOCKED: SCHEMA STALE (NEW COMMITS)", func() { fmt.Print(webhooktemplates.PreviewCommentStaleSchemaRejected()) }},
		{"APPLY-CONFIRM BLOCKED: SCHEMA STALE (NEW COMMITS)", func() {
			fmt.Print(webhooktemplates.PreviewCommentApplyConfirmStaleSchemaRejected())
		}},
		{"APPLY BLOCKED: CONFIRMED PLAN STALE", func() { fmt.Print(webhooktemplates.PreviewCommentStalePlanRejected()) }},
		{"APPLY-CONFIRM REFUSED: PLAN IS FOR ANOTHER ENVIRONMENT", func() {
			fmt.Print(webhooktemplates.PreviewCommentConfirmationPlanForOtherEnvironment())
		}},
		{"APPLY-CONFIRM REFUSED: PLAN CANNOT BE LOADED", func() {
			fmt.Print(webhooktemplates.PreviewCommentConfirmationPlanUnavailable())
		}},
		{"APPLY-CONFIRM REFUSED: PRIMARY TARGET CHANGED", func() {
			fmt.Print(webhook.PreviewConfirmationPrimaryTargetChanged())
		}},
		{"APPLY BLOCKED BY PRIOR ENV (PENDING)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByPriorEnv()) }},
		{"APPLY BLOCKED BY PRIOR ENV (ONE TENANT DATABASE)", func() { fmt.Print(webhooktemplates.PreviewCommentPendingPriorTenant()) }},
		{"APPLY BLOCKED BY PRIOR ENV (CHECK LINK)", func() { fmt.Print(webhooktemplates.PreviewCommentBlockedByPriorCheck()) }},
		{"APPLY BLOCKED BY PRIOR ENV (FAILED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByPriorEnvFailed()) }},
		{"APPLY BLOCKED BY PRIOR ENV (IN PROGRESS)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByPriorEnvInProgress()) }},
		{"APPLY BLOCKED BY PRIOR ENV (NOT YET ON LATEST COMMIT)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByPriorEnvNotOnHead()) }},
		{"APPLY BLOCKED BY PRIOR ENV (STOPPED)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByStoppedPriorEnvApply()) }},
		{"APPLY BLOCKED: PRIOR ENV CHECK MISSING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByMissingPriorEnvCheck()) }},
		{"APPLY BLOCKED: PRIOR ENV CHECK ON ANOTHER COMMIT", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByStalePriorEnvCheck()) }},
		{"APPLY BLOCKED: PRIOR ENV CHECK READ ERROR", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByPriorEnvCheckError()) }},
		{"APPLY BLOCKED: PRIOR ENV CHECK UNTRUSTED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByUntrustedPriorEnvCheck()) }},
		{"APPLY BLOCKED: ENVIRONMENT NOT IN PROMOTION ORDER", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByUnlistedEnvironment()) }},
		{"APPLY BLOCKED: REVIEW REQUIRED", func() { fmt.Print(webhooktemplates.PreviewCommentReviewRequired()) }},
		{"APPLY BLOCKED: REVIEW REQUIRED (NO OPERATORS)", func() { fmt.Print(webhooktemplates.PreviewCommentReviewRequiredNoOperators()) }},
		{"APPLY BLOCKED: REVIEW REQUIRED (APPROVER NOT AUTHORIZED)", func() { fmt.Print(webhooktemplates.PreviewCommentReviewRequiredUnauthorizedApprover()) }},
		{"APPLY BLOCKED: REVIEW REQUIRED (APPROVAL ON AN EARLIER COMMIT)", func() { fmt.Print(webhooktemplates.PreviewCommentReviewRequiredStaleApproval()) }},
		{"APPLY BLOCKED: REVIEW REQUIRED (APPROVAL ON AN EARLIER COMMIT, PR TARGETS ANOTHER BRANCH)", func() { fmt.Print(webhooktemplates.PreviewCommentReviewRequiredStaleApprovalOtherBranch()) }},
		{"APPLY BLOCKED: REVIEW REQUIRED (UNCHANGED FILE, CHANGED BASE)", func() { fmt.Print(webhooktemplates.PreviewCommentReviewRequiredChangedBase()) }},
		{"APPLY BLOCKED: REVIEW GATE ERROR (FAIL-CLOSED)", func() { fmt.Print(webhooktemplates.PreviewCommentReviewGateError()) }},
		{"APPLY BLOCKED: REVIEW GATE ERROR (APPROVAL NOT COMPARABLE)", func() { fmt.Print(webhooktemplates.PreviewCommentReviewGateErrorApprovalNotComparable()) }},
		{"APPLY BLOCKED: CHECKS NOT PASSING", func() {
			fmt.Print(webhooktemplates.RenderApplyBlockedByNonPassingChecks("staging", []webhooktemplates.BlockingCheck{
				{Name: "CI / unit-tests", State: "failure"},
				{Name: "CI / lint", State: "timed_out"},
			}))
		}},
		{"APPLY BLOCKED: CHECKS IN PROGRESS", func() {
			fmt.Print(webhooktemplates.RenderApplyBlockedByInProgressChecks("staging", []webhooktemplates.BlockingCheck{
				{Name: "CI / unit-tests", State: "in_progress"},
				{Name: "CI / integration-tests", State: "queued"},
			}, nil))
		}},
		{"APPLY BLOCKED: CHECK STATUS READ ERROR", func() { fmt.Print(webhooktemplates.PreviewCommentApplyBlockedByCheckStatusError()) }},
		{"APPLY BLOCKED: ACTOR NOT AUTHORIZED", func() { fmt.Print(webhooktemplates.PreviewCommentPRCommandNotAuthorized()) }},
		{"ACTOR AUTHORIZATION: UNAVAILABLE", func() { fmt.Print(webhooktemplates.PreviewCommentPRCommandAuthorizationUnavailable()) }},
		{"ACTOR AUTHORIZATION: DATABASE NOT CONFIGURED", func() { fmt.Print(webhooktemplates.PreviewCommentPRCommandDatabaseNotConfigured()) }},
		// Single-table (most common case)
		{"SINGLE TABLE: RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentApplySingleProgress()) }},
		{"SINGLE TABLE: COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentApplySingleCompleted()) }},
		{"SINGLE TABLE: FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentApplySingleFailed()) }},
		{"SINGLE TABLE: STOPPED", func() { fmt.Print(webhooktemplates.PreviewCommentApplySingleStopped()) }},
		// Multi-table sequential progression
		{"ALL PENDING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyAllPending()) }},
		{"FIRST TABLE RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyFirstRunning()) }},
		{"SECOND TABLE RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyProgress()) }},
		{"SECOND TABLE ESTIMATE EXCEEDED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyEstimateExceeded()) }},
		{"SECOND TABLE THROTTLED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyThrottled()) }},
		{"SECOND AND THIRD TABLES RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentApplySeveralRunning()) }},
		{"SECOND TABLE CATCHING UP", func() { fmt.Print(webhooktemplates.PreviewCommentApplyCatchingUp()) }},
		{"SECOND TABLE CHECKSUMMING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyChecksumming()) }},
		{"SECOND TABLE CHECKSUMMING: CUTOVER DEFERRED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyChecksummingDeferredCutover()) }},
		{"SECOND TABLE POST-CHECKSUM", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPostChecksum()) }},
		{"THIRD TABLE RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyThirdRunning()) }},
		// PostgreSQL: several statements on one table, each its own row
		{"POSTGRESQL: INDEX BUILD RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPostgresIndexBuild()) }},
		{"POSTGRESQL: MULTI-STATEMENT TABLE RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyPostgresMultiStatement()) }},
		// Sharded tables: compact per-shard summary (inline for few, collapsed for many)
		{"SHARDED: SHARD PROGRESS", func() { fmt.Print(webhooktemplates.PreviewCommentApplyShardProgress()) }},
		{"SHARDED: MANY SHARDS (256)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyManyShardProgress()) }},
		{"ALL COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyCompleted()) }},
		{"VITESS: VSCHEMA ONLY", func() { fmt.Print(webhooktemplates.PreviewCommentApplyVitessVSchemaOnly()) }},
		{"VITESS: DDL + VSCHEMA", func() { fmt.Print(webhooktemplates.PreviewCommentApplyVitessDDLWithVSchema()) }},
		{"VITESS: MULTI-KEYSPACE VSCHEMA", func() { fmt.Print(webhooktemplates.PreviewCommentApplyVitessMultiKeyspaceVSchema()) }},
		{"MIDDLE TABLE RETRYING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyRetrying()) }},
		{"MIDDLE TABLE RETRYING (REMOTE DATA-PLANE PAUSE)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyRemoteRetryablePause()) }},
		{"FIRST TABLE FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyFirstFailed()) }},
		{"MIDDLE TABLE FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyFailed()) }},
		{"FAILED BEFORE ROW COPY (PREFLIGHT)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyFailedBeforeRowCopy()) }},
		{"STOPPED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyStopped()) }},
		{"STOPPED, CAN NO LONGER RESUME", func() { fmt.Print(webhooktemplates.PreviewCommentApplyStoppedWindowClosed()) }},
		{"STOPPED BY A FREEZE", func() { fmt.Print(webhooktemplates.PreviewCommentApplyStoppedByFreeze()) }},
		{"STOPPED BY A FREEZE THAT HAS ENDED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyStoppedByEndedFreeze()) }},
		{"START WITHDRAWN BY A FREEZE", func() { fmt.Print(webhooktemplates.PreviewCommentStartWithdrawnByFreeze()) }},
		{"RESUMING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyResuming()) }},
		{"CANCELLED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyCancelled()) }},
		// Cutover states
		{"WAITING FOR CUTOVER", func() { fmt.Print(webhooktemplates.PreviewCommentApplyWaitingForCutover()) }},
		{"WAITING FOR CUTOVER WHILE A FREEZE HOLDS IT", func() { fmt.Print(webhooktemplates.PreviewCommentApplyWaitingForCutoverFrozen()) }},
		{"WAITING FOR CUTOVER (AUTOMATIC)", func() { fmt.Print(webhooktemplates.PreviewCommentApplyWaitingForCutoverAutomatic()) }},
		{"WAITING FOR CUTOVER: FIRST TABLE LANDED", func() { fmt.Print(webhooktemplates.PreviewCommentApplyWaitingForCutoverFirstLanded()) }},
		{"CUTTING OVER", func() { fmt.Print(webhooktemplates.PreviewCommentApplyCuttingOver()) }},
		// Revert-window states (PlanetScale): deployed-but-revertable, then finalizing.
		{"REVERT WINDOW", func() { fmt.Print(webhooktemplates.PreviewCommentApplyRevertWindow()) }},
		{"SKIPPING REVERT", func() { fmt.Print(webhooktemplates.PreviewCommentApplySkippingRevert()) }},
		{"REVERTING", func() { fmt.Print(webhooktemplates.PreviewCommentApplyReverting()) }},
		{"START COMMAND ACCEPTED", func() { fmt.Print(webhooktemplates.PreviewCommentStartCommandAccepted()) }},
		{"START COMMAND ALREADY PENDING", func() { fmt.Print(webhooktemplates.PreviewCommentStartCommandAlreadyRequested()) }},
		{"CUTOVER COMMAND ACCEPTED", func() { fmt.Print(webhooktemplates.PreviewCommentCutoverCommandAccepted()) }},
		{"CUTOVER COMMAND ALREADY IN PROGRESS", func() { fmt.Print(webhooktemplates.PreviewCommentCutoverCommandAlreadyInProgress()) }},
		{"RESUMED: SUPERSEDED PROGRESS COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentResumeSupersededProgress()) }},
		{"REVERT: SUPERSEDED PROGRESS COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentRevertSupersededProgress()) }},
		{"SKIP REVERT: SUPERSEDED PROGRESS COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentSkipRevertSupersededProgress()) }},
		{"CUTOVER STARTED: SUPERSEDED PROGRESS COMMENT", func() { fmt.Print(webhooktemplates.PreviewCommentCutoverCommandSupersededProgress()) }},
		{"CUTOVER COMPLETE: SUPERSEDED CUTOVER PROMPT", func() { fmt.Print(webhooktemplates.PreviewCommentCutoverSuperseded()) }},
		{"RETRY: SUPERSEDED PROGRESS COMMENT (GENERIC)", func() { fmt.Print(webhooktemplates.PreviewCommentSupersededProgress()) }},
		// Summaries
		{"SUMMARY: COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompleted()) }},
		{"SUMMARY: FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryFailed()) }},
		{"SUMMARY: FAILED ON A DATA PLANE (ENGINE LOGS)", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryFailedEngineLogs()) }},
		{"SUMMARY: STOPPED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryStopped()) }},
		{"SUMMARY: CANCELLED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCancelled()) }},
		{"SUMMARY: POSTGRESQL MULTI-STATEMENT TABLE FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryPostgresMultiStatementFailed()) }},
		{"SUMMARY: POSTGRESQL SET NOT NULL FAILED, HELPER REMOVED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryPostgresSetNotNullFailed()) }},
		{"SUMMARY: COMPLETED (LARGE)", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompletedLarge()) }},
		{"SUMMARY: COMPLETED, DROPPED TABLE KEPT IN QUARANTINE", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompletedDroppedTable()) }},
		{"SUMMARY: VITESS DDL + VSCHEMA", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompletedVitessDDLWithVSchema()) }},
		{"SUMMARY: VITESS VSCHEMA ONLY", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryCompletedVitessVSchemaOnly()) }},
		{"SUMMARY: FAILED (LARGE)", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryFailedLarge()) }},
		{"SUMMARY: MULTI-NAMESPACE FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryMultiNamespaceFailed()) }},
		{"SUMMARY: MULTI-NAMESPACE COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryMultiNamespaceCompleted()) }},
		{"ROLLBACK PLAN (UNSAFE CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanUnsafe()) }},
		{"ROLLBACK PLAN (DIRECT EXECUTION)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanDirect()) }},
		{"ROLLBACK PLAN (LEAVES TABLES ALONE)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanLeavesTablesAlone()) }},
		{"ROLLBACK PLAN (RESTORES A DROPPED TABLE)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanRestores()) }},
		{"ROLLBACK PLAN (A DROPPED TABLE COMES BACK EMPTY)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackPlanEmptyTables()) }},
		{"ROLLBACK CONFIRM: TABLES RESTORED", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackTablesRestored()) }},
		{"ROLLBACK CONFIRM: RESTORED ONLY", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackRestoredOnly()) }},
		{"ROLLBACK REJECTED (ENGINE-BLOCKED CHANGES)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedRejected()) }},
		{"ROLLBACK REJECTED (KEPT ENUM LABEL)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedRejectedKeptLabel()) }},
		{"ROLLBACK CONFIRM BLOCKED (UNSAFE CHANGE)", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackUnsafeBlocked()) }},
		{"ROLLBACK STATUS: RUNNING", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackStatus()) }},
		{"SUMMARY: ROLLBACK COMPLETE", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackSummaryCompleted()) }},
		{"SUMMARY: ROLLBACK FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackSummaryFailed()) }},
		{"ROLLBACK REFUSED: MULTIPLE TARGETS", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackOfRolloutUnsupported()) }},
		{"ROLLBACK REFUSED: PR IS MERGED", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedMergedPR()) }},
		{"ROLLBACK REFUSED: PR IS MERGED, LOCK HELD", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedMergedPRLockHeld()) }},
		{"ROLLBACK REFUSED: PR IS MERGED, LOCK UNKNOWN", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackBlockedMergedPRLockUnknown()) }},
		{"ROLLBACK: NOTHING ELSE TO ROLL BACK", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackNothingElse()) }},
		{"ROLLBACK REFUSED: NOT THE LATEST APPLY", func() { fmt.Print(webhooktemplates.PreviewCommentRollbackNotLatestApply()) }},
		{"ROLLBACK-CONFIRM REFUSED: ROLLBACK PLAN STORED WITHOUT ROUTING", func() { fmt.Print(webhook.PreviewRollbackConfirmPlanWithoutRouting()) }},
	}
	printSections(sections)
}

func previewCommentMultiDeployAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"BARRIER ROLLOUT IN PROGRESS", func() { fmt.Print(webhooktemplates.PreviewCommentMultiDeploymentApplyInProgress()) }},
		{"ROLLOUT WHERE PLANS DIFFER", func() { fmt.Print(webhooktemplates.PreviewCommentMultiDeploymentApplyDivergentPlans()) }},
		{"MULTI-TARGET ROLLOUT (TWO DEPLOYMENTS, 64 TARGETS EACH)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiTargetApplyInProgress()) }},
		{"MULTI-TARGET ROLLOUT IN PROGRESS (ONE DEPLOYMENT)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiTargetApplyInProgressOneDeployment()) }},
		{"MULTI-TARGET ROLLOUT STOPPED (ONE DEPLOYMENT)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiTargetApplyStopped()) }},
		{"SUMMARY: MULTI-TARGET ROLLOUT WITH A TARGET THAT ALREADY HAD IT", func() { fmt.Print(webhooktemplates.PreviewCommentMultiTargetApplySummaryAlreadyHadIt()) }},
		{"BARRIER ROLLOUT WITH DEFERRED CUTOVER", func() { fmt.Print(webhooktemplates.PreviewCommentMultiDeploymentApplyDeferredCutover()) }},
		{"HALT ON FAILURE (ONE DEPLOYMENT FAILED)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiDeploymentApplyFailed()) }},
		{"ALL DEPLOYMENTS COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentMultiDeploymentApplyCompleted()) }},
		{"SUMMARY: ALL DEPLOYMENTS COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentMultiDeploymentApplySummaryCompleted()) }},
		{"SUMMARY: HALT ON FAILURE (ONE DEPLOYMENT FAILED)", func() { fmt.Print(webhooktemplates.PreviewCommentMultiDeploymentApplySummaryFailed()) }},
		{"ENGINE LOGS FOLD: TWO DATA PLANES", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryFailedEngineLogsMultiDeployment()) }},
	}
	printSections(sections)
}

func previewCommentShardedAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"PLAN: DIVERGENT SHARDS", func() { fmt.Print(webhooktemplates.PreviewCommentShardedPlanDivergent()) }},
		{"PLAN: FEW SHARDS (8)", func() { fmt.Print(webhooktemplates.PreviewCommentShardedPlanFewShards()) }},
		{"PLAN: MANY SHARDS (32)", func() { fmt.Print(webhooktemplates.PreviewCommentShardedPlanManyShards()) }},
		{"PLAN: MANY SHARDS (256)", func() { fmt.Print(webhooktemplates.PreviewCommentShardedPlanHugeShards()) }},
		{"MULTI-ENV PLAN: CHANGES ONLY ON SHARDS", func() { fmt.Print(webhooktemplates.PreviewCommentShardedPlanMultiEnvShardOnly()) }},
		{"PLAN: PARTIALLY APPLIED SHARDS", func() { fmt.Print(webhooktemplates.PreviewCommentShardedPlanPartiallyApplied()) }},
		{"PLAN: UNSAFE CHANGE ON ONE SHARD", func() { fmt.Print(webhooktemplates.PreviewCommentShardedPlanUnsafe()) }},
		{"APPLY IN PROGRESS", func() { fmt.Print(webhooktemplates.PreviewCommentShardedApplyInProgress()) }},
		{"APPLY FAILED (ONE SHARD FAILED)", func() { fmt.Print(webhooktemplates.PreviewCommentShardedApplyFailed()) }},
		{"APPLY FAILED (MANY SHARDS FAILED)", func() { fmt.Print(webhooktemplates.PreviewCommentShardedApplyFailedManyShards()) }},
		{"APPLY RUNNING PAST A FAILED SHARD", func() { fmt.Print(webhooktemplates.PreviewCommentShardedApplyRunningPastFailure()) }},
		{"APPLY WITH SHARDS WAITING TO RETRY", func() { fmt.Print(webhooktemplates.PreviewCommentShardedApplyPartlyRetrying()) }},
		{"APPLY WITH DIVERGENT SHARDS", func() { fmt.Print(webhooktemplates.PreviewCommentShardedApplyDivergent()) }},
		{"APPLY ACROSS MULTIPLE KEYSPACES", func() { fmt.Print(webhooktemplates.PreviewCommentShardedApplyMultiKeyspace()) }},
		{"SUMMARY: ALL SHARDS COMPLETED", func() { fmt.Print(webhooktemplates.PreviewCommentShardedSummaryCompleted()) }},
		{"SUMMARY: HALT ON FAILURE (ONE SHARD FAILED)", func() { fmt.Print(webhooktemplates.PreviewCommentShardedSummaryFailed()) }},
		{"SUMMARY: KEYSPACE FINALIZE FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentShardedSummaryFinalizeFailed()) }},
		{"SUMMARY: DEFERRED CUTOVER STOPPED AFTER A SHARD FAILED", func() { fmt.Print(webhooktemplates.PreviewCommentShardedSummaryStoppedAtCutover()) }},
		{"SUMMARY: DEFERRED CUTOVER STOPPED AFTER A TABLE FAILED ON A KEYSPACE'S ONLY SHARD", func() { fmt.Print(webhooktemplates.PreviewCommentSummaryStoppedAtCutoverOnOnlyShard()) }},
		{"SUMMARY: CANCELLED AFTER PARTIAL LANDING", func() { fmt.Print(webhooktemplates.PreviewCommentShardedSummaryCancelledPartial()) }},
	}
	printSections(sections)
}

func previewCLIPlanAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"PLAN (MYSQL)", previewPlanOutput},
		{"PLAN (MYSQL, PARTITIONED TABLES)", previewPartitionedPlanOutput},
		{"PLAN (POSTGRES)", previewPostgresPlanOutput},
		{"PLAN (POSTGRES, BLOCKED)", previewPostgresBlockedPlanOutput},
		{"PLAN (POSTGRES, BLOCKED BY A VIEW)", previewPostgresBlockedByViewPlanOutput},
		{"PLAN (NO CHANGES)", previewPlanNoChangesOutput},
		{"PLAN (VITESS)", previewVitessPlanOutput},
		{"MULTI-ENV PLAN (IDENTICAL)", previewMultiEnvPlanOutput},
		{"MULTI-ENV PLAN (DIFFERENT)", previewMultiEnvPlanDiffOutput},
		{"MULTI-ENV PLAN (LINT WARNINGS)", previewMultiEnvPlanLintOutput},
	}
	printSections(sections)
}

func previewCLILockingAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"LOCK ACQUIRED", previewLockAcquiredOutput},
		{"LOCK CONFLICT (PR)", previewLockConflictOutput},
		{"LOCK CONFLICT (CLI)", previewLockConflictByCLIOutput},
		{"LOCK RELEASED", previewLockReleasedOutput},
		{"LOCK KEPT (YIELD)", previewLockKeptOutput},
		{"LOCK KEPT (NOTHING SUBMITTED)", previewUnsubmittedLockNotReleasedOutput},
		{"LOCK ACQUIRE GOT NO ANSWER", previewAcquireUnknownOutput},
		{"LOCK KEPT (AN APPLY RUNS UNDER IT)", previewLockInUseOutput},
		{"LOCK LEFT IN PLACE (TAKEN AGAIN SINCE)", previewLockReplacedOutput},
		{"LOCK KEPT (SERVER REPORTED NO LOCK ID)", previewLockKeptWithoutIDOutput},
		{"NO LOCK FOUND", previewNoLockFoundOutput},
		{"LOCK EXISTS UNDER OTHER TYPE", previewLockExistsUnderOtherTypeOutput},
		{"UNLOCK NOT OWNED", previewUnlockNotOwnedOutput},
		{"LOCKS LIST", previewLocksListOutput},
	}
	printSections(sections)
}

func previewCLIApplyAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		// MySQL: single table
		{"MYSQL: SINGLE TABLE RUNNING", previewProgressOutput},
		{"MYSQL: SINGLE TABLE COMPLETED", previewCompletedOutput},
		{"MYSQL: SINGLE TABLE FAILED", previewFailedOutput},
		{"MYSQL: SINGLE TABLE STOPPED", previewStoppedOutput},
		{"MYSQL: STOPPED, CAN NO LONGER RESUME", previewStoppedWindowClosedOutput},
		{"MYSQL: STOPPED BY A FREEZE", previewStoppedByFreezeOutput},
		{"MYSQL: SINGLE TABLE WAITING FOR CUTOVER", previewWaitingForCutoverOutput},
		{"MYSQL: SINGLE TABLE CUTTING OVER", previewCuttingOverOutput},
		// MySQL: multi-table sequential
		{"MYSQL: MULTI-TABLE ALL PENDING", previewSeqPendingOutput},
		{"MYSQL: MULTI-TABLE FIRST TABLE RUNNING", previewSeqFirstRunOutput},
		{"MYSQL: MULTI-TABLE SECOND TABLE RUNNING", previewSeqSecondRunOutput},
		{"MYSQL: MULTI-TABLE SECOND TABLE CATCHING UP", previewSeqCatchingUpOutput},
		{"MYSQL: MULTI-TABLE SECOND TABLE THROTTLED", previewSeqThrottledOutput},
		{"MYSQL: MULTI-TABLE SECOND TABLE CHECKSUMMING", previewSeqChecksummingOutput},
		{"MYSQL: MULTI-TABLE SECOND TABLE POST-CHECKSUM", previewSeqPostChecksumOutput},
		{"MYSQL: MULTI-TABLE THIRD TABLE RUNNING", previewSeqThirdRunOutput},
		{"MYSQL: MULTI-TABLE ALL COMPLETED", previewSeqAllDoneOutput},
		{"MYSQL: MULTI-TABLE FIRST TABLE FAILED", previewSeqFirstFailOutput},
		{"MYSQL: MULTI-TABLE MIDDLE TABLE FAILED", previewSeqMidFailOutput},
		{"MYSQL: MULTI-TABLE STOPPED", previewSeqStoppedOutput},
		// Vitess: PlanetScale lifecycle
		{"VITESS: PREPARING BRANCH", previewPreparingBranchOutput},
		{"VITESS: REFRESHING BRANCH (--branch)", previewRefreshingBranchOutput},
		{"VITESS: APPLYING BRANCH CHANGES", previewApplyingBranchChangesOutput},
		{"VITESS: VALIDATING BRANCH", previewValidatingBranchOutput},
		{"VITESS: CREATING DEPLOY REQUEST", previewCreatingDeployRequestOutput},
		{"VITESS: VALIDATING DEPLOY REQUEST", previewValidatingDeployRequestOutput},
		{"VITESS: STAGING SCHEMA CHANGES (0% with shards)", previewVitessStagingOutput},
		{"VITESS: RUNNING", previewVitessRunningOutput},
		{"VITESS: COMPLETED", previewVitessCompletedOutput},
		{"VITESS: MULTI-KEYSPACE COMPLETED WATCH", previewVitessMultiKeyspaceCompletedWatchOutput},
		{"VITESS: FAILED", previewVitessFailedOutput},
		{"VITESS: WAITING FOR DEPLOY", previewVitessWaitingForDeployOutput},
		{"VITESS: WAITING FOR CUTOVER", previewVitessWaitingForCutoverOutput},
		{"VITESS: CUTTING OVER", previewVitessCuttingOverOutput},
		{"VITESS: CANCELLED", previewVitessCancelledOutput},
		{"VITESS: LARGE SHARD COUNT (256 shards)", previewVitessLargeShardCountOutput},
		{"VITESS: MANY KEYSPACES (33 keyspaces)", previewVitessManyKeyspacesOutput},
		{"VITESS: VSCHEMA ONLY UPDATE", previewVitessVSchemaOnlyOutput},
		{"VITESS: MULTI-KEYSPACE VSCHEMA", previewVitessMultiKeyspaceVSchemaOutput},
		{"VITESS: MULTI-KEYSPACE", previewVitessMultiKeyspaceOutput},
		{"VITESS: DDL + VSCHEMA", previewVitessDDLWithVSchemaOutput},
		{"VITESS: SHARD PROGRESS", previewVitessShardProgressOutput},
		{"VITESS: CUTOVER RETRY", previewVitessCutoverRetryOutput},
		// Vitess: plan rendering
		{"VITESS: PLAN (DDL + VSCHEMA)", previewVSchemaPlanOutput},
		{"VITESS: PLAN (VSCHEMA ONLY)", previewVSchemaOnlyOutput},
		{"VITESS: PLAN (MULTI-KEYSPACE)", previewMultiKeyspacePlanOutput},
		{"VITESS: INSTANT DDL", previewVitessInstantDDLOutput},
		{"VITESS: REVERT WINDOW", previewVitessRevertWindowOutput},
		// CLI-only: interactive commands
		{"APPLY WATCH MODE", previewApplyWatchOutput},
		{"STOP COMMAND", previewStopCommandOutput},
		{"START COMMAND", previewStartCommandOutput},
		{"STATUS LIST", previewStatusListOutput},
		{"STATUS FOR DEPLOYMENT", previewStatusDeploymentOutput},
		{"STATUS HISTORY", previewStatusHistoryOutput},
	}
	printSections(sections)
}

// printSections renders a list of named sections with --- separators.
func printSections(sections []struct {
	name string
	fn   func()
}) {
	for i, s := range sections {
		if i > 0 {
			fmt.Println()
		}
		// Clamp the trailing rule so a section name longer than the target width
		// doesn't pass a negative count to strings.Repeat (which panics and would
		// abort the whole TEMPLATES.md regeneration). Keep at least a few dashes
		// so the section-marker line still matches the wrapper's pattern.
		dashes := max(50-len(s.name), 3)
		fmt.Println("---", s.name, strings.Repeat("-", dashes))
		fmt.Println()
		s.fn()
	}
}

// planShapePreview prints the PR comment for the plan shape with the given
// title, rendered from a plan the server's own rollup built.
func planShapePreview(title string) func() {
	return func() {
		for _, shape := range webhook.PlanShapes() {
			if shape.Title == title {
				fmt.Print(webhook.PreviewPlanShape(shape))
				return
			}
		}
		fmt.Printf("no plan shape is titled %q\n", title)
	}
}
