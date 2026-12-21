// checks.go implements CheckStore for SchemaBot's stored check state.
package sqlstore

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
	"github.com/google/uuid"
)

// checkColumns lists all columns for SELECT queries.
const checkColumns = `id, repository, pull_request, head_sha,
	environment, database_type, database_name,
	check_run_id, apply_id, has_changes, status, conclusion,
	blocking_reason, error_message, change_summary, rollout_targets, rollout_targets_with_work,
	plan_refused, planned_through_request_id, created_at, updated_at, outcome_publish_token`

// removableCheckColumns is checkColumns with the aggregate render and the
// write revision, for the close cleanup listing and its delete. Both are
// compared with the rest, so a rewrite that changes only an aggregate's
// render, or that stores exactly the values the row already held, is kept.
const removableCheckColumns = checkColumns + `, aggregate_render, write_revision`

// bumpWriteRevision is the SET assignment every UPDATE of a checks row
// carries, so DeleteListedIfUnchanged sees each write, including one that
// stores the values the row already holds in the same second.
const bumpWriteRevision = `write_revision = write_revision + 1`

const (
	checkStatusInProgress         = "in_progress"
	checkStatusCompleted          = "completed"
	checkConclusionSuccess        = "success"
	checkConclusionActionRequired = "action_required"
)

// checkStore implements storage.CheckStore using MySQL.
type checkStore struct {
	db         *rebindDB
	dialect    Dialect
	classifier ErrorClassifier
}

// newerApplyAffectsPRCheck matches check-owning apply types. Ordinary applies may
// claim the row after creation, so their existing supersession guard stays.
func newerApplyAffectsPRCheck(d Dialect) string {
	return "(NOT " + d.JSONBooleanIsTrue("newer.options", []string{"hidden_table_cleanup"}) +
		" OR " + d.JSONBooleanIsTrue("newer.options", []string{"hidden_table_cleanup_owns_check"}) + ")"
}

func canonicalizeCheck(check *storage.Check) {
	if check == nil {
		return
	}
	check.Repository = storage.CanonicalKey(check.Repository)
	check.Environment = storage.CanonicalKey(check.Environment)
	check.DatabaseType = storage.CanonicalKey(check.DatabaseType)
	check.DatabaseName = storage.CanonicalKey(check.DatabaseName)
}

// rolloutTargetsKeptWithSummary returns the rollout target counts and the
// plan refusal a write records, or nil for each when the write carries no
// change summary. Those writes keep the stored summary, and the counts and the
// refusal describe the summary, so they are kept with it
// (rolloutTargetsKeptWithSummarySet).
func rolloutTargetsKeptWithSummary(check *storage.Check) (targets, withWork, refused any) {
	if check.ChangeSummary == "" {
		return nil, nil, nil
	}
	return check.RolloutTargets, check.RolloutTargetsWithWork, check.PlanRefused
}

// rolloutTargetsKeptWithSummarySet assigns the rollout target counts and the
// plan refusal from the three arguments rolloutTargetsKeptWithSummary returns,
// keeping the stored value for a nil argument.
const rolloutTargetsKeptWithSummarySet = `
		    rollout_targets = COALESCE(?, rollout_targets),
		    rollout_targets_with_work = COALESCE(?, rollout_targets_with_work),
		    plan_refused = COALESCE(?, plan_refused),`

// claimCheckForNewApply runs inside the apply creation transaction. Existing
// blocks and check metadata stay in place until the completed apply is verified.
func (s *applyStore) claimCheckForNewApply(ctx context.Context, tx *rebindTx, apply *storage.Apply, id int64) error {
	if apply.CheckClaimHeadSHA == "" {
		return nil
	}
	upsert := s.dialect.UpsertClause(
		[]string{"repository", "pull_request", "environment", "database_type", "database_name"},
		[]UpsertAssignment{
			{Column: "apply_id"},
			{Column: "has_changes"},
			{Column: "status"},
			{Column: "conclusion"},
			{Column: "outcome_publish_token", Expr: "NULL"},
			{Column: "write_revision", Expr: "checks.write_revision + 1"},
			{Column: "updated_at", Expr: s.dialect.CurrentTimestamp(TimestampPrecisionDefault)},
		},
	)
	_, err := tx.ExecContext(ctx, `
		INSERT INTO checks (repository, pull_request, head_sha, environment, database_type, database_name,
			apply_id, has_changes, status, conclusion)
		VALUES (?, ?, ?, ?, ?, ?, ?, TRUE, ?, NULL)
	`+upsert, apply.Repository, apply.PullRequest, apply.CheckClaimHeadSHA, apply.Environment,
		apply.DatabaseType, apply.Database, id, checkStatusInProgress)
	if err != nil {
		return fmt.Errorf("claim PR check for apply %s: %w", apply.ApplyIdentifier, err)
	}
	return nil
}

// Upsert creates or updates stored check state.
func (s *checkStore) Upsert(ctx context.Context, check *storage.Check) error {
	canonicalizeCheck(check)
	// Convert CheckRunID=0 to NULL (0 is Go's zero value, not a valid check run ID)
	var checkRunID any
	if check.CheckRunID != 0 {
		checkRunID = check.CheckRunID
	}
	var applyID any
	if check.ApplyID != 0 {
		applyID = check.ApplyID
	}

	op := fmt.Sprintf("upsert check result for %s#%d %s/%s/%s",
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	upsert := s.dialect.UpsertClause(
		[]string{"repository", "pull_request", "environment", "database_type", "database_name"},
		[]UpsertAssignment{
			{Column: "head_sha"},
			{Column: "check_run_id"},
			{Column: "apply_id"},
			{Column: "has_changes"},
			{Column: "status"},
			{Column: "conclusion"},
			{Column: "blocking_reason"},
			{Column: "error_message"},
			{Column: "change_summary", Expr: "COALESCE(NULLIF(" + s.dialect.ExcludedValue("change_summary") + ", ''), checks.change_summary)"},
			// The counts describe the change summary, so they are kept with it.
			{Column: "rollout_targets", Expr: "CASE WHEN COALESCE(" + s.dialect.ExcludedValue("change_summary") + ", '') = '' THEN checks.rollout_targets ELSE " + s.dialect.ExcludedValue("rollout_targets") + " END"},
			{Column: "rollout_targets_with_work", Expr: "CASE WHEN COALESCE(" + s.dialect.ExcludedValue("change_summary") + ", '') = '' THEN checks.rollout_targets_with_work ELSE " + s.dialect.ExcludedValue("rollout_targets_with_work") + " END"},
			{Column: "plan_refused", Expr: "CASE WHEN COALESCE(" + s.dialect.ExcludedValue("change_summary") + ", '') = '' THEN checks.plan_refused ELSE " + s.dialect.ExcludedValue("plan_refused") + " END"},
			{Column: "aggregate_render"},
			{Column: "write_revision", Expr: "checks.write_revision + 1"},
			{Column: "updated_at", Expr: s.dialect.CurrentTimestamp(TimestampPrecisionDefault)},
		},
	)
	var aggregateRender any
	if len(check.AggregateRender) > 0 {
		aggregateRender = string(check.AggregateRender)
	}
	return withLockRetry(ctx, s.classifier, op, func() error {
		_, err := s.db.ExecContext(ctx, `
			INSERT INTO checks (
				repository, pull_request, head_sha,
				environment, database_type, database_name,
				check_run_id, apply_id, has_changes, status, conclusion, blocking_reason, error_message, change_summary,
				rollout_targets, rollout_targets_with_work, plan_refused, aggregate_render
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`+upsert, check.Repository, check.PullRequest, check.HeadSHA,
			check.Environment, check.DatabaseType, check.DatabaseName,
			checkRunID, applyID, check.HasChanges, check.Status, check.Conclusion, check.BlockingReason, check.ErrorMessage, nullString(check.ChangeSummary),
			check.RolloutTargets, check.RolloutTargetsWithWork, check.PlanRefused, aggregateRender)
		return err
	})
}

// UpsertPlanResult stores plan-derived check state without overwriting
// in-progress apply-owned state for the same PR/environment/database.
//
// drift declares whether this write evaluated review-time deployment drift. A
// not-evaluated write (an apply-time plan) must not silently clear a stored
// drift block: the block depends on live deployment state, not PR content, so
// only a write that re-ran the rollup and found the deployments clean may clear
// it. See storage.PlanDriftState.
//
// order places the write among the target's merge gate requests: an ordered
// write older than the stored result is refused with
// storage.ErrCheckPlannedThroughNewerRequest.
func (s *checkStore) UpsertPlanResult(ctx context.Context, check *storage.Check, drift storage.PlanDriftState, order storage.PlanOrder) (bool, error) {
	// A not-evaluated write preserves an existing review-time block, a
	// deployment drift block or a namespace placement refusal: only a write
	// that re-ran the rollup (clean or blocked) may rewrite it.
	var preserve []string
	if drift == storage.PlanDriftNotEvaluated {
		preserve = storage.ReviewTimeBlockingReasons()
	}
	return s.upsertPlanResultPreserving(ctx, check, preserve, order)
}

// UpsertGuardBlock records a guard block over plan-derived check state,
// refusing while an in-progress apply owns the row like UpsertPlanResult, and
// leaving a row whose stored blocking reason is in preserve blocked by that
// reason. The row-level lock makes the read of the stored reason and the write
// one decision, so a block a concurrent writer records is never replaced.
//
// A guard block is unordered: it is never refused for being older than the
// stored plan result, because refusing it would drop the block.
func (s *checkStore) UpsertGuardBlock(ctx context.Context, check *storage.Check, preserve []string) (bool, error) {
	return s.upsertPlanResultPreserving(ctx, check, preserve, storage.UnorderedPlan)
}

// upsertPlanResultPreserving writes plan-derived check state, keeping the
// gating columns of an existing row whose stored blocking reason is in
// preserve, and refusing an ordered write older than the stored result.
func (s *checkStore) upsertPlanResultPreserving(ctx context.Context, check *storage.Check, preserve []string, order storage.PlanOrder) (bool, error) {
	canonicalizeCheck(check)
	var checkRunID any
	if check.CheckRunID != 0 {
		checkRunID = check.CheckRunID
	}

	stored := false
	op := fmt.Sprintf("upsert plan check result for %s#%d %s/%s/%s",
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	err := withLockRetry(ctx, s.classifier, op, func() error {
		// A lock retry re-runs the whole write, so the previous attempt's
		// outcome must not leak into this one.
		stored = false

		_, err := s.db.ExecContext(ctx, `
			INSERT INTO checks (
				repository, pull_request, head_sha,
				environment, database_type, database_name,
				check_run_id, apply_id, has_changes, status, conclusion, blocking_reason, error_message, change_summary,
				rollout_targets, rollout_targets_with_work, plan_refused, planned_through_request_id
			) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, check.Repository, check.PullRequest, check.HeadSHA,
			check.Environment, check.DatabaseType, check.DatabaseName,
			checkRunID, check.HasChanges, check.Status, check.Conclusion, check.BlockingReason, check.ErrorMessage, nullString(check.ChangeSummary),
			check.RolloutTargets, check.RolloutTargetsWithWork, check.PlanRefused, order.ThroughRequestID)
		// Fast path: no existing check state for this PR/environment/database, so
		// the insert is the complete write. Any non-duplicate error is a real
		// storage failure; duplicate key means the row exists and needs the
		// guarded update below.
		if err == nil {
			stored = true
			return nil
		}
		if !s.classifier.IsDuplicateKey(err) {
			return err
		}

		stored, err = s.writePlanResultUnlessApplyOwned(ctx, check, preserve, order, checkRunID)
		return err
	})
	return stored, err
}

// writePlanResultUnlessApplyOwned writes a plan result over existing check
// state and reports whether it landed, refusing the write while an in-progress
// apply owns the row.
//
// The ownership read and the write share one transaction, with the row held
// under FOR UPDATE. That is what makes the answer trustworthy, because the
// UPDATE's own row count cannot supply it: the UPDATEs carry no ownership
// guard, so their row count says only that the row exists. Asking afterwards,
// outside the write, answers a question about a later moment — an apply that
// terminates in between turns a refusal into a reported success, silencing
// the refusal precisely when applies are ending and it is most worth counting.
//
// Holding the row also makes the ownership check the single decision point, so
// the UPDATEs below carry no guard clause of their own.
//
// Returns storage.ErrCheckNotFound when the row is gone, which ownership cannot
// account for: apply-owned rows are retained, so a target a refusal protects
// still exists. Returns storage.ErrCheckPlannedThroughNewerRequest when order
// is older than the stored result, read under the same row lock.
func (s *checkStore) writePlanResultUnlessApplyOwned(ctx context.Context, check *storage.Check, preserve []string, order storage.PlanOrder, checkRunID any) (bool, error) {
	target := fmt.Sprintf("%s#%d %s/%s/%s",
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin plan check result write for %s: %w", target, err)
	}
	defer rollbackTx(ctx, tx, "upsert plan check result")

	var status string
	var applyID sql.NullInt64
	var plannedThrough int64
	err = tx.QueryRowContext(ctx, `
		SELECT status, apply_id, planned_through_request_id
		FROM checks
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		FOR UPDATE
	`, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName).Scan(&status, &applyID, &plannedThrough)
	if errors.Is(err, sql.ErrNoRows) {
		// The row existed for the duplicate-key insert and was deleted before this
		// read — the PR closed and its check state was cleaned up mid-plan. No
		// apply owns a row that is gone, so this is not a refusal: report it as
		// its own outcome rather than as a check an apply is holding.
		return false, fmt.Errorf("check state for %s was deleted while its plan result was being written: %w", target, storage.ErrCheckNotFound)
	}
	if err != nil {
		return false, fmt.Errorf("read check ownership for plan result on %s: %w", target, err)
	}

	// Preserve in-progress apply-owned state regardless of the plan's head SHA.
	// Once an apply has started, the stored row is authoritative until the apply
	// completes (CompleteForApply, MarkActionRequiredForApply) or an explicit
	// recovery path releases it. A plan result — even from a newer PR commit that
	// diffs cleanly against the mid-apply database — must not take ownership or
	// convert the row into a passing check.
	if status == checkStatusInProgress && applyID.Valid {
		if err := tx.Commit(); err != nil {
			return false, fmt.Errorf("commit apply-owned plan check result read for %s: %w", target, err)
		}
		return false, nil
	}

	// A plan that read the live schema before a newer merge gate request was
	// recorded must not replace a result planned after it: the stored result
	// already reflects that apply's schema and the older plan does not.
	if order.OlderThan(plannedThrough) {
		return false, fmt.Errorf("plan result for %s planned through merge gate request %d, stored result through %d: %w",
			target, order.ThroughRequestID, plannedThrough, storage.ErrCheckPlannedThroughNewerRequest)
	}
	// The marker only grows. An unordered write carries zero and keeps it.
	plannedThrough = max(plannedThrough, order.ThroughRequestID)

	// A row whose stored blocking reason is in preserve keeps its full gating
	// state: the write may refresh the head SHA and check run id so the
	// current-head aggregate stays aligned, but it must not clear or replace the
	// block's conclusion, blocking reason, or summary.
	// Every CASE predicate reads the stored blocking_reason: preservation
	// keys on the existing block, never on the incoming write. MySQL
	// evaluates SET assignments left to right and later expressions see
	// already-assigned values, while PostgreSQL evaluates every right-hand
	// side against the old row — so blocking_reason is assigned after every
	// CASE that reads it, keeping both dialects reading the stored value.
	if len(preserve) > 0 {
		kept := "COALESCE(blocking_reason, '') IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(preserve)), ", ") + ")"
		reasons := make([]any, len(preserve))
		for i, reason := range preserve {
			reasons[i] = reason
		}
		// Arguments follow the SET list: each CASE takes the preserved
		// reasons, then the value the write records when the row is not kept.
		args := []any{check.HeadSHA, checkRunID, plannedThrough}
		args = append(args, reasons...)
		for _, value := range []any{check.HasChanges, check.Status, check.Conclusion, check.ErrorMessage, nullString(check.ChangeSummary),
			check.RolloutTargets, check.RolloutTargetsWithWork, check.PlanRefused, check.BlockingReason} {
			args = append(args, reasons...)
			args = append(args, value)
		}
		args = append(args, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
		_, err = tx.ExecContext(ctx, `
			UPDATE checks
			SET head_sha = ?,
			    check_run_id = ?,
			    planned_through_request_id = ?,
			    apply_id        = CASE WHEN `+kept+` THEN apply_id        ELSE NULL END,
			    has_changes     = CASE WHEN `+kept+` THEN has_changes     ELSE ? END,
			    status          = CASE WHEN `+kept+` THEN status          ELSE ? END,
			    conclusion      = CASE WHEN `+kept+` THEN conclusion      ELSE ? END,
			    error_message   = CASE WHEN `+kept+` THEN error_message   ELSE ? END,
			    change_summary  = CASE WHEN `+kept+` THEN change_summary  ELSE ? END,
			    rollout_targets = CASE WHEN `+kept+` THEN rollout_targets ELSE ? END,
			    rollout_targets_with_work = CASE WHEN `+kept+` THEN rollout_targets_with_work ELSE ? END,
			    plan_refused    = CASE WHEN `+kept+` THEN plan_refused    ELSE ? END,
			    blocking_reason = CASE WHEN `+kept+` THEN blocking_reason ELSE ? END,
			    `+bumpWriteRevision+`,
			    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
			WHERE repository = ? AND pull_request = ?
			  AND environment = ? AND database_type = ? AND database_name = ?
		`, args...)
	} else {
		_, err = tx.ExecContext(ctx, `
			UPDATE checks
			SET head_sha = ?,
			    check_run_id = ?,
			    apply_id = NULL,
			    has_changes = ?,
			    status = ?,
			    conclusion = ?,
			    blocking_reason = ?,
			    error_message = ?,
			    change_summary = ?,
			    rollout_targets = ?,
			    rollout_targets_with_work = ?,
			    plan_refused = ?,
			    planned_through_request_id = ?,
			    `+bumpWriteRevision+`,
			    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
			WHERE repository = ? AND pull_request = ?
			  AND environment = ? AND database_type = ? AND database_name = ?
		`, check.HeadSHA, checkRunID, check.HasChanges, check.Status, check.Conclusion, check.BlockingReason, check.ErrorMessage, nullString(check.ChangeSummary),
			check.RolloutTargets, check.RolloutTargetsWithWork, check.PlanRefused, plannedThrough,
			check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	}
	if err != nil {
		return false, fmt.Errorf("write plan check result for %s: %w", target, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit plan check result for %s: %w", target, err)
	}
	return true, nil
}

// RecoverApplyOwnedCheckWithNoOpPlan updates same-head apply-owned stored check
// state when a successful no-op plan proves the target already matches the PR
// schema. An ordered plan older than the row's stored position is refused in
// the same statement, because it read the live schema before a newer apply
// changed it and cannot prove the target matches (MG-4). A recovery raises the
// row's position to the plan's. A mixed cleanup's check also requires
// evidence that planning began after the owner's completion was recorded.
func (s *checkStore) RecoverApplyOwnedCheckWithNoOpPlan(ctx context.Context, check *storage.Check, order storage.PlanOrder) (bool, error) {
	canonicalizeCheck(check)
	targets, withWork, refused := rolloutTargetsKeptWithSummary(check)
	if !successfulNoOpPlanResult(check) {
		return false, nil
	}

	var checkRunID any
	if check.CheckRunID != 0 {
		checkRunID = check.CheckRunID
	}

	result, err := s.db.ExecContext(ctx, `
		UPDATE checks
		SET head_sha = ?,
		    check_run_id = ?,
		    apply_id = NULL,
		    has_changes = ?,
		    status = ?,
		    conclusion = ?,
		    blocking_reason = ?,
		    error_message = ?,
		    change_summary = COALESCE(NULLIF(?, ''), change_summary),`+rolloutTargetsKeptWithSummarySet+`
		    planned_through_request_id = GREATEST(planned_through_request_id, ?),
		    `+bumpWriteRevision+`,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		  AND status = ? AND head_sha = ? AND apply_id IS NOT NULL
		  AND (? OR planned_through_request_id <= ?)
		  AND NOT EXISTS (
		    SELECT 1 FROM applies owner WHERE owner.id = checks.apply_id
		      AND `+s.dialect.JSONBooleanIsTrue("owner.options", []string{"hidden_table_cleanup_owns_check"})+`
		      AND (
		        owner.state != ? OR COALESCE(checks.blocking_reason, '') = ?
		        OR NOT ? OR NOT EXISTS (
		          SELECT 1 FROM merge_gate_requests finished
		          WHERE finished.apply_id = owner.id AND finished.id <= ?
		        )
		      )
		  )
	`, check.HeadSHA, checkRunID, check.HasChanges, check.Status, check.Conclusion, check.BlockingReason, check.ErrorMessage, check.ChangeSummary, targets, withWork, refused,
		order.ThroughRequestID,
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName,
		checkStatusInProgress, check.HeadSHA,
		!order.Ordered, order.ThroughRequestID,
		state.Apply.Completed, storage.SchemaRemovedAfterApplyStartedBlockingReason, order.Ordered, order.ThroughRequestID)
	if err != nil {
		return false, fmt.Errorf("recover apply-owned check state with no-op plan %s#%d %s/%s/%s (head %s): %w",
			check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, check.HeadSHA, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("rows affected recovering apply-owned check state %s#%d %s/%s/%s: %w",
			check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, err)
	}
	return rows > 0, nil
}

func successfulNoOpPlanResult(check *storage.Check) bool {
	return check != nil &&
		check.Status == "completed" &&
		check.Conclusion == checkConclusionSuccess &&
		!check.HasChanges
}

// MarkStalePlanSuccessful marks plan-only stored check state successful when its
// database is no longer in the PR. The update is guarded so a started apply that
// claimed the row after stale cleanup read it keeps blocking: a row that is
// in_progress or owns an apply ID is left untouched, because a passing check must
// never be derived from cleanup alone while an apply may have reached the live
// database. Returns true when the row is in the plan-only successful state after
// this call (whether this call wrote it or it already was), and false only when a
// started apply still owns it.
//
// The update also pins the head the caller read the row at. A row a newer
// write moved to a head that is neither readHeadSHA nor check.HeadSHA, such as
// a newer commit's plan settling it first, belongs to that write and is left
// alone, so a slower settle for an older commit cannot pull it back.
//
// This deliberately clears a review-time deployment drift block too: once a later
// commit removes the database from the PR and no apply has started, the reviewed
// plan is no longer part of the merge gate, so the plan-only drift block should
// stop blocking. A started apply still owns the row and is left untouched.
//
// The change summary, rollout target counts, and plan refusal are written as
// given, an empty summary included. They described the earlier head's plan,
// which the PR no longer contains, so keeping them would show a schema change
// the PR does not make.
func (s *checkStore) MarkStalePlanSuccessful(ctx context.Context, check *storage.Check, readHeadSHA string) (bool, error) {
	canonicalizeCheck(check)
	var checkRunID any
	if check.CheckRunID != 0 {
		checkRunID = check.CheckRunID
	}

	result, err := s.db.ExecContext(ctx, `
		UPDATE checks
		SET head_sha = ?,
		    check_run_id = ?,
		    apply_id = NULL,
		    has_changes = ?,
		    status = ?,
		    conclusion = ?,
		    blocking_reason = ?,
		    error_message = ?,
		    change_summary = ?,
		    rollout_targets = ?,
		    rollout_targets_with_work = ?,
		    plan_refused = ?,
		    `+bumpWriteRevision+`,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		  AND status != ? AND apply_id IS NULL
		  AND head_sha IN (?, ?)
	`, check.HeadSHA, checkRunID, check.HasChanges, check.Status, check.Conclusion, check.BlockingReason, check.ErrorMessage,
		nullString(check.ChangeSummary), check.RolloutTargets, check.RolloutTargetsWithWork, check.PlanRefused,
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName,
		checkStatusInProgress, readHeadSHA, check.HeadSHA)
	if err != nil {
		return false, fmt.Errorf("mark stale plan check successful for %s#%d %s/%s/%s: %w",
			check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("rows affected marking stale plan check successful for %s#%d %s/%s/%s: %w",
			check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, err)
	}
	if rows > 0 {
		return true, nil
	}

	// The update raises the write revision, so a row that already held the
	// plan-only success values still counts as changed, and RowsAffected is 0
	// only when the guard excluded the row (an apply claimed it, or a newer
	// write moved it) or the row is gone. Re-read the row rather than trust
	// the count alone, so a row already in the plan-only success state for
	// this head is treated as success rather than left blocking.
	current, err := s.Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	if err != nil {
		return false, fmt.Errorf("re-read stale plan check after no-op update for %s#%d %s/%s/%s: %w",
			check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, err)
	}
	if current == nil {
		return false, fmt.Errorf("stale plan check vanished after no-op update for %s#%d %s/%s/%s",
			check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	}
	return isPlanOnlySuccessful(current) && current.HeadSHA == check.HeadSHA, nil
}

// BlockStaleStartedApply records that the schema change a started apply owns
// left the PR. The row's status is read and written in one transaction with the
// row held under FOR UPDATE, so the decision between keeping it in_progress and
// settling it as action_required is made against the row as it is now, not as
// stale cleanup read it earlier: an apply completing in between leaves a
// completed row, which this write turns into action_required rather than back
// into in_progress. apply_id is left as stored, so the owner stays the owner.
//
// The same locked read pins the row cleanup read: a row a different apply
// claimed since, or one a newer write moved to a head that is neither the head
// cleanup read nor headSHA, belongs to that newer write and is left alone.
func (s *checkStore) BlockStaleStartedApply(ctx context.Context, check *storage.Check, headSHA string) (bool, error) {
	canonicalizeCheck(check)
	target := fmt.Sprintf("%s#%d %s/%s/%s",
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	readHeadSHA := check.HeadSHA

	blocked := false
	err := withLockRetry(ctx, s.classifier, "block stale started apply check for "+target, func() error {
		blocked = false
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return fmt.Errorf("begin stale started apply check block for %s: %w", target, err)
		}
		defer rollbackTx(ctx, tx, "block stale started apply check")

		var status, storedHeadSHA string
		var applyID sql.NullInt64
		err = tx.QueryRowContext(ctx, `
			SELECT status, apply_id, head_sha
			FROM checks
			WHERE repository = ? AND pull_request = ?
			  AND environment = ? AND database_type = ? AND database_name = ?
			FOR UPDATE
		`, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName).Scan(&status, &applyID, &storedHeadSHA)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check state for %s was deleted before stale cleanup could block it: %w", target, storage.ErrCheckNotFound)
		}
		if err != nil {
			return fmt.Errorf("read check ownership for stale started apply block on %s: %w", target, err)
		}
		if status != checkStatusInProgress && !applyID.Valid {
			// The owner released the row after stale cleanup read it. Its
			// terminal write is the authoritative outcome and stays in place.
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("commit released stale started apply check read for %s: %w", target, err)
			}
			return nil
		}
		if newerWriteOwnsStaleCheck(applyID, storedHeadSHA, check.ApplyID, readHeadSHA, headSHA) {
			// Another apply claimed the row, or a newer commit's cleanup
			// moved it on, after this cleanup read it. That write stays.
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("commit superseded stale started apply check read for %s: %w", target, err)
			}
			return nil
		}

		conclusion := checkConclusionActionRequired
		if status == checkStatusInProgress {
			conclusion = ""
		} else {
			status = checkStatusCompleted
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE checks
			SET head_sha = ?,
			    has_changes = ?,
			    status = ?,
			    conclusion = ?,
			    blocking_reason = ?,
			    error_message = ?,
			    `+bumpWriteRevision+`,
			    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
			WHERE repository = ? AND pull_request = ?
			  AND environment = ? AND database_type = ? AND database_name = ?
		`, headSHA, true, status, conclusion, check.BlockingReason, check.ErrorMessage,
			check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName); err != nil {
			return fmt.Errorf("write stale started apply check block for %s: %w", target, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit stale started apply check block for %s: %w", target, err)
		}
		check.HeadSHA = headSHA
		check.HasChanges = true
		check.Status = status
		check.Conclusion = conclusion
		blocked = true
		return nil
	})
	return blocked, err
}

// newerWriteOwnsStaleCheck reports whether a stale cleanup block must yield to
// a write that landed after cleanup read the row: a different apply now owns
// it, or its head moved to one that is neither the head cleanup read nor the
// head cleanup is writing.
func newerWriteOwnsStaleCheck(storedApplyID sql.NullInt64, storedHeadSHA string, readApplyID int64, readHeadSHA, headSHA string) bool {
	if storedApplyID.Int64 != readApplyID {
		return true
	}
	return storedHeadSHA != readHeadSHA && storedHeadSHA != headSHA
}

// MarkPlanPending invalidates success without releasing apply ownership or
// weakening an existing block. In particular, a completed apply's provenance
// survives so stale-schema cleanup still knows that it changed the target.
func (s *checkStore) MarkPlanPending(ctx context.Context, check *storage.Check) error {
	canonicalizeCheck(check)
	passing := "checks.status = '" + checkStatusCompleted + "' AND checks.conclusion = '" + checkConclusionSuccess + "' AND COALESCE(checks.blocking_reason, '') = ''"
	pending := func(column, value string) string {
		return "CASE WHEN " + passing + " THEN " + value + " ELSE checks." + column + " END"
	}
	// Conclusion is assigned last: MySQL evaluates assignments left to right.
	upsert := s.dialect.UpsertClause(
		[]string{"repository", "pull_request", "environment", "database_type", "database_name"},
		[]UpsertAssignment{
			{Column: "head_sha", Expr: pending("head_sha", s.dialect.ExcludedValue("head_sha"))},
			{Column: "has_changes", Expr: pending("has_changes", s.dialect.ExcludedValue("has_changes"))},
			{Column: "change_summary", Expr: pending("change_summary", s.dialect.ExcludedValue("change_summary"))},
			{Column: "updated_at", Expr: pending("updated_at", s.dialect.CurrentTimestamp(TimestampPrecisionDefault))},
			{Column: "write_revision", Expr: "checks.write_revision + 1"},
			{Column: "conclusion", Expr: pending("conclusion", s.dialect.ExcludedValue("conclusion"))},
		},
	)
	_, err := s.db.ExecContext(ctx, `
  INSERT INTO checks (
   repository, pull_request, head_sha, environment, database_type, database_name,
   has_changes, status, conclusion, change_summary
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`+upsert,
		check.Repository, check.PullRequest, check.HeadSHA, check.Environment, check.DatabaseType, check.DatabaseName,
		true, checkStatusCompleted, checkConclusionActionRequired, "Waiting for a fresh plan")
	if err != nil {
		return fmt.Errorf("mark plan pending for %s#%d %s/%s/%s: %w", check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, err)
	}
	return nil
}

// ClearAggregateBlock clears the blocking reason on stored aggregate check
// state. The WHERE clause pins the head SHA and blocking reason the caller
// read, making the clear an optimistic-concurrency write: a block recorded
// concurrently (a different reason, or the same reason re-recorded on a newer
// commit) does not match and is preserved. Returns true when the row was
// cleared.
func (s *checkStore) ClearAggregateBlock(ctx context.Context, check *storage.Check) (bool, error) {
	canonicalizeCheck(check)
	result, err := s.db.ExecContext(ctx, `
		UPDATE checks
		SET blocking_reason = '',
		    error_message = '',
		    `+bumpWriteRevision+`,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		  AND head_sha = ? AND blocking_reason = ?
	`, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName,
		check.HeadSHA, check.BlockingReason)
	if err != nil {
		return false, fmt.Errorf("clear aggregate blocking reason %q for %s#%d %s (head %s): %w",
			check.BlockingReason, check.Repository, check.PullRequest, check.Environment, check.HeadSHA, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("rows affected clearing aggregate blocking reason %q for %s#%d %s: %w",
			check.BlockingReason, check.Repository, check.PullRequest, check.Environment, err)
	}
	return rows > 0, nil
}

// isPlanOnlySuccessful reports whether stored check state is already in the
// plan-only successful state stale cleanup converges to: a completed, successful
// check with no started apply and no pending schema change.
func isPlanOnlySuccessful(check *storage.Check) bool {
	return check.Status == "completed" &&
		check.Conclusion == checkConclusionSuccess &&
		check.ApplyID == 0 &&
		!check.HasChanges
}

// checkApplyLeasePredicate renders the lease guard a terminal check write
// carries when the apply's driver holds its lease. It binds the apply ID, then
// the lease token. The applies row is read through a subquery of an UPDATE on
// checks, so the token check goes through LeaseSourceFence: it serializes
// against a concurrent steal instead of passing against a token the
// statement's snapshot still holds, at whatever isolation level the storage
// session runs.
func checkApplyLeasePredicate(d Dialect) string {
	return " AND EXISTS (SELECT 1 FROM applies lease_apply WHERE lease_apply.id = ? AND " +
		d.LeaseSourceFence("applies", "lease_apply", "id", "lease_token") + ")"
}

// CompleteForApply updates stored check state to a terminal state only if it
// still belongs to the apply being completed.
//
// The completion is computed from a row the caller read earlier, so it can
// miss a schema-removed block stale cleanup recorded since. A row whose stored
// blocking reason is that block keeps its head SHA, reason, and message and
// stays blocking: a successful completion lands as action_required, and any
// other terminal conclusion lands as the caller wrote it. Every CASE reads the
// stored blocking_reason, which is assigned last so MySQL's left-to-right SET
// evaluation and PostgreSQL's old-row evaluation agree.
func (s *checkStore) CompleteForApply(ctx context.Context, check *storage.Check, apply *storage.Apply) (bool, error) {
	canonicalizeCheck(check)
	targets, withWork, refused := rolloutTargetsKeptWithSummary(check)
	var checkRunID any
	if check.CheckRunID != 0 {
		checkRunID = check.CheckRunID
	}
	removed := storage.SchemaRemovedAfterApplyStartedBlockingReason
	removedConclusion := check.Conclusion
	if removedConclusion == checkConclusionSuccess {
		removedConclusion = checkConclusionActionRequired
	}
	leasePredicate := ""
	args := []any{
		removed, check.HeadSHA,
		checkRunID, apply.ID, newOutcomePublishToken(),
		removed, check.HasChanges,
		check.Status,
		removed, removedConclusion, check.Conclusion,
		removed, check.ErrorMessage,
		check.ChangeSummary, targets, withWork, refused, check.PlannedThroughRequestID,
		removed, check.BlockingReason,
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName,
		checkStatusInProgress, apply.ID, apply.ID,
	}
	lease := apply.Lease()
	if lease.Valid() {
		leasePredicate = checkApplyLeasePredicate(s.dialect)
		args = append(args, lease.ApplyID, lease.Token)
	}

	target := fmt.Sprintf("%s#%d %s/%s/%s for apply %s",
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, apply.ApplyIdentifier)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin check completion %s: %w", target, err)
	}
	defer rollbackTx(ctx, tx, "complete check for apply")

	result, err := tx.ExecContext(ctx, `
		UPDATE checks
		SET head_sha        = CASE WHEN COALESCE(blocking_reason, '') = ? THEN head_sha ELSE ? END,
		    check_run_id = ?,
		    apply_id = ?,
		    outcome_publish_token = ?,
		    has_changes     = CASE WHEN COALESCE(blocking_reason, '') = ? THEN TRUE ELSE ? END,
		    status = ?,
		    conclusion      = CASE WHEN COALESCE(blocking_reason, '') = ? THEN ? ELSE ? END,
		    error_message   = CASE WHEN COALESCE(blocking_reason, '') = ? THEN error_message ELSE ? END,
		    change_summary = COALESCE(NULLIF(?, ''), change_summary),`+rolloutTargetsKeptWithSummarySet+`
		    planned_through_request_id = GREATEST(planned_through_request_id, ?),
		    blocking_reason = CASE WHEN COALESCE(blocking_reason, '') = ? THEN blocking_reason ELSE ? END,
		    `+bumpWriteRevision+`,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		  AND status = ?
		  AND apply_id = ?
		  AND NOT EXISTS (
		    SELECT 1
		    FROM applies newer
		    WHERE newer.repository = checks.repository
		      AND newer.pull_request = checks.pull_request
		      AND newer.environment = checks.environment
		      AND newer.database_type = checks.database_type
		      AND newer.database_name = checks.database_name
		      AND newer.id > ?
		      AND `+newerApplyAffectsPRCheck(s.dialect)+`
		  )`+leasePredicate+`
	`, args...)
	if err != nil {
		return false, fmt.Errorf("write check completion %s: %w", target, err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read rows affected by check completion %s: %w", target, err)
	}
	if rows == 0 {
		if err := tx.Commit(); err != nil {
			return false, fmt.Errorf("commit check completion %s that changed no row: %w", target, err)
		}
		if lease.Valid() {
			if err := ensureApplyLeaseStillOwned(ctx, s.db, lease); err != nil {
				return false, err
			}
		}
		return false, nil
	}

	// Read the landed row back in the same transaction, which still holds the
	// row lock the UPDATE took, so the caller sees what was stored: a kept
	// schema-removed block rather than the completion it asked for.
	var headSHA string
	var hasChanges bool
	var conclusion, blockingReason, errorMessage sql.NullString
	if err := tx.QueryRowContext(ctx, `
		SELECT head_sha, has_changes, conclusion, blocking_reason, error_message
		FROM checks
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
	`, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName).Scan(
		&headSHA, &hasChanges, &conclusion, &blockingReason, &errorMessage); err != nil {
		return false, fmt.Errorf("read back check completion %s: %w", target, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit check completion %s: %w", target, err)
	}
	check.HeadSHA = headSHA
	check.HasChanges = hasChanges
	check.Conclusion = conclusion.String
	check.BlockingReason = blockingReason.String
	check.ErrorMessage = errorMessage.String
	return true, nil
}

// MarkActionRequiredForApply marks stored check state action_required for a
// terminal apply only if no newer apply exists for the same target. Unlike
// CompleteForApply, the write does not require the row to be owned by this
// apply: a completed rollback whose claim never landed must still block stale
// success, while a safely cancelled forward apply must release retained
// ownership. Rows owned by an older apply or with no owner qualify; the
// newer-apply guard protects work that started after this terminal outcome.
// Cancelled forward applies additionally require that no completed forward
// task exists under this or an earlier apply for the target.
func (s *checkStore) MarkActionRequiredForApply(ctx context.Context, check *storage.Check, apply *storage.Apply) (bool, error) {
	return s.markActionRequiredForApply(ctx, check, apply, actionRequiredForOutcome)
}

// MarkActionRequiredForHeldApply is MarkActionRequiredForApply with one more
// predicate: the row must still be in progress and owned by this apply. The
// predicate sits in the same UPDATE, so a plan that settles the row between
// the caller's read and this write is never overwritten.
func (s *checkStore) MarkActionRequiredForHeldApply(ctx context.Context, check *storage.Check, apply *storage.Apply) (bool, error) {
	return s.markActionRequiredForApply(ctx, check, apply, actionRequiredForHeldOutcome)
}

// MarkActionRequiredBeforeRollbackRestore marks stored check state
// action_required before a rollback restores tables, conditioned on newest
// being the newest apply of the pull request on the target. The write reports
// no outcome of newest, so the predicates that fence an apply's own terminal
// write (its lease, and a cancelled forward apply's completed tasks) do not
// apply: a newest apply that was cancelled after its rollback source completed
// must not stop the restore from blocking the check.
func (s *checkStore) MarkActionRequiredBeforeRollbackRestore(ctx context.Context, check *storage.Check, newest *storage.Apply) (bool, error) {
	return s.markActionRequiredForApply(ctx, check, newest, actionRequiredBeforeRestore)
}

// actionRequiredWrite says why a write marks a check action_required, which
// decides the predicates beyond the newer-apply guard every write carries.
type actionRequiredWrite int

const (
	// actionRequiredForOutcome records an apply's own terminal outcome.
	actionRequiredForOutcome actionRequiredWrite = iota
	// actionRequiredForHeldOutcome records it only on a row the apply still
	// holds in progress.
	actionRequiredForHeldOutcome
	// actionRequiredBeforeRestore blocks the check before a rollback restores
	// tables, which is not an outcome of the apply named.
	actionRequiredBeforeRestore
)

// fencesApplyOutcome reports whether the write records the apply's own
// outcome, and so carries the apply's lease and cancelled-task fences.
func (w actionRequiredWrite) fencesApplyOutcome() bool {
	return w != actionRequiredBeforeRestore
}

// fencesCancelledForwardTasks reports whether the write must refuse while
// completed forward tasks exist: it records the outcome of a cancelled
// forward apply, which may release the row only when no task completed.
func (w actionRequiredWrite) fencesCancelledForwardTasks(apply *storage.Apply) bool {
	if !w.fencesApplyOutcome() || apply.IsRollback() {
		return false
	}
	return state.IsState(apply.State, state.Apply.Cancelled)
}

func (s *checkStore) markActionRequiredForApply(ctx context.Context, check *storage.Check, apply *storage.Apply, write actionRequiredWrite) (bool, error) {
	canonicalizeCheck(check)
	targets, withWork, refused := rolloutTargetsKeptWithSummary(check)
	var checkRunID any
	if check.CheckRunID != 0 {
		checkRunID = check.CheckRunID
	}
	leasePredicate := ""
	completedTaskPredicate := ""
	args := []any{check.HeadSHA, checkRunID, newOutcomePublishToken(), check.HasChanges, check.Status, check.Conclusion, check.BlockingReason, check.ErrorMessage, check.ChangeSummary, targets, withWork, refused,
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName,
		apply.ID, apply.ID}
	if write.fencesCancelledForwardTasks(apply) {
		completedTaskPredicate = s.completedForwardTaskPredicate(false)
		args = append(args, apply.ID, state.Task.Completed)
	}
	heldPredicate := ""
	if write == actionRequiredForHeldOutcome {
		heldPredicate = `
		  AND status = ? AND apply_id = ?`
		args = append(args, checkStatusInProgress, apply.ID)
	}
	var lease storage.ApplyLease
	if write.fencesApplyOutcome() {
		lease = apply.Lease()
	}
	if lease.Valid() {
		leasePredicate = checkApplyLeasePredicate(s.dialect)
		args = append(args, lease.ApplyID, lease.Token)
	}

	result, err := s.db.ExecContext(ctx, `
		UPDATE checks
		SET head_sha = ?,
		    check_run_id = ?,
		    apply_id = NULL,
		    outcome_publish_token = ?,
		    has_changes = ?,
		    status = ?,
		    conclusion = ?,
		    blocking_reason = ?,
		    error_message = ?,
		    change_summary = COALESCE(NULLIF(?, ''), change_summary),`+rolloutTargetsKeptWithSummarySet+`
		    `+bumpWriteRevision+`,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		  AND (apply_id IS NULL OR apply_id <= ?)
		  AND NOT EXISTS (
		    SELECT 1
		    FROM applies newer
		    WHERE newer.repository = checks.repository
		      AND newer.pull_request = checks.pull_request
		      AND newer.environment = checks.environment
		      AND newer.database_type = checks.database_type
		      AND newer.database_name = checks.database_name
		      AND newer.id > ?
		      AND `+newerApplyAffectsPRCheck(s.dialect)+`
		  )`+completedTaskPredicate+heldPredicate+leasePredicate+`
	`, args...)
	if err != nil {
		return false, err
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if rows == 0 && lease.Valid() {
		if err := ensureApplyLeaseStillOwned(ctx, s.db, lease); err != nil {
			return false, err
		}
	}
	return rows > 0, nil
}

// MarkCancelledApplyFailed records the terminal blocked state for a cancelled
// forward apply when completed task history proves that the target may have
// changed, and claims the row for that apply. Like MarkActionRequiredForApply
// the write does not require the row to already be owned by this apply: a
// cancelled apply whose claim never landed still has to block the stale check
// left behind by the apply that owns the row. Rows owned by an older apply or
// with no owner qualify; the newer-apply guard protects work that started
// after the cancellation, and the completed-task predicate keeps a
// cancellation that is safe to release from being retained here.
func (s *checkStore) MarkCancelledApplyFailed(ctx context.Context, check *storage.Check, apply *storage.Apply) (bool, error) {
	canonicalizeCheck(check)
	targets, withWork, refused := rolloutTargetsKeptWithSummary(check)
	var checkRunID any
	if check.CheckRunID != 0 {
		checkRunID = check.CheckRunID
	}
	leasePredicate := ""
	args := []any{check.HeadSHA, checkRunID, apply.ID, newOutcomePublishToken(), check.HasChanges, check.Status, check.Conclusion, check.BlockingReason, check.ErrorMessage, check.ChangeSummary, targets, withWork, refused,
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName,
		apply.ID, apply.ID, apply.ID, state.Task.Completed}
	lease := apply.Lease()
	if lease.Valid() {
		leasePredicate = checkApplyLeasePredicate(s.dialect)
		args = append(args, lease.ApplyID, lease.Token)
	}

	result, err := s.db.ExecContext(ctx, `
		UPDATE checks
		SET head_sha = ?,
		    check_run_id = ?,
		    apply_id = ?,
		    outcome_publish_token = ?,
		    has_changes = ?,
		    status = ?,
		    conclusion = ?,
		    blocking_reason = ?,
		    error_message = ?,
		    change_summary = COALESCE(NULLIF(?, ''), change_summary),`+rolloutTargetsKeptWithSummarySet+`
		    `+bumpWriteRevision+`,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		  AND (apply_id IS NULL OR apply_id <= ?)
		  AND NOT EXISTS (
		    SELECT 1
		    FROM applies newer
		    WHERE newer.repository = checks.repository
		      AND newer.pull_request = checks.pull_request
		      AND newer.environment = checks.environment
		      AND newer.database_type = checks.database_type
		      AND newer.database_name = checks.database_name
		      AND newer.id > ?
		      AND `+newerApplyAffectsPRCheck(s.dialect)+`
		  )`+s.completedForwardTaskPredicate(true)+leasePredicate+`
	`, args...)
	if err != nil {
		return false, err
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if rows == 0 && lease.Valid() {
		if err := ensureApplyLeaseStillOwned(ctx, s.db, lease); err != nil {
			return false, err
		}
	}
	return rows > 0, nil
}

// newOutcomePublishToken names one write of an apply's terminal outcome, so
// clearing the token after a publish never clears one a later write set.
func newOutcomePublishToken() string {
	return uuid.NewString()
}

// ClearOutcomePublishToken clears the row's outcome publish token while it is
// still the one the caller read. The token is bookkeeping for the GitHub Check
// Run, not stored check state, so updated_at keeps its value: the merge gate
// orders rows by it, and the close cleanup compares it.
func (s *checkStore) ClearOutcomePublishToken(ctx context.Context, check *storage.Check, token string) (bool, error) {
	if token == "" {
		return false, nil
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE checks
		SET outcome_publish_token = NULL,
		    `+bumpWriteRevision+`,
		    updated_at = updated_at
		WHERE id = ? AND outcome_publish_token = ?
	`, check.ID, token)
	if err != nil {
		return false, fmt.Errorf("clear outcome publish token on check %d for %s#%d %s/%s/%s: %w",
			check.ID, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read rows affected clearing outcome publish token on check %d: %w", check.ID, err)
	}
	return rows > 0, nil
}

func (s *checkStore) completedForwardTaskPredicate(required bool) string {
	exists := "NOT EXISTS"
	if required {
		exists = "EXISTS"
	}
	rollbackApply := s.dialect.JSONBooleanIsTrue("task_apply.options", []string{"rollback"})
	return `
		  AND ` + exists + ` (
		    SELECT 1
		    FROM tasks completed_task
		    JOIN applies task_apply ON task_apply.id = completed_task.apply_id
		    WHERE task_apply.repository = checks.repository
		      AND task_apply.pull_request = checks.pull_request
		      AND task_apply.environment = checks.environment
		      AND task_apply.database_type = checks.database_type
		      AND task_apply.database_name = checks.database_name
		      AND task_apply.id <= ?
		      AND completed_task.state = ?
		      AND NOT ` + rollbackApply + `
		  )`
}

// Get returns a check by its unique key (PR + env + database), or nil if not found.
func (s *checkStore) Get(ctx context.Context, repo string, pr int, environment, dbType, database string) (*storage.Check, error) {
	repo = storage.CanonicalKey(repo)
	environment = storage.CanonicalKey(environment)
	dbType = storage.CanonicalKey(dbType)
	database = storage.CanonicalKey(database)
	row := s.db.QueryRowContext(ctx, `
		SELECT `+checkColumns+`
		FROM checks
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
	`, repo, pr, environment, dbType, database)

	return scanCheck(row)
}

// GetAggregateRender returns the stored aggregate render, or nil when none is
// stored.
func (s *checkStore) GetAggregateRender(ctx context.Context, repo string, pr int, environment, dbType, database string) ([]byte, error) {
	repo = storage.CanonicalKey(repo)
	environment = storage.CanonicalKey(environment)
	dbType = storage.CanonicalKey(dbType)
	database = storage.CanonicalKey(database)
	var render sql.NullString
	err := s.db.QueryRowContext(ctx, `
		SELECT aggregate_render
		FROM checks
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
	`, repo, pr, environment, dbType, database).Scan(&render)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load aggregate render for %s#%d %s: %w", repo, pr, environment, err)
	}
	if !render.Valid {
		return nil, nil
	}
	return []byte(render.String), nil
}

// GetByCheckRunID returns a check by GitHub's check run ID, or nil if not found.
func (s *checkStore) GetByCheckRunID(ctx context.Context, checkRunID int64) (*storage.Check, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+checkColumns+`
		FROM checks
		WHERE check_run_id = ?
	`, checkRunID)

	return scanCheck(row)
}

// GetByPR returns all checks for a PR.
func (s *checkStore) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Check, error) {
	repo = storage.CanonicalKey(repo)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+checkColumns+`
		FROM checks
		WHERE repository = ? AND pull_request = ?
		ORDER BY environment, database_type, database_name
	`, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("query checks for %s#%d: %w", repo, pr, err)
	}
	defer utils.CloseAndLog(rows)

	return scanChecks(rows)
}

// GetByDatabase returns all checks for a database across all PRs.
// Used for cross-PR coordination (blocking other PRs when one is applying).
func (s *checkStore) GetByDatabase(ctx context.Context, repo, environment, dbType, database string) ([]*storage.Check, error) {
	repo = storage.CanonicalKey(repo)
	environment = storage.CanonicalKey(environment)
	dbType = storage.CanonicalKey(dbType)
	database = storage.CanonicalKey(database)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+checkColumns+`
		FROM checks
		WHERE repository = ? AND environment = ?
		  AND database_type = ? AND database_name = ?
		ORDER BY pull_request
	`, repo, environment, dbType, database)
	if err != nil {
		return nil, fmt.Errorf("query checks for database %s: %w", database, err)
	}
	defer utils.CloseAndLog(rows)

	return scanChecks(rows)
}

// GetByTarget returns one page of checks for a target across all repositories
// and PRs, in id order after afterID. The merge gate fan-out uses it: a
// CLI/gRPC apply carries no repository, so the fan-out must find every PR
// planned against the target regardless of repo.
func (s *checkStore) GetByTarget(ctx context.Context, environment, dbType, database string, afterID int64, limit int) ([]*storage.Check, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("check page size for target %s/%s in %s must be positive, got %d", dbType, database, environment, limit)
	}
	environment = storage.CanonicalKey(environment)
	dbType = storage.CanonicalKey(dbType)
	database = storage.CanonicalKey(database)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+checkColumns+`
		FROM checks
		WHERE environment = ? AND database_type = ? AND database_name = ?
		  AND id > ?
		ORDER BY id
		LIMIT ?
	`, environment, dbType, database, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("query checks for target %s/%s in %s after id %d: %w", dbType, database, environment, afterID, err)
	}
	defer utils.CloseAndLog(rows)

	return scanChecks(rows)
}

// MarkBlockedForFailedRefresh flips stored check state to a blocking conclusion
// after a merge gate re-plan failed or was deferred. The head SHA predicate
// makes the write optimistic-concurrency: a racing synchronize that already
// stored a result for a newer commit does not match and is preserved. When
// that newer commit's plan read the live schema before the block's position,
// the call returns ErrCheckHeadMovedPastBlock, so the merge gate evaluates the
// newer head instead of leaving its stale pass in place.
//
// Three guards keep the write from replacing state that is already correct or
// newer:
//   - An apply in flight owns the row, and its lifecycle releases it (MG-5). A
//     settled apply's row is blocked only while it still passes: its plan was
//     computed against a schema that has since changed, so it must not keep
//     passing (MG-1). A settled apply's row that already blocks keeps the
//     apply's own result.
//   - A row whose stored plan read the live schema after every apply the
//     block covers already reflects them, so it is the newer write. A plan
//     position stored with a merge gate block or a review-time block does not
//     count: it records a block, not how far a plan reached.
//   - A row already blocked for a review-time reason keeps that reason,
//     because the reviewed plan's block outranks a re-plan failure and only a
//     plan that re-evaluates it may lift it.
//
// When the write goes ahead, the row's plan position is raised to the block's,
// so a plan that read the live schema before the covered applies completed
// cannot replace the row afterwards (MG-1, MG-4). The row is read and written
// under one row lock, so the position and the decision about which fields to
// write cannot be split by a racing plan.
//
// Returns true when the row carries a completed blocking conclusion at this
// head and no apply in flight owns it, whether this call wrote the block or
// one was already stored.
func (s *checkStore) MarkBlockedForFailedRefresh(ctx context.Context, check *storage.Check) (bool, error) {
	canonicalizeCheck(check)
	target := fmt.Sprintf("%s#%d %s/%s/%s (head %s)",
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, check.HeadSHA)

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin mark check blocked for failed refresh %s: %w", target, err)
	}
	defer rollbackTx(ctx, tx, "mark check blocked for failed refresh")

	var current storage.Check
	var applyID sql.NullInt64
	var blockingReason sql.NullString
	err = tx.QueryRowContext(ctx, `
		SELECT head_sha, apply_id, status, conclusion, blocking_reason, planned_through_request_id
		FROM checks
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		FOR UPDATE
	`, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName).
		Scan(&current.HeadSHA, &applyID, &current.Status, &current.Conclusion, &blockingReason, &current.PlannedThroughRequestID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("check vanished before blocked-for-failed-refresh update %s", target)
	}
	if err != nil {
		return false, fmt.Errorf("read check for blocked-for-failed-refresh update %s: %w", target, err)
	}
	current.ApplyID = applyID.Int64
	current.BlockingReason = blockingReason.String

	if current.ApplyID != 0 && !settledApplyStillPasses(&current) {
		// An apply in flight owns the row, or a settled apply's result
		// already blocks; either way the apply's lifecycle stays
		// authoritative and this call changes nothing.
		return false, nil
	}
	if current.HeadSHA != check.HeadSHA {
		// A newer head owns the row, and the block was decided for the head
		// the caller read, so it is never written here (MG-4). The newer
		// head's state stands when it already reflects the block's applies.
		// Otherwise its plan read the live schema before them and could keep
		// passing, so the caller must evaluate the newer head again.
		if newerHeadReflectsBlock(&current, check.PlannedThroughRequestID) {
			return false, nil
		}
		return false, fmt.Errorf("%s moved to head %s, planned through merge gate request %d, before a block through %d: %w",
			target, current.HeadSHA, current.PlannedThroughRequestID, check.PlannedThroughRequestID, storage.ErrCheckHeadMovedPastBlock)
	}
	if storedPlanCoversBlock(&current, check.PlannedThroughRequestID) {
		// A plan that read the live schema after every covered apply already
		// stored this row; it is the newer write.
		return false, nil
	}

	if slices.Contains(storage.ReviewTimeBlockingReasons(), current.BlockingReason) {
		_, err = tx.ExecContext(ctx, `
			UPDATE checks
			SET planned_through_request_id = GREATEST(planned_through_request_id, ?),
			    `+bumpWriteRevision+`,
			    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
			WHERE repository = ? AND pull_request = ?
			  AND environment = ? AND database_type = ? AND database_name = ?
		`, check.PlannedThroughRequestID,
			check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
		if err != nil {
			return false, fmt.Errorf("raise plan position of review-time blocked check %s: %w", target, err)
		}
		if err := tx.Commit(); err != nil {
			return false, fmt.Errorf("commit plan position of review-time blocked check %s: %w", target, err)
		}
		return holdsPlanBlockAtHead(&current, check.HeadSHA), nil
	}

	_, err = tx.ExecContext(ctx, `
		UPDATE checks
		SET has_changes = ?,
		    status = ?,
		    conclusion = ?,
		    blocking_reason = ?,
		    error_message = ?,
		    change_summary = ?,
		    planned_through_request_id = GREATEST(planned_through_request_id, ?),
		    `+bumpWriteRevision+`,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
	`, check.HasChanges, check.Status, check.Conclusion, check.BlockingReason, check.ErrorMessage, nullString(check.ChangeSummary),
		check.PlannedThroughRequestID,
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	if err != nil {
		return false, fmt.Errorf("mark check blocked for failed refresh %s: %w", target, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit check blocked for failed refresh %s: %w", target, err)
	}
	return true, nil
}

// settledApplyStillPasses reports whether an apply-owned row belongs to an
// apply that settled and still passes. Only such a row can carry a stale pass
// for a merge gate block to replace; an in-flight or stopped apply's row is in
// progress, and a settled apply's failure already blocks.
func settledApplyStillPasses(check *storage.Check) bool {
	return check.Status == checkStatusCompleted && check.Conclusion == checkConclusionSuccess
}

// newerHeadReflectsBlock reports whether a row that moved to a newer head
// already reflects every apply a block at blockThrough covers: a plan of that
// head read the live schema after them, or the head already holds a block
// recorded through them.
func newerHeadReflectsBlock(current *storage.Check, blockThrough int64) bool {
	if storedPlanCoversBlock(current, blockThrough) {
		return true
	}
	return holdsPlanBlockAtHead(current, current.HeadSHA) && current.PlannedThroughRequestID >= blockThrough
}

// RaiseMergeGateBlockPosition raises the plan position of a row that still
// holds the given merge gate block at the given head. The row is read and
// written under one row lock, so a plan that replaced the block after the
// caller read the row is seen and left alone.
func (s *checkStore) RaiseMergeGateBlockPosition(ctx context.Context, check *storage.Check) (bool, error) {
	canonicalizeCheck(check)
	target := fmt.Sprintf("%s#%d %s/%s/%s (head %s)",
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName, check.HeadSHA)
	if !slices.Contains(storage.MergeGateBlockingReasons(), check.BlockingReason) {
		return false, fmt.Errorf("raise plan position of %s: %q is not a merge gate blocking reason", target, check.BlockingReason)
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin raise merge gate block position %s: %w", target, err)
	}
	defer rollbackTx(ctx, tx, "raise merge gate block position")

	var current storage.Check
	var applyID sql.NullInt64
	var blockingReason sql.NullString
	err = tx.QueryRowContext(ctx, `
		SELECT head_sha, apply_id, status, conclusion, blocking_reason
		FROM checks
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		FOR UPDATE
	`, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName).
		Scan(&current.HeadSHA, &applyID, &current.Status, &current.Conclusion, &blockingReason)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("check vanished before merge gate block position raise %s", target)
	}
	if err != nil {
		return false, fmt.Errorf("read check for merge gate block position raise %s: %w", target, err)
	}
	current.ApplyID = applyID.Int64
	current.BlockingReason = blockingReason.String
	if !holdsPlanBlockAtHead(&current, check.HeadSHA) || current.BlockingReason != check.BlockingReason {
		// A plan, a push, or an apply replaced the block after the caller
		// read the row. The caller blocks the row again in full.
		return false, nil
	}

	// updated_at is assigned to itself so MySQL's ON UPDATE does not move
	// it: the raise records how far the block reaches, not activity on the
	// PR, so it does not move the PR up the re-plan order.
	_, err = tx.ExecContext(ctx, `
		UPDATE checks
		SET planned_through_request_id = GREATEST(planned_through_request_id, ?),
		    `+bumpWriteRevision+`,
		    updated_at = updated_at
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
	`, check.PlannedThroughRequestID,
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	if err != nil {
		return false, fmt.Errorf("raise merge gate block position %s: %w", target, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit merge gate block position raise %s: %w", target, err)
	}
	return true, nil
}

// storedPlanCoversBlock reports whether the row's stored plan read the live
// schema after every apply a block at blockThrough covers. A merge gate block
// or a review-time block raises the position without a plan, so a row
// carrying one never counts, and neither does a block with no position.
func storedPlanCoversBlock(current *storage.Check, blockThrough int64) bool {
	if blockThrough == 0 {
		return false
	}
	if slices.Contains(storage.MergeGateBlockingReasons(), current.BlockingReason) {
		return false
	}
	if slices.Contains(storage.ReviewTimeBlockingReasons(), current.BlockingReason) {
		return false
	}
	return current.PlannedThroughRequestID >= blockThrough
}

// holdsPlanBlockAtHead reports whether stored check state carries a completed
// blocking conclusion for the given commit with no apply owning the row: the
// block MarkBlockedForFailedRefresh writes, or one it leaves in place. A block
// recorded against a different head does not count, because the aggregate gate
// evaluates the current head. An apply-owned row also blocks merge while its
// apply is in flight (MG-3), but through the apply's lifecycle, which the
// write refused to touch, so it is not reported here.
func holdsPlanBlockAtHead(check *storage.Check, headSHA string) bool {
	return check.ApplyID == 0 &&
		check.HeadSHA == headSHA &&
		check.Status == "completed" &&
		check.Conclusion != checkConclusionSuccess
}

// Delete removes stored check state by ID.
func (s *checkStore) Delete(ctx context.Context, id int64) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM checks WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("delete check %d: %w", id, err)
	}

	return checkRowsAffected(result, storage.ErrCheckNotFound, fmt.Sprintf("deleting check %d", id))
}

// DeleteStalePlanOnly removes a plan-only row no plan can store again. The
// delete is one guarded statement, so an apply that claimed the row, or a
// newer write that moved it off the head the caller read it at, after the
// caller read it keeps the row. A row already gone counts as removed.
func (s *checkStore) DeleteStalePlanOnly(ctx context.Context, check *storage.Check, readHeadSHA string) (bool, error) {
	canonicalizeCheck(check)
	target := fmt.Sprintf("%s#%d %s/%s/%s",
		check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	if _, err := s.db.ExecContext(ctx, `
		DELETE FROM checks
		WHERE repository = ? AND pull_request = ?
		  AND environment = ? AND database_type = ? AND database_name = ?
		  AND status != ? AND apply_id IS NULL AND head_sha = ?
	`, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName,
		checkStatusInProgress, readHeadSHA); err != nil {
		return false, fmt.Errorf("delete stale plan-only check %s read at %s: %w", target, readHeadSHA, err)
	}
	current, err := s.Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
	if err != nil {
		return false, fmt.Errorf("re-read stale plan-only check %s after delete: %w", target, err)
	}
	return current == nil, nil
}

// ListRemovableOnPRClose returns the stored check state a close of the PR
// removes, for DeleteListedIfUnchanged to delete, retaining apply-owned rows
// the close must not unblock. Once an apply has started, its stored check
// state is authoritative until an operator reconciles the target environment —
// closing and reopening the PR must not convert it into a passing aggregate.
//
// Plan-only rows (apply_id unset) are always listed: no apply ever reached
// the live database for them, so a reopened PR starts clean.
//
// On a merged close, an apply-owned row is retained when it is either:
//
//   - in_progress: the apply may still be changing the live database, even
//     when PR-close cleanup found no non-terminal apply in the applies
//     table; or
//   - concluded as anything but success (action_required, failure, or
//     unset): the apply reached the live database and the row records that
//     operator attention is still required, e.g. the schema change was
//     removed from the PR after the apply started or a rollback completed.
//
// Apply-owned rows whose conclusion is success are listed on a merged
// close: the apply finished cleanly and the merged PR carries the applied
// schema, so nothing remains for the row to block.
//
// On an unmerged close, every apply-owned row is retained, including rows
// whose conclusion is success. A stored success only proves the database
// matched the PR when the row was last written — a commit that removed the
// applied change may close the PR before stale cleanup converts the row to
// action_required, and the unmerged branch means the change never landed.
// Reopen-time stale cleanup converges the retained row: it converts it to
// action_required when the schema change is gone from the PR, or a fresh
// plan result replaces it when the change is still present.
func (s *checkStore) ListRemovableOnPRClose(ctx context.Context, repo string, pr int, merged bool) ([]*storage.Check, error) {
	repo = storage.CanonicalKey(repo)
	if merged {
		rows, err := s.db.QueryContext(ctx, `
			SELECT `+removableCheckColumns+`
			FROM checks
			WHERE repository = ? AND pull_request = ?
			  AND (apply_id IS NULL OR (status != ? AND conclusion = ?))
			ORDER BY id
		`, repo, pr, checkStatusInProgress, checkConclusionSuccess)
		if err != nil {
			return nil, fmt.Errorf("list removable checks for merged closed PR %s#%d: %w", repo, pr, err)
		}
		defer utils.CloseAndLog(rows)
		return scanRemovableChecks(rows)
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT `+removableCheckColumns+`
		FROM checks
		WHERE repository = ? AND pull_request = ?
		  AND apply_id IS NULL
		ORDER BY id
	`, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("list plan-only checks for unmerged closed PR %s#%d: %w", repo, pr, err)
	}
	defer utils.CloseAndLog(rows)
	return scanRemovableChecks(rows)
}

// DeleteListedIfUnchanged deletes each listed row only while it is still the
// row ListRemovableOnPRClose returned, and returns the rows it kept because
// they were written since. Each row is read by ID under FOR UPDATE and compared
// with the listing in the same transaction as its delete, so a write that
// reaches the row after the comparison waits on the row lock and then finds it
// deleted, rather than being deleted itself.
//
// The comparison covers every column the listing read, the write revision
// included, rather than updated_at alone: updated_at is whole-second on MySQL,
// so a rewrite in the same second as the listed write keeps its timestamp and
// would look unchanged. Every write raises the write revision, so a rewrite is
// kept even when it lands in the same second and stores exactly the listed
// values, such as a reopened PR's plan of the same commit; deleting that row
// would leave the reopened PR without it until its next plan.
//
// A listed row already gone is what the caller wanted and is neither deleted
// nor kept. A row inserted since the listing has an ID the listing does not
// name, so it is never touched.
func (s *checkStore) DeleteListedIfUnchanged(ctx context.Context, listed []*storage.Check) ([]*storage.Check, error) {
	if len(listed) == 0 {
		return nil, nil
	}
	ordered := slices.Clone(listed)
	// A fixed lock order keeps two deletes over overlapping rows from
	// deadlocking each other.
	slices.SortFunc(ordered, func(a, b *storage.Check) int { return cmp.Compare(a.ID, b.ID) })

	var kept []*storage.Check
	err := withLockRetry(ctx, s.classifier, "delete listed check state for closed PR", func() error {
		kept = nil
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return fmt.Errorf("begin listed check state delete: %w", err)
		}
		defer rollbackTx(ctx, tx, "delete listed check state")

		for _, row := range ordered {
			target := fmt.Sprintf("%s#%d %s/%s/%s (check %d)",
				row.Repository, row.PullRequest, row.Environment, row.DatabaseType, row.DatabaseName, row.ID)
			current, err := scanRemovableCheck(tx.QueryRowContext(ctx, `
				SELECT `+removableCheckColumns+`
				FROM checks
				WHERE id = ?
				FOR UPDATE
			`, row.ID))
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return fmt.Errorf("read listed check state %s: %w", target, err)
			}
			if !checkRowUnchanged(row, current) {
				kept = append(kept, current)
				continue
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM checks WHERE id = ?`, row.ID); err != nil {
				return fmt.Errorf("delete listed check state %s: %w", target, err)
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit listed check state delete: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return kept, nil
}

// checkRowUnchanged reports whether current still holds every value listed
// was read with.
func checkRowUnchanged(listed, current *storage.Check) bool {
	return listed.ID == current.ID &&
		listed.Repository == current.Repository &&
		listed.PullRequest == current.PullRequest &&
		listed.HeadSHA == current.HeadSHA &&
		listed.Environment == current.Environment &&
		listed.DatabaseType == current.DatabaseType &&
		listed.DatabaseName == current.DatabaseName &&
		listed.CheckRunID == current.CheckRunID &&
		listed.ApplyID == current.ApplyID &&
		listed.HasChanges == current.HasChanges &&
		listed.Status == current.Status &&
		listed.Conclusion == current.Conclusion &&
		listed.BlockingReason == current.BlockingReason &&
		listed.ErrorMessage == current.ErrorMessage &&
		listed.ChangeSummary == current.ChangeSummary &&
		listed.RolloutTargets == current.RolloutTargets &&
		listed.RolloutTargetsWithWork == current.RolloutTargetsWithWork &&
		listed.PlanRefused == current.PlanRefused &&
		listed.PlannedThroughRequestID == current.PlannedThroughRequestID &&
		bytes.Equal(listed.AggregateRender, current.AggregateRender) &&
		listed.OutcomePublishToken == current.OutcomePublishToken &&
		listed.WriteRevision == current.WriteRevision &&
		listed.CreatedAt.Equal(current.CreatedAt) &&
		listed.UpdatedAt.Equal(current.UpdatedAt)
}

// scanCheck scans a single check row, returning nil if not found.
func scanCheck(row *sql.Row) (*storage.Check, error) {
	check, err := scanCheckInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return check, err
}

// scanChecks scans multiple check rows.
func scanChecks(rows *sql.Rows) ([]*storage.Check, error) {
	var checks []*storage.Check
	for rows.Next() {
		check, err := scanCheckInto(rows)
		if err != nil {
			return nil, err
		}
		checks = append(checks, check)
	}
	return checks, rows.Err()
}

// scanRemovableChecks scans rows selected with removableCheckColumns.
func scanRemovableChecks(rows *sql.Rows) ([]*storage.Check, error) {
	var checks []*storage.Check
	for rows.Next() {
		check, err := scanRemovableCheck(rows)
		if err != nil {
			return nil, err
		}
		checks = append(checks, check)
	}
	return checks, rows.Err()
}

// scanRemovableCheck scans a row selected with removableCheckColumns.
func scanRemovableCheck(s scanner) (*storage.Check, error) {
	var render sql.NullString
	var revision int64
	check, err := scanCheckInto(s, &render, &revision)
	if err != nil {
		return nil, err
	}
	check.WriteRevision = revision
	if render.Valid && render.String != "" {
		check.AggregateRender = []byte(render.String)
	}
	return check, nil
}

// scanCheckInto scans check data from any scanner (Row or Rows). extra
// receives any columns selected after checkColumns.
func scanCheckInto(s scanner, extra ...any) (*storage.Check, error) {
	var check storage.Check
	var checkRunID, applyID sql.NullInt64
	var conclusion, blockingReason, errorMessage, changeSummary, outcomePublishToken sql.NullString

	dest := []any{
		&check.ID, &check.Repository, &check.PullRequest, &check.HeadSHA,
		&check.Environment, &check.DatabaseType, &check.DatabaseName,
		&checkRunID, &applyID, &check.HasChanges, &check.Status, &conclusion,
		&blockingReason, &errorMessage, &changeSummary, &check.RolloutTargets, &check.RolloutTargetsWithWork,
		&check.PlanRefused, &check.PlannedThroughRequestID, &check.CreatedAt, &check.UpdatedAt, &outcomePublishToken,
	}
	err := s.Scan(append(dest, extra...)...)
	if err != nil {
		return nil, err
	}

	if checkRunID.Valid {
		check.CheckRunID = checkRunID.Int64
	}
	if applyID.Valid {
		check.ApplyID = applyID.Int64
	}
	if conclusion.Valid {
		check.Conclusion = conclusion.String
	}
	if blockingReason.Valid {
		check.BlockingReason = blockingReason.String
	}
	if errorMessage.Valid {
		check.ErrorMessage = errorMessage.String
	}
	if changeSummary.Valid {
		check.ChangeSummary = changeSummary.String
	}
	if outcomePublishToken.Valid {
		check.OutcomePublishToken = outcomePublishToken.String
	}

	return &check, nil
}
