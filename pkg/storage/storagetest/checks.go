package storagetest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// TestChecks runs the behavioral parity suite for storage.CheckStore: keyed
// upserts, aggregate and per-database row isolation, apply ownership, and
// review-time deployment drift disposition.
func TestChecks(t *testing.T, h Harness) {
	t.Run("CanonicalIdentityKey", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		check := &storage.Check{
			Repository: "MixedCase/Sample-Repo", PullRequest: 123, HeadSHA: "abc123",
			Environment: "Staging", DatabaseType: "MySQL", DatabaseName: "Orders_DB",
			Status: "completed", Conclusion: "success",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		stored, err := store.Checks().Get(ctx, "MIXEDCASE/SAMPLE-REPO", 123, "STAGING", "MYSQL", "ORDERS_DB")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "mixedcase/sample-repo", stored.Repository)
		assert.Equal(t, "staging", stored.Environment)
		assert.Equal(t, "mysql", stored.DatabaseType)
		assert.Equal(t, "orders_db", stored.DatabaseName)

		check.Repository = "MIXEDCASE/SAMPLE-REPO"
		check.Environment = "STAGING"
		check.DatabaseType = "MYSQL"
		check.DatabaseName = "ORDERS_DB"
		check.HeadSHA = "def456"
		require.NoError(t, store.Checks().Upsert(ctx, check))

		checks, err := store.Checks().GetByDatabase(ctx, "MixedCase/Sample-Repo", "Staging", "MySQL", "Orders_DB")
		require.NoError(t, err)
		require.Len(t, checks, 1)
		assert.Equal(t, "def456", checks[0].HeadSHA)

		checks, err = store.Checks().GetByPR(ctx, "MIXEDCASE/SAMPLE-REPO", 123)
		require.NoError(t, err)
		require.Len(t, checks, 1)
		removable, err := store.Checks().ListRemovableOnPRClose(ctx, "MixedCase/Sample-Repo", 123, false)
		require.NoError(t, err)
		require.Len(t, removable, 1)
		kept, err := store.Checks().DeleteListedIfUnchanged(ctx, removable)
		require.NoError(t, err)
		assert.Empty(t, kept)
		checks, err = store.Checks().GetByPR(ctx, "mixedcase/sample-repo", 123)
		require.NoError(t, err)
		assert.Empty(t, checks)
	})

	t.Run("Upsert", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		check := &storage.Check{
			Repository:     "org/repo",
			PullRequest:    123,
			HeadSHA:        "abc123",
			Environment:    "staging",
			DatabaseType:   storage.DatabaseTypeVitess,
			DatabaseName:   "orders",
			CheckRunID:     101,
			HasChanges:     true,
			Status:         "pending_apply",
			Conclusion:     "action_required",
			BlockingReason: "schema_change_pending",
			ErrorMessage:   "apply required",
			ChangeSummary:  "1 altered",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		stored, err := store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeVitess, "orders")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Positive(t, stored.ID)
		assert.Equal(t, check.Repository, stored.Repository)
		assert.Equal(t, check.PullRequest, stored.PullRequest)
		assert.Equal(t, check.HeadSHA, stored.HeadSHA)
		assert.Equal(t, check.CheckRunID, stored.CheckRunID)
		assert.True(t, stored.HasChanges)
		assert.Equal(t, check.Status, stored.Status)
		assert.Equal(t, check.Conclusion, stored.Conclusion)
		assert.Equal(t, check.BlockingReason, stored.BlockingReason)
		assert.Equal(t, check.ErrorMessage, stored.ErrorMessage)
		assert.Equal(t, check.ChangeSummary, stored.ChangeSummary)
		assert.NotZero(t, stored.CreatedAt)
		assert.NotZero(t, stored.UpdatedAt)

		check.HeadSHA = "def456"
		check.CheckRunID = 202
		check.HasChanges = false
		check.Status = "completed"
		check.Conclusion = "success"
		check.BlockingReason = ""
		check.ErrorMessage = ""
		check.ChangeSummary = ""
		require.NoError(t, store.Checks().Upsert(ctx, check))

		stored, err = store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeVitess, "orders")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "def456", stored.HeadSHA)
		assert.Equal(t, int64(202), stored.CheckRunID)
		assert.False(t, stored.HasChanges)
		assert.Equal(t, "completed", stored.Status)
		assert.Equal(t, "success", stored.Conclusion)
		assert.Empty(t, stored.BlockingReason)
		assert.Empty(t, stored.ErrorMessage)
		assert.Equal(t, "1 altered", stored.ChangeSummary, "ordinary state transitions preserve the plan summary")

		byRunID, err := store.Checks().GetByCheckRunID(ctx, 202)
		require.NoError(t, err)
		require.NotNil(t, byRunID)
		assert.Equal(t, stored.ID, byRunID.ID)
		missingByRunID, err := store.Checks().GetByCheckRunID(ctx, 999)
		require.NoError(t, err)
		assert.Nil(t, missingByRunID)

		missing, err := store.Checks().Get(ctx, "org/repo", 999, "staging", storage.DatabaseTypeVitess, "orders")
		require.NoError(t, err)
		assert.Nil(t, missing)
	})

	t.Run("AggregateAndPerDatabaseRows", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		emptyByPR, err := store.Checks().GetByPR(ctx, "org/repo", 123)
		require.NoError(t, err)
		assert.Empty(t, emptyByPR)
		emptyByDatabase, err := store.Checks().GetByDatabase(ctx, "org/repo", "staging", storage.DatabaseTypeMySQL, "orders")
		require.NoError(t, err)
		assert.Empty(t, emptyByDatabase)

		rows := []*storage.Check{
			{Repository: "org/repo", PullRequest: 123, HeadSHA: "abc", Environment: "_aggregate", DatabaseType: "_aggregate", DatabaseName: "_aggregate", CheckRunID: 500, Status: "completed", Conclusion: "failure"},
			{Repository: "org/repo", PullRequest: 123, HeadSHA: "abc", Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "orders", Status: "completed", Conclusion: "action_required", HasChanges: true},
			{Repository: "org/repo", PullRequest: 123, HeadSHA: "abc", Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "orders", Status: "completed", Conclusion: "success"},
			{Repository: "org/repo", PullRequest: 456, HeadSHA: "def", Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "orders", Status: "completed", Conclusion: "success"},
		}
		for _, row := range rows {
			require.NoError(t, store.Checks().Upsert(ctx, row))
		}
		zeroRunID, err := store.Checks().GetByCheckRunID(ctx, 0)
		require.NoError(t, err)
		assert.Nil(t, zeroRunID)

		checks, err := store.Checks().GetByPR(ctx, "org/repo", 123)
		require.NoError(t, err)
		require.Len(t, checks, 3)
		assert.Equal(t, []string{"_aggregate", "production", "staging"}, []string{checks[0].Environment, checks[1].Environment, checks[2].Environment})

		byDatabase, err := store.Checks().GetByDatabase(ctx, "org/repo", "staging", storage.DatabaseTypeMySQL, "orders")
		require.NoError(t, err)
		require.Len(t, byDatabase, 2)
		assert.Equal(t, []int{123, 456}, []int{byDatabase[0].PullRequest, byDatabase[1].PullRequest})

		aggregate, err := store.Checks().Get(ctx, "org/repo", 123, "_aggregate", "_aggregate", "_aggregate")
		require.NoError(t, err)
		require.NotNil(t, aggregate)
		assert.Equal(t, int64(500), aggregate.CheckRunID)

		aggregateID := aggregate.ID
		require.NoError(t, store.Checks().Delete(ctx, aggregateID))
		aggregate, err = store.Checks().Get(ctx, "org/repo", 123, "_aggregate", "_aggregate", "_aggregate")
		require.NoError(t, err)
		assert.Nil(t, aggregate)

		perDatabase, err := store.Checks().Get(ctx, "org/repo", 123, "production", storage.DatabaseTypeMySQL, "orders")
		require.NoError(t, err)
		assert.NotNil(t, perDatabase, "deleting the aggregate row must not remove per-database state")
		require.ErrorIs(t, store.Checks().Delete(ctx, aggregateID), storage.ErrCheckNotFound)
	})

	t.Run("UpsertPlanResultPreservesApplyOwnership", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "ownership_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply-owned-check", 700, state.Apply.Running, "staging")
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "old-sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "ownership_db",
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress",
		}))

		planStored, err := store.Checks().UpsertPlanResult(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "new-sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "ownership_db",
			HasChanges: false, Status: "completed", Conclusion: "success",
		}, storage.PlanDriftClean, storage.UnorderedPlan)
		require.NoError(t, err)
		assert.False(t, planStored, "a write the ownership guard refuses must report that it did not land")

		stored, err := store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeMySQL, "ownership_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "old-sha", stored.HeadSHA)
		assert.Equal(t, "in_progress", stored.Status)
		assert.Empty(t, stored.Conclusion)
		assert.True(t, stored.HasChanges)
		assert.Equal(t, apply.ID, stored.ApplyID)

		completion := *stored
		completion.Status = "completed"
		completion.Conclusion = "success"
		completion.HasChanges = false
		updated, err := store.Checks().CompleteForApply(ctx, &completion, apply)
		require.NoError(t, err)
		require.True(t, updated)

		stored, err = store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeMySQL, "ownership_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "completed", stored.Status)
		assert.Equal(t, "success", stored.Conclusion)
		assert.Equal(t, apply.ID, stored.ApplyID)
	})

	t.Run("UpsertPlanResultReplacesUnownedState", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		key := &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "old-sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "unowned_db",
			HasChanges: true, Status: "in_progress",
		}
		require.NoError(t, store.Checks().Upsert(ctx, key))

		key.HeadSHA = "new-sha"
		key.HasChanges = false
		key.Status = "completed"
		key.Conclusion = "success"
		planStored, err := store.Checks().UpsertPlanResult(ctx, key, storage.PlanDriftClean, storage.UnorderedPlan)
		require.NoError(t, err)
		assert.True(t, planStored)

		// Rewriting the row with the values it already holds changes no columns.
		// The write still landed, and must not be reported as a refusal.
		planStored, err = store.Checks().UpsertPlanResult(ctx, key, storage.PlanDriftClean, storage.UnorderedPlan)
		require.NoError(t, err)
		assert.True(t, planStored, "a repeated plan write that changes nothing still landed")

		stored, err := store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeMySQL, "unowned_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "new-sha", stored.HeadSHA)
		assert.Equal(t, "completed", stored.Status)
		assert.Equal(t, "success", stored.Conclusion)
		assert.Zero(t, stored.ApplyID)
	})

	// Two plans for the same head race: one read the schema before an apply
	// on the target completed, the other after. Whichever order they land in,
	// the newer plan's result stays, and a block with no plan behind it
	// always lands without lowering the marker.
	t.Run("UpsertPlanResultOrdering", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		plan := func(conclusion string) *storage.Check {
			return &storage.Check{
				Repository: "org/repo", PullRequest: 321, HeadSHA: "head",
				Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "ordered_db",
				HasChanges: true, Status: "completed", Conclusion: conclusion,
			}
		}
		get := func() *storage.Check {
			stored, err := store.Checks().Get(ctx, "org/repo", 321, "staging", storage.DatabaseTypeMySQL, "ordered_db")
			require.NoError(t, err)
			require.NotNil(t, stored)
			return stored
		}

		stored, err := store.Checks().UpsertPlanResult(ctx, plan("success"), storage.PlanDriftClean, storage.OrderedPlan(7))
		require.NoError(t, err)
		require.True(t, stored)
		assert.Equal(t, int64(7), get().PlannedThroughRequestID, "an insert records the plan's position")

		stored, err = store.Checks().UpsertPlanResult(ctx, plan("neutral"), storage.PlanDriftClean, storage.OrderedPlan(5))
		require.ErrorIs(t, err, storage.ErrCheckPlannedThroughNewerRequest)
		assert.False(t, stored)
		assert.Equal(t, "success", get().Conclusion, "the older plan does not replace the newer result")
		assert.Equal(t, int64(7), get().PlannedThroughRequestID)

		stored, err = store.Checks().UpsertPlanResult(ctx, plan("neutral"), storage.PlanDriftClean, storage.OrderedPlan(7))
		require.NoError(t, err)
		require.True(t, stored, "a plan through the same request lands")
		assert.Equal(t, "neutral", get().Conclusion)

		stored, err = store.Checks().UpsertPlanResult(ctx, plan("success"), storage.PlanDriftClean, storage.OrderedPlan(9))
		require.NoError(t, err)
		require.True(t, stored)
		assert.Equal(t, int64(9), get().PlannedThroughRequestID, "a newer plan raises the marker")

		stored, err = store.Checks().UpsertPlanResult(ctx, plan("action_required"), storage.PlanDriftClean, storage.UnorderedPlan)
		require.NoError(t, err)
		require.True(t, stored, "an unordered block always lands")
		got := get()
		assert.Equal(t, "action_required", got.Conclusion)
		assert.Equal(t, int64(9), got.PlannedThroughRequestID, "an unordered write keeps the marker")
	})

	t.Run("RecoverApplyOwnedCheckWithNoOpPlan", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "recovery_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply-noop-check", 701, state.Apply.Running, "staging")
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "same-sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "recovery_db",
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress", BlockingReason: "schema_change_running",
		}))

		noOp := &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "same-sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "recovery_db",
			HasChanges: false, Status: "completed", Conclusion: "success",
		}
		// The ownership guard refuses this write — which is what the explicit
		// recovery path below exists to resolve for a no-op plan on the same head.
		planStored, err := store.Checks().UpsertPlanResult(ctx, noOp, storage.PlanDriftClean, storage.UnorderedPlan)
		require.NoError(t, err)
		require.False(t, planStored)

		recovered, err := store.Checks().RecoverApplyOwnedCheckWithNoOpPlan(ctx, noOp, storage.UnorderedPlan)
		require.NoError(t, err)
		require.True(t, recovered)

		stored, err := store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeMySQL, "recovery_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "completed", stored.Status)
		assert.Equal(t, "success", stored.Conclusion)
		assert.False(t, stored.HasChanges)
		assert.Zero(t, stored.ApplyID)
		assert.Empty(t, stored.BlockingReason)
	})

	// A no-op plan that read the schema before a newer apply on the target
	// completed cannot prove the target matches, so it does not release the
	// apply's row. A plan at or past the row's position does, and the row
	// takes that position.
	t.Run("RecoverApplyOwnedCheckWithNoOpPlanOrdering", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "recovery_order_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply-noop-order", 703, state.Apply.Running, "staging")
		planned, err := store.Checks().UpsertPlanResult(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 124, HeadSHA: "same-sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "recovery_order_db",
			HasChanges: true, Status: "completed", Conclusion: "success",
		}, storage.PlanDriftClean, storage.OrderedPlan(20))
		require.NoError(t, err)
		require.True(t, planned)
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 124, HeadSHA: "same-sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "recovery_order_db",
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress", BlockingReason: "schema_change_running",
		}))
		get := func() *storage.Check {
			stored, err := store.Checks().Get(ctx, "org/repo", 124, "staging", storage.DatabaseTypeMySQL, "recovery_order_db")
			require.NoError(t, err)
			require.NotNil(t, stored)
			return stored
		}
		require.Equal(t, int64(20), get().PlannedThroughRequestID, "the seed records the row's position")

		noOp := &storage.Check{
			Repository: "org/repo", PullRequest: 124, HeadSHA: "same-sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "recovery_order_db",
			HasChanges: false, Status: "completed", Conclusion: "success",
		}
		recovered, err := store.Checks().RecoverApplyOwnedCheckWithNoOpPlan(ctx, noOp, storage.OrderedPlan(19))
		require.NoError(t, err)
		assert.False(t, recovered, "an older plan does not release the apply's row")
		assert.Equal(t, "in_progress", get().Status)
		assert.Equal(t, apply.ID, get().ApplyID)

		recovered, err = store.Checks().RecoverApplyOwnedCheckWithNoOpPlan(ctx, noOp, storage.OrderedPlan(25))
		require.NoError(t, err)
		require.True(t, recovered)
		got := get()
		assert.Equal(t, "success", got.Conclusion)
		assert.Zero(t, got.ApplyID)
		assert.Equal(t, int64(25), got.PlannedThroughRequestID, "recovery records the plan's position")
	})

	t.Run("RecoverApplyOwnedCheckRequiresNoOpSuccess", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "recovery_guard_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "recovery-guard", 702, state.Apply.Running, "staging")
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "same-sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "recovery_guard_db",
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress", BlockingReason: "schema_change_running",
		}))

		// Only a successful no-op plan proves the target already matches the
		// PR schema; any other plan result must leave the apply owning the row.
		for name, plan := range map[string]*storage.Check{
			"PlanWithChanges": {Status: "completed", Conclusion: "success", HasChanges: true},
			"FailedPlan":      {Status: "completed", Conclusion: "failure", HasChanges: false},
			"InProgressPlan":  {Status: "in_progress", HasChanges: false},
		} {
			plan.Repository = "org/repo"
			plan.PullRequest = 123
			plan.HeadSHA = "same-sha"
			plan.Environment = "staging"
			plan.DatabaseType = storage.DatabaseTypeMySQL
			plan.DatabaseName = "recovery_guard_db"
			recovered, err := store.Checks().RecoverApplyOwnedCheckWithNoOpPlan(ctx, plan, storage.UnorderedPlan)
			require.NoError(t, err, name)
			assert.False(t, recovered, name)
		}

		stored, err := store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeMySQL, "recovery_guard_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "in_progress", stored.Status)
		assert.Equal(t, apply.ID, stored.ApplyID)
		assert.Equal(t, "schema_change_running", stored.BlockingReason)
	})

	t.Run("CompleteForApplyGuards", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "complete_guard_db", storage.DatabaseTypeMySQL)
		owner := CreateApplyWithStateAndEnv(t, store, lock, "complete-owner", 703, state.Apply.Running, "staging")
		check := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: owner.ID, HasChanges: true, Status: "in_progress",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		completion := *check
		completion.Status = "completed"
		completion.Conclusion = "success"
		completion.HasChanges = false

		// An apply that does not own the row must not complete it.
		intruder := CreateApplyWithStateAndEnv(t, store, lock, "complete-intruder", 704, state.Apply.Completed, "staging")
		updated, err := store.Checks().CompleteForApply(ctx, &completion, intruder)
		require.NoError(t, err)
		assert.False(t, updated, "completion by a non-owning apply must not land")

		// Once a newer apply exists for the same key, the owner's completion
		// must not land either: the newer apply's outcome is authoritative.
		updated, err = store.Checks().CompleteForApply(ctx, &completion, owner)
		require.NoError(t, err)
		assert.False(t, updated, "completion must not overwrite state a newer apply owns")

		stored, err := store.Checks().Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "in_progress", stored.Status)
		assert.Empty(t, stored.Conclusion)
		assert.Equal(t, owner.ID, stored.ApplyID)
	})

	// Every terminal outcome write leaves a token naming it, so reconciliation
	// can find a stored outcome no Check Run was shown. A publish clears only
	// the token it read: an outcome written after that read stays owed, and
	// the clear leaves updated_at alone. A row is found only while its apply is
	// the newest for the target and it has settled for the given time.
	t.Run("OutcomePublishTokenTracksUnpublishedOutcomes", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "outcome_token_db", storage.DatabaseTypeMySQL)
		apply := &storage.Apply{
			ApplyIdentifier: "outcome-token-apply", LockID: lock.ID, PlanID: 720,
			Database: lock.DatabaseName, DatabaseType: lock.DatabaseType,
			Repository: lock.Repository, PullRequest: lock.PullRequest, Environment: "staging",
			Engine: storage.EngineForType(lock.DatabaseType), State: state.Apply.Completed, InstallationID: 4242,
		}
		id, err := store.Applies().Create(ctx, apply)
		require.NoError(t, err)
		apply.ID = id

		check := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))
		get := func() *storage.Check {
			stored, err := store.Checks().Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
			require.NoError(t, err)
			require.NotNil(t, stored)
			return stored
		}
		unpublished := func(settledFor time.Duration) []string {
			applies, err := store.Applies().FindTerminalWithUnpublishedCheck(ctx, settledFor, 0, 10)
			require.NoError(t, err)
			var ids []string
			for _, a := range applies {
				ids = append(ids, a.ApplyIdentifier)
			}
			return ids
		}
		assert.Empty(t, get().OutcomePublishToken, "a row no terminal write touched owes no publish")

		completion := *check
		completion.Status = "completed"
		completion.Conclusion = "success"
		completion.HasChanges = false
		updated, err := store.Checks().CompleteForApply(ctx, &completion, apply)
		require.NoError(t, err)
		require.True(t, updated)
		completed := get()
		firstToken := completed.OutcomePublishToken
		require.NotEmpty(t, firstToken, "the completion leaves a token naming it")
		assert.Equal(t, []string{apply.ApplyIdentifier}, unpublished(0))
		assert.Empty(t, unpublished(time.Hour), "a row written moments ago is left to the publisher that wrote it")

		// A later terminal write for the same target replaces the token, so a
		// publisher that read the first one cannot clear the second.
		demand := *completed
		demand.Conclusion = "action_required"
		demand.HasChanges = true
		updated, err = store.Checks().MarkActionRequiredForApply(ctx, &demand, apply)
		require.NoError(t, err)
		require.True(t, updated)
		rewritten := get()
		secondToken := rewritten.OutcomePublishToken
		require.NotEmpty(t, secondToken)
		assert.NotEqual(t, firstToken, secondToken, "each terminal write names itself")

		cleared, err := store.Checks().ClearOutcomePublishToken(ctx, completed, firstToken)
		require.NoError(t, err)
		assert.False(t, cleared, "a token a later write replaced is not cleared")
		assert.Equal(t, secondToken, get().OutcomePublishToken)
		assert.Equal(t, []string{apply.ApplyIdentifier}, unpublished(0), "the newer outcome is still owed a publish")

		cleared, err = store.Checks().ClearOutcomePublishToken(ctx, rewritten, secondToken)
		require.NoError(t, err)
		assert.True(t, cleared)
		afterClear := get()
		assert.Empty(t, afterClear.OutcomePublishToken)
		// Both times are read back from storage, so no dialect rounding sits
		// between them.
		assert.WithinDuration(t, rewritten.UpdatedAt, afterClear.UpdatedAt, 0, "the clear is not a write of stored check state")
		assert.Equal(t, "action_required", afterClear.Conclusion)
		assert.Empty(t, unpublished(0), "a published outcome is not owed again")

		// A newer apply for the target owns what the target shows next, so the
		// older apply's row is not returned even while it still owes a publish.
		updated, err = store.Checks().MarkActionRequiredForApply(ctx, &demand, apply)
		require.NoError(t, err)
		require.True(t, updated)
		require.NotEmpty(t, get().OutcomePublishToken)
		CreateApplyWithStateAndEnv(t, store, lock, "outcome-token-newer", 721, state.Apply.Running, "staging")
		assert.Empty(t, unpublished(0))
	})

	// A failed publish changes nothing on the row, so the rows that keep
	// failing would fill every page if pages started from the same place.
	// Pages walk the apply id instead: the call after a full page reaches the
	// owed rows past it, and a caller that starts over after a short page
	// comes back to the first.
	t.Run("FindTerminalWithUnpublishedCheckPagesPastRowsThatKeepFailing", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		var owed []*storage.Apply
		for i, database := range []string{"outcome_page_a_db", "outcome_page_b_db", "outcome_page_c_db"} {
			lock := CreateLock(t, store, database, storage.DatabaseTypeMySQL)
			apply := &storage.Apply{
				ApplyIdentifier: "outcome-page-" + database, LockID: lock.ID, PlanID: int64(730 + i),
				Database: lock.DatabaseName, DatabaseType: lock.DatabaseType,
				Repository: lock.Repository, PullRequest: lock.PullRequest, Environment: "staging",
				Engine: storage.EngineForType(lock.DatabaseType), State: state.Apply.Failed, InstallationID: 4242,
			}
			id, err := store.Applies().Create(ctx, apply)
			require.NoError(t, err)
			apply.ID = id
			check := &storage.Check{
				Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
				Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
				ApplyID: apply.ID, HasChanges: true, Status: "in_progress",
			}
			require.NoError(t, store.Checks().Upsert(ctx, check))
			check.Status = "completed"
			check.Conclusion = "failure"
			updated, err := store.Checks().CompleteForApply(ctx, check, apply)
			require.NoError(t, err)
			require.True(t, updated)
			owed = append(owed, apply)
		}
		page := func(after int64) []string {
			applies, err := store.Applies().FindTerminalWithUnpublishedCheck(ctx, 0, after, 2)
			require.NoError(t, err)
			ids := make([]string, 0, len(applies))
			for _, a := range applies {
				ids = append(ids, a.ApplyIdentifier)
			}
			return ids
		}

		first, err := store.Applies().FindTerminalWithUnpublishedCheck(ctx, 0, 0, 2)
		require.NoError(t, err)
		require.Len(t, first, 2)
		assert.Equal(t, owed[0].ApplyIdentifier, first[0].ApplyIdentifier)
		assert.Equal(t, owed[1].ApplyIdentifier, first[1].ApplyIdentifier)
		assert.Equal(t, []string{owed[2].ApplyIdentifier}, page(first[1].ID), "the row past a full page of rows that are still owed is reached next")
		assert.Equal(t, []string{owed[0].ApplyIdentifier, owed[1].ApplyIdentifier}, page(0), "starting over after a short page reaches the first rows again")
		assert.Empty(t, page(owed[2].ID), "nothing is owed past the last row")
	})

	t.Run("MarkActionRequiredForApplyGuards", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "action_guard_db", storage.DatabaseTypeMySQL)
		rollback := CreateApplyWithStateAndEnv(t, store, lock, "action-rollback", 705, state.Apply.Completed, "staging")
		check := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: rollback.ID + 1000, Status: "completed", Conclusion: "success",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		demand := *check
		demand.HasChanges = true
		demand.Conclusion = "action_required"

		// A row owned by an apply newer than the rollback stays untouched even
		// when the applies table holds nothing newer for the key.
		updated, err := store.Checks().MarkActionRequiredForApply(ctx, &demand, rollback)
		require.NoError(t, err)
		assert.False(t, updated, "a rollback must not overwrite a row owned by a newer apply")

		// Release ownership, then start a newer apply for the same key: the
		// rollback's action_required must not pull the rug out from under a
		// re-apply that started after it.
		check.ApplyID = 0
		require.NoError(t, store.Checks().Upsert(ctx, check))
		CreateApplyWithStateAndEnv(t, store, lock, "action-reapply", 706, state.Apply.Running, "staging")
		updated, err = store.Checks().MarkActionRequiredForApply(ctx, &demand, rollback)
		require.NoError(t, err)
		assert.False(t, updated, "a rollback must not overwrite state once a newer apply exists")

		stored, err := store.Checks().Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "success", stored.Conclusion)
	})

	// The held-only write lands while the apply holds its row in progress and
	// changes nothing once the row is settled: a plan that already replaced
	// the apply's result keeps it, as does the apply's own completed write.
	t.Run("MarkActionRequiredForHeldApplyGuards", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "held_action_guard_db", storage.DatabaseTypeMySQL)
		rollback := CreateApplyWithStateAndEnv(t, store, lock, "held-action-rollback", 714, state.Apply.Completed, "staging")
		settled := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "def",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			Status: "completed", Conclusion: "success",
		}
		require.NoError(t, store.Checks().Upsert(ctx, settled))

		demand := *settled
		demand.HeadSHA = "abc"
		demand.HasChanges = true
		demand.Conclusion = "action_required"
		demand.BlockingReason = "rollback_completed"

		updated, err := store.Checks().MarkActionRequiredForHeldApply(ctx, &demand, rollback)
		require.NoError(t, err)
		assert.False(t, updated, "a settled row must keep the plan that settled it")
		stored, err := store.Checks().Get(ctx, lock.Repository, lock.PullRequest, "staging", lock.DatabaseType, lock.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "success", stored.Conclusion)
		assert.Equal(t, "def", stored.HeadSHA)
		assert.Empty(t, stored.BlockingReason)

		// A completed row the apply still owns is settled too.
		ownedCompleted := *settled
		ownedCompleted.ApplyID = rollback.ID
		require.NoError(t, store.Checks().Upsert(ctx, &ownedCompleted))
		updated, err = store.Checks().MarkActionRequiredForHeldApply(ctx, &demand, rollback)
		require.NoError(t, err)
		assert.False(t, updated, "a completed row the apply owns is already settled")

		held := *settled
		held.ApplyID = rollback.ID
		held.Status = "in_progress"
		held.Conclusion = ""
		require.NoError(t, store.Checks().Upsert(ctx, &held))
		updated, err = store.Checks().MarkActionRequiredForHeldApply(ctx, &demand, rollback)
		require.NoError(t, err)
		assert.True(t, updated, "the row the apply holds in progress takes its result")
		stored, err = store.Checks().Get(ctx, lock.Repository, lock.PullRequest, "staging", lock.DatabaseType, lock.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "completed", stored.Status)
		assert.Equal(t, "action_required", stored.Conclusion)
		assert.Equal(t, "rollback_completed", stored.BlockingReason)
		assert.Zero(t, stored.ApplyID, "the write releases ownership like MarkActionRequiredForApply")
		assert.NotEmpty(t, stored.OutcomePublishToken, "the held apply's outcome is owed a publish")
	})

	// A completed task under the cancelled apply is durable evidence that the
	// target may have changed, so the ownership-releasing write must fail closed.
	t.Run("MarkActionRequiredSkipsCancelledApplyWithCompletedTask", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "cancel_guard_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "cancel-partial", 707, state.Apply.Cancelled, "staging")
		createCompletedTask(t, store, apply, "task-completed-before-cancel")
		check := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		check.Status = "completed"
		check.Conclusion = "action_required"
		updated, err := store.Checks().MarkActionRequiredForApply(ctx, check, apply)
		require.NoError(t, err)
		assert.False(t, updated, "an ownership release must fail closed while completed forward work exists")

		stored, err := store.Checks().Get(ctx, lock.Repository, lock.PullRequest, "staging", lock.DatabaseType, lock.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, apply.ID, stored.ApplyID)
		assert.Equal(t, "in_progress", stored.Status)
	})

	// A driver that cancels a forward apply before any task completed releases
	// the check while still holding the apply lease, so the write carries both
	// the no-completed-task guard and the lease fence. The check is released.
	t.Run("MarkActionRequiredReleasesCancelledApplyUnderItsLease", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "cancel_release_lease_db", storage.DatabaseTypeMySQL)
		apply := CreateClaimedApply(t, store, lock, "cancel-release-under-lease", 713, "driver-a")
		require.True(t, apply.Lease().Valid(), "the cancelled apply's driver still holds its lease")
		apply.State = state.Apply.Cancelled
		check := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
			Environment: apply.Environment, DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		check.Status = "completed"
		check.Conclusion = "action_required"
		updated, err := store.Checks().MarkActionRequiredForApply(ctx, check, apply)
		require.NoError(t, err)
		assert.True(t, updated)

		stored, err := store.Checks().Get(ctx, lock.Repository, lock.PullRequest, apply.Environment, lock.DatabaseType, lock.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "action_required", stored.Conclusion)
		assert.Zero(t, stored.ApplyID, "a safely cancelled forward apply releases its ownership of the check")
	})

	// A rollback restores tables after its source apply completed and a later
	// forward apply of the PR was cancelled. The block before the restore is
	// not that cancelled apply's outcome, so its completed-task fence does not
	// refuse it, while an apply newer than the one named still does.
	t.Run("MarkActionRequiredBeforeRollbackRestoreIgnoresTheNewestApplysOutcome", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "restore_block_db", storage.DatabaseTypeMySQL)
		source := CreateApplyWithStateAndEnv(t, store, lock, "restore-block-source", 715, state.Apply.Completed, "staging")
		createCompletedTask(t, store, source, "task-dropped-the-table")
		cancelled := CreateApplyWithStateAndEnv(t, store, lock, "restore-block-cancelled", 716, state.Apply.Cancelled, "staging")
		check := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			Status: "completed", Conclusion: "success",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		block := *check
		block.HasChanges = true
		block.Conclusion = "action_required"
		block.BlockingReason = "rollback_completed"
		updated, err := store.Checks().MarkActionRequiredForApply(ctx, &block, cancelled)
		require.NoError(t, err)
		require.False(t, updated, "the outcome write of a cancelled apply refuses after completed forward work")

		updated, err = store.Checks().MarkActionRequiredBeforeRollbackRestore(ctx, &block, cancelled)
		require.NoError(t, err)
		assert.True(t, updated, "the block before a restore lands on the newest apply")
		stored, err := store.Checks().Get(ctx, lock.Repository, lock.PullRequest, "staging", lock.DatabaseType, lock.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "action_required", stored.Conclusion)
		assert.Equal(t, "rollback_completed", stored.BlockingReason)

		CreateApplyWithStateAndEnv(t, store, lock, "restore-block-newer", 717, state.Apply.Running, "staging")
		updated, err = store.Checks().MarkActionRequiredBeforeRollbackRestore(ctx, &block, cancelled)
		require.NoError(t, err)
		assert.False(t, updated, "an apply newer than the one named keeps the row")
	})

	// Retained cancellation state requires completed forward-task evidence and
	// remains owned by the cancelled apply, including when reconciliation
	// repairs an older completed failure row.
	t.Run("MarkCancelledApplyFailedRetainsOwnership", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "cancel_retain_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "cancel-retained", 708, state.Apply.Cancelled, "staging")
		createCompletedTask(t, store, apply, "task-completed-retained")
		check := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: apply.ID, HasChanges: true, Status: "completed", Conclusion: "failure",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		check.BlockingReason = "apply_cancelled_after_task_completed"
		check.ErrorMessage = "reconciliation required"
		updated, err := store.Checks().MarkCancelledApplyFailed(ctx, check, apply)
		require.NoError(t, err)
		assert.True(t, updated)

		stored, err := store.Checks().Get(ctx, lock.Repository, lock.PullRequest, "staging", lock.DatabaseType, lock.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, apply.ID, stored.ApplyID)
		assert.Equal(t, "completed", stored.Status)
		assert.Equal(t, "failure", stored.Conclusion)
		assert.Equal(t, check.BlockingReason, stored.BlockingReason)
		assert.Equal(t, check.ErrorMessage, stored.ErrorMessage)
		assert.NotEmpty(t, stored.OutcomePublishToken, "the cancelled apply's outcome is owed a publish")
	})

	// A cancelled apply's claim on stored check state can fail to land — the
	// claim write errored, or the driver died before it. The cancelled apply is
	// still the newest one for the target, so its terminal blocked state must
	// take the row from the older apply that owns it rather than leaving that
	// apply's stale state in place with nothing able to repair it.
	t.Run("MarkCancelledApplyFailedClaimsRowOwnedByOlderApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "cancel_claim_db", storage.DatabaseTypeMySQL)
		earlier := CreateApplyWithStateAndEnv(t, store, lock, "cancel-earlier-failed", 709, state.Apply.Failed, "staging")
		createCompletedTask(t, store, earlier, "task-completed-before-cancel")
		cancelled := CreateApplyWithStateAndEnv(t, store, lock, "cancel-unclaimed", 710, state.Apply.Cancelled, "staging")
		require.Greater(t, cancelled.ID, earlier.ID)
		check := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: earlier.ID, HasChanges: true, Status: "completed", Conclusion: "failure",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		check.BlockingReason = "apply_cancelled_after_task_completed"
		check.ErrorMessage = "reconciliation required"
		updated, err := store.Checks().MarkCancelledApplyFailed(ctx, check, cancelled)
		require.NoError(t, err)
		assert.True(t, updated, "the newest apply's terminal outcome must repair a row owned by an older apply")

		stored, err := store.Checks().Get(ctx, lock.Repository, lock.PullRequest, "staging", lock.DatabaseType, lock.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, cancelled.ID, stored.ApplyID)
		assert.Equal(t, "failure", stored.Conclusion)
		assert.Equal(t, check.BlockingReason, stored.BlockingReason)
	})

	// Completed rollback tasks do not prove that a later cancelled forward
	// apply changed the target, so they must not prevent the safe ownership
	// release.
	t.Run("MarkActionRequiredIgnoresCompletedRollbackTask", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "cancel_rollback_db", storage.DatabaseTypeMySQL)
		rollback := &storage.Apply{
			ApplyIdentifier: "cancel-rollback-prior", LockID: lock.ID, PlanID: 711,
			Database: lock.DatabaseName, DatabaseType: lock.DatabaseType,
			Repository: lock.Repository, PullRequest: lock.PullRequest,
			Environment: "staging", Engine: storage.EngineForType(lock.DatabaseType),
			State:   state.Apply.Completed,
			Options: storage.MarshalApplyOptions(storage.ApplyOptions{Rollback: true}),
		}
		rollbackID, err := store.Applies().Create(ctx, rollback)
		require.NoError(t, err)
		rollback.ID = rollbackID
		createCompletedTask(t, store, rollback, "task-rollback-completed")
		apply := CreateApplyWithStateAndEnv(t, store, lock, "cancel-after-rollback", 712, state.Apply.Cancelled, "staging")
		check := &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress",
		}
		require.NoError(t, store.Checks().Upsert(ctx, check))

		check.Status = "completed"
		check.Conclusion = "action_required"
		updated, err := store.Checks().MarkActionRequiredForApply(ctx, check, apply)
		require.NoError(t, err)
		assert.True(t, updated)

		stored, err := store.Checks().Get(ctx, lock.Repository, lock.PullRequest, "staging", lock.DatabaseType, lock.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Zero(t, stored.ApplyID)
	})

	t.Run("PlanDriftDisposition", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		blocked := &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "sha-1",
			Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "drift_db",
			Status: "completed", Conclusion: "failure",
			BlockingReason: storage.ReviewTimeDeploymentDriftBlockingReason,
			ChangeSummary:  "drift blocks apply",
		}
		requirePlanResultStored(t, ctx, store, blocked, storage.PlanDriftBlocked)

		notEvaluated := &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "sha-2",
			Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "drift_db",
			Status: "completed", Conclusion: "success",
		}
		requirePlanResultStored(t, ctx, store, notEvaluated, storage.PlanDriftNotEvaluated)

		stored, err := store.Checks().Get(ctx, "org/repo", 123, "production", storage.DatabaseTypeMySQL, "drift_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "sha-2", stored.HeadSHA)
		assert.Equal(t, "failure", stored.Conclusion)
		assert.Equal(t, storage.ReviewTimeDeploymentDriftBlockingReason, stored.BlockingReason)
		assert.Equal(t, "drift blocks apply", stored.ChangeSummary)

		predicateBase := *notEvaluated
		predicateBase.DatabaseName = "drift_predicate_db"
		predicateBase.ErrorMessage = "old error"
		requirePlanResultStored(t, ctx, store, &predicateBase, storage.PlanDriftClean)
		incomingBlock := predicateBase
		incomingBlock.HeadSHA = "sha-block"
		incomingBlock.BlockingReason = storage.ReviewTimeDeploymentDriftBlockingReason
		incomingBlock.ErrorMessage = "new error"
		requirePlanResultStored(t, ctx, store, &incomingBlock, storage.PlanDriftNotEvaluated)
		stored, err = store.Checks().Get(ctx, "org/repo", 123, "production", storage.DatabaseTypeMySQL, "drift_predicate_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "new error", stored.ErrorMessage, "preservation keys on the stored blocking reason, not the incoming write")
		assert.Equal(t, storage.ReviewTimeDeploymentDriftBlockingReason, stored.BlockingReason)

		clean := *notEvaluated
		clean.HeadSHA = "sha-3"
		requirePlanResultStored(t, ctx, store, &clean, storage.PlanDriftClean)

		stored, err = store.Checks().Get(ctx, "org/repo", 123, "production", storage.DatabaseTypeMySQL, "drift_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "sha-3", stored.HeadSHA)
		assert.Equal(t, "success", stored.Conclusion)
		assert.Empty(t, stored.BlockingReason)
		assert.Empty(t, stored.ChangeSummary)
	})

	// The rollout target counts describe the change summary, so every write
	// that replaces the summary replaces them and every write that keeps the
	// summary keeps them, including a write that keeps a preserved block.
	// Settling a stale row clears the summary, so it clears the counts too.
	t.Run("RolloutTargetsTravelWithChangeSummary", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		get := func(database string) *storage.Check {
			t.Helper()
			stored, err := store.Checks().Get(ctx, "org/repo", 321, "production", storage.DatabaseTypeMySQL, database)
			require.NoError(t, err)
			require.NotNil(t, stored)
			return stored
		}

		plan := &storage.Check{
			Repository: "org/repo", PullRequest: 321, HeadSHA: "sha-1",
			Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "rollout_db",
			HasChanges: true, Status: "completed", Conclusion: "action_required",
			ChangeSummary: "1 alter · pending on all 4 targets", RolloutTargets: 4, RolloutTargetsWithWork: 4,
		}
		requirePlanResultStored(t, ctx, store, plan, storage.PlanDriftClean)
		stored := get("rollout_db")
		assert.Equal(t, 4, stored.RolloutTargets)
		assert.Equal(t, 4, stored.RolloutTargetsWithWork)

		replan := *plan
		replan.HeadSHA = "sha-2"
		replan.ChangeSummary = "1 alter · pending on 1 of 4 targets: `shop-004`"
		replan.RolloutTargetsWithWork = 1
		requirePlanResultStored(t, ctx, store, &replan, storage.PlanDriftClean)
		stored = get("rollout_db")
		assert.Equal(t, replan.ChangeSummary, stored.ChangeSummary)
		assert.Equal(t, 4, stored.RolloutTargets)
		assert.Equal(t, 1, stored.RolloutTargetsWithWork, "a plan's write replaces the counts with its summary")

		transition := replan
		transition.ChangeSummary = ""
		transition.RolloutTargets, transition.RolloutTargetsWithWork = 0, 0
		require.NoError(t, store.Checks().Upsert(ctx, &transition))
		stored = get("rollout_db")
		assert.Equal(t, replan.ChangeSummary, stored.ChangeSummary)
		assert.Equal(t, 4, stored.RolloutTargets, "a write that keeps the summary keeps the counts")
		assert.Equal(t, 1, stored.RolloutTargetsWithWork)

		stale := transition
		stale.HasChanges = false
		stale.Conclusion = "success"
		marked, err := store.Checks().MarkStalePlanSuccessful(ctx, &stale, stale.HeadSHA)
		require.NoError(t, err)
		require.True(t, marked)
		stored = get("rollout_db")
		assert.Empty(t, stored.ChangeSummary, "settling a stale row writes its empty summary")
		assert.Zero(t, stored.RolloutTargets, "settling a stale row clears the counts with its summary")
		assert.Zero(t, stored.RolloutTargetsWithWork)

		single := replan
		single.HeadSHA = "sha-3"
		single.ChangeSummary = "1 alter"
		single.RolloutTargets, single.RolloutTargetsWithWork = 0, 0
		require.NoError(t, store.Checks().Upsert(ctx, &single))
		stored = get("rollout_db")
		assert.Equal(t, "1 alter", stored.ChangeSummary)
		assert.Zero(t, stored.RolloutTargets, "a summary naming no rollout clears the counts")
		assert.Zero(t, stored.RolloutTargetsWithWork)

		blocked := &storage.Check{
			Repository: "org/repo", PullRequest: 321, HeadSHA: "sha-1",
			Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "rollout_blocked_db",
			HasChanges: true, Status: "completed", Conclusion: "failure",
			BlockingReason: storage.ReviewTimeDeploymentDriftBlockingReason, ChangeSummary: "targets diverged at review time",
		}
		requirePlanResultStored(t, ctx, store, blocked, storage.PlanDriftBlocked)
		notEvaluated := *plan
		notEvaluated.DatabaseName = "rollout_blocked_db"
		notEvaluated.HeadSHA = "sha-2"
		requirePlanResultStored(t, ctx, store, &notEvaluated, storage.PlanDriftNotEvaluated)
		stored = get("rollout_blocked_db")
		assert.Equal(t, "targets diverged at review time", stored.ChangeSummary)
		assert.Zero(t, stored.RolloutTargets, "a preserved block keeps its summary and the counts that go with it")
		assert.Zero(t, stored.RolloutTargetsWithWork)
	})

	// A plan's refusal describes its change summary, as the rollout counts do,
	// so it is written and kept with the summary. A preserved block keeps the
	// absence of one, so a later plan never marks a blocked row refused.
	t.Run("PlanRefusedTravelsWithChangeSummary", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		get := func(database string) *storage.Check {
			t.Helper()
			stored, err := store.Checks().Get(ctx, "org/repo", 322, "production", storage.DatabaseTypePostgres, database)
			require.NoError(t, err)
			require.NotNil(t, stored)
			return stored
		}

		plan := &storage.Check{
			Repository: "org/repo", PullRequest: 322, HeadSHA: "sha-1",
			Environment: "production", DatabaseType: storage.DatabaseTypePostgres, DatabaseName: "refused_db",
			HasChanges: true, Status: "completed", Conclusion: "failure",
			ChangeSummary: "1 index drop", PlanRefused: true,
		}
		requirePlanResultStored(t, ctx, store, plan, storage.PlanDriftClean)
		assert.True(t, get("refused_db").PlanRefused, "the first plan's write records the refusal")

		replan := *plan
		replan.HeadSHA = "sha-2"
		requirePlanResultStored(t, ctx, store, &replan, storage.PlanDriftClean)
		assert.True(t, get("refused_db").PlanRefused, "a plan's write over an existing row records the refusal")

		transition := replan
		transition.ChangeSummary = ""
		transition.PlanRefused = false
		require.NoError(t, store.Checks().Upsert(ctx, &transition))
		assert.True(t, get("refused_db").PlanRefused, "a write that keeps the summary keeps the refusal")

		stale := transition
		stale.HasChanges = false
		stale.Conclusion = "success"
		marked, err := store.Checks().MarkStalePlanSuccessful(ctx, &stale, stale.HeadSHA)
		require.NoError(t, err)
		require.True(t, marked)
		assert.False(t, get("refused_db").PlanRefused, "settling a stale row clears the refusal with its summary")

		errored := replan
		errored.HeadSHA = "sha-3"
		errored.ChangeSummary = "plan failed"
		errored.PlanRefused = false
		requirePlanResultStored(t, ctx, store, &errored, storage.PlanDriftClean)
		assert.False(t, get("refused_db").PlanRefused, "a plan's write that is no refusal clears it")

		refusedAgain := replan
		refusedAgain.HeadSHA = "sha-4"
		require.NoError(t, store.Checks().Upsert(ctx, &refusedAgain))
		assert.True(t, get("refused_db").PlanRefused, "an upsert that carries a summary records its refusal")

		blocked := &storage.Check{
			Repository: "org/repo", PullRequest: 322, HeadSHA: "sha-1",
			Environment: "production", DatabaseType: storage.DatabaseTypePostgres, DatabaseName: "refused_blocked_db",
			HasChanges: true, Status: "completed", Conclusion: "failure",
			BlockingReason: storage.ReviewTimeDeploymentDriftBlockingReason, ChangeSummary: "targets diverged at review time",
		}
		requirePlanResultStored(t, ctx, store, blocked, storage.PlanDriftBlocked)
		notEvaluated := *plan
		notEvaluated.DatabaseName = "refused_blocked_db"
		notEvaluated.HeadSHA = "sha-2"
		requirePlanResultStored(t, ctx, store, &notEvaluated, storage.PlanDriftNotEvaluated)
		assert.False(t, get("refused_blocked_db").PlanRefused, "a preserved block keeps its summary and stays unrefused")
	})

	// A namespace placement refusal is a review-time block too: a write that did
	// not re-evaluate the review keeps it, and one that did clears it.
	t.Run("PlanPlacementBlockDisposition", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		blocked := &storage.Check{
			Repository: "org/repo", PullRequest: 124, HeadSHA: "sha-1",
			Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "placement_db",
			Status: "completed", Conclusion: "failure",
			BlockingReason: storage.NamespacePlacementRefusedBlockingReason,
			ChangeSummary:  "namespace placement refused the plan",
		}
		requirePlanResultStored(t, ctx, store, blocked, storage.PlanDriftBlocked)

		notEvaluated := &storage.Check{
			Repository: "org/repo", PullRequest: 124, HeadSHA: "sha-2",
			Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "placement_db",
			Status: "completed", Conclusion: "success",
		}
		requirePlanResultStored(t, ctx, store, notEvaluated, storage.PlanDriftNotEvaluated)

		stored, err := store.Checks().Get(ctx, "org/repo", 124, "production", storage.DatabaseTypeMySQL, "placement_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "sha-2", stored.HeadSHA)
		assert.Equal(t, "failure", stored.Conclusion, "a write that did not re-plan the placement keeps the block")
		assert.Equal(t, storage.NamespacePlacementRefusedBlockingReason, stored.BlockingReason)
		assert.Equal(t, "namespace placement refused the plan", stored.ChangeSummary)

		clean := *notEvaluated
		clean.HeadSHA = "sha-3"
		requirePlanResultStored(t, ctx, store, &clean, storage.PlanDriftClean)

		stored, err = store.Checks().Get(ctx, "org/repo", 124, "production", storage.DatabaseTypeMySQL, "placement_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "success", stored.Conclusion)
		assert.Empty(t, stored.BlockingReason)
	})

	// A guard block never replaces a block the writer asked to preserve: the row
	// keeps its reason, conclusion, summary, and apply ownership, and only its
	// head SHA moves so the current-head aggregate still reads it. Any other
	// row takes the guard block, a row an in-progress apply owns refuses it,
	// and a missing row is created with it.
	t.Run("UpsertGuardBlockDisposition", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "guard_db", storage.DatabaseTypeMySQL)
		finished := CreateApplyWithStateAndEnv(t, store, lock, "apply-guard-finished", 710, state.Apply.Completed, "production")
		guard := func(database, headSHA string) *storage.Check {
			return &storage.Check{
				Repository: "org/repo", PullRequest: 125, HeadSHA: headSHA,
				Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: database,
				HasChanges: true, Status: "completed", Conclusion: "failure",
				BlockingReason: "guard_reason", ChangeSummary: "guard summary",
			}
		}
		get := func(database string) *storage.Check {
			stored, err := store.Checks().Get(ctx, "org/repo", 125, "production", storage.DatabaseTypeMySQL, database)
			require.NoError(t, err)
			require.NotNil(t, stored)
			return stored
		}

		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 125, HeadSHA: "sha-1",
			Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "kept_db",
			ApplyID: finished.ID, HasChanges: true, Status: "completed", Conclusion: "action_required",
			BlockingReason: "kept_reason", ErrorMessage: "kept message", ChangeSummary: "kept summary",
		}))
		stored, err := store.Checks().UpsertGuardBlock(ctx, guard("kept_db", "sha-2"), []string{"other_reason", "kept_reason"})
		require.NoError(t, err)
		assert.True(t, stored)
		kept := get("kept_db")
		assert.Equal(t, "sha-2", kept.HeadSHA)
		assert.Equal(t, "kept_reason", kept.BlockingReason, "a preserved block is never replaced by a guard")
		assert.Equal(t, "action_required", kept.Conclusion)
		assert.Equal(t, "kept message", kept.ErrorMessage)
		assert.Equal(t, "kept summary", kept.ChangeSummary)
		assert.Equal(t, finished.ID, kept.ApplyID)

		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 125, HeadSHA: "sha-1",
			Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "replaced_db",
			ApplyID: finished.ID, Status: "completed", Conclusion: "success",
		}))
		stored, err = store.Checks().UpsertGuardBlock(ctx, guard("replaced_db", "sha-2"), []string{"kept_reason"})
		require.NoError(t, err)
		assert.True(t, stored)
		replaced := get("replaced_db")
		assert.Equal(t, "guard_reason", replaced.BlockingReason)
		assert.Equal(t, "failure", replaced.Conclusion)
		assert.Equal(t, "guard summary", replaced.ChangeSummary)
		assert.Zero(t, replaced.ApplyID)

		running := CreateApplyWithStateAndEnv(t, store, lock, "apply-guard-running", 711, state.Apply.Running, "production")
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 125, HeadSHA: "sha-1",
			Environment: "production", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "owned_db",
			ApplyID: running.ID, HasChanges: true, Status: "in_progress",
		}))
		stored, err = store.Checks().UpsertGuardBlock(ctx, guard("owned_db", "sha-2"), []string{"kept_reason"})
		require.NoError(t, err)
		assert.False(t, stored, "a row an in-progress apply owns refuses the guard block")
		owned := get("owned_db")
		assert.Equal(t, "in_progress", owned.Status)
		assert.Empty(t, owned.BlockingReason)
		assert.Equal(t, running.ID, owned.ApplyID)

		stored, err = store.Checks().UpsertGuardBlock(ctx, guard("fresh_db", "sha-2"), []string{"kept_reason"})
		require.NoError(t, err)
		assert.True(t, stored)
		assert.Equal(t, "guard_reason", get("fresh_db").BlockingReason)
	})

	t.Run("MarkStalePlanSuccessful", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		planOnly := &storage.Check{Repository: "org/repo", PullRequest: 123, HeadSHA: "old", Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "stale_db", HasChanges: true, Status: "completed", Conclusion: "action_required",
			ChangeSummary: "1 alter", RolloutTargets: 3, RolloutTargetsWithWork: 2, PlanRefused: true}
		require.NoError(t, store.Checks().Upsert(ctx, planOnly))
		success := *planOnly
		success.HeadSHA = "new"
		success.HasChanges = false
		success.Conclusion = "success"
		success.ChangeSummary = ""
		success.RolloutTargets, success.RolloutTargetsWithWork = 0, 0
		success.PlanRefused = false
		marked, err := store.Checks().MarkStalePlanSuccessful(ctx, &success, planOnly.HeadSHA)
		require.NoError(t, err)
		assert.True(t, marked)
		// The earlier head's plan no longer describes the row: an empty summary
		// and zero counts are written as given, not kept from the old plan.
		settled, err := store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeMySQL, "stale_db")
		require.NoError(t, err)
		require.NotNil(t, settled)
		assert.Equal(t, "new", settled.HeadSHA)
		assert.Equal(t, "success", settled.Conclusion)
		assert.Empty(t, settled.ChangeSummary)
		assert.Zero(t, settled.RolloutTargets)
		assert.Zero(t, settled.RolloutTargetsWithWork)
		assert.False(t, settled.PlanRefused)

		lock := CreateLock(t, store, "guarded_stale_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "stale-guard", 710, state.Apply.Running, "staging")
		guarded := &storage.Check{Repository: "org/repo", PullRequest: lock.PullRequest, HeadSHA: "old", Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "guarded_stale_db", ApplyID: apply.ID, HasChanges: true, Status: "in_progress"}
		require.NoError(t, store.Checks().Upsert(ctx, guarded))
		guarded.HeadSHA = "new"
		guarded.ApplyID = 0
		guarded.HasChanges = false
		guarded.Status = "completed"
		guarded.Conclusion = "success"
		marked, err = store.Checks().MarkStalePlanSuccessful(ctx, guarded, "old")
		require.NoError(t, err)
		assert.False(t, marked)

		// Apply ownership guards independently of status: a completed
		// apply-owned row still records that an apply reached the live
		// database, so stale cleanup must not convert it to a passing check.
		owned := &storage.Check{Repository: "org/repo", PullRequest: 123, HeadSHA: "old", Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "owned_completed_stale_db", ApplyID: apply.ID, Status: "completed", Conclusion: "action_required"}
		require.NoError(t, store.Checks().Upsert(ctx, owned))
		owned.HeadSHA = "new"
		owned.ApplyID = 0
		owned.Conclusion = "success"
		marked, err = store.Checks().MarkStalePlanSuccessful(ctx, owned, "old")
		require.NoError(t, err)
		assert.False(t, marked)
		stored, err := store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeMySQL, "owned_completed_stale_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "action_required", stored.Conclusion)
		assert.Equal(t, apply.ID, stored.ApplyID)
	})

	// Two plans settle the same plan-only row. The plan for commit B reads it on
	// commit A, but the plan for the newer commit C settles it first. The slower
	// write for B must leave the row on C, or C's aggregate would read the row
	// as left on an earlier commit and wait for a plan that may never come.
	t.Run("MarkStalePlanSuccessfulLeavesRowANewerWriteMoved", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		read := &storage.Check{Repository: "org/repo", PullRequest: 123, HeadSHA: "sha-a", Environment: "sandbox", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "moved_db", Status: "completed", Conclusion: "failure"}
		require.NoError(t, store.Checks().Upsert(ctx, read))

		newer := *read
		newer.HeadSHA = "sha-c"
		newer.Conclusion = "success"
		marked, err := store.Checks().MarkStalePlanSuccessful(ctx, &newer, "sha-a")
		require.NoError(t, err)
		require.True(t, marked)

		older := *read
		older.HeadSHA = "sha-b"
		older.Conclusion = "success"
		marked, err = store.Checks().MarkStalePlanSuccessful(ctx, &older, "sha-a")
		require.NoError(t, err)
		assert.False(t, marked)
		stored, err := store.Checks().Get(ctx, "org/repo", 123, "sandbox", storage.DatabaseTypeMySQL, "moved_db")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "sha-c", stored.HeadSHA, "the newer write keeps the row")
		assert.Equal(t, "success", stored.Conclusion)
	})

	// A plan-only row no plan can store again is removed, and removing it again
	// is a no-op that still reports it gone. A row an apply owns, or one a
	// newer write moved off the head the caller read it at, is kept.
	t.Run("DeleteStalePlanOnly", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		get := func(name string) *storage.Check {
			stored, err := store.Checks().Get(ctx, "org/repo", 123, "sandbox", storage.DatabaseTypeMySQL, name)
			require.NoError(t, err)
			return stored
		}
		planOnly := &storage.Check{Repository: "org/repo", PullRequest: 123, HeadSHA: "sha-a", Environment: "sandbox", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "removed_db", Status: "completed", Conclusion: "action_required", HasChanges: true}
		require.NoError(t, store.Checks().Upsert(ctx, planOnly))
		removed, err := store.Checks().DeleteStalePlanOnly(ctx, planOnly, "sha-a")
		require.NoError(t, err)
		assert.True(t, removed)
		assert.Nil(t, get("removed_db"))
		removed, err = store.Checks().DeleteStalePlanOnly(ctx, planOnly, "sha-a")
		require.NoError(t, err)
		assert.True(t, removed, "a row already gone counts as removed")

		moved := &storage.Check{Repository: "org/repo", PullRequest: 123, HeadSHA: "sha-c", Environment: "sandbox", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "moved_db", Status: "completed", Conclusion: "success"}
		require.NoError(t, store.Checks().Upsert(ctx, moved))
		removed, err = store.Checks().DeleteStalePlanOnly(ctx, moved, "sha-a")
		require.NoError(t, err)
		assert.False(t, removed)
		require.NotNil(t, get("moved_db"))
		assert.Equal(t, "sha-c", get("moved_db").HeadSHA, "a newer write keeps the row")

		lock := CreateLock(t, store, "owned_removed_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "removed-env-guard", 711, state.Apply.Running, "sandbox")
		owned := &storage.Check{Repository: "org/repo", PullRequest: 123, HeadSHA: "sha-a", Environment: "sandbox", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "owned_removed_db", ApplyID: apply.ID, HasChanges: true, Status: "in_progress"}
		require.NoError(t, store.Checks().Upsert(ctx, owned))
		removed, err = store.Checks().DeleteStalePlanOnly(ctx, owned, "sha-a")
		require.NoError(t, err)
		assert.False(t, removed)
		require.NotNil(t, get("owned_removed_db"))
		assert.Equal(t, apply.ID, get("owned_removed_db").ApplyID, "an apply-owned row is never removed")
	})

	// Stale cleanup reads an in-progress apply-owned row, the apply completes,
	// and only then does cleanup record that the schema change left the PR. The
	// block must settle the completed row as action_required on the new commit,
	// never rewind it to in_progress as if the apply were still running.
	t.Run("BlockStaleStartedApplyAfterApplyCompleted", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "removed_after_complete_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "removed-after-complete", 713, state.Apply.Running, "staging")
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "sha-a",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress",
		}))

		cleanupRead := getCheck(t, store, lock.DatabaseName)
		require.Equal(t, "in_progress", cleanupRead.Status)

		completion := *getCheck(t, store, lock.DatabaseName)
		completion.Status = "completed"
		completion.Conclusion = "success"
		completion.HasChanges = false
		updated, err := store.Checks().CompleteForApply(ctx, &completion, apply)
		require.NoError(t, err)
		require.True(t, updated)

		cleanupRead.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		cleanupRead.ErrorMessage = "schema change removed after apply started"
		blocked, err := store.Checks().BlockStaleStartedApply(ctx, cleanupRead, "sha-b")
		require.NoError(t, err)
		require.True(t, blocked)
		assert.Equal(t, "sha-b", cleanupRead.HeadSHA)
		assert.Equal(t, "completed", cleanupRead.Status)
		assert.Equal(t, "action_required", cleanupRead.Conclusion)

		stored := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "completed", stored.Status, "a completed apply must not be shown as running again")
		assert.Equal(t, "action_required", stored.Conclusion)
		assert.Equal(t, "sha-b", stored.HeadSHA)
		assert.Equal(t, storage.SchemaRemovedAfterApplyStartedBlockingReason, stored.BlockingReason)
		assert.Equal(t, "schema change removed after apply started", stored.ErrorMessage)
		assert.True(t, stored.HasChanges)
		assert.Equal(t, apply.ID, stored.ApplyID)
	})

	testSettleRemovedSchemaWithNoOpPlan(t, h)

	// The driver reads the row, stale cleanup blocks it on a newer commit, and
	// the driver then completes from its earlier read. The completion must not
	// write the block away: the row lands action_required on the newer commit
	// with the schema-removed reason the operator reconciles from.
	t.Run("CompleteForApplyKeepsStaleCleanupBlock", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "removed_before_complete_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "removed-before-complete", 714, state.Apply.Running, "staging")
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "sha-a",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress",
		}))

		driverRead := getCheck(t, store, lock.DatabaseName)

		cleanup := *getCheck(t, store, lock.DatabaseName)
		cleanup.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		cleanup.ErrorMessage = "schema change removed after apply started"
		blocked, err := store.Checks().BlockStaleStartedApply(ctx, &cleanup, "sha-b")
		require.NoError(t, err)
		require.True(t, blocked)
		assert.Equal(t, "in_progress", cleanup.Status, "a running apply stays in_progress while it owns the row")

		driverRead.Status = "completed"
		driverRead.Conclusion = "success"
		driverRead.HasChanges = false
		driverRead.BlockingReason = ""
		driverRead.ErrorMessage = ""
		updated, err := store.Checks().CompleteForApply(ctx, driverRead, apply)
		require.NoError(t, err)
		require.True(t, updated)
		assert.Equal(t, "action_required", driverRead.Conclusion, "the caller sees the block that was kept, not the success it asked for")
		assert.Equal(t, "sha-b", driverRead.HeadSHA)
		assert.Equal(t, storage.SchemaRemovedAfterApplyStartedBlockingReason, driverRead.BlockingReason)
		assert.Equal(t, "schema change removed after apply started", driverRead.ErrorMessage)
		assert.True(t, driverRead.HasChanges)

		stored := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "completed", stored.Status)
		assert.Equal(t, "action_required", stored.Conclusion, "a completion must not turn a schema-removed block green")
		assert.Equal(t, "sha-b", stored.HeadSHA)
		assert.Equal(t, storage.SchemaRemovedAfterApplyStartedBlockingReason, stored.BlockingReason)
		assert.Equal(t, "schema change removed after apply started", stored.ErrorMessage)
		assert.True(t, stored.HasChanges)
		assert.Equal(t, apply.ID, stored.ApplyID)
	})

	// An apply that released the row after stale cleanup read it — here a
	// completed rollback — owns the outcome: the cleanup block writes nothing.
	t.Run("BlockStaleStartedApplyLeavesReleasedRow", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "removed_after_release_db", storage.DatabaseTypeMySQL)
		rollback := CreateApplyWithStateAndEnv(t, store, lock, "removed-after-release", 715, state.Apply.Completed, "staging")
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "sha-a",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: rollback.ID, HasChanges: true, Status: "in_progress",
		}))
		cleanupRead := getCheck(t, store, lock.DatabaseName)

		release := *getCheck(t, store, lock.DatabaseName)
		release.Status = "completed"
		release.Conclusion = "action_required"
		release.BlockingReason = "rollback_completed"
		updated, err := store.Checks().MarkActionRequiredForApply(ctx, &release, rollback)
		require.NoError(t, err)
		require.True(t, updated)

		cleanupRead.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		blocked, err := store.Checks().BlockStaleStartedApply(ctx, cleanupRead, "sha-b")
		require.NoError(t, err)
		assert.False(t, blocked)

		stored := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "sha-a", stored.HeadSHA)
		assert.Equal(t, "action_required", stored.Conclusion)
		assert.Equal(t, "rollback_completed", stored.BlockingReason)
		assert.Zero(t, stored.ApplyID)

		_, err = store.Checks().BlockStaleStartedApply(ctx, &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "sha-a",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: "missing_db",
		}, "sha-b")
		require.ErrorIs(t, err, storage.ErrCheckNotFound)
	})

	// Two pushes are handled on two pods. Both cleanups read the row on commit
	// A; the cleanup for the newer commit C writes first. The slower cleanup
	// for the older commit B must not move the row back onto B, which is no
	// longer the PR head.
	t.Run("BlockStaleStartedApplyYieldsToNewerCommitsCleanup", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "removed_late_cleanup_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "removed-late-cleanup", 716, state.Apply.Running, "staging")
		seedApplyOwnedCheck(t, store, lock, apply.ID)
		cleanupB := getCheck(t, store, lock.DatabaseName)
		cleanupC := getCheck(t, store, lock.DatabaseName)
		redeliveredC := getCheck(t, store, lock.DatabaseName)

		cleanupC.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		blocked, err := store.Checks().BlockStaleStartedApply(ctx, cleanupC, "sha-c")
		require.NoError(t, err)
		require.True(t, blocked)

		cleanupB.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		blocked, err = store.Checks().BlockStaleStartedApply(ctx, cleanupB, "sha-b")
		require.NoError(t, err)
		assert.False(t, blocked, "the older commit's cleanup must not move the row back")

		stored := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "sha-c", stored.HeadSHA)
		assert.Equal(t, "in_progress", stored.Status)
		assert.Equal(t, storage.SchemaRemovedAfterApplyStartedBlockingReason, stored.BlockingReason)
		assert.Equal(t, apply.ID, stored.ApplyID)

		// A redelivery of C's push that read the row on A before C's cleanup
		// wrote still lands: the row already names the head it is writing.
		redeliveredC.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		blocked, err = store.Checks().BlockStaleStartedApply(ctx, redeliveredC, "sha-c")
		require.NoError(t, err)
		assert.True(t, blocked, "a cleanup for the head the row already names must still land")
	})

	// A different apply claims the row after stale cleanup read it. The block
	// belongs to the apply cleanup read, so it must not land on the new
	// apply's row, and the new apply's success must still land green.
	t.Run("BlockStaleStartedApplyYieldsToNewerApplyClaim", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "removed_new_claim_db", storage.DatabaseTypeMySQL)
		first := CreateApplyWithStateAndEnv(t, store, lock, "removed-new-claim-first", 717, state.Apply.Completed, "staging")
		seedApplyOwnedCheck(t, store, lock, first.ID)
		cleanupRead := getCheck(t, store, lock.DatabaseName)

		second := CreateApplyWithStateAndEnv(t, store, lock, "removed-new-claim-second", 718, state.Apply.Running, "staging")
		seedApplyOwnedCheck(t, store, lock, second.ID)

		cleanupRead.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		blocked, err := store.Checks().BlockStaleStartedApply(ctx, cleanupRead, "sha-b")
		require.NoError(t, err)
		assert.False(t, blocked, "a block read under one apply must not land on another apply's row")

		stored := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "sha-a", stored.HeadSHA)
		assert.Empty(t, stored.BlockingReason)
		assert.Equal(t, second.ID, stored.ApplyID)

		stored.Status = "completed"
		stored.Conclusion = "success"
		stored.HasChanges = false
		updated, err := store.Checks().CompleteForApply(ctx, stored, second)
		require.NoError(t, err)
		require.True(t, updated)
		completed := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "success", completed.Conclusion)
		assert.Empty(t, completed.BlockingReason)
	})

	// The apply fails after stale cleanup blocked its row. The failure lands
	// as written, and the schema-removed block stays with the newer commit.
	t.Run("CompleteForApplyKeepsStaleCleanupBlockOnFailure", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "removed_then_failed_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "removed-then-failed", 719, state.Apply.Running, "staging")
		seedApplyOwnedCheck(t, store, lock, apply.ID)
		driverRead := getCheck(t, store, lock.DatabaseName)

		cleanup := getCheck(t, store, lock.DatabaseName)
		cleanup.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		cleanup.ErrorMessage = "schema change removed after apply started"
		blocked, err := store.Checks().BlockStaleStartedApply(ctx, cleanup, "sha-b")
		require.NoError(t, err)
		require.True(t, blocked)

		driverRead.Status = "completed"
		driverRead.Conclusion = "failure"
		driverRead.ErrorMessage = "apply failed"
		updated, err := store.Checks().CompleteForApply(ctx, driverRead, apply)
		require.NoError(t, err)
		require.True(t, updated)

		stored := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "completed", stored.Status)
		assert.Equal(t, "failure", stored.Conclusion, "a failed completion lands as the caller wrote it")
		assert.Equal(t, "sha-b", stored.HeadSHA)
		assert.Equal(t, storage.SchemaRemovedAfterApplyStartedBlockingReason, stored.BlockingReason)
		assert.Equal(t, "schema change removed after apply started", stored.ErrorMessage)
	})

	// A completion that itself records the schema-removed block on a row that
	// does not carry it yet is an ordinary completion: every column takes the
	// caller's value, because each one is decided from the reason stored
	// before the write, not the one the write sets.
	t.Run("CompleteForApplyDecidesFromStoredBlockingReason", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "removed_by_completion_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "removed-by-completion", 720, state.Apply.Running, "staging")
		seedApplyOwnedCheck(t, store, lock, apply.ID)

		completion := getCheck(t, store, lock.DatabaseName)
		completion.HeadSHA = "sha-b"
		completion.Status = "completed"
		completion.Conclusion = "action_required"
		completion.HasChanges = false
		completion.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		completion.ErrorMessage = "recorded by the completion"
		updated, err := store.Checks().CompleteForApply(ctx, completion, apply)
		require.NoError(t, err)
		require.True(t, updated)

		stored := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "sha-b", stored.HeadSHA)
		assert.False(t, stored.HasChanges)
		assert.Equal(t, "action_required", stored.Conclusion)
		assert.Equal(t, storage.SchemaRemovedAfterApplyStartedBlockingReason, stored.BlockingReason)
		assert.Equal(t, "recorded by the completion", stored.ErrorMessage)
	})

	// Retrying a failed plan replaces old success with blocking evidence, while
	// preserving both live and completed apply provenance and stronger blocks.
	t.Run("MarkPlanPending", func(t *testing.T) {
		for _, scenario := range []string{"missing", "success", "completed apply", "running apply", "guard block"} {
			t.Run(scenario, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "pending_plan_db", storage.DatabaseTypeMySQL)
				check := &storage.Check{Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "same-head", Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName, Status: checkstate.StatusCompleted, Conclusion: checkstate.ConclusionSuccess}
				if scenario == "completed apply" || scenario == "running apply" {
					apply := CreateApplyWithStateAndEnv(t, store, lock, "pending-plan", 730, state.Apply.Running, "staging")
					check.ApplyID = apply.ID
					if scenario == "running apply" {
						check.Status, check.Conclusion = checkstate.StatusInProgress, ""
					}
				}
				if scenario == "guard block" {
					check.Conclusion, check.BlockingReason = checkstate.ConclusionActionRequired, storage.SchemaRemovedAfterApplyStartedBlockingReason
				}
				if scenario != "missing" {
					require.NoError(t, store.Checks().Upsert(ctx, check))
				}
				require.NoError(t, store.Checks().MarkPlanPending(ctx, check))
				stored, err := store.Checks().Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
				require.NoError(t, err)
				require.NotNil(t, stored)
				assert.Equal(t, check.ApplyID, stored.ApplyID)
				assert.Equal(t, check.BlockingReason, stored.BlockingReason)
				if scenario == "running apply" {
					assert.Equal(t, checkstate.StatusInProgress, stored.Status)
					assert.Empty(t, stored.Conclusion)
				} else {
					assert.Equal(t, checkstate.StatusCompleted, stored.Status)
					assert.Equal(t, checkstate.ConclusionActionRequired, stored.Conclusion)
				}
				if scenario == "success" || scenario == "missing" || scenario == "completed apply" {
					assert.Equal(t, "Waiting for a fresh plan", stored.ChangeSummary)
					assert.True(t, stored.HasChanges)
					stored.Conclusion = checkstate.ConclusionSuccess
					stored.HasChanges = false
					written, err := store.Checks().UpsertPlanResult(ctx, stored, storage.PlanDriftClean, storage.UnorderedPlan)
					require.NoError(t, err)
					require.True(t, written)
					refreshed, err := store.Checks().Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
					require.NoError(t, err)
					assert.Equal(t, checkstate.ConclusionSuccess, refreshed.Conclusion)
				}
			})
		}
	})

	// A caller can name the placeholder's summary. It is written where the
	// placeholder is written, a new row or a demoted success, and a row that
	// already blocks keeps the summary it has.
	t.Run("MarkPlanPendingNamedSummary", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		check := &storage.Check{Repository: "octocat/held", PullRequest: 8, HeadSHA: "head-a", Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "held_db", ChangeSummary: "Plan not generated"}
		require.NoError(t, store.Checks().MarkPlanPending(ctx, check))
		stored, err := store.Checks().Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "Plan not generated", stored.ChangeSummary)
		assert.Equal(t, checkstate.ConclusionActionRequired, stored.Conclusion)

		next := *check
		next.HeadSHA, next.ChangeSummary = "head-b", ""
		require.NoError(t, store.Checks().MarkPlanPending(ctx, &next))
		stored, err = store.Checks().Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
		require.NoError(t, err)
		assert.Equal(t, "Plan not generated", stored.ChangeSummary, "a row that already blocks keeps its summary")
		assert.Equal(t, "head-a", stored.HeadSHA)
	})

	t.Run("AggregateRenderTravelsWithUpsert", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		missing, err := store.Checks().GetAggregateRender(ctx, "octocat/render", 7, "staging", checkstate.AggregateSentinel, checkstate.AggregateSentinel)
		require.NoError(t, err)
		assert.Nil(t, missing, "a missing row has no render")

		aggregate := &storage.Check{
			Repository: "octocat/render", PullRequest: 7, HeadSHA: "abc123",
			Environment: "Staging", DatabaseType: checkstate.AggregateSentinel, DatabaseName: checkstate.AggregateSentinel,
			CheckRunID: 99, Status: "in_progress",
			AggregateRender: []byte(`{"CheckRunID":99,"Status":"in_progress"}`),
		}
		require.NoError(t, store.Checks().Upsert(ctx, aggregate))
		render, err := store.Checks().GetAggregateRender(ctx, "OCTOCAT/RENDER", 7, "STAGING", checkstate.AggregateSentinel, checkstate.AggregateSentinel)
		require.NoError(t, err)
		assert.JSONEq(t, `{"CheckRunID":99,"Status":"in_progress"}`, string(render))

		stored, err := store.Checks().Get(ctx, "octocat/render", 7, "staging", checkstate.AggregateSentinel, checkstate.AggregateSentinel)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Nil(t, stored.AggregateRender, "other reads do not load the render")

		aggregate.AggregateRender = nil
		aggregate.Status = "completed"
		aggregate.Conclusion = "success"
		require.NoError(t, store.Checks().Upsert(ctx, aggregate))
		cleared, err := store.Checks().GetAggregateRender(ctx, "octocat/render", 7, "staging", checkstate.AggregateSentinel, checkstate.AggregateSentinel)
		require.NoError(t, err)
		assert.Nil(t, cleared, "an upsert without a render clears the stored one")
	})

	t.Run("ClearAggregateBlock", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		check := &storage.Check{Repository: "org/repo", PullRequest: 123, HeadSHA: "abc", Environment: "_aggregate", DatabaseType: "_aggregate", DatabaseName: "_aggregate", Status: "completed", Conclusion: "failure", BlockingReason: "guard_failed", ErrorMessage: "blocked"}
		require.NoError(t, store.Checks().Upsert(ctx, check))
		stale := *check
		stale.HeadSHA = "old"
		cleared, err := store.Checks().ClearAggregateBlock(ctx, &stale)
		require.NoError(t, err)
		assert.False(t, cleared)

		// The clear is pinned to the blocking reason the caller read: a block
		// recorded concurrently for a different reason must be preserved.
		mismatchedReason := *check
		mismatchedReason.BlockingReason = "other_guard_failed"
		cleared, err = store.Checks().ClearAggregateBlock(ctx, &mismatchedReason)
		require.NoError(t, err)
		assert.False(t, cleared)
		stored, err := store.Checks().Get(ctx, "org/repo", 123, "_aggregate", "_aggregate", "_aggregate")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "guard_failed", stored.BlockingReason)

		cleared, err = store.Checks().ClearAggregateBlock(ctx, check)
		require.NoError(t, err)
		assert.True(t, cleared)
	})

	t.Run("ApplyLeaseGuards", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "lease_check_db", storage.DatabaseTypeMySQL)
		apply := CreateClaimedApply(t, store, lock, "lease-check", 711, "current-driver")
		check := &storage.Check{Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc", Environment: apply.Environment, DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName, ApplyID: apply.ID, HasChanges: true, Status: "in_progress"}
		require.NoError(t, store.Checks().Upsert(ctx, check))
		completion := *check
		completion.HasChanges = false
		completion.Status = "completed"
		completion.Conclusion = "success"
		staleApply := *apply
		staleApply.LeaseToken = "stale-token"
		updated, err := store.Checks().CompleteForApply(ctx, &completion, &staleApply)
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
		assert.False(t, updated)
		updated, err = store.Checks().CompleteForApply(ctx, &completion, apply)
		require.NoError(t, err)
		assert.True(t, updated)
	})

	t.Run("MarkActionRequiredForApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "action_required_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "rollback-check", 712, state.Apply.Completed, "staging")
		check := &storage.Check{Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "abc", Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName, ApplyID: apply.ID, Status: "completed", Conclusion: "success"}
		require.NoError(t, store.Checks().Upsert(ctx, check))
		check.HasChanges = true
		check.Conclusion = "action_required"
		updated, err := store.Checks().MarkActionRequiredForApply(ctx, check, apply)
		require.NoError(t, err)
		assert.True(t, updated)
		stored, err := store.Checks().Get(ctx, check.Repository, check.PullRequest, check.Environment, check.DatabaseType, check.DatabaseName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "action_required", stored.Conclusion)
		assert.Zero(t, stored.ApplyID)
	})

	t.Run("ListRemovableOnPRClose_RetainsBlockingApplyOwned", func(t *testing.T) {
		for _, merged := range []bool{true, false} {
			t.Run(map[bool]string{true: "Merged", false: "Unmerged"}[merged], func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				rows := []*storage.Check{
					{Repository: "org/repo", PullRequest: 123, Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "plan_only", Status: "completed"},
					{Repository: "org/repo", PullRequest: 123, Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "blocking", ApplyID: 1, Status: "completed", Conclusion: "failure"},
					{Repository: "org/repo", PullRequest: 123, Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "successful", ApplyID: 2, Status: "completed", Conclusion: "success"},
					{Repository: "org/repo", PullRequest: 123, Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "applying", ApplyID: 3, Status: "in_progress", Conclusion: "success"},
					{Repository: "org/repo", PullRequest: 456, Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "other_pr", Status: "completed"},
				}
				for _, row := range rows {
					require.NoError(t, store.Checks().Upsert(ctx, row))
				}
				removable, err := store.Checks().ListRemovableOnPRClose(ctx, "org/repo", 123, merged)
				require.NoError(t, err)
				if merged {
					assert.Equal(t, []string{"plan_only", "successful"}, checkDatabaseNames(removable), "a merged close removes plan-only rows and apply-owned rows that concluded successfully")
				} else {
					assert.Equal(t, []string{"plan_only"}, checkDatabaseNames(removable), "an unmerged close removes plan-only rows only")
				}
				kept, err := store.Checks().DeleteListedIfUnchanged(ctx, removable)
				require.NoError(t, err)
				assert.Empty(t, kept, "rows unchanged since the listing are deleted, not kept")

				remaining, err := store.Checks().GetByPR(ctx, "org/repo", 123)
				require.NoError(t, err)
				if merged {
					assert.Equal(t, []string{"applying", "blocking"}, checkDatabaseNames(remaining), "an in_progress apply-owned row is retained on a merged close even when concluded success")
				} else {
					assert.Equal(t, []string{"applying", "blocking", "successful"}, checkDatabaseNames(remaining))
				}

				otherPR, err := store.Checks().GetByPR(ctx, "org/repo", 456)
				require.NoError(t, err)
				require.Len(t, otherPR, 1, "closing one PR must not touch another PR's stored check state")
			})
		}
	})

	// The merge gate fan-out must find every change planning against a target
	// across repositories — a CLI apply carries no repository, so the reverse
	// index cannot be scoped to one. The lookup folds its arguments, so a
	// caller holding a mixed-case spelling still finds the rows.
	t.Run("GetByTargetSpansRepositories", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		for _, c := range []struct {
			repo string
			pr   int
			db   string
		}{
			{"org/repo-a", 1, "db_target"},
			{"org/repo-b", 2, "db_target"},
			{"org/repo-a", 3, "db_other"},
		} {
			require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
				Repository:   c.repo,
				PullRequest:  c.pr,
				HeadSHA:      "sha",
				Environment:  "staging",
				DatabaseType: storage.DatabaseTypeMySQL,
				DatabaseName: c.db,
				Status:       "completed",
				Conclusion:   "success",
			}))
		}

		checks, err := store.Checks().GetByTarget(ctx, "Staging", "MySQL", "DB_Target", 0, 10)
		require.NoError(t, err)
		require.Len(t, checks, 2)
		assert.Equal(t, "org/repo-a", checks[0].Repository)
		assert.Equal(t, 1, checks[0].PullRequest)
		assert.Equal(t, "org/repo-b", checks[1].Repository)
		assert.Equal(t, 2, checks[1].PullRequest)
	})

	// A busy target keeps stored check state for every PR that ever planned
	// against it, so the fan-out reads it in pages. Walking the pages by the
	// last row's id visits every row once, in id order, and a short page ends
	// the walk.
	t.Run("GetByTargetPages", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		for pr := 1; pr <= 5; pr++ {
			require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
				Repository:   "org/repo",
				PullRequest:  pr,
				HeadSHA:      "sha",
				Environment:  "staging",
				DatabaseType: storage.DatabaseTypeMySQL,
				DatabaseName: "db_paged",
				Status:       "completed",
				Conclusion:   "success",
			}))
		}

		var prs, pageSizes []int
		var afterID int64
		for {
			page, err := store.Checks().GetByTarget(ctx, "staging", storage.DatabaseTypeMySQL, "db_paged", afterID, 2)
			require.NoError(t, err)
			pageSizes = append(pageSizes, len(page))
			for _, check := range page {
				assert.Greater(t, check.ID, afterID, "a page holds only rows after the previous page")
				prs = append(prs, check.PullRequest)
				afterID = check.ID
			}
			if len(page) < 2 {
				break
			}
		}
		assert.Equal(t, []int{1, 2, 3, 4, 5}, prs)
		assert.Equal(t, []int{2, 2, 1}, pageSizes)

		_, err := store.Checks().GetByTarget(ctx, "staging", storage.DatabaseTypeMySQL, "db_paged", 0, 0)
		require.Error(t, err, "a page size of zero is refused rather than read as unbounded")
	})

	// After a merge gate re-plan fails, the stored check is failed closed —
	// but only while the row still holds the head SHA the processor read (a
	// racing synchronize that stored a newer head wins) and never while an
	// in-progress apply owns the row (the started apply's lifecycle stays
	// authoritative).
	t.Run("MarkBlockedForFailedRefresh", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		seed := func(pr int, headSHA, status string, applyID int64) *storage.Check {
			check := &storage.Check{
				Repository:   "org/repo",
				PullRequest:  pr,
				HeadSHA:      headSHA,
				Environment:  "staging",
				DatabaseType: storage.DatabaseTypeMySQL,
				DatabaseName: "db_block",
				ApplyID:      applyID,
				Status:       status,
				Conclusion:   "success",
			}
			require.NoError(t, store.Checks().Upsert(ctx, check))
			return check
		}

		flip := func(check *storage.Check) (bool, error) {
			blocked := *check
			blocked.Status = "completed"
			blocked.Conclusion = "action_required"
			blocked.HasChanges = true
			blocked.BlockingReason = "schema_changed_replan_failed"
			blocked.ErrorMessage = "re-plan failed"
			blocked.ChangeSummary = "schema changed. Re-plan failed"
			return store.Checks().MarkBlockedForFailedRefresh(ctx, &blocked)
		}

		// Matching head SHA: the flip lands and the row blocks.
		current := seed(101, "head-current", "completed", 0)
		flipped, err := flip(current)
		require.NoError(t, err)
		assert.True(t, flipped)
		got, err := store.Checks().Get(ctx, "org/repo", 101, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, "action_required", got.Conclusion)
		assert.Equal(t, "schema_changed_replan_failed", got.BlockingReason)
		assert.Equal(t, "re-plan failed", got.ErrorMessage)
		assert.Equal(t, "schema changed. Re-plan failed", got.ChangeSummary)
		assert.True(t, got.HasChanges)

		// The flip raises the marker to the requests the block stands for and
		// never lowers it.
		raised := *current
		raised.HeadSHA = "head-current"
		raised.PlannedThroughRequestID = 12
		flipped, err = flip(&raised)
		require.NoError(t, err)
		assert.True(t, flipped)
		got, err = store.Checks().Get(ctx, "org/repo", 101, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, int64(12), got.PlannedThroughRequestID)
		lower := raised
		lower.PlannedThroughRequestID = 4
		flipped, err = flip(&lower)
		require.NoError(t, err)
		assert.True(t, flipped)
		got, err = store.Checks().Get(ctx, "org/repo", 101, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, int64(12), got.PlannedThroughRequestID, "the flip never lowers the marker")

		// Moved head, covered: a racing synchronize stored a newer head whose
		// plan read the schema after every apply the block covers. Its result
		// wins and the block is not needed.
		racing := seed(102, "head-old", "completed", 0)
		racing.PlannedThroughRequestID = 30
		newHead := &storage.Check{
			Repository: "org/repo", PullRequest: 102, HeadSHA: "head-new",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "db_block",
			Status: "completed", Conclusion: "success",
		}
		stored, err := store.Checks().UpsertPlanResult(ctx, newHead, storage.PlanDriftClean, storage.OrderedPlan(30))
		require.NoError(t, err)
		require.True(t, stored)
		flipped, err = flip(racing)
		require.NoError(t, err)
		assert.False(t, flipped)
		got, err = store.Checks().Get(ctx, "org/repo", 102, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, "head-new", got.HeadSHA)
		assert.Equal(t, "success", got.Conclusion, "the newer head's covering plan is preserved")

		// Moved head, uncovered: the newer head's plan read the schema before
		// the apply the block stands for. The block refuses with a sentinel so
		// the caller re-evaluates the newer head, and the row is untouched.
		stale := seed(110, "head-old", "completed", 0)
		stale.PlannedThroughRequestID = 31
		seed(110, "head-new", "completed", 0)
		flipped, err = flip(stale)
		require.ErrorIs(t, err, storage.ErrCheckHeadMovedPastBlock)
		assert.False(t, flipped)
		got, err = store.Checks().Get(ctx, "org/repo", 110, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, "head-new", got.HeadSHA)
		assert.Equal(t, "success", got.Conclusion, "the uncovered newer head is not blocked blind")
		assert.Empty(t, got.BlockingReason)

		// Moved head, already blocked: the newer head already holds a block
		// through the same request, so the gate is closed and nothing retries.
		reblocked := seed(111, "head-new", "completed", 0)
		reblocked.PlannedThroughRequestID = 32
		flipped, err = flip(reblocked)
		require.NoError(t, err)
		require.True(t, flipped)
		older := *reblocked
		older.HeadSHA = "head-old"
		flipped, err = flip(&older)
		require.NoError(t, err)
		assert.False(t, flipped, "the newer head's block already covers this one")
		got, err = store.Checks().Get(ctx, "org/repo", 111, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, "head-new", got.HeadSHA)
		assert.Equal(t, int64(32), got.PlannedThroughRequestID)

		// In-progress apply-owned row: the started apply stays authoritative.
		// The row blocks merge through its apply (MG-3), not through a block
		// this call holds, so the call reports false.
		owned := seed(103, "head-owned", "in_progress", 424242)
		flipped, err = flip(owned)
		require.NoError(t, err)
		assert.False(t, flipped)
		got, err = store.Checks().Get(ctx, "org/repo", 103, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, "in_progress", got.Status, "the in-flight apply-owned row is untouched")
		assert.Equal(t, int64(424242), got.ApplyID)

		// A settled apply's passing row was planned against a schema that has
		// since changed, so it is blocked like any other passing row. It keeps
		// its apply ID, so cleanup still treats it as a started apply.
		settled := seed(104, "head-settled", "completed", 515151)
		flipped, err = flip(settled)
		require.NoError(t, err)
		assert.True(t, flipped)
		got, err = store.Checks().Get(ctx, "org/repo", 104, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, "action_required", got.Conclusion, "the stale pass is blocked")
		assert.Equal(t, "schema_changed_replan_failed", got.BlockingReason)
		assert.Equal(t, int64(515151), got.ApplyID, "ownership is not cleared")

		// A settled apply's failure already blocks, and it is the apply's own
		// account of the live database, so it is left as the apply wrote it.
		failedApply := seed(108, "head-failed-apply", "completed", 616161)
		failedApply.Conclusion = "failure"
		failedApply.ErrorMessage = "apply failed"
		require.NoError(t, store.Checks().Upsert(ctx, failedApply))
		flipped, err = flip(failedApply)
		require.NoError(t, err)
		assert.False(t, flipped)
		got, err = store.Checks().Get(ctx, "org/repo", 108, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, "failure", got.Conclusion, "the apply's failure is preserved")
		assert.Equal(t, "apply failed", got.ErrorMessage)
		assert.Empty(t, got.BlockingReason)
		assert.Equal(t, int64(616161), got.ApplyID)

		// A plan that read the live schema after every apply the block covers
		// is newer than the block, so a block that raced it does not replace
		// it. A block positioned past the plan still lands.
		replanned := &storage.Check{
			Repository: "org/repo", PullRequest: 109, HeadSHA: "head-replanned",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "db_block",
			Status: "completed", Conclusion: "success",
		}
		stored, err = store.Checks().UpsertPlanResult(ctx, replanned, storage.PlanDriftClean, storage.OrderedPlan(20))
		require.NoError(t, err)
		require.True(t, stored)
		covered := *replanned
		covered.PlannedThroughRequestID = 20
		flipped, err = flip(&covered)
		require.NoError(t, err)
		assert.False(t, flipped, "the plan covering the block is the newer write")
		got, err = store.Checks().Get(ctx, "org/repo", 109, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, "success", got.Conclusion, "the covering plan is preserved")
		assert.Empty(t, got.BlockingReason)
		assert.Equal(t, int64(20), got.PlannedThroughRequestID)
		newer := covered
		newer.PlannedThroughRequestID = 21
		flipped, err = flip(&newer)
		require.NoError(t, err)
		assert.True(t, flipped, "a block for a newer apply replaces the plan")
		got, err = store.Checks().Get(ctx, "org/repo", 109, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, "action_required", got.Conclusion)
		assert.Equal(t, int64(21), got.PlannedThroughRequestID)

		// The position a merge gate block stored records the block, not a
		// plan, so it never counts as covering a later block at that position.
		flipped, err = flip(&newer)
		require.NoError(t, err)
		assert.True(t, flipped, "a stored block at the same position is rewritten, not treated as a plan")

		// A row already blocked for review-time deployment drift keeps that
		// reason: the reviewed plan's block outranks a re-plan failure, and the
		// caller is told the gate is closed rather than that the flip failed.
		drifted := seed(105, "head-drift", "completed", 0)
		drifted.Conclusion = "action_required"
		drifted.BlockingReason = storage.ReviewTimeDeploymentDriftBlockingReason
		require.NoError(t, store.Checks().Upsert(ctx, drifted))
		flipped, err = flip(drifted)
		require.NoError(t, err)
		assert.True(t, flipped, "the row blocks merge after the call")
		got, err = store.Checks().Get(ctx, "org/repo", 105, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, storage.ReviewTimeDeploymentDriftBlockingReason, got.BlockingReason,
			"the drift block is not laundered into a re-plan failure")

		// The drift row still takes the block's position, so a plan that read
		// the schema before the covered applies cannot lift the drift block.
		positioned := *drifted
		positioned.PlannedThroughRequestID = 40
		flipped, err = flip(&positioned)
		require.NoError(t, err)
		assert.True(t, flipped)
		got, err = store.Checks().Get(ctx, "org/repo", 105, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, int64(40), got.PlannedThroughRequestID, "the review-time row takes the block's position")
		assert.Equal(t, storage.ReviewTimeDeploymentDriftBlockingReason, got.BlockingReason)
		olderClean := &storage.Check{
			Repository: "org/repo", PullRequest: 105, HeadSHA: "head-drift",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "db_block",
			Status: "completed", Conclusion: "success",
		}
		stored, err = store.Checks().UpsertPlanResult(ctx, olderClean, storage.PlanDriftClean, storage.OrderedPlan(39))
		require.ErrorIs(t, err, storage.ErrCheckPlannedThroughNewerRequest)
		assert.False(t, stored, "a plan older than the block does not lift the drift block")

		// A namespace placement refusal is a review-time block too, and keeps
		// its reason the same way.
		refused := seed(107, "head-refused", "completed", 0)
		refused.Conclusion = "action_required"
		refused.BlockingReason = storage.NamespacePlacementRefusedBlockingReason
		require.NoError(t, store.Checks().Upsert(ctx, refused))
		flipped, err = flip(refused)
		require.NoError(t, err)
		assert.True(t, flipped, "the row blocks merge after the call")
		got, err = store.Checks().Get(ctx, "org/repo", 107, "staging", storage.DatabaseTypeMySQL, "db_block")
		require.NoError(t, err)
		assert.Equal(t, storage.NamespacePlacementRefusedBlockingReason, got.BlockingReason,
			"the placement refusal is not laundered into a re-plan failure")

		// Redelivery: the same flip applied twice reports the gate closed both
		// times, so a caller on a dialect that reports changed rows does not
		// read the second call as a lost block.
		repeated := seed(106, "head-repeat", "completed", 0)
		flipped, err = flip(repeated)
		require.NoError(t, err)
		require.True(t, flipped)
		flipped, err = flip(repeated)
		require.NoError(t, err)
		assert.True(t, flipped, "a redelivered flip still reports the gate closed")
	})

	// A later apply raises the position of a block an earlier apply deferred,
	// so a plan that read the schema before the later apply cannot replace
	// it. The raise lands only while the row still holds that block at that
	// head with no apply, and it never lowers the position.
	t.Run("RaiseMergeGateBlockPosition", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		deferred := storage.MergeGateReplanDeferredBlockingReason

		block := func(pr int, headSHA string, through int64) *storage.Check {
			check := &storage.Check{
				Repository: "org/repo", PullRequest: pr, HeadSHA: headSHA,
				Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "db_raise",
				Status: "completed", Conclusion: "success",
			}
			require.NoError(t, store.Checks().Upsert(ctx, check))
			check.Conclusion = "action_required"
			check.HasChanges = true
			check.BlockingReason = deferred
			check.PlannedThroughRequestID = through
			flipped, err := store.Checks().MarkBlockedForFailedRefresh(ctx, check)
			require.NoError(t, err)
			require.True(t, flipped)
			return check
		}
		raise := func(check *storage.Check, through int64) (bool, error) {
			raised := *check
			raised.PlannedThroughRequestID = through
			return store.Checks().RaiseMergeGateBlockPosition(ctx, &raised)
		}
		position := func(pr int) *storage.Check {
			got, err := store.Checks().Get(ctx, "org/repo", pr, "staging", storage.DatabaseTypeMySQL, "db_raise")
			require.NoError(t, err)
			return got
		}

		// The raise lifts the position and keeps the block as it was.
		held := block(201, "head-a", 10)
		ok, err := raise(held, 14)
		require.NoError(t, err)
		assert.True(t, ok)
		got := position(201)
		assert.Equal(t, int64(14), got.PlannedThroughRequestID)
		assert.Equal(t, deferred, got.BlockingReason)
		assert.Equal(t, "action_required", got.Conclusion)

		// A plan positioned before the raise cannot replace the block.
		stored, err := store.Checks().UpsertPlanResult(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 201, HeadSHA: "head-a",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "db_raise",
			Status: "completed", Conclusion: "success",
		}, storage.PlanDriftClean, storage.OrderedPlan(12))
		require.ErrorIs(t, err, storage.ErrCheckPlannedThroughNewerRequest)
		assert.False(t, stored)

		// A raise to an older position leaves the newer one.
		ok, err = raise(held, 11)
		require.NoError(t, err)
		assert.True(t, ok)
		assert.Equal(t, int64(14), position(201).PlannedThroughRequestID, "the raise never lowers the position")

		// A plan replaced the block: the raise is refused and the plan stays.
		replanned := block(202, "head-b", 10)
		stored, err = store.Checks().UpsertPlanResult(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 202, HeadSHA: "head-b",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "db_raise",
			Status: "completed", Conclusion: "success",
		}, storage.PlanDriftClean, storage.OrderedPlan(11))
		require.NoError(t, err)
		require.True(t, stored)
		ok, err = raise(replanned, 14)
		require.NoError(t, err)
		assert.False(t, ok)
		got = position(202)
		assert.Equal(t, "success", got.Conclusion)
		assert.Equal(t, int64(11), got.PlannedThroughRequestID)

		// The PR moved to a new head: the block was for the old head, so the
		// raise is refused.
		moved := block(203, "head-c", 10)
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 203, HeadSHA: "head-d",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "db_raise",
			Status: "completed", Conclusion: "success",
		}))
		ok, err = raise(moved, 14)
		require.NoError(t, err)
		assert.False(t, ok)
		assert.Equal(t, "head-d", position(203).HeadSHA)

		// A different merge gate reason now holds the row: the raise is
		// refused, so the caller writes its own block in full.
		reworded := block(204, "head-e", 10)
		reworded.BlockingReason = storage.MergeGateReplanFailedBlockingReason
		ok, err = raise(reworded, 14)
		require.NoError(t, err)
		assert.False(t, ok)
		assert.Equal(t, int64(10), position(204).PlannedThroughRequestID)

		// An apply claimed the row: the apply owns it, so the raise is refused.
		claimed := block(205, "head-f", 10)
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: "org/repo", PullRequest: 205, HeadSHA: "head-f",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "db_raise",
			ApplyID: 777, Status: "in_progress", Conclusion: "",
		}))
		ok, err = raise(claimed, 14)
		require.NoError(t, err)
		assert.False(t, ok)
		assert.Equal(t, int64(777), position(205).ApplyID)

		// A reason that is not a merge gate block is refused outright.
		review := *held
		review.BlockingReason = storage.ReviewTimeDeploymentDriftBlockingReason
		_, err = store.Checks().RaiseMergeGateBlockPosition(ctx, &review)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is not a merge gate blocking reason")
	})

	// A close lists the PR's plan-only rows, and before the delete runs the PR
	// reopens: its apply stores a new plan result on one listed row and an
	// apply claims another, a third listed row is deleted by someone else, and
	// a database new to the PR gets its first row. The delete removes only the
	// listed row still exactly as listed, and reports the two written again
	// as kept with their current values.
	t.Run("DeleteListedIfUnchanged_KeepsRowsWrittenSinceTheListing", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		planRow := func(database, headSHA string, checkRunID int64) *storage.Check {
			return &storage.Check{
				Repository: "org/repo", PullRequest: 123, HeadSHA: headSHA,
				Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: database,
				CheckRunID: checkRunID, HasChanges: true, Status: "completed", Conclusion: "action_required",
			}
		}
		for _, database := range []string{"untouched", "replanned", "claimed", "gone"} {
			require.NoError(t, store.Checks().Upsert(ctx, planRow(database, "sha-closed", 100)))
		}
		removable, err := store.Checks().ListRemovableOnPRClose(ctx, "org/repo", 123, false)
		require.NoError(t, err)
		require.Equal(t, []string{"untouched", "replanned", "claimed", "gone"}, checkDatabaseNames(removable), "rows are listed in the order they were created")

		require.NoError(t, store.Checks().Upsert(ctx, planRow("replanned", "sha-reopened", 200)))
		claim := planRow("claimed", "sha-closed", 100)
		claim.ApplyID = 7
		claim.Status = "in_progress"
		claim.Conclusion = ""
		require.NoError(t, store.Checks().Upsert(ctx, claim))
		gone, err := store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeMySQL, "gone")
		require.NoError(t, err)
		require.NotNil(t, gone)
		require.NoError(t, store.Checks().Delete(ctx, gone.ID))
		require.NoError(t, store.Checks().Upsert(ctx, planRow("added", "sha-reopened", 300)))

		kept, err := store.Checks().DeleteListedIfUnchanged(ctx, removable)
		require.NoError(t, err)
		require.Equal(t, []string{"replanned", "claimed"}, checkDatabaseNames(kept), "rows written since the listing are kept and reported")
		for _, row := range kept {
			switch row.DatabaseName {
			case "claimed":
				assert.Equal(t, int64(7), row.ApplyID, "a kept row is reported with its current values")
				assert.Equal(t, "in_progress", row.Status)
			case "replanned":
				assert.Equal(t, "sha-reopened", row.HeadSHA, "a kept row is reported with its current values")
				assert.Equal(t, int64(200), row.CheckRunID)
			}
		}

		remaining, err := store.Checks().GetByPR(ctx, "org/repo", 123)
		require.NoError(t, err)
		assert.Equal(t, []string{"added", "claimed", "replanned"}, checkDatabaseNames(remaining),
			"only the listed row still as listed is deleted, and a row inserted since the listing is not touched")
	})

	// A close lists the PR's aggregate row, and before the delete runs a
	// reopen refolds the aggregate: only its render changes, in the same
	// second as the listed write, so every other column still matches. The
	// delete keeps the row, because the render is compared with the rest.
	t.Run("DeleteListedIfUnchanged_KeepsARenderOnlyRewriteInTheSameSecond", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		aggregate := func(render string) *storage.Check {
			return &storage.Check{
				Repository: "org/repo", PullRequest: 123, HeadSHA: "sha-closed",
				Environment: "staging", DatabaseType: "aggregate", DatabaseName: "aggregate",
				CheckRunID: 100, HasChanges: true, Status: "completed", Conclusion: "action_required",
				AggregateRender: []byte(render),
			}
		}
		require.NoError(t, store.Checks().Upsert(ctx, aggregate(`{"targets": 1}`)))
		removable, err := store.Checks().ListRemovableOnPRClose(ctx, "org/repo", 123, false)
		require.NoError(t, err)
		require.Len(t, removable, 1)
		assert.JSONEq(t, `{"targets": 1}`, string(removable[0].AggregateRender), "the listing carries the render it compares")

		require.NoError(t, store.Checks().Upsert(ctx, aggregate(`{"targets": 2}`)))
		current, err := store.Checks().Get(ctx, "org/repo", 123, "staging", "aggregate", "aggregate")
		require.NoError(t, err)
		require.NotNil(t, current)
		// The rewrite landed in the listed write's second.
		removable[0].UpdatedAt = current.UpdatedAt

		kept, err := store.Checks().DeleteListedIfUnchanged(ctx, removable)
		require.NoError(t, err)
		require.Len(t, kept, 1, "a render-only rewrite is kept and reported")
		assert.JSONEq(t, `{"targets": 2}`, string(kept[0].AggregateRender))
		render, err := store.Checks().GetAggregateRender(ctx, "org/repo", 123, "staging", "aggregate", "aggregate")
		require.NoError(t, err)
		assert.JSONEq(t, `{"targets": 2}`, string(render), "the rewritten aggregate is not deleted")
	})

	// A close lists the PR's plan-only rows, and before the delete runs the PR
	// reopens at the same commit: its plan stores exactly the listed values on
	// two of the rows, through both plan write paths, in the same second as the
	// listed write. The delete keeps both, because every write raises the
	// write revision, and still deletes the row nothing wrote again.
	t.Run("DeleteListedIfUnchanged_KeepsAnIdenticalRewriteInTheSameSecond", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		planRow := func(database string) *storage.Check {
			return &storage.Check{
				Repository: "org/repo", PullRequest: 123, HeadSHA: "sha-closed",
				Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: database,
				CheckRunID: 100, HasChanges: true, Status: "completed", Conclusion: "action_required",
			}
		}
		for _, database := range []string{"untouched", "upserted", "replanned"} {
			require.NoError(t, store.Checks().Upsert(ctx, planRow(database)))
		}
		removable, err := store.Checks().ListRemovableOnPRClose(ctx, "org/repo", 123, false)
		require.NoError(t, err)
		require.Equal(t, []string{"untouched", "upserted", "replanned"}, checkDatabaseNames(removable))

		require.NoError(t, store.Checks().Upsert(ctx, planRow("upserted")))
		stored, err := store.Checks().UpsertPlanResult(ctx, planRow("replanned"), storage.PlanDriftClean, storage.UnorderedPlan)
		require.NoError(t, err)
		require.True(t, stored, "the reopened PR's plan result lands")

		for _, row := range removable {
			current, err := store.Checks().Get(ctx, "org/repo", 123, "staging", storage.DatabaseTypeMySQL, row.DatabaseName)
			require.NoError(t, err)
			require.NotNil(t, current)
			// Force the listed timestamp to the rewrite's, as a rewrite in the
			// listed write's second leaves it on a whole-second clock, so only
			// the write revision can tell the two writes apart.
			row.UpdatedAt = current.UpdatedAt
		}

		kept, err := store.Checks().DeleteListedIfUnchanged(ctx, removable)
		require.NoError(t, err)
		require.Equal(t, []string{"upserted", "replanned"}, checkDatabaseNames(kept), "an identical rewrite is kept and reported")
		for i, row := range kept {
			listed := removable[i+1]
			require.Equal(t, listed.DatabaseName, row.DatabaseName)
			assert.Equal(t, listed.WriteRevision+1, row.WriteRevision, "the rewrite of %s raised the write revision", row.DatabaseName)
			assert.Equal(t, listed.HeadSHA, row.HeadSHA, "the rewrite of %s stored the listed values", row.DatabaseName)
			assert.Equal(t, listed.Conclusion, row.Conclusion, "the rewrite of %s stored the listed values", row.DatabaseName)
		}

		remaining, err := store.Checks().GetByPR(ctx, "org/repo", 123)
		require.NoError(t, err)
		assert.Equal(t, []string{"replanned", "upserted"}, checkDatabaseNames(remaining),
			"the rewritten rows survive the close, and the untouched row is deleted")
	})

	t.Run("Upsert_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		err := store.Checks().Upsert(t.Context(), &storage.Check{
			Repository: "org/repo", PullRequest: 123, Environment: "staging",
			DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "errors_db",
		})
		require.Error(t, err)
	})

	t.Run("GetByTarget_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().GetByTarget(t.Context(), "staging", storage.DatabaseTypeMySQL, "errors_db", 0, 10)
		require.Error(t, err)
	})

	t.Run("RaiseMergeGateBlockPosition_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().RaiseMergeGateBlockPosition(t.Context(), &storage.Check{
			Repository: "org/repo", PullRequest: 123, Environment: "staging",
			DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "errors_db",
			BlockingReason: storage.MergeGateReplanDeferredBlockingReason,
		})
		require.Error(t, err)
	})
	t.Run("MarkBlockedForFailedRefresh_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().MarkBlockedForFailedRefresh(t.Context(), &storage.Check{
			Repository: "org/repo", PullRequest: 123, Environment: "staging",
			DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "errors_db",
		})
		require.Error(t, err)
	})
	check := &storage.Check{Repository: "org/repo", PullRequest: 123, Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "errors_db", Status: "completed", Conclusion: "success"}
	apply := &storage.Apply{ID: 1}
	t.Run("UpsertPlanResult_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().UpsertPlanResult(t.Context(), check, storage.PlanDriftClean, storage.UnorderedPlan)
		require.Error(t, err)
	})
	t.Run("UpsertGuardBlock_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().UpsertGuardBlock(t.Context(), &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "sha",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: "errors_db",
			Status: "completed", Conclusion: "failure", BlockingReason: "guard_reason",
		}, []string{"kept_reason"})
		require.Error(t, err)
	})
	t.Run("RecoverApplyOwnedCheckWithNoOpPlan_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().RecoverApplyOwnedCheckWithNoOpPlan(t.Context(), check, storage.UnorderedPlan)
		require.Error(t, err)
	})
	t.Run("DeleteStalePlanOnly_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().DeleteStalePlanOnly(t.Context(), check, check.HeadSHA)
		require.Error(t, err)
	})
	t.Run("MarkStalePlanSuccessful_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().MarkStalePlanSuccessful(t.Context(), check, check.HeadSHA)
		require.Error(t, err)
	})
	t.Run("BlockStaleStartedApply_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().BlockStaleStartedApply(t.Context(), check, "sha-b")
		require.Error(t, err)
	})
	t.Run("ClearAggregateBlock_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().ClearAggregateBlock(t.Context(), check)
		require.Error(t, err)
	})
	t.Run("CompleteForApply_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().CompleteForApply(t.Context(), check, apply)
		require.Error(t, err)
	})
	t.Run("ClearOutcomePublishToken_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().ClearOutcomePublishToken(t.Context(), check, "token")
		require.Error(t, err)
	})
	t.Run("MarkActionRequiredForApply_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().MarkActionRequiredForApply(t.Context(), check, apply)
		require.Error(t, err)
	})
	t.Run("Get_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().Get(t.Context(), "org/repo", 123, "staging", storage.DatabaseTypeMySQL, "errors_db")
		require.Error(t, err)
	})
	t.Run("GetAggregateRender_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().GetAggregateRender(t.Context(), "octocat/render", 7, "staging", checkstate.AggregateSentinel, checkstate.AggregateSentinel)
		require.Error(t, err)
	})
	t.Run("GetByCheckRunID_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().GetByCheckRunID(t.Context(), 1)
		require.Error(t, err)
	})
	t.Run("GetByPR_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().GetByPR(t.Context(), "org/repo", 123)
		require.Error(t, err)
	})
	t.Run("GetByDatabase_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().GetByDatabase(t.Context(), "org/repo", "staging", storage.DatabaseTypeMySQL, "errors_db")
		require.Error(t, err)
	})
	t.Run("Delete_DBError", func(t *testing.T) { require.Error(t, h.NewUnreachableStorage(t).Checks().Delete(t.Context(), 1)) })
	t.Run("ListRemovableOnPRClose_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().ListRemovableOnPRClose(t.Context(), "org/repo", 123, false)
		require.Error(t, err)
	})
	t.Run("DeleteListedIfUnchanged_DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).Checks().DeleteListedIfUnchanged(t.Context(), []*storage.Check{{ID: 1, Repository: "org/repo", PullRequest: 123}})
		require.Error(t, err)
	})
}

// checkDatabaseNames returns the database name of each row, in order.
func checkDatabaseNames(checks []*storage.Check) []string {
	names := make([]string, len(checks))
	for i, check := range checks {
		names[i] = check.DatabaseName
	}
	return names
}

// getCheck reads the staging per-database row for databaseName on org/repo#123
// and requires that it exists.
func getCheck(t *testing.T, store storage.Storage, databaseName string) *storage.Check {
	t.Helper()
	check, err := store.Checks().Get(t.Context(), "org/repo", 123, "staging", storage.DatabaseTypeMySQL, databaseName)
	require.NoError(t, err)
	require.NotNil(t, check, "stored check state for %s", databaseName)
	return check
}

// seedApplyOwnedCheck stores the staging per-database row for lock's database
// as an in-progress row the apply with row ID applyID owns on commit sha-a, the
// way an apply start claims it.
func seedApplyOwnedCheck(t *testing.T, store storage.Storage, lock *storage.Lock, applyID int64) {
	t.Helper()
	require.NoError(t, store.Checks().Upsert(t.Context(), &storage.Check{
		Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "sha-a",
		Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
		ApplyID: applyID, HasChanges: true, Status: "in_progress",
	}))
}

// requirePlanResultStored writes a plan result and asserts it landed, for the
// cases that exercise something other than the ownership guard and would be
// meaningless if the write had been refused.
func requirePlanResultStored(t *testing.T, ctx context.Context, store storage.Storage, check *storage.Check, drift storage.PlanDriftState) {
	t.Helper()
	stored, err := store.Checks().UpsertPlanResult(ctx, check, drift, storage.UnorderedPlan)
	require.NoError(t, err)
	require.True(t, stored, "plan result must land for %s/%s/%s", check.Environment, check.DatabaseType, check.DatabaseName)
}

// createCompletedTask persists a completed forward task under the given apply,
// the durable evidence the check store's ownership-release guards key on.
func createCompletedTask(t *testing.T, store storage.Storage, apply *storage.Apply, identifier string) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	_, err := store.Tasks().Create(t.Context(), &storage.Task{
		TaskIdentifier: identifier,
		ApplyID:        apply.ID,
		PlanID:         apply.PlanID,
		Database:       apply.Database,
		DatabaseType:   apply.DatabaseType,
		Engine:         apply.Engine,
		Repository:     apply.Repository,
		PullRequest:    apply.PullRequest,
		Environment:    apply.Environment,
		State:          state.Task.Completed,
		Namespace:      apply.Database,
		TableName:      "users",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` VARCHAR(255)",
		DDLAction:      "alter",
		CreatedAt:      now,
		UpdatedAt:      now,
	})
	require.NoError(t, err)
}

// testSettleRemovedSchemaWithNoOpPlan covers the write that passes a row stale
// cleanup blocked after the PR removed a schema change its apply had run.
func testSettleRemovedSchemaWithNoOpPlan(t *testing.T, h Harness) {
	// A row blocked because the PR removed a schema change its completed apply
	// had run settles only on the head it was blocked on, while its apply still
	// owns it and the block stands, and never for a plan older than one the row
	// already recorded. Settling clears the apply and passes the row.
	t.Run("SettleRemovedSchemaWithNoOpPlan", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock, apply := seedRemovedSchemaBlock(t, store)

		key := func(headSHA string) *storage.Check {
			return &storage.Check{Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: headSHA,
				Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName}
		}
		refusals := map[string]struct {
			check   *storage.Check
			applyID int64
			order   storage.PlanOrder
		}{
			"an earlier head":                  {key("sha-a"), apply.ID, storage.UnorderedPlan},
			"another apply":                    {key("sha-b"), apply.ID + 1, storage.UnorderedPlan},
			"a plan older than the row's last": {key("sha-b"), apply.ID, storage.OrderedPlan(6)},
		}
		for name, r := range refusals {
			settled, err := store.Checks().SettleRemovedSchemaWithNoOpPlan(ctx, r.check, r.applyID, r.order)
			require.NoError(t, err, name)
			assert.False(t, settled, "a plan for %s must not settle the block", name)
		}
		assert.Equal(t, "action_required", getCheck(t, store, lock.DatabaseName).Conclusion)

		settled, err := store.Checks().SettleRemovedSchemaWithNoOpPlan(ctx, key("sha-b"), apply.ID, storage.OrderedPlan(9))
		require.NoError(t, err)
		require.True(t, settled)
		stored := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "completed", stored.Status)
		assert.Equal(t, "success", stored.Conclusion)
		assert.Equal(t, "sha-b", stored.HeadSHA)
		assert.Equal(t, int64(0), stored.ApplyID)
		assert.False(t, stored.HasChanges)
		assert.Empty(t, stored.BlockingReason)
		assert.Empty(t, stored.ErrorMessage)
		assert.Empty(t, stored.ChangeSummary)
		assert.Equal(t, int64(9), stored.PlannedThroughRequestID)

		settled, err = store.Checks().SettleRemovedSchemaWithNoOpPlan(ctx, key("sha-b"), apply.ID, storage.UnorderedPlan)
		require.NoError(t, err)
		assert.False(t, settled, "a settled row is no longer blocked, so a second plan writes nothing")
	})

	// A row whose apply is still running stays in_progress when cleanup blocks
	// it, and no plan may settle it while the apply can still change the target.
	t.Run("SettleRemovedSchemaWithNoOpPlanLeavesRunningApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "removed_settle_running_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "removed-settle-running", 717, state.Apply.Running, "staging")
		require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "sha-a",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
			ApplyID: apply.ID, HasChanges: true, Status: "in_progress",
		}))
		block := getCheck(t, store, lock.DatabaseName)
		block.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
		blocked, err := store.Checks().BlockStaleStartedApply(ctx, block, "sha-b")
		require.NoError(t, err)
		require.True(t, blocked)

		settled, err := store.Checks().SettleRemovedSchemaWithNoOpPlan(ctx, &storage.Check{
			Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "sha-b",
			Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
		}, apply.ID, storage.UnorderedPlan)
		require.NoError(t, err)
		assert.False(t, settled)
		stored := getCheck(t, store, lock.DatabaseName)
		assert.Equal(t, "in_progress", stored.Status)
		assert.Equal(t, apply.ID, stored.ApplyID)
	})
}

// seedRemovedSchemaBlock stores a row whose completed apply ran on sha-a, last
// planned through request 7, and blocked on sha-b because the PR removed the
// schema change.
func seedRemovedSchemaBlock(t *testing.T, store storage.Storage) (*storage.Lock, *storage.Apply) {
	ctx := t.Context()
	lock := CreateLock(t, store, "removed_settle_db", storage.DatabaseTypeMySQL)
	apply := CreateApplyWithStateAndEnv(t, store, lock, "removed-settle", 716, state.Apply.Completed, "staging")
	planned, err := store.Checks().UpsertPlanResult(ctx, &storage.Check{
		Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "sha-a",
		Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
		HasChanges: true, Status: "completed", Conclusion: "success", ChangeSummary: "4 creates",
	}, storage.PlanDriftClean, storage.OrderedPlan(7))
	require.NoError(t, err)
	require.True(t, planned)
	require.NoError(t, store.Checks().Upsert(ctx, &storage.Check{
		Repository: lock.Repository, PullRequest: lock.PullRequest, HeadSHA: "sha-a",
		Environment: "staging", DatabaseType: lock.DatabaseType, DatabaseName: lock.DatabaseName,
		ApplyID: apply.ID, HasChanges: true, Status: "completed", Conclusion: "success", ChangeSummary: "4 creates",
	}))
	require.Equal(t, int64(7), getCheck(t, store, lock.DatabaseName).PlannedThroughRequestID)
	block := getCheck(t, store, lock.DatabaseName)
	block.BlockingReason = storage.SchemaRemovedAfterApplyStartedBlockingReason
	block.ErrorMessage = "schema change removed after apply started"
	blocked, err := store.Checks().BlockStaleStartedApply(ctx, block, "sha-b")
	require.NoError(t, err)
	require.True(t, blocked)
	return lock, apply
}
