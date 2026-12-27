package storagetest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// TestApplies runs the behavioral parity suite for storage.ApplyStore: the
// create/get/update lifecycle, claimability and lease rotation, stale-lease
// recovery, lease-guarded writes, and concurrent claim exclusion.
func TestApplies(t *testing.T, h Harness) {
	t.Run("EndedOperation", func(t *testing.T) { testEndedOperationApplies(t, h) })

	t.Run("PlanCommentID_RoundTrips", func(t *testing.T) { testApplyPlanCommentIDRoundTrips(t, h) })

	// A rollback plan runs once. Rollback `rbplan-1` is pinned on the lock and
	// its first confirm stored apply_rb1, which has since completed, so the
	// active-apply gate no longer holds the database. A second confirm with
	// the same pin is still refused, by the plan already having an apply, on
	// both create paths. A forward apply from the same plan, which carries no
	// rollback pin, is not affected.
	t.Run("PinnedRollbackPlanStoresOneApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		const owner = "org/repo#123"
		const pin = storage.RollbackPendingPlanPrefix + "rbplan-1"
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName:  "rollback_once_db",
			DatabaseType:  storage.DatabaseTypeMySQL,
			Repository:    "org/repo",
			PullRequest:   123,
			Owner:         owner,
			PendingPlanID: pin,
		}))
		rollbackApply := func(id, pending string) *storage.Apply {
			return &storage.Apply{
				ApplyIdentifier:       id,
				ExpectedLockOwner:     owner,
				ExpectedPendingPlanID: pending,
				PlanID:                20,
				Database:              "rollback_once_db",
				DatabaseType:          storage.DatabaseTypeMySQL,
				Repository:            "org/repo",
				PullRequest:           123,
				Environment:           "staging",
				Deployment:            "default",
				Engine:                storage.EngineSpirit,
				State:                 state.Apply.Pending,
			}
		}

		firstID, err := store.Applies().Create(ctx, rollbackApply("apply_rb1", pin))
		require.NoError(t, err)
		first, err := store.Applies().Get(ctx, firstID)
		require.NoError(t, err)
		require.NotNil(t, first)
		first.State = state.Apply.Completed
		require.NoError(t, store.Applies().Update(ctx, first))

		_, err = store.Applies().Create(ctx, rollbackApply("apply_rb2", pin))
		require.ErrorIs(t, err, storage.ErrRollbackPlanAlreadyApplied)
		assert.Contains(t, err.Error(), "apply_rb1")

		_, err = store.Applies().CreateWithTasks(ctx, rollbackApply("apply_rb3", pin), nil)
		require.ErrorIs(t, err, storage.ErrRollbackPlanAlreadyApplied)

		byPlan, err := store.Applies().GetByPlan(ctx, 20)
		require.NoError(t, err)
		require.NotNil(t, byPlan)
		assert.Equal(t, "apply_rb1", byPlan.ApplyIdentifier)

		require.NoError(t, store.Locks().AcquireIfPendingPlanID(ctx, &storage.Lock{
			DatabaseName:  "rollback_once_db",
			DatabaseType:  storage.DatabaseTypeMySQL,
			Repository:    "org/repo",
			PullRequest:   123,
			Owner:         owner,
			PendingPlanID: "forward-plan",
		}, pin))
		_, err = store.Applies().Create(ctx, rollbackApply("apply_forward", "forward-plan"))
		require.NoError(t, err)
	})

	// An apply created against a lock's pending plan pin records that pin, so
	// a later attempt of the command that pinned the plan can ask whether it
	// already created its apply. Each create path records it; the lookup
	// finds only applies made on that lock against that pin, and never an
	// apply created without an expected pin.
	t.Run("GetByLockAndPendingPlan_FindsAppliesCreatedAgainstThePin", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		const owner = "org/repo#124"
		acquire := func(database, pin, observed string) *storage.Lock {
			t.Helper()
			require.NoError(t, store.Locks().AcquireIfPendingPlanID(ctx, &storage.Lock{
				DatabaseName:  database,
				DatabaseType:  storage.DatabaseTypeMySQL,
				Repository:    "org/repo",
				PullRequest:   124,
				Owner:         owner,
				PendingPlanID: pin,
			}, observed))
			lock, err := store.Locks().Get(ctx, database, storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			require.NotNil(t, lock)
			return lock
		}
		pinnedApply := func(id, database, environment, pin string) *storage.Apply {
			return &storage.Apply{
				ApplyIdentifier:       id,
				ExpectedLockOwner:     owner,
				ExpectedPendingPlanID: pin,
				PlanID:                30,
				Database:              database,
				DatabaseType:          storage.DatabaseTypeMySQL,
				Repository:            "org/repo",
				PullRequest:           124,
				Environment:           environment,
				Deployment:            "default",
				Engine:                storage.EngineSpirit,
				State:                 state.Apply.Pending,
			}
		}
		identifiers := func(applies []*storage.Apply) []string {
			ids := make([]string, 0, len(applies))
			for _, apply := range applies {
				ids = append(ids, apply.ApplyIdentifier)
			}
			return ids
		}

		ordersLock := acquire("pin_lookup_orders", "plan-p1", "")
		_, err := store.Applies().Create(ctx, pinnedApply("apply_pin_p1", "pin_lookup_orders", "staging", "plan-p1"))
		require.NoError(t, err)
		_, err = store.Applies().Create(ctx, &storage.Apply{
			ApplyIdentifier: "apply_no_pin",
			LockID:          ordersLock.ID,
			PlanID:          31,
			Database:        "pin_lookup_orders",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Repository:      "org/repo",
			PullRequest:     124,
			Environment:     "sandbox",
			Deployment:      "default",
			Engine:          storage.EngineSpirit,
			State:           state.Apply.Pending,
		})
		require.NoError(t, err)

		acquire("pin_lookup_orders", "plan-p2", "plan-p1")
		_, err = store.Applies().CreateWithTasks(ctx, pinnedApply("apply_pin_p2", "pin_lookup_orders", "production", "plan-p2"), nil)
		require.NoError(t, err)

		usersLock := acquire("pin_lookup_users", "plan-p1", "")
		require.NotEqual(t, ordersLock.ID, usersLock.ID)
		_, err = store.Applies().Create(ctx, pinnedApply("apply_users_p1", "pin_lookup_users", "staging", "plan-p1"))
		require.NoError(t, err)

		found, err := store.Applies().GetByLockAndPendingPlan(ctx, ordersLock.ID, "plan-p1")
		require.NoError(t, err)
		assert.Equal(t, []string{"apply_pin_p1"}, identifiers(found),
			"the lock's apply against plan-p1, not its unpinned apply, its plan-p2 apply, or another lock's plan-p1 apply")
		require.Len(t, found, 1)
		assert.Equal(t, ordersLock.ID, found[0].LockID)
		assert.Equal(t, "pin_lookup_orders", found[0].Database)

		found, err = store.Applies().GetByLockAndPendingPlan(ctx, ordersLock.ID, "plan-p2")
		require.NoError(t, err)
		assert.Equal(t, []string{"apply_pin_p2"}, identifiers(found), "CreateWithTasks records the pin too")

		found, err = store.Applies().GetByLockAndPendingPlan(ctx, usersLock.ID, "plan-p1")
		require.NoError(t, err)
		assert.Equal(t, []string{"apply_users_p1"}, identifiers(found))

		// A second apply against the same pin comes back first, so a caller
		// that takes the first row takes the newest.
		_, err = store.Applies().Create(ctx, pinnedApply("apply_users_p1_again", "pin_lookup_users", "production", "plan-p1"))
		require.NoError(t, err)
		found, err = store.Applies().GetByLockAndPendingPlan(ctx, usersLock.ID, "plan-p1")
		require.NoError(t, err)
		assert.Equal(t, []string{"apply_users_p1_again", "apply_users_p1"}, identifiers(found), "newest first")

		found, err = store.Applies().GetByLockAndPendingPlan(ctx, ordersLock.ID, "plan-p3")
		require.NoError(t, err)
		assert.Empty(t, found, "no apply was created against a pin the lock never held")

		_, err = store.Applies().GetByLockAndPendingPlan(ctx, ordersLock.ID, "")
		require.Error(t, err, "no apply records an empty pin, so the lookup refuses one")
	})

	t.Run("IdentityKeys_AreCaseInsensitive", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "mixedcase_db", storage.DatabaseTypeMySQL)
		apply := &storage.Apply{
			ApplyIdentifier: "apply_mixed_case",
			LockID:          lock.ID,
			Database:        "MixedCase_DB",
			DatabaseType:    "MySQL",
			Repository:      "MixedCase/Sample-Repo",
			PullRequest:     812,
			Environment:     "StAgInG",
			Deployment:      "Primary-Region",
			State:           state.Apply.Completed,
		}
		id, err := store.Applies().Create(ctx, apply)
		require.NoError(t, err)
		require.Equal(t, "mixedcase_db", apply.Database)
		require.Equal(t, "mysql", apply.DatabaseType)
		require.Equal(t, "mixedcase/sample-repo", apply.Repository)
		require.Equal(t, "staging", apply.Environment)

		byDatabase, err := store.Applies().GetByDatabase(ctx, "MIXEDCASE_DB", "MYSQL", "STAGING")
		require.NoError(t, err)
		require.Len(t, byDatabase, 1)
		assert.Equal(t, id, byDatabase[0].ID)
		assert.Equal(t, "mixedcase_db", byDatabase[0].Database)
		assert.Equal(t, "mysql", byDatabase[0].DatabaseType)
		assert.Equal(t, "mixedcase/sample-repo", byDatabase[0].Repository)
		assert.Equal(t, "staging", byDatabase[0].Environment)
		assert.Equal(t, "Primary-Region", byDatabase[0].Deployment)

		byPR, err := store.Applies().GetByPR(ctx, "MIXEDCASE/SAMPLE-REPO", 812)
		require.NoError(t, err)
		require.Len(t, byPR, 1)
		assert.Equal(t, id, byPR[0].ID)

		recent, err := store.Applies().GetRecent(ctx, storage.RecentAppliesFilter{Limit: 10, Environment: "STAGING"})
		require.NoError(t, err)
		require.Len(t, recent, 1)
		assert.Equal(t, id, recent[0].ID)
		counts, err := store.Applies().CountRecentByState(ctx, storage.RecentAppliesFilter{Environment: "sTaGiNg"})
		require.NoError(t, err)
		assert.Equal(t, map[string]int{state.Apply.Completed: 1}, counts)
	})

	// A logs lookup without an apply ID reads only the newest apply for the
	// database in the requested environment. An apply in another environment,
	// however recent, is not it, and a database with no applies has none.
	//
	// Which apply is newest when ids and creation times disagree, or when two
	// applies share a creation time, is covered in the dialect suites, which
	// can set creation times directly.
	t.Run("GetLatestByDatabase_ReturnsNewestInEnvironment", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "latest_db", storage.DatabaseTypeMySQL)
		create := func(identifier, environment string) int64 {
			id, err := store.Applies().Create(ctx, &storage.Apply{
				ApplyIdentifier: identifier,
				LockID:          lock.ID,
				Database:        "latest_db",
				DatabaseType:    storage.DatabaseTypeMySQL,
				Environment:     environment,
				State:           state.Apply.Completed,
			})
			require.NoError(t, err)
			return id
		}
		create("apply_latest_older", "staging")
		newer := create("apply_latest_newer", "staging")
		create("apply_latest_production", "production")

		latest, err := store.Applies().GetLatestByDatabase(ctx, "LATEST_DB", "", "Staging")
		require.NoError(t, err)
		require.NotNil(t, latest)
		assert.Equal(t, newer, latest.ID)
		assert.Equal(t, "apply_latest_newer", latest.ApplyIdentifier)
		assert.Equal(t, "staging", latest.Environment)

		none, err := store.Applies().GetLatestByDatabase(ctx, "no_such_db", "", "staging")
		require.NoError(t, err)
		assert.Nil(t, none)

		// A database of another type can carry the same name. A newer apply
		// there is the latest only for a lookup that does not name a type.
		otherTypeLock := CreateLock(t, store, "latest_db", storage.DatabaseTypeVitess)
		otherTypeID, err := store.Applies().Create(ctx, &storage.Apply{
			ApplyIdentifier: "apply_latest_other_type",
			LockID:          otherTypeLock.ID,
			Database:        "latest_db",
			DatabaseType:    storage.DatabaseTypeVitess,
			Environment:     "staging",
			State:           state.Apply.Completed,
		})
		require.NoError(t, err)

		latestOfType, err := store.Applies().GetLatestByDatabase(ctx, "latest_db", "MySQL", "staging")
		require.NoError(t, err)
		require.NotNil(t, latestOfType)
		assert.Equal(t, newer, latestOfType.ID)
		assert.Equal(t, storage.DatabaseTypeMySQL, latestOfType.DatabaseType)

		latestOfAnyType, err := store.Applies().GetLatestByDatabase(ctx, "latest_db", "", "staging")
		require.NoError(t, err)
		require.NotNil(t, latestOfAnyType)
		assert.Equal(t, otherTypeID, latestOfAnyType.ID)
		assert.Equal(t, storage.DatabaseTypeVitess, latestOfAnyType.DatabaseType)
	})

	// A cancelled apply's artifact release is retried only while no later apply
	// exists on the deployment it released. The lookup finds the first apply
	// created after it on that deployment, whether the later apply names the
	// deployment itself or runs an operation there, and ignores earlier applies,
	// other deployments, and other environments.
	t.Run("GetNextOnDeployment_MatchesTheApplyOrAnOperation", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "next_db", storage.DatabaseTypePostgres)
		create := func(identifier, environment, deployment string) *storage.Apply {
			apply := &storage.Apply{
				ApplyIdentifier: identifier,
				LockID:          lock.ID,
				Database:        "next_db",
				DatabaseType:    storage.DatabaseTypePostgres,
				Environment:     environment,
				Deployment:      deployment,
				State:           state.Apply.Completed,
			}
			id, err := store.Applies().Create(ctx, apply)
			require.NoError(t, err)
			apply.ID = id
			return apply
		}
		create("apply_next_earlier", "staging", "primary")
		cancelled := create("apply_next_cancelled", "staging", "primary")
		create("apply_next_other_deployment", "staging", "replica")
		create("apply_next_other_environment", "production", "primary")

		none, err := store.Applies().GetNextOnDeployment(ctx, cancelled, "primary")
		require.NoError(t, err)
		assert.Nil(t, none, "only earlier applies and other targets exist")

		later := &storage.Apply{
			ApplyIdentifier: "apply_next_operation",
			LockID:          lock.ID,
			Database:        "next_db",
			DatabaseType:    storage.DatabaseTypePostgres,
			Environment:     "staging",
			Deployment:      "default",
			State:           state.Apply.Completed,
		}
		task := newTask(later, "task_apply_next_operation", "users", time.Now())
		op := &storage.ApplyOperation{Deployment: "primary", OperationKey: "primary", State: state.ApplyOperation.Completed}
		laterID, err := store.Applies().CreateWithTasksAndOperations(ctx, later, []*storage.Task{task}, []*storage.ApplyOperation{op})
		require.NoError(t, err)
		create("apply_next_after", "staging", "primary")

		next, err := store.Applies().GetNextOnDeployment(ctx, cancelled, "primary")
		require.NoError(t, err)
		require.NotNil(t, next)
		assert.Equal(t, laterID, next.ID, "an operation on the deployment counts, and the first later apply wins")
		assert.Equal(t, "apply_next_operation", next.ApplyIdentifier)

		onReplica, err := store.Applies().GetNextOnDeployment(ctx, cancelled, "replica")
		require.NoError(t, err)
		require.NotNil(t, onReplica)
		assert.Equal(t, "apply_next_other_deployment", onReplica.ApplyIdentifier)
	})

	// An operator walks the recent-applies list page by page, each page starting
	// below the last apply the previous one showed, while a new apply is created
	// between pages. Every apply that existed when the walk began is listed
	// exactly once, newest first, the new one not at all, and an apply outside
	// the filters never.
	t.Run("GetRecent_AfterListsEveryApplyOnce", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		inFlight := CreateApplyWithStateAndEnv(t, store, CreateLock(t, store, "walk_inflight", storage.DatabaseTypeMySQL),
			"apply_walk_inflight", 1, state.Apply.Running, "staging")
		settledLock := CreateLock(t, store, "walk_settled", storage.DatabaseTypeMySQL)
		want := []string{inFlight.ApplyIdentifier}
		for i := range 7 {
			apply := CreateApplyWithStateAndEnv(t, store, settledLock, fmt.Sprintf("apply_walk_settled_%d", i), int64(10+i), state.Apply.Completed, "staging")
			want = append([]string{apply.ApplyIdentifier}, want...)
		}
		CreateApplyWithStateAndEnv(t, store, settledLock, "apply_walk_other_env", 30, state.Apply.Completed, "production")

		filter := storage.RecentAppliesFilter{Environment: "staging"}
		var seen []string
		const pageSize = 3
		for page := 0; ; page++ {
			require.Less(t, page, 10, "the walk must end")
			filter.Limit = pageSize + 1
			applies, err := store.Applies().GetRecent(ctx, filter)
			require.NoError(t, err)
			hasMore := len(applies) > pageSize
			if hasMore {
				applies = applies[:pageSize]
			}
			for _, apply := range applies {
				seen = append(seen, apply.ApplyIdentifier)
			}
			if !hasMore {
				break
			}
			filter.AfterID = applies[len(applies)-1].ID
			if page == 0 {
				CreateApplyWithStateAndEnv(t, store, settledLock, "apply_walk_created_mid_walk", 40, state.Apply.Completed, "staging")
			}
		}
		assert.Equal(t, want, seen)
	})

	// Three applies are running and an operator pages through the active ones
	// two at a time. The last apply on the first page finishes before the
	// second request. It no longer matches the filter, but its place in the
	// order never moves, so the second page still lists the third running
	// apply, and the finished-only walk lists the one that finished.
	t.Run("GetRecent_AfterAnApplyThatFinishedSincePage", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		var running []*storage.Apply
		for i := range 3 {
			lock := CreateLock(t, store, fmt.Sprintf("walk_running_%d", i), storage.DatabaseTypeMySQL)
			running = append(running, CreateApplyWithStateAndEnv(t, store, lock, fmt.Sprintf("apply_walk_running_%d", i), int64(10+i), state.Apply.Running, "staging"))
		}

		filter := storage.RecentAppliesFilter{Limit: 2, Environment: "staging", ActiveOnly: true}
		first, err := store.Applies().GetRecent(ctx, filter)
		require.NoError(t, err)
		require.Len(t, first, 2)
		assert.Equal(t, running[2].ApplyIdentifier, first[0].ApplyIdentifier)
		assert.Equal(t, running[1].ApplyIdentifier, first[1].ApplyIdentifier)

		anchor := first[1]
		anchor.State = state.Apply.Completed
		completedAt := time.Now()
		anchor.CompletedAt = &completedAt
		require.NoError(t, store.Applies().Update(ctx, anchor))

		filter.AfterID = anchor.ID
		second, err := store.Applies().GetRecent(ctx, filter)
		require.NoError(t, err)
		require.Len(t, second, 1, "the apply after the one that finished is still listed")
		assert.Equal(t, running[0].ApplyIdentifier, second[0].ApplyIdentifier)

		finished, err := store.Applies().GetRecent(ctx, storage.RecentAppliesFilter{Limit: 10, Environment: "staging", FinishedOnly: true})
		require.NoError(t, err)
		require.Len(t, finished, 1)
		assert.Equal(t, anchor.ApplyIdentifier, finished[0].ApplyIdentifier)
	})

	t.Run("GetRecent_FiltersByDatabase", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		orders := CreateApplyWithStateAndEnv(t, store, CreateLock(t, store, "orders", storage.DatabaseTypeMySQL),
			"apply_orders", 1, state.Apply.Completed, "staging")
		CreateApplyWithStateAndEnv(t, store, CreateLock(t, store, "billing", storage.DatabaseTypeMySQL),
			"apply_billing", 2, state.Apply.Failed, "staging")

		filter := storage.RecentAppliesFilter{Limit: 10, Database: "ORDERS"}
		recent, err := store.Applies().GetRecent(ctx, filter)
		require.NoError(t, err)
		require.Len(t, recent, 1)
		assert.Equal(t, orders.ApplyIdentifier, recent[0].ApplyIdentifier)

		filter.AfterID = orders.ID
		after, err := store.Applies().GetRecent(ctx, filter)
		require.NoError(t, err)
		assert.Empty(t, after, "a later page keeps the database filter")

		counts, err := store.Applies().CountRecentByState(ctx, filter)
		require.NoError(t, err)
		assert.Equal(t, map[string]int{state.Apply.Completed: 1}, counts, "counts ignore the page position and keep the filter")
	})

	t.Run("Create_Get_Update", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_round_trip_db", storage.DatabaseTypeMySQL)
		apply := &storage.Apply{
			ApplyIdentifier: "apply_round_trip",
			LockID:          lock.ID,
			PlanID:          901,
			Database:        lock.DatabaseName,
			DatabaseType:    lock.DatabaseType,
			Repository:      lock.Repository,
			PullRequest:     lock.PullRequest,
			Environment:     "staging",
			Deployment:      "primary",
			Caller:          "cli:testuser",
			InstallationID:  12345,
			Engine:          storage.EngineSpirit,
			State:           state.Apply.Pending,
			Options:         []byte(`{"defer_cutover":true}`),
		}
		// Create owns these timestamps through the schema clock defaults.
		id, err := store.Applies().Create(ctx, apply)
		require.NoError(t, err)
		require.Positive(t, id)

		got, err := store.Applies().Get(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "apply_round_trip", got.ApplyIdentifier)
		assert.Equal(t, lock.ID, got.LockID)
		assert.Equal(t, int64(901), got.PlanID)
		assert.Equal(t, "apply_round_trip_db", got.Database)
		assert.Equal(t, storage.DatabaseTypeMySQL, got.DatabaseType)
		assert.Equal(t, "org/repo", got.Repository)
		assert.Equal(t, 123, got.PullRequest)
		assert.Equal(t, "staging", got.Environment)
		assert.Equal(t, "primary", got.Deployment)
		assert.Equal(t, "cli:testuser", got.Caller)
		assert.Equal(t, int64(12345), got.InstallationID)
		assert.Equal(t, storage.EngineSpirit, got.Engine)
		assert.Equal(t, state.Apply.Pending, got.State)
		assert.JSONEq(t, `{"defer_cutover":true}`, string(got.Options))
		assert.NotZero(t, got.CreatedAt)
		assert.NotZero(t, got.UpdatedAt)

		got.State = state.Apply.Failed
		got.ErrorMessage = "engine failed"
		got.ExternalID = "remote-apply-1"
		got.Options = []byte(`{"defer_cutover":false}`)
		started := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		completed := started.Add(time.Minute)
		got.StartedAt = &started
		got.CompletedAt = &completed
		require.NoError(t, store.Applies().Update(ctx, got))

		updated, err := store.Applies().GetByApplyIdentifier(ctx, got.ApplyIdentifier)
		require.NoError(t, err)
		require.NotNil(t, updated)
		assert.Equal(t, state.Apply.Failed, updated.State)
		assert.Equal(t, "engine failed", updated.ErrorMessage)
		assert.Equal(t, "remote-apply-1", updated.ExternalID)
		assert.JSONEq(t, `{"defer_cutover":false}`, string(updated.Options))
		require.NotNil(t, updated.StartedAt)
		assert.WithinDuration(t, started, *updated.StartedAt, time.Second)
		require.NotNil(t, updated.CompletedAt)
		assert.WithinDuration(t, completed, *updated.CompletedAt, time.Second)

		missing, err := store.Applies().Get(ctx, id+1000)
		require.NoError(t, err)
		assert.Nil(t, missing)
	})

	t.Run("ClaimPredicates", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_claim_predicates_db", storage.DatabaseTypeMySQL)

		taskless := CreateApply(t, store, lock, "apply_taskless", 902)
		claimed, err := store.Applies().ClaimApplyByID(ctx, taskless.ID, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, claimed, "a half-created pending apply is not claimable")

		terminal := CreateApplyWithStateAndEnv(t, store, lock, "apply_terminal", 903, state.Apply.Completed, "production")
		claimed, err = store.Applies().ClaimApplyByID(ctx, terminal.ID, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, claimed, "a terminal apply is not claimable")

		missing, err := store.Applies().ClaimApplyByID(ctx, terminal.ID+1000, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, missing)

		retryable := CreateApplyWithStateAndEnv(t, store, lock, "apply_retryable", 904, state.Apply.FailedRetryable, "production")
		retryable.ErrorMessage = "transient failure"
		require.NoError(t, store.Applies().Update(ctx, retryable))
		claimed, err = store.Applies().ClaimApplyByID(ctx, retryable.ID, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		assert.Equal(t, state.Apply.FailedRetryable, claimed.State)
		assert.Equal(t, 1, claimed.Attempt)
		assert.Empty(t, claimed.ErrorMessage)
		assert.Equal(t, "driver-a", claimed.LeaseOwner)
		assert.NotEmpty(t, claimed.LeaseToken)

		persisted, err := store.Applies().Get(ctx, retryable.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Running, persisted.State)
		assert.Equal(t, 1, persisted.Attempt)
		assert.Empty(t, persisted.ErrorMessage)
		assert.NotNil(t, persisted.LeaseAcquiredAt, "a claim records when the lease was acquired")

		claimed, err = store.Applies().ClaimApplyByID(ctx, retryable.ID, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, claimed, "a fresh heartbeat prevents lease theft")

		_, err = store.Applies().ClaimApplyByID(ctx, retryable.ID, "")
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
	})

	t.Run("RetryableClaim_ExhaustsAttemptBudget", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_attempt_budget_db", storage.DatabaseTypeMySQL)
		retryable := CreateApplyWithStateAndEnv(t, store, lock, "apply_attempt_budget", 908, state.Apply.FailedRetryable, "production")

		// Each recovery cycle charges one attempt: a driver claims the
		// retryable apply, records another retryable failure, and releases
		// the lease back to the pool. The budget bounds how many such cycles
		// may run before the apply stops being claimable.
		for i := 1; i <= storage.MaxRecoveryAttempts; i++ {
			claimed, err := store.Applies().ClaimApplyByID(ctx, retryable.ID, "driver-a")
			require.NoError(t, err)
			require.NotNil(t, claimed)
			require.Equal(t, i, claimed.Attempt)

			failed, err := store.Applies().Get(ctx, retryable.ID)
			require.NoError(t, err)
			require.NotNil(t, failed)
			failed.State = state.Apply.FailedRetryable
			failed.ErrorMessage = "transient failure"
			require.NoError(t, store.Applies().Update(storage.WithApplyLease(ctx, claimed.Lease()), failed))

			released, err := store.Applies().ReleaseClaim(ctx, claimed.Lease())
			require.NoError(t, err)
			require.True(t, released)
		}

		claimed, err := store.Applies().ClaimApplyByID(ctx, retryable.ID, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, claimed, "an exhausted attempt budget stops recovery claims")

		persisted, err := store.Applies().Get(ctx, retryable.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.FailedRetryable, persisted.State)
		assert.Equal(t, storage.MaxRecoveryAttempts, persisted.Attempt)
	})

	// A driver held a running apply and is gone: its lease was handed back and
	// its heartbeat is stale. Marking it retryable hands its next recovery to
	// the retryable claim, which charges an attempt, rather than to the
	// stale-active claim, which charges nothing.
	t.Run("MarkStaleApplyRetryable_RoutesRecoveryThroughTheRetryBudget", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stale_retryable_db", storage.DatabaseTypeMySQL)
		apply := createStaleRunningApply(t, store, lock, "apply_stale_retryable", 9401)

		moved, err := store.Applies().MarkStaleApplyRetryable(ctx, storage.StaleRetryableRequest{
			ApplyID:      apply.ID,
			ErrorMessage: "copy of users failed and may be retried",
		})
		require.NoError(t, err)
		require.True(t, moved, "a stale running apply whose lease the caller observed must move")

		marked, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, marked)
		assert.Equal(t, state.Apply.FailedRetryable, marked.State)
		assert.Equal(t, "copy of users failed and may be retried", marked.ErrorMessage)
		assert.Empty(t, marked.LeaseOwner)
		assert.Empty(t, marked.LeaseToken)
		assert.Nil(t, marked.LeaseAcquiredAt)
		assert.Nil(t, marked.CompletedAt, "a retryable apply is resumable and carries no completion time")
		assert.Equal(t, 0, marked.Attempt, "the transition leaves the attempt for the claim to charge")

		claimed, err := store.Applies().ClaimApplyByID(ctx, apply.ID, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, claimed, "a freshly marked retryable apply is within its recovery window")
		assert.Equal(t, 1, claimed.Attempt, "the retryable claim charges the retry budget")
		persisted, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Running, persisted.State)
		assert.Equal(t, 1, persisted.Attempt)
		assert.Equal(t, claimed.LeaseToken, persisted.LeaseToken)
	})

	// The caller observed the lease a driver held before it was handed back;
	// the stored token no longer matches, so another writer has moved the row
	// on since the caller read it.
	t.Run("MarkStaleApplyRetryable_RefusesAnObservedTokenTheRowNoLongerHolds", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stale_retryable_token_db", storage.DatabaseTypeMySQL)
		apply := createStaleRunningApply(t, store, lock, "apply_stale_retryable_token", 9402)
		require.NotEmpty(t, apply.LeaseToken, "the scenario needs the token the driver held before handing it back")

		moved, err := store.Applies().MarkStaleApplyRetryable(ctx, storage.StaleRetryableRequest{
			ApplyID:         apply.ID,
			ApplyLeaseToken: apply.LeaseToken,
			ErrorMessage:    "stale observation",
		})
		require.NoError(t, err)
		assert.False(t, moved)

		persisted, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Running, persisted.State)
		assert.Empty(t, persisted.ErrorMessage)
	})

	t.Run("MarkStaleApplyRetryable_RefusesAFreshLease", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stale_retryable_fresh_db", storage.DatabaseTypeMySQL)
		apply := CreateClaimedApply(t, store, lock, "apply_stale_retryable_fresh", 9403, "driver-live")

		moved, err := store.Applies().MarkStaleApplyRetryable(ctx, storage.StaleRetryableRequest{
			ApplyID:         apply.ID,
			ApplyLeaseToken: apply.LeaseToken,
			ErrorMessage:    "live drive",
		})
		require.NoError(t, err)
		assert.False(t, moved, "a live driver's lease is never taken out from under it")

		persisted, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Running, persisted.State)
		assert.Equal(t, "driver-live", persisted.LeaseOwner)
		assert.Equal(t, apply.LeaseToken, persisted.LeaseToken)
		assert.Empty(t, persisted.ErrorMessage)
	})

	// Every row here has no lease owner, so only the state guard moves it.
	// These are the states a retry restarts from running: the apply is copying,
	// or staging the change before any rows move.
	t.Run("MarkStaleApplyRetryable_MovesEveryRestartableState", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		for i, applyState := range []string{
			state.Apply.Running,
			state.Apply.RunningDegraded,
			state.Apply.CatchingUp,
			state.Apply.Checksumming,
			state.Apply.PostChecksum,
			state.Apply.Resuming,
			state.Apply.PreparingBranch,
			state.Apply.ApplyingBranchChanges,
			state.Apply.ValidatingBranch,
			state.Apply.CreatingDeployRequest,
			state.Apply.ValidatingDeployRequest,
		} {
			t.Run(applyState, func(t *testing.T) {
				lock := CreateLock(t, store, "apply_stale_restartable_"+applyState+"_db", storage.DatabaseTypeMySQL)
				apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_stale_restartable_"+applyState, int64(9430+i), applyState, "production")

				moved, err := store.Applies().MarkStaleApplyRetryable(ctx, storage.StaleRetryableRequest{
					ApplyID:      apply.ID,
					ErrorMessage: "driver gone during the copy",
				})
				require.NoError(t, err)
				assert.True(t, moved)

				persisted, err := store.Applies().Get(ctx, apply.ID)
				require.NoError(t, err)
				require.NotNil(t, persisted)
				assert.Equal(t, state.Apply.FailedRetryable, persisted.State)
				assert.Equal(t, "driver gone during the copy", persisted.ErrorMessage)
			})
		}
	})

	// Every row here has no lease owner, so only the state guard keeps it
	// where it is. Resting and terminal applies are never reopened; an apply
	// waiting for a deploy, at or past its cutover (recovering reattaches to a
	// cutover checkpoint), or in its revert window has work behind it that a
	// retry's running would misdescribe, so it is left to the stale-active
	// claim.
	t.Run("MarkStaleApplyRetryable_NeverMovesAnApplyOutsideTheRestartableStates", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		for i, applyState := range []string{
			state.Apply.Pending,
			state.Apply.FailedRetryable,
			state.Apply.Stopped,
			state.Apply.Paused,
			state.Apply.Completed,
			state.Apply.Failed,
			state.Apply.Cancelled,
			state.Apply.WaitingForDeploy,
			state.Apply.WaitingForCutover,
			state.Apply.Recovering,
			state.Apply.CuttingOver,
			state.Apply.RevertWindow,
			state.Apply.Reverting,
			state.Apply.SkippingRevert,
		} {
			t.Run(applyState, func(t *testing.T) {
				lock := CreateLock(t, store, "apply_stale_retryable_"+applyState+"_db", storage.DatabaseTypeMySQL)
				apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_stale_retryable_"+applyState, int64(9410+i), applyState, "production")

				moved, err := store.Applies().MarkStaleApplyRetryable(ctx, storage.StaleRetryableRequest{
					ApplyID:      apply.ID,
					ErrorMessage: "late settlement",
				})
				require.NoError(t, err)
				assert.False(t, moved)

				persisted, err := store.Applies().Get(ctx, apply.ID)
				require.NoError(t, err)
				require.NotNil(t, persisted)
				assert.Equal(t, applyState, persisted.State)
				assert.Empty(t, persisted.ErrorMessage)
			})
		}
	})

	// The task belongs to an operation whose driver is gone, so the operation
	// rests failed_retryable alongside its apply, and its redispatch charges
	// the apply's retry budget.
	t.Run("MarkStaleApplyRetryable_MovesTheOperationWithTheApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stale_retryable_op_db", storage.DatabaseTypeMySQL)
		apply, op := createStaleRunningApplyWithOperation(t, store, lock, "apply_stale_retryable_op", 9420)

		moved, err := store.Applies().MarkStaleApplyRetryable(ctx, storage.StaleRetryableRequest{
			ApplyID:      apply.ID,
			OperationID:  op.ID,
			ErrorMessage: "copy of orders failed and may be retried",
		})
		require.NoError(t, err)
		require.True(t, moved)

		markedOp, err := store.ApplyOperations().Get(ctx, op.ID)
		require.NoError(t, err)
		require.NotNil(t, markedOp)
		assert.Equal(t, state.ApplyOperation.FailedRetryable, markedOp.State)
		assert.Equal(t, "copy of orders failed and may be retried", markedOp.ErrorMessage)
		assert.Empty(t, markedOp.LeaseOwner)
		assert.Empty(t, markedOp.LeaseToken)
		assert.Nil(t, markedOp.LeaseAcquiredAt)
		assert.Nil(t, markedOp.CompletedAt)
		marked, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, marked)
		assert.Equal(t, state.Apply.FailedRetryable, marked.State)
		assert.Equal(t, "copy of orders failed and may be retried", marked.ErrorMessage)

		redispatched, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, redispatched, "a retryable operation under a parent with budget left is claimable")
		assert.Equal(t, op.ID, redispatched.ID)
		charged, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, charged)
		assert.Equal(t, 1, charged.Attempt, "the redispatch charges the parent's retry budget")
	})

	// Marking a stale apply retryable records why. An over-long reason is
	// stored cut to fit, on the apply and on its operation alike, so the move
	// lands instead of being refused.
	t.Run("MarkStaleApplyRetryable_StoresAnOverLongReasonCutToFit", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stale_retryable_long_db", storage.DatabaseTypeMySQL)
		apply, op := createStaleRunningApplyWithOperation(t, store, lock, "apply_stale_retryable_long", 9425)

		moved, err := store.Applies().MarkStaleApplyRetryable(ctx, storage.StaleRetryableRequest{
			ApplyID:      apply.ID,
			OperationID:  op.ID,
			ErrorMessage: overLongFailureMessage,
		})
		require.NoError(t, err)
		require.True(t, moved, "a stale apply marked retryable with a long reason moves")

		marked, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, marked)
		assert.Equal(t, state.Apply.FailedRetryable, marked.State)
		assertStoredMessage(t, overLongFailureMessageStored, marked.ErrorMessage, "the apply's reason is cut")
		markedOp, err := store.ApplyOperations().Get(ctx, op.ID)
		require.NoError(t, err)
		require.NotNil(t, markedOp)
		assert.Equal(t, state.ApplyOperation.FailedRetryable, markedOp.State)
		assertStoredMessage(t, overLongFailureMessageStored, markedOp.ErrorMessage, "the operation's reason is cut")
	})

	// An apply created already carrying a failure, and the projection that
	// derives the parent's state from its operations, store an over-long
	// failure cut to fit rather than refusing the row.
	t.Run("FailureMessage_PastColumnWidth_OnCreateAndDerivedState_IsCutToFit", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_long_failure_create_db", storage.DatabaseTypeMySQL)
		newFailedApply := func(identifier string, planID int64) *storage.Apply {
			return &storage.Apply{
				ApplyIdentifier: identifier,
				LockID:          lock.ID,
				PlanID:          planID,
				Database:        lock.DatabaseName,
				DatabaseType:    lock.DatabaseType,
				Environment:     "staging",
				Engine:          storage.EngineForType(lock.DatabaseType),
				State:           state.Apply.Failed,
				ErrorMessage:    overLongFailureMessage,
			}
		}

		created := newFailedApply("apply_long_failure_create", 9430)
		createdID, err := store.Applies().Create(ctx, created)
		require.NoError(t, err, "an apply created with a long failure message is stored")
		got, err := store.Applies().Get(ctx, createdID)
		require.NoError(t, err)
		require.NotNil(t, got)
		assertStoredMessage(t, overLongFailureMessageStored, got.ErrorMessage, "the create cuts the message")

		withTasks := newFailedApply("apply_long_failure_create_tasks", 9431)
		withTasksID, err := store.Applies().CreateWithTasks(ctx, withTasks, []*storage.Task{newTask(withTasks, "task_long_failure_create_tasks", "users", time.Now())})
		require.NoError(t, err, "an apply created with its tasks and a long failure message is stored")
		got, err = store.Applies().Get(ctx, withTasksID)
		require.NoError(t, err)
		require.NotNil(t, got)
		assertStoredMessage(t, overLongFailureMessageStored, got.ErrorMessage, "the create with tasks cuts the message")

		derived := CreateApplyWithStateAndEnv(t, store, lock, "apply_long_failure_derived", 9432, state.Apply.Running, "staging")
		swapped, err := store.Applies().UpdateDerivedState(ctx, derived.ID, derived.State, state.Apply.Failed, overLongFailureMessage, nil, nil)
		require.NoError(t, err, "a derived failure with a long message is stored")
		require.True(t, swapped)
		got, err = store.Applies().Get(ctx, derived.ID)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, state.Apply.Failed, got.State)
		assertStoredMessage(t, overLongFailureMessageStored, got.ErrorMessage, "the derived state cuts the message")
	})

	t.Run("MarkStaleApplyRetryable_LeavesBothRowsWhenTheOperationTokenMoved", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stale_retryable_op_token_db", storage.DatabaseTypeMySQL)
		apply, op := createStaleRunningApplyWithOperation(t, store, lock, "apply_stale_retryable_op_token", 9421)
		require.NotEmpty(t, op.LeaseToken, "the scenario needs the token the driver held before handing it back")

		moved, err := store.Applies().MarkStaleApplyRetryable(ctx, storage.StaleRetryableRequest{
			ApplyID:             apply.ID,
			OperationID:         op.ID,
			OperationLeaseToken: op.LeaseToken,
			ErrorMessage:        "stale observation",
		})
		require.NoError(t, err)
		assert.False(t, moved)

		persistedOp, err := store.ApplyOperations().Get(ctx, op.ID)
		require.NoError(t, err)
		require.NotNil(t, persistedOp)
		assert.Equal(t, state.ApplyOperation.Running, persistedOp.State)
		assert.Empty(t, persistedOp.ErrorMessage)
		persisted, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Running, persisted.State, "the apply moves only together with its operation")
		assert.Empty(t, persisted.ErrorMessage)
	})

	// Each cycle is a driver that dies without recording its failure, so the
	// apply is found stale and marked retryable. The budget bounds the cycles:
	// once it is spent the apply is no longer claimed, and expiry fails it.
	t.Run("MarkStaleApplyRetryable_RetriesEndWhenTheBudgetIsSpent", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stale_retryable_budget_db", storage.DatabaseTypeMySQL)
		apply := createStaleRunningApply(t, store, lock, "apply_stale_retryable_budget", 9430)
		markStale := func() {
			t.Helper()
			moved, err := store.Applies().MarkStaleApplyRetryable(ctx, storage.StaleRetryableRequest{
				ApplyID:      apply.ID,
				ErrorMessage: "copy of users failed and may be retried",
			})
			require.NoError(t, err)
			require.True(t, moved)
		}

		for i := 1; i <= storage.MaxRecoveryAttempts; i++ {
			markStale()
			claimed, err := store.Applies().ClaimApplyByID(ctx, apply.ID, "driver-a")
			require.NoError(t, err)
			require.NotNil(t, claimed)
			require.Equal(t, i, claimed.Attempt)
			released, err := store.Applies().ReleaseClaim(ctx, claimed.Lease())
			require.NoError(t, err)
			require.True(t, released)
		}

		markStale()
		claimed, err := store.Applies().ClaimApplyByID(ctx, apply.ID, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, claimed, "a spent retry budget stops recovery claims")

		expired, err := store.Applies().ExpireRetryable(ctx, endedOperationStopTypes, 10)
		require.NoError(t, err)
		require.Len(t, expired, 1)
		assert.Equal(t, apply.ID, expired[0].Apply.ID)
		assert.Equal(t, storage.RetryableExpirationAttemptBudget, expired[0].Reason)
		persisted, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Failed, persisted.State)
		assert.Equal(t, storage.MaxRecoveryAttempts, persisted.Attempt)
	})

	t.Run("LeaseRotation_And_Staleness", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_lease_rotation_db", storage.DatabaseTypeMySQL)
		first := CreateClaimedApply(t, store, lock, "apply_lease_rotation", 905, "driver-a")

		released, err := store.Applies().ReleaseClaim(ctx, first.Lease())
		require.NoError(t, err)
		require.True(t, released)

		stale, err := store.Applies().Get(ctx, first.ID)
		require.NoError(t, err)
		require.NotNil(t, stale)
		assert.False(t, stale.HasFreshLease(time.Now()), "release clears the lease owner")
		assert.True(t, stale.UpdatedAt.Before(time.Now().Add(-storage.ApplyLeaseStaleAfter)), "release backdates the heartbeat beyond ApplyLeaseStaleAfter")
		assert.Empty(t, stale.LeaseToken)
		assert.Nil(t, stale.LeaseAcquiredAt)
		assert.Equal(t, state.Apply.Running, stale.State)

		second, err := store.Applies().ClaimApplyByID(ctx, first.ID, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, second)
		assert.Equal(t, "driver-b", second.LeaseOwner)
		assert.NotEmpty(t, second.LeaseToken)
		assert.NotEqual(t, first.LeaseToken, second.LeaseToken)
		persisted, err := store.Applies().Get(ctx, first.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.True(t, persisted.HasFreshLease(time.Now()))

		released, err = store.Applies().ReleaseClaim(ctx, first.Lease())
		require.NoError(t, err)
		assert.False(t, released, "a stale token cannot release the rotated lease")
		persisted, err = store.Applies().Get(ctx, first.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, "driver-b", persisted.LeaseOwner)
		assert.Equal(t, second.LeaseToken, persisted.LeaseToken)
		third, err := store.Applies().ClaimApplyByID(ctx, first.ID, "driver-c")
		require.NoError(t, err)
		assert.Nil(t, third, "a mismatched release leaves the current lease fresh")
	})

	// Every write a general update can make over a finished apply, across the
	// whole state registry: the write is refused exactly when it would reopen
	// the apply or rewrite its settled outcome, and every other write lands. An
	// active state reopens any terminal row; stopped reopens a settled one,
	// because a stopped apply can be claimed to resume. A settled outcome keeps
	// its state, so only a same-state refresh lands over it. Cancelling a
	// stopped apply is neither.
	t.Run("Update_NeverReopensFinishedApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_reopen_matrix_db", storage.DatabaseTypeMySQL)

		reopens := func(current, next string) bool {
			if !state.IsTerminalApplyState(next) {
				return true
			}
			return state.IsState(next, state.Apply.Stopped) && state.IsState(current, state.SettledApplyStates...)
		}
		rewritesOutcome := func(current, next string) bool {
			return state.IsState(current, state.SettledApplyStates...) &&
				state.IsState(next, state.SettledApplyStates...) &&
				!state.IsState(current, next)
		}

		planID := int64(9100)
		for _, current := range registeredApplyStates(t) {
			if !state.IsTerminalApplyState(current) {
				continue
			}
			for _, next := range registeredApplyStates(t) {
				t.Run(current+"_to_"+next, func(t *testing.T) {
					planID++
					apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_reopen_"+current+"_"+next, planID, current, "staging")

					apply.State = next
					err := store.Applies().Update(ctx, apply)

					persisted, getErr := store.Applies().Get(ctx, apply.ID)
					require.NoError(t, getErr)
					require.NotNil(t, persisted)
					switch {
					case reopens(current, next):
						require.ErrorIsf(t, err, storage.ErrApplyReopenRefused, "writing %s over a %s apply reopens it", next, current)
						assert.Equal(t, current, persisted.State, "a refused write leaves the stored verdict in place")
					case rewritesOutcome(current, next):
						require.ErrorIsf(t, err, storage.ErrApplyOutcomeSettled, "writing %s over a %s apply rewrites its outcome", next, current)
						assert.Equal(t, current, persisted.State, "a refused write leaves the stored verdict in place")
					default:
						require.NoErrorf(t, err, "writing %s over a %s apply leaves it finished", next, current)
						assert.Equal(t, next, persisted.State)
					}
				})
			}
		}
	})

	// A caller copies an apply while it runs; another writer completes it; the
	// caller then writes its copy back. Whatever the copy says, the completed
	// verdict stands: a running copy would hand the apply to a driver, a
	// stopped copy would make it startable, and a cancelled or failed copy
	// would record an outcome the database never had.
	t.Run("Update_RefusesStaleCopyOfFinishedApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stale_copy_db", storage.DatabaseTypeMySQL)

		for _, tc := range []struct {
			staleState string
			wantErr    error
		}{
			{staleState: state.Apply.Running, wantErr: storage.ErrApplyReopenRefused},
			{staleState: state.Apply.Stopped, wantErr: storage.ErrApplyReopenRefused},
			{staleState: state.Apply.Cancelled, wantErr: storage.ErrApplyOutcomeSettled},
			{staleState: state.Apply.Failed, wantErr: storage.ErrApplyOutcomeSettled},
		} {
			t.Run(tc.staleState, func(t *testing.T) {
				apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_stale_copy_"+tc.staleState, 9001, state.Apply.Running, "staging")
				staleCopy := *apply

				finishedAt := time.Now()
				apply.State = state.Apply.Completed
				apply.CompletedAt = &finishedAt
				require.NoError(t, store.Applies().Update(ctx, apply))

				staleCopy.State = tc.staleState
				staleCopy.CompletedAt = nil
				staleCopy.ErrorMessage = "stale writer"
				require.ErrorIs(t, store.Applies().Update(ctx, &staleCopy), tc.wantErr)

				persisted, err := store.Applies().Get(ctx, apply.ID)
				require.NoError(t, err)
				require.NotNil(t, persisted)
				assert.Equal(t, state.Apply.Completed, persisted.State)
				assert.NotNil(t, persisted.CompletedAt, "the finished apply keeps its completion time")
				assert.Empty(t, persisted.ErrorMessage, "a refused write lands none of its fields")
			})
		}
	})

	// A caller that writes a state in non-canonical form still gets it stored
	// canonically, so the finished-apply guard, which compares the stored
	// column against the canonical states, holds on every dialect. A completed
	// apply written as COMPLETED must still refuse a later cancelled write.
	t.Run("Update_StoresCanonicalStateSoTheGuardHolds", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_canonical_state_db", storage.DatabaseTypeMySQL)

		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_canonical_state", 9002, "RUNNING", "staging")
		created, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, created)
		assert.Equal(t, state.Apply.Running, created.State, "create stores the canonical state")
		staleCopy := *created

		finishedAt := time.Now()
		created.State = "COMPLETED"
		created.CompletedAt = &finishedAt
		require.NoError(t, store.Applies().Update(ctx, created))

		persisted, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Completed, persisted.State, "update stores the canonical state")

		staleCopy.State = state.Apply.Cancelled
		staleCopy.ErrorMessage = "late cancel"
		require.ErrorIs(t, store.Applies().Update(ctx, &staleCopy), storage.ErrApplyOutcomeSettled)

		persisted, err = store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Completed, persisted.State, "the completed outcome stands")
	})

	// A stopped apply goes active again only through the start claim. A caller
	// that writes running over it without one is refused and the apply stays
	// stopped. Once an operator's start request is claimed, the claim moves the
	// apply to resuming and the driver's running write lands.
	t.Run("Update_ResumesStoppedApplyOnlyThroughStartClaim", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stopped_resume_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithTask(t, store, lock, "apply_stopped_resume", 9004)
		apply.State = state.Apply.Stopped
		require.NoError(t, store.Applies().Update(ctx, apply))

		apply.State = state.Apply.Running
		require.ErrorIs(t, store.Applies().Update(ctx, apply), storage.ErrApplyReopenRefused,
			"running over a stopped apply without the start claim reopens it")
		stillStopped, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, stillStopped)
		assert.Equal(t, state.Apply.Stopped, stillStopped.State)

		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   apply.ID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)
		claimed, err := store.Applies().ClaimApplyByID(ctx, apply.ID, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed, "a stopped apply with a pending start request is claimable")
		resuming, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, resuming)
		assert.Equal(t, state.Apply.Resuming, resuming.State, "the start claim moves the apply out of stopped")

		claimed.State = state.Apply.Running
		require.NoError(t, store.Applies().Update(storage.WithApplyLease(ctx, claimed.Lease()), claimed))
		resumed, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, resumed)
		assert.Equal(t, state.Apply.Running, resumed.State)
	})

	// Stopping is not a reopen: stop lands on a running apply, and a stopped
	// apply can be rewritten as stopped, for example to record an error.
	t.Run("Update_StopsActiveApplyAndRefreshesStopped", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_stop_write_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_stop_write", 9002, state.Apply.Running, "staging")

		apply.State = state.Apply.Stopped
		require.NoError(t, store.Applies().Update(ctx, apply))
		apply.ErrorMessage = "stopped by operator"
		require.NoError(t, store.Applies().Update(ctx, apply))

		persisted, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Stopped, persisted.State)
		assert.Equal(t, "stopped by operator", persisted.ErrorMessage)
	})

	// A driver that lost its lease and writes over a finished apply is told it
	// lost the lease, the cause it has to act on, not that the write would
	// have reopened an apply it no longer owns.
	t.Run("Update_LostLeaseOutranksReopenRefusal", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_lease_reopen_db", storage.DatabaseTypeMySQL)
		claimed := CreateClaimedApply(t, store, lock, "apply_lease_reopen", 9003, "driver-a")

		ownedCtx := storage.WithApplyLease(ctx, claimed.Lease())
		claimed.State = state.Apply.Completed
		require.NoError(t, store.Applies().Update(ownedCtx, claimed))

		staleCtx := storage.WithApplyLease(ctx, storage.ApplyLease{ApplyID: claimed.ID, Owner: "old-driver", Token: "stale-token"})
		claimed.State = state.Apply.Running
		require.ErrorIs(t, store.Applies().Update(staleCtx, claimed), storage.ErrApplyLeaseLost)
		claimed.State = state.Apply.Cancelled
		require.ErrorIs(t, store.Applies().Update(staleCtx, claimed), storage.ErrApplyLeaseLost,
			"a lost lease also outranks the refusal to rewrite a settled outcome")
	})

	t.Run("LeaseGuardsWrites", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_lease_guard_db", storage.DatabaseTypeMySQL)
		claimed := CreateClaimedApply(t, store, lock, "apply_lease_guard", 906, "driver-a")
		task, err := store.Tasks().Get(ctx, "task_apply_lease_guard")
		require.NoError(t, err)
		require.NotNil(t, task)

		staleCtx := storage.WithApplyLease(ctx, storage.ApplyLease{ApplyID: claimed.ID, Owner: "old-driver", Token: "stale-token"})
		claimed.State = state.Apply.Failed
		claimed.ErrorMessage = "stale failure"
		require.ErrorIs(t, store.Applies().Update(staleCtx, claimed), storage.ErrApplyLeaseLost)
		require.ErrorIs(t, store.Applies().Heartbeat(staleCtx, claimed.ID), storage.ErrApplyLeaseLost)
		task.State = state.Task.Completed
		require.ErrorIs(t, store.Tasks().Update(staleCtx, task), storage.ErrApplyLeaseLost)
		require.ErrorIs(t, store.ApplyLogs().Append(staleCtx, &storage.ApplyLog{
			ApplyID: claimed.ID, Level: storage.LogLevelInfo, EventType: storage.LogEventStateTransition,
			Source: storage.LogSourceSchemaBot, Message: "stale driver log",
		}), storage.ErrApplyLeaseLost)

		persisted, err := store.Applies().Get(ctx, claimed.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Running, persisted.State)
		assert.Empty(t, persisted.ErrorMessage)
		persistedTask, err := store.Tasks().Get(ctx, task.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, persistedTask)
		assert.Equal(t, state.Task.Pending, persistedTask.State)
		logs, err := store.ApplyLogs().GetByApply(ctx, claimed.ID)
		require.NoError(t, err)
		assert.Empty(t, logs)

		ownedCtx := storage.WithApplyLease(ctx, claimed.Lease())
		claimed.State = state.Apply.Completed
		claimed.ErrorMessage = ""
		require.NoError(t, store.Applies().Update(ownedCtx, claimed))
		require.NoError(t, store.Applies().Heartbeat(ownedCtx, claimed.ID))
		task.State = state.Task.Completed
		require.NoError(t, store.Tasks().Update(ownedCtx, task))
		require.NoError(t, store.ApplyLogs().Append(ownedCtx, &storage.ApplyLog{
			ApplyID: claimed.ID, Level: storage.LogLevelInfo, EventType: storage.LogEventStateTransition,
			Source: storage.LogSourceSchemaBot, Message: "owned driver log",
		}))

		persisted, err = store.Applies().Get(ctx, claimed.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Completed, persisted.State)
	})

	// A drive's failure write records the outcome under the lease it holds and
	// leaves that lease on the row: the lease is released by the claim cycle,
	// not by the write. A driver that gets no reply to its write re-reads the
	// row and recognizes its own failure by the message and the lease token it
	// wrote under, so a terminal write that cleared or rotated the token would
	// make every such write look like someone else's.
	t.Run("Update_FailedWriteKeepsTheLeaseItWasMadeUnder", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_failed_write_lease_db", storage.DatabaseTypeMySQL)
		claimed := CreateClaimedApply(t, store, lock, "apply_failed_write_lease", 907, "driver-a")
		require.NotEmpty(t, claimed.LeaseToken)

		failed := *claimed
		failed.State = state.Apply.Failed
		failed.ErrorMessage = "engine lost its connection to the target"
		now := time.Now()
		failed.CompletedAt = &now
		require.NoError(t, store.Applies().Update(storage.WithApplyLease(ctx, claimed.Lease()), &failed))

		persisted, err := store.Applies().Get(ctx, claimed.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Failed, persisted.State)
		assert.Equal(t, "engine lost its connection to the target", persisted.ErrorMessage)
		assert.Equal(t, claimed.LeaseToken, persisted.LeaseToken, "the failed row still carries the token the write was made under")
		assert.Equal(t, "driver-a", persisted.LeaseOwner)
	})

	// A stopped apply whose unfinished work another apply took over must never be
	// started again: its statements would replay against a target where that work
	// already happened. The takeover is recorded on the apply that handed off, and
	// the refusal survives the successor settling — at which point the target is
	// clear again and nothing else distinguishes this apply from one that merely
	// stopped. The operator learns why from the failed start request.
	t.Run("SupersededMarker_RefusesStoppedStart", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_superseded_db", storage.DatabaseTypeMySQL)
		holder := CreateApplyWithStateAndEnv(t, store, lock, "apply_superseded_holder", 909, state.Apply.Stopped, "staging")
		successor := CreateApplyWithStateAndEnv(t, store, lock, "apply_superseded_successor", 910, state.Apply.Completed, "staging")

		beforeMark, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, beforeMark)
		assert.Empty(t, beforeMark.SupersededBy, "an apply starts with nothing having taken its work over")

		require.NoError(t, store.Applies().MarkSuperseded(ctx, holder.ID, successor.ApplyIdentifier))
		marked, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, marked)
		assert.Equal(t, successor.ApplyIdentifier, marked.SupersededBy)
		assert.Equal(t, state.Apply.Stopped, marked.State, "the handoff does not change the apply's own state")

		// Recording the same handoff again is the same fact, so a redelivery is
		// not an error. A different successor is an ambiguous takeover and must
		// not overwrite the marker.
		require.NoError(t, store.Applies().MarkSuperseded(ctx, holder.ID, successor.ApplyIdentifier))
		require.ErrorIs(t, store.Applies().MarkSuperseded(ctx, holder.ID, "apply_other_successor"), storage.ErrApplyAlreadySuperseded)
		require.Error(t, store.Applies().MarkSuperseded(ctx, holder.ID, ""))
		stillMarked, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, stillMarked)
		assert.Equal(t, successor.ApplyIdentifier, stillMarked.SupersededBy)

		// A marker that names nothing helps no operator: a row that does not
		// exist is an error, and an apply cannot take over its own work — the
		// marker is never cleared, so a self-referential handoff would refuse
		// the apply forever while pointing back at itself.
		require.ErrorIs(t, store.Applies().MarkSuperseded(ctx, holder.ID+100000, successor.ApplyIdentifier), storage.ErrApplyNotFound)
		require.Error(t, store.Applies().MarkSuperseded(ctx, successor.ID, successor.ApplyIdentifier))
		unmarked, err := store.Applies().Get(ctx, successor.ID)
		require.NoError(t, err)
		require.NotNil(t, unmarked)
		assert.Empty(t, unmarked.SupersededBy, "a rejected self-referential handoff writes nothing")

		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   holder.ID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		claimed, err := store.Applies().ClaimApplyByID(ctx, holder.ID, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, claimed, "an apply whose work was taken over must not be claimed for a start")

		refused, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, refused)
		assert.Equal(t, state.Apply.Stopped, refused.State, "the refused claim leaves the apply stopped")

		stillPending, err := store.ControlRequests().GetPending(ctx, holder.ID, storage.ControlOperationStart)
		require.NoError(t, err)
		assert.Nil(t, stillPending, "the refusal resolves the start request instead of stranding it pending")

		settled, err := store.ControlRequests().GetByOperation(ctx, holder.ID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, settled)
		assert.Equal(t, storage.ControlRequestFailed, settled.Status)
		assert.Contains(t, settled.ErrorMessage, successor.ApplyIdentifier,
			"the failed start request names the apply that took the work over")
	})

	// A dispatch that takes over a stopped apply's work names that apply when it
	// creates its successor, and the marker lands in the same transaction as the
	// successor's rows. Once the create commits, a start on the stopped apply is
	// refused with the successor named, with no later write left to fail.
	t.Run("SupersededMarker_CommittedWithTheCreate", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_superseded_create_db", storage.DatabaseTypeMySQL)
		holder := CreateApplyWithStateAndEnv(t, store, lock, "apply_create_marker_holder", 920, state.Apply.Stopped, "staging")

		successor, err := createApplyTakingOver(t, store, lock, "apply_create_marker_successor", 921, holder.ID)
		require.NoError(t, err)

		marked, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, marked)
		assert.Equal(t, successor.ApplyIdentifier, marked.SupersededBy, "the create stamped the stopped apply with its successor")
		assert.Equal(t, state.Apply.Stopped, marked.State, "the handoff does not change the stopped apply's own state")

		created, err := store.Applies().Get(ctx, successor.ID)
		require.NoError(t, err)
		require.NotNil(t, created)
		assert.Empty(t, created.SupersededBy, "the successor's own row carries no marker")

		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   holder.ID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		claimed, err := store.Applies().ClaimApplyByID(ctx, holder.ID, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, claimed, "a stopped apply whose work the create took over must not be claimed for a start")

		settled, err := store.ControlRequests().GetByOperation(ctx, holder.ID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, settled)
		assert.Equal(t, storage.ControlRequestFailed, settled.Status)
		assert.Contains(t, settled.ErrorMessage, "superseded by "+successor.ApplyIdentifier,
			"the start is refused because of the marker, naming the successor")
	})

	// A handoff that cannot be recorded fails the create, so there is never a
	// successor running over a stopped apply that nothing refuses to start. The
	// failed create leaves no marker on any holder it named and no successor row,
	// and the same dispatch retried with a holder it can record commits both.
	t.Run("SupersededMarker_FailedCreateLeavesNoMark", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_superseded_rollback_db", storage.DatabaseTypeMySQL)
		holder := CreateApplyWithStateAndEnv(t, store, lock, "apply_rollback_marker_holder", 922, state.Apply.Stopped, "staging")

		_, err := createApplyTakingOver(t, store, lock, "apply_rollback_marker_successor", 923, holder.ID, holder.ID+100000)
		require.ErrorIs(t, err, storage.ErrApplyNotFound, "a holder the create cannot stamp fails the create")

		untouched, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, untouched)
		assert.Empty(t, untouched.SupersededBy, "the holder stamped before the failure is rolled back with the create")

		missing, err := store.Applies().GetByApplyIdentifier(ctx, "apply_rollback_marker_successor")
		require.NoError(t, err)
		assert.Nil(t, missing, "the failed create leaves no successor row")

		successor, err := createApplyTakingOver(t, store, lock, "apply_rollback_marker_successor", 923, holder.ID)
		require.NoError(t, err, "the retried create commits once every holder can be recorded")
		retried, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, retried)
		assert.Equal(t, successor.ApplyIdentifier, retried.SupersededBy)
	})

	// The first successor of a stopped apply owns its marker. A later create that
	// names the same holder commits without reassigning it, since the stopped
	// apply is refused either way and overwriting would resolve an ambiguous
	// takeover.
	t.Run("SupersededMarker_CreateLeavesAnEarlierSuccessorsMarker", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_superseded_earlier_db", storage.DatabaseTypeMySQL)
		holder := CreateApplyWithStateAndEnv(t, store, lock, "apply_earlier_marker_holder", 924, state.Apply.Stopped, "staging")
		require.NoError(t, store.Applies().MarkSuperseded(ctx, holder.ID, "apply_earlier_successor"))

		successor, err := createApplyTakingOver(t, store, lock, "apply_later_marker_successor", 925, holder.ID)
		require.NoError(t, err, "a holder an earlier successor already stamped does not fail the create")
		require.NotZero(t, successor.ID)

		stored, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "apply_earlier_successor", stored.SupersededBy, "the first successor keeps the marker")
	})

	// A dispatch that attaches its operation to an existing apply and takes over a
	// stopped apply's work names that apply on the attach, and the marker lands in
	// the same transaction as the attached operation. Once the attach commits, a
	// start on the stopped apply is refused with the apply it was attached to
	// named, with no later write left to fail.
	t.Run("SupersededMarker_CommittedWithTheAttach", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_superseded_attach_db", storage.DatabaseTypeMySQL)
		holder := CreateApplyWithStateAndEnv(t, store, lock, "apply_attach_marker_holder", 940, state.Apply.Stopped, "staging")
		successor, err := createApplyTakingOver(t, store, lock, "apply_attach_marker_successor", 941)
		require.NoError(t, err)

		require.NoError(t, attachOperationTakingOver(t, store, successor, "attached_marker_operation", holder.ID))

		marked, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, marked)
		assert.Equal(t, successor.ApplyIdentifier, marked.SupersededBy, "the attach stamped the stopped apply with the apply it attached to")
		assert.Equal(t, state.Apply.Stopped, marked.State, "the handoff does not change the stopped apply's own state")

		attachedTo, err := store.Applies().Get(ctx, successor.ID)
		require.NoError(t, err)
		require.NotNil(t, attachedTo)
		assert.Empty(t, attachedTo.SupersededBy, "the apply the operation attached to carries no marker of its own")
		ops, err := store.ApplyOperations().ListByApply(ctx, successor.ID)
		require.NoError(t, err)
		assert.Len(t, ops, 2, "the operation attached beside the apply's first")

		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   holder.ID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		claimed, err := store.Applies().ClaimApplyByID(ctx, holder.ID, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, claimed, "a stopped apply whose work the attach took over must not be claimed for a start")

		settled, err := store.ControlRequests().GetByOperation(ctx, holder.ID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, settled)
		assert.Equal(t, storage.ControlRequestFailed, settled.Status)
		assert.Contains(t, settled.ErrorMessage, "superseded by "+successor.ApplyIdentifier,
			"the start is refused because of the marker, naming the apply the operation attached to")
	})

	// A handoff that cannot be recorded fails the attach, so an operation never
	// runs beside a stopped apply that nothing refuses to start. The failed
	// attach leaves no marker on any holder it named and no operation row, and the
	// same dispatch retried with a holder it can record commits both.
	t.Run("SupersededMarker_FailedAttachLeavesNoMark", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_superseded_attach_rollback_db", storage.DatabaseTypeMySQL)
		holder := CreateApplyWithStateAndEnv(t, store, lock, "apply_attach_rollback_holder", 942, state.Apply.Stopped, "staging")
		successor, err := createApplyTakingOver(t, store, lock, "apply_attach_rollback_successor", 943)
		require.NoError(t, err)

		err = attachOperationTakingOver(t, store, successor, "attached_rollback_operation", holder.ID, holder.ID+100000)
		require.ErrorIs(t, err, storage.ErrApplyNotFound, "a holder the attach cannot stamp fails the attach")
		err = attachOperationTakingOver(t, store, successor, "attached_rollback_operation", successor.ID)
		require.Error(t, err, "an apply cannot take over its own work")

		untouched, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, untouched)
		assert.Empty(t, untouched.SupersededBy, "the holder stamped before the failure is rolled back with the attach")
		unmarked, err := store.Applies().Get(ctx, successor.ID)
		require.NoError(t, err)
		require.NotNil(t, unmarked)
		assert.Empty(t, unmarked.SupersededBy, "a refused self-handoff stamps nothing")
		ops, err := store.ApplyOperations().ListByApply(ctx, successor.ID)
		require.NoError(t, err)
		assert.Len(t, ops, 1, "the failed attaches leave no operation row")

		require.NoError(t, attachOperationTakingOver(t, store, successor, "attached_rollback_operation", holder.ID),
			"the retried attach commits once every holder can be recorded")
		retried, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, retried)
		assert.Equal(t, successor.ApplyIdentifier, retried.SupersededBy)
		ops, err = store.ApplyOperations().ListByApply(ctx, successor.ID)
		require.NoError(t, err)
		assert.Len(t, ops, 2)
	})

	// The first successor of a stopped apply owns its marker. A later attach that
	// names the same holder commits without reassigning it, since the stopped
	// apply is refused either way and overwriting would resolve an ambiguous
	// takeover.
	t.Run("SupersededMarker_AttachLeavesAnEarlierSuccessorsMarker", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_superseded_attach_earlier_db", storage.DatabaseTypeMySQL)
		holder := CreateApplyWithStateAndEnv(t, store, lock, "apply_attach_earlier_holder", 944, state.Apply.Stopped, "staging")
		require.NoError(t, store.Applies().MarkSuperseded(ctx, holder.ID, "apply_attach_earlier_successor"))
		successor, err := createApplyTakingOver(t, store, lock, "apply_attach_later_successor", 945)
		require.NoError(t, err)

		require.NoError(t, attachOperationTakingOver(t, store, successor, "attached_earlier_operation", holder.ID),
			"a holder an earlier successor already stamped does not fail the attach")

		stored, err := store.Applies().Get(ctx, holder.ID)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "apply_attach_earlier_successor", stored.SupersededBy, "the first successor keeps the marker")
	})

	// Automatic retry is the one start surface with no operator request behind
	// it: a fresh failed_retryable apply within budget is claimed and re-driven
	// on the next poll, with nobody in the loop. Once another apply has taken
	// over its unfinished work, that retry would replay statements against a
	// target where the work already happened, so a superseded apply must never
	// be selected for recovery — it stays failed_retryable for an operator to
	// reconcile.
	t.Run("SupersededMarker_ExcludesRetryableRecovery", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_superseded_retry_db", storage.DatabaseTypeMySQL)
		// One target holds one active apply, so the unmarked baseline and the
		// marked apply live in sibling environments; the retry claim arm keys on
		// the row alone, not the target.
		retryable := CreateApplyWithStateAndEnv(t, store, lock, "apply_retryable_unmarked", 911, state.Apply.FailedRetryable, "staging")
		superseded := CreateApplyWithStateAndEnv(t, store, lock, "apply_retryable_superseded", 912, state.Apply.FailedRetryable, "production")
		require.NoError(t, store.Applies().MarkSuperseded(ctx, superseded.ID, "apply_superseded_retry_successor"))

		claimed, err := store.Applies().ClaimApplyByID(ctx, retryable.ID, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed, "an unmarked fresh failed_retryable apply is claimable for automatic retry")

		refused, err := store.Applies().ClaimApplyByID(ctx, superseded.ID, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, refused, "an apply whose work was taken over must not be selected for automatic retry")

		final, err := store.Applies().Get(ctx, superseded.ID)
		require.NoError(t, err)
		require.NotNil(t, final)
		assert.Equal(t, state.Apply.FailedRetryable, final.State, "the excluded apply keeps its state for an operator to reconcile")
	})

	// A rollout across region-a, region-b, and region-c records failed after
	// region-a fails, while region-b's operation is still running and region-c's
	// never started. Until region-b's operation reaches a terminal state the
	// rollout is still live: its drive can reopen the parent and start region-c.
	// So a second apply is refused on all three deployments, with or without a
	// lease on the running operation, and each frees once nothing is in progress.
	t.Run("Create_RefusesRolloutTargetsWhileAnOperationIsInProgress", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_started_operation_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_rollout_failed_early", 9300, state.Apply.Pending, "production", "region-a")

		operationIDs := map[string]int64{}
		for _, deployment := range []string{"region-a", "region-b", "region-c"} {
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: rollout.ID, Deployment: deployment, OperationKey: "schema"})
			require.NoError(t, err)
			operationIDs[deployment] = id
		}
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, operationIDs["region-a"], state.ApplyOperation.Failed))
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, operationIDs["region-b"], state.ApplyOperation.Running))
		rollout.State = state.Apply.Failed
		require.NoError(t, store.Applies().Update(ctx, rollout))

		err := createApplyOnDeployment(t, store, lock, "apply_region_b_while_running", 9301, "region-b")
		require.ErrorIs(t, err, storage.ErrActiveApplyExists, "a running operation holds its deployment even with no lease on it")
		assert.Contains(t, err.Error(), "apply_rollout_failed_early", "the refusal names the apply still in progress")
		assert.Contains(t, err.Error(), "running operation on deployment region-b", "the refusal names the operation keeping it live")
		conflict, ok := errors.AsType[*storage.ActiveApplyError](err)
		require.True(t, ok, "the refusal carries the holding apply: %v", err)
		assert.Equal(t, "apply_rollout_failed_early", conflict.HolderApplyID)
		assert.Equal(t, state.Apply.Failed, conflict.HolderState, "the refusal reports the holder's own state, which decides which controls it still accepts")
		assert.Equal(t, "production", conflict.Environment)
		require.ErrorIs(t, createApplyOnDeployment(t, store, lock, "apply_region_a_while_running", 9302, "region-a"), storage.ErrActiveApplyExists,
			"a deployment whose operation failed stays reserved while the rollout is live")
		require.ErrorIs(t, createApplyOnDeployment(t, store, lock, "apply_region_c_while_running", 9303, "region-c"), storage.ErrActiveApplyExists,
			"a never-started operation stays reserved while a reopen could still start it")
		require.NoError(t, createApplyOnDeployment(t, store, lock, "apply_region_d_outside_rollout", 9304, "region-d"), "a deployment outside the rollout is free")

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, operationIDs["region-b"]))
		for i, deployment := range []string{"region-a", "region-b", "region-c"} {
			require.NoErrorf(t, createApplyOnDeployment(t, store, lock, "apply_"+deployment+"_after_settle", int64(9305+i), deployment),
				"%s frees once no operation of the rollout is in progress", deployment)
		}
	})

	// A single-operation drive completes its schema change on region-a and
	// records the outcome on the apply. The operation row settles in the same
	// write, so a follow-up apply on region-a is admitted at once instead of
	// being refused while the drive is still returning. The sequential drive
	// writes the apply directly and the grouped drive through the projection;
	// both settle the operation.
	t.Run("Update_SettlesTheDrivenOperationWithItsCompletedApply", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			complete func(ctx context.Context, store storage.Storage, apply *storage.Apply)
		}{
			{name: "direct", complete: func(ctx context.Context, store storage.Storage, apply *storage.Apply) {
				apply.State = state.Apply.Completed
				require.NoError(t, store.Applies().Update(ctx, apply))
			}},
			{name: "projection", complete: func(ctx context.Context, store storage.Storage, apply *storage.Apply) {
				now := time.Now()
				swapped, err := store.Applies().UpdateDerivedState(ctx, apply.ID, apply.State, state.Apply.Completed, "", apply.StartedAt, &now)
				require.NoError(t, err)
				require.True(t, swapped)
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "apply_settles_op_db", storage.DatabaseTypeMySQL)
				apply, op, driveCtx := createDrivenSingleOperationApply(t, store, lock, "apply_settles_op", 9320)

				tc.complete(driveCtx, store, apply)

				settled, err := store.ApplyOperations().Get(ctx, op.ID)
				require.NoError(t, err)
				require.NotNil(t, settled)
				assert.Equal(t, state.ApplyOperation.Completed, settled.State, "the operation settles with its apply")
				assert.NotNil(t, settled.CompletedAt, "a settled operation records when it finished")
				assert.Equal(t, op.LeaseToken, settled.LeaseToken, "the drive still holds the operation it settled")

				require.NoError(t, createApplyOnDeployment(t, store, lock, "apply_settles_op_follow_up", 9321, "region-a"),
					"a follow-up apply on the deployment is admitted once the apply is completed")

				require.NoError(t, store.ApplyOperations().MarkCompleted(driveCtx, op.ID),
					"the drive's own later write of the outcome stays idempotent")
			})
		}
	})

	// The operation is stored with its own completed state whatever spelling
	// of completed the projection was given, so it reads as settled.
	t.Run("UpdateDerivedState_SettlesTheOperationAsCompletedWhateverTheSpelling", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_settles_spelling_db", storage.DatabaseTypeMySQL)
		apply, op, driveCtx := createDrivenSingleOperationApply(t, store, lock, "apply_settles_spelling", 9328)

		now := time.Now()
		swapped, err := store.Applies().UpdateDerivedState(driveCtx, apply.ID, apply.State, strings.ToUpper(state.Apply.Completed), "", apply.StartedAt, &now)
		require.NoError(t, err)
		require.True(t, swapped)

		settled, err := store.ApplyOperations().Get(ctx, op.ID)
		require.NoError(t, err)
		require.NotNil(t, settled)
		assert.Equal(t, state.ApplyOperation.Completed, settled.State, "the operation is stored with its own completed state")
	})

	// A failed or cancelled apply can be recorded while its engine is still
	// being halted, so its operation stays in progress, and its deployment
	// reserved, until the drive records the operation's own outcome.
	t.Run("Update_KeepsTheDrivenOperationOfAnApplyThatDidNotComplete", func(t *testing.T) {
		for _, outcome := range []string{state.Apply.Failed, state.Apply.Cancelled, state.Apply.Stopped} {
			t.Run(outcome, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "apply_keeps_op_db", storage.DatabaseTypeMySQL)
				apply, op, driveCtx := createDrivenSingleOperationApply(t, store, lock, "apply_keeps_op", 9325)

				apply.State = outcome
				apply.ErrorMessage = "copy of orders failed"
				require.NoError(t, store.Applies().Update(driveCtx, apply))

				untouched, err := store.ApplyOperations().Get(ctx, op.ID)
				require.NoError(t, err)
				require.NotNil(t, untouched)
				assert.Equal(t, state.ApplyOperation.Running, untouched.State, "the operation waits for the drive to record its outcome")
				assert.Nil(t, untouched.CompletedAt)
				if outcome != state.Apply.Stopped {
					require.ErrorIs(t, createApplyOnDeployment(t, store, lock, "apply_keeps_op_follow_up", 9326, "region-a"), storage.ErrActiveApplyExists,
						"the deployment stays reserved until the operation settles")
				}
			})
		}
	})

	// A rollout member holds only its operation lease. Its projection of the
	// parent leaves the operation row to the member's own outcome write.
	t.Run("UpdateDerivedState_LeavesARolloutMembersOperation", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_member_op_db", storage.DatabaseTypeMySQL)
		apply, op, _ := createDrivenSingleOperationApply(t, store, lock, "apply_member_op", 9327)
		memberCtx := storage.WithOperationLease(ctx, storage.OperationLease{ApplyID: apply.ID, OperationID: op.ID, Owner: op.LeaseOwner, Token: op.LeaseToken})

		now := time.Now()
		swapped, err := store.Applies().UpdateDerivedState(memberCtx, apply.ID, apply.State, state.Apply.Completed, "", apply.StartedAt, &now)
		require.NoError(t, err)
		require.True(t, swapped)

		untouched, err := store.ApplyOperations().Get(ctx, op.ID)
		require.NoError(t, err)
		require.NotNil(t, untouched)
		assert.Equal(t, state.ApplyOperation.Running, untouched.State, "a member's projection leaves its operation to the member's own write")
	})

	// A drive that lost its operation lease records the apply's outcome. The
	// apply write lands under the apply lease, but the operation row belongs to
	// whoever holds it now, so it is left as it was and keeps its deployment
	// reserved until that holder settles it.
	t.Run("Update_LeavesAnOperationTheDriveNoLongerHolds", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_lost_op_lease_db", storage.DatabaseTypeMySQL)
		apply, op, driveCtx := createDrivenSingleOperationApply(t, store, lock, "apply_lost_op_lease", 9322)
		staleCtx := storage.WithOperationLease(driveCtx, storage.OperationLease{ApplyID: apply.ID, OperationID: op.ID, Owner: op.LeaseOwner, Token: "stale-token"})

		apply.State = state.Apply.Completed
		require.NoError(t, store.Applies().Update(staleCtx, apply))

		stored, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, state.Apply.Completed, stored.State, "the apply lease authorizes the apply write")
		untouched, err := store.ApplyOperations().Get(ctx, op.ID)
		require.NoError(t, err)
		require.NotNil(t, untouched)
		assert.Equal(t, state.ApplyOperation.Running, untouched.State, "an operation the drive no longer holds is left to its holder")
		assert.Nil(t, untouched.CompletedAt)
		require.ErrorIs(t, createApplyOnDeployment(t, store, lock, "apply_lost_op_lease_follow_up", 9323, "region-a"), storage.ErrActiveApplyExists,
			"the unsettled operation keeps its deployment reserved")
	})

	// A driver claims a rollout's operation and then loses it, so the operation
	// is left running with its lease handed back and its heartbeat stale. Its
	// parent records failed in the meantime. The deployment stays reserved: the
	// work may still be in flight, and the stale-active claim re-leases the row
	// and settles it from the finished parent, which is what frees it.
	t.Run("Create_RefusesDeploymentWithRunningOperationWhoseLeaseLapsed", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_lapsed_operation_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_rollout_driver_lost", 9310, state.Apply.Pending, "production", "region-a")
		operationID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: rollout.ID, Deployment: "region-a", OperationKey: "schema"})
		require.NoError(t, err)

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-lost")
		require.NoError(t, err)
		require.NotNil(t, claimed, "the pending operation under an active parent must be claimable")
		require.Equal(t, operationID, claimed.ID)
		released, err := store.ApplyOperations().ReleaseClaim(ctx, storage.OperationLease{ApplyID: rollout.ID, OperationID: operationID, Owner: "driver-lost", Token: claimed.LeaseToken})
		require.NoError(t, err)
		require.True(t, released)
		rollout.State = state.Apply.Failed
		require.NoError(t, store.Applies().Update(ctx, rollout))

		lapsed, err := store.ApplyOperations().Get(ctx, operationID)
		require.NoError(t, err)
		require.NotNil(t, lapsed)
		require.Equal(t, state.ApplyOperation.Running, lapsed.State)
		require.Empty(t, lapsed.LeaseOwner, "the scenario needs an operation no driver holds")

		err = createApplyOnDeployment(t, store, lock, "apply_region_a_after_driver_lost", 9311, "region-a")
		require.ErrorIs(t, err, storage.ErrActiveApplyExists, "a running operation whose lease lapsed still holds its deployment")
		assert.Contains(t, err.Error(), "apply_rollout_driver_lost")
	})

	// A failed_retryable operation keeps that state for the whole of a retry
	// drive, so its lease is what says whether a driver is working it. A retry in
	// progress holds the deployment after the parent records failed; once the
	// drive hands its lease back, nothing can resume the row under the failed
	// parent and the deployment is free.
	t.Run("Create_FailedRetryableOperationHoldsDeploymentOnlyWhileDriven", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_retrying_operation_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_rollout_retrying", 9320, state.Apply.Pending, "production", "region-a")
		operationID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: rollout.ID, Deployment: "region-a", OperationKey: "schema", State: state.ApplyOperation.FailedRetryable})
		require.NoError(t, err)
		// A lone operation with tasks is driven under the parent lease, the
		// shape whose retry leaves the row failed_retryable.
		task := newTask(rollout, "task_rollout_retrying", "users", time.Now())
		task.State = state.Task.FailedRetryable
		task.ApplyOperationID = &operationID
		_, err = store.Tasks().Create(ctx, task)
		require.NoError(t, err)
		rollout.State = state.Apply.FailedRetryable
		require.NoError(t, store.Applies().Update(ctx, rollout))

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-retry")
		require.NoError(t, err)
		require.NotNil(t, claimed, "a failed_retryable operation under a retryable parent must be claimable")
		require.Equal(t, operationID, claimed.ID)
		require.Equal(t, state.ApplyOperation.FailedRetryable, claimed.State, "the retry claim leases the row without moving its state")
		rollout.State = state.Apply.Failed
		require.NoError(t, store.Applies().Update(ctx, rollout))

		err = createApplyOnDeployment(t, store, lock, "apply_region_a_during_retry", 9321, "region-a")
		require.ErrorIs(t, err, storage.ErrActiveApplyExists, "a retry a driver is working holds its deployment")
		assert.Contains(t, err.Error(), "apply_rollout_retrying")
		assert.Contains(t, err.Error(), state.ApplyOperation.FailedRetryable)

		released, err := store.ApplyOperations().ReleaseFinishedClaim(ctx, storage.OperationLease{ApplyID: rollout.ID, OperationID: operationID, Owner: "driver-retry", Token: claimed.LeaseToken})
		require.NoError(t, err)
		require.True(t, released)
		require.NoError(t, createApplyOnDeployment(t, store, lock, "apply_region_a_after_retry", 9322, "region-a"), "a retry no driver holds reserves nothing")
	})

	// A data-plane outage leaves two targets of a rollout failed_retryable: one
	// was copying and one never dispatched. The parent reads failed_retryable
	// while either does. Redispatching the first moves its row to running in the
	// claim, so the next claim takes the second target instead of re-leasing the
	// first out from under the driver that is resuming it.
	t.Run("FindNextApplyOperation_MultiOperationRedispatchMovesTheRowToRunning", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_rollout_redispatch_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_rollout_redispatch", 9330, state.Apply.Pending, "production", "region-a")
		copyingID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: rollout.ID, Deployment: "region-a", Target: "orders-001", OperationKey: "orders-001/schema",
			State: state.ApplyOperation.FailedRetryable, ErrorMessage: "progress poll failed",
		})
		require.NoError(t, err)
		undispatchedID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: rollout.ID, Deployment: "region-a", Target: "orders-002", OperationKey: "orders-002/schema",
			State: state.ApplyOperation.FailedRetryable, ErrorMessage: "dispatch failed",
		})
		require.NoError(t, err)
		rollout.State = state.Apply.FailedRetryable
		require.NoError(t, store.Applies().Update(ctx, rollout))

		first, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, first, "a failed_retryable operation under a retryable parent must be claimable")
		assert.Equal(t, state.ApplyOperation.Running, first.State, "the redispatch claim returns the row it moved")
		redispatched, err := store.ApplyOperations().Get(ctx, first.ID)
		require.NoError(t, err)
		require.NotNil(t, redispatched)
		assert.Equal(t, state.ApplyOperation.Running, redispatched.State)
		assert.Empty(t, redispatched.ErrorMessage, "the redispatch clears the failure it is retrying")
		assert.Equal(t, "driver-a", redispatched.LeaseOwner)
		assert.Equal(t, first.LeaseToken, redispatched.LeaseToken)

		second, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, second, "the other failed_retryable target is claimable next")
		assert.NotEqual(t, first.ID, second.ID, "the claim never re-leases the target driver-a is resuming")
		assert.ElementsMatch(t, []int64{copyingID, undispatchedID}, []int64{first.ID, second.ID})

		held, err := store.ApplyOperations().Get(ctx, first.ID)
		require.NoError(t, err)
		require.NotNil(t, held)
		assert.Equal(t, first.LeaseToken, held.LeaseToken, "driver-a still holds the lease it claimed")

		none, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
		require.NoError(t, err)
		assert.Nil(t, none, "both targets are being resumed, so there is nothing left to claim")
	})

	// A halted rollout holds shard 3 parked at the cutover barrier behind
	// shard 2's failure, so nothing drives shard 3 and its cutover turn never
	// comes. A cancel makes it claimable once, for the drive that delivers the
	// cancel to the engine holding its copy. The claim leaves it parked, and
	// the claim is not repeated while that drive holds the lease. Shard 3's
	// next table, which never started, is not claimed for the cancel.
	t.Run("FindNextApplyOperation_PendingCancelClaimsOperationParkedBehindFailure", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_rollout_parked_cancel_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_rollout_parked_cancel", 9334, state.Apply.Pending, "production", "region-a")
		insert := func(target, key, operationState string) int64 {
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: rollout.ID, Deployment: "region-a", Target: target, OperationKey: storage.TargetOperationKey(target, key),
				OperationKind: storage.ApplyOperationKindWork, CutoverPolicy: storage.CutoverPolicyBarrier, OnFailure: storage.OnFailureHalt,
				State: operationState,
			})
			require.NoError(t, err)
			return id
		}
		insert("orders-001", "step-1", state.ApplyOperation.Completed)
		insert("orders-002", "step-1", state.ApplyOperation.Failed)
		parkedID := insert("orders-003", "step-1", state.ApplyOperation.WaitingForCutover)
		insert("orders-003", "step-2", state.ApplyOperation.Pending)
		rollout.State = state.Apply.RunningDegraded
		require.NoError(t, store.Applies().Update(ctx, rollout))

		idle, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, idle, "without a cancel nothing claims the parked operation or the work behind the failure")

		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   rollout.ID,
			Operation: storage.ControlOperationCancel,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed, "a pending cancel makes the parked operation claimable")
		assert.Equal(t, parkedID, claimed.ID)
		assert.Equal(t, state.ApplyOperation.WaitingForCutover, claimed.State)
		held, err := store.ApplyOperations().Get(ctx, parkedID)
		require.NoError(t, err)
		require.NotNil(t, held)
		assert.Equal(t, state.ApplyOperation.WaitingForCutover, held.State, "the claim leaves the operation parked")
		assert.Equal(t, claimed.LeaseToken, held.LeaseToken)

		again, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, again, "the cancel is delivered by the drive that holds the lease, not re-claimed")

		cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, cutover, "the parked operation still does not cut over behind the failure")
	})

	// Shard 80- of target orders-001 fails under on_failure halt after shard
	// -80 has parked at the cutover barrier. Nothing drives the parked shard,
	// and the cutover claim will not start it behind the failure, so the halt
	// makes it claimable once, for the drive that cancels its finished copy.
	// The claim leaves it parked and is not repeated while that drive holds
	// the lease. A parked shard of target orders-002 is another rollout member
	// and stays parked, and under on_failure continue the failure halts
	// nothing.
	t.Run("FindNextApplyOperation_SameMemberFailureClaimsShardParkedAtBarrier", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_rollout_parked_halt_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_rollout_parked_halt", 9337, state.Apply.Pending, "production", "orders")
		insert := func(target, shard, onFailure, operationState string) int64 {
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: rollout.ID, Deployment: "orders", Target: target,
				OperationKey:  storage.TargetOperationKey(target, storage.ShardOperationKey("orders", shard, "orders")),
				OperationKind: storage.ApplyOperationKindWork, CutoverPolicy: storage.CutoverPolicyBarrier, OnFailure: onFailure,
				State: operationState,
			})
			require.NoError(t, err)
			return id
		}
		parkedID := insert("orders-001", "-80", storage.OnFailureHalt, state.ApplyOperation.WaitingForCutover)
		otherMemberID := insert("orders-002", "-80", storage.OnFailureContinue, state.ApplyOperation.WaitingForCutover)
		insert("orders-002", "80-", storage.OnFailureContinue, state.ApplyOperation.Failed)
		rollout.State = state.Apply.RunningDegraded
		require.NoError(t, store.Applies().Update(ctx, rollout))

		idle, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, idle, "a failure the policy continues past halts no parked shard")

		insert("orders-001", "80-", storage.OnFailureHalt, state.ApplyOperation.Failed)

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed, "the failed shard makes its parked sibling claimable")
		assert.Equal(t, parkedID, claimed.ID)
		assert.Equal(t, state.ApplyOperation.WaitingForCutover, claimed.State)
		held, err := store.ApplyOperations().Get(ctx, parkedID)
		require.NoError(t, err)
		require.NotNil(t, held)
		assert.Equal(t, state.ApplyOperation.WaitingForCutover, held.State, "the claim leaves the shard parked")
		assert.Equal(t, claimed.LeaseToken, held.LeaseToken)

		again, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, again, "the halt is delivered by the drive that holds the lease, not re-claimed")

		cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, cutover, "orders-002 is its own rollout member, and its policy continues past its own failure")
		assert.Equal(t, otherMemberID, cutover.ID, "the halted orders-001 shard does not cut over behind its sibling's failure")
	})

	// A cancel reaches a rollout between members: region-a has completed and
	// region-b has not started. While the cancel pends, region-b is not
	// claimed, so no engine work begins on a rollout the operator has asked to
	// cancel, and stop reconciliation claims the apply to settle the cancel.
	t.Run("FindNextApplyOperation_PendingCancelHoldsNextMember", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_rollout_cancel_gate_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_rollout_cancel_gate", 9336, state.Apply.Running, "production", "region-a")
		for _, member := range []struct{ deployment, state string }{
			{"region-a", state.ApplyOperation.Completed},
			{"region-b", state.ApplyOperation.Pending},
		} {
			_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: rollout.ID, Deployment: member.deployment, OperationKind: storage.ApplyOperationKindWork,
				CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt, State: member.state,
			})
			require.NoError(t, err)
		}

		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   rollout.ID,
			Operation: storage.ControlOperationCancel,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, claimed, "a pending cancel keeps the next member from starting")

		reconciled, err := store.Applies().FindNextApplyForStopReconciliation(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, reconciled, "with nothing active to carry it, the cancel is settled by stop reconciliation")
		assert.Equal(t, rollout.ID, reconciled.ID)
	})

	// A stop reaches a barrier rollout while shard 1 is still copying and
	// shard 2 has parked at the barrier. Shard 1's drive stops its own copy,
	// but shard 2's copy drive already exited at the barrier, and a pending
	// stop keeps the cutover claim away from it. The stop makes it claimable
	// once, for the drive that settles it stopped; without that the parent
	// never derives stopped and the stop is never completed. The claim leaves
	// it parked and is not repeated while that drive holds the lease.
	t.Run("FindNextApplyOperation_PendingStopClaimsOperationParkedAtBarrier", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_rollout_parked_stop_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_rollout_parked_stop", 9335, state.Apply.Pending, "production", "region-a")
		insert := func(target, key, operationState string) int64 {
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: rollout.ID, Deployment: "region-a", Target: target, OperationKey: storage.TargetOperationKey(target, key),
				OperationKind: storage.ApplyOperationKindWork, CutoverPolicy: storage.CutoverPolicyBarrier, OnFailure: storage.OnFailureHalt,
				State: operationState,
			})
			require.NoError(t, err)
			return id
		}
		insert("orders-001", "step-1", state.ApplyOperation.Stopped)
		parkedID := insert("orders-002", "step-1", state.ApplyOperation.WaitingForCutover)
		insert("orders-003", "step-1", state.ApplyOperation.Stopped)
		rollout.State = state.Apply.WaitingForCutover
		require.NoError(t, store.Applies().Update(ctx, rollout))

		idle, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, idle, "without a control request nothing claims the parked or stopped operations")

		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   rollout.ID,
			Operation: storage.ControlOperationStop,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, cutover, "a pending stop keeps the parked operation from cutting over")

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed, "a pending stop makes the parked operation claimable")
		assert.Equal(t, parkedID, claimed.ID)
		held, err := store.ApplyOperations().Get(ctx, parkedID)
		require.NoError(t, err)
		require.NotNil(t, held)
		assert.Equal(t, state.ApplyOperation.WaitingForCutover, held.State, "the claim leaves the operation parked")
		assert.Equal(t, claimed.LeaseToken, held.LeaseToken)

		again, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, again, "the stop is delivered by the drive that holds the lease, not re-claimed")
	})

	// A deployment-keyed generation declared two targets and only target-002
	// attached before the data plane failed. The operator drives that lone row
	// under its operation lease because the manifest still expects target-001,
	// so the redispatch claim charges the operation's retry budget, raises the
	// parent's attempt to it, and moves the row to running, the same as when a
	// sibling has attached.
	t.Run("FindNextApplyOperation_ManifestExpectedRedispatchMovesTheRowToRunning", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_manifest_redispatch_db", storage.DatabaseTypeMySQL)
		rollout := createManifestGeneration(t, store, lock, "apply_manifest_redispatch", 9333,
			[]string{"target-001", "target-002"}, state.ApplyOperation.FailedRetryable, state.Task.FailedRetryable)
		rollout.State = state.Apply.FailedRetryable
		require.NoError(t, store.Applies().Update(ctx, rollout))

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed, "a failed_retryable operation under a retryable parent must be claimable")
		assert.Equal(t, "target-002", claimed.OperationKey)
		assert.Equal(t, state.ApplyOperation.Running, claimed.State, "the redispatch claim returns the row it moved")

		parent, err := store.Applies().Get(ctx, rollout.ID)
		require.NoError(t, err)
		require.NotNil(t, parent)
		assert.Equal(t, 1, parent.Attempt, "the redispatch raises the parent attempt to the operation's")

		again, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, again, "the claim never re-leases the row driver-a is resuming")
	})

	// Moving an existing apply back into an active state runs the same check as
	// creating one, so neither the general update nor the resume claim of a
	// stopped apply can activate an apply on a target of a rollout whose parent
	// recorded failed while one of its operations is still running. The rollout
	// is keyed to region-a, runs on region-b, and has not started region-c, so
	// neither apply being activated shares a deployment with the running
	// operation: one is on the rollout's own deployment, which has no operation
	// row, and the other is on the operation that never started.
	t.Run("Activate_RefusesTargetsOfRolloutWithAnOperationInProgress", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_activate_started_operation_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_rollout_failed_early", 9332, state.Apply.Failed, "production", "region-a")
		waiting := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_pending_on_region_a", 9331, state.Apply.Pending, "production", "region-a")
		stopped := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_stopped_on_region_c", 9330, state.Apply.Stopped, "production", "region-c")
		for deployment, operationState := range map[string]string{
			"region-b": state.ApplyOperation.Running,
			"region-c": state.ApplyOperation.Pending,
		} {
			_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: rollout.ID, Deployment: deployment, OperationKey: "schema", State: operationState})
			require.NoError(t, err)
		}

		waiting.State = state.Apply.Running
		err := store.Applies().Update(ctx, waiting)
		require.ErrorIs(t, err, storage.ErrActiveApplyExists, "the update must not activate an apply on the deployment of a rollout still in progress")
		assert.Contains(t, err.Error(), "apply_rollout_failed_early")

		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   stopped.ID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)
		claimed, err := store.Applies().ClaimApplyByID(ctx, stopped.ID, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, claimed, "the resume claim must not take a deployment of a rollout still in progress")
		settled, err := store.ControlRequests().GetByOperation(ctx, stopped.ID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, settled)
		assert.Equal(t, storage.ControlRequestFailed, settled.Status, "the refusal resolves the start request instead of stranding it pending")
		assert.Contains(t, settled.ErrorMessage, "another active apply exists")
	})

	// A deployment-keyed generation declared two targets, but only target-002
	// ever attached: target-001 already held the change, so its operation was
	// never dispatched, and the apply is held running for it. Everything that
	// attached has finished. The dispatcher's next generation on the deployment
	// is admitted past it and records that it took over the held apply's work.
	// From then on a late operation of the old generation is refused whether or
	// not the newer apply has finished, and the held apply reserves nothing, so
	// the newer generation runs, stops, and starts again beside it before its
	// driver settles it. An apply that declares no generation is still refused,
	// so only a new generation from the dispatcher proves the missing operations
	// will not come.
	t.Run("Create_NewGenerationAdmittedPastSettledManifestHold", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_manifest_hold_db", storage.DatabaseTypeMySQL)
		held := createManifestGeneration(t, store, lock, "apply_manifest_held", 9400, []string{"target-001", "target-002"},
			state.ApplyOperation.Completed, state.Task.Completed)
		held.State = state.Apply.Running
		require.NoError(t, store.Applies().Update(ctx, held))

		err := createApplyOnDeployment(t, store, lock, "apply_without_generation", 9401, "default")
		require.ErrorIs(t, err, storage.ErrActiveApplyExists, "an apply that declares no generation does not end another's")
		assert.Contains(t, err.Error(), "apply_manifest_held", "the refusal names the apply holding the deployment")
		stored, err := store.Applies().Get(ctx, held.ID)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Empty(t, stored.SupersededBy, "a refused create takes nothing over")

		next := createManifestGeneration(t, store, lock, "apply_next_generation", 9402, []string{"target-001", "target-002"},
			state.ApplyOperation.Pending, state.Task.Pending)

		stored, err = store.Applies().Get(ctx, held.ID)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, next.ApplyIdentifier, stored.SupersededBy, "the admission records the generation that took over the held apply's work")
		successor, err := store.Applies().GetSupersededBy(ctx, held.ID)
		require.NoError(t, err)
		assert.Equal(t, next.ApplyIdentifier, successor, "the narrow read returns the same marker the row carries")
		assert.Equal(t, state.Apply.Running, stored.State, "the admission leaves the held apply's verdict to its driver")
		storedNext, err := store.Applies().Get(ctx, next.ID)
		require.NoError(t, err)
		require.NotNil(t, storedNext)
		assert.Empty(t, storedNext.SupersededBy)
		successor, err = store.Applies().GetSupersededBy(ctx, next.ID)
		require.NoError(t, err)
		assert.Empty(t, successor, "nothing has taken over the admitted generation")
		_, err = store.Applies().GetSupersededBy(ctx, next.ID+1000)
		require.ErrorIs(t, err, storage.ErrApplyNotFound)

		late := &storage.ApplyOperation{Deployment: "default", OperationKey: "target-001", Target: "target-001", State: state.ApplyOperation.Pending}
		lateTask := newTask(held, "task_manifest_held_late", "users", time.Now())
		err = store.Applies().AttachOperationWithTasks(ctx, held, late, []*storage.Task{lateTask})
		require.ErrorIs(t, err, storage.ErrApplyTakenOver, "a late operation of the old generation must not run beside the newer apply")
		assert.Contains(t, err.Error(), "apply_next_generation")

		next.State = state.Apply.Running
		require.NoError(t, store.Applies().Update(ctx, next), "the held apply no longer reserves the deployment, so the newer generation runs")
		next.State = state.Apply.Stopped
		require.NoError(t, store.Applies().Update(ctx, next))
		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   next.ID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)
		resumed, err := store.Applies().ClaimApplyByID(ctx, next.ID, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, resumed, "the newer generation starts again beside the held apply")
		storedNext, err = store.Applies().Get(ctx, next.ID)
		require.NoError(t, err)
		require.NotNil(t, storedNext)
		assert.Equal(t, state.Apply.Resuming, storedNext.State)

		err = createApplyOnDeployment(t, store, lock, "apply_without_generation_beside_next", 9403, "default")
		require.ErrorIs(t, err, storage.ErrActiveApplyExists, "the newer generation reserves the deployment")
		assert.Contains(t, err.Error(), "apply_next_generation")
		assert.NotContains(t, err.Error(), "apply_manifest_held", "the held apply reserves nothing once its work was taken over")

		resumed.State = state.Apply.Completed
		require.NoError(t, store.Applies().Update(ctx, resumed))
		lateTask = newTask(held, "task_manifest_held_late_after_next", "users", time.Now())
		err = store.Applies().AttachOperationWithTasks(ctx, held, late, []*storage.Task{lateTask})
		require.ErrorIs(t, err, storage.ErrApplyTakenOver, "the newer apply finishing does not hand the work back to the old generation")

		ops, err := store.ApplyOperations().ListByApply(ctx, held.ID)
		require.NoError(t, err)
		assert.Len(t, ops, 1, "the refused attaches leave no operation behind")
		require.NoError(t, createApplyOnDeployment(t, store, lock, "apply_after_takeover", 9404, "default"),
			"with the newer generation finished, the held apply still running does not reserve the deployment")
	})

	// An operation that arrives after its apply ended is refused, and the
	// refusal carries the state the store read under the apply's row lock. The
	// caller's copy still reads running, because the apply settled after the
	// caller loaded it, so a refused dispatch is settled against the stored
	// state and never against that copy.
	t.Run("AttachOperationWithTasks_RefusalNamesTheStoredState", func(t *testing.T) {
		for _, closed := range []string{state.Apply.Cancelled, state.Apply.Stopped, state.Apply.Failed, state.Apply.Completed} {
			t.Run(closed, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "apply_attach_closed_db", storage.DatabaseTypeMySQL)
				apply, err := createApplyTakingOver(t, store, lock, "apply_attach_closed", 9450)
				require.NoError(t, err)
				apply.State = closed
				require.NoError(t, store.Applies().Update(ctx, apply))
				apply.State = state.Apply.Running

				err = attachOperationTakingOver(t, store, apply, "target-002")
				require.ErrorIs(t, err, storage.ErrApplyNotActive)
				var notActive *storage.ApplyNotActiveError
				require.ErrorAs(t, err, &notActive, "the refusal carries the stored state, not only the sentinel")
				assert.Equal(t, closed, notActive.State)
				assert.Equal(t, apply.ApplyIdentifier, notActive.ApplyID)

				ops, err := store.ApplyOperations().ListByApply(ctx, apply.ID)
				require.NoError(t, err)
				assert.Len(t, ops, 1, "the refused attach leaves no operation behind")
			})
		}
	})

	// A deployment-keyed generation is stopped after only target-002 attached
	// and finished. An unrelated apply then runs and finishes on the same
	// deployment, and the generation is started again. The unrelated apply was
	// never admitted past the generation, so it took nothing over: target-001
	// still attaches, and the generation carries no handoff that would let its
	// driver settle it without target-001.
	t.Run("Create_UnrelatedApplyDoesNotTakeOverAResumedGeneration", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_manifest_resumed_db", storage.DatabaseTypeMySQL)
		generation := createManifestGeneration(t, store, lock, "apply_manifest_resumed", 9420, []string{"target-001", "target-002"},
			state.ApplyOperation.Completed, state.Task.Completed)
		generation.State = state.Apply.Stopped
		require.NoError(t, store.Applies().Update(ctx, generation))

		require.NoError(t, createApplyOnDeployment(t, store, lock, "apply_unrelated_between", 9421, "default"),
			"a stopped generation reserves nothing")
		unrelated, err := store.Applies().GetByApplyIdentifier(ctx, "apply_unrelated_between")
		require.NoError(t, err)
		require.NotNil(t, unrelated)
		unrelated.State = state.Apply.Completed
		require.NoError(t, store.Applies().Update(ctx, unrelated))

		_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   generation.ID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)
		resumed, err := store.Applies().ClaimApplyByID(ctx, generation.ID, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, resumed, "the stopped generation starts again")
		resumed.State = state.Apply.Running
		require.NoError(t, store.Applies().Update(ctx, resumed))

		stored, err := store.Applies().Get(ctx, generation.ID)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Empty(t, stored.SupersededBy, "an unrelated apply that ran in between takes nothing over")

		late := &storage.ApplyOperation{Deployment: "default", OperationKey: "target-001", Target: "target-001", State: state.ApplyOperation.Pending}
		lateTask := newTask(generation, "task_manifest_resumed_late", "users", time.Now())
		require.NoError(t, store.Applies().AttachOperationWithTasks(ctx, generation, late, []*storage.Task{lateTask}),
			"the generation's own missing operation still attaches")
		ops, err := store.ApplyOperations().ListByApply(ctx, generation.ID)
		require.NoError(t, err)
		assert.Len(t, ops, 2)
	})

	// A new generation is admitted only past an apply that provably has no work
	// in flight and is waiting for nothing but operations that never attached.
	// Anything short of that is a live apply and holds its deployment.
	t.Run("Create_NewGenerationRefusedByLiveApply", func(t *testing.T) {
		cases := []struct {
			name       string
			manifest   []string
			applyState string
			opState    string
			taskState  string
		}{
			{"attached operation still running", []string{"target-001", "target-002"}, state.Apply.Running, state.ApplyOperation.Running, state.Task.Running},
			{"attached operation stopped and resumable", []string{"target-001", "target-002"}, state.Apply.Running, state.ApplyOperation.Stopped, state.Task.Completed},
			{"a task still unfinished", []string{"target-001", "target-002"}, state.Apply.Running, state.ApplyOperation.Completed, state.Task.Pending},
			{"every declared operation attached", []string{"target-002"}, state.Apply.Running, state.ApplyOperation.Completed, state.Task.Completed},
			{"apply not yet driven", []string{"target-001", "target-002"}, state.Apply.Pending, state.ApplyOperation.Completed, state.Task.Completed},
			{"attached operation failed", []string{"target-001", "target-002"}, state.Apply.Running, state.ApplyOperation.Failed, state.Task.Failed},
			{"attached operation cancelled", []string{"target-001", "target-002"}, state.Apply.Running, state.ApplyOperation.Cancelled, state.Task.Cancelled},
		}
		for i, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "apply_live_hold_db", storage.DatabaseTypeMySQL)
				live := createManifestGeneration(t, store, lock, "apply_live_hold", int64(9410+2*i), tc.manifest, tc.opState, tc.taskState)
				if !state.IsState(tc.applyState, state.Apply.Pending) {
					live.State = tc.applyState
					require.NoError(t, store.Applies().Update(ctx, live))
				}

				_, err := createManifestGenerationErr(t, store, lock, "apply_refused_generation", int64(9411+2*i), []string{"target-001", "target-002"},
					state.ApplyOperation.Pending, state.Task.Pending)
				require.ErrorIs(t, err, storage.ErrActiveApplyExists)
				assert.Contains(t, err.Error(), "apply_live_hold")
			})
		}
	})

	t.Run("ConcurrentClaim_SingleWinner", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_concurrent_claim_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithTask(t, store, lock, "apply_concurrent_claim", 907)

		const drivers = 16
		start := make(chan struct{})
		results := make(chan *storage.Apply, drivers)
		errors := make(chan error, drivers)
		var wg sync.WaitGroup
		for i := range drivers {
			owner := "driver-" + string(rune('a'+i))
			wg.Go(func() {
				<-start
				claimed, claimErr := store.Applies().ClaimApplyByID(ctx, apply.ID, owner)
				errors <- claimErr
				results <- claimed
			})
		}
		close(start)
		wg.Wait()
		close(results)
		close(errors)

		for claimErr := range errors {
			require.NoError(t, claimErr)
		}
		var winners []*storage.Apply
		for claimed := range results {
			if claimed != nil {
				winners = append(winners, claimed)
			}
		}
		require.Len(t, winners, 1, "only one driver may claim the apply")
		assert.Equal(t, apply.ApplyIdentifier, winners[0].ApplyIdentifier)
		assert.Equal(t, state.Apply.Pending, winners[0].State)
		assert.NotEmpty(t, winners[0].LeaseToken)
		persisted, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.Apply.Running, persisted.State)
	})

	// Work that touches the target database itself runs only while no other
	// active apply owns that target, so a cancel reclaiming its leftovers can
	// never destroy a live apply's copy of the same tables.
	t.Run("WithExclusiveTarget", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_exclusive_target_db", storage.DatabaseTypeMySQL)
		cancelled := CreateApplyWithStateEnvDeployment(t, store, lock,
			"apply_exclusive_cancelled", 921, state.Apply.Stopped, "staging", "primary")

		ran := 0
		require.NoError(t, store.Applies().WithExclusiveTarget(ctx, cancelled, func(context.Context) error {
			ran++
			return nil
		}))
		assert.Equal(t, 1, ran, "an unclaimed target runs the work")

		sentinel := errors.New("target work failed")
		require.ErrorIs(t, store.Applies().WithExclusiveTarget(ctx, cancelled, func(context.Context) error {
			return sentinel
		}), sentinel, "the work's own error reaches the caller unchanged")

		successor := CreateApplyWithStateEnvDeployment(t, store, lock,
			"apply_exclusive_successor", 922, state.Apply.Running, "staging", "primary")
		ran = 0
		require.ErrorIs(t, store.Applies().WithExclusiveTarget(ctx, cancelled, func(context.Context) error {
			ran++
			return nil
		}), storage.ErrActiveApplyExists)
		assert.Zero(t, ran, "the work must not run while another apply owns the target")

		successor.State = state.Apply.Completed
		require.NoError(t, store.Applies().Update(ctx, successor))
		require.NoError(t, store.Applies().WithExclusiveTarget(ctx, cancelled, func(context.Context) error {
			ran++
			return nil
		}))
		assert.Equal(t, 1, ran, "a settled successor frees the target again")

		// The check is for other applies: an apply's own active state must not
		// refuse its own hold, or a running apply could never touch its target.
		selfLock := CreateLock(t, store, "apply_exclusive_self_db", storage.DatabaseTypeMySQL)
		self := CreateApplyWithStateEnvDeployment(t, store, selfLock,
			"apply_exclusive_self", 923, state.Apply.Running, "staging", "primary")
		ran = 0
		require.NoError(t, store.Applies().WithExclusiveTarget(ctx, self, func(context.Context) error {
			ran++
			return nil
		}))
		assert.Equal(t, 1, ran)

		require.Error(t, store.Applies().WithExclusiveTarget(ctx, nil, func(context.Context) error { return nil }))
		require.Error(t, store.Applies().WithExclusiveTarget(ctx, cancelled, nil))
	})

	// A stopped apply is terminal for claiming but a driver may still resume
	// it, so a reader of the applies whose engine resources are still in use
	// sees it alongside the running ones, and never a settled one.
	t.Run("GetUnsettled", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_unsettled_db", storage.DatabaseTypeVitess)
		running := CreateApplyWithStateAndEnv(t, store, lock, "apply_unsettled_running", 941, state.Apply.Running, "staging")
		stopped := CreateApplyWithStateAndEnv(t, store, lock, "apply_unsettled_stopped", 942, state.Apply.Stopped, "production")
		CreateApplyWithStateAndEnv(t, store, lock, "apply_unsettled_completed", 943, state.Apply.Completed, "staging")
		CreateApplyWithStateAndEnv(t, store, lock, "apply_unsettled_cancelled", 944, state.Apply.Cancelled, "production")

		unsettled, err := store.Applies().GetUnsettled(ctx)
		require.NoError(t, err)
		var identifiers []string
		for _, apply := range unsettled {
			identifiers = append(identifiers, apply.ApplyIdentifier)
		}
		assert.ElementsMatch(t, []string{running.ApplyIdentifier, stopped.ApplyIdentifier}, identifiers)

		inProgress, err := store.Applies().GetInProgress(ctx)
		require.NoError(t, err)
		require.Len(t, inProgress, 1, "stopped is terminal, so only the running apply is in progress")
		assert.Equal(t, running.ApplyIdentifier, inProgress[0].ApplyIdentifier)
	})

	// Work that reclaims what no apply owns runs alongside the applies that
	// already own the target, and holds the target so that no apply is created
	// for it until the work returns: the applies the work read are still the
	// applies when it finishes.
	t.Run("WithTargetHeld", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "apply_held_target_db", storage.DatabaseTypeVitess)
		running := CreateApplyWithStateEnvDeployment(t, store, lock,
			"apply_held_running", 931, state.Apply.Running, "staging", "primary")

		hold := func(ctx context.Context, fn func(context.Context) error) error {
			return store.Applies().WithTargetHeld(ctx, "Apply_Held_Target_DB", "Vitess", "Staging", fn)
		}

		ran := 0
		require.NoError(t, hold(ctx, func(context.Context) error {
			ran++
			unsettled, err := store.Applies().GetUnsettled(ctx)
			require.NoError(t, err)
			require.Len(t, unsettled, 1, "the hold does not refuse to run while an apply owns the target")
			assert.Equal(t, running.ApplyIdentifier, unsettled[0].ApplyIdentifier)

			// The target stays held for as long as the work runs: a second
			// hold on it, given less time than the work takes, gives up.
			secondCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			require.Error(t, hold(secondCtx, func(context.Context) error {
				return errors.New("a second hold ran while the first was on")
			}))
			return nil
		}))
		assert.Equal(t, 1, ran)

		require.NoError(t, hold(ctx, func(context.Context) error {
			ran++
			return nil
		}), "the target is free again once the work returns")
		assert.Equal(t, 2, ran)

		sentinel := errors.New("held work failed")
		require.ErrorIs(t, store.Applies().WithTargetHeld(ctx, "apply_held_target_db", storage.DatabaseTypeVitess, "staging", func(context.Context) error {
			return sentinel
		}), sentinel, "the work's own error reaches the caller unchanged")

		require.Error(t, store.Applies().WithTargetHeld(ctx, "apply_held_target_db", storage.DatabaseTypeVitess, "", func(context.Context) error { return nil }),
			"a target without an environment cannot be held")
		require.Error(t, store.Applies().WithTargetHeld(ctx, "apply_held_target_db", storage.DatabaseTypeVitess, "staging", nil))
	})

	// Work that changes a target outside any apply asks first whether an apply
	// can still change it. A settled apply cannot; a stopped one can be started
	// again, and a settled parent whose operation is still under way can be
	// reopened by that operation's drive. Other targets do not count.
	t.Run("UnsettledWorkOnTarget", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "unsettled_work_db", storage.DatabaseTypeMySQL)
		unsettled := func() *storage.UnsettledWork {
			work, err := store.Applies().UnsettledWorkOnTarget(ctx, "Unsettled_Work_DB", "MySQL", "Staging")
			require.NoError(t, err)
			return work
		}

		CreateApplyWithStateEnvDeployment(t, store, lock, "apply_unsettled_completed", 941, state.Apply.Completed, "staging", "default")
		CreateApplyWithStateEnvDeployment(t, store, lock, "apply_unsettled_other_env", 942, state.Apply.Running, "production", "default")
		assert.Nil(t, unsettled(), "a settled apply and an apply in another environment leave the target settled")

		stopped := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_unsettled_stopped", 943, state.Apply.Stopped, "staging", "default")
		assert.Equal(t, &storage.UnsettledWork{ApplyIdentifier: "apply_unsettled_stopped", ApplyState: state.Apply.Stopped}, unsettled(),
			"a stopped apply can be started again")
		stopped.State = state.Apply.Cancelled
		require.NoError(t, store.Applies().Update(ctx, stopped))
		assert.Nil(t, unsettled())

		failed := &storage.Apply{
			ApplyIdentifier: "apply_unsettled_failed_rollout",
			LockID:          lock.ID,
			Database:        "unsettled_work_db",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Environment:     "staging",
			Deployment:      "default",
			State:           state.Apply.Failed,
		}
		_, err := store.Applies().CreateWithGroupedOperations(ctx, failed, []*storage.ApplyOperationWithTasks{
			{
				Operation: &storage.ApplyOperation{Deployment: "eu", OperationKey: "eu", State: state.ApplyOperation.Failed},
				Tasks:     []*storage.Task{newTask(failed, "task_apply_unsettled_eu", "users", time.Now())},
			},
			{
				Operation: &storage.ApplyOperation{Deployment: "us", OperationKey: "us", State: state.ApplyOperation.Running},
				Tasks:     []*storage.Task{newTask(failed, "task_apply_unsettled_us", "users", time.Now())},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, &storage.UnsettledWork{
			ApplyIdentifier:     "apply_unsettled_failed_rollout",
			ApplyState:          state.Apply.Failed,
			OperationDeployment: "us",
			OperationState:      state.ApplyOperation.Running,
		}, unsettled(), "a failed parent still holds the target while an operation runs")

		_, err = store.Applies().UnsettledWorkOnTarget(ctx, "unsettled_work_db", storage.DatabaseTypeMySQL, "")
		require.Error(t, err, "a target without an environment cannot be read")
	})

	dbErrorTests := map[string]func(t *testing.T, store storage.ApplyStore) error{
		"WithExclusiveTarget_DBError": func(t *testing.T, store storage.ApplyStore) error {
			return store.WithExclusiveTarget(t.Context(), &storage.Apply{
				ID:           1,
				Database:     "apply_exclusive_target_db",
				DatabaseType: storage.DatabaseTypeMySQL,
				Environment:  "staging",
				Deployment:   "primary",
			}, func(context.Context) error { return nil })
		},
		"Create_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.Create(t.Context(), &storage.Apply{})
			return err
		},
		"CreateWithTasks_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.CreateWithTasks(t.Context(), &storage.Apply{}, []*storage.Task{{}})
			return err
		},
		"CreateWithTasksAndOperations_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.CreateWithTasksAndOperations(t.Context(), &storage.Apply{}, []*storage.Task{{}}, []*storage.ApplyOperation{{}})
			return err
		},
		"CreateWithGroupedOperations_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.CreateWithGroupedOperations(t.Context(), &storage.Apply{}, []*storage.ApplyOperationWithTasks{{Operation: &storage.ApplyOperation{}}})
			return err
		},
		"AttachOperationWithTasks_DBError": func(t *testing.T, store storage.ApplyStore) error {
			return store.AttachOperationWithTasks(t.Context(), &storage.Apply{ID: 1}, &storage.ApplyOperation{}, []*storage.Task{{}})
		},
		"Get_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.Get(t.Context(), 1)
			return err
		},
		"GetByApplyIdentifier_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetByApplyIdentifier(t.Context(), "apply")
			return err
		},
		"GetByIdempotencyKey_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetByIdempotencyKey(t.Context(), "key")
			return err
		},
		"GetByPlan_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetByPlan(t.Context(), 1)
			return err
		},
		"GetByLock_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetByLock(t.Context(), 1)
			return err
		},
		"GetByLockAndPendingPlan_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetByLockAndPendingPlan(t.Context(), 1, "plan-p1")
			return err
		},
		"GetByDatabase_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetByDatabase(t.Context(), "db", storage.DatabaseTypeMySQL, "staging")
			return err
		},
		"GetLatestByDatabase_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetLatestByDatabase(t.Context(), "db", storage.DatabaseTypeMySQL, "staging")
			return err
		},
		"GetNextOnDeployment_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetNextOnDeployment(t.Context(), &storage.Apply{ID: 1, Database: "db", DatabaseType: storage.DatabaseTypePostgres, Environment: "staging"}, "primary")
			return err
		},
		"Update_DBError": func(t *testing.T, store storage.ApplyStore) error {
			return store.Update(t.Context(), &storage.Apply{ID: 1})
		},
		"UpdateDerivedState_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.UpdateDerivedState(t.Context(), 1, state.Apply.Pending, state.Apply.Running, "", nil, nil)
			return err
		},
		"GetRecent_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetRecent(t.Context(), storage.RecentAppliesFilter{Limit: 1})
			return err
		},
		"CountRecentByState_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.CountRecentByState(t.Context(), storage.RecentAppliesFilter{})
			return err
		},
		"GetInProgress_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetInProgress(t.Context())
			return err
		},
		"GetUnsettled_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetUnsettled(t.Context())
			return err
		},
		"WithTargetHeld_DBError": func(t *testing.T, store storage.ApplyStore) error {
			return store.WithTargetHeld(t.Context(), "apply_held_target_db", storage.DatabaseTypeVitess, "staging",
				func(context.Context) error { return nil })
		},
		"FindStuckPendingApplies_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.FindStuckPendingApplies(t.Context(), time.Minute, 1)
			return err
		},
		"ClaimApplyByID_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.ClaimApplyByID(t.Context(), 1, "driver")
			return err
		},
		"FindNextApplyForStopReconciliation_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.FindNextApplyForStopReconciliation(t.Context(), "driver")
			return err
		},
		"FindNextApplyForOperationProjection_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.FindNextApplyForOperationProjection(t.Context(), "driver")
			return err
		},
		"Heartbeat_DBError": func(t *testing.T, store storage.ApplyStore) error {
			return store.Heartbeat(t.Context(), 1)
		},
		"ReleaseClaim_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.ReleaseClaim(t.Context(), storage.ApplyLease{ApplyID: 1, Owner: "driver", Token: "token"})
			return err
		},
		"MarkStaleApplyRetryable_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.MarkStaleApplyRetryable(t.Context(), storage.StaleRetryableRequest{ApplyID: 1, OperationID: 1})
			return err
		},
		"SetRevertSkipped_DBError": func(t *testing.T, store storage.ApplyStore) error {
			return store.SetRevertSkipped(t.Context(), 1, time.Now())
		},
		"MarkSuperseded_DBError": func(t *testing.T, store storage.ApplyStore) error {
			return store.MarkSuperseded(t.Context(), 1, "apply_successor")
		},
		"CheckLease_DBError": func(t *testing.T, store storage.ApplyStore) error {
			return store.CheckLease(t.Context(), storage.ApplyLease{ApplyID: 1, Owner: "driver", Token: "token"})
		},
		"ExpireRetryable_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.ExpireRetryable(t.Context(), endedOperationStopTypes, 10)
			return err
		},
		"ListAppliesHeldByEndedOperation_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.ListAppliesHeldByEndedOperation(t.Context(), []string{storage.DatabaseTypeMySQL}, 10)
			return err
		},
		"SettleAppliesStoppedForEndedOperation_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.SettleAppliesStoppedForEndedOperation(t.Context(), 10)
			return err
		},
		"ExpireRetryableOperations_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.ExpireRetryableOperations(t.Context(), 10)
			return err
		},
		"FindMissingSummaryComment_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.FindMissingSummaryComment(t.Context(), 0, 10)
			return err
		},
		"FindTerminalWithInProgressCheck_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.FindTerminalWithInProgressCheck(t.Context(), 10)
			return err
		},
		"FindTerminalWithUnpublishedCheck_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.FindTerminalWithUnpublishedCheck(t.Context(), time.Minute, 0, 10)
			return err
		},
		"GetByPR_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.GetByPR(t.Context(), "org/repo", 1)
			return err
		},
		"ExistsForDatabaseHead_DBError": func(t *testing.T, store storage.ApplyStore) error {
			_, err := store.ExistsForDatabaseHead(t.Context(), "org/repo", 1, "db", storage.DatabaseTypeMySQL, "head")
			return err
		},
	}
	for name, test := range dbErrorTests {
		t.Run(name, func(t *testing.T) {
			require.Error(t, test(t, h.NewUnreachableStorage(t).Applies()))
		})
	}
}

// createStaleRunningApply creates a running apply whose driver handed its lease
// back, so its heartbeat is stale and it holds no lease. The returned apply
// carries the token that driver held.
func createStaleRunningApply(t *testing.T, store storage.Storage, lock *storage.Lock, identifier string, planID int64) *storage.Apply {
	t.Helper()
	claimed := CreateClaimedApply(t, store, lock, identifier, planID, "driver-gone")
	released, err := store.Applies().ReleaseClaim(t.Context(), claimed.Lease())
	require.NoError(t, err)
	require.True(t, released)
	return claimed
}

// createStaleRunningApplyWithOperation creates a running apply with one running
// operation, both claimed by a driver that handed the leases back, so both are
// stale and unleased. The returned rows carry the tokens that driver held.
func createStaleRunningApplyWithOperation(t *testing.T, store storage.Storage, lock *storage.Lock, identifier string, planID int64) (*storage.Apply, *storage.ApplyOperation) {
	t.Helper()
	ctx := t.Context()
	apply := CreateApplyWithStateAndEnv(t, store, lock, identifier, planID, state.Apply.Pending, "production")
	operationID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: apply.ID, Deployment: "region-a", OperationKey: "schema"})
	require.NoError(t, err)

	op, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-gone")
	require.NoError(t, err)
	require.NotNil(t, op, "the pending operation under an active parent must be claimable")
	require.Equal(t, operationID, op.ID)
	claimed, err := store.Applies().ClaimApplyByID(ctx, apply.ID, "driver-gone")
	require.NoError(t, err)
	require.NotNil(t, claimed, "a pending apply with an operation row must be claimable")

	released, err := store.ApplyOperations().ReleaseClaim(ctx, storage.OperationLease{ApplyID: apply.ID, OperationID: op.ID, Owner: op.LeaseOwner, Token: op.LeaseToken})
	require.NoError(t, err)
	require.True(t, released)
	released, err = store.Applies().ReleaseClaim(ctx, claimed.Lease())
	require.NoError(t, err)
	require.True(t, released)
	return claimed, op
}

// createDrivenSingleOperationApply creates a production apply on region-a with
// one operation, claims both the way a single-operation drive does, and
// returns them with a context carrying both leases.
func createDrivenSingleOperationApply(t *testing.T, store storage.Storage, lock *storage.Lock, identifier string, planID int64) (*storage.Apply, *storage.ApplyOperation, context.Context) {
	t.Helper()
	ctx := t.Context()
	apply := CreateApplyWithStateEnvDeployment(t, store, lock, identifier, planID, state.Apply.Pending, "production", "region-a")
	operationID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: apply.ID, Deployment: "region-a", OperationKey: "schema"})
	require.NoError(t, err)

	op, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
	require.NoError(t, err)
	require.NotNil(t, op, "the pending operation under an active parent must be claimable")
	require.Equal(t, operationID, op.ID)
	claimed, err := store.Applies().ClaimApplyByID(ctx, apply.ID, "driver-a")
	require.NoError(t, err)
	require.NotNil(t, claimed, "a pending apply with an operation row must be claimable")

	stored, err := store.Applies().Get(ctx, apply.ID)
	require.NoError(t, err)
	require.NotNil(t, stored)
	claimed.State = stored.State

	driveCtx := storage.WithApplyLease(ctx, claimed.Lease())
	driveCtx = storage.WithOperationLease(driveCtx, storage.OperationLease{ApplyID: apply.ID, OperationID: op.ID, Owner: op.LeaseOwner, Token: op.LeaseToken})
	return claimed, op, driveCtx
}

// createApplyOnDeployment creates a pending production apply on one deployment of
// the lock's database and returns the storage error, so a test can assert whether
// the one-active-apply check admits it.
func createApplyOnDeployment(t *testing.T, store storage.Storage, lock *storage.Lock, identifier string, planID int64, deployment string) error {
	t.Helper()
	_, err := store.Applies().Create(t.Context(), &storage.Apply{
		ApplyIdentifier: identifier,
		LockID:          lock.ID,
		PlanID:          planID,
		Database:        lock.DatabaseName,
		DatabaseType:    lock.DatabaseType,
		Repository:      lock.Repository,
		PullRequest:     lock.PullRequest,
		Environment:     "production",
		Deployment:      deployment,
		Engine:          storage.EngineForType(lock.DatabaseType),
		State:           state.Apply.Pending,
	})
	return err
}

// createApplyTakingOver creates a pending staging apply with one task and one
// operation that takes over the stopped applies named by takesOver, returning the
// storage error so a test can assert whether the create committed.
func createApplyTakingOver(t *testing.T, store storage.Storage, lock *storage.Lock, identifier string, planID int64, takesOver ...int64) (*storage.Apply, error) {
	t.Helper()
	apply := &storage.Apply{
		ApplyIdentifier:   identifier,
		LockID:            lock.ID,
		PlanID:            planID,
		Database:          lock.DatabaseName,
		DatabaseType:      lock.DatabaseType,
		Repository:        lock.Repository,
		PullRequest:       lock.PullRequest,
		Environment:       "staging",
		Deployment:        "default",
		Engine:            storage.EngineForType(lock.DatabaseType),
		State:             state.Apply.Pending,
		TakesOverApplyIDs: takesOver,
	}
	task := newTask(apply, "task_"+identifier, "users", time.Now())
	op := &storage.ApplyOperation{Deployment: "default", OperationKey: "default", State: state.ApplyOperation.Pending}
	id, err := store.Applies().CreateWithTasksAndOperations(t.Context(), apply, []*storage.Task{task}, []*storage.ApplyOperation{op})
	if err != nil {
		return nil, err
	}
	apply.ID = id
	return apply, nil
}

// attachOperationTakingOver attaches one operation and one task to apply, and
// asks the attach to stamp the stopped applies named by takesOver as taken over
// by apply. It returns the storage error so a test can assert whether the attach
// committed.
func attachOperationTakingOver(t *testing.T, store storage.Storage, apply *storage.Apply, operationKey string, takesOver ...int64) error {
	t.Helper()
	apply.TakesOverApplyIDs = takesOver
	operation := &storage.ApplyOperation{Deployment: "default", OperationKey: operationKey, State: state.ApplyOperation.Pending}
	task := newTask(apply, "task_"+operationKey, "users", time.Now())
	return store.Applies().AttachOperationWithTasks(t.Context(), apply, operation, []*storage.Task{task})
}

// createManifestGeneration creates the first dispatch of a deployment-keyed
// generation on the lock's "default" production deployment: an apply declaring
// the manifest, with one attached operation for target-002 and one task, in
// the given states.
func createManifestGeneration(t *testing.T, store storage.Storage, lock *storage.Lock, identifier string, planID int64, manifest []string, opState, taskState string) *storage.Apply {
	t.Helper()
	apply, err := createManifestGenerationErr(t, store, lock, identifier, planID, manifest, opState, taskState)
	require.NoError(t, err)
	return apply
}

func createManifestGenerationErr(t *testing.T, store storage.Storage, lock *storage.Lock, identifier string, planID int64, manifest []string, opState, taskState string) (*storage.Apply, error) {
	t.Helper()
	apply := &storage.Apply{
		ApplyIdentifier:       identifier,
		LockID:                lock.ID,
		PlanID:                planID,
		Database:              lock.DatabaseName,
		DatabaseType:          lock.DatabaseType,
		Repository:            lock.Repository,
		PullRequest:           lock.PullRequest,
		Environment:           "production",
		Deployment:            "default",
		Engine:                storage.EngineForType(lock.DatabaseType),
		State:                 state.Apply.Pending,
		ExpectedOperationKeys: manifest,
	}
	task := newTask(apply, "task_"+identifier, "users", time.Now())
	task.State = taskState
	op := &storage.ApplyOperation{Deployment: "default", OperationKey: "target-002", Target: "target-002", State: opState}
	id, err := store.Applies().CreateWithTasksAndOperations(t.Context(), apply, []*storage.Task{task}, []*storage.ApplyOperation{op})
	if err != nil {
		return nil, err
	}
	apply.ID = id
	return apply, nil
}

// registeredApplyStates returns every state in the apply state registry, so a
// test that sweeps it covers a state the moment it is added.
func registeredApplyStates(t *testing.T) []string {
	t.Helper()
	v := reflect.ValueOf(state.Apply)
	states := make([]string, 0, v.NumField())
	for i := 0; i < v.NumField(); i++ {
		value := v.Field(i).String()
		require.NotEmptyf(t, value, "state.Apply.%s is empty", v.Type().Field(i).Name)
		states = append(states, value)
	}
	return states
}

// testApplyPlanCommentIDRoundTrips checks that an apply records the plan
// comment it acted on, and plan comment clean-up reads it back from the PR's
// applies. Both create paths store it, and an apply that records none reads
// back as zero, which clean-up treats as not recorded.
func testApplyPlanCommentIDRoundTrips(t *testing.T, h Harness) {
	ctx := t.Context()
	store := h.NewStorage(t)
	apply := func(id, environment string, planCommentID int64) *storage.Apply {
		return &storage.Apply{
			ApplyIdentifier: id,
			PlanCommentID:   planCommentID,
			PlanID:          40,
			Database:        "plan_comment_orders",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Repository:      "org/plan-comment-record",
			PullRequest:     125,
			Environment:     environment,
			Deployment:      "default",
			Engine:          storage.EngineSpirit,
			State:           state.Apply.Completed,
		}
	}
	createdID, err := store.Applies().Create(ctx, apply("apply_records_comment", "staging", 7001))
	require.NoError(t, err)
	_, err = store.Applies().CreateWithTasks(ctx, apply("apply_records_comment_with_tasks", "production", 7002), nil)
	require.NoError(t, err)
	_, err = store.Applies().Create(ctx, apply("apply_records_no_comment", "sandbox", 0))
	require.NoError(t, err)

	created, err := store.Applies().Get(ctx, createdID)
	require.NoError(t, err)
	require.NotNil(t, created)
	assert.Equal(t, int64(7001), created.PlanCommentID)

	byPR, err := store.Applies().GetByPR(ctx, "org/plan-comment-record", 125)
	require.NoError(t, err)
	recorded := map[string]int64{}
	for _, a := range byPR {
		recorded[a.ApplyIdentifier] = a.PlanCommentID
	}
	assert.Equal(t, map[string]int64{
		"apply_records_comment":            7001,
		"apply_records_comment_with_tasks": 7002,
		"apply_records_no_comment":         0,
	}, recorded)
}
