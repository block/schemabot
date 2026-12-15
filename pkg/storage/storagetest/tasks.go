package storagetest

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// TestTasks runs the behavioral parity suite for storage.TaskStore.
func TestTasks(t *testing.T, h Harness) {
	t.Run("IdentityKeys_AreCaseInsensitive", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_mixed_case_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_mixed_case", 810)
		task := newTask(apply, "task_mixed_case", "CaseSensitiveTable", time.Now().UTC().Truncate(time.Second))
		task.Database = "MixedCase_DB"
		task.DatabaseType = "MySQL"
		task.Repository = "MixedCase/Sample-Repo"
		task.PullRequest = 813
		task.Environment = "StAgInG"
		id, err := store.Tasks().Create(ctx, task)
		require.NoError(t, err)
		require.Equal(t, "mixedcase_db", task.Database)
		require.Equal(t, "mysql", task.DatabaseType)
		require.Equal(t, "mixedcase/sample-repo", task.Repository)
		require.Equal(t, "staging", task.Environment)

		byDatabase, err := store.Tasks().GetByDatabase(ctx, "MIXEDCASE_DB")
		require.NoError(t, err)
		require.Len(t, byDatabase, 1)
		assert.Equal(t, id, byDatabase[0].ID)
		assert.Equal(t, "mixedcase_db", byDatabase[0].Database)
		assert.Equal(t, "mysql", byDatabase[0].DatabaseType)
		assert.Equal(t, "mixedcase/sample-repo", byDatabase[0].Repository)
		assert.Equal(t, "staging", byDatabase[0].Environment)
		assert.Equal(t, "CaseSensitiveTable", byDatabase[0].TableName)

		byPR, err := store.Tasks().GetByPR(ctx, "MIXEDCASE/SAMPLE-REPO", 813)
		require.NoError(t, err)
		require.Len(t, byPR, 1)
		assert.Equal(t, id, byPR[0].ID)

		listed, err := store.Tasks().List(ctx, storage.TaskFilter{
			Repository: "mixedCASE/sample-REPO", PullRequest: 813, IncludeCompleted: true,
		})
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, id, listed[0].ID)

		owners, err := store.Tasks().FindTableOwners(ctx, storage.TableRef{
			Database: "MIXEDCASE_DB", DatabaseType: "MYSQL", Environment: "STAGING", TableName: "CaseSensitiveTable",
		})
		require.NoError(t, err)
		require.Len(t, owners, 1)
		assert.Equal(t, "mixedcase/sample-repo", owners[0].Repository)
		assert.Equal(t, 813, owners[0].PullRequest)
	})

	// A PostgreSQL set of new objects is stored as one task under its first
	// table, so the lookup for a later table of the set finds the pull request
	// that created it as well as the ones that changed it directly. A task that
	// only mentions the table, such as a foreign key to it, is not an owner,
	// and neither is a set stored in another environment.
	t.Run("FindTableOwners_FindsATableCreatedInASetOfNewObjects", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_set_owner_db", storage.DatabaseTypePostgres)
		apply := CreateApply(t, store, lock, "apply_task_set_owner", 830)
		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)

		createOwned := func(identifier, table, environment string, pr int, ddl string, createdAt time.Time) {
			task := newTask(apply, identifier, table, createdAt)
			task.Repository = "octocat/hello-world"
			task.PullRequest = pr
			task.Environment = environment
			task.State = state.Task.Completed
			task.DDL = ddl
			task.DDLAction = "create"
			_, err := store.Tasks().Create(ctx, task)
			require.NoError(t, err)
		}
		const set = `CREATE TYPE app.order_status AS ENUM ('new', 'paid');
CREATE TABLE app.orders (id bigint PRIMARY KEY, status app.order_status NOT NULL);
CREATE INDEX orders_status_idx ON app.orders (status);
CREATE TABLE app.refunds (id bigint PRIMARY KEY, status app.order_status NOT NULL);`
		createOwned("task_set_owner_set", "orders", "staging", 831, set, base)
		createOwned("task_set_owner_other_env", "orders", "production", 832, set, base.Add(time.Minute))
		createOwned("task_set_owner_reference", "refund_notes", "staging", 833,
			"CREATE TABLE app.refund_notes (id bigint PRIMARY KEY, refund_id bigint REFERENCES app.refunds (id))", base.Add(2*time.Minute))
		createOwned("task_set_owner_direct", "refunds", "staging", 834,
			"ALTER TABLE app.refunds ADD COLUMN note text", base.Add(3*time.Minute))

		owners, err := store.Tasks().FindTableOwners(ctx, storage.TableRef{
			Database: apply.Database, DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", TableName: "refunds",
		})
		require.NoError(t, err)
		require.Len(t, owners, 2)
		assert.Equal(t, 834, owners[0].PullRequest, "the pull request seen most recently comes first")
		assert.WithinDuration(t, base.Add(3*time.Minute), owners[0].LastSeen, time.Second)
		assert.Equal(t, 831, owners[1].PullRequest, "the set that created the table owns it")
		assert.WithinDuration(t, base, owners[1].LastSeen, time.Second)

		owners, err = store.Tasks().FindTableOwners(ctx, storage.TableRef{
			Database: apply.Database, DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", TableName: "orders",
		})
		require.NoError(t, err)
		require.Len(t, owners, 1, "the set's first table is found by its own name, once")
		assert.Equal(t, 831, owners[0].PullRequest)
	})

	// New tables a foreign key connects are stored as one set with no enum
	// type, under the first table. The lookup for a later table of the set
	// finds the pull request that created it.
	t.Run("FindTableOwners_FindsATableCreatedInASetWithNoType", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_set_no_type_db", storage.DatabaseTypePostgres)
		apply := CreateApply(t, store, lock, "apply_task_set_no_type", 860)
		task := newTask(apply, "task_set_no_type", "categories", time.Now().UTC().Truncate(time.Second))
		task.Repository = "octocat/hello-world"
		task.PullRequest = 861
		task.Environment = "staging"
		task.DDL = `CREATE TABLE app.categories (id bigint PRIMARY KEY);
CREATE TABLE app.posts (id bigint PRIMARY KEY, category_id bigint REFERENCES app.categories (id));
CREATE INDEX posts_category_id_idx ON app.posts (category_id);`
		_, err := store.Tasks().Create(ctx, task)
		require.NoError(t, err)

		owners, err := store.Tasks().FindTableOwners(ctx, storage.TableRef{
			Database: apply.Database, DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", TableName: "posts",
		})
		require.NoError(t, err)
		require.Len(t, owners, 1)
		assert.Equal(t, 861, owners[0].PullRequest)
	})

	// A table whose name has to be quoted in the DDL, with a capital letter and
	// a double quote in it, is found in the set that created it.
	t.Run("FindTableOwners_FindsAQuotedTableCreatedInASetOfNewObjects", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_set_quoted_db", storage.DatabaseTypePostgres)
		apply := CreateApply(t, store, lock, "apply_task_set_quoted", 850)
		task := newTask(apply, "task_set_quoted", "orders", time.Now().UTC().Truncate(time.Second))
		task.Repository = "octocat/hello-world"
		task.PullRequest = 851
		task.Environment = "staging"
		task.DDL = `CREATE TYPE app.order_status AS ENUM ('new');
CREATE TABLE app.orders (id bigint PRIMARY KEY, status app.order_status);
CREATE TABLE app."Refund""Items" (id bigint PRIMARY KEY, status app.order_status);`
		_, err := store.Tasks().Create(ctx, task)
		require.NoError(t, err)

		owners, err := store.Tasks().FindTableOwners(ctx, storage.TableRef{
			Database: apply.Database, DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", TableName: `Refund"Items`,
		})
		require.NoError(t, err)
		require.Len(t, owners, 1)
		assert.Equal(t, 851, owners[0].PullRequest)
	})

	// The candidate bound counts pull requests, and only tasks that create a
	// type and a table: re-applies of one pull request whose set only holds a
	// foreign key to the table, and a standalone CREATE TYPE that names it, do
	// not crowd out the set that created it.
	t.Run("FindTableOwners_BoundsCandidateSetsByPullRequest", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_set_bound_db", storage.DatabaseTypePostgres)
		apply := CreateApply(t, store, lock, "apply_task_set_bound", 860)
		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		createSet(t, store, apply, "task_set_bound_creator", 862, base, `CREATE TYPE app.refund_kind AS ENUM ('new');
CREATE TABLE app.refunds (id bigint PRIMARY KEY, kind app.refund_kind);`)
		createSet(t, store, apply, "task_set_bound_type", 863, base.Add(time.Second),
			"CREATE TYPE app.refunds_kind AS ENUM ('new')")
		for i := range storage.NewObjectSetCandidateLimit + 1 {
			createSet(t, store, apply, fmt.Sprintf("task_set_bound_%d", i), 861, base.Add(time.Duration(i+2)*time.Second),
				referencingSet(i))
		}

		owners, err := store.Tasks().FindTableOwners(ctx, storage.TableRef{
			Database: apply.Database, DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", TableName: "refunds",
		})
		require.NoError(t, err)
		require.Len(t, owners, 1)
		assert.Equal(t, 862, owners[0].PullRequest)
	})

	// More pull requests with a candidate set than the lookup reads is not an
	// error: it reads the most recent ones, so a busy table's later plans still
	// resolve its owners.
	t.Run("FindTableOwners_ReadsTheMostRecentCandidatePullRequests", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_set_window_db", storage.DatabaseTypePostgres)
		apply := CreateApply(t, store, lock, "apply_task_set_window", 865)
		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		for i := range storage.NewObjectSetCandidateLimit + 1 {
			createSet(t, store, apply, fmt.Sprintf("task_set_window_%d", i), 1000+i, base.Add(time.Duration(i)*time.Second),
				referencingSet(i))
		}
		createSet(t, store, apply, "task_set_window_creator", 866, base.Add(time.Hour), `CREATE TYPE app.refund_kind AS ENUM ('new');
CREATE TABLE app.refunds (id bigint PRIMARY KEY, kind app.refund_kind);`)

		owners, err := store.Tasks().FindTableOwners(ctx, storage.TableRef{
			Database: apply.Database, DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", TableName: "refunds",
		})
		require.NoError(t, err)
		require.Len(t, owners, 1)
		assert.Equal(t, 866, owners[0].PullRequest)
	})

	// A stored DDL that creates a type and a table and cannot be read as a set
	// of new objects counts its pull request as an owner, rather than missing
	// the pull request that created the table or failing every later lookup.
	t.Run("FindTableOwners_CountsAnUnreadableSetAsAnOwner", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_set_owner_bad_db", storage.DatabaseTypePostgres)
		apply := CreateApply(t, store, lock, "apply_task_set_owner_bad", 840)
		createSet(t, store, apply, "task_set_owner_bad", 841, time.Now().UTC().Truncate(time.Second),
			"CREATE TYPE app.order_status AS ENUM ('new'); CREATE TABLE billing.refunds (id bigint PRIMARY KEY);")

		owners, err := store.Tasks().FindTableOwners(ctx, storage.TableRef{
			Database: apply.Database, DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", TableName: "refunds",
		})
		require.NoError(t, err)
		require.Len(t, owners, 1)
		assert.Equal(t, 841, owners[0].PullRequest)
	})

	// GetNonTerminalByDatabase returns every task of the database whose stored
	// state is not one of the four finished states, and no other database's
	// tasks. Work that is running, waiting, stopped or waiting for a retry comes
	// back, and so does a state this build does not know.
	t.Run("GetNonTerminalByDatabase_ReturnsEveryStateExceptTheFinishedOnes", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_non_terminal_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_non_terminal", 820)
		otherLock := CreateLock(t, store, "task_non_terminal_other_db", storage.DatabaseTypeMySQL)
		otherApply := CreateApply(t, store, otherLock, "apply_task_non_terminal_other", 821)
		createdAt := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)

		// The states in which a task is finished for good. Every other state in
		// the registry is unsettled work, the resting states stopped and
		// failed_retryable included.
		finished := []string{state.Task.Completed, state.Task.Failed, state.Task.Reverted, state.Task.Cancelled}
		const (
			unknownState = "state_from_a_newer_build"
			// An engine's own name for a finished schema change. Reads report it
			// as completed, but the stored value is not one of the finished states.
			engineNameForCompleted = "complete"
		)
		identifierFor := func(taskState string) string { return "task_non_terminal_" + taskState }

		var want []string
		for _, taskState := range append(registeredTaskStates(t), unknownState, engineNameForCompleted) {
			task := newTask(apply, identifierFor(taskState), "table_"+taskState, createdAt)
			task.State = taskState
			_, err := store.Tasks().Create(ctx, task)
			require.NoError(t, err)
			if !slices.Contains(finished, taskState) {
				want = append(want, identifierFor(taskState))
			}
		}
		other := newTask(otherApply, "task_non_terminal_other_running", "other_table", createdAt)
		other.State = state.Task.Running
		_, err := store.Tasks().Create(ctx, other)
		require.NoError(t, err)

		got, err := store.Tasks().GetNonTerminalByDatabase(ctx, "TASK_NON_TERMINAL_DB")
		require.NoError(t, err)
		readState := make(map[string]string, len(got))
		gotIdentifiers := make([]string, 0, len(got))
		for _, task := range got {
			assert.Equal(t, "task_non_terminal_db", task.Database)
			readState[task.TaskIdentifier] = task.State
			gotIdentifiers = append(gotIdentifiers, task.TaskIdentifier)
		}
		assert.ElementsMatch(t, want, gotIdentifiers)
		// A task read back reports an unknown state as running, so the row
		// stays visible and keeps blocking rather than reading as settled.
		assert.Equal(t, state.Task.Running, readState[identifierFor(unknownState)])
		// The filter compares the stored value, so this row is returned even
		// though it reads back as completed. A caller that acts only on
		// unsettled work checks the state it reads.
		assert.Equal(t, state.Task.Completed, readState[identifierFor(engineNameForCompleted)])

		none, err := store.Tasks().GetNonTerminalByDatabase(ctx, "task_non_terminal_missing_db")
		require.NoError(t, err)
		assert.Empty(t, none)
	})

	// GetNonTerminalByDatabase returns tasks newest first. The tasks of one
	// apply are created within the same second, so among tasks that share a
	// creation time the one created later comes first.
	t.Run("GetNonTerminalByDatabase_OrdersNewestFirstThenLatestCreated", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_non_terminal_order_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_non_terminal_order", 822)
		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)

		// Listed in the order the tasks are created, which is not the order of
		// their creation times: the newest task is created second.
		tasks := []struct {
			identifier string
			createdAt  time.Time
		}{
			{"task_order_oldest", base},
			{"task_order_newest", base.Add(2 * time.Minute)},
			{"task_order_same_second_created_first", base.Add(time.Minute)},
			{"task_order_same_second_created_second", base.Add(time.Minute)},
		}
		for _, tt := range tasks {
			task := newTask(apply, tt.identifier, "table_"+tt.identifier, tt.createdAt)
			task.State = state.Task.Running
			_, err := store.Tasks().Create(ctx, task)
			require.NoError(t, err)
		}

		got, err := store.Tasks().GetNonTerminalByDatabase(ctx, "task_non_terminal_order_db")
		require.NoError(t, err)
		gotIdentifiers := make([]string, 0, len(got))
		for _, task := range got {
			gotIdentifiers = append(gotIdentifiers, task.TaskIdentifier)
		}
		assert.Equal(t, []string{
			"task_order_newest",
			"task_order_same_second_created_second",
			"task_order_same_second_created_first",
			"task_order_oldest",
		}, gotIdentifiers)
	})

	// A task's planned table size and row count are written once when the
	// task is created and read back with it. Progress updates rewrite the
	// task's live figures but never the plan's estimates, so a drive that does
	// not carry them cannot clear them.
	t.Run("PlanEstimates_WrittenAtCreate_SurvivesUpdate", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_bytes_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_bytes", 902)
		now := time.Now().UTC().Truncate(time.Second)

		sized := newTask(apply, "task_bytes_sized", "orders", now)
		bytes := int64(23_400_000_000)
		sized.EstimatedBytes = &bytes
		rows := int64(48_200_000)
		sized.EstimatedRows = &rows
		_, err := store.Tasks().Create(ctx, sized)
		require.NoError(t, err)
		unsized := newTask(apply, "task_bytes_unsized", "users", now)
		_, err = store.Tasks().Create(ctx, unsized)
		require.NoError(t, err)

		got, err := store.Tasks().Get(ctx, sized.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, got)
		require.NotNil(t, got.EstimatedBytes)
		assert.Equal(t, bytes, *got.EstimatedBytes)
		require.NotNil(t, got.EstimatedRows)
		assert.Equal(t, rows, *got.EstimatedRows)

		got.EstimatedBytes = nil
		got.EstimatedRows = nil
		got.State = state.Task.Running
		got.RowsCopied = 500
		got.RowsTotal = 1000
		require.NoError(t, store.Tasks().Update(ctx, got))
		updated, err := store.Tasks().Get(ctx, sized.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, updated)
		assert.Equal(t, int64(500), updated.RowsCopied)
		require.NotNil(t, updated.EstimatedBytes, "a progress update never clears the planned size")
		assert.Equal(t, bytes, *updated.EstimatedBytes)
		require.NotNil(t, updated.EstimatedRows, "a progress update never clears the planned row count")
		assert.Equal(t, rows, *updated.EstimatedRows)

		gotUnsized, err := store.Tasks().Get(ctx, unsized.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, gotUnsized)
		assert.Nil(t, gotUnsized.EstimatedBytes, "a task created without an estimate reads back without one")
		assert.Nil(t, gotUnsized.EstimatedRows, "a task created without a row estimate reads back without one")
	})

	// A task's plan change ordinal is written once, when the task is created,
	// and read back with it. A task created without one reads back as 0, and
	// a progress update never changes it.
	t.Run("PlanChangeOrdinal_WrittenAtCreate_SurvivesUpdate", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_ordinal_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_ordinal", 903)
		now := time.Now().UTC().Truncate(time.Second)

		cleanup := newTask(apply, "task_ordinal_cleanup", "notes", now)
		cleanup.PlanChangeOrdinal = 5
		_, err := store.Tasks().Create(ctx, cleanup)
		require.NoError(t, err)
		legacy := newTask(apply, "task_ordinal_legacy", "users", now)
		_, err = store.Tasks().Create(ctx, legacy)
		require.NoError(t, err)

		got, err := store.Tasks().Get(ctx, cleanup.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, 5, got.PlanChangeOrdinal)

		got.PlanChangeOrdinal = 0
		got.State = state.Task.Running
		require.NoError(t, store.Tasks().Update(ctx, got))
		updated, err := store.Tasks().Get(ctx, cleanup.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, updated)
		assert.Equal(t, state.Task.Running, updated.State)
		assert.Equal(t, 5, updated.PlanChangeOrdinal, "a progress update never changes which change the task runs")

		gotLegacy, err := store.Tasks().Get(ctx, legacy.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, gotLegacy)
		assert.Zero(t, gotLegacy.PlanChangeOrdinal)
	})

	// A DROP task records the copies its statement moved into pending drops.
	// A task reads back with every copy in the order it was written, a task
	// that moved nothing reads back with none, and a later write that carries
	// no copies, such as a stale progress write, keeps the recorded ones.
	t.Run("MovedCopies_RecordedByUpdate_SurviveAWriteWithoutThem", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_moved_copies_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_moved_copies", 904)
		now := time.Now().UTC().Truncate(time.Second)

		drop := newTask(apply, "task_moved_copies_drop", "orders", now)
		_, err := store.Tasks().Create(ctx, drop)
		require.NoError(t, err)
		untouched := newTask(apply, "task_moved_copies_none", "users", now)
		_, err = store.Tasks().Create(ctx, untouched)
		require.NoError(t, err)

		copies := []engine.MovedCopy{
			{SourceNamespace: "app", SourceTable: "orders", QuarantineNamespace: "_schemabot_pending_drops", QuarantineTable: "_orders_20261212T010203", DropID: "drop_orders", QuarantinedAt: now, ExpiresAt: now.Add(7 * 24 * time.Hour)},
			{SourceNamespace: "app", SourceTable: "orders", QuarantineNamespace: "_schemabot_pending_drops", QuarantineTable: "_orders_20261212T010305"},
		}
		got, err := store.Tasks().Get(ctx, drop.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Empty(t, got.MovedCopies)
		got.State = state.Task.Completed
		got.MovedCopies = copies
		require.NoError(t, store.Tasks().Update(ctx, got))

		recorded, err := store.Tasks().Get(ctx, drop.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, recorded)
		assertMovedCopies(t, copies, recorded.MovedCopies)

		recorded.MovedCopies = nil
		recorded.State = state.Task.Failed
		require.NoError(t, store.Tasks().Update(ctx, recorded))
		kept, err := store.Tasks().Get(ctx, drop.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, kept)
		assert.Equal(t, state.Task.Failed, kept.State)
		assertMovedCopies(t, copies, kept.MovedCopies)

		gotUntouched, err := store.Tasks().Get(ctx, untouched.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, gotUntouched)
		assert.Empty(t, gotUntouched.MovedCopies)
	})

	t.Run("Create_Get_Update", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_crud_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_crud", 901)

		missing, err := store.Tasks().Get(ctx, "task_missing")
		require.NoError(t, err)
		assert.Nil(t, missing)

		created := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		task := newTask(apply, "task_crud", "users", created)
		task.Options = []byte(`{"lock_wait_timeout":10}`)
		id, err := store.Tasks().Create(ctx, task)
		require.NoError(t, err)
		require.Positive(t, id)

		got, err := store.Tasks().Get(ctx, task.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, id, got.ID)
		assert.Equal(t, apply.ID, got.ApplyID)
		assert.Equal(t, apply.PlanID, got.PlanID)
		assert.Equal(t, "task_crud_db", got.Database)
		assert.Equal(t, storage.DatabaseTypeMySQL, got.DatabaseType)
		assert.Equal(t, storage.EngineSpirit, got.Engine)
		assert.Equal(t, "org/repo", got.Repository)
		assert.Equal(t, 123, got.PullRequest)
		assert.Equal(t, "staging", got.Environment)
		assert.Equal(t, "task_crud_db", got.Namespace)
		assert.Equal(t, "users", got.TableName)
		assert.Empty(t, got.Shard)
		assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", got.DDL)
		assert.Equal(t, "alter", got.DDLAction)
		assert.JSONEq(t, `{"lock_wait_timeout":10}`, string(got.Options))
		assert.WithinDuration(t, created, got.CreatedAt, time.Second)

		started := created.Add(time.Minute)
		completed := started.Add(2 * time.Minute)
		got.State = state.Task.Completed
		got.Attempt = 2
		got.RowsCopied = 950
		got.RowsTotal = 1000
		got.ProgressPercent = 95
		got.ETASeconds = 12
		got.ChecksumRowsChecked = 800
		got.ChecksumRowsTotal = 1000
		got.Throttled = true
		got.ThrottleReason = "replica lag"
		got.CutoverAttempts = 3
		got.ConstraintsRemoved = true
		got.IsInstant = true
		got.EngineMigrationID = "engine-task-1"
		got.DDL = "ALTER TABLE `app_b`.`users` ADD COLUMN `email` varchar(255)"
		got.StartedAt = &started
		got.CompletedAt = &completed
		require.NoError(t, store.Tasks().Update(ctx, got))

		updated, err := store.Tasks().Get(ctx, task.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, updated)
		assert.Equal(t, state.Task.Completed, updated.State)
		assert.Equal(t, 2, updated.Attempt)
		assert.Equal(t, int64(950), updated.RowsCopied)
		assert.Equal(t, int64(1000), updated.RowsTotal)
		assert.Equal(t, 95, updated.ProgressPercent)
		assert.Equal(t, 12, updated.ETASeconds)
		assert.Equal(t, int64(800), updated.ChecksumRowsChecked)
		assert.Equal(t, int64(1000), updated.ChecksumRowsTotal)
		assert.True(t, updated.Throttled)
		assert.Equal(t, "replica lag", updated.ThrottleReason)
		assert.Equal(t, 3, updated.CutoverAttempts)
		assert.True(t, updated.ConstraintsRemoved)
		assert.True(t, updated.IsInstant)
		assert.Equal(t, "engine-task-1", updated.EngineMigrationID)
		assert.Equal(t, "ALTER TABLE `app_b`.`users` ADD COLUMN `email` varchar(255)", updated.DDL,
			"a task's statement follows Update so an adopted deployment rendering survives the next read")
		assert.Equal(t, "alter", updated.DDLAction)
		require.NotNil(t, updated.StartedAt)
		assert.WithinDuration(t, started, *updated.StartedAt, time.Second)
		require.NotNil(t, updated.CompletedAt)
		assert.WithinDuration(t, completed, *updated.CompletedAt, time.Second)
	})

	t.Run("GetByApplyID_CreationOrderAndIsolation", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_order_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_order", 902)
		other := CreateApplyWithStateAndEnv(t, store, lock, "apply_task_order_other", 903, state.Apply.Completed, "production")
		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)

		for _, task := range []*storage.Task{
			newTask(apply, "task_order_products", "products", base.Add(2*time.Second)),
			newTask(apply, "task_order_users", "users", base),
			newTask(apply, "task_order_orders", "orders", base.Add(time.Second)),
			newTask(apply, "task_order_accounts", "accounts", base.Add(time.Second)),
			newTask(other, "task_order_other", "other", base.Add(2*time.Second)),
		} {
			_, err := store.Tasks().Create(ctx, task)
			require.NoError(t, err)
		}

		tasks, err := store.Tasks().GetByApplyID(ctx, apply.ID)
		require.NoError(t, err)
		require.Len(t, tasks, 4)
		assert.Equal(t, []string{"task_order_users", "task_order_orders", "task_order_accounts", "task_order_products"}, taskIdentifiers(tasks),
			"same-second tasks must order by id ascending")

		count, err := store.Tasks().CountByApplyID(ctx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, int64(4), count)
	})

	t.Run("GetByApplyID_ShardScopedDriveTasksAndUnfilteredCount", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_shard_db", storage.DatabaseTypeStrata)
		apply := CreateApply(t, store, lock, "apply_task_shard", 905)
		created := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)

		namespace, shard, table := "commerce", "-80", "users"
		opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID:       apply.ID,
			Deployment:    "region-a",
			OperationKey:  storage.ShardOperationKey(namespace, shard, table),
			OperationKind: storage.ApplyOperationKindWork,
			Target:        apply.Database,
		})
		require.NoError(t, err)

		matched := newTask(apply, "task_shard_matched", table, created)
		matched.ApplyOperationID = &opID
		matched.Namespace = namespace
		matched.Shard = shard
		_, err = store.Tasks().Create(ctx, matched)
		require.NoError(t, err)

		unmatched := newTask(apply, "task_shard_unmatched", "orders", created.Add(time.Second))
		unmatched.ApplyOperationID = &opID
		unmatched.Namespace = namespace
		unmatched.Shard = shard
		_, err = store.Tasks().Create(ctx, unmatched)
		require.NoError(t, err)

		tasks, err := store.Tasks().GetByApplyID(ctx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{"task_shard_matched"}, taskIdentifiers(tasks),
			"only the shard row matching its work operation is drive work")

		count, err := store.Tasks().CountByApplyID(ctx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, int64(2), count, "the unfiltered count includes reflected shard rows")
	})

	// A shard row with no table name stores table_name as NULL, and
	// storage.ShardOperationKey builds its key with an empty table segment
	// ("ns/shard/"). Both shard-scoped loaders must apply the same key
	// semantics: the row matches a work operation keyed with the empty
	// table segment, on every dialect.
	t.Run("ShardScopedLoaders_EmptyTableNameKey", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_shard_notable_db", storage.DatabaseTypeStrata)
		apply := CreateApply(t, store, lock, "apply_task_shard_notable", 906)
		created := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)

		namespace, shard := "commerce", "80-"
		opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID:       apply.ID,
			Deployment:    "region-a",
			OperationKey:  storage.ShardOperationKey(namespace, shard, ""),
			OperationKind: storage.ApplyOperationKindWork,
			Target:        apply.Database,
		})
		require.NoError(t, err)

		task := newTask(apply, "task_shard_notable", "", created)
		task.ApplyOperationID = &opID
		task.Namespace = namespace
		task.Shard = shard
		task.DDL = "CREATE TABLE `users` (`id` bigint unsigned NOT NULL)"
		task.DDLAction = "create"
		_, err = store.Tasks().Create(ctx, task)
		require.NoError(t, err)

		bystander := newTask(apply, "task_shard_notable_bystander", "orders", created.Add(time.Second))
		bystander.ApplyOperationID = &opID
		bystander.Namespace = namespace
		bystander.Shard = shard
		_, err = store.Tasks().Create(ctx, bystander)
		require.NoError(t, err)

		byApply, err := store.Tasks().GetByApplyID(ctx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{"task_shard_notable"}, taskIdentifiers(byApply),
			"an empty-table shard row must match its work operation's empty-table key")

		byOp, err := store.Tasks().GetByApplyOperationID(ctx, opID)
		require.NoError(t, err)
		assert.Equal(t, []string{"task_shard_notable"}, taskIdentifiers(byOp),
			"the operation-scoped loader must apply the same empty-table key semantics")
	})

	t.Run("Update_LeaseGuardsWrites", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_lease_db", storage.DatabaseTypeMySQL)
		apply := CreateClaimedApply(t, store, lock, "apply_task_lease", 906, "current-driver")

		ownedCtx := storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: apply.LeaseOwner, Token: apply.LeaseToken,
		})
		staleCtx := storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: "old-driver", Token: "stale-token",
		})
		task, err := store.Tasks().Get(ctx, "task_"+apply.ApplyIdentifier)
		require.NoError(t, err)
		require.NotNil(t, task)

		task.State = state.Task.Failed
		require.ErrorIs(t, store.Tasks().Update(staleCtx, task), storage.ErrApplyLeaseLost)
		reloaded, err := store.Tasks().Get(ctx, task.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, reloaded)
		assert.Equal(t, state.Task.Pending, reloaded.State, "a stale lease must not update the task")

		task.State = state.Task.Completed
		require.NoError(t, store.Tasks().Update(ownedCtx, task))
		reloaded, err = store.Tasks().Get(ctx, task.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, reloaded)
		assert.Equal(t, state.Task.Completed, reloaded.State)
	})

	// A task row carries no terminal-state guard: the lease fence alone decides
	// who may write it. A displaced driver's late write over a terminal task is
	// refused and the row stays terminal, while the driver that now holds the
	// lease is the one whose write lands.
	t.Run("Update_DisplacedLeaseCannotWriteOverTerminalTask", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_displaced_db", storage.DatabaseTypeMySQL)
		first := CreateClaimedApply(t, store, lock, "apply_task_displaced", 907, "driver-a")
		firstCtx := storage.WithApplyLease(ctx, first.Lease())

		task, err := store.Tasks().Get(ctx, "task_"+first.ApplyIdentifier)
		require.NoError(t, err)
		require.NotNil(t, task)
		task.State = state.Task.Completed
		require.NoError(t, store.Tasks().Update(firstCtx, task))

		released, err := store.Applies().ReleaseClaim(ctx, first.Lease())
		require.NoError(t, err)
		require.True(t, released)
		second, err := store.Applies().ClaimApplyByID(ctx, first.ID, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, second)

		task.State = state.Task.Running
		require.ErrorIs(t, store.Tasks().Update(firstCtx, task), storage.ErrApplyLeaseLost)
		reloaded, err := store.Tasks().Get(ctx, task.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, reloaded)
		assert.Equal(t, state.Task.Completed, reloaded.State, "a displaced driver must not reopen a terminal task")

		task.State = state.Task.Failed
		require.NoError(t, store.Tasks().Update(storage.WithApplyLease(ctx, second.Lease()), task))
		reloaded, err = store.Tasks().Get(ctx, task.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, reloaded)
		assert.Equal(t, state.Task.Failed, reloaded.State, "the current lease holder's write lands: the fence, not the row state, decides")
	})

	// A task an operation drive writes is fenced by the operation's lease. Once
	// that drive has ended and handed the operation's lease back, a late write
	// under the old lease is refused and the terminal task stays as it was.
	t.Run("Update_EndedOperationLeaseCannotWriteOverTerminalTask", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_ended_operation_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_ended_operation", 909)
		opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-a", OperationKey: "schema",
		})
		require.NoError(t, err)
		task := newTask(apply, "task_ended_operation_users", "users", time.Now().UTC().Truncate(time.Second))
		task.ApplyOperationID = &opID
		_, err = store.Tasks().Create(ctx, task)
		require.NoError(t, err)
		task, err = store.Tasks().Get(ctx, "task_ended_operation_users")
		require.NoError(t, err)
		require.NotNil(t, task)

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, opID, claimed.ID)
		opCtx := storage.WithOperationLease(ctx, claimed.Lease())

		task.State = state.Task.Completed
		require.NoError(t, store.Tasks().Update(opCtx, task))
		require.NoError(t, store.ApplyOperations().MarkCompleted(opCtx, opID))
		released, err := store.ApplyOperations().ReleaseFinishedClaim(ctx, claimed.Lease())
		require.NoError(t, err)
		require.True(t, released)

		task.State = state.Task.Running
		require.ErrorIs(t, store.Tasks().Update(opCtx, task), storage.ErrApplyLeaseLost)
		reloaded, err := store.Tasks().Get(ctx, task.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, reloaded)
		assert.Equal(t, state.Task.Completed, reloaded.State, "a drive that has ended must not reopen a terminal task")
	})

	// An operation lease authorizes writes to its own operation's tasks only. A
	// write under it that names a sibling operation's task, or a task of no
	// operation, is refused rather than reported as landed, so a caller never
	// counts a task as settled when its row did not move.
	t.Run("Update_OperationLeaseRefusesTasksOutsideItsOperation", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_outside_operation_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_outside_operation", 910)
		for _, deployment := range []string{"region-a", "region-b"} {
			_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: deployment, OperationKey: "schema",
			})
			require.NoError(t, err)
		}
		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		ops, err := store.ApplyOperations().ListByApply(ctx, apply.ID)
		require.NoError(t, err)
		require.Len(t, ops, 2)
		siblingID := ops[0].ID
		if siblingID == claimed.ID {
			siblingID = ops[1].ID
		}
		opCtx := storage.WithOperationLease(ctx, claimed.Lease())

		createdAt := time.Now().UTC().Truncate(time.Second)
		siblings := newTask(apply, "task_outside_operation_sibling", "users", createdAt)
		siblings.ApplyOperationID = &siblingID
		unowned := newTask(apply, "task_outside_operation_unowned", "orders", createdAt)
		for _, task := range []*storage.Task{siblings, unowned} {
			_, err := store.Tasks().Create(ctx, task)
			require.NoError(t, err)
			loaded, err := store.Tasks().Get(ctx, task.TaskIdentifier)
			require.NoError(t, err)
			require.NotNil(t, loaded)

			loaded.State = state.Task.Stopped
			require.ErrorIs(t, store.Tasks().Update(opCtx, loaded), storage.ErrTaskOutsideOperationLease,
				"task %s is outside the held operation lease", task.TaskIdentifier)
			reloaded, err := store.Tasks().Get(ctx, task.TaskIdentifier)
			require.NoError(t, err)
			require.NotNil(t, reloaded)
			assert.Equal(t, state.Task.Pending, reloaded.State, "a write outside the held operation lease must not land on task %s", task.TaskIdentifier)
		}
	})

	t.Run("ExpireRetryable_TerminalizesUnfinishedTasks", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_expiry_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_task_expiry", 904, state.Apply.FailedRetryable, "staging")
		created := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)

		retryable := newTask(apply, "task_expiry_retryable", "users", created)
		retryable.State = state.Task.FailedRetryable
		pending := newTask(apply, "task_expiry_pending", "orders", created)
		completed := newTask(apply, "task_expiry_completed", "products", created)
		completed.State = state.Task.Completed
		completedAt := created.Add(time.Minute)
		completed.CompletedAt = &completedAt
		for _, task := range []*storage.Task{retryable, pending, completed} {
			_, err := store.Tasks().Create(ctx, task)
			require.NoError(t, err)
		}

		// Exhaust the recovery budget through the storage interface because the
		// parity suite cannot backdate the attempt counter with dialect-specific SQL.
		for range storage.MaxRecoveryAttempts {
			claimed, err := store.Applies().ClaimApplyByID(ctx, apply.ID, "test-driver")
			require.NoError(t, err)
			require.NotNil(t, claimed)
			lease := storage.ApplyLease{
				ApplyID: claimed.ID, Owner: claimed.LeaseOwner, Token: claimed.LeaseToken,
			}
			claimed.State = state.Apply.FailedRetryable
			require.NoError(t, store.Applies().Update(storage.WithApplyLease(ctx, lease), claimed))
			released, err := store.Applies().ReleaseClaim(ctx, storage.ApplyLease{
				ApplyID: lease.ApplyID, Owner: lease.Owner, Token: lease.Token,
			})
			require.NoError(t, err)
			require.True(t, released)
		}

		expired, err := store.Applies().ExpireRetryable(ctx, endedOperationStopTypes, 10)
		require.NoError(t, err)
		require.Len(t, expired, 1)
		assert.Equal(t, storage.RetryableExpirationAttemptBudget, expired[0].Reason)
		reloadedApply, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, reloadedApply)
		assert.Equal(t, state.Apply.Failed, reloadedApply.State)
		assert.NotNil(t, reloadedApply.CompletedAt)

		assertTask := func(identifier, wantState string, wantCompletedAt time.Time) {
			t.Helper()
			task, err := store.Tasks().Get(ctx, identifier)
			require.NoError(t, err)
			require.NotNil(t, task)
			assert.Equal(t, wantState, task.State)
			require.NotNil(t, task.CompletedAt)
			if !wantCompletedAt.IsZero() {
				assert.WithinDuration(t, wantCompletedAt, *task.CompletedAt, time.Second)
			}
		}
		assertTask("task_expiry_retryable", state.Task.Failed, time.Time{})
		assertTask("task_expiry_pending", state.Task.Cancelled, time.Time{})
		assertTask("task_expiry_completed", state.Task.Completed, completedAt)
	})

	t.Run("Create_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().Create(t.Context(), &storage.Task{TaskIdentifier: "task_err"})
		require.Error(t, err)
	})

	t.Run("Get_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().Get(t.Context(), "task_err")
		require.Error(t, err)
	})

	t.Run("Update_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		require.Error(t, store.Tasks().Update(t.Context(), &storage.Task{ID: 1}))
	})

	t.Run("UpsertShardProgress_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		ctx := storage.WithApplyLease(t.Context(), storage.ApplyLease{ApplyID: 1, Owner: "driver", Token: "token"})
		operationID := int64(1)
		require.Error(t, store.Tasks().UpsertShardProgress(ctx, &storage.Task{ApplyID: 1, ApplyOperationID: &operationID}))
	})

	t.Run("GetByApplyID_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().GetByApplyID(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("CountByApplyID_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().CountByApplyID(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("GetByApplyOperationID_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().GetByApplyOperationID(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("GetShardProgressByApplyOperationID_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().GetShardProgressByApplyOperationID(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("GetByDatabase_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().GetByDatabase(t.Context(), "database")
		require.Error(t, err)
	})

	t.Run("GetNonTerminalByDatabase_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().GetNonTerminalByDatabase(t.Context(), "database")
		require.Error(t, err)
	})

	t.Run("GetActive_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().GetActive(t.Context())
		require.Error(t, err)
	})

	t.Run("GetByPR_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().GetByPR(t.Context(), "org/repo", 1)
		require.Error(t, err)
	})

	t.Run("FindTableOwners_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().FindTableOwners(t.Context(), storage.TableRef{Database: "database", TableName: "users"})
		require.Error(t, err)
	})

	t.Run("List_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().List(t.Context(), storage.TaskFilter{})
		require.Error(t, err)
	})

	t.Run("ReapStrandedRetryable_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().ReapStrandedRetryable(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("ReapStrandedActive_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Tasks().ReapStrandedActive(t.Context(), 1)
		require.Error(t, err)
	})

	// A failure message carries engine and database error text with no bound
	// of its own. A write that records one longer than the error_message
	// column holds lands with the message cut to the column on a character
	// boundary, on the task, its apply and its operation alike, instead of
	// being refused on every attempt and leaving the failure unrecorded.
	t.Run("FailureMessage_PastColumnWidth_IsCutToFit", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_long_failure_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_long_failure", 905)
		long, want := overLongFailureMessage, overLongFailureMessageStored

		task := newTask(apply, "task_long_failure", "orders", time.Now().UTC().Truncate(time.Second))
		task.ErrorMessage = long
		_, err := store.Tasks().Create(ctx, task)
		require.NoError(t, err, "a task created with a long failure message is stored")
		created, err := store.Tasks().Get(ctx, "task_long_failure")
		require.NoError(t, err)
		require.NotNil(t, created)
		assertStoredMessage(t, want, created.ErrorMessage, "the insert cuts the message on a character boundary")

		created.State = state.Task.Failed
		created.ErrorMessage = long
		require.NoError(t, store.Tasks().Update(ctx, created), "a task's failed verdict with a long message is stored")
		failedTask, err := store.Tasks().Get(ctx, "task_long_failure")
		require.NoError(t, err)
		assert.Equal(t, state.Task.Failed, failedTask.State)
		assertStoredMessage(t, want, failedTask.ErrorMessage, "the task update cuts the message")

		apply.State = state.Apply.Failed
		apply.ErrorMessage = long
		require.NoError(t, store.Applies().Update(ctx, apply), "an apply's failure with a long message is stored")
		failedApply, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, state.Apply.Failed, failedApply.State)
		assertStoredMessage(t, want, failedApply.ErrorMessage, "the apply update cuts the message")

		opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "primary", OperationKey: "orders",
			OperationKind: storage.ApplyOperationKindWork, ErrorMessage: long,
		})
		require.NoError(t, err, "an operation created with a long failure message is stored")
		createdOp, err := store.ApplyOperations().Get(ctx, opID)
		require.NoError(t, err)
		assertStoredMessage(t, want, createdOp.ErrorMessage, "the operation insert cuts the message")
		require.NoError(t, store.ApplyOperations().MarkFailed(ctx, opID, long), "an operation's failure with a long message is stored")
		failedOp, err := store.ApplyOperations().Get(ctx, opID)
		require.NoError(t, err)
		assert.Equal(t, state.ApplyOperation.Failed, failedOp.State)
		assertStoredMessage(t, want, failedOp.ErrorMessage, "marking the operation failed cuts the message")
	})

	// The cut is to the column's width exactly: a message that fills the
	// column is stored whole, and one a byte longer loses only what the
	// marker needs.
	t.Run("FailureMessage_AtTheColumnWidth_IsStoredWhole", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_failure_width_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_failure_width", 906)
		cases := []struct {
			identifier, msg, want string
		}{
			{"task_failure_at_width", strings.Repeat("a", 65_535), strings.Repeat("a", 65_535)},
			{"task_failure_past_width", strings.Repeat("a", 65_536), strings.Repeat("a", 65_532) + "…"},
		}
		for _, tc := range cases {
			task := newTask(apply, tc.identifier, "orders", time.Now().UTC().Truncate(time.Second))
			task.ErrorMessage = tc.msg
			_, err := store.Tasks().Create(ctx, task)
			require.NoError(t, err, tc.identifier)
			got, err := store.Tasks().Get(ctx, tc.identifier)
			require.NoError(t, err)
			require.NotNil(t, got)
			assertStoredMessage(t, tc.want, got.ErrorMessage, tc.identifier)
		}
	})

	// An engine can quote a binary key value in its error, so a failure
	// message need not be valid UTF-8. It is stored with the invalid bytes
	// replaced rather than refused, on the apply and its task alike.
	t.Run("FailureMessage_NotValidUTF8_IsStoredWithTheBytesReplaced", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_invalid_utf8_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_task_invalid_utf8", 907)
		const msg = "duplicate key \xff\xfe in row"
		const want = "duplicate key \uFFFD in row"

		apply.State = state.Apply.Failed
		apply.ErrorMessage = msg
		require.NoError(t, store.Applies().Update(ctx, apply), "an apply failure that is not valid UTF-8 is stored")
		failedApply, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, failedApply)
		assert.Equal(t, state.Apply.Failed, failedApply.State)
		assert.Equal(t, want, failedApply.ErrorMessage)

		task := newTask(apply, "task_invalid_utf8", "orders", time.Now().UTC().Truncate(time.Second))
		task.State = state.Task.Failed
		task.ErrorMessage = msg
		_, err = store.Tasks().Create(ctx, task)
		require.NoError(t, err, "a task failure that is not valid UTF-8 is stored")
		failedTask, err := store.Tasks().Get(ctx, "task_invalid_utf8")
		require.NoError(t, err)
		require.NotNil(t, failedTask)
		assert.Equal(t, want, failedTask.ErrorMessage)
	})

	// A per-shard task row inserted through the shard progress write-through
	// stores an over-long failure cut to fit, like any other task row.
	t.Run("FailureMessage_PastColumnWidth_OnANewShardRow_IsCutToFit", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "task_shard_long_failure_db", storage.DatabaseTypeVitess)
		apply := CreateApply(t, store, lock, "apply_task_shard_long_failure", 908)
		opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-a", OperationKey: "commerce",
		})
		require.NoError(t, err)
		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "current-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, opID, claimed.ID)
		ownedCtx := storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: apply.ID, OperationID: opID, Owner: claimed.LeaseOwner, Token: claimed.LeaseToken,
		})

		shard := newTask(apply, "task_shard_long_failure", "users", time.Now().UTC().Truncate(time.Second))
		shard.ApplyOperationID = &opID
		shard.Engine = storage.EnginePlanetScale
		shard.Namespace = "commerce"
		shard.Shard = "-80"
		shard.State = state.Task.Failed
		shard.ErrorMessage = overLongFailureMessage
		require.NoError(t, store.Tasks().UpsertShardProgress(ownedCtx, shard), "a new shard row with a long failure message is stored")

		rows, err := store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.Equal(t, state.Task.Failed, rows[0].State)
		assertStoredMessage(t, overLongFailureMessageStored, rows[0].ErrorMessage, "the shard insert cuts the message")
	})

	t.Run("ReapStrandedActive_RejectsNonPositiveLimit", func(t *testing.T) {
		store := h.NewStorage(t)
		_, err := store.Tasks().ReapStrandedActive(t.Context(), 0)
		require.Error(t, err)
	})
}

// registeredTaskStates returns every state in the task state registry, so a
// test that sweeps it covers a state the moment it is added.
func registeredTaskStates(t *testing.T) []string {
	t.Helper()
	v := reflect.ValueOf(state.Task)
	states := make([]string, 0, v.NumField())
	for i := 0; i < v.NumField(); i++ {
		value := v.Field(i).String()
		require.NotEmptyf(t, value, "state.Task.%s is empty", v.Type().Field(i).Name)
		states = append(states, value)
	}
	return states
}

func newTask(apply *storage.Apply, identifier, table string, createdAt time.Time) *storage.Task {
	return &storage.Task{
		TaskIdentifier: identifier,
		ApplyID:        apply.ID,
		PlanID:         apply.PlanID,
		Database:       apply.Database,
		DatabaseType:   apply.DatabaseType,
		Engine:         apply.Engine,
		Repository:     apply.Repository,
		PullRequest:    apply.PullRequest,
		Environment:    apply.Environment,
		State:          state.Task.Pending,
		Namespace:      apply.Database,
		TableName:      table,
		DDL:            "ALTER TABLE `" + table + "` ADD COLUMN `email` varchar(255)",
		DDLAction:      "alter",
		CreatedAt:      createdAt,
		UpdatedAt:      createdAt,
	}
}

var (
	// overLongFailureMessage is a failure message past the column's width. The
	// leading byte puts every two-byte character at an odd offset, so the
	// column's byte width falls inside a character.
	overLongFailureMessage = "x" + strings.Repeat("é", 40_000)
	// overLongFailureMessageStored is overLongFailureMessage as storage
	// records it: cut at the start of the character the width falls inside,
	// with an ellipsis marking the cut.
	overLongFailureMessageStored = "x" + strings.Repeat("é", 32_765) + "…"
)

// assertStoredMessage compares a long stored message by its length and its
// end, where a cut shows, before comparing it whole, so a mismatch reports
// something readable instead of two messages too long to print.
func assertStoredMessage(t *testing.T, want, got, msg string) {
	t.Helper()
	if assert.Equal(t, len(want), len(got), "%s: stored length in bytes", msg) &&
		assert.Equal(t, want[len(want)-16:], got[len(got)-16:], "%s: end of the stored message", msg) {
		assert.True(t, want == got, "%s: stored message", msg)
	}
}

func taskIdentifiers(tasks []*storage.Task) []string {
	identifiers := make([]string, len(tasks))
	for i, task := range tasks {
		identifiers[i] = task.TaskIdentifier
	}
	return identifiers
}

// createSet stores a completed staging task of pull request pr under the
// table "orders", holding ddl.
func createSet(t *testing.T, store storage.Storage, apply *storage.Apply, identifier string, pr int, createdAt time.Time, ddl string) {
	t.Helper()
	task := newTask(apply, identifier, "orders", createdAt)
	task.Repository = "octocat/hello-world"
	task.PullRequest = pr
	task.Environment = "staging"
	task.State = state.Task.Completed
	task.DDL = ddl
	task.DDLAction = "create"
	_, err := store.Tasks().Create(t.Context(), task)
	require.NoError(t, err)
}

// referencingSet returns a set of new objects whose table holds a foreign key
// to app.refunds without creating it.
func referencingSet(i int) string {
	return fmt.Sprintf(`CREATE TYPE app.note_kind_%d AS ENUM ('new');
CREATE TABLE app.notes_%d (id bigint PRIMARY KEY, kind app.note_kind_%d, refund_id bigint REFERENCES app.refunds (id));`, i, i, i)
}

// assertMovedCopies checks that got holds the copies in want, in order. A
// copy's time is compared within a millisecond, the precision its name
// records, since a stored time need not round-trip exactly.
// assertSameCopyTime asserts a moved copy's time survived storage: unset
// stays unset, and a set time keeps its milliseconds.
func assertSameCopyTime(t *testing.T, want, got time.Time, what string, args ...any) {
	t.Helper()
	label := fmt.Sprintf(what, args...)
	if want.IsZero() {
		assert.True(t, got.IsZero(), "%s is unset, got %s", label, got)
		return
	}
	assert.WithinDuration(t, want, got, time.Millisecond, label)
}

func assertMovedCopies(t *testing.T, want, got []engine.MovedCopy) {
	t.Helper()
	require.Len(t, got, len(want))
	for i := range want {
		w, g := want[i], got[i]
		assert.Equal(t, [5]string{w.SourceNamespace, w.SourceTable, w.QuarantineNamespace, w.QuarantineTable, w.DropID},
			[5]string{g.SourceNamespace, g.SourceTable, g.QuarantineNamespace, g.QuarantineTable, g.DropID}, "copy %d", i)
		assertSameCopyTime(t, w.QuarantinedAt, g.QuarantinedAt, "copy %d quarantine time", i)
		assertSameCopyTime(t, w.ExpiresAt, g.ExpiresAt, "copy %d expiry", i)
	}
}
