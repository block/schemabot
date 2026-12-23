package tern

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A sharded re-plan repeats the same table across shards (and across keyspaces),
// each with its own DDL. replanShardTableDDL must key by (namespace, shard,
// table) so one shard's — or one keyspace's — remaining diff never reconciles
// another's task. Keying by less than the full tuple would collapse these
// entries and conflate tasks.
func TestReplanShardTableDDLKeysPerNamespaceAndShard(t *testing.T) {
	ddlA := "ALTER TABLE `mutes` ADD INDEX (`created_at`)"
	ddlB := "ALTER TABLE `mutes` ADD INDEX (`updated_at`)" // 80- has drifted differently
	ddlC := "ALTER TABLE `mutes` ADD INDEX (`deleted_at`)" // a second keyspace, same shard+table
	result := &engine.PlanResult{
		Changes: []engine.SchemaChange{
			{Namespace: "ks1", Shard: engine.Shard{Name: "-80"}, TableChanges: []engine.TableChange{{Table: "mutes", DDL: ddlA}}},
			{Namespace: "ks1", Shard: engine.Shard{Name: "80-"}, TableChanges: []engine.TableChange{{Table: "mutes", DDL: ddlB}}},
			{Namespace: "ks2", Shard: engine.Shard{Name: "-80"}, TableChanges: []engine.TableChange{{Table: "mutes", DDL: ddlC}}},
		},
	}

	got := replanShardTableDDL(result)

	require.Len(t, got, 3, "same table across shards and keyspaces must produce three distinct keys")
	assert.Equal(t, []string{ddlA}, got[shardTableKey{namespace: "ks1", shard: "-80", table: "mutes"}])
	assert.Equal(t, []string{ddlB}, got[shardTableKey{namespace: "ks1", shard: "80-", table: "mutes"}])
	assert.Equal(t, []string{ddlC}, got[shardTableKey{namespace: "ks2", shard: "-80", table: "mutes"}], "the same shard+table in another keyspace is not conflated")
}

// For a non-sharded engine the shard name is empty, so keying degrades to
// (namespace, table) and matches the pre-sharding lookup.
func TestReplanShardTableDDLNonShardedDegradesToTable(t *testing.T) {
	ddl := "ALTER TABLE `mutes` ADD INDEX (`created_at`)"
	result := &engine.PlanResult{
		Changes: []engine.SchemaChange{
			{Namespace: "commerce", TableChanges: []engine.TableChange{{Table: "mutes", DDL: ddl}}},
		},
	}

	got := replanShardTableDDL(result)

	require.Len(t, got, 1)
	assert.Equal(t, []string{ddl}, got[shardTableKey{namespace: "commerce", table: "mutes"}])
}

// A table can carry several statements in one plan, each its own task. The
// re-plan index must keep every statement for the table, in plan order, so each
// task can be matched against its own statement rather than the table's last.
func TestReplanShardTableDDLKeepsEveryStatementForATable(t *testing.T) {
	createDDL := "CREATE TABLE public.users (id bigint PRIMARY KEY)"
	indexDDL := "CREATE INDEX users_email_idx ON public.users (email)"
	result := &engine.PlanResult{
		Changes: []engine.SchemaChange{{
			Namespace: "app",
			TableChanges: []engine.TableChange{
				{Table: "users", DDL: createDDL},
				{Table: "users", DDL: indexDDL},
			},
		}},
	}

	got := replanShardTableDDL(result)

	require.Len(t, got, 1)
	assert.Equal(t, []string{createDDL, indexDDL}, got[shardTableKey{namespace: "app", table: "users"}])
}

// On resume, replanAndFilterTasks recomputes each deployment's delta against its
// live schema and overwrites task.DDL with it. verifyReplannedTaskDDL is the
// gate that keeps a drifted deployment from silently applying that recomputed
// DDL: it must pass only when the re-plan matches what the task was reviewed
// with, tolerating incidental formatting, and fail closed otherwise.
func TestVerifyReplannedTaskDDL(t *testing.T) {
	c := &LocalClient{config: LocalConfig{Type: storage.DatabaseTypeMySQL}}
	task := func(reviewed string) *storage.Task {
		return &storage.Task{
			TaskIdentifier: "task_abc123",
			Namespace:      "commerce",
			Shard:          "-80",
			TableName:      "users",
			DDLAction:      "alter",
			DDL:            reviewed,
		}
	}

	t.Run("matching re-plan passes", func(t *testing.T) {
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		ddl, _, err := c.verifyReplannedTaskDDL(tk, []string{"ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}, nil)
		require.NoError(t, err)
		assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ddl)
	})

	t.Run("incidental formatting differences pass", func(t *testing.T) {
		// Unquoted identifiers and extra whitespace canonicalize to the same form
		// as the reviewed DDL, so they are not drift.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		ddl, _, err := c.verifyReplannedTaskDDL(tk, []string{"ALTER TABLE   users   ADD COLUMN email varchar(255)"}, nil)
		require.NoError(t, err)
		assert.Equal(t, "ALTER TABLE   users   ADD COLUMN email varchar(255)", ddl, "the re-planned text is what the task will run")
	})

	t.Run("divergent re-plan fails closed", func(t *testing.T) {
		// The deployment drifted: the re-plan would apply a different column type
		// than the one reviewed. This unreviewed DDL must be refused.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		_, _, err := c.verifyReplannedTaskDDL(tk, []string{"ALTER TABLE `users` ADD COLUMN `email` varchar(100)"}, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "drifted from the reviewed plan")
		assert.Contains(t, err.Error(), "commerce[-80].users/alter")
	})

	t.Run("the task's statement is matched among the table's several statements", func(t *testing.T) {
		// Three statements remain for the table; this task's is the middle
		// one, in different formatting. It must resolve to its own statement,
		// not the table's first or last.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		ddl, _, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
			"ALTER TABLE users ADD COLUMN email varchar(255)",
			"ALTER TABLE `users` ADD INDEX (`email`)",
		}, nil)
		require.NoError(t, err)
		assert.Equal(t, "ALTER TABLE users ADD COLUMN email varchar(255)", ddl)
	})

	sibling := func(id, reviewed, taskState string) *storage.Task {
		s := task(reviewed)
		s.TaskIdentifier = id
		s.State = taskState
		return s
	}

	t.Run("no match with no pending siblings is drift", func(t *testing.T) {
		// The table still has pending statements, none is this task's, and no
		// other pending task was reviewed with them either: unreviewed DDL.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
			"ALTER TABLE `users` ADD INDEX (`name`)",
		}, []*storage.Task{tk})
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "drifted from the reviewed plan")
		assert.Contains(t, err.Error(), "lists 2 pending statements for commerce[-80].users/alter")
		assert.Contains(t, err.Error(), "including 2 statements that neither task task_abc123 nor any pending sibling task was reviewed with")
	})

	t.Run("statement absent while pending siblings vouch for every remaining statement is landed", func(t *testing.T) {
		// The table still has two pending statements and neither is this
		// task's, but both are the reviewed DDL of sibling tasks that have not
		// run yet. The only statement that can have left the diff is this
		// task's own, so it landed and there is nothing to run.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_name", "ALTER TABLE users ADD COLUMN name varchar(255)", state.Task.Stopped),
			sibling("task_idx", "ALTER TABLE `users` ADD INDEX (`name`)", state.Task.Pending),
		}
		ddl, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
			"ALTER TABLE `users` ADD INDEX (`name`)",
		}, siblings)
		require.NoError(t, err)
		assert.True(t, landed)
		assert.Empty(t, ddl, "a landed task has no statement to run")
	})

	t.Run("a terminal sibling's leftover statement is refused without calling it drift", func(t *testing.T) {
		// The only remaining statement is the reviewed DDL of a sibling that
		// already settled (here it failed and never ran). The schema has not
		// drifted, but no pending task will run that statement, and this task
		// must not run another task's DDL in place of its own. The refusal
		// names the sibling and its state so the operator examines that task
		// instead of hunting for drift.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Failed),
		}
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
		}, siblings)
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "has not drifted from the reviewed plan")
		assert.Contains(t, err.Error(), "cannot run task task_abc123")
		assert.Contains(t, err.Error(), "absent from the re-plan for commerce[-80].users/alter")
		assert.Contains(t, err.Error(), "sibling task task_name (failed)")
		assert.NotContains(t, err.Error(), "has drifted")
	})

	t.Run("only a sibling that will still run its statement vouches for it", func(t *testing.T) {
		// The one remaining statement is a sibling's reviewed DDL. Whether that
		// settles this task as landed depends solely on whether the sibling
		// will still run the statement forward: a pending, running or stopped
		// sibling will, so it vouches; a terminal sibling never will, and a
		// sibling in a revert phase is unwinding it, so neither may vouch and
		// the resume refuses, naming the sibling and its state.
		cases := []struct {
			siblingState string
			vouches      bool
		}{
			{state.Task.Pending, true},
			{state.Task.Running, true},
			{state.Task.Stopped, true},
			{state.Task.RevertWindow, false},
			{state.Task.Reverting, false},
			{state.Task.Reverted, false},
			{state.Task.Completed, false},
		}
		for _, tc := range cases {
			t.Run(tc.siblingState, func(t *testing.T) {
				tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
				siblings := []*storage.Task{
					tk,
					sibling("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", tc.siblingState),
				}
				ddl, landed, err := c.verifyReplannedTaskDDL(tk, []string{
					"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
				}, siblings)
				if tc.vouches {
					require.NoError(t, err)
					assert.True(t, landed)
					assert.Empty(t, ddl)
					return
				}
				require.Error(t, err)
				assert.False(t, landed)
				assert.Contains(t, err.Error(), "has not drifted from the reviewed plan")
				assert.Contains(t, err.Error(), "sibling task task_name ("+tc.siblingState+")")
				assert.Contains(t, err.Error(), "which will not run it")
			})
		}
	})

	t.Run("a terminal sibling explains one statement but unreviewed DDL beside it is still drift", func(t *testing.T) {
		// One remaining statement is a completed sibling's reviewed DDL, the
		// other was reviewed by nobody. The unreviewed statement decides: this
		// is drift, and only the unreviewed statement is reported as such.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Completed),
		}
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
			"ALTER TABLE `users` ADD COLUMN `nickname` varchar(255)",
		}, siblings)
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "has drifted from the reviewed plan")
		assert.Contains(t, err.Error(), "including 1 statement that neither task task_abc123 nor any pending sibling task was reviewed with")
		assert.Contains(t, err.Error(), "nickname")
		assert.NotContains(t, err.Error(), "`name`", "the terminal sibling's statement is not reported as unreviewed")
	})

	t.Run("one unvouched statement among vouched siblings is drift, not landed", func(t *testing.T) {
		// Two statements remain: one is a pending sibling's, the other was
		// reviewed by nobody. The task's own statement may well have landed,
		// but the diff also carries unreviewed DDL, so the resume refuses.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Stopped),
		}
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
			"ALTER TABLE `users` ADD COLUMN `nickname` varchar(255)",
		}, siblings)
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "drifted from the reviewed plan")
		assert.Contains(t, err.Error(), "lists 2 pending statements for commerce[-80].users/alter")
		assert.Contains(t, err.Error(), "including 1 statement that neither task task_abc123 nor its pending sibling task task_name was reviewed with")
		assert.Contains(t, err.Error(), "nickname")
		assert.NotContains(t, err.Error(), "`name`", "the vouched statement is not reported as unreviewed")
	})

	t.Run("several pending siblings are named in the drift refusal", func(t *testing.T) {
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Stopped),
			sibling("task_idx", "ALTER TABLE `users` ADD INDEX (`name`)", state.Task.Pending),
		}
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
			"ALTER TABLE `users` ADD INDEX (`name`)",
			"ALTER TABLE `users` ADD COLUMN `nickname` varchar(255)",
		}, siblings)
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "lists 3 pending statements for commerce[-80].users/alter")
		assert.Contains(t, err.Error(), "neither task task_abc123 nor its 2 pending sibling tasks task_name, task_idx was reviewed with")
	})

	t.Run("a pending sibling vouches for one occurrence of its statement", func(t *testing.T) {
		// The re-plan lists the sibling's statement twice. The sibling was
		// reviewed with it once, so the second occurrence is unreviewed.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Stopped),
		}
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
		}, siblings)
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "has drifted from the reviewed plan")
		assert.Contains(t, err.Error(), "including 1 statement that neither task task_abc123 nor its pending sibling task task_name was reviewed with")
	})

	t.Run("a sibling in the same apply operation vouches", func(t *testing.T) {
		// A multi-deployment apply scopes its tasks by operation. Both tasks
		// carry the same operation, so the sibling's reviewed DDL vouches for
		// the remaining statement and this task is landed.
		opID := int64(7)
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		tk.ApplyOperationID = &opID
		sameOp := sibling("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Stopped)
		sameOpID := opID
		sameOp.ApplyOperationID = &sameOpID
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
		}, []*storage.Task{tk, sameOp})
		require.NoError(t, err)
		assert.True(t, landed)
	})

	t.Run("siblings on another shard, operation or apply do not vouch", func(t *testing.T) {
		// Same table name, but the other tasks belong to a different shard, a
		// different apply operation, or a different apply altogether. None
		// shares this task's scope, so the remaining statement is unreviewed
		// here.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		otherShard := sibling("task_shard", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Stopped)
		otherShard.Shard = "80-"
		otherOp := sibling("task_op", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Stopped)
		opID := int64(7)
		otherOp.ApplyOperationID = &opID
		otherApply := sibling("task_apply", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Stopped)
		otherApply.ApplyID = tk.ApplyID + 1
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
		}, []*storage.Task{tk, otherShard, otherOp, otherApply})
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "drifted from the reviewed plan")
		assert.Contains(t, err.Error(), "re-planned \"ALTER TABLE `users` ADD COLUMN `name` VARCHAR(255)\"",
			"with no sibling in scope the refusal reads as plain single-statement drift")
	})

	t.Run("a terminal sibling explains one occurrence of its statement", func(t *testing.T) {
		// The re-plan lists a completed sibling's statement twice. The sibling
		// accounts for one; the other was reviewed by nobody and is drift.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Completed),
		}
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
		}, siblings)
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "has drifted from the reviewed plan")
	})

	t.Run("each terminal sibling explains its own occurrence of a shared statement", func(t *testing.T) {
		// Two failed siblings were each reviewed with the same statement and
		// the re-plan lists it twice. Both occurrences are reviewed plan DDL
		// that nothing pending will run, so the refusal names both siblings
		// and does not call the schema drifted.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_t1", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Failed),
			sibling("task_t2", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Failed),
		}
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
		}, siblings)
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "has not drifted from the reviewed plan")
		assert.Contains(t, err.Error(), "sibling tasks task_t1 (failed), task_t2 (failed)")
		assert.NotContains(t, err.Error(), "has drifted")
	})

	t.Run("a shared statement listed once names every terminal sibling reviewed with it", func(t *testing.T) {
		// Two terminal siblings were reviewed with the same statement and the
		// re-plan lists it once. The one occurrence is reviewed plan DDL, not
		// drift, and the operator cannot tell from the statement alone which
		// sibling's outcome left it behind, so the refusal names both.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_t1", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Failed),
			sibling("task_t2", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Cancelled),
		}
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
		}, siblings)
		require.Error(t, err)
		assert.False(t, landed)
		assert.Contains(t, err.Error(), "has not drifted from the reviewed plan")
		assert.Contains(t, err.Error(), "sibling tasks task_t1 (failed), task_t2 (cancelled)")
		assert.NotContains(t, err.Error(), "has drifted")
	})

	t.Run("a sibling with no reviewed DDL neither vouches nor blocks", func(t *testing.T) {
		// A legacy synthetic sibling carries no DDL. It has nothing to compare
		// against, so it is left out of the sibling set: it must not fail the
		// resume on an empty statement, and the pending sibling that does
		// carry the remaining statement still vouches for it.
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		siblings := []*storage.Task{
			tk,
			sibling("task_vschema", "", state.Task.Stopped),
			sibling("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", state.Task.Stopped),
		}
		_, landed, err := c.verifyReplannedTaskDDL(tk, []string{
			"ALTER TABLE `users` ADD COLUMN `name` varchar(255)",
		}, siblings)
		require.NoError(t, err)
		assert.True(t, landed)
	})

	t.Run("no re-planned statements is an error", func(t *testing.T) {
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		_, _, err := c.verifyReplannedTaskDDL(tk, nil, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "re-plan emitted no statements")
	})

	t.Run("empty reviewed DDL is left to the caller", func(t *testing.T) {
		// Only legacy synthetic VSchema tasks carry no reviewed DDL; they have no
		// reference to compare against and are handled downstream, not here.
		tk := task("")
		ddl, _, err := c.verifyReplannedTaskDDL(tk, []string{"ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}, nil)
		require.NoError(t, err)
		assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ddl)
	})

	t.Run("unparseable re-planned DDL fails closed", func(t *testing.T) {
		tk := task("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		_, _, err := c.verifyReplannedTaskDDL(tk, []string{"this is not valid sql"}, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "re-planned DDL for task task_abc123")
	})
}

// replanAndFilterTasks recomputes the delta against live schema and overwrites
// each still-needed task's DDL with it. When the deployment has drifted, that
// recomputed DDL diverges from what was reviewed; the resume must fail closed
// rather than silently apply the unreviewed DDL.
func TestReplanAndFilterTasks_FailsClosedOnDrift(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	drifted := &engine.PlanResult{
		Changes: []engine.SchemaChange{{
			Namespace: "testapp",
			TableChanges: []engine.TableChange{{
				Table:     "users",
				Operation: ddl.StatementAlterTable,
				DDL:       "ALTER TABLE `users` ADD COLUMN `email` varchar(100)",
			}},
		}},
	}
	c := newPlanMaterializeClientWithPlan(store, drifted)

	apply := &storage.Apply{Database: "testapp"}
	plan := &storage.Plan{}
	tasks := []*storage.Task{{
		TaskIdentifier: "task_1",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
	}}

	_, err := c.replanAndFilterTasks(t.Context(), apply, tasks, plan)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "drifted from the reviewed plan")
	assert.Contains(t, err.Error(), "testapp.users/alter")
}

// The sequential resume loop re-plans each table right before applying it to
// catch a cutover that raced the resume. The re-plan must return the DDL it
// would now apply so the loop can confirm it still matches the
// reviewed DDL before applying — closing the window between the resume-entry
// re-plan and this later per-task apply.
func TestResumeTaskReplan_ReturnsReplannedDDL(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailPlan())

	apply := &storage.Apply{Database: "testapp"}
	plan := &storage.Plan{}
	task := &storage.Task{
		TaskIdentifier: "task_1",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
	}

	replanDDL, err := c.replanTargetSchema(t.Context(), apply, plan)
	require.NoError(t, err)
	verdict, key := replanVerdictForTask(replanDDL, c.enginePlansEachShard(), task)
	needsChange, replanned := verdict == replanNeedsChange, replanDDL[key]
	assert.True(t, needsChange)
	assert.Equal(t, []string{"ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}, replanned)
	_, _, err = c.verifyReplannedTaskDDL(task, replanned, []*storage.Task{task})
	require.NoError(t, err, "matching re-plan is not drift")
}

// When the table has dropped out of the re-plan diff (its cutover completed) the
// sequential loop treats it as already applied, so the re-plan must report that
// no change remains.
func TestResumeTaskReplan_TableAbsentReportsDone(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	// Re-plan for a different table only: the task's table is no longer in the diff.
	otherTablePlan := &engine.PlanResult{
		Changes: []engine.SchemaChange{{
			Namespace: "testapp",
			TableChanges: []engine.TableChange{{
				Table:     "orders",
				Operation: ddl.StatementAlterTable,
				DDL:       "ALTER TABLE `orders` ADD COLUMN `total` int",
			}},
		}},
	}
	c := newPlanMaterializeClientWithPlan(store, otherTablePlan)

	apply := &storage.Apply{Database: "testapp"}
	plan := &storage.Plan{}
	task := &storage.Task{
		TaskIdentifier: "task_1",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
	}

	replanDDL, err := c.replanTargetSchema(t.Context(), apply, plan)
	require.NoError(t, err)
	verdict, key := replanVerdictForTask(replanDDL, c.enginePlansEachShard(), task)
	needsChange, replanned := verdict == replanNeedsChange, replanDDL[key]
	assert.False(t, needsChange)
	assert.Empty(t, replanned)
}

// If live drifts between resume entry and a later per-task apply, the re-plan the
// sequential loop performs returns DDL that no longer matches the reviewed DDL.
// The re-plan surfaces that DDL and verifyReplannedTaskDDL fails closed
// so the loop refuses to apply unreviewed DDL.
func TestResumeTaskReplan_DriftFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	drifted := &engine.PlanResult{
		Changes: []engine.SchemaChange{{
			Namespace: "testapp",
			TableChanges: []engine.TableChange{{
				Table:     "users",
				Operation: ddl.StatementAlterTable,
				DDL:       "ALTER TABLE `users` ADD COLUMN `email` varchar(100)",
			}},
		}},
	}
	c := newPlanMaterializeClientWithPlan(store, drifted)

	apply := &storage.Apply{Database: "testapp"}
	plan := &storage.Plan{}
	task := &storage.Task{
		TaskIdentifier: "task_1",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
	}

	replanDDL, err := c.replanTargetSchema(t.Context(), apply, plan)
	require.NoError(t, err)
	verdict, key := replanVerdictForTask(replanDDL, c.enginePlansEachShard(), task)
	needsChange, replanned := verdict == replanNeedsChange, replanDDL[key]
	require.True(t, needsChange)
	_, _, err = c.verifyReplannedTaskDDL(task, replanned, []*storage.Task{task})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "drifted from the reviewed plan")
	assert.Contains(t, err.Error(), "testapp.users/alter")
}

// When the re-plan matches the reviewed DDL the deployment has not drifted, so
// the task stays active and its DDL is refreshed from the re-plan.
func TestReplanAndFilterTasks_MatchKeepsTaskActive(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailPlan())

	apply := &storage.Apply{Database: "testapp"}
	plan := &storage.Plan{}
	tasks := []*storage.Task{{
		TaskIdentifier: "task_1",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
	}}

	rp, err := c.replanAndFilterTasks(t.Context(), apply, tasks, plan)
	require.NoError(t, err)
	require.Len(t, rp.ActiveTasks, 1)
	assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", rp.ActiveTasks[0].DDL)
	assert.Zero(t, rp.CompletedCount)
}

// An apply reclaimed while its engine holds or unwinds a revert (task states
// revert_window, reverting) reports a live schema that matches the reviewed
// target until the revert cutover lands, so a schema match is not evidence the
// task settled — completing it would terminalize the apply as a success while
// the engine reverts the schema change underneath it. The resume re-plan must
// keep such tasks active, with their reviewed DDL untouched, so the resume
// reattaches to the engine and the terminal state comes from engine progress.
func TestReplanAndFilterTasks_RevertPhaseTaskStaysActive(t *testing.T) {
	reviewed := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	revertPhaseTask := func(taskState string) []*storage.Task {
		return []*storage.Task{{
			TaskIdentifier: "task_1",
			Namespace:      "testapp",
			TableName:      "users",
			DDLAction:      "alter",
			DDL:            reviewed,
			State:          taskState,
		}}
	}
	replans := []struct {
		name   string
		replan *engine.PlanResult
	}{
		// Revert not yet landed: live still matches the reviewed target, so the
		// re-plan finds no remaining diff for the table.
		{name: "live schema still matches the reviewed target", replan: &engine.PlanResult{}},
		// Revert already landed: live is back on the original schema, so the
		// re-plan reproduces a forward change. Its DDL deliberately differs
		// from the reviewed DDL so the subtest is discriminating: the guard
		// must keep the task active with the reviewed DDL untouched without
		// consulting the re-plan at all — a re-plan comparison would fail
		// closed on the divergence, and a re-plan adoption would overwrite
		// the DDL.
		{name: "revert already landed", replan: &engine.PlanResult{
			Changes: []engine.SchemaChange{{
				Namespace: "testapp",
				TableChanges: []engine.TableChange{{
					Table:     "users",
					Operation: ddl.StatementAlterTable,
					DDL:       "ALTER TABLE `users` ADD COLUMN `email` varchar(500)",
				}},
			}},
		}},
	}

	for _, taskState := range []string{state.Task.RevertWindow, state.Task.Reverting} {
		for _, tc := range replans {
			t.Run(taskState+"/"+tc.name, func(t *testing.T) {
				store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
				c := newPlanMaterializeClientWithPlan(store, tc.replan)

				apply := &storage.Apply{Database: "testapp"}
				tasks := revertPhaseTask(taskState)

				rp, err := c.replanAndFilterTasks(t.Context(), apply, tasks, &storage.Plan{})
				require.NoError(t, err)
				require.Len(t, rp.ActiveTasks, 1, "a revert-phase task must stay active for the engine reattach")
				active := rp.ActiveTasks[0]
				assert.Equal(t, taskState, active.State, "the engine-monitored state is preserved for the reattach")
				assert.Equal(t, reviewed, active.DDL, "the reviewed DDL is kept, not overwritten from the re-plan")
				assert.Nil(t, active.CompletedAt)
				assert.Zero(t, rp.CompletedCount)
			})
		}
	}
}

// scriptedPlanStore scripts plan reads for recovery tests: a nil plan with a
// nil error models a confirmed-missing plan row, while a non-nil error models
// a storage read failure.
type scriptedPlanStore struct {
	storage.PlanStore
	plan *storage.Plan
	err  error
}

func (s *scriptedPlanStore) GetByID(context.Context, int64) (*storage.Plan, error) {
	return s.plan, s.err
}

// terminalRecordingObserver records terminal notifications so recovery tests
// can assert whether an apply's registered waiter (e.g. the PR check/comment)
// was told the apply reached a terminal state.
type terminalRecordingObserver struct {
	terminal []*storage.Apply
}

func (o *terminalRecordingObserver) OnProgress(*storage.Apply, []*storage.Task) {}
func (o *terminalRecordingObserver) OnTerminal(apply *storage.Apply, _ []*storage.Task) {
	o.terminal = append(o.terminal, apply)
}

// recoveryPlanLoadFixture builds an in-flight Vitess apply whose recovery is
// about to load its plan, with the plan store scripted by the caller.
func recoveryPlanLoadFixture(plans storage.PlanStore) (*LocalClient, *storage.Apply, []*storage.Task, *exactProgressApplyStore) {
	operationID := int64(3)
	apply := &storage.Apply{
		ID:              21,
		ApplyIdentifier: "apply-recover-plan",
		PlanID:          5,
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		Engine:          storage.EnginePlanetScale,
		State:           state.Apply.Running,
	}
	tasks := []*storage.Task{{
		ID:               2,
		ApplyID:          apply.ID,
		ApplyOperationID: &operationID,
		TaskIdentifier:   "task-recover-plan",
		Database:         "testdb",
		DatabaseType:     storage.DatabaseTypeVitess,
		Namespace:        "commerce",
		TableName:        "users",
		DDL:              "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		DDLAction:        "alter",
		State:            state.Task.Running,
	}}
	applyStore := &exactProgressApplyStore{apply: apply}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{
			applies:         applyStore,
			tasks:           &exactProgressTaskStore{tasks: tasks},
			controlRequests: &testControlRequestStore{},
			plans:           plans,
		},
		logger: slog.Default(),
	}
	return client, apply, tasks, applyStore
}

// Recovery must not convert a transient storage failure on the plan load into
// terminal apply state: the engine-side work (a checkpointed copy or a live
// deploy request) is untouched. The recovery attempt exits with an error so
// the claim is released and a later attempt retries against intact storage,
// and no terminal notification reaches the apply's observer.
func TestResumeApplyPlanLoadStorageErrorStaysRecoverable(t *testing.T) {
	storageErr := errors.New("storage unavailable")
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{err: storageErr})
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.ErrorIs(t, err, storageErr)
	assert.ErrorContains(t, err, "apply-recover-plan")
	assert.True(t, state.IsState(applyStore.apply.State, state.Apply.Running),
		"in-flight apply must stay recoverable, not terminal: got %s", applyStore.apply.State)
	assert.False(t, state.IsTerminalApplyState(applyStore.apply.State))
	assert.Empty(t, applyStore.apply.ErrorMessage)
	assert.Empty(t, observer.terminal, "a transient plan-load failure must not notify the terminal observer")
}

// stoppedApplyWithPendingStartFixture builds a stopped apply claimed for a
// pending start — the stored row already moved to resuming, the drive still
// holding the claim-time snapshot — whose `users` task rests stopped beside a
// sibling task for `orders` in the given state. The sibling belongs to the same
// operation. The plan store is scripted to fail, so a resume that goes on to
// load its plan is told apart from one refused before it.
func stoppedApplyWithPendingStartFixture(siblingState, siblingMessage string) (*LocalClient, *storage.Apply, []*storage.Task, *exactProgressApplyStore, *testControlRequestStore, error) {
	planErr := errors.New("the resume must reach the plan load")
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{err: planErr})
	apply.State = state.Apply.Stopped
	applyStore.apply = &storage.Apply{}
	*applyStore.apply = *apply
	applyStore.apply.State = state.Apply.Resuming
	tasks[0].State = state.Task.Stopped
	sibling := *tasks[0]
	sibling.ID = 3
	sibling.TaskIdentifier = "task-recover-plan-orders"
	sibling.TableName = "orders"
	sibling.State = siblingState
	sibling.ErrorMessage = siblingMessage
	tasks = append(tasks, &sibling)
	client.storage.(*exactProgressStorage).tasks = &exactProgressTaskStore{tasks: tasks}
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationStart)
	client.storage.(*exactProgressStorage).controlRequests = requests
	return client, apply, tasks, applyStore, requests, planErr
}

const duplicateKeyFailureMessage = "Existing rows hold duplicate values for a unique key. Resolve the duplicates before applying a change that adds or narrows that key."

// An operator stops an apply whose `orders` table had already failed while
// `users` was still to run, then starts it. The failure decided the schema
// change before the stop, so the start must not re-plan the failed table and
// run its statement again. The start is refused with the failure, the apply
// records it in place of the stopped state, the stopped sibling settles failed
// with the same reason, and the operator is told to plan the change again. No
// plan is loaded and no engine work starts.
func TestResumeStoppedApplyRefusesAStartOverAFailedTask(t *testing.T) {
	client, apply, tasks, applyStore, requests, _ := stoppedApplyWithPendingStartFixture(state.Task.Failed, duplicateKeyFailureMessage)
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.NoError(t, err)
	want := "start refused: table orders failed before the apply was stopped (" + duplicateKeyFailureMessage + "). Plan the schema change again and apply the new plan"
	assert.Equal(t, state.Apply.Failed, applyStore.apply.State)
	assert.Equal(t, want, applyStore.apply.ErrorMessage)
	assert.Equal(t, state.Task.Failed, tasks[0].State, "the stopped sibling settles with the apply rather than staying resumable")
	assert.Equal(t, want, tasks[0].ErrorMessage)
	assert.Equal(t, duplicateKeyFailureMessage, tasks[1].ErrorMessage, "the failed task keeps its own reason")
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, requests.requests[0].Status, "the start is answered, not left pending")
	assert.Contains(t, requests.requests[0].ErrorMessage, want)
	require.Len(t, observer.terminal, 1, "the failed outcome posts its summary")
}

// A stopped apply whose other table already completed is the usual shape a
// start finds, and a completed sibling is no reason to refuse it: the resume
// continues to the plan load with the start still pending for it.
func TestResumeStoppedApplyStartIsNotRefusedByCompletedSibling(t *testing.T) {
	client, apply, tasks, applyStore, requests, planErr := stoppedApplyWithPendingStartFixture(state.Task.Completed, "")

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.ErrorIs(t, err, planErr, "the start must not be refused; the resume continues to the plan load")
	assert.Equal(t, state.Apply.Resuming, applyStore.apply.State)
	assert.Empty(t, applyStore.apply.ErrorMessage)
	assert.Equal(t, state.Task.Stopped, tasks[0].State)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status)
}

// A retryable failure is resumable by design — the next claim requeues the
// task — so a retryable sibling beside a stopped table does not refuse the
// start either; only a permanent failure does.
func TestResumeStoppedApplyStartIsNotRefusedByRetryableSibling(t *testing.T) {
	client, apply, tasks, applyStore, requests, planErr := stoppedApplyWithPendingStartFixture(state.Task.FailedRetryable, "engine busy")

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.ErrorIs(t, err, planErr, "the start must not be refused; the resume continues to the plan load")
	assert.Equal(t, state.Apply.Resuming, applyStore.apply.State)
	assert.Empty(t, applyStore.apply.ErrorMessage)
	assert.Equal(t, state.Task.Stopped, tasks[0].State)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status)
}

// A rollout's start is claimed one operation at a time, so the drive that
// refuses it holds an operation lease only and owns its operation's tasks, not
// the parent row. The refusal fails the operation's tasks — the stopped
// sibling with the refusal, the failed task keeping its own reason — and
// returns without writing the parent or answering the start: the operator
// derives the operation row from the tasks, projects the parent under the
// rollout's failure policy (ST-1), and settles the start from the projected
// outcome (SettlePendingStartForResolvedApply). No plan is loaded.
func TestResumeStoppedOperationRefusesAStartOverAFailedTaskWithoutWritingTheParent(t *testing.T) {
	client, apply, tasks, applyStore, requests, _ := stoppedApplyWithPendingStartFixture(state.Task.Failed, duplicateKeyFailureMessage)
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)
	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: apply.ID, OperationID: *tasks[0].ApplyOperationID, Owner: "driver", Token: "token"})

	err := client.resumeApplyWithTasks(ctx, apply, nil, tasks, nil, false, false)

	require.NoError(t, err)
	want := "start refused: table orders failed before the apply was stopped (" + duplicateKeyFailureMessage + "). Plan the schema change again and apply the new plan"
	assert.Equal(t, state.Task.Failed, tasks[0].State, "the operation's stopped task settles failed for the operator to derive the operation row from")
	assert.Equal(t, want, tasks[0].ErrorMessage)
	assert.Equal(t, duplicateKeyFailureMessage, tasks[1].ErrorMessage)
	assert.Equal(t, state.Apply.Resuming, applyStore.apply.State, "the parent row is the projection's to write")
	assert.Empty(t, applyStore.apply.ErrorMessage)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status, "the start is the projection's to settle from the parent's outcome")
	assert.Empty(t, observer.terminal, "the summary posts from the projection, not from the operation drive")
}

// An operator stops a rollout in which one deployment's table had already
// failed and another deployment's table was still running, then starts it.
// The failed table belongs to a sibling operation, whose failure the rollout
// projection weighs under the apply's failure policy (ST-1); it is not the
// resumed operation's verdict, so the start is not refused and the resume
// goes on to load its plan. The resume is proven to have continued by the
// plan-load failure it runs into, which a refused start would never reach.
//
// No production drive loads two operations' tasks under a pending start: a
// rollout's start is claimed per operation (ResumeApplyOperation), where the
// failed deployment's own drive refuses it, and the whole-apply drive
// (ResumeApply) is reached only by stop reconciliation, which consumes a
// pending stop and stands down. This pins the one-operation check that keeps
// the refusal to the drive's own operation should a whole-apply start drive
// ever be added.
func TestResumeStoppedRolloutStartIsNotRefusedBySiblingOperationFailure(t *testing.T) {
	planErr := errors.New("the resume must reach the plan load")
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{err: planErr})
	apply.State = state.Apply.Stopped
	applyStore.apply = &storage.Apply{}
	*applyStore.apply = *apply
	applyStore.apply.State = state.Apply.Resuming
	siblingOperationID := int64(4)
	sibling := *tasks[0]
	sibling.ID = 3
	sibling.ApplyOperationID = &siblingOperationID
	sibling.TaskIdentifier = "task-recover-plan-sibling"
	sibling.TableName = "orders"
	sibling.State = state.Task.Failed
	sibling.ErrorMessage = "Existing rows hold duplicate values for a unique key. Resolve the duplicates before applying a change that adds or narrows that key."
	tasks = append(tasks, &sibling)
	client.storage.(*exactProgressStorage).tasks = &exactProgressTaskStore{tasks: tasks}
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationStart)
	client.storage.(*exactProgressStorage).controlRequests = requests
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.ErrorIs(t, err, planErr, "the start must not be refused; the resume continues to the plan load")
	assert.Equal(t, state.Apply.Resuming, applyStore.apply.State, "the apply is not failed from the sibling's task")
	assert.Empty(t, applyStore.apply.ErrorMessage)
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status, "the start stays pending for the resume it admitted")
	assert.Empty(t, observer.terminal, "no terminal outcome is posted")
}

// A resume claim that finds a pending cancel against a schema change already
// holding its revert window refuses the cancel — and then keeps going. The
// refusal resolved the operator's request but paused nothing, so the claim
// still owes the apply the resume it was admitted for; a drive that exited on
// the refusal would strand a live revert window with no drive watching it
// (CO-5). The resume is proven to have continued by the plan-load failure it
// runs into, which a drive that had stood down would never reach.
func TestResumeApplyContinuesPastARefusedCancelInTheRevertWindow(t *testing.T) {
	storageErr := errors.New("storage unavailable")
	client, apply, tasks, _ := recoveryPlanLoadFixture(&scriptedPlanStore{err: storageErr})
	tasks[0].State = state.Task.RevertWindow
	requests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCancel,
		Status:      storage.ControlRequestPending,
		RequestedBy: "operator",
	}}}
	client.storage.(*exactProgressStorage).controlRequests = requests

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.ErrorIs(t, err, storageErr, "the resume must have continued past the refusal to reach the plan load")
	assert.Equal(t, state.Task.RevertWindow, tasks[0].State, "the cut-over task keeps its revert window")
	resolved, err := requests.GetByOperation(t.Context(), apply.ID, storage.ControlOperationCancel)
	require.NoError(t, err)
	require.NotNil(t, resolved)
	assert.Equal(t, storage.ControlRequestFailed, resolved.Status, "the operator's cancel is refused, not left pending")
}

// A confirmed-missing plan row (a nil plan with no read error) is
// unrecoverable — the reviewed DDL cannot be rebuilt — so recovery fails the
// apply with an operator-facing reason and notifies its terminal observer.
func TestResumeApplyMissingPlanFailsApply(t *testing.T) {
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{})
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
	client.storage.(*exactProgressStorage).controlRequests = requests
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.NoError(t, err)
	assert.True(t, state.IsState(applyStore.apply.State, state.Apply.Failed),
		"apply with no plan row must fail, got %s", applyStore.apply.State)
	assert.Equal(t, "plan not found during recovery", applyStore.apply.ErrorMessage)
	assert.NotNil(t, applyStore.apply.CompletedAt, "a failed apply must record its completion time")
	assert.True(t, state.IsState(tasks[0].State, state.Task.Failed),
		"in-flight task must fail with its apply, got %s", tasks[0].State)
	assert.Equal(t, "plan not found during recovery", tasks[0].ErrorMessage)
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, requests.requests[0].Status,
		"the terminal outcome outran the pending revert")
	require.Len(t, observer.terminal, 1)
	assert.True(t, state.IsState(observer.terminal[0].State, state.Apply.Failed))
}

// When another actor settles the apply between the recovery claim and the
// plan-missing terminalization (e.g. a raced Stop()), the stored terminal
// state wins: it is not overwritten, and the observer is notified with the
// settled verdict rather than the stale in-flight state this recovery
// attempt was holding.
func TestResumeApplyMissingPlanAdoptsConcurrentTerminalState(t *testing.T) {
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{})
	settled := *apply
	settled.State = state.Apply.Stopped
	settled.ErrorMessage = "stopped by operator"
	applyStore.apply = &settled
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.NoError(t, err)
	assert.True(t, state.IsState(applyStore.apply.State, state.Apply.Stopped),
		"concurrently-settled state must not be overwritten, got %s", applyStore.apply.State)
	assert.Equal(t, "stopped by operator", applyStore.apply.ErrorMessage)
	require.Len(t, observer.terminal, 1)
	assert.True(t, state.IsState(observer.terminal[0].State, state.Apply.Stopped),
		"observer must see the settled verdict, got %s", observer.terminal[0].State)
}

// A task whose table no longer appears in the resume re-plan diff has no
// remaining work: the live schema already matches the reviewed target (the
// engine finished the change before the previous drive lost the apply). The
// re-plan settles it — the task row is durably marked completed with full
// progress — and reports it in CompletedCount so the caller can terminalize
// the apply from settled rows.
func TestReplanAndFilterTasks_SettledTaskPersistsCompleted(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, &engine.PlanResult{})
	logs := &mockApplyLogStore{}
	c.storage = &exactProgressStorage{plans: store, tasks: &exactProgressTaskStore{}, logs: logs}

	apply := &storage.Apply{ID: 21, ApplyIdentifier: "apply-replan-settle", Database: "testapp"}
	tasks := []*storage.Task{{
		TaskIdentifier: "task_1",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		State:          state.Task.FailedRetryable,
	}}

	rp, err := c.replanAndFilterTasks(t.Context(), apply, tasks, &storage.Plan{})
	require.NoError(t, err)
	assert.Empty(t, rp.ActiveTasks)
	assert.Equal(t, int64(1), rp.CompletedCount)
	assert.True(t, state.IsState(tasks[0].State, state.Task.Completed),
		"a task whose table left the diff is settled completed, got %s", tasks[0].State)
	assert.EqualValues(t, 100, tasks[0].ProgressPercent)
	assert.NotNil(t, tasks[0].CompletedAt)
	assert.True(t, hasLogMessageContaining(logs.logs, "Task task_1 already completed (live schema matches the reviewed target)"),
		"a landed settlement records its transition in the apply's durable log")
}

// A multi-statement table whose driver crashed after executing one statement
// but before recording its outcome resumes with that statement gone from the
// re-plan diff while its sibling statements remain. Because every remaining
// statement is the reviewed DDL of a sibling task that has not run, the
// re-plan settles the landed task completed without re-executing it and keeps
// only the siblings active, each on its own reviewed statement.
func TestReplanAndFilterTasks_LandedStatementSettlesCompleted(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	remaining := &engine.PlanResult{
		Changes: []engine.SchemaChange{{
			Namespace: "testapp",
			TableChanges: []engine.TableChange{
				{Table: "users", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE `users` ADD COLUMN `name` varchar(255)"},
				{Table: "users", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE `users` ADD INDEX (`name`)"},
			},
		}},
	}
	c := newPlanMaterializeClientWithPlan(store, remaining)
	logs := &mockApplyLogStore{}
	c.storage = &exactProgressStorage{plans: store, tasks: &exactProgressTaskStore{}, logs: logs}

	apply := &storage.Apply{ID: 21, ApplyIdentifier: "apply-replan-landed", Database: "testapp"}
	usersTask := func(id, reviewed string) *storage.Task {
		return &storage.Task{
			TaskIdentifier: id,
			Namespace:      "testapp",
			TableName:      "users",
			DDLAction:      "alter",
			DDL:            reviewed,
			State:          state.Task.Stopped,
		}
	}
	tasks := []*storage.Task{
		usersTask("task_email", "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"),
		usersTask("task_name", "ALTER TABLE `users` ADD COLUMN `name` varchar(255)"),
		usersTask("task_idx", "ALTER TABLE `users` ADD INDEX (`name`)"),
	}

	rp, err := c.replanAndFilterTasks(t.Context(), apply, tasks, &storage.Plan{})
	require.NoError(t, err)
	assert.Equal(t, int64(1), rp.CompletedCount)
	require.Len(t, rp.ActiveTasks, 2)
	assert.Equal(t, "task_name", rp.ActiveTasks[0].TaskIdentifier)
	assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `name` varchar(255)", rp.ActiveTasks[0].DDL)
	assert.Equal(t, "task_idx", rp.ActiveTasks[1].TaskIdentifier)
	assert.Equal(t, "ALTER TABLE `users` ADD INDEX (`name`)", rp.ActiveTasks[1].DDL)

	assert.True(t, state.IsState(tasks[0].State, state.Task.Completed),
		"the task whose statement landed is settled completed, got %s", tasks[0].State)
	assert.EqualValues(t, 100, tasks[0].ProgressPercent)
	assert.NotNil(t, tasks[0].CompletedAt)
	assert.True(t, hasLogMessageContaining(logs.logs, "Task task_email already completed (its statement landed before its outcome was recorded)"),
		"a landed settlement records its transition in the apply's durable log")
}

// Settling a no-remaining-work task is only real once its completed state
// durably lands. When the task store refuses the write — here a lease-guarded
// update that lost the drive's lease to a peer driver — the re-plan must fail
// closed instead of counting the task settled: the caller terminalizes the
// parent apply from this partition, and completing the apply over a task row
// that durably stays non-terminal would strand the pair in contradictory
// states. The returned error aborts the resume so a later claim redoes the
// settlement under a current lease.
func TestReplanAndFilterTasks_FailsClosedWhenCompletedWriteRefused(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, &engine.PlanResult{})
	logs := &mockApplyLogStore{}
	c.storage = &exactProgressStorage{
		plans: store,
		tasks: &exactProgressTaskStore{err: storage.ErrApplyLeaseLost},
		logs:  logs,
	}

	apply := &storage.Apply{ID: 21, ApplyIdentifier: "apply-replan-lease-lost", Database: "testapp"}
	tasks := []*storage.Task{{
		TaskIdentifier: "task_1",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		State:          state.Task.FailedRetryable,
	}}

	rp, err := c.replanAndFilterTasks(t.Context(), apply, tasks, &storage.Plan{})
	require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
	assert.ErrorContains(t, err, "task_1")
	assert.Nil(t, rp, "a refused settlement write must not yield a partition the caller could terminalize from")
	assert.Empty(t, logs.logs, "the durable log must not claim a transition the task row does not carry")
}

// The sequential resume loop settles a task whose table already has the
// desired schema (its cutover raced the re-plan) by writing the task row
// completed. That settlement is only real once the write durably lands: the
// loop's finalization derives the apply's terminal state from these task rows,
// so a refused write — here a lease-guarded update that lost the drive's lease
// to a peer driver — must abort the resume without finalizing. The apply stays
// active for a later claim to redo the settlement under a current lease, and
// the durable log records no transition the task row does not carry.
func TestResumeApplySequential_AbortsWhenRacedCutoverSettlementRefused(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, &engine.PlanResult{})
	c.heartbeatInterval = time.Hour

	apply := &storage.Apply{
		ID:              21,
		ApplyIdentifier: "apply-sequential-settle-refused",
		Database:        "testapp",
		Environment:     "staging",
		State:           state.Apply.Running,
	}
	task := &storage.Task{
		ID:             1,
		ApplyID:        apply.ID,
		TaskIdentifier: "task_1",
		Database:       "testapp",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		State:          state.Task.Running,
	}
	applies := &snapshotApplyStore{stored: *apply}
	logs := &mockApplyLogStore{}
	c.storage = &exactProgressStorage{
		plans:   store,
		applies: applies,
		tasks: &updateFailingTaskStore{
			exactProgressTaskStore: &exactProgressTaskStore{tasks: []*storage.Task{task}},
			updateErr:              storage.ErrApplyLeaseLost,
		},
		controlRequests: &testControlRequestStore{},
		logs:            logs,
	}

	require.NoError(t, c.resumeApplySequential(t.Context(), apply, []*storage.Task{task}, &storage.Plan{}, nil))

	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.True(t, state.IsState(stored.State, state.Apply.Running),
		"a refused settlement write must abort the resume before finalization, leaving the apply claimable; stored state was %q", stored.State)
	assert.False(t, state.IsTerminalApplyState(stored.State),
		"the apply must not terminalize over a task row that durably stays non-terminal")
	assert.Nil(t, stored.CompletedAt)
	assert.Empty(t, logs.logs, "the durable log must not claim a transition the task row does not carry")
}

// landedSiblingEngine re-plans to a fixed remaining diff and completes any
// statement it is asked to apply on the first progress poll, recording what it
// was asked to run so a test can assert which statements executed.
type landedSiblingEngine struct {
	fakePlanEngine
	applied []string
}

func (e *landedSiblingEngine) Apply(_ context.Context, req *engine.ApplyRequest) (*engine.ApplyResult, error) {
	for _, change := range req.Changes {
		for _, tc := range change.TableChanges {
			e.applied = append(e.applied, tc.DDL)
		}
	}
	return &engine.ApplyResult{Accepted: true}, nil
}

func (e *landedSiblingEngine) Progress(context.Context, *engine.ProgressRequest) (*engine.ProgressResult, error) {
	return &engine.ProgressResult{State: engine.StateCompleted}, nil
}

// newLandedSiblingResume builds a sequential resume over two tasks on one
// table whose per-task re-plan lists only the second task's statement: the
// first task's statement landed on the table after the resume's initial
// re-plan handed it over as active.
func newLandedSiblingResume(t *testing.T, taskStore storage.TaskStore, logs *mockApplyLogStore) (*LocalClient, *landedSiblingEngine, *storage.Apply, *snapshotApplyStore, []*storage.Task) {
	t.Helper()
	const (
		emailDDL = "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
		nameDDL  = "ALTER TABLE `users` ADD COLUMN `name` varchar(255)"
	)
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, &engine.PlanResult{
		Changes: []engine.SchemaChange{{
			Namespace:    "testapp",
			TableChanges: []engine.TableChange{{Table: "users", Operation: ddl.StatementAlterTable, DDL: nameDDL}},
		}},
	})
	eng := &landedSiblingEngine{fakePlanEngine: c.spiritEngine.(fakePlanEngine)}
	c.spiritEngine = eng
	c.heartbeatInterval = time.Hour
	c.taskPollIntervalOverride = time.Millisecond

	apply := &storage.Apply{
		ID:              21,
		ApplyIdentifier: "apply-sequential-landed",
		Database:        "testapp",
		Environment:     "staging",
		State:           state.Apply.Running,
	}
	usersTask := func(id int64, identifier, reviewed string) *storage.Task {
		return &storage.Task{
			ID:             id,
			ApplyID:        apply.ID,
			TaskIdentifier: identifier,
			Database:       "testapp",
			Namespace:      "testapp",
			TableName:      "users",
			DDLAction:      "alter",
			DDL:            reviewed,
			State:          state.Task.Running,
		}
	}
	tasks := []*storage.Task{
		usersTask(1, "task_email", emailDDL),
		usersTask(2, "task_name", nameDDL),
	}
	applies := &snapshotApplyStore{stored: *apply}
	c.storage = &exactProgressStorage{
		plans:           store,
		applies:         applies,
		tasks:           taskStore,
		controlRequests: &testControlRequestStore{},
		logs:            logs,
	}
	return c, eng, apply, applies, tasks
}

// The sequential resume loop re-plans freshly before each task, so a statement
// can leave the diff between the resume's initial re-plan and the task's own
// turn. When the table's remaining statements are all the reviewed DDL of a
// sibling that has not run, the task's own statement is what landed: the loop
// settles it completed without handing it to the engine, records the
// settlement in the apply log, and runs only the sibling's statement, so the
// apply completes with each statement executed at most once.
func TestResumeApplySequential_SettlesLandedStatementWithoutReexecution(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	taskStore.tasks = tasks

	require.NoError(t, c.resumeApplySequential(t.Context(), apply, tasks, &storage.Plan{}, nil))

	landed, sibling := tasks[0], tasks[1]
	assert.True(t, state.IsState(landed.State, state.Task.Completed),
		"the task whose statement landed is settled completed, got %s", landed.State)
	assert.EqualValues(t, 100, landed.ProgressPercent)
	assert.NotNil(t, landed.CompletedAt)
	assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", landed.DDL, "a landed task keeps the DDL it was reviewed with")
	assert.True(t, hasLogMessageContaining(logs.logs, "Task task_email already completed (its statement landed before its outcome was recorded)"),
		"the landed settlement records its transition in the apply's durable log")
	assert.False(t, hasLogMessageContaining(logs.logs, "Task task_email resumed"),
		"a landed task is never handed to the engine")

	assert.True(t, state.IsState(sibling.State, state.Task.Completed), "the sibling runs to completion, got %s", sibling.State)
	assert.Equal(t, []string{"ALTER TABLE `users` ADD COLUMN `name` varchar(255)"}, eng.applied,
		"only the sibling's statement reaches the engine")

	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.True(t, state.IsState(stored.State, state.Apply.Completed), "stored apply state was %q", stored.State)
	assert.NotNil(t, stored.CompletedAt)
}

// A sequential drive failed its first task permanently, then exited before it
// cancelled the second task or recorded the apply failed, so the apply was
// re-claimed running. The failed task's statement had landed on the table
// before the engine reported the failure, so the resume's re-plan reads its
// table as done. The failure still decides the apply: the re-claim records the
// apply failed with that task's error, leaves the task failed, cancels the
// second task, and hands nothing to the engine, rather than settling the
// failed task completed and running the rest.
func TestResumeApplyWithTasks_FailedTaskWhoseStatementLandedKeepsItsVerdict(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	applies.stored = *apply
	store := c.storage.(*exactProgressStorage)
	store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	failed, pending := tasks[0], tasks[1]
	failed.State = state.Task.Failed
	failed.ErrorMessage = "lost connection to the target during cutover"
	pending.State = state.Task.Pending
	taskStore.tasks = tasks
	observer := &terminalRecordingObserver{}
	c.SetObserver(apply.ID, observer)

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.Equal(t, state.Apply.Failed, stored.State)
	assert.Equal(t, "table users failed: lost connection to the target during cutover", stored.ErrorMessage)
	assert.Equal(t, state.Task.Failed, failed.State, "the failed task is not settled completed by the re-plan")
	assert.Equal(t, state.Task.Cancelled, pending.State, "the task behind a permanent failure does not run")
	assert.Empty(t, eng.applied, "nothing reaches the engine after a permanent failure")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
}

// A drive lost its connection to the target mid-copy on `users` and exited
// before it saved the failure, so a later conflict check settled the task
// failed_retryable from the engine's report while the apply stayed running
// under a stale lease. When recovery reclaims that running apply, the task is
// requeued like any retried task: the re-run is counted as an attempt, and the
// earlier failure's reason does not survive onto the completed row.
func TestResumeApplyWithTasks_RequeuesARetryableTaskUnderARunningApply(t *testing.T) {
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, &mockApplyLogStore{})
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	applies.stored = *apply
	c.storage.(*exactProgressStorage).plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	landed, retried := tasks[0], tasks[1]
	now := time.Now()
	landed.State = state.Task.Completed
	landed.CompletedAt = &now
	retried.State = state.Task.FailedRetryable
	retried.ErrorMessage = "lost connection to the target during the copy"
	taskStore.tasks = tasks

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	assert.Equal(t, []string{"ALTER TABLE `users` ADD COLUMN `name` varchar(255)"}, eng.applied, "only the retried task runs")
	assert.Equal(t, state.Task.Completed, retried.State)
	assert.Equal(t, 1, retried.Attempt, "the retry is counted as an attempt")
	assert.Empty(t, retried.ErrorMessage, "a completed task carries no failure reason")
	assert.Equal(t, 0, landed.Attempt, "a completed task is not requeued")
	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.Equal(t, state.Apply.Completed, stored.State)
}

// The same re-claim, but the failed task's table has left the re-plan diff
// entirely: live already matches the reviewed target for it, so the re-plan
// would otherwise read the table as done. The stored failure still decides the
// apply, the task stays failed, the task behind it is cancelled, and nothing
// reaches the engine.
func TestResumeApplyWithTasks_FailedTaskWhoseTableLeftTheDiffKeepsItsVerdict(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	applies.stored = *apply
	store := c.storage.(*exactProgressStorage)
	store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	failed, pending := tasks[0], tasks[1]
	failed.TableName = "orders"
	failed.DDL = "ALTER TABLE `orders` ADD COLUMN `email` varchar(255)"
	failed.State = state.Task.Failed
	failed.ErrorMessage = "lost connection to the target during cutover"
	pending.State = state.Task.Pending
	taskStore.tasks = tasks
	observer := &terminalRecordingObserver{}
	c.SetObserver(apply.ID, observer)

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.Equal(t, state.Apply.Failed, stored.State)
	assert.Equal(t, "table orders failed: lost connection to the target during cutover", stored.ErrorMessage)
	assert.Equal(t, state.Task.Failed, failed.State, "a table that left the diff does not settle its failed task completed")
	assert.Equal(t, state.Task.Cancelled, pending.State, "the task behind a permanent failure does not run")
	assert.Empty(t, eng.applied, "nothing reaches the engine after a permanent failure")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
}

// An apply paused for an automatic retry holds a permanently failed task ahead of
// a task that never ran, and an operator's start admits the claim. The stored
// failure is the first thing the sequential drive would read, so the apply
// fails from it without resuming anything, and the start is answered with that
// failure rather than reported completed over a resume that never happened
// (CO-2). The task behind the failure is cancelled, as on every sequential
// failure.
func TestResumeApplyWithTasks_FailedTaskAheadOfPendingTaskAnswersTheAdmittingStart(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	apply.State = state.Apply.FailedRetryable
	applies.stored = *apply
	store := c.storage.(*exactProgressStorage)
	store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationStart)
	store.controlRequests = requests
	failed, pending := tasks[0], tasks[1]
	failed.State = state.Task.Failed
	failed.ErrorMessage = "lost connection to the target during cutover"
	pending.State = state.Task.Pending
	taskStore.tasks = tasks
	observer := &terminalRecordingObserver{}
	c.SetObserver(apply.ID, observer)

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	assert.Equal(t, state.Apply.Failed, applies.stored.State)
	assert.Equal(t, "table users failed: lost connection to the target during cutover", applies.stored.ErrorMessage)
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, requests.requests[0].Status,
		"the start that admitted the claim is answered with the failure, not reported completed")
	assert.Contains(t, requests.requests[0].ErrorMessage, "lost connection to the target during cutover")
	assert.Equal(t, state.Task.Cancelled, pending.State, "the task behind a permanent failure does not run")
	assert.Empty(t, eng.applied, "nothing reaches the engine after a permanent failure")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
}

// A landed-statement settlement on the sequential path is only real once the
// task row's completed state durably lands. When the task store refuses the
// write — a lease-guarded update that lost the drive's lease to a peer — the
// loop must abort before running the sibling or finalizing, leaving the apply
// claimable so a later drive redoes the settlement under a current lease, and
// the durable log records no transition the task row does not carry.
func TestResumeApplySequential_AbortsWhenLandedStatementSettlementRefused(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &updateFailingTaskStore{exactProgressTaskStore: &exactProgressTaskStore{}, updateErr: storage.ErrApplyLeaseLost}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	taskStore.tasks = tasks

	require.NoError(t, c.resumeApplySequential(t.Context(), apply, tasks, &storage.Plan{}, nil))

	assert.False(t, state.IsTerminalTaskState(tasks[0].State),
		"a refused settlement write restores the task's in-memory state, got %s", tasks[0].State)
	assert.Empty(t, eng.applied, "the resume must abort before handing the sibling to the engine")
	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.True(t, state.IsState(stored.State, state.Apply.Running),
		"a refused settlement write must abort the resume before finalization, leaving the apply claimable; stored state was %q", stored.State)
	assert.Nil(t, stored.CompletedAt)
	assert.Empty(t, logs.logs, "the durable log must not claim a transition the task row does not carry")
}

// A task in an engine-monitored revert phase carries no evidence a schema
// comparison can settle: post-cutover the live schema matches the reviewed
// target until the revert lands. Revert-phase states never reach a sequential
// resume today, so if one does the resume refuses before it writes the apply
// running, compares schemas, runs the engine, or finalizes — leaving the task
// in its revert-phase state and the apply row exactly as the claim found it,
// so the apply stays claimable and each re-claim fails the same way — rather
// than settle the task completed and report a reverting change as applied.
func TestResumeApplyWithTasks_RefusesSequentialResumeOfRevertPhaseTask(t *testing.T) {
	cases := []struct {
		name       string
		taskState  string
		applyState string
	}{
		{name: "revert window open", taskState: state.Task.RevertWindow, applyState: state.Apply.RevertWindow},
		{name: "revert in flight", taskState: state.Task.Reverting, applyState: state.Apply.Reverting},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := &mockApplyLogStore{}
			taskStore := &exactProgressTaskStore{}
			c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
			plan := &storage.Plan{ID: 5}
			apply.PlanID = plan.ID
			apply.State = tc.applyState
			applies.stored = *apply
			c.storage.(*exactProgressStorage).plans = &fakePlanStore{
				getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil },
			}
			tasks[0].State = tc.taskState
			taskStore.tasks = tasks

			err := c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

			require.ErrorIs(t, err, errRevertPhaseTaskInSequentialResume)
			assert.True(t, state.IsState(tasks[0].State, tc.taskState),
				"a revert-phase task keeps its state through the refused resume, got %s", tasks[0].State)
			assert.Nil(t, tasks[0].CompletedAt)
			assert.True(t, state.IsState(tasks[1].State, state.Task.Running),
				"the sibling task is left as found, got %s", tasks[1].State)
			assert.Empty(t, eng.applied, "the resume must refuse before handing any task to the engine")
			stored, err := applies.Get(t.Context(), apply.ID)
			require.NoError(t, err)
			assert.True(t, state.IsState(stored.State, tc.applyState),
				"the resume must refuse before writing the apply running; stored state was %q", stored.State)
			assert.Nil(t, stored.CompletedAt)
			for _, entry := range logs.logs {
				assert.NotEqual(t, storage.LogEventStateTransition, entry.EventType,
					"the durable log must not record a transition the rows do not carry: %q", entry.Message)
			}
		})
	}
}

// A resume mid-revert can find one task's statement back in the re-plan diff
// while another's is not: the engine unwinds statement by statement. The task
// whose statement is absent must not be settled completed on the strength of a
// sibling that is unwinding the statement still listed — that sibling will not
// run it forward — so the re-plan refuses before any task row, apply row, or
// durable state transition is written, on the sequential and the grouped path
// alike.
func TestResumeApplyWithTasks_RevertPhaseSiblingDoesNotVouchForLandedStatement(t *testing.T) {
	for _, siblingState := range []string{state.Task.RevertWindow, state.Task.Reverting} {
		t.Run(siblingState, func(t *testing.T) {
			logs := &mockApplyLogStore{}
			taskStore := &exactProgressTaskStore{}
			c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
			plan := &storage.Plan{ID: 5}
			apply.PlanID = plan.ID
			apply.State = state.Apply.Reverting
			applies.stored = *apply
			c.storage.(*exactProgressStorage).plans = &fakePlanStore{
				getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil },
			}
			// task_email's statement is absent from the re-plan; the only
			// statement listed is task_name's, and task_name is unwinding it.
			tasks[1].State = siblingState
			taskStore.tasks = tasks

			err := c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

			require.Error(t, err)
			assert.Contains(t, err.Error(), "sibling task task_name ("+siblingState+"), which will not run it")
			assert.True(t, state.IsState(tasks[0].State, state.Task.Running),
				"the task whose statement is absent is left as found, got %s", tasks[0].State)
			assert.Nil(t, tasks[0].CompletedAt)
			assert.True(t, state.IsState(tasks[1].State, siblingState),
				"the revert-phase sibling keeps its state, got %s", tasks[1].State)
			assert.Empty(t, eng.applied, "nothing is handed to the engine")
			stored, err := applies.Get(t.Context(), apply.ID)
			require.NoError(t, err)
			assert.True(t, state.IsState(stored.State, state.Apply.Reverting),
				"the apply row is left as found; stored state was %q", stored.State)
			for _, entry := range logs.logs {
				assert.NotEqual(t, storage.LogEventStateTransition, entry.EventType,
					"the durable log must not record a settlement the re-plan refused: %q", entry.Message)
			}
		})
	}
}

// sameApplyOperation scopes sibling vouching to one apply operation. Two legacy
// tasks with no operation share the same (absent) operation; a task with an
// operation shares it only with tasks carrying the same identifier, never with
// a legacy task or a task from another operation.
func TestSameApplyOperation(t *testing.T) {
	seven, alsoSeven, eight := int64(7), int64(7), int64(8)
	assert.True(t, sameApplyOperation(nil, nil), "two legacy tasks share the absent operation")
	assert.True(t, sameApplyOperation(&seven, &alsoSeven), "equal identifiers held in different pointers are the same operation")
	assert.False(t, sameApplyOperation(&seven, &eight), "different operations")
	assert.False(t, sameApplyOperation(&seven, nil), "an operation-scoped task never shares with a legacy task")
	assert.False(t, sameApplyOperation(nil, &seven), "a legacy task never shares with an operation-scoped task")
}

// A reverted task is terminal: the revert already landed for it, so the resume
// re-plan leaves it untouched instead of re-activating it. It contributes no
// remaining resume work, and its state must survive the re-plan so the apply's
// terminal state can be derived from it.
func TestReplanAndFilterTasks_RevertedTaskStaysTerminal(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailPlan())

	apply := &storage.Apply{Database: "testapp"}
	tasks := []*storage.Task{{
		TaskIdentifier: "task_1",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		State:          state.Task.Reverted,
	}}

	rp, err := c.replanAndFilterTasks(t.Context(), apply, tasks, &storage.Plan{})
	require.NoError(t, err)
	assert.Empty(t, rp.ActiveTasks, "a reverted task carries no resume work")
	assert.Zero(t, rp.CompletedCount)
	assert.Equal(t, state.Task.Reverted, tasks[0].State, "terminal state is preserved")
}

// A reclaimed revert-phase apply reattaches to the engine like any other
// resume, but its persisted revert-phase states are the durable marker that
// revert-phase handling owns the outcome. The post-reattach persistence must
// not rewrite them to running: a driver death after that write would hand the
// next reclaim a forward-running apply whose live schema matches the reviewed
// target, and the resume re-plan would terminalize it as a success while the
// engine reverts the schema change underneath it.
func TestPersistReattachedResumeStates_PreservesRevertPhase(t *testing.T) {
	cases := []struct {
		name       string
		applyState string
		taskState  string
	}{
		{name: "revert window", applyState: state.Apply.RevertWindow, taskState: state.Task.RevertWindow},
		{name: "reverting", applyState: state.Apply.Reverting, taskState: state.Task.Reverting},
		{name: "skipping revert", applyState: state.Apply.SkippingRevert, taskState: state.Task.RevertWindow},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			apply := &storage.Apply{
				ID:              42,
				ApplyIdentifier: "apply-revert-phase",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeVitess,
				State:           tc.applyState,
			}
			tasks := []*storage.Task{{
				ID:             7,
				ApplyID:        apply.ID,
				TaskIdentifier: "task-revert-phase",
				State:          tc.taskState,
			}}
			applyStore := &exactProgressApplyStore{apply: apply}
			client := &LocalClient{
				config:  LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
				storage: &exactProgressStorage{applies: applyStore, tasks: &exactProgressTaskStore{tasks: tasks}},
				logger:  slog.Default(),
			}

			err := client.persistReattachedResumeStates(t.Context(), apply, tasks, false, false, "Resumed after reclaim")

			require.NoError(t, err)
			assert.Equal(t, tc.applyState, applyStore.apply.State, "apply keeps its revert-phase state")
			assert.Equal(t, tc.taskState, tasks[0].State, "task keeps its revert-phase state")
		})
	}
}

// Outside a revert phase, the post-reattach persistence projects the resume
// forward: tasks and the apply move to running, or to recovering during a
// deferred-cutover recovery.
func TestPersistReattachedResumeStates_ProjectsForwardStates(t *testing.T) {
	cases := []struct {
		name       string
		applyState string
		taskState  string
		wantApply  string
		wantTask   string
	}{
		{name: "resuming moves to running", applyState: state.Apply.Resuming, taskState: state.Task.Stopped, wantApply: state.Apply.Running, wantTask: state.Task.Running},
		{name: "recovering stays recovering", applyState: state.Apply.Recovering, taskState: state.Task.Recovering, wantApply: state.Apply.Recovering, wantTask: state.Task.Recovering},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			apply := &storage.Apply{
				ID:              42,
				ApplyIdentifier: "apply-forward",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeVitess,
				State:           tc.applyState,
			}
			tasks := []*storage.Task{{
				ID:             7,
				ApplyID:        apply.ID,
				TaskIdentifier: "task-forward",
				State:          tc.taskState,
			}}
			applyStore := &exactProgressApplyStore{apply: apply}
			client := &LocalClient{
				config:  LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
				storage: &exactProgressStorage{applies: applyStore, tasks: &exactProgressTaskStore{tasks: tasks}},
				logger:  slog.Default(),
			}

			err := client.persistReattachedResumeStates(t.Context(), apply, tasks, false, false, "Resumed after reclaim")

			require.NoError(t, err)
			assert.Equal(t, tc.wantApply, applyStore.apply.State)
			assert.Equal(t, tc.wantTask, tasks[0].State)
		})
	}
}

// deferredDeployGuardEngine satisfies the engine presence check in
// startDeferredDeploy; the mixed-namespace guard must reject the deploy
// before any engine method is reached, so none are implemented.
type deferredDeployGuardEngine struct{ engine.Engine }

// A deferred deploy resolves credentials once from tasks[0] and drives every
// task with them. On an engine that resolves credentials per namespace, tasks
// spanning multiple namespaces must fail closed before the engine is asked to
// start — proceeding would silently run every task against tasks[0]'s schema.
func TestStartDeferredDeployRejectsMixedNamespaces(t *testing.T) {
	apply := &storage.Apply{
		ID:              11,
		ApplyIdentifier: "apply-mixed-namespaces",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		State:           state.Apply.WaitingForDeploy,
	}
	tasks := []*storage.Task{
		{ID: 1, ApplyID: apply.ID, TaskIdentifier: "task-orders", Namespace: "orders", TableName: "users"},
		{ID: 2, ApplyID: apply.ID, TaskIdentifier: "task-billing", Namespace: "billing", TableName: "invoices"},
	}
	client := &LocalClient{
		config:       LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
		spiritEngine: deferredDeployGuardEngine{},
		storage: &controlTestStorage{
			tasks: &controlTestTaskStore{tasks: tasks},
		},
		logger: slog.Default(),
	}

	_, err := client.startDeferredDeploy(t.Context(), apply, "")

	require.Error(t, err)
	assert.ErrorContains(t, err, "tasks span multiple namespaces")
	assert.ErrorContains(t, err, apply.ApplyIdentifier)
}

// planWithheldBookkeepingTable is a stored plan reviewed under an ignore_tables
// config naming a live bookkeeping table. The table has no declaring schema
// file, so it is absent from the plan's captured files.
func planWithheldBookkeepingTable() *storage.Plan {
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{
		"testapp": {Tables: []storage.TableChange{{Namespace: "testapp", Table: "users", Operation: "alter"}}},
	}}
	plan.RecordIgnoreTables([]string{bookkeepingTable})
	return plan
}

// A resume re-plans the reviewed schema set against the live target to decide
// which tasks still owe work. That re-plan has to be asked for the same
// exclusions the plan was reviewed under, or it diffs a live schema the
// reviewed plan never saw: the withheld table has no declaring file, so it
// comes back as a DROP the reviewed plan cannot contain, and the resume is
// judging its tasks against a delta that no longer describes the same target.
func TestReplanTargetSchema_WithheldTablesTravelToTheReplan(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	var shown []string
	c := newBookkeepingTableDriftClient(store, &shown)

	replanned, err := c.replanTargetSchema(t.Context(), &storage.Apply{Database: "testapp"}, planWithheldBookkeepingTable())

	require.NoError(t, err)
	assert.Equal(t, []string{bookkeepingTable}, shown,
		"the re-plan is asked for the exclusions the plan was reviewed under")
	assert.NotContains(t, replanned, shardTableKey{namespace: "testapp", table: bookkeepingTable},
		"the withheld table is not remaining work the apply owes")
}

// The task-reconciling half of resume re-plans the same way and needs the same
// exclusions, for the same reason: it settles or keeps each task by whether its
// table is still in the delta, so the delta has to be the reviewed one.
func TestReplanAndFilterTasks_WithheldTablesTravelToTheReplan(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	var shown []string
	c := newBookkeepingTableDriftClient(store, &shown)

	tasks := []*storage.Task{{
		TaskIdentifier: "task_1",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
	}}

	rp, err := c.replanAndFilterTasks(t.Context(), &storage.Apply{Database: "testapp"}, tasks, planWithheldBookkeepingTable())

	require.NoError(t, err)
	assert.Equal(t, []string{bookkeepingTable}, shown,
		"the re-plan is asked for the exclusions the plan was reviewed under")
	require.Len(t, rp.ActiveTasks, 1)
	assert.Zero(t, rp.CompletedCount)
}

// Both resume re-plans are asked to drop what the reviewed plan's drop_tables
// named. The table is one the engine skips by its name, so a re-plan without
// the list leaves the reviewed DROP TABLE out of the delta, and a resume would
// read a drop the apply has not run yet as one that already landed.
func TestResumeReplans_DropTablesTravelToTheReplan(t *testing.T) {
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{
		"testapp": {Tables: []storage.TableChange{{Namespace: "testapp", Table: "_users_old", Operation: "drop"}}},
	}}
	plan.RecordDropTables([]string{"_users_old"})
	newClient := func(shown *[]string) *LocalClient {
		c := newPlanMaterializeClient(&fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }})
		c.config.TargetDSN = "user:pass@tcp(127.0.0.1:3306)/testapp"
		c.spiritEngine = fakePlanEngine{
			planFn: func(_ context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
				*shown = req.DropTables
				return alterUsersEmailPlan(), nil
			},
		}
		return c
	}

	t.Run("replanTargetSchema", func(t *testing.T) {
		var shown []string
		_, err := newClient(&shown).replanTargetSchema(t.Context(), &storage.Apply{Database: "testapp"}, plan)
		require.NoError(t, err)
		assert.Equal(t, []string{"_users_old"}, shown, "the re-plan is asked for the drops the plan was reviewed with")
	})

	t.Run("replanAndFilterTasks", func(t *testing.T) {
		var shown []string
		tasks := []*storage.Task{{
			TaskIdentifier: "task_1",
			Namespace:      "testapp",
			TableName:      "users",
			DDLAction:      "alter",
			DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		}}
		_, err := newClient(&shown).replanAndFilterTasks(t.Context(), &storage.Apply{Database: "testapp"}, tasks, plan)
		require.NoError(t, err)
		assert.Equal(t, []string{"_users_old"}, shown, "the re-plan is asked for the drops the plan was reviewed with")
	})
}

// The local drive resolves the plan from the operation it drives, so a rollout
// member planned against its own live schema runs its own DDL rather than the
// reviewed primary's.
func TestLocalClientDrivePlanID(t *testing.T) {
	c := &LocalClient{}
	apply := &storage.Apply{ApplyIdentifier: "apply-1", PlanID: 10}

	t.Run("a whole-apply drive runs the apply's plan", func(t *testing.T) {
		planID, err := c.drivePlanID(apply, nil)
		require.NoError(t, err)
		assert.Equal(t, int64(10), planID)
	})

	t.Run("a member that shares the reviewed plan runs the apply's plan", func(t *testing.T) {
		planID, err := c.drivePlanID(apply, &storage.ApplyOperation{ID: 1, Target: "testapp-001"})
		require.NoError(t, err)
		assert.Equal(t, int64(10), planID)
	})

	t.Run("a member planned on its own runs its own plan", func(t *testing.T) {
		planID, err := c.drivePlanID(apply, &storage.ApplyOperation{ID: 2, Target: "testapp-002", PlanID: 11})
		require.NoError(t, err)
		assert.Equal(t, int64(11), planID)
	})

	t.Run("an operation with no plan on either row is not drivable", func(t *testing.T) {
		_, err := c.drivePlanID(&storage.Apply{ApplyIdentifier: "apply-2"}, &storage.ApplyOperation{ID: 3, Deployment: "eu"})
		require.Error(t, err)
	})

	t.Run("a whole-apply drive with no plan is not drivable", func(t *testing.T) {
		_, err := c.drivePlanID(&storage.Apply{ApplyIdentifier: "apply-3"}, nil)
		require.Error(t, err)
	})
}

// A retryable failure paused the apply mid-copy of `users`, and a driver claims
// it to retry. The drive requeues the failed_retryable task to pending before
// driving it, and that write fails. The task row is still at rest, so the drive
// must exit with an error before writing the apply running or handing anything
// to the engine: running the DDL while storage records the task at rest would
// leave a copy no stored state accounts for. The apply stays retryable so the
// next claim retries the requeue.
func TestResumeApplyWithTasks_RetryStaysPendingWhenRetryableTaskRequeueFails(t *testing.T) {
	storageErr := errors.New("storage unavailable")
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailPlan())
	eng := &landedSiblingEngine{fakePlanEngine: c.spiritEngine.(fakePlanEngine)}
	c.spiritEngine = eng
	c.heartbeatInterval = time.Hour

	plan := &storage.Plan{ID: 5}
	apply := &storage.Apply{
		ID:              22,
		ApplyIdentifier: "apply-retry-requeue-refused",
		PlanID:          plan.ID,
		Database:        "testapp",
		Environment:     "staging",
		State:           state.Apply.FailedRetryable,
		ErrorMessage:    "engine connection reset",
	}
	task := &storage.Task{
		ID:             1,
		ApplyID:        apply.ID,
		TaskIdentifier: "task_email",
		Database:       "testapp",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		State:          state.Task.FailedRetryable,
		ErrorMessage:   "engine connection reset",
	}
	applies := &snapshotApplyStore{stored: *apply}
	logs := &mockApplyLogStore{}
	c.storage = &exactProgressStorage{
		plans:   &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }},
		applies: applies,
		tasks: &updateFailingTaskStore{
			exactProgressTaskStore: &exactProgressTaskStore{tasks: []*storage.Task{task}},
			updateErr:              storageErr,
		},
		controlRequests: &testControlRequestStore{},
		logs:            logs,
	}

	err := c.resumeApplyWithTasks(t.Context(), apply, nil, []*storage.Task{task}, nil, false, false)

	require.ErrorIs(t, err, storageErr)
	require.ErrorIs(t, err, ErrTaskRequeueRefused)
	assert.ErrorContains(t, err, "retryable task task_email for retry of apply apply-retry-requeue-refused")
	assert.True(t, state.IsState(task.State, state.Task.FailedRetryable), "the refused requeue leaves the task retryable, got %s", task.State)
	assert.Empty(t, eng.applied, "nothing is handed to the engine")
	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.True(t, state.IsState(stored.State, state.Apply.FailedRetryable),
		"the drive exits before writing the apply running; stored state was %q", stored.State)
	assert.Equal(t, "engine connection reset", stored.ErrorMessage, "the stored apply keeps the failure it paused on")
	assert.Equal(t, "engine connection reset", apply.ErrorMessage, "the drive's own apply matches the row it never rewrote")
	for _, entry := range logs.logs {
		assert.NotEqual(t, storage.LogEventStateTransition, entry.EventType,
			"the durable log must not record a transition the rows do not carry: %q", entry.Message)
	}
}

// An operator stopped the apply mid-copy of `users` and then asked to start it
// again. The drive requeues the stopped task to pending before driving it, and
// that write fails. The task row is still stopped, so the drive must exit with
// an error before writing the apply running or handing anything to the engine,
// and the start request stays pending for the next claim.
func TestResumeApplyWithTasks_StartStaysPendingWhenStoppedTaskRequeueFails(t *testing.T) {
	storageErr := errors.New("storage unavailable")
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailPlan())
	eng := &landedSiblingEngine{fakePlanEngine: c.spiritEngine.(fakePlanEngine)}
	c.spiritEngine = eng
	c.heartbeatInterval = time.Hour

	plan := &storage.Plan{ID: 5}
	apply := &storage.Apply{
		ID:              23,
		ApplyIdentifier: "apply-start-requeue-refused",
		PlanID:          plan.ID,
		Database:        "testapp",
		Environment:     "staging",
		State:           state.Apply.Stopped,
	}
	task := &storage.Task{
		ID:             1,
		ApplyID:        apply.ID,
		TaskIdentifier: "task_email",
		Database:       "testapp",
		Namespace:      "testapp",
		TableName:      "users",
		DDLAction:      "alter",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		State:          state.Task.Stopped,
	}
	applies := &snapshotApplyStore{stored: *apply}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:   apply.ID,
		Operation: storage.ControlOperationStart,
		Status:    storage.ControlRequestPending,
	}}}
	c.storage = &exactProgressStorage{
		plans:   &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }},
		applies: applies,
		tasks: &updateFailingTaskStore{
			exactProgressTaskStore: &exactProgressTaskStore{tasks: []*storage.Task{task}},
			updateErr:              storageErr,
		},
		controlRequests: controlRequests,
		logs:            &mockApplyLogStore{},
	}

	err := c.resumeApplyWithTasks(t.Context(), apply, nil, []*storage.Task{task}, nil, false, false)

	require.ErrorIs(t, err, storageErr)
	require.ErrorIs(t, err, ErrTaskRequeueRefused)
	assert.ErrorContains(t, err, "stopped task task_email for start of apply apply-start-requeue-refused")
	assert.True(t, state.IsState(task.State, state.Task.Stopped), "the refused requeue leaves the task stopped, got %s", task.State)
	assert.Empty(t, eng.applied, "nothing is handed to the engine")
	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.True(t, state.IsState(stored.State, state.Apply.Stopped), "the drive exits before writing the apply running; stored state was %q", stored.State)
	startReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	assert.NotNil(t, startReq, "the start request stays pending for the next claim")
}

// selectiveUpdateFailingTaskStore refuses the update of one task, named by its
// identifier, and lets every other task's update through, so a test can land
// one requeue and refuse the next.
type selectiveUpdateFailingTaskStore struct {
	*exactProgressTaskStore
	failIdentifier string
	updateErr      error
}

func (s *selectiveUpdateFailingTaskStore) Update(ctx context.Context, task *storage.Task) error {
	if task.TaskIdentifier == s.failIdentifier {
		return s.updateErr
	}
	return s.exactProgressTaskStore.Update(ctx, task)
}

// A grouped Vitess apply over `users` and `orders` was stopped and the operator
// asked to start it again. The first task's requeue lands and the second's is
// refused. The requeue happens above the grouped branch, so the same exit
// applies: the start stays pending, the apply row stays stopped, and nothing is
// handed to the engine. The requeue that landed stays pending, so the next
// claim skips it and requeues only the task still stopped.
func TestResumeApplyWithTasks_StartStaysPendingWhenGroupedStoppedTaskRequeueFails(t *testing.T) {
	storageErr := errors.New("storage unavailable")
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	enginePlan := alterUsersEmailPlan()
	enginePlan.Changes[0].TableChanges = append(enginePlan.Changes[0].TableChanges, engine.TableChange{
		Table:     "orders",
		Operation: ddl.StatementAlterTable,
		DDL:       "ALTER TABLE `orders` ADD COLUMN `name` varchar(255)",
	})
	c := newPlanMaterializeClientWithPlan(store, enginePlan)
	eng := &landedSiblingEngine{fakePlanEngine: c.spiritEngine.(fakePlanEngine)}
	c.spiritEngine = eng
	c.heartbeatInterval = time.Hour

	plan := &storage.Plan{ID: 5}
	apply := &storage.Apply{
		ID:              24,
		ApplyIdentifier: "apply-grouped-start-requeue-refused",
		PlanID:          plan.ID,
		Database:        "testapp",
		DatabaseType:    storage.DatabaseTypeVitess,
		Environment:     "staging",
		State:           state.Apply.Stopped,
	}
	tasks := []*storage.Task{
		{
			ID:             1,
			ApplyID:        apply.ID,
			TaskIdentifier: "task_email",
			Database:       "testapp",
			Namespace:      "testapp",
			TableName:      "users",
			DDLAction:      "alter",
			DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			State:          state.Task.Stopped,
		},
		{
			ID:             2,
			ApplyID:        apply.ID,
			TaskIdentifier: "task_name",
			Database:       "testapp",
			Namespace:      "testapp",
			TableName:      "orders",
			DDLAction:      "alter",
			DDL:            "ALTER TABLE `orders` ADD COLUMN `name` varchar(255)",
			State:          state.Task.Stopped,
		},
	}
	applies := &snapshotApplyStore{stored: *apply}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:   apply.ID,
		Operation: storage.ControlOperationStart,
		Status:    storage.ControlRequestPending,
	}}}
	c.storage = &exactProgressStorage{
		plans:   &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }},
		applies: applies,
		tasks: &selectiveUpdateFailingTaskStore{
			exactProgressTaskStore: &exactProgressTaskStore{tasks: tasks},
			failIdentifier:         "task_name",
			updateErr:              storageErr,
		},
		controlRequests: controlRequests,
		logs:            &mockApplyLogStore{},
	}

	err := c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.ErrorIs(t, err, storageErr)
	require.ErrorIs(t, err, ErrTaskRequeueRefused)
	assert.ErrorContains(t, err, "stopped task task_name for start of apply apply-grouped-start-requeue-refused")
	assert.True(t, state.IsState(tasks[0].State, state.Task.Pending), "the requeue that landed stays pending, got %s", tasks[0].State)
	assert.True(t, state.IsState(tasks[1].State, state.Task.Stopped), "the refused requeue leaves the task stopped, got %s", tasks[1].State)
	assert.Empty(t, eng.applied, "nothing is handed to the engine")
	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.True(t, state.IsState(stored.State, state.Apply.Stopped), "the drive exits before writing the apply running; stored state was %q", stored.State)
	assert.Nil(t, stored.CompletedAt)
	startReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	assert.NotNil(t, startReq, "the start request stays pending for the next claim")
}

// A never-started finalizer settles for a pending command the way the database
// type's stop settles: a stop that pauses leaves it resumable, a stop that
// cannot pause cancels it, and a cancel always cancels it.
func TestFinalizerSettledStateForControl(t *testing.T) {
	cases := []struct {
		operation    storage.ControlOperation
		databaseType string
		want         string
	}{
		{storage.ControlOperationStop, storage.DatabaseTypeStrata, state.ApplyOperation.Stopped},
		{storage.ControlOperationStop, storage.DatabaseTypeMySQL, state.ApplyOperation.Stopped},
		{storage.ControlOperationStop, storage.DatabaseTypeVitess, state.ApplyOperation.Cancelled},
		{storage.ControlOperationCancel, storage.DatabaseTypeStrata, state.ApplyOperation.Cancelled},
		{storage.ControlOperationCancel, storage.DatabaseTypeVitess, state.ApplyOperation.Cancelled},
	}
	for _, tc := range cases {
		t.Run(string(tc.operation)+"/"+tc.databaseType, func(t *testing.T) {
			assert.Equal(t, tc.want, finalizerSettledStateForControl(tc.operation, tc.databaseType))
		})
	}
}

// A finalizer re-drive resumes from what the engine reported, and re-applies
// from the plan when the only stored state is the drive's own handoff record.
func TestFinalizerEngineResumeState(t *testing.T) {
	cases := []struct {
		name   string
		stored *storage.EngineResumeState
		want   *engine.ResumeState
	}{
		{
			name:   "handoff record only",
			stored: &storage.EngineResumeState{Metadata: finalizerEngineHandoffMetadata},
			want:   nil,
		},
		{
			// A JSON storage column hands the record back re-serialized.
			name:   "handoff record as a JSON column returns it",
			stored: &storage.EngineResumeState{Metadata: `{"group_finalizer_engine_handoff": "true"}`},
			want:   nil,
		},
		{
			name:   "engine deploy state",
			stored: &storage.EngineResumeState{MigrationContext: "deploy-ns-0", Metadata: `{"branch_name":"orders-ns-0"}`},
			want:   &engine.ResumeState{MigrationContext: "deploy-ns-0", Metadata: `{"branch_name":"orders-ns-0"}`},
		},
		{
			name:   "engine context alongside the handoff metadata",
			stored: &storage.EngineResumeState{MigrationContext: "deploy-ns-0", Metadata: finalizerEngineHandoffMetadata},
			want:   &engine.ResumeState{MigrationContext: "deploy-ns-0", Metadata: finalizerEngineHandoffMetadata},
		},
		{
			name:   "empty engine metadata",
			stored: &storage.EngineResumeState{Metadata: "{}"},
			want:   &engine.ResumeState{Metadata: "{}"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, finalizerEngineResumeState(tc.stored))
		})
	}
}

// acceptedCutoverEngine stands in for a deploy request whose cutover the
// provider accepted: the live schema already matches the reviewed target, so
// every re-plan reports no remaining change. While outage is set every
// progress poll fails, as a provider that cannot be reached does. Otherwise
// polls walk afterOutage, the deploy request's own progress once the drive
// reattaches to it. Apply records the resume state it is handed and accepts
// the reattach.
type acceptedCutoverEngine struct {
	engine.Engine
	mu            sync.Mutex
	outage        bool
	afterOutage   []*engine.ProgressResult
	progressCalls int
	reattached    []*engine.ResumeState
	// reattachOptions holds the options each reattach was handed, in order.
	reattachOptions []map[string]string
}

func (e *acceptedCutoverEngine) Name() string { return "accepted-cutover" }

func (e *acceptedCutoverEngine) ProgressIsExternallyAuthoritative() bool { return true }

func (e *acceptedCutoverEngine) Plan(context.Context, *engine.PlanRequest) (*engine.PlanResult, error) {
	return &engine.PlanResult{NoChanges: true}, nil
}

func (e *acceptedCutoverEngine) Apply(_ context.Context, req *engine.ApplyRequest) (*engine.ApplyResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.reattached = append(e.reattached, req.ResumeState)
	e.reattachOptions = append(e.reattachOptions, req.Options)
	return &engine.ApplyResult{Accepted: true, ResumeState: req.ResumeState}, nil
}

func (e *acceptedCutoverEngine) Progress(context.Context, *engine.ProgressRequest) (*engine.ProgressResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.outage {
		return nil, errors.New("get deploy request: rate limited")
	}
	i := min(e.progressCalls, len(e.afterOutage)-1)
	e.progressCalls++
	return e.afterOutage[i], nil
}

// deployRequestResumeMetadata is a stored resume state naming deploy request
// 5. branchOnlyResumeMetadata names only the branch, as the engine stores it
// before any deploy request exists.
const (
	deployRequestResumeMetadata = `{"branch_name":"branch-1","deploy_request_id":5}`
	branchOnlyResumeMetadata    = `{"branch_name":"branch-1"}`
)

// acceptedCutoverFixture builds an apply of two tables, orders and payments,
// in the given task state on a client of the given database type driving eng.
// Both tasks belong to operation 7, whose stored resume state carries
// metadata; an empty metadata stores none.
func acceptedCutoverFixture(databaseType, metadata, taskState string, eng *acceptedCutoverEngine) (*LocalClient, *storage.Apply, []*storage.Task, *snapshotApplyStore) {
	operationID := int64(7)
	apply := &storage.Apply{
		ID: 1, PlanID: 7, ApplyIdentifier: "apply-accepted-cutover", Database: "appdb",
		DatabaseType: databaseType, Environment: "staging", State: state.Apply.CuttingOver,
	}
	var tasks []*storage.Task
	for i, table := range []string{"orders", "payments"} {
		tasks = append(tasks, &storage.Task{
			ID: int64(i + 1), ApplyID: apply.ID, PlanID: 7, ApplyOperationID: &operationID,
			TaskIdentifier: "task-" + table, Database: "appdb", DatabaseType: databaseType,
			Namespace: "appdb", TableName: table, Environment: "staging", State: taskState,
			DDL: "ALTER TABLE `" + table + "` ADD COLUMN `note` varchar(255)", DDLAction: "alter",
		})
	}
	operations := &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{{
		ID: operationID, ApplyID: apply.ID, State: state.Apply.CuttingOver,
	}}}
	if metadata != "" {
		operations.data = &storage.EngineResumeState{ApplyOperationID: operationID, Metadata: metadata}
	}
	applies := &snapshotApplyStore{stored: *apply}
	client := &LocalClient{
		config: LocalConfig{Database: "appdb", Type: databaseType},
		storage: &exactProgressStorage{
			applies:         applies,
			tasks:           &stateRecordingTaskStore{exactProgressTaskStore: &exactProgressTaskStore{tasks: tasks}},
			controlRequests: &testControlRequestStore{},
			applyOperations: operations,
			plans:           &scriptedPlanStore{plan: &storage.Plan{ID: 7, SchemaFiles: schema.SchemaFiles{}}},
		},
		logger:                   slog.Default(),
		heartbeatInterval:        time.Hour,
		taskPollIntervalOverride: time.Millisecond,
	}
	if databaseType == storage.DatabaseTypeVitess {
		client.planetscaleEngine = eng
	} else {
		// A database-scoped DSN lets the re-plan diff the database as one unit
		// without schema files.
		client.config.TargetDSN = "root@tcp(127.0.0.1:3306)/appdb"
		client.spiritEngine = eng
	}
	return client, apply, tasks, applies
}

// A Vitess apply's cutover is accepted by the provider, and then the provider
// stops answering: the progress polls that would record the revert window
// fail until the drive pauses the apply for retry, resting both tables
// failed_retryable while the deploy request is in its revert window. The
// live schema already matches the reviewed target, so a resume that settled
// the tables from the re-plan would complete the apply and the operator would
// never be offered the revert. Because the stored resume state names the
// deploy request, the resume reattaches to it instead: the engine is handed
// the stored deploy request, the tables reach the revert window, and they
// complete only when the deploy request reports completion.
func TestResumeReplanReattachesToAnAcceptedCutover(t *testing.T) {
	eng := &acceptedCutoverEngine{outage: true, afterOutage: []*engine.ProgressResult{
		{State: engine.StateRevertWindow},
		{State: engine.StateCompleted},
	}}
	client, apply, tasks, applies := acceptedCutoverFixture(storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.CuttingOver, eng)
	taskStore := client.storage.Tasks().(*stateRecordingTaskStore)

	require.NoError(t, client.pollForCompletionAtomic(t.Context(), apply, tasks, nil, nil, map[string]string{}, false))
	require.Equal(t, state.Apply.FailedRetryable, applies.stored.State, "the poll outage pauses the apply")
	for _, task := range tasks {
		require.Equal(t, state.Task.FailedRetryable, task.State, "the pause rests %s retryable", task.TableName)
	}

	eng.mu.Lock()
	eng.outage = false
	eng.mu.Unlock()
	taskStore.states = nil
	resumed := applies.stored
	require.NoError(t, client.resumeApplyWithTasks(t.Context(), &resumed, nil, tasks, map[string]string{}, false, false))

	require.Len(t, eng.reattached, 1, "the resume reattaches to the engine instead of settling the tables from the re-plan")
	require.NotNil(t, eng.reattached[0])
	assert.Equal(t, deployRequestResumeMetadata, eng.reattached[0].Metadata, "the engine is handed the stored deploy request")
	assert.NotContains(t, eng.reattachOptions[0], engine.ApplyOptionReattachOnly, "a resume with no drift lets the engine start a deploy that never began")
	assert.Contains(t, taskStore.states, state.Task.RevertWindow, "the reattached drive records the revert window")
	assert.Less(t, slices.Index(taskStore.states, state.Task.RevertWindow), slices.Index(taskStore.states, state.Task.Completed),
		"the tables complete only after the revert window, from engine progress")
	assert.Equal(t, state.Apply.Completed, applies.stored.State)
	for _, task := range tasks {
		assert.Equal(t, state.Task.Completed, task.State, "table %s", task.TableName)
	}
}

// The resume re-plan keeps a task whose change landed active only when its
// engine reattaches to accepted work and the task's stored resume state names
// a deploy request. A failed_retryable task (an apply paused by a poll
// outage) and a cutting_over task (a crashed drive) are both kept. Without a
// deploy request in the resume state — nothing stored, or only the branch —
// and on an engine that does not reattach, the task settles completed from the
// schema match as before.
func TestResumeReplanKeepsLandedTaskActiveOnlyForAcceptedWork(t *testing.T) {
	cases := []struct {
		name         string
		databaseType string
		metadata     string
		taskState    string
		wantActive   bool
	}{
		{"paused vitess task with a deploy request reattaches", storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.FailedRetryable, true},
		{"crashed vitess task cutting over with a deploy request reattaches", storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.CuttingOver, true},
		{"requeued vitess task with a deploy request reattaches", storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.Pending, true},
		{"vitess task whose resume state names only a branch settles", storage.DatabaseTypeVitess, branchOnlyResumeMetadata, state.Task.FailedRetryable, false},
		{"vitess task with no stored resume state settles", storage.DatabaseTypeVitess, "", state.Task.CuttingOver, false},
		{"spirit task settles even with a deploy request in its resume state", storage.DatabaseTypeMySQL, deployRequestResumeMetadata, state.Task.CuttingOver, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, apply, tasks, _ := acceptedCutoverFixture(tc.databaseType, tc.metadata, tc.taskState, &acceptedCutoverEngine{})

			rp, err := client.replanAndFilterTasks(t.Context(), apply, tasks, &storage.Plan{ID: 7})

			require.NoError(t, err)
			if tc.wantActive {
				assert.Zero(t, rp.CompletedCount)
				assert.Equal(t, tasks, rp.ActiveTasks)
				for _, task := range tasks {
					assert.Equal(t, tc.taskState, task.State, "table %s keeps its stored state", task.TableName)
				}
				return
			}
			assert.Equal(t, int64(2), rp.CompletedCount)
			assert.Empty(t, rp.ActiveTasks)
			for _, task := range tasks {
				assert.Equal(t, state.Task.Completed, task.State, "table %s", task.TableName)
			}
		})
	}
}

// A stored resume state the re-plan cannot read cannot rule out a deploy
// request the engine accepted, so the re-plan fails instead of settling the
// tasks from the schema match, and no task is written completed.
func TestResumeReplanFailsOnAnUnreadableResumeState(t *testing.T) {
	client, apply, tasks, _ := acceptedCutoverFixture(storage.DatabaseTypeVitess, `{"deploy_request_id":`, state.Task.CuttingOver, &acceptedCutoverEngine{})

	_, err := client.replanAndFilterTasks(t.Context(), apply, tasks, &storage.Plan{ID: 7})

	require.Error(t, err)
	assert.ErrorIs(t, err, errGroupedResumeStateUnavailable)
	assert.Contains(t, err.Error(), "decode engine resume state before settling task task-orders")
	for _, task := range tasks {
		assert.Equal(t, state.Task.CuttingOver, task.State, "table %s", task.TableName)
	}
}

// resumeStateReadsThenFail answers the first `reads` engine resume state reads
// from the embedded store and fails every read after them, as storage that
// goes away part-way through a resume does.
type resumeStateReadsThenFail struct {
	*exactProgressApplyOperationStore
	reads int
	err   error
}

func (s *resumeStateReadsThenFail) GetEngineResumeState(ctx context.Context, operationID int64) (*storage.EngineResumeState, error) {
	if s.reads == 0 {
		return nil, s.err
	}
	s.reads--
	return s.exactProgressApplyOperationStore.GetEngineResumeState(ctx, operationID)
}

// A Vitess apply whose driver went away while PlanetScale was deploying is
// recovered by the next claim, and the recovery re-plan cannot read the stored
// resume state that names the accepted deploy request. The drive exits with the
// read error and writes nothing: the apply and its tasks stay as they were, so a
// later claim can reattach to the deploy request, instead of the tasks being
// rewritten to a pause or a failure that loses track of it.
func TestRecoveryExitsWithoutWritesWhenReplanCannotReadResumeState(t *testing.T) {
	eng := &acceptedCutoverEngine{}
	client, apply, tasks, applies := acceptedCutoverFixture(storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.CuttingOver, eng)
	apply.State = state.Apply.CuttingOver
	applies.stored = *apply
	store := client.storage.(*exactProgressStorage)
	store.applyOperations = &resumeStateReadsThenFail{
		exactProgressApplyOperationStore: store.applyOperations.(*exactProgressApplyOperationStore),
		err:                              errors.New("storage unavailable"),
	}
	taskStore := client.storage.Tasks().(*stateRecordingTaskStore)
	var logged bytes.Buffer
	client.logger = slog.New(slog.NewTextHandler(&logged, nil))

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, map[string]string{}, false, false)

	require.Error(t, err)
	assert.ErrorIs(t, err, errGroupedResumeStateUnavailable)
	assert.Contains(t, err.Error(), "storage unavailable")
	warning := ""
	for line := range strings.Lines(logged.String()) {
		if strings.Contains(line, "recovery re-plan could not load persisted engine resume state") {
			warning = line
		}
	}
	require.NotEmpty(t, warning, "the recovery logs why it left the apply as found")
	assert.Contains(t, warning, "apply_id="+apply.ApplyIdentifier, "the warning names the apply an operator has to triage")
	assert.Contains(t, warning, "database="+apply.Database)
	assert.Empty(t, eng.reattached, "the engine is not handed a resume the drive could not verify")
	assert.Equal(t, state.Apply.CuttingOver, applies.stored.State, "the apply row keeps the state it was claimed in")
	assert.Empty(t, taskStore.states, "no task is rewritten")
	for _, task := range tasks {
		assert.Equal(t, state.Task.CuttingOver, task.State, "table %s keeps its stored state", task.TableName)
	}
}

// A paused Vitess apply resumes with its stored resume state readable, so the
// first re-plan keeps both tables active for the reattach. The final re-plan
// inside the grouped launch then cannot read the state. The deploy request the
// engine accepted is still open, so the drive exits with the read error and
// writes no terminal state: the apply stays paused for a later claim to
// reattach, instead of being failed with its revert window abandoned.
func TestResumeExitsWithoutTerminalStateWhenFinalReplanCannotReadResumeState(t *testing.T) {
	eng := &acceptedCutoverEngine{}
	client, apply, tasks, applies := acceptedCutoverFixture(storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.FailedRetryable, eng)
	apply.State = state.Apply.FailedRetryable
	applies.stored = *apply
	store := client.storage.(*exactProgressStorage)
	// The first re-plan reads the state once per table; the final re-plan's
	// first read fails.
	store.applyOperations = &resumeStateReadsThenFail{
		exactProgressApplyOperationStore: store.applyOperations.(*exactProgressApplyOperationStore),
		reads:                            len(tasks),
		err:                              errors.New("storage unavailable"),
	}
	taskStore := client.storage.Tasks().(*stateRecordingTaskStore)

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, map[string]string{}, false, false)

	require.Error(t, err)
	assert.ErrorIs(t, err, errGroupedResumeStateUnavailable)
	assert.Contains(t, err.Error(), "storage unavailable")
	assert.Empty(t, eng.reattached, "the engine is not handed a resume the drive could not verify")
	assert.Equal(t, state.Apply.FailedRetryable, applies.stored.State, "the apply row keeps the pause it was claimed in")
	assert.NotContains(t, taskStore.states, state.Task.Failed, "no task is written failed")
	assert.NotContains(t, taskStore.states, state.Task.Completed, "no task is written completed")
	for _, task := range tasks {
		assert.False(t, state.IsTerminalTaskState(task.State), "table %s stays non-terminal in %s", task.TableName, task.State)
	}
}

// A task whose own statement is gone from a re-plan that still lists a
// sibling's statement for the same table has landed, and the resume would
// settle it without re-running it. Accepted engine work outranks that too:
// with a deploy request in the stored resume state the task stays active for
// the reattach, and without one it settles as landed.
func TestResumeReplanKeepsLandedStatementActiveForAcceptedWork(t *testing.T) {
	for _, tc := range []struct {
		metadata   string
		wantActive bool
	}{
		{deployRequestResumeMetadata, true},
		{branchOnlyResumeMetadata, false},
	} {
		t.Run(tc.metadata, func(t *testing.T) {
			client, apply, tasks, _ := acceptedCutoverFixture(storage.DatabaseTypeVitess, tc.metadata, state.Task.FailedRetryable, &acceptedCutoverEngine{})
			landed := tasks[0]
			sibling := *landed
			sibling.ID, sibling.TaskIdentifier, sibling.State = 3, "task-orders-index", state.Task.Pending
			sibling.DDL = "ALTER TABLE `orders` ADD INDEX `idx_note` (`note`)"
			client.planetscaleEngine = &replanTargetEngine{plan: &engine.PlanResult{Changes: []engine.SchemaChange{{
				Namespace:    "appdb",
				TableChanges: []engine.TableChange{{Table: "orders", DDL: sibling.DDL}},
			}}}}

			rp, err := client.replanAndFilterTasks(t.Context(), apply, []*storage.Task{landed, &sibling}, &storage.Plan{ID: 7})

			require.NoError(t, err)
			if tc.wantActive {
				assert.Zero(t, rp.CompletedCount)
				assert.Equal(t, []*storage.Task{landed, &sibling}, rp.ActiveTasks)
				assert.Equal(t, state.Task.FailedRetryable, landed.State)
				return
			}
			assert.Equal(t, int64(1), rp.CompletedCount)
			assert.Equal(t, []*storage.Task{&sibling}, rp.ActiveTasks)
			assert.Equal(t, state.Task.Completed, landed.State)
		})
	}
}

// driftedOrdersPlan is a re-plan whose statement for orders is not the one the
// task was reviewed with: the live schema differs from the reviewed plan.
func driftedOrdersPlan() *engine.PlanResult {
	return &engine.PlanResult{Changes: []engine.SchemaChange{{
		Namespace:    "appdb",
		TableChanges: []engine.TableChange{{Table: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `region` varchar(8)"}},
	}}}
}

// A resume re-plan that finds a task's table drifted from the reviewed plan
// refuses the task, because applying the re-planned statement would run DDL
// nobody reviewed. When the task's stored resume state names a deploy request,
// the engine already accepted the reviewed DDL and the request keeps running at
// the provider, so the resume keeps the task active as stored with its reviewed
// DDL and reattaches to the request instead of refusing. Without a deploy
// request in the resume state, or on an engine that does not reattach, the
// drift is still refused.
func TestResumeReplanDriftKeepsTaskWithAcceptedDeployRequestActive(t *testing.T) {
	cases := []struct {
		name         string
		databaseType string
		metadata     string
		wantActive   bool
	}{
		{"vitess task with a deploy request reattaches", storage.DatabaseTypeVitess, deployRequestResumeMetadata, true},
		{"vitess task whose resume state names only a branch is refused", storage.DatabaseTypeVitess, branchOnlyResumeMetadata, false},
		{"vitess task with no stored resume state is refused", storage.DatabaseTypeVitess, "", false},
		{"spirit task is refused even with a deploy request in its resume state", storage.DatabaseTypeMySQL, deployRequestResumeMetadata, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, apply, tasks, _ := acceptedCutoverFixture(tc.databaseType, tc.metadata, state.Task.FailedRetryable, &acceptedCutoverEngine{})
			orders := tasks[0]
			reviewedDDL := orders.DDL
			eng := &replanTargetEngine{plan: driftedOrdersPlan()}
			client.planetscaleEngine = eng
			client.spiritEngine = eng

			rp, err := client.replanAndFilterTasks(t.Context(), apply, []*storage.Task{orders}, &storage.Plan{ID: 7})

			if !tc.wantActive {
				require.Error(t, err)
				assert.False(t, engine.IsRetryable(err), "the drift refusal is permanent")
				assert.Contains(t, err.Error(), "local schema has drifted from the reviewed plan")
				return
			}
			require.NoError(t, err)
			assert.Zero(t, rp.CompletedCount)
			assert.Equal(t, []*storage.Task{orders}, rp.ActiveTasks)
			assert.Equal(t, reviewedDDL, orders.DDL, "the task keeps its reviewed DDL, never the re-planned statement")
			assert.Equal(t, state.Task.FailedRetryable, orders.State)
			assert.True(t, rp.ReattachOnly, "the engine may only reattach to a deploy request that has started")
		})
	}
}

// The refused task stays active only when its resume state can be read and
// names a deploy request, and only for a permanent refusal. A resume state
// that cannot be read is reported as unavailable, so the recovery leaves the
// apply as found instead of failing it over work it cannot rule out. A refusal
// that is not permanent goes back to the caller, which pauses the apply for a
// retry.
func TestResumeReplanRefusalIsKeptOnlyForAReadablePermanentRefusal(t *testing.T) {
	t.Run("an unreadable resume state is reported as unavailable", func(t *testing.T) {
		client, apply, tasks, _ := acceptedCutoverFixture(storage.DatabaseTypeVitess, `{"deploy_request_id":`, state.Task.FailedRetryable, &acceptedCutoverEngine{})
		client.planetscaleEngine = &replanTargetEngine{plan: driftedOrdersPlan()}

		_, err := client.replanAndFilterTasks(t.Context(), apply, []*storage.Task{tasks[0]}, &storage.Plan{ID: 7})

		require.Error(t, err)
		assert.ErrorIs(t, err, errGroupedResumeStateUnavailable)
	})
	t.Run("a refusal that is not permanent is returned as retryable", func(t *testing.T) {
		client, apply, tasks, _ := acceptedCutoverFixture(storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.FailedRetryable, &acceptedCutoverEngine{})
		tasks[0].DDL = "ALTER TABLE `orders` ADD COLUMN ("
		client.planetscaleEngine = &replanTargetEngine{plan: driftedOrdersPlan()}

		_, err := client.replanAndFilterTasks(t.Context(), apply, []*storage.Task{tasks[0]}, &storage.Plan{ID: 7})

		require.Error(t, err)
		assert.True(t, engine.IsRetryable(err), "a refusal that is not permanent is returned to the caller")
	})
}

// A Vitess apply whose driver went away while PlanetScale was deploying is
// recovered by the next claim. The live schema of orders has since changed
// outside the reviewed plan, so the recovery re-plan describes DDL nobody
// reviewed. The accepted deploy request is still running at the provider, so
// the recovery must not fail the apply and abandon it: it reattaches to the
// stored deploy request and the apply ends as the provider reports.
func TestRecoveryReattachesToDeployRequestWhenReplanFindsDrift(t *testing.T) {
	eng := &acceptedCutoverEngine{afterOutage: []*engine.ProgressResult{{State: engine.StateCompleted}}}
	client, apply, tasks, applies := acceptedCutoverFixture(storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.FailedRetryable, eng)
	apply.State = state.Apply.FailedRetryable
	applies.stored = *apply
	client.planetscaleEngine = &driftedPlanEngine{acceptedCutoverEngine: eng, plan: driftedOrdersPlan()}

	require.NoError(t, client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, map[string]string{}, false, false))

	require.Len(t, eng.reattached, 1, "the recovery reattaches to the deploy request")
	assert.Equal(t, deployRequestResumeMetadata, eng.reattached[0].Metadata, "the engine is handed the stored deploy request")
	assert.Equal(t, "true", eng.reattachOptions[0][engine.ApplyOptionReattachOnly],
		"the engine may only reattach, so a deploy request that never started is not started on the drifted target")
	assert.Equal(t, state.Apply.Completed, applies.stored.State, "the apply ends as the provider reports")
	for _, task := range tasks {
		assert.Equal(t, state.Task.Completed, task.State, "table %s", task.TableName)
	}
}

// driftedPlanEngine answers every re-plan with a fixed plan and leaves the rest
// of the accepted-cutover engine's behavior alone.
type driftedPlanEngine struct {
	*acceptedCutoverEngine
	plan *engine.PlanResult
}

func (e *driftedPlanEngine) Plan(context.Context, *engine.PlanRequest) (*engine.PlanResult, error) {
	return e.plan, nil
}

// A terminal task is never reattached to, whatever its stored resume state
// records. A cancelled task whose change the re-plan finds landed is the one
// terminal state that reaches the reattach decision, and it must not return to
// the active set: a drive would otherwise reattach to a deploy request the
// task's own verdict already closed.
func TestResumeReplanDoesNotReattachATerminalTask(t *testing.T) {
	client, apply, tasks, _ := acceptedCutoverFixture(storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.Cancelled, &acceptedCutoverEngine{})

	reattach, err := client.taskReattachesToAcceptedWork(t.Context(), tasks[0])
	require.NoError(t, err)
	assert.False(t, reattach, "a terminal task is never reattached to")

	rp, err := client.replanAndFilterTasks(t.Context(), apply, tasks, &storage.Plan{ID: 7})
	require.NoError(t, err)
	assert.Empty(t, rp.ActiveTasks, "a terminal task does not return to the active set")
}

// The outcome of a reattached deploy request comes from engine progress alone.
// When the provider reports the request failed or cancelled after the live
// schema already matched the reviewed target, the apply ends failed or
// cancelled with its tasks in the same state; the schema match never settles
// any task completed.
func TestResumeReattachedDeployRequestThatFailsOrIsCancelledEndsTheApplyThere(t *testing.T) {
	for _, tc := range []struct {
		name      string
		result    *engine.ProgressResult
		wantTask  string
		wantApply string
	}{
		{"failed", &engine.ProgressResult{State: engine.StateFailed, ErrorMessage: "deploy request failed"}, state.Task.Failed, state.Apply.Failed},
		{"cancelled", &engine.ProgressResult{State: engine.StateCancelled}, state.Task.Cancelled, state.Apply.Cancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng := &acceptedCutoverEngine{afterOutage: []*engine.ProgressResult{tc.result}}
			client, apply, tasks, applies := acceptedCutoverFixture(storage.DatabaseTypeVitess, deployRequestResumeMetadata, state.Task.FailedRetryable, eng)
			apply.State = state.Apply.FailedRetryable
			applies.stored = *apply
			taskStore := client.storage.Tasks().(*stateRecordingTaskStore)

			require.NoError(t, client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, map[string]string{}, false, false))

			require.Len(t, eng.reattached, 1, "the resume reattaches to the deploy request")
			assert.Equal(t, tc.wantApply, applies.stored.State)
			assert.NotContains(t, taskStore.states, state.Task.Completed, "no task is written completed")
			for _, task := range tasks {
				assert.Equal(t, tc.wantTask, task.State, "table %s", task.TableName)
			}
		})
	}
}

// Starting a stopped apply registers a new observer for it, which can land
// while the stopped drive is still delivering its terminal update. The drive
// must leave that registration in place: clearing after OnTerminal would
// delete it, leaving the resumed drive with no observer to report progress or
// its outcome to.
func TestFinalizeSequentialApplyKeepsAnObserverRegisteredDuringTerminal(t *testing.T) {
	apply := failureLogTestApply(state.Apply.Running, 0)
	task := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: apply.ID, TableName: "orders", State: state.Task.Stopped}
	client, _ := newFailureLogTestClient(apply, []*storage.Task{task})
	// The registration starts a poller; keep it from ticking during the test.
	client.observerPollIntervalOverride = time.Hour
	t.Cleanup(func() {
		if client.observerPollCancel != nil {
			client.observerPollCancel()
		}
	})

	stopped := newBlockingTerminalObserver()
	client.SetObserver(apply.ID, stopped)
	finalized := make(chan error, 1)
	go func() {
		finalized <- client.finalizeSequentialApply(t.Context(), apply, []*storage.Task{task}, nil, true)
	}()
	select {
	case <-stopped.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the stopped drive never reached its observer's OnTerminal")
	}

	resumed := newBlockingTerminalObserver()
	client.SetObserver(apply.ID, resumed)
	close(stopped.release)
	require.NoError(t, <-finalized)

	assert.Same(t, resumed, client.getObserver(apply.ID),
		"the observer registered for the resume stays registered after the stopped drive settles")
	assert.Equal(t, int32(1), stopped.terminal.Load())
}

// A running apply whose recovery cannot re-plan it is paused for operator
// retry, with the cause on the apply. Left running, it would be re-claimed on
// every lease lapse outside the recovery budget, so a re-plan that fails the
// same way each time would retry forever while the apply reads as running.
// Paused, each attempt counts against the budget, which fails the apply once
// it runs out.
func TestResumeApplyReplanFailurePausesForRetry(t *testing.T) {
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{plan: &storage.Plan{ID: 5}})

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.NoError(t, err, "the pause is the drive's outcome")
	assert.Equal(t, state.Apply.FailedRetryable, applyStore.apply.State)
	assert.Equal(t, "re-plan failed during recovery: re-plan failed: no engine configured for type: vitess", applyStore.apply.ErrorMessage)
	assert.Equal(t, state.Task.FailedRetryable, tasks[0].State)
}

// replanRefusingEngine answers every re-plan with plan, or fails it with
// planErr, and reports the deferred cutover signal as signalExists.
type replanRefusingEngine struct {
	engine.Engine
	plan         *engine.PlanResult
	planErr      error
	signalExists bool
}

func (e *replanRefusingEngine) Name() string { return "replan-refusing" }

func (e *replanRefusingEngine) Plan(context.Context, *engine.PlanRequest) (*engine.PlanResult, error) {
	return e.plan, e.planErr
}

func (e *replanRefusingEngine) DeferredCutoverSignalExists(context.Context, *engine.DeferredCutoverSignalRequest) (bool, error) {
	return e.signalExists, nil
}

// A running apply whose re-plan the engine refuses permanently fails at once,
// with the refusal on the apply. Every retry would be refused the same way, so
// pausing it would only spend the recovery budget before the same failure.
func TestResumeApplyPermanentReplanRefusalFailsTheApply(t *testing.T) {
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{plan: &storage.Plan{ID: 5}})
	client.planetscaleEngine = &replanRefusingEngine{planErr: engine.NewPermanentError("live schema drifted from the reviewed plan")}

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.ErrorContains(t, err, "live schema drifted from the reviewed plan")
	assert.Equal(t, state.Apply.Failed, applyStore.apply.State)
	assert.Equal(t, "re-plan failed during recovery: re-plan failed: live schema drifted from the reviewed plan", applyStore.apply.ErrorMessage)
	assert.Equal(t, state.Task.Failed, tasks[0].State)
}

// A running apply whose table was changed by hand since the plan was reviewed
// fails at once: the re-plan now lists a statement no task was reviewed with,
// and resume refuses to run unreviewed DDL. Every retry would re-plan to the
// same drift, so the refusal does not spend the recovery budget. No deploy
// request is recorded in the resume state, so nothing the engine accepted is
// left running that the failure would abandon.
func TestResumeApplyHandDriftFailsTheApply(t *testing.T) {
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{plan: &storage.Plan{ID: 5}})
	client.storage.(*exactProgressStorage).applyOperations = &exactProgressApplyOperationStore{}
	client.planetscaleEngine = &replanRefusingEngine{plan: &engine.PlanResult{
		Changes: []engine.SchemaChange{{
			Namespace:    "commerce",
			TableChanges: []engine.TableChange{{Table: "users", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE `users` MODIFY COLUMN `email` int"}},
		}},
	}}

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.ErrorContains(t, err, "local schema has drifted from the reviewed plan")
	assert.False(t, engine.IsRetryable(err))
	assert.Equal(t, state.Apply.Failed, applyStore.apply.State)
	assert.Contains(t, applyStore.apply.ErrorMessage, "resume would apply unreviewed DDL")
	assert.Equal(t, state.Task.Failed, tasks[0].State)
}

// A deferred cutover apply whose engine cutover signal is absent, and whose
// re-plan then fails transiently, is left waiting for cutover and the error
// returned. Paused instead, the next claim would see a failed_retryable apply,
// skip the signal check, and resume the remaining tasks rather than stopping
// for manual reconciliation.
func TestResumeApplyReplanFailureWithAbsentCutoverSignalIsLeftAsFound(t *testing.T) {
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{plan: &storage.Plan{ID: 5}})
	client.planetscaleEngine = &replanRefusingEngine{planErr: errors.New("target unavailable")}
	apply.State = state.Apply.WaitingForCutover
	apply.SetOptions(storage.ApplyOptions{DeferCutover: true})
	tasks[0].State = state.Task.WaitingForCutover

	err := client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)

	require.ErrorContains(t, err, "target unavailable")
	assert.ErrorContains(t, err, "apply-recover-plan")
	assert.Equal(t, state.Apply.WaitingForCutover, applyStore.apply.State)
	assert.Empty(t, applyStore.apply.ErrorMessage)
	assert.Equal(t, state.Task.WaitingForCutover, tasks[0].State)
}

// A multi-operation drive whose recovery cannot re-plan it pauses its own
// operation row for retry and records the cause there, for the operator's
// projection to lift onto the parent. The parent row is the operator's to
// write and is left as found.
func TestResumeApplyReplanFailurePausesTheLeasedOperation(t *testing.T) {
	client, apply, tasks, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{plan: &storage.Plan{ID: 5}})
	ops := leasedOperationStore(client, apply)
	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: apply.ID, OperationID: 3, Owner: "driver", Token: "op-token"})

	err := client.resumeApplyWithTasks(ctx, apply, nil, tasks, nil, false, false)

	require.NoError(t, err, "the pause is the drive's outcome")
	assert.Equal(t, state.ApplyOperation.FailedRetryable, ops.ops[3].State)
	assert.Equal(t, "re-plan failed during recovery: re-plan failed: no engine configured for type: vitess", ops.ops[3].ErrorMessage)
	assert.Equal(t, state.Task.FailedRetryable, tasks[0].State)
	assert.Equal(t, state.Apply.Running, applyStore.apply.State, "the operator projects the parent")
}

// An operation drive that pauses for retry with no tasks to carry the pause,
// such as VSchema-only work, records it on its operation row. Left running,
// the row would be re-claimed on every lease lapse outside the parent's
// recovery budget.
func TestMarkApplyRetryablePausesATasklessLeasedOperation(t *testing.T) {
	client, apply, _, applyStore := recoveryPlanLoadFixture(&scriptedPlanStore{plan: &storage.Plan{ID: 5}})
	ops := leasedOperationStore(client, apply)
	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: apply.ID, OperationID: 3, Owner: "driver", Token: "op-token"})

	require.NoError(t, client.markApplyRetryableWithTasks(ctx, apply, nil, "engine unavailable"))

	assert.Equal(t, state.ApplyOperation.FailedRetryable, ops.ops[3].State)
	assert.Equal(t, "engine unavailable", ops.ops[3].ErrorMessage)
	assert.Equal(t, state.Apply.Running, applyStore.apply.State, "the operator projects the parent")
}

// leasedOperationStore wires a running operation 3 of apply into client's
// storage, the row an operation-lease drive of the recovery fixture owns.
func leasedOperationStore(client *LocalClient, apply *storage.Apply) *mockApplyOperationStore {
	ops := &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		3: {ID: 3, ApplyID: apply.ID, Deployment: "main", State: state.ApplyOperation.Running},
	}}
	client.storage.(*exactProgressStorage).applyOperations = ops
	return ops
}
