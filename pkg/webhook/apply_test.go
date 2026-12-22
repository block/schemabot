package webhook

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

func TestFormatProgressComment(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply-abc123",
		Database:        "testdb",
		Environment:     "staging",
		Engine:          "spirit",
		State:           state.Apply.Running,
	}

	tasks := []*storage.Task{
		{
			TableName:       "users",
			DDL:             "ALTER TABLE users ADD COLUMN email VARCHAR(255)",
			State:           state.Task.Running,
			RowsCopied:      45000,
			RowsTotal:       100000,
			ProgressPercent: 45,
			ETASeconds:      120,
		},
		{
			TableName: "orders",
			DDL:       "ALTER TABLE orders ADD INDEX idx_status (status)",
			State:     state.Task.Pending,
		},
	}

	body := formatProgressComment(apply, tasks, nil, "", 0)

	// Template renders rich progress bars instead of a table
	assert.Contains(t, body, "testdb")
	assert.Contains(t, body, "staging")
	assert.Contains(t, body, "`users`")
	assert.Contains(t, body, "`orders`")
	assert.Contains(t, body, "45.00%")
	assert.Contains(t, body, "Schema Change Status")
	// The running state is communicated on the always-present Status line.
	assert.Contains(t, body, "**Status**: In Progress")
	// Should NOT contain the old table format
	assert.NotContains(t, body, "| Table |")
	assert.NotContains(t, body, "|-------|")
}

// The progress comment reads each table's planned size from its stored task,
// so the size appears beside the row counts on the comment operators watch.
func TestFormatProgressComment_ShowsStoredTableSize(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-abc123", Database: "testdb", Environment: "staging", Engine: "spirit", State: state.Apply.Running}
	bytes := int64(23_400_000_000)
	tasks := []*storage.Task{{
		TableName: "orders", DDL: "ALTER TABLE orders ADD INDEX idx_status (status)", State: state.Task.Running,
		RowsCopied: 1_234_567, RowsTotal: 48_200_000, ProgressPercent: 2, EstimatedBytes: &bytes,
	}}

	body := formatProgressComment(apply, tasks, nil, "", 0)

	assert.Contains(t, body, "- Rows: 1,234,567 / 48,200,000 · ~23.4 GB\n")
}

// A PostgreSQL index build is its own CREATE INDEX statement. While it is
// queued, its task carries the plan's row and size estimates, so its rows line
// reads the same as a queued index add on any other engine.
func TestFormatProgressComment_QueuedPostgresIndexBuildShowsPlannedRows(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-abc123", Database: "orders", DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", Engine: "postgres", State: state.Apply.Pending}
	change := storage.TableChange{
		Table: "orders", Operation: "create_index",
		DDL:           "CREATE INDEX CONCURRENTLY orders_created_at_idx ON public.orders (created_at)",
		EstimatedRows: new(int64(48_200_000)), EstimatedBytes: new(int64(23_400_000_000)),
	}
	tasks := []*storage.Task{{
		TableName: change.Table, DDL: change.DDL, DDLAction: change.Operation, State: state.Task.Pending,
		EstimatedRows: change.TaskEstimatedRows(""), EstimatedBytes: change.TaskEstimatedBytes(""),
	}}

	body := formatProgressComment(apply, tasks, nil, "", 0)

	assert.Contains(t, body, "Rows: ~48.2M · ~23.4 GB\n")
}

func TestFormatProgressComment_NoTasks(t *testing.T) {
	apply := &storage.Apply{
		Database:    "testdb",
		Environment: "staging",
		Engine:      "spirit",
		State:       state.Apply.Pending,
	}

	body := formatProgressComment(apply, nil, nil, "", 0)

	assert.Contains(t, body, "testdb")
	assert.Contains(t, body, "**Status**: Queued")
	assert.Contains(t, body, "This schema change starts automatically")
}

func TestFormatProgressComment_WithError(t *testing.T) {
	apply := &storage.Apply{
		Database:     "testdb",
		Environment:  "staging",
		Engine:       "spirit",
		State:        state.Apply.Failed,
		ErrorMessage: "connection refused",
	}

	body := formatProgressComment(apply, nil, nil, "", 0)

	assert.Contains(t, body, "connection refused")
	assert.Contains(t, body, "Failed")
}

func TestCommentObserverShouldDeferCutoverUsesPersistedApplyOption(t *testing.T) {
	apply := &storage.Apply{
		Options: storage.MarshalApplyOptions(storage.ApplyOptions{DeferCutover: true}),
	}
	observer := &CommentObserver{}

	assert.True(t, observer.shouldDeferCutover(apply))
}

// A defer-cutover apply parks its tasks at the cutover barrier with only the
// task state to show for it — the driver persists no separate readiness flag.
// Each parked table renders a "Waiting for cutover" row, and the readiness
// summary counts every parked table as ready so the operator can see the
// cutover is unblocked.
func TestFormatProgressCommentCutoverState(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply-abc123",
		Database:        "testdb",
		Environment:     "production",
		State:           state.Apply.WaitingForCutover,
	}

	tasks := []*storage.Task{
		{TableName: "users", State: state.Task.WaitingForCutover},
		{TableName: "orders", State: state.Task.WaitingForCutover},
	}

	body := formatProgressComment(apply, tasks, nil, "", 0)

	assert.Contains(t, body, "Cutover")
	assert.Contains(t, body, "testdb")
	assert.Contains(t, body, "`users`")
	assert.Contains(t, body, "`orders`")
	assert.Contains(t, body, "**2/2** table(s) ready for cutover")
	assert.NotContains(t, body, "waiting on")
	assert.Contains(t, body, "Waiting for cutover")
	assert.Contains(t, body, "📊 2 waiting for cutover", "the progress summary must agree with the per-table rows")
}

// While one table is still copying, the readiness summary counts only the
// tables parked at the barrier so the operator can see what the cutover is
// still waiting on.
func TestFormatProgressCommentCutoverReadinessCountsOnlyParkedTables(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply-abc123",
		Database:        "testdb",
		Environment:     "production",
		State:           state.Apply.WaitingForCutover,
	}

	tasks := []*storage.Task{
		{TableName: "users", State: state.Task.WaitingForCutover},
		{TableName: "orders", State: state.Task.Running},
	}

	body := formatProgressComment(apply, tasks, nil, "", 0)

	assert.Contains(t, body, "**1/2** table(s) ready for cutover — waiting on 1")
	assert.Contains(t, body, "Waiting for cutover")
	assert.Contains(t, body, "1 waiting for cutover", "the progress summary must count the parked table")
	assert.Contains(t, body, "1 running", "the progress summary must show the table the cutover is waiting on")
}

func TestFormatSummaryComment(t *testing.T) {
	apply := &storage.Apply{
		Database:    "testdb",
		Environment: "staging",
		State:       state.Apply.Completed,
	}

	tasks := []*storage.Task{
		{TableName: "users", State: state.Task.Completed},
		{TableName: "orders", State: state.Task.Completed},
	}

	body := formatSummaryComment(apply, tasks, nil, "")

	assert.Contains(t, body, "Schema Change Applied")
	assert.Contains(t, body, "`users`")
	assert.Contains(t, body, "`orders`")
	assert.Contains(t, body, "Applied successfully")
}

func TestFormatSummaryComment_Failed(t *testing.T) {
	apply := &storage.Apply{
		Database:     "testdb",
		Environment:  "staging",
		State:        state.Apply.Failed,
		ErrorMessage: "schema change failed: duplicate column",
	}

	tasks := []*storage.Task{
		{TableName: "users", State: state.Task.Failed},
	}

	body := formatSummaryComment(apply, tasks, nil, "")

	assert.Contains(t, body, "duplicate column")
	assert.Contains(t, body, "Failed")
	assert.Contains(t, body, "retry with:")
}

func TestBuildApplyCommentData(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply-abc123",
		Database:        "testdb",
		Environment:     "staging",
		State:           state.Apply.Running,
		Engine:          "spirit",
	}

	tasks := []*storage.Task{
		{
			TableName:       "users",
			Namespace:       "myns",
			DDL:             "ALTER TABLE users ADD COLUMN x INT",
			State:           state.Task.Running,
			RowsCopied:      500,
			RowsTotal:       1000,
			ProgressPercent: 50,
			ETASeconds:      60,
			IsInstant:       false,
		},
		{
			TableName: "orders",
			DDL:       "CREATE TABLE orders (...)",
			State:     state.Task.Pending,
			IsInstant: true,
		},
	}

	data := buildApplyCommentData(apply, tasks, operationDisplay{}, nil, "")

	assert.Equal(t, "apply-abc123", data.ApplyID)
	assert.Equal(t, "testdb", data.Database)
	assert.Equal(t, "staging", data.Environment)
	assert.Equal(t, state.Apply.Running, data.State)
	assert.Len(t, data.Tables, 2)
	assert.Equal(t, "myns", data.Tables[0].Namespace)
	assert.Equal(t, int64(500), data.Tables[0].RowsCopied)
	assert.Equal(t, int64(60), data.Tables[0].ETASeconds)
	assert.True(t, data.Tables[1].IsInstant)
}

func TestBuildApplyCommentData_DefaultNamespace(t *testing.T) {
	apply := &storage.Apply{
		Database: "testdb",
		State:    state.Apply.Running,
	}
	tasks := []*storage.Task{
		{TableName: "users", State: state.Task.Running},
	}

	data := buildApplyCommentData(apply, tasks, operationDisplay{}, nil, "")

	assert.Equal(t, "testdb", data.Tables[0].Namespace, "empty namespace should default to database name")
}

// A task the engine began carries its start into the comment row, so a
// cancelled table can tell a target the cancel stopped part-way from one it
// reached while the table was still queued.
func TestTableProgressFromTasks_CarriesWhetherTheTaskStarted(t *testing.T) {
	startedAt := time.Now()
	rows := tableProgressFromTasks("testdb", []*storage.Task{
		{TableName: "orders", State: state.Task.Cancelled, StartedAt: &startedAt},
		{TableName: "users", State: state.Task.Cancelled},
	}, nil)

	assert.Len(t, rows, 2)
	assert.Equal(t, "orders", rows[0].TableName)
	assert.True(t, rows[0].Started, "a task with a start time began its table")
	assert.Equal(t, "users", rows[1].TableName)
	assert.False(t, rows[1].Started, "a task with no start time never began its table")
}

// A PostgreSQL apply creates two tables that reference each other in one
// transaction, which runs as one step, and adds a column to a third table.
// The applied summary heads each created table with its own name and counts
// three tables. A second apply creates an enum type, adds a value to another,
// and adds a column: the summary counts three statements, not three tables.
func TestFormatSummaryCommentNamesAndCountsEveryObjectAStepChanged(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply-example-1",
		Database:        "app",
		DatabaseType:    storage.DatabaseTypePostgres,
		Engine:          "postgres",
		Environment:     "staging",
		State:           state.Apply.Completed,
	}
	task := func(table, action, ddl string) *storage.Task {
		return &storage.Task{DatabaseType: storage.DatabaseTypePostgres, Namespace: "app", TableName: table, DDLAction: action, DDL: ddl, State: state.Task.Completed}
	}

	t.Run("tables created in one step", func(t *testing.T) {
		body := formatSummaryComment(apply, []*storage.Task{
			task("owners", "create", "CREATE TABLE app.owners (id bigint PRIMARY KEY); CREATE TABLE app.items (id bigint PRIMARY KEY, owner_id bigint NOT NULL REFERENCES app.owners (id));"),
			task("orders", "alter", "ALTER TABLE app.orders ADD COLUMN note text;"),
		}, nil, "")

		assert.Contains(t, body, "Apply details (3 tables)")
		assert.Contains(t, body, "**`owners`**\n```sql\nCREATE TABLE app.owners")
		assert.Contains(t, body, "**`items`**\n```sql\nCREATE TABLE app.items")
		assert.Contains(t, body, "**`orders`**\n```sql\nALTER TABLE app.orders")
	})

	t.Run("an index beside a new type and table", func(t *testing.T) {
		body := formatSummaryComment(apply, []*storage.Task{
			task("orders", "create", "CREATE TYPE app.order_kind AS ENUM ('x', 'y'); CREATE TABLE app.orders (id bigint PRIMARY KEY, kind app.order_kind NOT NULL); CREATE INDEX orders_kind_idx ON app.orders (kind);"),
		}, nil, "")

		assert.Contains(t, body, "**`order_kind`**\n```sql\nCREATE TYPE app.order_kind")
		assert.Contains(t, body, "**`orders`**\n```sql\nCREATE TABLE app.orders")
		assert.Contains(t, body, "**`orders_kind_idx`**\n```sql\nCREATE INDEX orders_kind_idx")
		assert.Equal(t, 1, strings.Count(body, "**`orders`**"), "the index row is named after the index, not its table")
	})

	t.Run("a table created with its indexes", func(t *testing.T) {
		// The table and each index commit on their own, so one state for
		// every statement would misreport a failed index; the step keeps
		// one row.
		body := formatSummaryComment(apply, []*storage.Task{
			task("orders", "create", "CREATE TABLE app.orders (id bigint PRIMARY KEY, note text); CREATE INDEX orders_note_idx ON app.orders (note);"),
		}, nil, "")

		assert.Contains(t, body, "**`orders`**\n```sql\nCREATE TABLE app.orders")
		assert.NotContains(t, body, "**`orders_note_idx`**")
	})

	t.Run("types beside a table", func(t *testing.T) {
		body := formatSummaryComment(apply, []*storage.Task{
			task("order_kind", "create_type", "CREATE TYPE app.order_kind AS ENUM ('x', 'y');"),
			task("order_status", "alter_type", "ALTER TYPE app.order_status ADD VALUE 'held';"),
			task("orders", "alter", "ALTER TABLE app.orders ADD COLUMN note text;"),
		}, nil, "")

		assert.Contains(t, body, "Apply details (3 statements)")
		assert.NotContains(t, body, "tables)")
	})
}

// A step creates the order_kind type and the orders table in one transaction,
// and the transaction fails. The apply's error names the step's table, so the
// error stays on the orders row: it reads once, and the type's row shows only
// the step's failed state.
func TestFormatSummaryCommentKeepsAFailedSetsErrorOnItsTable(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply-example-2",
		Database:        "app",
		DatabaseType:    storage.DatabaseTypePostgres,
		Engine:          "postgres",
		Environment:     "staging",
		State:           state.Apply.Failed,
		ErrorMessage:    presentation.TableFailedReason("orders", "column kind is of a type that is not allowed here"),
	}
	body := formatSummaryComment(apply, []*storage.Task{{
		DatabaseType: storage.DatabaseTypePostgres, Namespace: "app", TableName: "orders", DDLAction: "create", State: state.Task.Failed,
		DDL:          "CREATE TYPE app.order_kind AS ENUM ('x', 'y'); CREATE TABLE app.orders (id bigint PRIMARY KEY, kind app.order_kind NOT NULL);",
		ErrorMessage: "column kind is of a type that is not allowed here",
	}}, nil, "")

	assert.Contains(t, body, "**`order_kind`**")
	assert.Contains(t, body, "**`orders`**")
	assert.Equal(t, 1, strings.Count(body, "column kind is of a type that is not allowed here"), "the step's error reads once:\n%s", body)
	assert.Contains(t, body, "table orders failed: column kind")
}

// One deploy holds several tables for one cutover. A table whose every shard
// waits for that cutover reads as waiting for cutover on the PR comment, as
// the CLI shows it, while a table still copying keeps its running status.
func TestTableProgressFromTasks_ReadsATableWhoseShardsAllWaitAsWaitingForCutover(t *testing.T) {
	shardRows := func(table string, shardState string) []*storage.Task {
		return []*storage.Task{
			{Namespace: "commerce_sharded", TableName: table, Shard: "-80", State: shardState},
			{Namespace: "commerce_sharded", TableName: table, Shard: "80-", State: shardState},
		}
	}
	rows := tableProgressFromTasks("commerce", []*storage.Task{
		{Namespace: "commerce_sharded", TableName: "orders", State: state.Task.Running, DDLAction: "create"},
		{Namespace: "commerce_sharded", TableName: "customers", State: state.Task.Running, DDLAction: "alter"},
	}, map[string][]*storage.Task{
		shardCommentTableKey(nil, "commerce_sharded", "orders"):    shardRows("orders", state.Task.WaitingForCutover),
		shardCommentTableKey(nil, "commerce_sharded", "customers"): shardRows("customers", state.Task.Running),
	})

	require.Len(t, rows, 2)
	assert.Equal(t, "orders", rows[0].TableName)
	assert.Equal(t, state.Task.WaitingForCutover, rows[0].Status)
	assert.Equal(t, "customers", rows[1].TableName)
	assert.Equal(t, state.Task.Running, rows[1].Status)
}

// A table whose shard rows are only partly persisted keeps its running status
// on the PR comment: its keyspace has reported a shard the table has not, and
// that shard may still be copying.
func TestTableProgressFromTasks_KeepsATableRunningWhileAShardOfItsKeyspaceHasNotReported(t *testing.T) {
	rows := tableProgressFromTasks("commerce", []*storage.Task{
		{Namespace: "commerce_sharded", TableName: "orders", State: state.Task.Running, DDLAction: "create"},
		{Namespace: "commerce_sharded", TableName: "customers", State: state.Task.Running, DDLAction: "alter"},
	}, map[string][]*storage.Task{
		shardCommentTableKey(nil, "commerce_sharded", "orders"): {
			{Namespace: "commerce_sharded", TableName: "orders", Shard: "-80", State: state.Task.WaitingForCutover},
		},
		shardCommentTableKey(nil, "commerce_sharded", "customers"): {
			{Namespace: "commerce_sharded", TableName: "customers", Shard: "-80", State: state.Task.Running},
			{Namespace: "commerce_sharded", TableName: "customers", Shard: "80-", State: state.Task.Running},
		},
	})

	require.Len(t, rows, 2)
	assert.Equal(t, "orders", rows[0].TableName)
	assert.Equal(t, state.Task.Running, rows[0].Status, "shard 80- of the keyspace has not reported for orders")
}

// The PR comment reads a table waiting for the shared cutover the same way
// whether it is built from the apply's stored tasks or from a progress
// response (UX-8): both scope a keyspace's shards alike, so a table reads as
// waiting only when every shard of its keyspace is known and waits.
func TestSharedCutoverTableReadsTheSameFromStoredTasksAndFromProgress(t *testing.T) {
	waiting, copying := state.Task.WaitingForCutover, state.Task.Running
	type table struct {
		keyspace, name string
		shards         map[string]string
	}
	for _, tc := range []struct {
		name   string
		tables []table
		want   []string
	}{
		{
			name:   "every shard waits",
			tables: []table{{"commerce_sharded", "orders", map[string]string{"-80": waiting, "80-": waiting}}},
			want:   []string{waiting},
		},
		{
			name:   "a shard no table has reported",
			tables: []table{{"commerce_sharded", "orders", map[string]string{"-80": waiting}}},
			want:   []string{copying},
		},
		{
			name: "a shard only a sibling has reported",
			tables: []table{
				{"commerce_sharded", "orders", map[string]string{"-80": waiting}},
				{"commerce_sharded", "customers", map[string]string{"-80": copying, "80-": copying}},
			},
			want: []string{copying, copying},
		},
		{
			name: "two keyspaces kept apart",
			tables: []table{
				{"commerce", "orders_seq", map[string]string{"-": waiting}},
				{"commerce_sharded", "orders", map[string]string{"-80": waiting, "80-": waiting}},
			},
			want: []string{waiting, waiting},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tasks []*storage.Task
			shardsByTable := map[string][]*storage.Task{}
			resp := &apitypes.ProgressResponse{Database: "commerce", Environment: "staging", Engine: "planetscale", State: state.Apply.Running}
			for _, tbl := range tc.tables {
				tasks = append(tasks, &storage.Task{Namespace: tbl.keyspace, TableName: tbl.name, State: copying, DDLAction: "alter"})
				row := &apitypes.TableProgressResponse{Keyspace: tbl.keyspace, TableName: tbl.name, ChangeType: "alter", Status: copying}
				for _, shard := range slices.Sorted(maps.Keys(tbl.shards)) {
					key := shardCommentTableKey(nil, tbl.keyspace, tbl.name)
					shardsByTable[key] = append(shardsByTable[key], &storage.Task{Namespace: tbl.keyspace, TableName: tbl.name, Shard: shard, State: tbl.shards[shard]})
					row.Shards = append(row.Shards, &apitypes.ShardProgressResponse{Shard: shard, Status: tbl.shards[shard]})
				}
				resp.Tables = append(resp.Tables, row)
			}

			fromTasks := tableProgressFromTasks("commerce", tasks, shardsByTable)
			fromProgress := templates.ApplyStatusFromProgress(resp, "octocat").Tables
			require.Len(t, fromTasks, len(tc.want))
			require.Len(t, fromProgress, len(tc.want))
			for i, want := range tc.want {
				assert.Equal(t, want, fromTasks[i].Status, "%s from stored tasks", fromTasks[i].TableName)
				assert.Equal(t, want, fromProgress[i].Status, "%s from the progress response", fromProgress[i].TableName)
			}
		})
	}
}
