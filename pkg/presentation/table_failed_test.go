package presentation

import (
	"testing"

	"github.com/block/schemabot/pkg/storage"
	"github.com/stretchr/testify/assert"
)

// An apply's reason carries a failed table's error behind the table's name.
// TableTaskError takes that prefix off only for a table it is given, so a
// reason that names another table, or none, stays as it was.
func TestTableTaskErrorDropsTheFailedTablePrefix(t *testing.T) {
	const taskError = "the step did not run: another session held a lock on public.orders"
	reason := TableFailedReason("orders", taskError)

	assert.Equal(t, taskError, TableTaskError(reason, "users", "orders"))
	assert.Equal(t, taskError, TableTaskError(taskError, "orders"))
	assert.Equal(t, reason, TableTaskError(reason, "users"))
	assert.Equal(t, reason, TableTaskError(reason))
	assert.Equal(t, reason, TableTaskError(reason, "order"), "a table whose name is a prefix of the failed table's keeps the reason")
	assert.Empty(t, TableTaskError(TableFailedReason("orders", ""), "orders"), "a failed table with no error leaves nothing to show")
}

// A watcher shows the table's own error while one table waits to retry, as
// that table is named beside it, and the reason as recorded while several
// do, since only its prefix says which of them failed.
func TestRetryReasonKeepsTheTableOnlyWhenSeveralRetry(t *testing.T) {
	const taskError = "lock timeout"
	reason := TableFailedReason("orders", taskError)
	names := []string{"orders", "users"}

	assert.Equal(t, taskError, RetryReason(reason, names, 1))
	assert.Equal(t, taskError, RetryReason(reason, names, 0), "an apply waiting to retry with no table marked still shows the error")
	assert.Equal(t, reason, RetryReason(reason, names, 2))
	assert.Equal(t, taskError, RetryReason(taskError, names, 2))
}

func postgresTask(namespace, table, taskError string) *storage.Task {
	return &storage.Task{
		DatabaseType: storage.DatabaseTypePostgres,
		Namespace:    namespace,
		TableName:    table,
		ErrorMessage: taskError,
	}
}

// One PostgreSQL apply can change a table named dup in two schemas, and the
// failure reason must say which of them failed.
func TestTaskFailedReasonNamesThePostgresSchema(t *testing.T) {
	const taskError = `existing rows in "bulk"."dup" break check constraint "dup_w_ck"`

	assert.Equal(t, `table bulk.dup failed: `+taskError, TaskFailedReason(postgresTask("bulk", "dup", taskError)))
	assert.Equal(t, `table public.dup failed: `+taskError, TaskFailedReason(postgresTask("public", "dup", taskError)))
	assert.Equal(t, "table dup failed: "+taskError, TaskFailedReason(postgresTask("", "dup", taskError)), "a task with no namespace is named by its table")
}

// A MySQL or Vitess task's namespace is the target's own database or
// keyspace, so its reason keeps the bare table name.
func TestTaskFailedReasonKeepsTheBareNameOutsidePostgres(t *testing.T) {
	for _, databaseType := range []string{storage.DatabaseTypeMySQL, storage.DatabaseTypeVitess, storage.DatabaseTypeStrata} {
		task := &storage.Task{DatabaseType: databaseType, Namespace: "shop", TableName: "orders", ErrorMessage: "lock wait timeout"}
		assert.Equal(t, "table orders failed: lock wait timeout", TaskFailedReason(task), databaseType)
		assert.Equal(t, "orders", TaskReasonName(task), databaseType)
	}
	assert.Equal(t, []string{"orders"}, TableReasonNames(false, "shop", "orders"))
}

// A watcher strips the table prefix from a reason that names the table by its
// schema, and only for the table that failed.
func TestTableTaskErrorDropsTheSchemaQualifiedPrefix(t *testing.T) {
	const taskError = "check constraint violated"
	reason := TaskFailedReason(postgresTask("bulk", "dup", taskError))
	bulk := TableReasonNames(true, "bulk", "dup")
	public := TableReasonNames(true, "public", "dup")

	assert.Equal(t, []string{"dup", "bulk.dup"}, bulk)
	assert.Equal(t, []string{"dup"}, TableReasonNames(true, "", "dup"))
	assert.Equal(t, taskError, TableTaskError(reason, bulk...))
	assert.Equal(t, taskError, TableTaskError(reason, append(public, bulk...)...))
	assert.Equal(t, reason, TableTaskError(reason, public...), "the same table name in another schema keeps the reason")
	assert.Equal(t, taskError, RetryReason(reason, append(public, bulk...), 1))
	assert.Equal(t, reason, RetryReason(reason, append(public, bulk...), 2))
}

// A dot or a double quote inside a quoted PostgreSQL identifier must not make
// two different schema and table pairs read the same.
func TestQualifiedTableNameKeepsDistinctPairsDistinct(t *testing.T) {
	assert.Equal(t, "bulk.dup", QualifiedTableName("bulk", "dup"), "ordinary names keep the plain dotted form")
	assert.Equal(t, `a."b.t"`, QualifiedTableName("a", "b.t"))
	assert.Equal(t, `"a.b".t`, QualifiedTableName("a.b", "t"))
	assert.NotEqual(t, QualifiedTableName("a", "b.t"), QualifiedTableName("a.b", "t"))

	assert.Equal(t, `a."say ""hi"""`, QualifiedTableName("a", `say "hi"`))
	assert.Equal(t, `"a""".`+`"t"""`, QualifiedTableName(`a"`, `t"`), "a double quote is escaped by doubling it")
	assert.NotEqual(t, QualifiedTableName(`a"`, "t"), QualifiedTableName("a", `"t`))
	assert.Equal(t, `"my schema".t`, QualifiedTableName("my schema", "t"))
}

// The reason prefix strips for the table that failed and for no other, even
// when two tables' names differ only in where the dot falls.
func TestTableTaskErrorStripsOnlyTheFailedTablesQualifiedPrefix(t *testing.T) {
	const taskError = "check constraint violated"
	dotInTable := TableReasonNames(true, "a", "b.t")
	dotInSchema := TableReasonNames(true, "a.b", "t")

	reasonDotInTable := TableFailedReason(QualifiedTableName("a", "b.t"), taskError)
	reasonDotInSchema := TableFailedReason(QualifiedTableName("a.b", "t"), taskError)

	assert.Equal(t, taskError, TableTaskError(reasonDotInTable, dotInTable...))
	assert.Equal(t, taskError, TableTaskError(reasonDotInSchema, dotInSchema...))
	assert.Equal(t, reasonDotInTable, TableTaskError(reasonDotInTable, dotInSchema...))
	assert.Equal(t, reasonDotInSchema, TableTaskError(reasonDotInSchema, dotInTable...))
	assert.Contains(t, dotInTable, "b.t", "the legacy bare name still matches")
}
