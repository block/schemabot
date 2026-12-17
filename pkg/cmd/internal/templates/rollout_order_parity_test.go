package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// parityTable is one table change a target reports, described once so the CLI
// and the PR comment can each render a rollout of several tables.
type parityTable struct {
	namespace, table, ddl string
	status                string
	copied                int64
}

// renderTablesBothWays renders targets, each running its tables, as the CLI
// and as the PR comment of one rollout. A target whose tables have all
// completed reads completed; any other reads running.
func renderTablesBothWays(t *testing.T, targets [][]parityTable) (cli, pr string) {
	t.Helper()
	data := targetRolloutData(nil)
	ops := make([]presentation.Operation, len(targets))
	details := make([]*webhooktemplates.ApplyStatusCommentData, len(targets))
	for i, tables := range targets {
		name := fmt.Sprintf("payments-%03d", i+1)
		opState := state.ApplyOperation.Completed
		detail := &webhooktemplates.ApplyStatusCommentData{
			Database: strings.ReplaceAll(name, "-", "_"), State: state.Apply.Running, ApplyID: "apply-7f3c", Environment: "production",
			Engine: storage.EngineSpirit,
		}
		for _, table := range tables {
			if table.status != state.Task.Completed {
				opState = state.ApplyOperation.Running
			}
			data.Tables = append(data.Tables, TableProgress{
				Deployment: "prod", Target: name, Namespace: table.namespace, TableName: table.table,
				ChangeType: "alter", DDL: table.ddl, Status: table.status,
				RowsCopied: table.copied, RowsTotal: 1000, PercentComplete: int(table.copied / 10),
			})
			detail.Tables = append(detail.Tables, webhooktemplates.TableProgressData{
				Namespace: table.namespace, TableName: table.table, DDL: table.ddl, Status: table.status,
				RowsCopied: table.copied, RowsTotal: 1000,
			})
		}
		data.Operations = append(data.Operations, ProgressOperation{
			Deployment: "prod", Target: name, State: opState,
			CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureContinue,
		})
		ops[i] = presentation.Operation{Deployment: "prod", Target: name, State: opState, Parallel: true, ContinueOnFailure: true}
		details[i] = detail
	}
	pr = webhooktemplates.RenderMultiDeploymentApplyComment(webhooktemplates.MultiDeploymentApplyData{
		Model: presentation.Derive(ops), ApplyID: "apply-7f3c", Environment: "production", Details: details,
	})
	return renderRollout(t, data), pr
}

// A database sharded one schema per target keeps `invoices` in `testapp_0`,
// `testapp_1` and `testapp_2`, and its change has completed on all three.
// Every target also keeps `users` in both `billing` and `shipping`, and that
// change is still copying. The CLI and the PR comment list the copying
// `users` changes first and the finished `invoices` below them, and the CLI
// names the schema of each `users` change in front of the table (UX-7).
func TestTablesAcrossSchemasListInTheSameOrderInTheCLIAndThePRComment(t *testing.T) {
	const addRef = "ALTER TABLE `users` ADD COLUMN `ref` varchar(32)"
	var targets [][]parityTable
	for i := range 3 {
		targets = append(targets, []parityTable{
			{namespace: fmt.Sprintf("testapp_%d", i), table: "invoices", ddl: addRegion, status: state.Task.Completed, copied: 1000},
			{namespace: "billing", table: "users", ddl: addRef, status: state.Task.Running, copied: 400},
			{namespace: "shipping", table: "users", ddl: addRef, status: state.Task.Running, copied: 400},
		})
	}
	cli, pr := renderTablesBothWays(t, targets)

	assertLess(t, cli, "billing.users:", "shipping.users:")
	assertLess(t, cli, "shipping.users:", "invoices:")
	assert.NotContains(t, cli, "── billing ──", "a heading would put invoices under one schema:\n%s", cli)
	assertLess(t, pr, "**`users`**", "**`invoices`**")
	assert.Equal(t, 2, strings.Count(pr, "**`users`**"), "%s", pr)
}

// A database sharded one schema per target alters `orders` on `testapp_0` and
// `testapp_1`, which are still copying, and creates it on `testapp_2`, where
// the table did not exist and the CREATE has finished. `users` has finished
// on every target. The ALTER and the CREATE are one table's statements, so
// the CLI and the PR comment both list them together ahead of `users`, even
// though only the ALTER spans schemas (UX-7).
func TestATablesStatementsListTogetherWhenOnlyOneSpansSchemas(t *testing.T) {
	const createOrders = "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`))"
	var targets [][]parityTable
	for i := range 3 {
		ns := fmt.Sprintf("testapp_%d", i)
		orders := parityTable{namespace: ns, table: "orders", ddl: addRegion, status: state.Task.Running, copied: 400}
		if i == 2 {
			orders = parityTable{namespace: ns, table: "orders", ddl: createOrders, status: state.Task.Completed}
		}
		targets = append(targets, []parityTable{
			orders,
			{namespace: ns, table: "users", ddl: "ALTER TABLE `users` ADD COLUMN `ref` varchar(32)", status: state.Task.Completed, copied: 1000},
		})
	}
	cli, pr := renderTablesBothWays(t, targets)

	assertLess(t, cli, "ALTER TABLE `orders`", "CREATE TABLE `orders`")
	assertLess(t, cli, "CREATE TABLE `orders`", "ALTER TABLE `users`")
	assertLess(t, pr, "ALTER TABLE `orders`", "CREATE TABLE `orders`")
	assertLess(t, pr, "CREATE TABLE `orders`", "ALTER TABLE `users`")
}
