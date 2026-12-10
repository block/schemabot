package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// sharedCutoverProgress is one deploy across two keyspaces, held for one
// cutover: a sequence table and a new sharded table have finished on every
// shard, and an ALTER on a large table is still copying. Every table is still
// stored as running, since the deploy has not reached its cutover.
func sharedCutoverProgress() *apitypes.ProgressResponse {
	waiting := state.Task.WaitingForCutover
	return &apitypes.ProgressResponse{
		State:        state.Apply.Running,
		ApplyID:      "apply-shared-cutover",
		Database:     "commerce",
		DatabaseType: "vitess",
		Tables: []*apitypes.TableProgressResponse{
			{
				TableName: "orders_seq", Keyspace: "commerce", ChangeType: "create", Status: state.Task.Running,
				DDL:    "CREATE TABLE `orders_seq` (`id` bigint unsigned NOT NULL DEFAULT '0', `next_id` bigint unsigned, `cache` bigint unsigned, PRIMARY KEY (`id`)) COMMENT 'vitess_sequence'",
				Shards: []*apitypes.ShardProgressResponse{{Shard: "-", Status: waiting}},
			},
			{
				TableName: "orders", Keyspace: "commerce_sharded", ChangeType: "create", Status: state.Task.Running,
				DDL: "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`))",
				Shards: []*apitypes.ShardProgressResponse{
					{Shard: "-80", Status: waiting},
					{Shard: "80-", Status: waiting},
				},
			},
			{
				TableName: "customers", Keyspace: "commerce_sharded", ChangeType: "alter", Status: state.Task.Running,
				DDL:        "ALTER TABLE `customers` ADD COLUMN `tier` varchar(32) NULL",
				RowsCopied: 3_000_000, RowsTotal: 20_000_000, PercentComplete: 15, ETASeconds: 9 * 3600,
				Shards: []*apitypes.ShardProgressResponse{
					{Shard: "-80", Status: state.Task.Running, RowsCopied: 1_500_000, RowsTotal: 10_000_000, ETASeconds: 9 * 3600},
					{Shard: "80-", Status: state.Task.Running, RowsCopied: 1_500_000, RowsTotal: 10_000_000, ETASeconds: 9 * 3600},
				},
			},
		},
	}
}

// The progress view leads with the table still copying, and the tables whose
// shards all wait for the shared cutover read as waiting for cutover below it
// rather than as applying ahead of it.
func TestWriteProgressLeadsWithTheCopyWhenOtherTablesWaitForTheSharedCutover(t *testing.T) {
	data := ParseProgressResponse(sharedCutoverProgress())
	byName := make(map[string]TableProgress, len(data.Tables))
	for _, tbl := range data.Tables {
		byName[tbl.TableName] = tbl
	}
	assert.Equal(t, state.Task.WaitingForCutover, byName["orders_seq"].Status)
	assert.Equal(t, state.Task.WaitingForCutover, byName["orders"].Status)
	assert.Equal(t, state.Task.Running, byName["customers"].Status, "a table still copying keeps its status")

	output := ansiEscape.ReplaceAllString(captureStdout(t, func() { WriteProgress(data) }), "")

	copying := strings.Index(output, "~ customers:")
	created := strings.Index(output, "+ orders:")
	sequence := strings.Index(output, "+ orders_seq:")
	require.NotEqual(t, -1, copying, "the copying table is listed:\n%s", output)
	require.NotEqual(t, -1, created, "the created table is listed:\n%s", output)
	require.NotEqual(t, -1, sequence, "the sequence table is listed:\n%s", output)
	assert.Less(t, copying, created, "the copy leads the tables waiting for cutover:\n%s", output)
	assert.Less(t, created, sequence, "the sharded keyspace leads the unsharded one:\n%s", output)
	assert.Less(t, strings.Index(output, "── commerce_sharded ──"), strings.Index(output, "── commerce ──"))

	assert.Contains(t, output, "+ orders: ")
	assert.Regexp(t, `\+ orders: \S+ Waiting for cutover`, output)
	assert.Regexp(t, `\+ orders_seq: \S+ Waiting for cutover`, output)
	assert.NotContains(t, output, "Applying...", "no table reads as applying while its shards wait")
}

// The deploy plans the unsharded keyspace's sequence table first, but the PR
// comment, like the progress view, leads with the keyspace whose table is
// still copying. The keyspace whose tables only wait for the shared cutover
// follows it, so its CREATE statements never push the live copy down the
// comment (UX-8).
func TestTheCLIAndThePRCommentLeadWithTheKeyspaceStillCopying(t *testing.T) {
	progress := sharedCutoverProgress()
	progress.Engine = "planetscale"
	cli := ansiEscape.ReplaceAllString(captureStdout(t, func() { WriteProgress(ParseProgressResponse(progress)) }), "")
	pr := webhooktemplates.RenderApplyStatusComment(webhooktemplates.ApplyStatusFromProgress(progress, "octocat"))

	for _, surface := range []struct {
		name, output               string
		sharded, unsharded         string
		copying, created, sequence string
	}{
		{
			name: "CLI", output: cli,
			sharded: "── commerce_sharded ──", unsharded: "── commerce ──",
			copying: "~ customers:", created: "+ orders:", sequence: "+ orders_seq:",
		},
		{
			name: "PR comment", output: pr,
			sharded: "**Keyspace `commerce_sharded`**", unsharded: "**Keyspace `commerce`**",
			copying: "**`customers`**:", created: "**`orders`**:", sequence: "**`orders_seq`**:",
		},
	} {
		t.Run(surface.name, func(t *testing.T) {
			order := make([]int, 0, 5)
			for _, want := range []string{surface.sharded, surface.copying, surface.created, surface.unsharded, surface.sequence} {
				at := strings.Index(surface.output, want)
				require.NotEqual(t, -1, at, "%q is listed:\n%s", want, surface.output)
				order = append(order, at)
			}
			assert.IsIncreasing(t, order, "the copying keyspace and its copy lead, then the waiting keyspace:\n%s", surface.output)
		})
	}
}

// While `customers` still copies, the tables waiting for the shared cutover
// show their state and shard count without their statements, on the terminal
// and the PR comment alike, so the copy is not pushed down the view. Once every
// table waits, the cutover is the operator's next decision, and both surfaces
// show each statement it runs (UX-8).
func TestWaitingTablesShowTheirStatementOnlyWhenNothingElseIsInFlight(t *testing.T) {
	for _, tc := range []struct {
		name       string
		customers  string
		statements bool
	}{
		{name: "a table still copying", customers: state.Task.Running},
		{name: "every table waits", customers: state.Task.WaitingForCutover, statements: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			progress := sharedCutoverProgress()
			progress.Engine = "planetscale"
			for _, tbl := range progress.Tables {
				if tbl.TableName != "customers" {
					continue
				}
				for _, shard := range tbl.Shards {
					shard.Status = tc.customers
				}
			}
			cli := ansiEscape.ReplaceAllString(captureStdout(t, func() { WriteProgress(ParseProgressResponse(progress)) }), "")
			pr := webhooktemplates.RenderApplyStatusComment(webhooktemplates.ApplyStatusFromProgress(progress, "octocat"))

			for surface, output := range map[string]string{"CLI": cli, "PR comment": pr} {
				for _, statement := range []string{"CREATE TABLE `orders_seq`", "CREATE TABLE `orders`"} {
					if tc.statements {
						assert.Contains(t, output, statement, "%s shows the waiting table's statement:\n%s", surface, output)
					} else {
						assert.NotContains(t, output, statement, "%s leaves the waiting table's statement out:\n%s", surface, output)
					}
				}
				assert.Contains(t, output, "Shards: 2 (2 waiting for cutover)", "%s counts the waiting table's shards:\n%s", surface, output)
			}
			if !tc.statements {
				assert.Contains(t, cli, "ADD COLUMN `tier`", "the copying table keeps its statement")
				assert.Contains(t, pr, "ADD COLUMN `tier`", "the copying table keeps its statement")
				assert.Contains(t, cli, "+ orders: 🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨 Waiting for cutover\n       • Shards: 2 (2 waiting for cutover)\n",
					"the shard count follows the waiting table's line directly:\n%s", cli)
			}
		})
	}
}

// An apply rolls `orders` out to two deployments: us-east has finished its
// copy and waits for the cutover while eu-west still copies. Each deployment
// is read on its own, as each surface renders it, so us-east shows the
// statement its cutover runs next, in the CLI and in us-east's PR comment
// section alike (UX-8).
func TestAWaitingDeploymentShowsItsStatementWhileAnotherStillCopies(t *testing.T) {
	alter := "ALTER TABLE `orders` ADD COLUMN `source` varchar(32) NULL"
	member := func(deployment, status string, copied int64) *apitypes.TableProgressResponse {
		return &apitypes.TableProgressResponse{
			TableName: "orders", Deployment: deployment, Target: "orders-" + deployment, ChangeType: "alter", DDL: alter,
			Status: status, RowsCopied: copied, RowsTotal: 1000, PercentComplete: int32(copied / 10),
		}
	}
	progress := &apitypes.ProgressResponse{
		State: state.Apply.Running, ApplyID: "apply-multi-a1b2c3d4", Database: "orders-db", Environment: "production",
		Operations: []*apitypes.ProgressOperationResponse{
			{Deployment: "us-east", Target: "orders-us-east", State: state.ApplyOperation.WaitingForCutover},
			{Deployment: "eu-west", Target: "orders-eu-west", State: state.ApplyOperation.Running},
		},
		Tables: []*apitypes.TableProgressResponse{
			member("us-east", state.Task.WaitingForCutover, 1000),
			member("eu-west", state.Task.Running, 350),
		},
	}

	data := ParseProgressResponse(progress)
	require.True(t, RendersOperationSections(data.Operations, data.Sharded), "each deployment renders a section of its own")
	for _, tbl := range data.Tables {
		assert.False(t, tbl.StatementOmitted, "%s keeps its statement", tbl.Deployment)
	}
	cli := ansiEscape.ReplaceAllString(captureStdout(t, func() { WriteProgress(data) }), "")
	assert.Equal(t, 2, strings.Count(cli, "ADD COLUMN `source`"), "both deployments show the statement:\n%s", cli)

	// The PR comment renders each deployment from that deployment's own tables.
	usEast := *progress
	usEast.Operations = nil
	usEast.Tables = progress.Tables[:1]
	pr := webhooktemplates.RenderApplyStatusComment(webhooktemplates.ApplyStatusFromProgress(&usEast, "octocat"))
	assert.Contains(t, pr, "ADD COLUMN `source`", "us-east's section shows the statement its cutover runs:\n%s", pr)
}

// A sharded apply's comment reads its tables as one section, as the CLI does:
// while `customers` copies, the tables waiting for the cutover leave their
// statements out, and once every table waits they show them.
func TestTheShardedApplyCommentShowsWaitingStatementsOnlyWhenNothingElseIsInFlight(t *testing.T) {
	for _, tc := range []struct {
		name       string
		customers  string
		statements bool
	}{
		{name: "a table still copying", customers: state.Task.Running},
		{name: "every table waits", customers: state.Task.WaitingForCutover, statements: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cells := func(table, statement string) []webhooktemplates.ShardCell {
				return []webhooktemplates.ShardCell{{Shard: "-80", Table: table, Statements: []string{statement}}, {Shard: "80-", Table: table, Statements: []string{statement}}}
			}
			pr := webhooktemplates.RenderShardedApplyComment(webhooktemplates.ShardedApplyData{
				State: state.Apply.Running, Environment: "staging", Database: "commerce", ApplyID: "apply-shared-cutover",
				Keyspaces: []webhooktemplates.ShardedKeyspace{
					{
						Keyspace: "commerce_sharded",
						Tables: []webhooktemplates.ShardedTableStatus{
							{Table: "orders", Status: state.Task.WaitingForCutover},
							{Table: "customers", Status: tc.customers},
						},
						Cells: append(cells("orders", "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`))"),
							cells("customers", "ALTER TABLE `customers` ADD COLUMN `tier` varchar(32) NULL")...),
					},
				},
			})
			if tc.statements {
				assert.Contains(t, pr, "CREATE TABLE `orders`", "the waiting table shows its statement:\n%s", pr)
			} else {
				assert.NotContains(t, pr, "CREATE TABLE `orders`", "the waiting table leaves its statement out:\n%s", pr)
			}
			assert.Contains(t, pr, "ADD COLUMN `tier`", "the other table keeps its statement:\n%s", pr)
		})
	}
}

// A table whose shard rows are only partly persisted keeps its running status
// in the progress view: its keyspace has reported a shard the table has not,
// and that shard may still be copying.
func TestParseProgressKeepsATableRunningWhileAShardOfItsKeyspaceHasNotReported(t *testing.T) {
	progress := sharedCutoverProgress()
	for _, tbl := range progress.Tables {
		if tbl.TableName == "orders" {
			tbl.Shards = tbl.Shards[:1]
		}
	}

	data := ParseProgressResponse(progress)
	byName := make(map[string]TableProgress, len(data.Tables))
	for _, tbl := range data.Tables {
		byName[tbl.TableName] = tbl
	}
	assert.Equal(t, state.Task.Running, byName["orders"].Status, "shard 80- of the keyspace has not reported for orders")
	assert.Equal(t, state.Task.WaitingForCutover, byName["orders_seq"].Status, "a keyspace's only shard has reported")
}

// One deploy holds `orders` and `customers` for one cutover, and the progress
// response reaches the CLI and the PR comment alike. Each surface reads
// `orders` the same way: waiting for cutover once every shard of its keyspace
// is known to have reported a finished copy, and still running while a shard
// is missing, whether no table has reported it or only a sibling table has
// (UX-8).
func TestSharedCutoverTableReadsTheSameInTheCLIAndThePRComment(t *testing.T) {
	waiting := &apitypes.ShardProgressResponse{Shard: "-80", Status: state.Task.WaitingForCutover, RowsCopied: 500, RowsTotal: 500}
	waitingHigh := &apitypes.ShardProgressResponse{Shard: "80-", Status: state.Task.WaitingForCutover, RowsCopied: 500, RowsTotal: 500}
	copying := func(shard string) *apitypes.ShardProgressResponse {
		return &apitypes.ShardProgressResponse{Shard: shard, Status: state.Task.Running, RowsCopied: 100, RowsTotal: 1000}
	}
	cases := []struct {
		name           string
		orders         []*apitypes.ShardProgressResponse
		customers      []*apitypes.ShardProgressResponse
		waitsOnCutover bool
	}{
		{name: "every shard of the keyspace waits", orders: []*apitypes.ShardProgressResponse{waiting, waitingHigh}, waitsOnCutover: true},
		{name: "a shard no table has reported", orders: []*apitypes.ShardProgressResponse{waiting}},
		{
			name:      "a shard only a sibling table has reported",
			orders:    []*apitypes.ShardProgressResponse{waiting},
			customers: []*apitypes.ShardProgressResponse{copying("-80"), copying("80-")},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tables := []*apitypes.TableProgressResponse{{
				TableName: "orders", Keyspace: "commerce_sharded", DDL: "ALTER TABLE orders ADD COLUMN note text", ChangeType: "alter",
				Status: state.Task.Running, RowsCopied: 1000, RowsTotal: 1000, Shards: tc.orders,
			}}
			if tc.customers != nil {
				tables = append(tables, &apitypes.TableProgressResponse{
					TableName: "customers", Keyspace: "commerce_sharded", DDL: "ALTER TABLE customers ADD COLUMN tier text", ChangeType: "alter",
					Status: state.Task.Running, RowsCopied: 200, RowsTotal: 2000, Shards: tc.customers,
				})
			}
			progress := &apitypes.ProgressResponse{
				ApplyID: "apply-shared-cutover", Database: "commerce", DatabaseType: "vitess", Environment: "staging",
				State: state.Apply.Running, Tables: tables,
			}

			cliHeadline, _ := cliInFlightReading(t, captureStdout(t, func() { WriteProgress(ParseProgressResponse(progress)) }))
			prHeadline, _ := shardedPRInFlightReading(t, webhooktemplates.RenderApplyStatusComment(webhooktemplates.ApplyStatusFromProgress(progress, "octocat")))

			assert.Equal(t, withoutBar(cliHeadline), withoutBar(prHeadline), "the PR comment reads orders as the CLI does")
			if tc.waitsOnCutover {
				assert.Contains(t, cliHeadline, "Waiting for cutover")
			} else {
				assert.NotContains(t, cliHeadline, "Waiting for cutover")
			}
		})
	}
}
