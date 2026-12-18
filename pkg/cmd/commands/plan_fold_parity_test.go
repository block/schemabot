package commands

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/webhook"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// Three targets run the same statement, and one of them also alters a second
// table. That target runs both natively, because its tables are small. Both
// surfaces list each statement once: the shared one under all three targets,
// then the other under the one target that runs it. The shared statement's
// direct-execution notice names the one target that runs it natively, and the
// other's needs no name, since its section has only that target.
func TestSharedStatementIsListedOnceInTheCLIAndThePRComment(t *testing.T) {
	const shared = "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	const extra = "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)"
	const reason = "table is 12 MiB, within the direct execution bound"
	alter := func(table, ddl, mode string) *apitypes.TableChangeResponse {
		return &apitypes.TableChangeResponse{TableName: table, Namespace: "testapp", DDL: ddl, ChangeType: "alter", ExecutionMode: mode, ModeReason: reason}
	}
	changes := func(tcs ...*apitypes.TableChangeResponse) []*apitypes.SchemaChangeResponse {
		return []*apitypes.SchemaChangeResponse{{Namespace: "testapp", TableChanges: tcs}}
	}
	plan := &apitypes.PlanResponse{
		Database: "testapp", Engine: "spirit", Changes: changes(alter("users", shared, "")),
		Rollout: &apitypes.PlanRolloutResponse{Members: 3, Independent: true, Groups: []*apitypes.PlanMemberGroupResponse{
			{Members: []string{"a", "b"}, Primary: true, Changes: changes(alter("users", shared, ""))},
			{Members: []string{"c"}, Changes: changes(alter("users", shared, "direct"), alter("orders", extra, "direct"))},
		}},
	}
	keyspace := func(statements ...string) []webhooktemplates.KeyspaceChangeData {
		tables := map[string]string{shared: "users", extra: "orders"}
		return []webhooktemplates.KeyspaceChangeData{{Keyspace: "testapp", Statements: statements, Tables: tables}}
	}
	comment := webhooktemplates.RenderPlanComment(webhooktemplates.PlanCommentData{
		Database: "testapp", Environment: "production", IsMySQL: true, DatabaseType: "mysql",
		Changes: keyspace(shared),
		DeploymentDrift: &webhooktemplates.DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: []webhooktemplates.DeploymentDriftEntry{
				{Deployment: "a", Primary: true, Class: "planned"},
				{Deployment: "b", Class: "planned"},
				{Deployment: "c", Class: "planned"},
			},
			Plans: []webhooktemplates.DeploymentPlanGroup{
				{Members: []string{"a", "b"}, Primary: true, Changes: keyspace(shared)},
				{Members: []string{"c"}, Changes: keyspace(shared, extra), DirectChanges: []webhooktemplates.DirectChangeData{
					{Namespace: "testapp", Table: "users", Reason: reason},
					{Namespace: "testapp", Table: "orders", Reason: reason},
				}},
			},
		},
	})
	cli := stripAnsi(captureStdout(func() { writePlanBody(plan, "", false) }))

	for surface, out := range map[string]string{"CLI": cli, "comment": comment} {
		assert.Equal(t, 1, strings.Count(out, "ADD COLUMN `email`"), "%s lists the shared statement once:\n%s", surface, out)
		assert.Equal(t, 1, strings.Count(out, "ADD COLUMN `note`"), "%s:\n%s", surface, out)
		assertBefore(t, out, "ADD COLUMN `email`", "ADD COLUMN `note`")
	}
	assertBefore(t, cli, "▸ targets a, b, c\n", "ADD COLUMN `email`")
	assertBefore(t, cli, "▸ target c\n", "ADD COLUMN `note`")
	assertBefore(t, cli, "1. users on target c: "+reason, "ADD COLUMN `note`")
	assertBefore(t, cli, "ADD COLUMN `note`", "1. orders: "+reason)
	assertBefore(t, comment, "- `users` on target `c`: "+reason, "ADD COLUMN `note`")
	assertBefore(t, comment, "ADD COLUMN `note`", "- `orders`: "+reason)
	assert.Contains(t, comment, "### All 3 targets\n\n- `a`\n- `b`\n- `c`\n\n```sql\nALTER TABLE `users`", comment)
	assert.Contains(t, comment, "### Target `c`\n\n```sql\nALTER TABLE `orders`", comment)
	assert.Contains(t, comment, "📋 **Plan**: **2** tables to alter · rolling out to all 3 targets", comment)
	assert.Contains(t, cli, "📋 Plan: 2 tables to alter", cli)
}

// Five targets plan in two groups that share most of their statements: every
// target adds a column and creates a table, and two also add an index. Both
// surfaces list each statement once, the shared ones under all five targets
// and the index under the two that add it.
func TestPlanShapeSharingMostStatementsListsEachOnceOnBothSurfaces(t *testing.T) {
	var shape webhook.PlanShape
	for _, s := range webhook.PlanShapes() {
		if s.Database == "rewards" {
			shape = s
		}
	}
	require.NotNil(t, shape.Plan, "the rewards shape is previewed")
	cli := stripAnsi(captureStdout(func() { writePlanBody(shape.Plan, "", false) }))
	comment := webhook.PreviewPlanShape(shape)

	for surface, out := range map[string]string{"CLI": cli, "comment": comment} {
		for _, statement := range []string{"ADD COLUMN `tier`", "CREATE TABLE `reward_tiers`", "ADD INDEX `idx_member_id`"} {
			assert.Equal(t, 1, strings.Count(out, statement), "%s lists %s once:\n%s", surface, statement, out)
		}
		assertBefore(t, out, "ADD COLUMN `tier`", "ADD INDEX `idx_member_id`")
	}
	assertBefore(t, cli, "▸ all 5 targets\n", "ADD COLUMN `tier`")
	assertBefore(t, cli, "▸ targets us/rewards-004, us/rewards-005\n", "ADD INDEX `idx_member_id`")
	assertBefore(t, comment, "### All 5 targets\n", "ADD COLUMN `tier`")
	assertBefore(t, comment, "### 2 of 5 targets\n", "ADD INDEX `idx_member_id`")
}

// Target c drops a column in schemas s1 and s2 and runs the s1 drop natively,
// while targets a and b drop it in s1 only. A section would list the drop
// once and its notice would read as holding in both of c's schemas, so both
// surfaces keep each group's plan and the notice stays with c.
func TestDirectChangeInOneOfSeveralSchemasKeepsItsGroupOnBothSurfaces(t *testing.T) {
	const drop = "ALTER TABLE `users` DROP COLUMN `legacy`"
	const reason = "table is 12 MiB, within the direct execution bound"
	alter := func(namespace, mode string) *apitypes.SchemaChangeResponse {
		return &apitypes.SchemaChangeResponse{Namespace: namespace, TableChanges: []*apitypes.TableChangeResponse{
			{TableName: "users", Namespace: namespace, DDL: drop, ChangeType: "alter", ExecutionMode: mode, ModeReason: reason},
		}}
	}
	primary := []*apitypes.SchemaChangeResponse{alter("s1", "")}
	plan := &apitypes.PlanResponse{
		Database: "testapp", Engine: "spirit", Changes: primary,
		Rollout: &apitypes.PlanRolloutResponse{Members: 3, Independent: true, Groups: []*apitypes.PlanMemberGroupResponse{
			{Members: []string{"a", "b"}, Primary: true, Changes: primary},
			{Members: []string{"c"}, Changes: []*apitypes.SchemaChangeResponse{alter("s1", "direct"), alter("s2", "")}},
		}},
	}
	keyspace := func(namespace string) webhooktemplates.KeyspaceChangeData {
		return webhooktemplates.KeyspaceChangeData{Keyspace: namespace, Statements: []string{drop}, Tables: map[string]string{drop: "users"}}
	}
	primaryKeyspaces := []webhooktemplates.KeyspaceChangeData{keyspace("s1")}
	comment := webhooktemplates.RenderPlanComment(webhooktemplates.PlanCommentData{
		Database: "testapp", Environment: "production", IsMySQL: true, DatabaseType: "mysql",
		Changes: primaryKeyspaces,
		DeploymentDrift: &webhooktemplates.DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: []webhooktemplates.DeploymentDriftEntry{
				{Deployment: "a", Primary: true, Class: "planned"},
				{Deployment: "b", Class: "planned"},
				{Deployment: "c", Class: "planned"},
			},
			Plans: []webhooktemplates.DeploymentPlanGroup{
				{Members: []string{"a", "b"}, Primary: true, Changes: primaryKeyspaces},
				{Members: []string{"c"}, Changes: []webhooktemplates.KeyspaceChangeData{keyspace("s1"), keyspace("s2")}, DirectChanges: []webhooktemplates.DirectChangeData{
					{Namespace: "s1", Table: "s1.users", Reason: reason},
				}},
			},
		},
	})
	cli := stripAnsi(captureStdout(func() { writePlanBody(plan, "", false) }))

	for surface, out := range map[string]string{"CLI": cli, "comment": comment} {
		assert.Equal(t, 2, strings.Count(out, "DROP COLUMN `legacy`"), "%s lists each group's plan, c's two schemas together:\n%s", surface, out)
	}
	assertBefore(t, comment, "### Target `c`", "- `s1.users`: "+reason)
	assertBefore(t, cli, "▸ target c\n", "1. s1.users: "+reason)
}

// Every target drops a column and adds an index. On targets a and b the drop
// is unsafe and runs through Spirit. On target c it runs natively. One
// section could show only one copy's notice, so the CLI keeps each group's
// plan, and both the unsafe drop and the direct drop stay under their targets.
func TestCLIKeepsGroupsWhenCopiesOfAStatementDiscloseDifferently(t *testing.T) {
	const drop = "ALTER TABLE `users` DROP COLUMN `legacy`"
	const index = "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)"
	const direct = "table is 12 MiB, within the direct execution bound"
	const unsafe = "drops column `legacy`"
	changes := func(dropCopy apitypes.TableChangeResponse) []*apitypes.SchemaChangeResponse {
		return []*apitypes.SchemaChangeResponse{{Namespace: "testapp", TableChanges: []*apitypes.TableChangeResponse{
			&dropCopy,
			{TableName: "users", Namespace: "testapp", DDL: index, ChangeType: "alter"},
		}}}
	}
	spiritDrop := apitypes.TableChangeResponse{TableName: "users", Namespace: "testapp", DDL: drop, ChangeType: "alter", IsUnsafe: true, UnsafeReason: unsafe}
	directDrop := apitypes.TableChangeResponse{TableName: "users", Namespace: "testapp", DDL: drop, ChangeType: "alter", ExecutionMode: "direct", ModeReason: direct}
	primary := changes(spiritDrop)
	plan := &apitypes.PlanResponse{
		Database: "testapp", Engine: "spirit", Changes: primary,
		Rollout: &apitypes.PlanRolloutResponse{Members: 3, Independent: true, Groups: []*apitypes.PlanMemberGroupResponse{
			{Members: []string{"a", "b"}, Primary: true, Changes: primary},
			{Members: []string{"c"}, Changes: changes(directDrop)},
		}},
	}
	cli := stripAnsi(captureStdout(func() { writePlanBody(plan, "", false) }))

	assert.Equal(t, 2, strings.Count(cli, "DROP COLUMN `legacy`"), "each group lists its own drop:\n%s", cli)
	assertBefore(t, cli, "▸ targets a, b\n", unsafe)
	assertBefore(t, cli, unsafe, "▸ target c\n")
	assertBefore(t, cli, "▸ target c\n", "1. users: "+direct)
}
