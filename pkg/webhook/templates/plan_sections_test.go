package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/presentation"
)

const sectionDrop = "ALTER TABLE `users` DROP COLUMN `legacy`"

// sectionDropFinding is the unsafe finding about sectionDrop.
var sectionDropFinding = UnsafeChangeData{Table: "users", Reason: "drops column `legacy`", DDL: sectionDrop, ChangeType: "drop"}

// usersKeyspace is a plan of namespace whose statements all alter `users`.
func usersKeyspace(namespace string, statements ...string) KeyspaceChangeData {
	ks := KeyspaceChangeData{Keyspace: namespace, Statements: statements, Tables: map[string]string{}}
	for _, stmt := range statements {
		ks.Tables[stmt] = "users"
	}
	return ks
}

// sectionRollout is targetPlanRollout with the primary target's group running
// primary and `primary/testapp_4` running other.
func sectionRollout(primary, other []KeyspaceChangeData) PlanCommentData {
	drift := targetPlanRollout(primary)
	drift.Plans[1].Changes = other
	return PlanCommentData{
		Database: "testapp", Environment: "production", IsMySQL: true, DatabaseType: "mysql",
		Changes: primary, DeploymentDrift: drift,
	}
}

// requireInOrder fails unless each of wants appears in out after the one
// before it, and returns where each starts.
func requireInOrder(t *testing.T, out string, wants ...string) []int {
	t.Helper()
	positions := make([]int, len(wants))
	from := 0
	for i, want := range wants {
		at := strings.Index(out[from:], want)
		require.GreaterOrEqual(t, at, 0, "%q missing after the previous line in:\n%s", want, out)
		positions[i] = from + at
		from = positions[i] + len(want)
	}
	return positions
}

// Every target that changes runs the email column, and one also adds the
// index. The column is listed once, under a heading that names every target
// running it, and the index under its one target.
func TestRenderPlanComment_SectionOnEveryTargetNamesThem(t *testing.T) {
	out := RenderPlanComment(sectionRollout(
		[]KeyspaceChangeData{usersKeyspace("testapp", targetPlanEmail)},
		[]KeyspaceChangeData{usersKeyspace("testapp", targetPlanEmail, targetPlanIndex)},
	))

	requireInOrder(t, out,
		"### All 3 targets\n\n- `primary/testapp_1`\n- `primary/testapp_2`\n- `primary/testapp_4`\n",
		"ADD COLUMN `email`",
		"### Target `primary/testapp_4`",
		"ADD INDEX `idx_email`",
	)
	assert.Equal(t, 1, strings.Count(out, "ADD COLUMN `email`"), "the shared statement is listed once")
}

// The column drop undoes another pull request's work. Only the primary
// target's group carries the warning that names that pull request, so the
// plans keep their groups and the warning stays beside the DDL it is about.
func TestRenderPlanComment_AttributedPlanKeepsItsGroups(t *testing.T) {
	data := sectionRollout(
		[]KeyspaceChangeData{usersKeyspace("testapp", targetPlanEmail, sectionDrop)},
		[]KeyspaceChangeData{usersKeyspace("testapp", targetPlanEmail, sectionDrop, targetPlanIndex)},
	)
	data.HasUnsafeChanges, data.UnsafeChanges = true, []UnsafeChangeData{sectionDropFinding}
	data.DeploymentDrift.Plans[1].UnsafeChanges = []UnsafeChangeData{sectionDropFinding}
	data.AttributedChanges = []AttributedChangeData{{Table: "users", Repository: "acme/app", Unresolved: true}}
	out := RenderPlanComment(data)

	requireInOrder(t, out,
		"### 2 of 3 targets\n\n- `primary/testapp_1`\n- `primary/testapp_2`\n",
		"DROP COLUMN `legacy`",
		"1. `users`: drops column `legacy` (ownership could not be established)",
		"### Target `primary/testapp_4`",
		"DROP COLUMN `legacy`",
	)
	assert.NotContains(t, out, "### All 3 targets")
}

// The primary target's plan drops a column, and so does `primary/testapp_4`'s.
// The primary plan is read from `primary/testapp_1` alone, and the group's
// verdicts do not say `primary/testapp_2` drops it, so the warning names the
// two targets known to carry it rather than all three.
func TestRenderPlanComment_PrimaryFindingNamesThePrimaryTarget(t *testing.T) {
	data := sectionRollout(
		[]KeyspaceChangeData{usersKeyspace("testapp", targetPlanEmail, sectionDrop)},
		[]KeyspaceChangeData{usersKeyspace("testapp", targetPlanEmail, sectionDrop, targetPlanIndex)},
	)
	data.HasUnsafeChanges, data.UnsafeChanges = true, []UnsafeChangeData{sectionDropFinding}
	data.DeploymentDrift.Plans[1].UnsafeChanges = []UnsafeChangeData{sectionDropFinding}
	out := RenderPlanComment(data)

	requireInOrder(t, out,
		"### All 3 targets",
		"DROP COLUMN `legacy`",
		"1. `users` on targets `primary/testapp_1`, `primary/testapp_4`: drops column `legacy`",
		"### Target `primary/testapp_4`",
	)
}

// The primary target's group and `primary/testapp_4` both drop the column,
// but the engine notes something about the primary group's drop, so the same
// SQL is listed in two sections. Only `primary/testapp_4` raises the finding,
// and it sits under that target's section, not the first one listing the SQL.
func TestRenderPlanComment_FindingFollowsItsTargetsWhenTheSQLIsListedTwice(t *testing.T) {
	primary := usersKeyspace("testapp", targetPlanEmail, sectionDrop)
	primary.Notes = map[string][]string{sectionDrop: {"rebuilds the table"}}
	data := sectionRollout(
		[]KeyspaceChangeData{primary},
		[]KeyspaceChangeData{usersKeyspace("testapp", targetPlanEmail, sectionDrop)},
	)
	data.DeploymentDrift.Plans[1].UnsafeChanges = []UnsafeChangeData{sectionDropFinding}
	out := RenderPlanComment(data)

	at := requireInOrder(t, out,
		"### 2 of 3 targets",
		"DROP COLUMN `legacy`",
		"### Target `primary/testapp_4`",
		"DROP COLUMN `legacy`",
		"1. `users`: drops column `legacy`",
	)
	assert.NotContains(t, out[at[0]:at[2]], "unsafe change", "the primary group's section carries no finding")
	assert.Equal(t, 1, strings.Count(out, "### Target `primary/testapp_4`"))
}

// `primary/testapp_4` drops the column in schemas `s1` and `s2`, the primary
// target's group in `s1` only, and the drop is unsafe in `s1` alone. The
// shared section names each target's schemas only in its heading, so the
// finding stays with its target, where its line still says `s1`.
func TestRenderPlanComment_FindingInSomeSchemasKeepsItsScope(t *testing.T) {
	data := sectionRollout(
		[]KeyspaceChangeData{usersKeyspace("s1", sectionDrop)},
		[]KeyspaceChangeData{usersKeyspace("s1", sectionDrop), usersKeyspace("s2", sectionDrop)},
	)
	finding := sectionDropFinding
	finding.Namespace, finding.Namespaces, finding.TotalNamespaces, finding.NamespaceNoun = "s1", []string{"s1"}, 2, presentation.SchemaNoun
	data.DeploymentDrift.Plans[1].UnsafeChanges = []UnsafeChangeData{finding}
	out := RenderPlanComment(data)

	requireInOrder(t, out,
		"### All 3 targets",
		"| `primary/testapp_4` | `s1`, `s2` |",
		"DROP COLUMN `legacy`",
		"### Target `primary/testapp_4`",
		"1. `users` in schema `s1`: drops column `legacy`",
	)
}

// `primary/testapp_4` drops the column in schemas `s1` and `s2`, and runs the
// `s1` drop as native DDL. A shared section would name the table without its
// schema, so the plans keep their groups and the notice names `s1.users`.
func TestRenderPlanComment_DirectChangeInOneOfSeveralSchemasKeepsItsGroup(t *testing.T) {
	data := sectionRollout(
		[]KeyspaceChangeData{usersKeyspace("s1", sectionDrop)},
		[]KeyspaceChangeData{usersKeyspace("s1", sectionDrop), usersKeyspace("s2", sectionDrop)},
	)
	data.DeploymentDrift.Plans[1].DirectChanges = []DirectChangeData{{Namespace: "s1", Table: "s1.users", Reason: "drops column `legacy`"}}
	out := RenderPlanComment(data)

	requireInOrder(t, out,
		"### 2 of 3 targets",
		"DROP COLUMN `legacy`",
		"### Target `primary/testapp_4`",
		"DROP COLUMN `legacy`",
		"⚙️ **[Direct execution](https://github.com/block/schemabot/blob/main/docs/direct-execution.md)**",
		"- `s1.users`: drops column `legacy`",
	)
	assert.NotContains(t, out, "### All 3 targets")
}

// Every target drops the column in schemas `s1` and `s2`. The primary
// target's group finds the drop unsafe in `s1`, and `primary/testapp_4` finds
// it unsafe in `s2`. The shared section lists one finding line per schema
// scope, each naming the targets that carry it.
func TestRenderPlanComment_SameFindingInDifferentSchemasKeepsEachScope(t *testing.T) {
	both := []KeyspaceChangeData{usersKeyspace("s1", sectionDrop), usersKeyspace("s2", sectionDrop)}
	data := sectionRollout(both, both)
	scoped := func(schema string) UnsafeChangeData {
		finding := sectionDropFinding
		finding.Namespace, finding.Namespaces, finding.TotalNamespaces, finding.NamespaceNoun = schema, []string{schema}, 2, presentation.SchemaNoun
		return finding
	}
	data.HasUnsafeChanges, data.UnsafeChanges = true, []UnsafeChangeData{scoped("s1")}
	data.DeploymentDrift.Plans[1].UnsafeChanges = []UnsafeChangeData{scoped("s2")}
	out := RenderPlanComment(data)

	requireInOrder(t, out,
		"### All 3 targets",
		"DROP COLUMN `legacy`",
		"1. `users` in schema `s1` on target `primary/testapp_1`: drops column `legacy`",
		"2. `users` in schema `s2` on target `primary/testapp_4`: drops column `legacy`",
	)
}
