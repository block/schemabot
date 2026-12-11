package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const exemptLine = "ℹ️ Tables in `app` kept because their names mark them as archives: `events_archive_2025_01`, `orders_archive_2024`"

func exemptPlanData() PlanCommentData {
	return PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: false,
		ExemptTables: []ExemptTablesData{{Namespace: "app", Tables: []string{"events_archive_2025_01", "orders_archive_2024"}, Reason: "archive naming"}},
	}
}

func TestRenderPlanComment_ExemptTablesDisclosed(t *testing.T) {
	data := exemptPlanData()
	data.Changes = []KeyspaceChangeData{{Keyspace: "app", Statements: []string{"CREATE TABLE app.users (id bigint)"}}}
	assert.Contains(t, RenderPlanComment(data), exemptLine)
}

func TestRenderPlanComment_ExemptTablesDisclosedPerNamespace(t *testing.T) {
	data := exemptPlanData()
	data.ExemptTables = append(data.ExemptTables, ExemptTablesData{Namespace: "audit", Tables: []string{"logs_archive_2023"}, Reason: "archive naming"})
	out := RenderPlanComment(data)
	assert.Contains(t, out, exemptLine)
	assert.Contains(t, out, "ℹ️ Tables in `audit` kept because their names mark them as archives: `logs_archive_2023`")
}

func TestRenderPlanComment_ExemptTablesDisclosedOnNoChanges(t *testing.T) {
	out := RenderPlanComment(exemptPlanData())
	assert.Contains(t, out, "✅ **No schema changes detected**")
	assert.Contains(t, out, exemptLine)
}

// The exemption reason is engine prose rather than a catalog identifier, so it
// is kept to one line and its markdown delimiters are escaped instead of being
// wrapped in a code span.
func TestRenderPlanComment_ExemptTablesReasonStaysInline(t *testing.T) {
	data := exemptPlanData()
	data.ExemptTables[0].Reason = "archive\nnaming `*_archive_*`"
	out := RenderPlanComment(data)
	assert.Contains(t, out, "(archive naming \\`\\*\\_archive\\_\\*\\`): `events_archive_2025_01`")
}

func TestRenderPlanComment_NoExemptTablesNoDisclosure(t *testing.T) {
	out := RenderPlanComment(PlanCommentData{Database: "testapp", Environment: "staging"})
	assert.NotContains(t, out, "Tables in `")
}

// A namespace entry that carries no tables is not a disclosure: the no-changes
// comment renders byte-for-byte as if the entry were absent, with no dangling
// blank line where the disclosure would have gone.
func TestRenderPlanComment_EmptyExemptGroupRendersNothing(t *testing.T) {
	without := PlanCommentData{Database: "testapp", Environment: "staging"}
	with := without
	with.ExemptTables = []ExemptTablesData{{Namespace: "app", Reason: "archive naming"}}
	assert.Equal(t, RenderPlanComment(without), RenderPlanComment(with))
}

// The apply-rejected comments share the plan summary, so they carry the same
// disclosure a plan comment does for the same result.
func TestRenderApplyRejected_ExemptTablesDisclosed(t *testing.T) {
	data := exemptPlanData()
	data.Changes = []KeyspaceChangeData{{Keyspace: "app", Statements: []string{"ALTER TABLE app.users DROP COLUMN nickname"}}}
	data.HasUnsafeChanges = true
	data.UnsafeChanges = []UnsafeChangeData{{Table: "users", Reason: "drop column", ChangeType: "drop"}}
	data.BlockedChanges = []BlockedChangeData{{Table: "users", Reason: "engine refuses"}}

	assert.Contains(t, RenderUnsafeChangesBlocked(data), exemptLine)
	assert.Contains(t, RenderBlockedChangesApplyRejected(data), exemptLine)
}

// The plan summary discloses exempt tables on both of its branches: alongside
// the change counts, and under the no-changes message when there is nothing
// to count.
func TestWritePlanSummary_ExemptTablesDisclosedOnBothBranches(t *testing.T) {
	data := exemptPlanData()

	var noChanges strings.Builder
	writePlanSummary(&noChanges, data, 0, 0)
	assert.Contains(t, noChanges.String(), "No schema changes detected")
	assert.Contains(t, noChanges.String(), exemptLine)

	var withChanges strings.Builder
	writePlanSummary(&withChanges, data, 1, 0)
	assert.Contains(t, withChanges.String(), "1 DDL statement")
	assert.Contains(t, withChanges.String(), exemptLine)
}

// When every environment exempted the same tables, the all-clean multi-env
// comment states the shared disclosure once rather than once per environment.
func TestRenderMultiEnvPlanComment_ExemptTablesIdenticalRenderedOnce(t *testing.T) {
	staging := exemptPlanData()
	production := exemptPlanData()
	production.Environment = "production"
	out := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "testapp", Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{"staging": &staging, "production": &production},
	})
	assert.Equal(t, 1, strings.Count(out, exemptLine))
	assert.NotContains(t, out, "**Staging**: tables in `")
}

// When environments exempted different live tables, the all-clean multi-env
// comment attributes each disclosure to its environment so a reviewer can tell
// which target holds which archive.
func TestRenderMultiEnvPlanComment_ExemptTablesDivergentPerEnv(t *testing.T) {
	staging := exemptPlanData()
	production := exemptPlanData()
	production.Environment = "production"
	production.ExemptTables = []ExemptTablesData{{Namespace: "app", Tables: []string{"orders_archive_2024"}, Reason: "archive naming"}}
	out := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "testapp", Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{"staging": &staging, "production": &production},
	})
	assert.Contains(t, out, "ℹ️ **Staging**: tables in `app` kept because their names mark them as archives: `events_archive_2025_01`, `orders_archive_2024`")
	assert.Contains(t, out, "ℹ️ **Production**: tables in `app` kept because their names mark them as archives: `orders_archive_2024`")
	assert.NotContains(t, out, exemptLine)
}

// Environments that exempted the same number of tables in the same namespace
// for the same reason still diverge when the table names differ, so the
// disclosure is attributed per environment rather than stated once.
func TestRenderMultiEnvPlanComment_ExemptTablesSameShapeDifferentNames(t *testing.T) {
	staging := exemptPlanData()
	production := exemptPlanData()
	production.Environment = "production"
	production.ExemptTables = []ExemptTablesData{{Namespace: "app", Tables: []string{"events_archive_2025_02", "orders_archive_2023"}, Reason: "archive naming"}}
	out := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "testapp", Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{"staging": &staging, "production": &production},
	})
	assert.Contains(t, out, "ℹ️ **Staging**: tables in `app` kept because their names mark them as archives: `events_archive_2025_01`, `orders_archive_2024`")
	assert.Contains(t, out, "ℹ️ **Production**: tables in `app` kept because their names mark them as archives: `events_archive_2025_02`, `orders_archive_2023`")
	assert.NotContains(t, out, exemptLine)
}

// Namespace entries without tables do not make the all-clean multi-env comment
// render a disclosure or the blank line that introduces one.
func TestRenderMultiEnvPlanComment_EmptyExemptGroupsRenderNothing(t *testing.T) {
	render := func(groups []ExemptTablesData) string {
		staging := PlanCommentData{Database: "testapp", Environment: "staging", ExemptTables: groups}
		production := PlanCommentData{Database: "testapp", Environment: "production", ExemptTables: groups}
		return RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
			Database: "testapp", Environments: []string{"staging", "production"},
			Plans: map[string]*PlanCommentData{"staging": &staging, "production": &production},
		})
	}
	assert.Equal(t, render(nil), render([]ExemptTablesData{{Namespace: "app", Reason: "archive naming"}}))
}

// When at least one environment has changes, each environment renders its own
// section and the disclosure lands under that section, unattributed, next to
// the summary or no-changes message it qualifies.
func TestRenderMultiEnvPlanComment_ExemptTablesUnderEnvironmentSections(t *testing.T) {
	staging := exemptPlanData()
	staging.Changes = []KeyspaceChangeData{{Keyspace: "app", Statements: []string{"CREATE TABLE app.users (id bigint)"}}}
	production := exemptPlanData()
	production.Environment = "production"
	production.ExemptTables = []ExemptTablesData{{Namespace: "app", Tables: []string{"orders_archive_2024"}, Reason: "archive naming"}}
	out := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "testapp", Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{"staging": &staging, "production": &production},
	})

	stagingAt := strings.Index(out, "### Staging")
	productionAt := strings.Index(out, "### Production")
	require.Greater(t, productionAt, stagingAt)
	stagingSection := out[stagingAt:productionAt]
	productionSection := out[productionAt:]

	assert.Contains(t, stagingSection, "1 DDL statement")
	assert.Contains(t, stagingSection, exemptLine)
	assert.Contains(t, productionSection, "✅ **No schema changes detected**")
	assert.Contains(t, productionSection, "ℹ️ Tables in `app` kept because their names mark them as archives: `orders_archive_2024`")
	assert.NotContains(t, out, "**Staging**: tables in `")
}

// An environment with nothing exempted alongside one that exempted tables is a
// divergence, so the disclosure is attributed rather than stated as shared.
func TestRenderMultiEnvPlanComment_ExemptTablesOnlyInOneEnv(t *testing.T) {
	staging := exemptPlanData()
	production := PlanCommentData{Database: "testapp", Environment: "production"}
	out := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "testapp", Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{"staging": &staging, "production": &production},
	})
	assert.Equal(t, 1, strings.Count(strings.ToLower(out), "tables in `app`"))
	assert.Contains(t, out, "ℹ️ **Staging**: tables in `app`")
}

func exemptTableNames(n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("events_2026_%02d", i+1)
	}
	return names
}

// A namespace exempting more tables than read comfortably inline leads with
// its count and folds the names, so the disclosure stays one line tall above
// the plan while every withheld name stays reachable.
func TestRenderPlanComment_ManyExemptTablesCollapse(t *testing.T) {
	tables := exemptTableNames(exemptTablesInlineLimit + 1)
	data := exemptPlanData()
	data.ExemptTables = []ExemptTablesData{{Namespace: "app", Tables: tables, Reason: "ignore_tables"}}
	out := RenderPlanComment(data)

	assert.Contains(t, out, fmt.Sprintf(
		"<summary>ℹ️ %d tables in <code>app</code> excluded by <code>ignore_tables</code></summary>", len(tables)))
	for _, name := range tables {
		assert.Contains(t, out, "`"+name+"`")
	}
	assert.NotContains(t, out, "ℹ️ Tables in `app`")
}

// The count rides on the <summary>, which GitHub renders without expanding
// the block: that a plan withheld tables, and how many, survives a reviewer's
// first read of the comment even when the names are folded away.
func TestRenderPlanComment_CollapsedExemptCountVisibleUnexpanded(t *testing.T) {
	data := exemptPlanData()
	data.ExemptTables = []ExemptTablesData{{Namespace: "app", Tables: exemptTableNames(9), Reason: "ignore_tables"}}
	summary, _, found := strings.Cut(RenderPlanComment(data), "</summary>")
	require.True(t, found)
	assert.Contains(t, summary, "9 tables in <code>app</code>")
}

// The fold is for lists long enough to wall the comment. A list at the limit
// still reads inline, where it costs a reviewer nothing to see.
func TestRenderPlanComment_ExemptTablesAtLimitStayInline(t *testing.T) {
	data := exemptPlanData()
	data.ExemptTables = []ExemptTablesData{{Namespace: "app", Tables: exemptTableNames(exemptTablesInlineLimit), Reason: "ignore_tables"}}
	out := RenderPlanComment(data)

	assert.Contains(t, out, "ℹ️ Tables in `app` excluded by `ignore_tables`: `events_2026_01`")
	assert.NotContains(t, out, "<summary>ℹ️ ", "a list at the limit is not folded")
}

// The folded header is HTML rather than markdown, so a namespace or reason
// carrying markup is escaped as HTML: neither can close the <summary> early
// or open a tag of its own.
func TestRenderPlanComment_CollapsedExemptHeaderEscapesAsHTML(t *testing.T) {
	data := exemptPlanData()
	data.ExemptTables = []ExemptTablesData{{
		Namespace: "app<img src=x>",
		Tables:    exemptTableNames(exemptTablesInlineLimit + 1),
		Reason:    "archive <b>naming</b>",
	}}
	out := RenderPlanComment(data)

	assert.Contains(t, out, "<code>app&lt;img src=x&gt;</code>")
	assert.Contains(t, out, "(archive &lt;b&gt;naming&lt;/b&gt;)</summary>")
	assert.NotContains(t, out, "<img src=x>")
}

// A long list folds under its environment heading too, so one environment's
// wide exemption cannot wall the all-clean multi-environment comment.
func TestRenderMultiEnvPlanComment_ManyExemptTablesCollapsePerEnv(t *testing.T) {
	staging := exemptPlanData()
	staging.ExemptTables = []ExemptTablesData{{Namespace: "app", Tables: exemptTableNames(7), Reason: "ignore_tables"}}
	production := exemptPlanData()
	production.Environment = "production"
	out := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "testapp", Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{"staging": &staging, "production": &production},
	})

	assert.Contains(t, out, "<summary>ℹ️ <b>Staging</b>: 7 tables in <code>app</code> excluded by <code>ignore_tables</code></summary>")
	assert.Contains(t, out, "ℹ️ **Production**: tables in `app`")
}

// A target can hold thousands of archive tables partition rotation created.
// The disclosure names the first ones and counts the rest, so the plan comment
// stays under GitHub's size limit and the change it exists to show survives.
func TestRenderPlanComment_ThousandsOfExemptTablesKeepThePlan(t *testing.T) {
	names := make([]string, 3000)
	for i := range names {
		names[i] = fmt.Sprintf("orders_archive_2025_%04d", i)
	}
	data := exemptPlanData()
	data.Changes = []KeyspaceChangeData{{Keyspace: "app", Statements: []string{"ALTER TABLE `orders` ADD COLUMN `note` INT;"}}}
	data.ExemptTables = []ExemptTablesData{{Namespace: "app", Tables: names, Reason: "archive naming"}}

	out, replaced := FitGitHubComment(RenderPlanComment(data), "", "staging")
	assert.False(t, replaced, "the disclosure must not push the plan past the comment limit")
	assert.Contains(t, out, "ADD COLUMN `note`")
	assert.Contains(t, out, "3000 tables in <code>app</code> kept because their names mark them as archives")
	assert.Contains(t, out, "`orders_archive_2025_0049`, and 2950 more")
	assert.NotContains(t, out, "orders_archive_2025_0050")
}

// shardExemptions is a sharded database whose shard schemas each hold the
// same table the config ignores.
func shardExemptions(n int) []ExemptTablesData {
	groups := make([]ExemptTablesData, n)
	for i := range groups {
		groups[i] = ExemptTablesData{Namespace: fmt.Sprintf("app_%d", i+1), Tables: []string{"schema_versions"}, Reason: "ignore_tables"}
	}
	return groups
}

// Shard schemas that ignore the same table share one disclosure line that
// counts them and names the first few, instead of one identical line each.
func TestRenderPlanComment_IdenticalExemptionsAcrossNamespacesShareOneLine(t *testing.T) {
	data := PlanCommentData{Database: "testapp", Environment: "staging", IsMySQL: true, ExemptTables: shardExemptions(16)}
	out := RenderPlanComment(data)
	assert.Equal(t, 1, strings.Count(out, "excluded by `ignore_tables`"))
	assert.Contains(t, out, "ℹ️ Tables in 16 namespaces (`app_1`, `app_2`, `app_3`, and 13 more) excluded by `ignore_tables`: `schema_versions`\n")
	assert.Contains(t, out, "<details>\n<summary>All 16 namespaces</summary>\n\n`app_1`, `app_2`, `app_3`, `app_4`, ",
		"the line counts the namespaces it leaves unnamed, so every one is listed beneath it")
	assert.Contains(t, out, ", `app_16`\n\n</details>")
}

// Three namespaces are all named on the line, so no list follows it.
func TestRenderPlanComment_ThreeIdenticalExemptionsNeedNoNamespaceList(t *testing.T) {
	out := RenderPlanComment(PlanCommentData{Database: "testapp", Environment: "staging", IsMySQL: true, ExemptTables: shardExemptions(3)})
	assert.Contains(t, out, "ℹ️ Tables in 3 namespaces (`app_1`, `app_2`, `app_3`) excluded by `ignore_tables`: `schema_versions`\n")
	assert.NotContains(t, out, "All 3 namespaces")
}

// When environments exempt different tables, each environment's disclosure
// still merges the namespaces within it that exempt the same tables.
func TestRenderMultiEnvPlanComment_DivergentEnvironmentsStillShareLinesWithinEach(t *testing.T) {
	staging := PlanCommentData{Database: "testapp", Environment: "staging", IsMySQL: true, ExemptTables: shardExemptions(2)}
	production := PlanCommentData{Database: "testapp", Environment: "production", IsMySQL: true, ExemptTables: shardExemptions(3)}
	out := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "testapp", Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{"staging": &staging, "production": &production},
	})
	assert.Contains(t, out, "ℹ️ **Staging**: tables in 2 namespaces (`app_1`, `app_2`) excluded by `ignore_tables`: `schema_versions`\n")
	assert.Contains(t, out, "ℹ️ **Production**: tables in 3 namespaces (`app_1`, `app_2`, `app_3`) excluded by `ignore_tables`: `schema_versions`\n")
	assert.Equal(t, 2, strings.Count(out, "excluded by `ignore_tables`"))
}

// Namespaces that exempt different tables, or the same tables for a different
// reason, keep lines of their own; only identical exemptions are merged.
func TestRenderPlanComment_DifferentExemptionsKeepTheirOwnLines(t *testing.T) {
	groups := shardExemptions(2)
	groups = append(groups,
		ExemptTablesData{Namespace: "app_3", Tables: []string{"schema_versions", "legacy_audit"}, Reason: "ignore_tables"},
		ExemptTablesData{Namespace: "app_4", Tables: []string{"schema_versions"}, Reason: "archive naming"},
	)
	out := RenderPlanComment(PlanCommentData{Database: "testapp", Environment: "staging", IsMySQL: true, ExemptTables: groups})
	assert.Contains(t, out, "ℹ️ Tables in 2 namespaces (`app_1`, `app_2`) excluded by `ignore_tables`: `schema_versions`\n")
	assert.Contains(t, out, "ℹ️ Tables in `app_3` excluded by `ignore_tables`: `schema_versions`, `legacy_audit`\n")
	assert.Contains(t, out, "ℹ️ Tables in `app_4` kept because their names mark them as archives: `schema_versions`\n")
}

// A namespace SchemaBot no longer manages keeps its own line even when another
// such namespace holds the same tables, since each line ends with the way
// forward for its own namespace.
func TestRenderPlanComment_UnmanagedNamespacesAreNotMerged(t *testing.T) {
	groups := []ExemptTablesData{
		{Namespace: "ns1", Tables: []string{"orders"}, Reason: "unmanaged namespace"},
		{Namespace: "ns2", Tables: []string{"orders"}, Reason: "unmanaged namespace"},
	}
	out := RenderPlanComment(PlanCommentData{Database: "testapp", Environment: "staging", ExemptTables: groups})
	assert.Contains(t, out, "Restore `ns1/`")
	assert.Contains(t, out, "Restore `ns2/`")
	assert.NotContains(t, out, "2 namespaces")
}

// More exempt tables than fit inline still fold into the collapsed block, and
// its summary counts the namespaces the same way the inline line does.
func TestRenderPlanComment_IdenticalLongExemptionsShareOneCollapsedBlock(t *testing.T) {
	tables := []string{"t1", "t2", "t3", "t4", "t5", "t6"}
	groups := []ExemptTablesData{
		{Namespace: "app_1", Tables: tables, Reason: "ignore_tables"},
		{Namespace: "app_2", Tables: tables, Reason: "ignore_tables"},
	}
	out := RenderPlanComment(PlanCommentData{Database: "testapp", Environment: "staging", IsMySQL: true, ExemptTables: groups})
	assert.Equal(t, 1, strings.Count(out, "<details>\n<summary>ℹ️ 6 tables in"))
	assert.Contains(t, out, "6 tables in 2 namespaces (<code>app_1</code>, <code>app_2</code>) excluded by <code>ignore_tables</code>")
}

// A collapsed block shared by more namespaces than its summary names lists
// every namespace in its body. Namespace names come from the catalog, so a
// name that looks like markup stays inert in the HTML summary.
func TestRenderPlanComment_CollapsedBlockListsEveryNamespace(t *testing.T) {
	tables := []string{"t1", "t2", "t3", "t4", "t5", "t6"}
	var groups []ExemptTablesData
	for _, ns := range []string{"a</code><b>x", "app_2", "app_3", "app_4"} {
		groups = append(groups, ExemptTablesData{Namespace: ns, Tables: tables, Reason: "ignore_tables"})
	}
	out := RenderPlanComment(PlanCommentData{Database: "testapp", Environment: "staging", IsMySQL: true, ExemptTables: groups})
	assert.Contains(t, out, "6 tables in 4 namespaces (<code>a&lt;/code&gt;&lt;b&gt;x</code>, <code>app_2</code>, <code>app_3</code>, and 1 more)")
	assert.Contains(t, out, "</summary>\n\nNamespaces: `a</code><b>x`, `app_2`, `app_3`, `app_4`\n\nTables: `t1`, ")
}
