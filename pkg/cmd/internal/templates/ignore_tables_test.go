package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
	"github.com/stretchr/testify/assert"
)

// The tables an entry did withhold are disclosed on the plan itself, naming
// the config key so a reader knows which diff records the decision.
func TestWriteExemptTablesNamesTheConfigKey(t *testing.T) {
	output := captureStdout(t, func() {
		WriteExemptTables([]*apitypes.ExemptTablesResponse{{
			Namespace: "app",
			Tables:    []string{"flyway_schema_history", "legacy_audit_log"},
			Reason:    apitypes.ExemptReasonIgnoreTables,
		}}, "staging")
	})
	assert.Contains(t, output, "Tables in app excluded by ignore_tables: flyway_schema_history, legacy_audit_log")
}

// The CLI names the same first tables the PR comment does and counts the
// rest, so a target with thousands of archive tables prints one line.
func TestWriteExemptTablesCountsTablesPastTheListLimit(t *testing.T) {
	names := make([]string, 60)
	for i := range names {
		names[i] = fmt.Sprintf("orders_archive_2025_%02d", i)
	}
	output := captureStdout(t, func() {
		WriteExemptTables([]*apitypes.ExemptTablesResponse{{Namespace: "app", Tables: names, Reason: "archive naming"}}, "staging")
	})
	assert.Contains(t, output, "orders_archive_2025_49, and 10 more\n")
	assert.NotContains(t, output, "orders_archive_2025_50")
}

// Shard schemas that ignore the same table share one line in the CLI, worded
// as the PR comment words it, so the two surfaces list the same namespaces.
func TestWriteExemptTablesSharesOneLineAcrossIdenticalNamespaces(t *testing.T) {
	var cliGroups []*apitypes.ExemptTablesResponse
	var prGroups []webhooktemplates.ExemptTablesData
	for i := 1; i <= 4; i++ {
		ns := fmt.Sprintf("app_%d", i)
		cliGroups = append(cliGroups, &apitypes.ExemptTablesResponse{Namespace: ns, Tables: []string{"schema_versions"}, Reason: apitypes.ExemptReasonIgnoreTables})
		prGroups = append(prGroups, webhooktemplates.ExemptTablesData{Namespace: ns, Tables: []string{"schema_versions"}, Reason: apitypes.ExemptReasonIgnoreTables})
	}
	cli := captureStdout(t, func() { WriteExemptTables(cliGroups, "staging") })
	pr := webhooktemplates.RenderPlanComment(webhooktemplates.PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: true, ExemptTables: prGroups,
	})
	assert.Equal(t, 1, strings.Count(cli, "Tables in "))
	assert.Contains(t, cli, "Tables in 4 namespaces (app_1, app_2, app_3, and 1 more) excluded by ignore_tables: schema_versions\n")
	assert.Contains(t, pr, "Tables in 4 namespaces (`app_1`, `app_2`, `app_3`, and 1 more) excluded by `ignore_tables`: `schema_versions`\n")
	assert.Contains(t, cli, "\n   Namespaces: app_1, app_2, app_3, app_4\n", "the namespaces the line counts are listed beneath it")
}

// Namespaces SchemaBot no longer manages keep a line each in the CLI, as on the
// PR comment, since each line ends with the way forward for its own namespace.
func TestWriteExemptTablesKeepsUnmanagedNamespacesApart(t *testing.T) {
	groups := []*apitypes.ExemptTablesResponse{
		{Namespace: "ns1", Tables: []string{"orders"}, Reason: "unmanaged namespace"},
		{Namespace: "ns2", Tables: []string{"orders"}, Reason: "unmanaged namespace"},
	}
	cli := captureStdout(t, func() { WriteExemptTables(groups, "staging") })
	assert.Contains(t, cli, `Restore "ns1/"`)
	assert.Contains(t, cli, `Restore "ns2/"`)
	assert.NotContains(t, cli, "2 namespaces")
}

// The CLI and the PR comment give an exemption's reason in the same words,
// whatever the reason, so a reader who sees both is never told two stories.
func TestExemptTablesReasonReadsTheSameOnBothSurfaces(t *testing.T) {
	for _, tc := range []struct{ reason, cli, pr string }{
		{reason: engine.ExemptReasonIgnoreTables, cli: "excluded by ignore_tables", pr: "excluded by `ignore_tables`"},
		{reason: engine.ExemptReasonLeadingUnderscore, cli: "skipped for their leading underscore", pr: "skipped for their leading underscore"},
		{reason: engine.ExemptReasonArchiveNaming, cli: "kept because their names mark them as archives", pr: "kept because their names mark them as archives"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			cli := captureStdout(t, func() {
				WriteExemptTables([]*apitypes.ExemptTablesResponse{{Namespace: "app", Tables: []string{"t1"}, Reason: tc.reason}}, "staging")
			})
			pr := webhooktemplates.RenderPlanComment(webhooktemplates.PlanCommentData{
				Database: "testapp", Environment: "staging", IsMySQL: true,
				ExemptTables: []webhooktemplates.ExemptTablesData{{Namespace: "app", Tables: []string{"t1"}, Reason: tc.reason}},
			})
			assert.Contains(t, cli, "Tables in app "+tc.cli+": t1\n")
			assert.Contains(t, pr, "Tables in `app` "+tc.pr+": `t1`\n")
		})
	}
}
