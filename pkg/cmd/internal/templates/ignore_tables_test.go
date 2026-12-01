package templates

import (
	"fmt"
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
		}})
	})
	assert.Contains(t, output, "Tables in app excluded from this plan by ignore_tables: flyway_schema_history, legacy_audit_log")
}

// The CLI names the same first tables the PR comment does and counts the
// rest, so a target with thousands of archive tables prints one line.
func TestWriteExemptTablesCountsTablesPastTheListLimit(t *testing.T) {
	names := make([]string, 60)
	for i := range names {
		names[i] = fmt.Sprintf("orders_archive_2025_%02d", i)
	}
	output := captureStdout(t, func() {
		WriteExemptTables([]*apitypes.ExemptTablesResponse{{Namespace: "app", Tables: names, Reason: "archive naming"}})
	})
	assert.Contains(t, output, "orders_archive_2025_49, and 10 more\n")
	assert.NotContains(t, output, "orders_archive_2025_50")
}

// The CLI and the PR comment give an exemption's reason in the same words,
// whatever the reason, so a reader who sees both is never told two stories.
func TestExemptTablesReasonReadsTheSameOnBothSurfaces(t *testing.T) {
	for _, tc := range []struct{ reason, cli, pr string }{
		{reason: engine.ExemptReasonIgnoreTables, cli: "excluded from this plan by ignore_tables", pr: "excluded from this plan by `ignore_tables`"},
		{reason: engine.ExemptReasonLeadingUnderscore, cli: "skipped for their leading underscore", pr: "skipped for their leading underscore"},
		{reason: engine.ExemptReasonArchiveNaming, cli: "kept because their names mark them as archives", pr: "kept because their names mark them as archives"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			cli := captureStdout(t, func() {
				WriteExemptTables([]*apitypes.ExemptTablesResponse{{Namespace: "app", Tables: []string{"t1"}, Reason: tc.reason}})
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
