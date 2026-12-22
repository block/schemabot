package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// collationTieFinding is one table's finding of a column whose tables split
// evenly between two collations, as Spirit's type_pedantic linter reports it.
func collationTieFinding(table, collation string) apitypes.LintViolationResponse {
	return apitypes.LintViolationResponse{
		Table:  table,
		Column: "email",
		Linter: "type_pedantic",
		Message: fmt.Sprintf(`Column "email" uses collation %q in table %q and a different collation in other tables. Collations in use: "utf8mb4_bin", "utf8mb4_general_ci". `+
			`Comparing columns with different collations of the same charset fails with ERROR 1267 (Illegal mix of collations)`, collation, table),
		Severity:   "warning",
		Suggestion: `Pick one canonical collation for column "email" across all tables`,
		Context: map[string]string{
			"rule":                   "same_name_collation",
			"current_collation":      collation,
			"current_charset":        "utf8mb4",
			"conflicting_collations": "utf8mb4_bin,utf8mb4_general_ci",
		},
	}
}

// A column split evenly between two collations across four tables is one
// finding on both surfaces, not four. The CLI and the PR comment each keep
// the linter's message for the first table, name every table with the
// collation its column uses in the same sentence, and keep the linter's
// advice once.
func TestCollationTieReadsTheSameOnEverySurface(t *testing.T) {
	findings := []apitypes.LintViolationResponse{
		collationTieFinding("users", "utf8mb4_bin"),
		collationTieFinding("orders", "utf8mb4_general_ci"),
		collationTieFinding("accounts", "utf8mb4_bin"),
		collationTieFinding("events", "utf8mb4_general_ci"),
		{Table: "orders", Column: "created_at", Linter: "has_timestamp", Severity: "warning",
			Message: `Column "created_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.`},
	}

	cli := captureStdout(t, func() {
		WriteLintViolations(findings, presentation.NamespaceScope{Noun: presentation.SchemaNoun, Total: 2})
	})

	data := webhooktemplates.PlanCommentData{
		Database: "shop", SchemaName: "shop", Environment: "staging", IsMySQL: true, DatabaseType: "mysql",
		Changes: []webhooktemplates.KeyspaceChangeData{{Keyspace: "shop", Statements: []string{"ALTER TABLE `orders` ADD COLUMN `note` varchar(255)"}}},
	}
	for _, f := range findings {
		data.LintViolations = append(data.LintViolations, webhooktemplates.LintViolationData{
			Message: f.Message, Table: f.Table, Column: f.Column, LinterName: f.Linter, Suggestion: f.Suggestion, Context: f.Context,
		})
	}
	comment := webhooktemplates.RenderPlanComment(data)

	assert.Contains(t, cli, "Lint Warnings (2):", "%s", cli)
	assert.Contains(t, comment, "**Lint Warnings**: 2 advisory findings", "%s", comment)

	assert.Contains(t, cli, "accounts and users use utf8mb4_bin; events and orders use utf8mb4_general_ci")
	assert.Contains(t, comment, "`accounts` and `users` use `utf8mb4_bin`; `events` and `orders` use `utf8mb4_general_ci`")

	for name, out := range map[string]string{"CLI": cli, "comment": comment} {
		assert.Equal(t, 1, strings.Count(out, "ERROR 1267"), "%s: the consequence is said once", name)
		assert.Equal(t, 1, strings.Count(out, "Pick one canonical collation"), "%s: the advice is said once", name)
		assert.Equal(t, 1, strings.Count(out, "2038-01-19"), "%s: a finding of another rule is listed as before", name)
	}
}

// Two schemas whose tables split a column the same way, with the same table
// names and the same messages, raise the same tie. Both surfaces list it once
// and say it holds in both schemas.
func TestCollationTiesOfTwoNamespacesReadTheSameOnEverySurface(t *testing.T) {
	var findings []apitypes.LintViolationResponse
	for _, namespace := range []string{"shop", "shop_archive"} {
		for _, f := range []apitypes.LintViolationResponse{
			collationTieFinding("users", "utf8mb4_bin"),
			collationTieFinding("orders", "utf8mb4_general_ci"),
		} {
			f.Namespace = namespace
			findings = append(findings, f)
		}
	}

	cli := captureStdout(t, func() {
		WriteLintViolations(findings, presentation.NamespaceScope{Noun: presentation.SchemaNoun, Total: 2})
	})

	data := webhooktemplates.PlanCommentData{
		Database: "shop", SchemaName: "shop", Environment: "staging", IsMySQL: true, DatabaseType: "mysql",
		Changes: []webhooktemplates.KeyspaceChangeData{{Keyspace: "shop", Statements: []string{"ALTER TABLE `orders` ADD COLUMN `note` varchar(255)"}}},
	}
	for _, f := range findings {
		data.LintViolations = append(data.LintViolations, webhooktemplates.LintViolationData{
			Message: f.Message, Table: f.Table, Column: f.Column, LinterName: f.Linter, Suggestion: f.Suggestion, Context: f.Context, Namespace: f.Namespace,
		})
	}
	comment := webhooktemplates.RenderPlanComment(data)

	assert.Contains(t, cli, "Lint Warnings (1):\n  • users in both schemas: ", "%s", cli)
	assert.Contains(t, comment, "**Lint Warnings**: 1 advisory finding\n1. `users` in both schemas: ", "%s", comment)
	assert.Equal(t, 1, strings.Count(cli, "users uses utf8mb4_bin; orders uses utf8mb4_general_ci"), "%s", cli)
	assert.Equal(t, 1, strings.Count(comment, "`users` uses `utf8mb4_bin`; `orders` uses `utf8mb4_general_ci`"), "%s", comment)
}
