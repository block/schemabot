package commands

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
)

// changesIn alters `audit_events` in each named schema.
func changesIn(namespaces ...string) []*apitypes.SchemaChangeResponse {
	var changes []*apitypes.SchemaChangeResponse
	for _, ns := range namespaces {
		changes = append(changes, &apitypes.SchemaChangeResponse{
			Namespace: ns,
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName: "audit_events", Namespace: ns, ChangeType: "alter",
				DDL: "ALTER TABLE `audit_events` ADD COLUMN `user_agent` varchar(255)",
			}},
		})
	}
	return changes
}

// One target holds ten schemas that each raise a warning, and two more
// targets run the same change without one, each under a schema of its own.
// The warning holds in ten of the rollout's twelve schemas, as the PR comment
// counts them: the second group's changes name only its first member's
// schema, so the other member's comes from the group's member schemas.
func TestLintNamespaceScope_CountsEveryGroupMembersSchema(t *testing.T) {
	var ten []string
	for i := range 10 {
		ten = append(ten, fmt.Sprintf("ledger_%d", i))
	}
	warning := apitypes.LintViolationResponse{Table: "audit_events", Message: "Column `user_agent` uses utf8mb3", Severity: "warning",
		Namespace: ten[0], Namespaces: ten, Targets: paymentsTargets(1, 1)}
	plan := &apitypes.PlanResponse{
		DatabaseType: "mysql",
		Changes:      changesIn(ten...),
		Rollout: &apitypes.PlanRolloutResponse{
			Members:     3,
			Independent: true,
			Groups: []*apitypes.PlanMemberGroupResponse{
				{Members: paymentsTargets(1, 1), Primary: true, Changes: changesIn(ten...)},
				{Members: paymentsTargets(2, 3), Changes: changesIn("ledger_b"), MemberNamespaces: []string{"ledger_b", "ledger_c"}},
			},
			LintResults: []*apitypes.LintViolationResponse{&warning},
		},
	}

	assert.Equal(t, presentation.NamespaceScope{Noun: presentation.NamespaceNounFor("mysql"), Total: 12}, lintNamespaceScope(plan, []apitypes.LintViolationResponse{warning}))
}

// Two targets have no changes, and each raises one finding in `public` and
// another in `archive`. Each finding holds in one schema on both targets, so
// the findings alone cannot show that a target raised findings in two
// schemas. The server's flag says so, and each line names its schema, as the
// PR comment's does.
func TestLintNamespaceScope_NamesSchemasWhenOneTargetRaisedFindingsInTwo(t *testing.T) {
	lint := []apitypes.LintViolationResponse{
		{Table: "events", Message: "Table `events` has no primary key", Severity: "warning", Namespace: "archive", Namespaces: []string{"archive"}},
		{Table: "users", Message: "Column `email` has no index", Severity: "warning", Namespace: "public", Namespaces: []string{"public"}},
	}
	plan := &apitypes.PlanResponse{
		DatabaseType: "postgres",
		Rollout: &apitypes.PlanRolloutResponse{
			Members:                 2,
			Independent:             true,
			LintInSeveralNamespaces: true,
		},
	}

	assert.Equal(t, presentation.NamespaceScope{Noun: presentation.NamespaceNounFor("postgres"), Total: 2}, lintNamespaceScope(plan, lint))

	plan.Rollout.LintInSeveralNamespaces = false
	assert.Equal(t, presentation.NamespaceScope{}, lintNamespaceScope(plan, lint), "each target raising findings in one schema names none")
}

// Staging and production run the same change in schemas `ledger_a` and
// `ledger_b`, and raise the same warning, staging in `ledger_a` and
// production in `ledger_b`. The two sections name different schemas, so
// production is not folded under staging's.
func TestOutputMultiEnvPlanResult_SameDDLLintInDifferentSchemas(t *testing.T) {
	raisedIn := func(namespace string) *apitypes.PlanResponse {
		return &apitypes.PlanResponse{
			Engine:       "spirit",
			DatabaseType: "mysql",
			Changes:      changesIn("ledger_a", "ledger_b"),
			LintResults: []*apitypes.LintViolationResponse{
				{Table: "audit_events", Message: "Column `user_agent` uses utf8mb3", Severity: "warning", Namespace: namespace},
			},
		}
	}
	results := map[string]*apitypes.PlanResponse{
		"staging":    raisedIn("ledger_a"),
		"production": raisedIn("ledger_b"),
	}

	output := stripAnsi(captureStdout(func() { outputMultiEnvPlanResult(results, "ledger", "ledger") }))

	assert.NotContains(t, output, "Staging & Production")
	assert.Contains(t, output, "ledger_a", "%s", output)
	assert.Contains(t, output, "ledger_b", "%s", output)
}

// A Vitess plan changes `orders` in keyspace `commerce` and only the VSchema
// of keyspace `customer`. Both keyspaces have work, so a finding in
// `commerce` names its keyspace, as the PR comment's line does.
func TestLintNamespaceScope_CountsAVSchemaOnlyKeyspace(t *testing.T) {
	commerce := changesIn("commerce")
	customer := &apitypes.SchemaChangeResponse{Namespace: "customer", Metadata: map[string]string{
		apitypes.VSchemaChangedMetadataKey: "true",
		apitypes.VSchemaDiffMetadataKey:    "+ \"orders\": {}",
	}}
	lint := []apitypes.LintViolationResponse{{Table: "audit_events", Message: "Column `user_agent` has no index", Severity: "warning", Namespace: "commerce"}}
	plan := &apitypes.PlanResponse{DatabaseType: "vitess", Changes: append(commerce, customer)}
	require.True(t, customer.ShowsVSchemaChange(), "the fixture shows a VSchema change")

	assert.Equal(t, presentation.NamespaceScope{Noun: presentation.KeyspaceNoun, Total: 2}, lintNamespaceScope(plan, lint))
}
