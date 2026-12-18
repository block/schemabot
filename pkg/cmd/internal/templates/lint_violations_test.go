package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
)

// The CLI plan lists a lint finding's advice indented under the finding. Advice
// that runs over several lines keeps every line under its finding, so the
// second line is not read as the start of something else.
func TestWriteLintViolations_MultiLineAdviceStaysIndented(t *testing.T) {
	out := captureStdout(t, func() {
		WriteLintViolations([]apitypes.LintViolationResponse{{
			Table:      "orders",
			Message:    `Primary key column "id" uses "integer"`,
			Suggestion: "Change column \"id\" to a supported column type\nsuch as \"bigint\".\n",
		}}, presentation.NamespaceScope{})
	})
	assert.Contains(t, out, "  • orders: Primary key column \"id\" uses \"integer\"\n")
	assert.Contains(t, out, "    Change column \"id\" to a supported column type\n    such as \"bigint\".\n")
	assert.NotContains(t, out, "\n    \n", "a trailing newline in the advice must not leave an empty indented line")
}

// Eight schemas raise the same finding about `estimates`, and the plan has
// work in all of them. The CLI lists the finding once and says it holds in
// every schema, as the PR comment does.
func TestWriteLintViolations_FoldsTheSameFindingAcrossSchemas(t *testing.T) {
	var warnings []apitypes.LintViolationResponse
	for i := 1; i <= 8; i++ {
		warnings = append(warnings, apitypes.LintViolationResponse{
			Table: "estimates", Column: "digest", Message: "Column `digest` has no index",
			Namespace: fmt.Sprintf("ledger_%d", i),
		})
	}
	out := captureStdout(t, func() {
		WriteLintViolations(warnings, presentation.NamespaceScope{Noun: presentation.SchemaNoun, Total: 8})
	})
	assert.Contains(t, out, "Lint Warnings (1):\n  • estimates in all 8 schemas: Column `digest` has no index\n", "%s", out)

	some := captureStdout(t, func() {
		WriteLintViolations(warnings[:2], presentation.NamespaceScope{Noun: presentation.SchemaNoun, Total: 8})
	})
	assert.Contains(t, some, "  • estimates in schemas ledger_1, ledger_2: Column `digest` has no index\n", "%s", some)
}

// A finding holds in 12 of a Vitess plan's 32 keyspaces, too many to name on
// its line. The CLI lists them beneath it, as the PR comment does, so the
// plan the comment points to shows every keyspace that raised the finding.
func TestWriteLintViolations_ListsTheKeyspacesItCounts(t *testing.T) {
	var held []string
	for i := range 12 {
		held = append(held, fmt.Sprintf("ks_%02d", i))
	}
	out := captureStdout(t, func() {
		WriteLintViolations([]apitypes.LintViolationResponse{{
			Table: "orders", Message: "Column `memo` has no index", Namespace: held[0], Namespaces: held,
		}}, presentation.NamespaceScope{Noun: presentation.KeyspaceNoun, Total: 32})
	})
	assert.Contains(t, out, "  • orders in 12 of 32 keyspaces: Column `memo` has no index\n", "%s", out)
	assert.Contains(t, out, "    Keyspace names: "+strings.Join(held, ", ")+"\n", "%s", out)
}
