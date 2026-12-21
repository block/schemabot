package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
)

func previewLintViolationsOutput() {
	fmt.Println("Lint violations: Non-blocking warnings during plan/apply")
	fmt.Println()

	warnings := []apitypes.LintViolationResponse{
		{Message: "has_float: New column uses floating-point data type", Table: "orders", Linter: "has_float"},
		{Message: "no_default: Column added without DEFAULT value", Table: "users", Linter: "no_default"},
		{Message: `Primary key column "id" has type "varchar"`, Table: "customers", Linter: "primary_key"},
	}
	WriteLintViolations(warnings, presentation.NamespaceScope{})
	WriteRelatedGuidance([]string{"has_float", "no_default", "primary_key"}, true)
}

func previewUnsafeBlockedOutput() {
	fmt.Println("Unsafe blocked: Destructive changes require --allow-unsafe")
	fmt.Println()

	changes := []UnsafeChange{
		{Table: "users", Reason: "DROP COLUMN email", ChangeType: "DROP COLUMN"},
		{Table: "orders", Reason: "DROP TABLE", ChangeType: "DROP TABLE"},
		{Table: "products", Reason: "MODIFY COLUMN price_cents: INT → SMALLINT (potential data loss); DROP INDEX idx_category", ChangeType: "MODIFY COLUMN"},
	}
	WriteUnsafeChangesBlocked(changes, []string{"apply", "-s", "./schema/testapp", "-e", "staging", "--allow-unsafe"})
}

func previewUnsafeAllowedOutput() {
	fmt.Println("Unsafe allowed: Proceeding with --allow-unsafe flag")
	fmt.Println()

	changes := []UnsafeChange{
		{Table: "users", Reason: "DROP COLUMN email", ChangeType: "DROP COLUMN"},
		{Table: "orders", Reason: "DROP TABLE", ChangeType: "DROP TABLE"},
	}
	WriteUnsafeWarningAllowed(changes, UnsafeConsentAllowFlag)
}

func previewLintAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"LINT WARNINGS", previewLintViolationsOutput},
		{"UNSAFE CHANGES BLOCKED", previewUnsafeBlockedOutput},
		{"UNSAFE CHANGES ALLOWED", previewUnsafeAllowedOutput},
	}

	for i, s := range sections {
		if i > 0 {
			fmt.Println()
		}
		fmt.Println("---", s.name, strings.Repeat("-", max(50-len(s.name), 3)))
		fmt.Println()
		s.fn()
	}
}
