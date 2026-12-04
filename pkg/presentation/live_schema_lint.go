package presentation

// Linter names for findings about what a target's live schema holds rather
// than about a planned change.
const (
	// LinterEnumLabelKept names the finding for an enum label the file
	// dropped that stays on the live type.
	LinterEnumLabelKept = "enum_label_kept"
	// LinterInvalidIndexUndeclared names the finding for an invalid index on
	// a planned table that no schema file declares.
	LinterInvalidIndexUndeclared = "invalid_index_undeclared"
)

// LintDescribesLiveSchema reports whether a linter's finding is about what a
// target's live schema holds rather than about a planned change. Every
// target's plan checks for it, with work or without, so a target that did not
// raise it does not hold what it names. The PR comment and the CLI attribute
// such a finding to targets by this one rule.
func LintDescribesLiveSchema(linter string) bool {
	switch linter {
	case LinterEnumLabelKept, LinterInvalidIndexUndeclared:
		return true
	}
	return false
}
