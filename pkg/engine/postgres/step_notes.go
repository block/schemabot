package postgres

import "fmt"

// Notes on the step of a change that does its work on the table's rows, so a
// reviewer reading a change PostgreSQL runs in several steps sees in one line
// what it does to the table. The other steps of such a change touch only the
// catalog, and the plan labels them so; these name the one that does not.
const (
	validationStepNote  = "Scans the table once to check its existing rows; reads and writes continue, and the table is not rewritten."
	concurrentIndexNote = "Builds the index while reads and writes continue; the table is not rewritten."
)

// stepWorkNotes returns the note for a step that scans the table to validate
// a constraint, or builds an index concurrently, and nil for any other step.
func stepWorkNotes(sql string) ([]string, error) {
	validates, err := validatesConstraint(sql)
	if err != nil {
		return nil, fmt.Errorf("read whether the step validates a constraint: %w", err)
	}
	if validates {
		return []string{validationStepNote}, nil
	}
	concurrent, err := concurrentIndexStatement(sql)
	if err != nil {
		return nil, fmt.Errorf("read whether the step builds an index concurrently: %w", err)
	}
	if concurrent {
		return []string{concurrentIndexNote}, nil
	}
	return nil, nil
}
