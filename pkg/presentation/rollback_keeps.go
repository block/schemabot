package presentation

import "fmt"

// RollbackKeeps is the line above the changes of a rolled-back apply that
// the rollback leaves in place (apitypes.PlanResponse.RollbackKeeps), so a
// rollback never reads as a full restore while a type change stays.
//
// applyID arrives already marked up for the surface, so the PR comment and
// the CLI say the same sentence and differ only in how they quote.
func RollbackKeeps(applyID string) string {
	return fmt.Sprintf("Rollback keeps these changes from %s: it reverses only table changes, and PostgreSQL can't remove an enum label.", applyID)
}

// RollbackNothingElse is the line beneath the kept changes when the rollback
// has nothing else to undo.
const RollbackNothingElse = "Nothing else to roll back: every table already matches its state before the apply."
