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

// RollbackKeptType names a type an apply created that a rollback of it
// keeps. typeName arrives marked up for the surface.
func RollbackKeptType(typeName string) string {
	return "the type " + typeName
}

// RollbackKeptLabel names an enum label an apply added that a rollback of it
// keeps. label and typeName arrive marked up for the surface, the label as
// the string constant SQL writes it.
func RollbackKeptLabel(label, typeName string) string {
	return "the label " + label + " on " + typeName
}

// RollbackKeepsTypeNote is the note beneath a plan step that creates a type,
// saying a rollback of the apply keeps it.
func RollbackKeepsTypeNote(typeName string) string {
	return "Rollback keeps " + RollbackKeptType(typeName) + ": a rollback reverses only table changes."
}

// RollbackKeepsLabelNote is the note beneath a plan step that adds an enum
// label, saying a rollback of the apply keeps it.
func RollbackKeepsLabelNote(label, typeName string) string {
	return "Rollback keeps " + RollbackKeptLabel(label, typeName) + ": PostgreSQL can't remove an enum label."
}

// RollbackNothingElse is the line beneath the kept changes when the rollback
// has nothing else to undo.
const RollbackNothingElse = "Nothing else to roll back: every table the apply changed already matches its state before the apply."

// RollbackLeavesAlone heads the tables a rollback leaves as they are: they
// differ from the schema the apply started from, but the apply did not
// change them. applyID arrives marked up for the surface.
func RollbackLeavesAlone(applyID string) string {
	return fmt.Sprintf("Not part of this rollback: %s didn't change these tables, so the rollback leaves them as they are.", applyID)
}
