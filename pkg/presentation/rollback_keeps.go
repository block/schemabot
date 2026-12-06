package presentation

import "fmt"

// RollbackKeeps heads the changes of a rolled-back apply that the rollback
// leaves in place (apitypes.PlanResponse.RollbackKeeps), so a rollback never
// reads as a full restore while a type change stays. Each change below it
// says why it stays (RollbackKeptTypeItem, RollbackKeptLabelItem).
//
// applyID arrives already marked up for the surface, so the PR comment and
// the CLI say the same sentence and differ only in how they quote.
func RollbackKeeps(applyID string) string {
	return fmt.Sprintf("Rolling back %s does not undo:", applyID)
}

// RollbackKeptTypeItem lists a type an apply created under RollbackKeeps,
// with why the rollback leaves it. typeName arrives marked up for the
// surface.
func RollbackKeptTypeItem(typeName string) string {
	return RollbackKeptType(typeName) + ": rollback reverses only table changes"
}

// RollbackKeptLabelItem lists an enum label an apply added under
// RollbackKeeps, with why the rollback leaves it. label and typeName arrive
// marked up for the surface.
func RollbackKeptLabelItem(label, typeName string) string {
	return RollbackKeptLabel(label, typeName) + ": PostgreSQL can't remove an enum label"
}

// RejectedRollbackKeptLabel follows a rejected rollback whose apply added
// one enum label. The rejection sends the operator to a PR that undoes the
// apply, and that PR cannot drop the label from the existing type either; only
// a separately planned replacement of the type can leave it out. label and
// typeName arrive marked up for the surface.
func RejectedRollbackKeptLabel(label, typeName string) string {
	return fmt.Sprintf("A PR that undoes this apply can't drop the label %s from the existing type %s, since PostgreSQL can't remove an enum label.", label, typeName)
}

// RejectedRollbackKeptLabels heads the enum labels a rejected rollback's
// apply added, when there are several: a PR that undoes the apply cannot drop
// them from their existing types either.
const RejectedRollbackKeptLabels = "A PR that undoes this apply can't drop these labels from their existing types, since PostgreSQL can't remove an enum label:"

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
// saying a rollback of the apply keeps it. It names no type: the statement
// above it does, and one wording for every type lets a plan that creates many
// say it once (SectionCallouts).
const RollbackKeepsTypeNote = "Rollback keeps the types an apply creates: a rollback reverses only table changes."

// RollbackKeepsLabelNote is the note beneath a plan step that adds an enum
// label, saying a rollback of the apply keeps it. Like RollbackKeepsTypeNote,
// it leaves the label to the statement above it.
const RollbackKeepsLabelNote = "Rollback keeps the enum labels an apply adds: PostgreSQL can't remove an enum label."

// RollbackNothingElse is the line beneath the kept changes when the rollback
// has nothing else to undo.
const RollbackNothingElse = "Nothing else to roll back: every table the apply changed already matches its state before the apply."

// RollbackLeavesAlone heads the tables a rollback leaves as they are: they
// differ from the schema the apply started from, but the apply did not
// change them. applyID arrives marked up for the surface.
func RollbackLeavesAlone(applyID string) string {
	return fmt.Sprintf("Not part of this rollback: %s didn't change these tables, so the rollback leaves them as they are.", applyID)
}
