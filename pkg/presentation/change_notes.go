package presentation

import (
	"strings"

	"github.com/block/schemabot/pkg/glyph"
)

// noteLineBreaks maps every character other than a line feed that ends a
// line to one space.
var noteLineBreaks = strings.NewReplacer(
	"\r", " ",
	"\v", " ",
	"\f", " ",
	"\u0085", " ",
	"\u2028", " ",
	"\u2029", " ",
)

// StatementCallouts returns the lines the CLI and the PR comment show beneath
// a planned statement: the catalog-only label when the engine proved the
// statement touches only the catalog (apitypes.LabelsCatalogOnly), then the
// engine's notes about it (apitypes.TableChangeResponse.Notes). Each note is
// one callout: its first line leads its own ℹ️ line, and each later line is
// a detail of it, rendered as a bullet beneath. The structure lives in the
// note itself, so a note never becomes a detail of another one, whatever
// else the engine notes about the statement. The callouts render as text
// outside the statement's SQL, never as comments inside it, so the SQL a
// plan shows is only what the apply runs, whichever engine planned it
// (UX-10). Any other character that ends a line becomes one space, so each
// line stays on its one line. Other spaces are kept as they are, since an
// identifier in the note can contain several in a row.
func StatementCallouts(catalogOnly bool, notes []string) []string {
	var lines []string
	if catalogOnly {
		lines = append(lines, glyph.Info+" "+CatalogOnlyLabel)
	}
	for _, note := range notes {
		for i, line := range noteLines(note) {
			prefix := CalloutDetailPrefix
			if i == 0 {
				prefix = glyph.Info + " "
			}
			lines = append(lines, prefix+line)
		}
	}
	return lines
}

// noteLines splits a note at each line feed into its heading and detail
// lines, leaving out blank ones.
func noteLines(note string) []string {
	var lines []string
	for line := range strings.SplitSeq(strings.ReplaceAll(note, "\r\n", "\n"), "\n") {
		line = noteLineBreaks.Replace(line)
		if strings.TrimSpace(line) == "" {
			continue
		}
		lines = append(lines, line)
	}
	return lines
}

// CalloutDetailPrefix starts a StatementCallouts line that details the
// heading above it: a markdown bullet.
const CalloutDetailPrefix = "- "

// ChangeStep is what the engine reported about one statement of a change:
// whether it proved the statement touches only the catalog
// (apitypes.LabelsCatalogOnly), and its notes about running it.
type ChangeStep struct {
	CatalogOnly bool
	Notes       []string
}

// ChangeCallouts returns the lines shown beneath a change that runs as one or
// more statements on one table, as StatementCallouts renders them for one
// statement. The change is labelled catalog-only only when every one of its
// statements is, since a change that scans or rewrites the table in any step
// costs what that step costs. Each note shows once, in the order its first
// statement reports it, so a fact several steps share reads as one fact about
// the change.
func ChangeCallouts(steps []ChangeStep) []string {
	catalogOnly := len(steps) > 0
	var notes []string
	seen := make(map[string]bool)
	for _, step := range steps {
		catalogOnly = catalogOnly && step.CatalogOnly
		for _, note := range step.Notes {
			if seen[note] {
				continue
			}
			seen[note] = true
			notes = append(notes, note)
		}
	}
	return StatementCallouts(catalogOnly, notes)
}

// SectionCallouts returns the lines shown beneath each change of one section
// of a plan, as ChangeCallouts words them, except that a rule a note states for
// the whole section (sectionWideNote) shows only beneath the first change that
// carries it, so a section of many such changes reads it once rather than once
// per change. The first change keeps it, so a section cut short for length
// still shows it. Every other note describes its own change, such as the scan
// a validation runs on its table, and stays beneath each change it is on.
func SectionCallouts(changes [][]ChangeStep) [][]string {
	callouts := make([][]string, len(changes))
	shown := make(map[string]bool)
	for i, steps := range changes {
		unshown := make([]ChangeStep, len(steps))
		for j, step := range steps {
			unshown[j] = ChangeStep{CatalogOnly: step.CatalogOnly}
			for _, note := range step.Notes {
				if shown[note] {
					continue
				}
				unshown[j].Notes = append(unshown[j].Notes, note)
			}
		}
		for _, step := range unshown {
			for _, note := range step.Notes {
				if sectionWideNote(note) {
					shown[note] = true
				}
			}
		}
		callouts[i] = ChangeCallouts(unshown)
	}
	return callouts
}

// sectionWideNote reports whether note states a rule that holds for the whole
// section rather than a fact about the change it is on: what a rollback of the
// apply keeps. Each surface calls SectionCallouts once per namespace section,
// so a plan with changes in two schemas states the rule once in each.
func sectionWideNote(note string) bool {
	return note == RollbackKeepsTypeNote || note == RollbackKeepsLabelNote
}
