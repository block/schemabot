package presentation

import (
	"cmp"
	"strings"
)

// LintFindingKey is what orders a merged lint finding in a list.
type LintFindingKey struct {
	Table   string
	Column  string
	Linter  string
	Message string
}

// CompareLintFindings orders merged lint findings by table, so a table's
// findings sit together, then by column, linter and message. A rollout merges
// its members' findings in whatever order they finished planning, so ordering
// on every field keeps the list the same each time the PR is planned. The PR
// comment and the CLI's rollout block both order findings with it.
func CompareLintFindings(a, b LintFindingKey) int {
	return cmp.Or(
		strings.Compare(a.Table, b.Table),
		strings.Compare(a.Column, b.Column),
		strings.Compare(a.Linter, b.Linter),
		strings.Compare(a.Message, b.Message),
	)
}
