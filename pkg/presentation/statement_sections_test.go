package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A statement two groups run is listed once, under every target that runs
// it, ahead of the statements fewer targets run. The same text with a
// different label reads differently, so it is a statement of its own.
func TestSectionStatementsListEachStatementOnceUnderItsTargets(t *testing.T) {
	statements := []GroupStatement{
		statement(0, []string{"a", "b"}, "ALTER email", ""),
		statement(1, []string{"c"}, "ALTER email", ""),
		statement(1, []string{"c"}, "ALTER note", ""),
		statement(2, []string{"d"}, "ALTER email", StatementLabel(true, nil)),
	}
	assert.Equal(t, [][]string{{"a", "b", "c", "ALTER email"}, {"c", "ALTER note"}, {"d", "ALTER email"}}, sectionRows(t, statements))
	assert.True(t, SectionsListFewerStatements(statements))
	assert.False(t, SectionsListFewerStatements(statements[2:]), "groups that share nothing keep their layout")
}

// Every target reads its statements in the order its plan runs them. An
// index every target builds follows the column only one target adds first,
// even though the index runs on more targets, and two plans that run the
// same statements in opposite orders keep their groups.
func TestSectionStatementsKeepEachPlansOrder(t *testing.T) {
	statements := []GroupStatement{
		statement(0, []string{"a"}, "ADD COLUMN email", ""),
		statement(0, []string{"a"}, "ADD INDEX email", ""),
		statement(1, []string{"b"}, "ADD INDEX email", ""),
	}
	assert.Equal(t, [][]string{{"a", "ADD COLUMN email"}, {"a", "b", "ADD INDEX email"}}, sectionRows(t, statements))

	opposite := []GroupStatement{
		statement(0, []string{"a"}, "ALTER email", ""),
		statement(0, []string{"a"}, "ALTER note", ""),
		statement(1, []string{"b"}, "ALTER note", ""),
		statement(1, []string{"b"}, "ALTER email", ""),
	}
	_, ok := SectionStatements(opposite, []string{"a", "b"})
	assert.False(t, ok)
}

func statement(group int, members []string, ddl, label string) GroupStatement {
	return GroupStatement{Group: group, Namespace: "app", Statement: ddl, Label: label, Places: MemberPlaces(members, nil, "app")}
}

// sectionRows is each section's targets followed by its statements.
func sectionRows(t *testing.T, statements []GroupStatement) [][]string {
	targets := []string{"a", "b", "c", "d"}
	sections, ok := SectionStatements(statements, targets)
	require.True(t, ok, "the sections keep every plan's order")
	var rows [][]string
	for _, s := range sections {
		row := s.Targets()
		for _, st := range s.Statements {
			row = append(row, st.Statement)
		}
		rows = append(rows, row)
	}
	return rows
}
