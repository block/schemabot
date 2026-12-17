package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A statement two groups run is listed once, under every target that runs
// it, ahead of the statements fewer targets run. The same text with a
// different label reads differently, so it is a statement of its own.
func TestSectionStatementsListEachStatementOnceUnderItsTargets(t *testing.T) {
	statement := func(group int, members []string, ddl, label string) GroupStatement {
		return GroupStatement{Group: group, Namespace: "app", Statement: ddl, Label: label, Places: MemberPlaces(members, nil, "app")}
	}
	statements := []GroupStatement{
		statement(0, []string{"a", "b"}, "ALTER email", ""),
		statement(1, []string{"c"}, "ALTER email", ""),
		statement(1, []string{"c"}, "ALTER note", ""),
		statement(2, []string{"d"}, "ALTER email", StatementLabel(true, nil)),
	}
	sections := SectionStatements(statements, []string{"a", "b", "c", "d"})

	var got [][]string
	for _, s := range sections {
		row := s.Targets()
		for _, st := range s.Statements {
			row = append(row, st.Statement)
		}
		got = append(got, row)
	}
	assert.Equal(t, [][]string{{"a", "b", "c", "ALTER email"}, {"c", "ALTER note"}, {"d", "ALTER email"}}, got)
	assert.True(t, SectionsListFewerStatements(statements))
	assert.False(t, SectionsListFewerStatements(statements[2:]), "groups that share nothing keep their layout")
}
