package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

type tieFinding struct {
	table, column, message string
	context                map[string]string
	targets                string
	values                 []LintTieValue
}

func collationTie(table, collation string) tieFinding {
	return tieFinding{
		table:   table,
		column:  "email",
		message: "Column \"email\" in table \"" + table + "\" uses collation \"" + collation + "\"; inconsistent across schema",
		context: map[string]string{
			"rule":                   "same_name_collation",
			"current_collation":      collation,
			"conflicting_collations": "utf8mb4_bin,utf8mb4_general_ci",
		},
	}
}

func foldTies(findings []tieFinding) []tieFinding {
	return FoldLintTies(findings,
		func(f tieFinding) LintTieFacts {
			return LintTieFacts{Linter: "type_pedantic", Table: f.table, Column: f.column, Context: f.context, Scope: f.targets}
		},
		func(f tieFinding, values []LintTieValue) tieFinding {
			f.values = values
			return f
		})
}

// A column whose tables split evenly between two collations is reported once
// per table, each finding with the same consequence and advice. The fold keeps
// the first of them in its place, naming every table with the collation its
// column uses, and leaves the findings around it alone.
func TestFoldLintTiesFoldsATieIntoItsFirstFinding(t *testing.T) {
	majority := tieFinding{table: "ledger", column: "note", message: "Column \"note\" uses collation \"utf8mb4_general_ci\" but 3 other tables use \"utf8mb4_0900_ai_ci\"",
		context: map[string]string{"rule": "same_name_collation", "current_collation": "utf8mb4_general_ci", "expected_collation": "utf8mb4_0900_ai_ci"}}
	index := tieFinding{table: "orders", message: "Table \"orders\" has no index on \"created_at\""}

	folded := foldTies([]tieFinding{
		collationTie("users", "utf8mb4_bin"),
		index,
		collationTie("orders", "utf8mb4_general_ci"),
		majority,
		collationTie("accounts", "utf8mb4_bin"),
		collationTie("events", "utf8mb4_general_ci"),
	})

	assert.Equal(t, []string{"users", "orders", "ledger"}, tables(folded), "the tie keeps its first finding's place")
	assert.Equal(t, []LintTieValue{
		{Value: "utf8mb4_bin", Tables: []string{"accounts", "users"}},
		{Value: "utf8mb4_general_ci", Tables: []string{"events", "orders"}},
	}, folded[0].values)
	assert.Empty(t, folded[1].values, "a finding of another rule passes through")
	assert.Empty(t, folded[2].values, "a majority finding says what to change for its own table, so it never folds")
}

// Findings fold only with findings raised by the same targets, so a folded
// finding never names a table for a target that did not report it, and a tie
// only one finding reports passes through unchanged.
func TestFoldLintTiesKeepsTargetsApart(t *testing.T) {
	eu := collationTie("users", "utf8mb4_bin")
	eu.targets = "eu"
	us := collationTie("orders", "utf8mb4_general_ci")
	us.targets = "us"

	folded := foldTies([]tieFinding{eu, us})

	assert.Equal(t, []string{"users", "orders"}, tables(folded))
	assert.Empty(t, folded[0].values)
	assert.Empty(t, folded[1].values)
}

// The sentence names the tables that use each value, in plain English.
func TestLintTieSentence(t *testing.T) {
	quote := func(name string) string { return "`" + name + "`" }
	assert.Equal(t, "`accounts`, `ledger` and `users` use `utf8mb4_bin`; `orders` uses `utf8mb4_general_ci`",
		LintTieSentence([]LintTieValue{
			{Value: "utf8mb4_bin", Tables: []string{"accounts", "ledger", "users"}},
			{Value: "utf8mb4_general_ci", Tables: []string{"orders"}},
		}, quote))
}

func tables(findings []tieFinding) []string {
	out := make([]string, len(findings))
	for i, f := range findings {
		out[i] = f.table
	}
	return out
}
