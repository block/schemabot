package presentation

import (
	"maps"
	"slices"
	"strings"
)

// LintTieFacts is what FoldLintTies reads from one lint finding.
type LintTieFacts struct {
	Linter  string
	Table   string
	Column  string
	Context map[string]string
	// Namespace is the schema or keyspace the finding was raised in. A
	// linter compares tables only within one, so findings fold only with
	// findings from the same namespace.
	Namespace string
	// Scope names the targets that raised the finding. Findings fold only
	// with findings raised by the same targets, so a folded finding never
	// claims a table for a target that did not report it.
	Scope string
}

// LintTieValue is one value a tied column takes, with every table whose
// column takes it, sorted.
type LintTieValue struct {
	Value  string
	Tables []string
}

// lintTieRule names the context keys of a cross-table rule that reports one
// finding per table when the tables split evenly between two or more values:
// the value this table's column takes, and the list of values in use.
type lintTieRule struct {
	current     string
	conflicting string
}

// lintTieRules are the cross-table rules whose tie findings fold. Each is a
// rule of Spirit's type_pedantic linter, keyed by the rule name it puts in a
// finding's context. A finding of the rule's majority branch names an
// expected value instead of the conflicting list, so it never folds: it says
// what to change for its own table.
var lintTieRules = map[string]lintTieRule{
	"same_name_collation": {current: "current_collation", conflicting: "conflicting_collations"},
	"same_name":           {current: "current_type", conflicting: "conflicting_types"},
}

// FoldLintTies folds the findings of a cross-table tie into one finding per
// column. When the tables that share a column name split evenly between
// collations or types, the linter reports the column once per table, each
// with the same consequence and the same advice, so a schema with the column
// in many tables gets the same finding many times. The fold keeps the first
// finding of each tie in its place, drops the rest, and hands fold the
// values the column takes with the tables that take each. The tie's other
// findings never reach the result. A tie only one finding reports, and every other finding, passes through unchanged.
func FoldLintTies[T any](findings []T, facts func(T) LintTieFacts, fold func(T, []LintTieValue) T) []T {
	out := make([]T, 0, len(findings))
	type tie struct {
		at     int
		tables map[string][]string
		count  int
	}
	ties := make(map[string]*tie)
	var order []*tie
	for _, finding := range findings {
		f := facts(finding)
		key, value, ok := lintTieKey(f)
		if !ok {
			out = append(out, finding)
			continue
		}
		t, seen := ties[key]
		if !seen {
			t = &tie{at: len(out), tables: make(map[string][]string)}
			ties[key] = t
			order = append(order, t)
			out = append(out, finding)
		}
		t.count++
		if !slices.Contains(t.tables[value], f.Table) {
			t.tables[value] = append(t.tables[value], f.Table)
		}
	}
	for _, t := range order {
		if t.count < 2 {
			continue
		}
		values := make([]LintTieValue, 0, len(t.tables))
		for _, value := range slices.Sorted(maps.Keys(t.tables)) {
			values = append(values, LintTieValue{Value: value, Tables: slices.Sorted(slices.Values(t.tables[value]))})
		}
		out[t.at] = fold(out[t.at], values)
	}
	return out
}

// lintTieKey returns the key that a finding of a cross-table tie folds
// under, and the value its own table's column takes. It reports false for
// any finding that is not one: another linter or rule, a majority finding,
// or a finding missing the column or the facts it folds by.
func lintTieKey(f LintTieFacts) (key, value string, ok bool) {
	rule, known := lintTieRules[f.Context["rule"]]
	if !known || f.Column == "" || f.Table == "" {
		return "", "", false
	}
	value, conflicting := f.Context[rule.current], f.Context[rule.conflicting]
	if value == "" || conflicting == "" {
		return "", "", false
	}
	// The linter groups columns by name without regard to case, so the key
	// does too.
	return strings.Join([]string{f.Linter, f.Context["rule"], strings.ToLower(f.Column), conflicting, f.Namespace, f.Scope}, "\x00"), value, true
}

// LintTieSentence says which tables take each value of a folded tie, in plain
// English: "users and accounts use utf8mb4_bin; orders uses
// utf8mb4_general_ci". quote renders a table or value name the way its
// surface renders identifiers.
func LintTieSentence(values []LintTieValue, quote func(string) string) string {
	parts := make([]string, 0, len(values))
	for _, v := range values {
		names := make([]string, len(v.Tables))
		for i, table := range v.Tables {
			names[i] = quote(table)
		}
		verb := "use"
		if len(names) == 1 {
			verb = "uses"
		}
		parts = append(parts, englishList(names)+" "+verb+" "+quote(v.Value))
	}
	return strings.Join(parts, "; ")
}

// englishList joins names as a sentence lists them: "a", "a and b",
// "a, b and c".
func englishList(names []string) string {
	switch len(names) {
	case 0:
		return ""
	case 1:
		return names[0]
	default:
		return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
	}
}
