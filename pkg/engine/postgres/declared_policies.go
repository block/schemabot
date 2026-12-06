package postgres

import (
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/block/schemabot/pkg/engine"
)

// declaredPolicies names the row security policies the plan's schema files
// manage, across every namespace, since a policy on one namespace's table can
// read another namespace's column through a subquery. A refusal uses it to
// say where each policy in the way of a change is changed.
//
// A row security file owns its table's complete policy set: it keeps the
// policies it declares and removes any other. So a policy is changed in a
// schema file when a file declares it, or when its table has a row security
// file in the plan, which drops it unless the file declares it. Any other
// policy was created outside SchemaBot and is changed there. A nil set
// manages none.
//
// Policies and tables are keyed the way pg-sprite's planner names a policy in
// the way of a change ("policy" ON "schema"."table"). The planner names a
// dependent policy only as rendered text; a structured schema, table and
// policy name on the decision retires matching on that rendering.
type declaredPolicies struct {
	// policies are the declared policies, keyed as the planner names them.
	policies map[string]bool
	// tables are the tables with a row security file in the plan, keyed as
	// the planner names a policy's table ("schema"."table").
	tables map[string]bool
	// droppable are the live tables of the planned namespaces that the plan
	// drops when no schema file declares them, keyed as tables are. A table
	// whose drop the plan blocks is not among them: the change cannot apply
	// that drop first.
	droppable map[string]bool
	// declaredTables are the tables the plan's schema files declare, keyed
	// as tables are.
	declaredTables map[string]bool
}

func newDeclaredPolicies() *declaredPolicies {
	return &declaredPolicies{policies: map[string]bool{}, tables: map[string]bool{}, droppable: map[string]bool{}, declaredTables: map[string]bool{}}
}

// liveTable records a live table of a planned namespace, which the plan
// drops when no schema file declares it unless the drop planner leaves it in
// place or blocks the drop. dropBlocked is whether undeclaredTableDrops would
// block that drop.
func (p *declaredPolicies) liveTable(namespace, table string, ignored engine.IgnoredTables, dropBlocked bool) {
	if undeclaredTableKept(table, ignored) == undeclaredTableDropped && !dropBlocked {
		p.droppable[pgx.Identifier{namespace, table}.Sanitize()] = true
	}
}

// declareTable records a table a schema file declares.
func (p *declaredPolicies) declareTable(namespace, table string) {
	p.declaredTables[pgx.Identifier{namespace, table}.Sanitize()] = true
}

// add records a row security file: its table and the policies it declares.
func (p *declaredPolicies) add(namespace, table string, policies []string) {
	tableKey := pgx.Identifier{namespace, table}.Sanitize()
	p.tables[tableKey] = true
	for _, policy := range policies {
		p.policies[pgx.Identifier{policy}.Sanitize()+" ON "+tableKey] = true
	}
}

// policyPlace is where a policy in the way of a change is changed.
type policyPlace int

const (
	// policyDeclared is a policy a schema file declares.
	policyDeclared policyPlace = iota
	// policyLeftOut is a policy on a table whose row security file leaves it
	// out, so the plan drops it unless the file declares it.
	policyLeftOut
	// policyOutside is a policy no schema file manages.
	policyOutside
	// policyTableDropped is a policy on a table of a planned namespace that
	// no schema file declares and that the drop planner does not leave in
	// place, so the plan drops the table and the policy with it.
	policyTableDropped
)

// place reports where policy is changed.
func (p *declaredPolicies) place(policy string) policyPlace {
	if p == nil {
		return policyOutside
	}
	if p.policies[policy] {
		return policyDeclared
	}
	table, ok := policyTable(policy)
	if !ok {
		return policyOutside
	}
	if p.tables[table] {
		return policyLeftOut
	}
	if p.dropsTable(table) {
		return policyTableDropped
	}
	return policyOutside
}

// dropsTable reports whether the plan drops table, keyed as the planner names
// a policy's table: the drop planner would drop it, nothing blocks that drop,
// and no schema file declares it. The wording follows the files rather than the plan, as for a
// policy a row security file leaves out.
func (p *declaredPolicies) dropsTable(table string) bool {
	return p.droppable[table] && !p.declaredTables[table]
}

// policyTable returns the table a policy is on, keyed as the planner names it
// in a policy "policy" ON "schema"."table". ok is false when the policy names
// no table.
func policyTable(policy string) (table string, ok bool) {
	i := strings.LastIndex(policy, " ON ")
	if i < 0 {
		return "", false
	}
	return policy[i+len(" ON "):], true
}

// tablesOf lists the distinct tables that hold policies, keyed as the planner
// names them, in the order the policies give them.
func tablesOf(policies []string) []string {
	var tables []string
	for _, policy := range policies {
		if table, ok := policyTable(policy); ok && !slices.Contains(tables, table) {
			tables = append(tables, table)
		}
	}
	return tables
}

// in lists the policies among policies changed at place, in the order the
// planner gave them.
func (p *declaredPolicies) in(policies []string, place policyPlace) []string {
	var names []string
	for _, policy := range policies {
		if p.place(policy) == place {
			names = append(names, policy)
		}
	}
	return names
}

// outside lists the policies among policies that no schema file changes, in
// the order the planner gave them: those no file manages, and those that go
// with a table the plan drops. A refusal that cannot apply that drop first
// sends the operator outside SchemaBot for both.
func (p *declaredPolicies) outside(policies []string) []string {
	var names []string
	for _, policy := range policies {
		if place := p.place(policy); place == policyOutside || place == policyTableDropped {
			names = append(names, policy)
		}
	}
	return names
}

// where names the policies among policies with where each is changed, one
// part per place, as nouns for a list of objects to change. Outside is the
// policies no schema file manages, for the caller to join with any other
// object changed outside SchemaBot. A policy is named whenever policies of
// another place are in the way too, so the operator can tell which policy is
// changed where.
func (p *declaredPolicies) where(policies []string) (inFiles []string, outside string) {
	declared, leftOut, other := p.in(policies, policyDeclared), p.in(policies, policyLeftOut), p.outside(policies)
	mixed := countNonEmpty(declared, leftOut, other) > 1
	noun := func(names []string) string {
		if mixed {
			return plural(len(names), "the policy ", "the policies ") + listing(names)
		}
		return plural(len(names), "the policy", "the policies")
	}
	if len(declared) > 0 {
		inFiles = append(inFiles, noun(declared)+plural(len(declared), " in the schema file that declares it", " in the schema files that declare them"))
	}
	if len(leftOut) > 0 {
		inFiles = append(inFiles, noun(leftOut)+plural(len(leftOut), " in its table's schema file", " in their tables' schema files"))
	}
	if len(other) > 0 {
		outside = noun(other)
	}
	return inFiles, outside
}

func countNonEmpty(lists ...[]string) int {
	n := 0
	for _, list := range lists {
		if len(list) > 0 {
			n++
		}
	}
	return n
}
