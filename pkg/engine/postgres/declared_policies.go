package postgres

import (
	"strings"

	"github.com/jackc/pgx/v5"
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
}

func newDeclaredPolicies() *declaredPolicies {
	return &declaredPolicies{policies: map[string]bool{}, tables: map[string]bool{}}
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
)

// place reports where policy is changed.
func (p *declaredPolicies) place(policy string) policyPlace {
	if p == nil {
		return policyOutside
	}
	if p.policies[policy] {
		return policyDeclared
	}
	if i := strings.LastIndex(policy, " ON "); i >= 0 && p.tables[policy[i+len(" ON "):]] {
		return policyLeftOut
	}
	return policyOutside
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

// where names the policies among policies with where each is changed, one
// part per place, as nouns for a list of objects to change. Outside is the
// policies no schema file manages, for the caller to join with any other
// object changed outside SchemaBot. A policy is named whenever policies of
// another place are in the way too, so the operator can tell which policy is
// changed where.
func (p *declaredPolicies) where(policies []string) (inFiles []string, outside string) {
	declared, leftOut, other := p.in(policies, policyDeclared), p.in(policies, policyLeftOut), p.in(policies, policyOutside)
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
