package postgres

import (
	"github.com/jackc/pgx/v5"
)

// declaredPolicies names the row security policies the plan's schema files
// declare, across every namespace, since a policy on one namespace's table
// can read another namespace's column through a subquery, each in the form pg-sprite's planner names a policy in the
// way of a change ("policy" ON "schema"."table"), so a refusal tells the
// operator to change a declared policy in its schema file and any other
// policy outside SchemaBot. A nil set declares none.
//
// The planner names a dependent policy only as rendered text; a structured
// schema, table and policy name on the decision retires matching on that
// rendering.
type declaredPolicies map[string]bool

// add records the policies a row security file declares on its table.
func (p declaredPolicies) add(namespace, table string, policies []string) {
	for _, policy := range policies {
		p[pgx.Identifier{policy}.Sanitize()+" ON "+pgx.Identifier{namespace, table}.Sanitize()] = true
	}
}

// split counts the policies a schema file declares and the ones it does not.
func (p declaredPolicies) split(policies []string) (declared, undeclared int) {
	for _, policy := range policies {
		if p[policy] {
			declared++
		} else {
			undeclared++
		}
	}
	return declared, undeclared
}

// named lists the policies among policies that are declared, or the ones
// that are not, in the order the planner gave them.
func (p declaredPolicies) named(policies []string, declared bool) []string {
	var names []string
	for _, policy := range policies {
		if p[policy] == declared {
			names = append(names, policy)
		}
	}
	return names
}

// inSchemaFiles names the declared policies among policies with where each
// is changed, or "" when there are none. When undeclared policies are in the
// way too, it names each declared one, so the operator can tell which policy
// is changed where.
func (p declaredPolicies) inSchemaFiles(policies []string) string {
	declared, undeclared := p.split(policies)
	if declared == 0 {
		return ""
	}
	if undeclared == 0 {
		return plural(declared, "the policy in the schema file that declares it", "the policies in the schema files that declare them")
	}
	names := listing(p.named(policies, true))
	return plural(declared, "the policy "+names+" in the schema file that declares it", "the policies "+names+" in the schema files that declare them")
}

// outside names the policies among policies that no schema file declares,
// or "" when there are none, as a noun for a list of objects changed
// outside SchemaBot. When declared policies are in the way too, it names
// each undeclared one.
func (p declaredPolicies) outside(policies []string) string {
	declared, undeclared := p.split(policies)
	if undeclared == 0 {
		return ""
	}
	if declared == 0 {
		return plural(undeclared, "the policy", "the policies")
	}
	names := listing(p.named(policies, false))
	return plural(undeclared, "the policy "+names, "the policies "+names)
}
