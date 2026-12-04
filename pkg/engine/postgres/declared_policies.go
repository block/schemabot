package postgres

import (
	"github.com/jackc/pgx/v5"
)

// declaredPolicies names the row security policies the namespace's schema
// files declare, each in the form pg-sprite's planner names a policy in the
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

// inSchemaFiles names the declared policies among policies with where each
// is changed, or "" when there are none.
func (p declaredPolicies) inSchemaFiles(policies []string) string {
	declared, _ := p.split(policies)
	if declared == 0 {
		return ""
	}
	return plural(declared, "the policy in the schema file that declares it", "the policies in the schema files that declare them")
}

// outside names the policies among policies that no schema file declares,
// or "" when there are none, as a noun for a list of objects changed
// outside SchemaBot.
func (p declaredPolicies) outside(policies []string) string {
	_, undeclared := p.split(policies)
	if undeclared == 0 {
		return ""
	}
	return plural(undeclared, "the policy", "the policies")
}
