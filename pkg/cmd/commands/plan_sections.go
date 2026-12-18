package commands

import (
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
)

// rolloutSection is one section of a rollout's plans: the statements that
// run in exactly the same members and schemas, as a plan of their own.
type rolloutSection struct {
	// members names the section's members, each beside its schemas when
	// they are not the same on every member.
	members []string
	plan    *apitypes.PlanResponse
	work    planWork
	// on names, by statement, the members whose own plan runs it directly or
	// flags it as unsafe, where that is only some of the section's members.
	on disclosureTargets
}

// disclosureTargets names the members a direct-execution or unsafe-change
// notice holds for, by the statement's DDL, where that is only some of a
// section's members. The PR comment names them the same way.
type disclosureTargets struct {
	noun           presentation.Noun
	total          int
	direct, unsafe map[string][]string
}

// name appends to each change's table the members it holds for, when on
// names them.
func (d disclosureTargets) name(changes []templates.UnsafeChange, on map[string][]string) []templates.UnsafeChange {
	for i, c := range changes {
		if members, ok := on[c.DDL]; ok {
			changes[i].Table = c.Table + " on " + presentation.NamespacesPhrase(d.noun, members, d.total, func(m string) string { return m })
		}
	}
	return changes
}

// rolloutStatementSections splits a rollout's plans into sections of
// statements that run in the same places (presentation.SectionStatements, as
// the PR comment splits them), and reports whether the output lists them in
// place of the groups: when the sections list fewer statements than the
// groups would. Grouping is for the reader only. Apply and consent read the
// groups' plans themselves.
//
// A rollout with a plan the sections cannot carry whole keeps its groups: one
// that the engine refuses part of, which is disclosed per group, one of a
// sharded keyspace or a VSchema change, which are listed per keyspace, and one
// no section order lists in the order each member runs it.
func rolloutStatementSections(noun presentation.Noun, rollout *apitypes.PlanRolloutResponse, plans []*apitypes.PlanResponse, work []planWork) ([]rolloutSection, bool) {
	var statements []presentation.GroupStatement
	var order []string
	for gi, g := range rollout.Groups {
		order = append(order, g.Members...)
		if work[gi].empty() {
			continue
		}
		if !planSectionable(plans[gi], work[gi]) {
			return nil, false
		}
		for _, tbl := range plans[gi].RenderedTables() {
			statements = append(statements, presentation.GroupStatement{
				Group:     gi,
				Namespace: tbl.Namespace,
				Statement: tbl.DDL,
				Label:     presentation.StatementLabel(tbl.LabeledCatalogOnly(), tbl.Notes),
				Places:    presentation.MemberPlaces(g.Members, g.MemberNamespaces, tbl.Namespace),
			})
		}
	}
	if !presentation.SectionsListFewerStatements(statements) || copiesDiscloseDifferently(plans, statements) {
		return nil, false
	}
	split, ok := presentation.SectionStatements(statements, order)
	if !ok {
		return nil, false
	}
	var sections []rolloutSection
	for _, s := range split {
		if listsOneStatementUnderTwoLabels(s) {
			return nil, false
		}
		sec := newRolloutSection(plans, s)
		sec.on = sectionDisclosureTargets(noun, rollout, plans, s)
		sections = append(sections, sec)
	}
	return sections, true
}

// listsOneStatementUnderTwoLabels reports whether a section lists the same
// DDL twice, under different labels. A section's notices name their targets
// by DDL alone, so such a section keeps the groups rather than let one copy's
// targets stand for the other's. Copies with different labels run in
// different places, so they land in different sections.
func listsOneStatementUnderTwoLabels(s presentation.StatementSection) bool {
	seen := make(map[string]bool, len(s.Statements))
	for _, st := range s.Statements {
		if seen[st.Statement] {
			return true
		}
		seen[st.Statement] = true
	}
	return false
}

// planSectionable reports whether a group's plan is statements a section can
// list on their own.
func planSectionable(plan *apitypes.PlanResponse, w planWork) bool {
	return len(plan.Shards) == 0 && len(w.vschemaChanges) == 0 && len(w.finalize) == 0 &&
		w.refused == 0 && len(w.withoutStatement) == 0 && !disclosesInSomeNamespaces(plan)
}

// copiesDiscloseDifferently reports whether two groups' copies of one
// statement both carry a notice but not the same one: one runs directly and
// the other is unsafe, or they give different reasons. A section shows one
// copy's notices under every target that carries one, so it would drop the
// other's or state it with the wrong reason.
func copiesDiscloseDifferently(plans []*apitypes.PlanResponse, statements []presentation.GroupStatement) bool {
	notices := make(map[string]string)
	for _, st := range statements {
		notice := copyNotice(plans[st.Group], st)
		if notice == "" {
			continue
		}
		key := st.Statement + "\x00" + st.Label
		if seen, ok := notices[key]; ok && seen != notice {
			return true
		}
		notices[key] = notice
	}
	return false
}

// copyNotice is what a group's copy of a statement discloses in the namespace
// it runs in: whether it runs directly and why, and whether it is unsafe and
// why. Empty when it discloses nothing.
func copyNotice(plan *apitypes.PlanResponse, st presentation.GroupStatement) string {
	for _, tbl := range plan.RenderedTables() {
		if tbl.Namespace != st.Namespace || tbl.DDL != st.Statement {
			continue
		}
		var notice []string
		if tbl.DirectExecution() {
			notice = append(notice, "direct: "+tbl.ModeReason)
		}
		if uc, ok := tbl.DisclosedUnsafeChange(); ok {
			notice = append(notice, "unsafe: "+uc.Reason)
		}
		return strings.Join(notice, "\x00")
	}
	return ""
}

// disclosesInSomeNamespaces reports whether the plan runs a statement in
// several namespaces but runs it directly, or flags it unsafe, in only some
// of them. A section lists the statement once, so its notice would read as
// holding in every namespace, as the PR comment's sections would.
func disclosesInSomeNamespaces(plan *apitypes.PlanResponse) bool {
	type verdict struct{ direct, unsafe bool }
	seen := make(map[string]verdict)
	for _, tbl := range plan.RenderedTables() {
		key := tbl.DDL + "\x00" + presentation.StatementLabel(tbl.LabeledCatalogOnly(), tbl.Notes)
		_, unsafe := tbl.DisclosedUnsafeChange()
		v := verdict{direct: tbl.DirectExecution(), unsafe: unsafe}
		if prev, ok := seen[key]; ok && prev != v {
			return true
		}
		seen[key] = v
	}
	return false
}

// newRolloutSection builds the section's plan from the table changes of the
// groups its statements were read from. A section every member runs in the
// same schemas names them as a group's plan does. Otherwise the heading names
// each member's, and the plan reads as one of the schema named for its
// database, with no schema header.
func newRolloutSection(plans []*apitypes.PlanResponse, s presentation.StatementSection) rolloutSection {
	first := plans[s.Statements[0].Group]
	plan := &apitypes.PlanResponse{
		PlanID:       first.PlanID,
		Database:     first.Database,
		DatabaseType: first.DatabaseType,
		Environment:  first.Environment,
		Engine:       first.Engine,
	}
	sec := rolloutSection{members: s.Targets(), plan: plan}
	namespaces := s.NamespacesOf(sec.members[0])
	if !s.SameNamespacesOnEveryTarget() {
		namespaces = []string{s.Places[0].Namespace}
		plan.Database = namespaces[0]
		sec.members = membersBesideSchemas(s)
	}
	for _, ns := range namespaces {
		change := &apitypes.SchemaChangeResponse{Namespace: ns}
		for _, st := range s.Statements {
			tc := *sourceTableChange(plans, st)
			tc.Namespace = ns
			change.TableChanges = append(change.TableChanges, &tc)
		}
		plan.Changes = append(plan.Changes, change)
	}
	sec.work = collectPlanWork(plan)
	return sec
}

// membersBesideSchemas is the section's members, each beside the schemas it
// runs the section in.
func membersBesideSchemas(s presentation.StatementSection) []string {
	members := s.Targets()
	for i, member := range members {
		members[i] = member + " (" + strings.Join(s.NamespacesOf(member), ", ") + ")"
	}
	return members
}

// sectionDisclosureTargets names, for each statement in the section, the
// members whose own copy of it runs directly or is unsafe, when that is only
// some of the section's members. A statement's copies all sit in its one
// section, so the section's members are every member that runs it.
func sectionDisclosureTargets(noun presentation.Noun, rollout *apitypes.PlanRolloutResponse, plans []*apitypes.PlanResponse, s presentation.StatementSection) disclosureTargets {
	targets := s.Targets()
	d := disclosureTargets{noun: noun, total: len(targets), direct: map[string][]string{}, unsafe: map[string][]string{}}
	for _, st := range s.Statements {
		direct, unsafe := disclosingMembers(rollout, plans, st)
		noteSomeTargets(d.direct, st.Statement, direct, targets)
		noteSomeTargets(d.unsafe, st.Statement, unsafe, targets)
	}
	return d
}

// disclosingMembers is the members whose own copy of statement runs
// directly, and those whose copy is unsafe.
func disclosingMembers(rollout *apitypes.PlanRolloutResponse, plans []*apitypes.PlanResponse, st presentation.GroupStatement) (direct, unsafe []string) {
	for gi, plan := range plans {
		tbl := statementCopy(plan, st)
		if tbl == nil {
			continue
		}
		if tbl.DirectExecution() {
			direct = append(direct, rollout.Groups[gi].Members...)
		}
		if _, ok := tbl.DisclosedUnsafeChange(); ok {
			unsafe = append(unsafe, rollout.Groups[gi].Members...)
		}
	}
	return direct, unsafe
}

// noteSomeTargets records under ddl the members a notice holds for, in the
// section's order, when that is some but not all of its targets. A notice
// for every target names none, and one for no target is not written.
func noteSomeTargets(on map[string][]string, ddl string, members, targets []string) {
	if len(members) == 0 || len(members) >= len(targets) {
		return
	}
	slices.SortStableFunc(members, func(a, b string) int {
		return slices.Index(targets, a) - slices.Index(targets, b)
	})
	on[ddl] = slices.Compact(members)
}

// statementCopy is plan's copy of statement, or nil when plan does not run it.
func statementCopy(plan *apitypes.PlanResponse, st presentation.GroupStatement) *apitypes.TableChangeResponse {
	for _, tbl := range plan.RenderedTables() {
		if tbl.DDL == st.Statement && presentation.StatementLabel(tbl.LabeledCatalogOnly(), tbl.Notes) == st.Label {
			return tbl
		}
	}
	return nil
}

// sourceTableChange is the table change a section lists for statement. Every
// copy of a statement sits in the one section, so this is the first copy any
// group carries that runs directly or is unsafe, which keeps a disclosure one
// group's plan makes from being lost to another's copy, and the statement's
// own copy otherwise.
func sourceTableChange(plans []*apitypes.PlanResponse, st presentation.GroupStatement) *apitypes.TableChangeResponse {
	for _, plan := range plans {
		tbl := statementCopy(plan, st)
		if tbl == nil {
			continue
		}
		if _, unsafe := tbl.DisclosedUnsafeChange(); tbl.DirectExecution() || unsafe {
			return tbl
		}
	}
	return statementCopy(plans[st.Group], st)
}
