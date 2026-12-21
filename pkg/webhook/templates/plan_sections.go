package templates

import (
	"maps"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/presentation"
)

// targetSection is one section of a rollout's target plans: statements that
// run on exactly the same targets and schemas, listed once for all of them.
type targetSection struct {
	targets []string
	// schemas names, parallel to targets, the schemas each target runs the
	// section in, set when they are not the same on every target. The
	// section's changes then carry no schema label.
	schemas [][]string
	changes []KeyspaceChangeData
	// planID is the stored plan that holds the section's DDL.
	planID string
	// statements are the section's statements, for matching the disclosures
	// that belong to them.
	statements []string
	direct     []DirectChangeData
	unsafe     []UnsafeChangeData
}

// targetStatementSections splits the rollout's target plans into sections of
// statements that run in the same places (presentation.SectionStatements),
// and reports whether the comment renders them in place of the plans: when
// the sections list fewer statements than the plans would. Grouping is for
// the reader only. Apply, consent, and the plan summary read the plans
// themselves.
//
// A plan the sections cannot carry whole keeps the plans as they are: one
// with changes the engine refuses, or a direct change on a table no single
// section lists a statement for, which are disclosed per target, one of a
// sharded keyspace or a VSchema change, which are listed per keyspace, and one
// no section order lists in the order each target runs it. So does a plan
// whose destructive changes undo another pull request's work: its warning
// names that pull request and what to do before applying, and only the
// primary target's group says so.
func targetStatementSections(data PlanCommentData, plans []DeploymentPlanGroup) ([]targetSection, bool) {
	if len(data.AttributedChanges) > 0 {
		return nil, false
	}
	statements, ok := groupStatements(data, plans)
	if !ok || !presentation.SectionsListFewerStatements(statements) {
		return nil, false
	}
	split, ok := presentation.SectionStatements(statements, driftMemberNames(data.DeploymentDrift.Deployments))
	if !ok {
		return nil, false
	}
	var sections []targetSection
	for _, s := range split {
		sections = append(sections, newTargetSection(data, plans, s))
	}
	if !placeDirectChanges(data, plans, sections) {
		return nil, false
	}
	return sections, true
}

// groupStatements is every statement the groups' plans list, and whether
// sections can carry them all: a plan with changes the engine refuses, or one
// whose keyspace is listed per shard or per VSchema, cannot be split.
func groupStatements(data PlanCommentData, plans []DeploymentPlanGroup) ([]presentation.GroupStatement, bool) {
	var statements []presentation.GroupStatement
	for gi, g := range plans {
		if !g.showsPlan() {
			continue
		}
		if len(g.Members) == 0 {
			// A section names the targets that run it, so a group with none
			// keeps the comment in its per-group layout.
			return nil, false
		}
		if len(g.BlockedChanges) > 0 {
			return nil, false
		}
		for _, ks := range targetPlanChanges(g, data) {
			if !keyspaceSectionable(ks) {
				return nil, false
			}
			statements = append(statements, groupKeyspaceStatements(gi, g, ks)...)
		}
	}
	return statements, true
}

// groupKeyspaceStatements is the statements a group's plan runs in one keyspace,
// each with every place it runs.
func groupKeyspaceStatements(gi int, g DeploymentPlanGroup, ks KeyspaceChangeData) []presentation.GroupStatement {
	places := presentation.MemberPlaces(g.Members, g.MemberNamespaces, ks.Keyspace)
	statements := make([]presentation.GroupStatement, len(ks.Statements))
	for i, stmt := range ks.Statements {
		statements[i] = presentation.GroupStatement{
			Group:     gi,
			Namespace: ks.Keyspace,
			Statement: stmt,
			Label:     presentation.StatementLabel(ks.CatalogOnly[stmt], ks.Notes[stmt]),
			Places:    places,
		}
	}
	return statements
}

// placeDirectChanges moves each group's direct changes into the section that
// lists a statement on the change's table, naming the targets that run it
// directly when fewer than all of the section's do. It reports false when a
// direct change has no such section, so the comment keeps the plans and
// never leaves a direct statement unsaid.
func placeDirectChanges(data PlanCommentData, plans []DeploymentPlanGroup, sections []targetSection) bool {
	carriers := newSectionCarriers(len(sections))
	for _, g := range plans {
		if !g.showsPlan() {
			continue
		}
		if !placeGroupDirectChanges(data, g, sections, carriers) {
			return false
		}
	}
	for si, sec := range sections {
		sec.nameDirectTargets(carriers[si])
	}
	return true
}

// nameDirectTargets names, on each direct change in the section, the targets
// that run it directly when fewer than all of the section's do.
func (sec targetSection) nameDirectTargets(carriers carrierTargets) {
	for di, dc := range sec.direct {
		sec.direct[di].Targets, sec.direct[di].TotalTargets = carriers.coverage(directKey(dc), sec.targets)
	}
}

// nameUnsafeTargets names, on each unsafe finding in the section, the
// targets that carry it when fewer than all of the section's do.
func (sec targetSection) nameUnsafeTargets(carriers carrierTargets) {
	for ui, uc := range sec.unsafe {
		sec.unsafe[ui].Targets, sec.unsafe[ui].TotalTargets = carriers.coverage(placedUnsafeKey(uc), sec.targets)
	}
}

// placeGroupDirectChanges moves one group's direct changes into their
// sections, and reports false when one has no section, when more than one
// section lists its statement, or when its section would drop the schema that
// tells the reader which table blocks writes.
func placeGroupDirectChanges(data PlanCommentData, g DeploymentPlanGroup, sections []targetSection, carriers []carrierTargets) bool {
	for _, dc := range g.DirectChanges {
		si, ok := onlySection(sections, func(s targetSection) bool {
			return s.runsOn(targetsOrMembers(dc.Targets, g.Members)) &&
				slices.ContainsFunc(s.statements, func(stmt string) bool { return groupPlansOn(data, g, dc, stmt) })
		})
		if !ok || (dc.Namespace != "" && sections[si].dropsSchemaOfSeveral()) {
			return false
		}
		placed := sections[si].placedDirectChange(dc)
		if carriers[si].add(directKey(placed), dc.Targets, g.Members) {
			sections[si].direct = append(sections[si].direct, placed)
		}
	}
	return true
}

// onlySection is the index of the one section that matches, and false when
// none or several do: a change read from one group's plan belongs under that
// group when it cannot be told which section lists it. Identical SQL can sit
// in two sections when the targets that run it label it differently, so a
// match also needs the section to run on a target that carries the change.
func onlySection(sections []targetSection, matches func(targetSection) bool) (int, bool) {
	found := -1
	for si, s := range sections {
		if !matches(s) {
			continue
		}
		if found >= 0 {
			return -1, false
		}
		found = si
	}
	return found, found >= 0
}

// dropsSchemaOfSeveral reports whether the section names its schemas only in
// its heading while some target runs it in more than one: a line about one
// schema's table would then lose the schema and read as though it held in
// all of them.
func (sec targetSection) dropsSchemaOfSeveral() bool {
	return slices.ContainsFunc(sec.schemas, func(schemas []string) bool { return len(schemas) > 1 })
}

// placedDirectChange is a group's direct change as the section lists it: with
// the targets that run it still to name, and, when the section's table names
// each target's schemas, naming the table alone rather than the schema of the
// group member it was read from.
func (sec targetSection) placedDirectChange(dc DirectChangeData) DirectChangeData {
	dc.Targets, dc.TotalTargets = nil, 0
	if sec.schemas != nil {
		dc.Table, dc.Namespace = unqualifiedTable(dc.Namespace, dc.Table), ""
	}
	return dc
}

// placedUnsafeChange is a group's unsafe finding as the section lists it:
// with the targets that carry it still to name, and, when the section's table
// names each target's schemas, holding in every one of them rather than only
// in the schema of the group member it was raised on.
func (sec targetSection) placedUnsafeChange(uc UnsafeChangeData) UnsafeChangeData {
	uc.Targets, uc.TotalTargets = nil, 0
	if sec.schemas != nil {
		uc.Namespace, uc.Namespaces, uc.TotalNamespaces = "", nil, 0
	}
	return uc
}

// directKey identifies a direct change placed in a section.
func directKey(dc DirectChangeData) string {
	return dc.Namespace + "\x00" + dc.Table + "\x00" + dc.Reason
}

// groupPlansOn reports whether a group's plan runs stmt on the direct
// change's table, in the change's namespace when it names one.
func groupPlansOn(data PlanCommentData, g DeploymentPlanGroup, dc DirectChangeData, stmt string) bool {
	for _, ks := range targetPlanChanges(g, data) {
		if dc.Namespace != "" && ks.Keyspace != dc.Namespace {
			continue
		}
		if slices.Contains(ks.Statements, stmt) && ks.Tables[stmt] == unqualifiedTable(ks.Keyspace, dc.Table) {
			return true
		}
	}
	return false
}

// unqualifiedTable is table without the namespace qualifier a change read
// from a plan of several namespaces carries.
func unqualifiedTable(namespace, table string) string {
	if namespace == "" {
		return table
	}
	return strings.TrimPrefix(table, namespace+".")
}

// carrierTargets records, per finding placed in a section, the targets that
// carry it.
type carrierTargets map[string][]string

// newSectionCarriers is a carrierTargets for each of n sections.
func newSectionCarriers(n int) []carrierTargets {
	carriers := make([]carrierTargets, n)
	for i := range carriers {
		carriers[i] = make(carrierTargets)
	}
	return carriers
}

// add records the targets carrying key, where none named means every member
// of the group, and reports whether key is new.
func (c carrierTargets) add(key string, targets, members []string) bool {
	_, seen := c[key]
	for _, target := range targetsOrMembers(targets, members) {
		if !slices.Contains(c[key], target) {
			c[key] = append(c[key], target)
		}
	}
	return !seen
}

// targetsOrMembers is the targets a change names, where none named means
// every member of its group.
func targetsOrMembers(targets, members []string) []string {
	if len(targets) == 0 {
		return members
	}
	return targets
}

// runsOn reports whether the section runs on any of targets.
func (sec targetSection) runsOn(targets []string) bool {
	return slices.ContainsFunc(targets, func(target string) bool { return slices.Contains(sec.targets, target) })
}

// coverage is the targets carrying key in the section's order, and how many
// targets the section has, when fewer than all of them carry it. A finding on
// every target of the section names none.
func (c carrierTargets) coverage(key string, targets []string) ([]string, int) {
	on := c[key]
	if !slices.ContainsFunc(targets, func(target string) bool { return !slices.Contains(on, target) }) {
		return nil, 0
	}
	ordered := slices.Clone(on)
	slices.SortStableFunc(ordered, func(a, b string) int {
		return slices.Index(targets, a) - slices.Index(targets, b)
	})
	return ordered, len(targets)
}

// keyspaceSectionable reports whether a keyspace's changes are statements a
// section can list on their own.
func keyspaceSectionable(ks KeyspaceChangeData) bool {
	if len(ks.Shards) > 0 {
		// A sharded keyspace lists its statements per shard group.
		return false
	}
	if ks.VSchemaChanged || ks.Finalize {
		// A VSchema diff and a finalize belong to their keyspace's listing.
		return false
	}
	return !slices.Contains(slices.Collect(maps.Values(ks.Refused)), true)
}

// newTargetSection builds the section's changes from the plans its
// statements were read from.
func newTargetSection(data PlanCommentData, plans []DeploymentPlanGroup, s presentation.StatementSection) targetSection {
	sec := targetSection{
		targets: s.Targets(),
		planID:  targetPlanID(plans[s.Statements[0].Group], data),
	}
	for _, st := range s.Statements {
		sec.statements = append(sec.statements, st.Statement)
	}
	// A section every target runs in the same schemas names those schemas
	// on its DDL, as a target's own plan does. Otherwise the heading names
	// each target's, and the DDL names none.
	namespaces := []string{s.Places[0].Namespace}
	if s.SameNamespacesOnEveryTarget() {
		namespaces = s.NamespacesOf(sec.targets[0])
	} else {
		for _, target := range sec.targets {
			sec.schemas = append(sec.schemas, s.NamespacesOf(target))
		}
	}
	for _, ns := range namespaces {
		sec.changes = append(sec.changes, sectionKeyspace(data, plans, s, ns))
	}
	return sec
}

// sectionKeyspace is the section's statements in namespace, each with what
// the plan it was read from says about it.
func sectionKeyspace(data PlanCommentData, plans []DeploymentPlanGroup, s presentation.StatementSection, ns string) KeyspaceChangeData {
	ks := KeyspaceChangeData{
		Keyspace:    ns,
		CatalogOnly: make(map[string]bool),
		Notes:       make(map[string][]string),
		Tables:      make(map[string]string),
	}
	for _, st := range s.Statements {
		src := sourceKeyspace(data, plans[st.Group], st.Namespace)
		ks.Statements = append(ks.Statements, st.Statement)
		ks.CatalogOnly[st.Statement] = src.CatalogOnly[st.Statement]
		ks.Notes[st.Statement] = src.Notes[st.Statement]
		ks.Tables[st.Statement] = src.Tables[st.Statement]
	}
	return ks
}

// sourceKeyspace is the keyspace a group's rendered plan names namespace in.
func sourceKeyspace(data PlanCommentData, g DeploymentPlanGroup, namespace string) KeyspaceChangeData {
	for _, ks := range targetPlanChanges(g, data) {
		if ks.Keyspace == namespace {
			return ks
		}
	}
	return KeyspaceChangeData{}
}

// groupUnsafeChanges is every unsafe finding the comment names under a
// group: for the primary's group, the primary plan's findings and those its
// other targets carry beyond them, as writePrimaryPlanUnsafeWarning names
// them. A finding that names no targets holds on every target of the group.
func groupUnsafeChanges(data PlanCommentData, g DeploymentPlanGroup) []UnsafeChangeData {
	if !g.Primary {
		return g.UnsafeChanges
	}
	var unsafe []UnsafeChangeData
	if data.HasUnsafeChanges {
		for _, uc := range data.UnsafeChanges {
			unsafe = append(unsafe, g.primaryFindingScope(uc))
		}
	}
	return append(unsafe, g.unsafeBeyondPrimaryPlan()...)
}

// primaryFindingScope is a finding of the primary plan named with the targets
// of the primary's group that carry it, as the group's own verdicts say. The
// primary plan is read from the primary target alone, so a finding the
// group's verdicts do not list holds on the primary target only.
func (g DeploymentPlanGroup) primaryFindingScope(uc UnsafeChangeData) UnsafeChangeData {
	if len(g.Members) == 0 {
		return uc
	}
	targets := g.Members[:1]
	if i := slices.IndexFunc(g.UnsafeChanges, func(c UnsafeChangeData) bool { return unsafeKey(c) == unsafeKey(uc) }); i >= 0 {
		targets = g.UnsafeChanges[i].Targets
	}
	if len(targets) > 0 && len(targets) < len(g.Members) {
		uc.Targets, uc.TotalTargets = slices.Clone(targets), len(g.Members)
	}
	return uc
}

// unsafeKey identifies an unsafe finding by what it is about, whatever
// schemas it holds in.
func unsafeKey(uc UnsafeChangeData) string {
	return uc.Table + "\x00" + uc.Reason + "\x00" + uc.DDL
}

// placedUnsafeKey identifies an unsafe finding as a section lists it, schemas
// included, so groups whose findings hold in different schemas each keep
// their own line.
func placedUnsafeKey(uc UnsafeChangeData) string {
	namespaces := strings.Join(slices.Sorted(slices.Values(uc.Namespaces)), ",")
	return unsafeKey(uc) + "\x00" + uc.Namespace + "\x00" + namespaces
}

// placeUnsafeChanges moves each group's unsafe findings into the section that
// lists the statement they are about, naming the targets that carry them
// when fewer than all of the section's do, so a finding reads once under its
// DDL however many groups carry it. It returns, per group, the findings no
// section lists a statement for, which stay with their group.
func placeUnsafeChanges(data PlanCommentData, plans []DeploymentPlanGroup, sections []targetSection) [][]UnsafeChangeData {
	leftover := make([][]UnsafeChangeData, len(plans))
	carriers := newSectionCarriers(len(sections))
	for gi, g := range plans {
		if !g.showsPlan() {
			continue
		}
		leftover[gi] = placeGroupUnsafeChanges(groupUnsafeChanges(data, g), g.Members, sections, carriers)
	}
	for si, sec := range sections {
		sec.nameUnsafeTargets(carriers[si])
	}
	return leftover
}

// placeGroupUnsafeChanges moves one group's unsafe findings into the sections
// that list their statements, and returns those it leaves with the group: a
// finding no single section lists, and one about only some of the schemas a
// section names in its heading alone.
func placeGroupUnsafeChanges(unsafe []UnsafeChangeData, members []string, sections []targetSection, carriers []carrierTargets) []UnsafeChangeData {
	var leftover []UnsafeChangeData
	for _, uc := range unsafe {
		si, ok := onlySection(sections, func(s targetSection) bool {
			return uc.DDL != "" && s.runsOn(targetsOrMembers(uc.Targets, members)) && slices.Contains(s.statements, uc.DDL)
		})
		if !ok || (namesSomeNamespaces(uc) && sections[si].dropsSchemaOfSeveral()) {
			leftover = append(leftover, uc)
			continue
		}
		placed := sections[si].placedUnsafeChange(uc)
		if carriers[si].add(placedUnsafeKey(placed), uc.Targets, members) {
			sections[si].unsafe = append(sections[si].unsafe, placed)
		}
	}
	return leftover
}

// namesSomeNamespaces reports whether a finding holds in only some of the
// namespaces its plan changes.
func namesSomeNamespaces(uc UnsafeChangeData) bool {
	if len(uc.Namespaces) > 0 {
		return len(uc.Namespaces) < uc.TotalNamespaces
	}
	return uc.Namespace != "" && uc.TotalNamespaces > 1
}

// writeTargetStatementSections renders the rollout's target plans as
// sections: each statement once, under a heading naming every target and
// schema it runs in, with the unsafe findings about its statements. What a
// group discloses beyond its statements, such as the copies applying
// discards, follows the sections under a heading naming the group's targets.
func (w targetPlanWriter) writeTargetStatementSections(plans []DeploymentPlanGroup, sections []targetSection) {
	leftover := placeUnsafeChanges(w.data, plans, sections)
	for _, sec := range sections {
		w.writeTargetSection(sec)
	}
	for gi, g := range plans {
		w.writeGroupBeyondSections(g, leftover[gi])
	}
}

// targetPlanWriter writes the target plans into the comment: the comment's
// data, the heading level of a target group, whether its namespaces are bold
// labels rather than headings, the DDL budget they share, and whether a
// group's DDL collapses.
type targetPlanWriter struct {
	sb                    *strings.Builder
	data                  PlanCommentData
	level                 string
	namespaceLabelsInline bool
	budget                *ddlBlockBudget
	collapse              bool
}

// writeTargetSection writes one section: its heading, its DDL, and the
// direct changes and unsafe findings about its statements.
func (w targetPlanWriter) writeTargetSection(sec targetSection) {
	sb, data := w.sb, w.data
	writeTargetGroupHeading(sb, w.level, sec.targets, sec.schemas, changingTargetCount(data.DeploymentDrift))
	group := data
	group.namespaceLabelsInline = w.namespaceLabelsInline
	group.namespacePerTarget = sec.schemas != nil
	group.Changes = sec.changes
	group.PlanID = sec.planID
	statements, vschema := countChanges(group.Changes)
	restore := w.budget.forTargetGroup(sec.targets)
	if w.collapse && statements+vschema > 1 {
		writeCollapsibleKeyspaceChanges(sb, group, statements, w.budget)
	} else {
		writeKeyspaceChanges(sb, group, w.budget)
	}
	restore()
	if len(sec.direct) > 0 {
		writeDirectChanges(sb, sec.direct, data.DatabaseType, data.IsMySQL, data.directNotesDeferCutover())
	}
	if len(sec.unsafe) > 0 && data.disclosesUnsafeChanges() {
		writeUnsafeWarning(sb, sec.unsafe, nil, data.DatabaseType, data.IsMySQL, !data.applyInstructionCarriesDropSteps())
	}
}

// writeGroupBeyondSections writes what a group discloses beyond its
// sections, under a heading naming its targets: unsafe findings about no
// listed statement, the copies already on the primary target, and the copies
// applying discards.
func (w targetPlanWriter) writeGroupBeyondSections(g DeploymentPlanGroup, unsafe []UnsafeChangeData) {
	sb, data := w.sb, w.data
	if !g.showsPlan() {
		if g.Primary {
			writePrimaryTargetDisclosures(sb, data, g)
		}
		return
	}
	if !groupDisclosesBeyondSections(data, g, unsafe) {
		return
	}
	writeTargetGroupHeading(sb, w.level, g.Members, nil, changingTargetCount(data.DeploymentDrift))
	if g.Primary {
		writePrimaryExistingCopies(sb, data, g)
	}
	if len(unsafe) > 0 && data.disclosesUnsafeChanges() {
		writeUnsafeWarning(sb, unsafe, nil, data.DatabaseType, data.IsMySQL, !data.applyInstructionCarriesDropSteps())
	}
	writeTargetDiscardedCopies(sb, data, g)
}

// groupDisclosesBeyondSections reports whether a group has more to disclose
// than its sections say: unsafe findings about no listed statement, the
// copies already on the primary target, or the copies applying discards.
func groupDisclosesBeyondSections(data PlanCommentData, g DeploymentPlanGroup, unsafe []UnsafeChangeData) bool {
	if len(unsafe) > 0 && data.disclosesUnsafeChanges() {
		return true
	}
	if g.Primary && hasExistingCopies(data) {
		return true
	}
	return slices.ContainsFunc(data.DeploymentDrift.DiscardedCopies, func(c TargetExistingCopy) bool {
		return slices.Contains(g.Members, c.Target)
	})
}

// eachAlone is namespaces with each one in a list of its own, as a heading
// takes a target's schemas.
func eachAlone(namespaces []string) [][]string {
	if namespaces == nil {
		return nil
	}
	lists := make([][]string, len(namespaces))
	for i, ns := range namespaces {
		lists[i] = []string{ns}
	}
	return lists
}
