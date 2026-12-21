package presentation

import (
	"maps"
	"slices"
	"strings"
)

// StatementPlace is one target of a rollout and the namespace on it that a
// statement runs in.
type StatementPlace struct {
	Target    string
	Namespace string
}

// GroupStatement is one statement a rollout group's plan runs in one of its
// namespaces, with every place it runs: the namespace on each member of the
// group.
type GroupStatement struct {
	// Group is the index of the group whose plan holds the statement.
	Group int
	// Namespace is the namespace as the group's plan names it, which is its
	// first member's.
	Namespace string
	Statement string
	// Label is what a surface writes beside the statement, from
	// StatementLabel. Two copies of a statement with different labels read
	// differently, so they are different statements.
	Label  string
	Places []StatementPlace
}

// identity is what makes two statements the same: their text and their label.
func (s GroupStatement) identity() string {
	return s.Statement + "\x00" + s.Label
}

// StatementLabel is what a surface writes beside a statement: whether the
// engine proved it touches only the catalog, and the notes it reported about
// running it.
func StatementLabel(catalogOnly bool, notes []string) string {
	label := strings.Join(notes, "\x00")
	if catalogOnly {
		label = "catalog only\x00" + label
	}
	return label
}

// StatementSection is the statements of a rollout that run in exactly the
// same places, each listed once.
type StatementSection struct {
	// Places are where every statement of the section runs, in rollout order.
	Places []StatementPlace
	// Statements holds the first copy of each statement, in plan order. A
	// surface reads what it renders about the statement from that copy's
	// group.
	Statements []GroupStatement
}

// Targets is the section's targets, each once, in rollout order.
func (s StatementSection) Targets() []string {
	var targets []string
	for _, p := range s.Places {
		if !slices.Contains(targets, p.Target) {
			targets = append(targets, p.Target)
		}
	}
	return targets
}

// NamespacesOf is the namespaces the section runs in on target, in order.
func (s StatementSection) NamespacesOf(target string) []string {
	var namespaces []string
	for _, p := range s.Places {
		if p.Target == target {
			namespaces = append(namespaces, p.Namespace)
		}
	}
	return namespaces
}

// SameNamespacesOnEveryTarget reports whether every target of the section
// runs it in the same namespaces, so the namespaces can be named once for all
// of them.
func (s StatementSection) SameNamespacesOnEveryTarget() bool {
	targets := s.Targets()
	first := s.NamespacesOf(targets[0])
	for _, target := range targets[1:] {
		if !slices.Equal(s.NamespacesOf(target), first) {
			return false
		}
	}
	return true
}

// MemberPlaces is where a group's member runs a statement its group's plan
// names in namespace. A group whose members hold the database under schemas
// of their own names each member's in memberNamespaces, parallel to members,
// and its plan names the first member's; any other namespace, and any group
// without them, runs under the name the plan gives it.
func MemberPlaces(members, memberNamespaces []string, namespace string) []StatementPlace {
	places := make([]StatementPlace, len(members))
	for i, member := range members {
		places[i] = StatementPlace{Target: member, Namespace: namespace}
		if ownSchema, ok := memberSchema(memberNamespaces, i, namespace); ok {
			places[i].Namespace = ownSchema
		}
	}
	return places
}

// memberSchema is the schema of its own that member i holds a namespace the
// plan names under, when it has one: the plan names the first member's
// schema, so only that namespace is renamed on the others.
func memberSchema(memberNamespaces []string, i int, namespace string) (string, bool) {
	if i >= len(memberNamespaces) || memberNamespaces[i] == "" {
		return "", false
	}
	return memberNamespaces[i], namespace == memberNamespaces[0]
}

// SectionStatements splits a rollout's statements into sections, one for
// each set of places that statements run in, so a statement that every
// target runs is listed once for all of them rather than once under each
// group of targets whose plans differ elsewhere. The section that runs in the
// most targets comes first, since it is what most of the rollout runs.
//
// Every place must read its statements in the order its plan runs them: an
// index the rollout shares cannot come before the column only some targets
// add first. When the largest-first order breaks that, the sections follow
// the order the plans first list them in, and when that breaks it too, it
// reports false and the rollout keeps its groups.
//
// Two statements are the same when their text and label are: the text names
// no namespace, so the same statement in two namespaces reads the same. Every
// surface splits a rollout's plans with this one function, so the CLI and the
// PR comment list each statement under the same targets.
//
// targets is the rollout's targets in rollout order, which each section's
// places follow.
func SectionStatements(statements []GroupStatement, targets []string) ([]StatementSection, bool) {
	bySet := make(map[string]int)
	var sections []StatementSection
	for _, s := range spreadStatements(statements) {
		key := placeSetKey(s.places)
		i, ok := bySet[key]
		if !ok {
			i = len(sections)
			bySet[key] = i
			sections = append(sections, StatementSection{Places: inRolloutOrder(s.places, targets)})
		}
		sections[i].Statements = append(sections[i].Statements, s.first)
	}
	largestFirst := slices.Clone(sections)
	slices.SortStableFunc(largestFirst, func(a, b StatementSection) int {
		return len(b.Targets()) - len(a.Targets())
	})
	for _, order := range [][]StatementSection{largestFirst, sections} {
		if keepsPlanOrder(statements, order) {
			return order, true
		}
	}
	return nil, false
}

// keepsPlanOrder reports whether every place reads its statements, listed
// section by section, in the order its plan runs them.
func keepsPlanOrder(statements []GroupStatement, sections []StatementSection) bool {
	planned := make(map[StatementPlace][]string)
	for _, s := range statements {
		for _, p := range s.Places {
			planned[p] = append(planned[p], s.identity())
		}
	}
	listed := make(map[StatementPlace][]string)
	for _, sec := range sections {
		for _, s := range sec.Statements {
			for _, p := range sec.Places {
				listed[p] = append(listed[p], s.identity())
			}
		}
	}
	return maps.EqualFunc(planned, listed, slices.Equal[[]string])
}

// statementSpread is a statement and every place any group runs it.
type statementSpread struct {
	first  GroupStatement
	places []StatementPlace
}

// spreadStatements gathers each statement once, in plan order, with every
// place any group runs it.
func spreadStatements(statements []GroupStatement) []statementSpread {
	index := make(map[string]int)
	var spreads []statementSpread
	for _, s := range statements {
		i, ok := index[s.identity()]
		if !ok {
			i = len(spreads)
			index[s.identity()] = i
			spreads = append(spreads, statementSpread{first: s})
		}
		for _, p := range s.Places {
			if !slices.Contains(spreads[i].places, p) {
				spreads[i].places = append(spreads[i].places, p)
			}
		}
	}
	return spreads
}

// SectionsListFewerStatements reports whether listing statements by section
// lists fewer copies of them than listing each group's plan does, where a
// group's namespaces that run the same statements are listed once. A rollout
// whose groups share nothing reads the same either way, and keeps its groups.
func SectionsListFewerStatements(statements []GroupStatement) bool {
	distinct := make(map[string]bool)
	for _, s := range statements {
		distinct[s.identity()] = true
	}
	return len(distinct) < groupedStatementCount(statements)
}

// groupedStatementCount is how many statements listing each group's plan
// lists, where a group's namespaces that run the same statements are listed
// once.
func groupedStatementCount(statements []GroupStatement) int {
	type groupNamespace struct {
		group     int
		namespace string
	}
	byNamespace := make(map[groupNamespace][]string)
	for _, s := range statements {
		key := groupNamespace{s.Group, s.Namespace}
		byNamespace[key] = append(byNamespace[key], s.identity())
	}
	type groupBlock struct {
		group      int
		statements string
	}
	blocks := make(map[groupBlock]int)
	for key, listed := range byNamespace {
		blocks[groupBlock{key.group, strings.Join(listed, "\x00")}] = len(listed)
	}
	grouped := 0
	for _, n := range blocks {
		grouped += n
	}
	return grouped
}

// placeSetKey identifies a set of places whatever order it was gathered in.
func placeSetKey(places []StatementPlace) string {
	keys := make([]string, len(places))
	for i, p := range places {
		keys[i] = p.Target + "\x00" + p.Namespace
	}
	slices.Sort(keys)
	return strings.Join(keys, "\x01")
}

// inRolloutOrder orders places by their target's position in the rollout,
// keeping the order of one target's namespaces.
func inRolloutOrder(places []StatementPlace, targets []string) []StatementPlace {
	ordered := slices.Clone(places)
	slices.SortStableFunc(ordered, func(a, b StatementPlace) int {
		return slices.Index(targets, a.Target) - slices.Index(targets, b.Target)
	})
	return ordered
}
