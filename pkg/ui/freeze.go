package ui

import (
	"fmt"
	"slices"
	"time"
)

// FreezeUntil says how long a freeze holds: "until" its end, in RFC3339 UTC,
// the form `schemabot freeze create --end` takes, or "until lifted" when it
// has none. The API refusal, the CLI and the PR comment all name a freeze's
// end with this phrase, so the three agree.
func FreezeUntil(endsAt *time.Time) string {
	if endsAt == nil {
		return "until lifted"
	}
	return "until " + endsAt.UTC().Format(time.RFC3339)
}

// FreezeScope is what a freeze covers inside its environment: the deployments
// and databases it names. An empty list covers everything at that level, so a
// freeze that names neither covers the whole environment.
type FreezeScope struct {
	Deployments []string
	Databases   []string
}

// WholeEnvironment reports whether the freeze covers its whole environment.
func (s FreezeScope) WholeEnvironment() bool {
	return len(s.Deployments) == 0 && len(s.Databases) == 0
}

// maxFreezeScopeNames is how many names of one kind a scope lists before it
// counts the rest.
const maxFreezeScopeNames = 3

// FreezeScopeText names what one freeze covers: "whole environment",
// "database `orders`", or "databases `orders` and `ledger` on deployment
// `eu`". name formats each name, as a code span in Markdown or as plain text
// in a terminal. The API refusal, the CLI and the PR comment all name a
// freeze's scope with this phrase, so the three agree.
func FreezeScopeText(scope FreezeScope, name func(string) string) string {
	if scope.WholeEnvironment() {
		return "whole environment"
	}
	switch {
	case len(scope.Databases) > 0 && len(scope.Deployments) > 0:
		return freezeScopeNames("database", scope.Databases, name) + " on " + freezeScopeNames("deployment", scope.Deployments, name)
	case len(scope.Databases) > 0:
		return freezeScopeNames("database", scope.Databases, name)
	default:
		return freezeScopeNames("deployment", scope.Deployments, name)
	}
}

// freezeScopeNames lists names after their noun, at most maxFreezeScopeNames
// of them, and counts the rest.
func freezeScopeNames(noun string, names []string, name func(string) string) string {
	shown := names
	if len(shown) > maxFreezeScopeNames {
		shown = shown[:maxFreezeScopeNames]
	}
	formatted := make([]string, 0, len(shown)+1)
	for _, n := range shown {
		formatted = append(formatted, name(n))
	}
	if more := len(names) - len(shown); more > 0 {
		formatted = append(formatted, fmt.Sprintf("%d more", more))
	}
	return Pluralize(noun, len(names)) + " " + JoinWithAnd(formatted)
}

// SharedFreezeScope returns the scope every one of scopes covers, and false
// when they cover different parts. Names compare in any order, so two freezes
// of the same databases listed differently share one scope.
func SharedFreezeScope(scopes []FreezeScope) (FreezeScope, bool) {
	if len(scopes) == 0 {
		return FreezeScope{}, false
	}
	first := scopes[0]
	for _, scope := range scopes[1:] {
		if !sameNames(scope.Databases, first.Databases) || !sameNames(scope.Deployments, first.Deployments) {
			return FreezeScope{}, false
		}
	}
	return first, true
}

// sameNames reports whether a and b hold the same names, in any order.
func sameNames(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// FrozenClause says what the freezes holding a change cover, as the start of a
// sentence: "`staging` is frozen" when one of them covers the whole
// environment, "Database `orders` in `staging` is frozen" when they all cover
// the same part of it, and "Parts of `staging` are frozen" when they cover
// different parts, which the freezes listed after it name one by one. name
// formats each name, as FreezeScopeText takes it.
func FrozenClause(environment string, scopes []FreezeScope, name func(string) string) string {
	env := name(environment)
	if len(scopes) == 0 || slices.ContainsFunc(scopes, FreezeScope.WholeEnvironment) {
		return env + " is frozen"
	}
	first, shared := SharedFreezeScope(scopes)
	if !shared {
		return "Parts of " + env + " are frozen"
	}
	verb := "is"
	if len(first.Databases) > 1 || (len(first.Databases) == 0 && len(first.Deployments) > 1) {
		verb = "are"
	}
	return CapitalizeFirst(FreezeScopeText(first, name)) + " in " + env + " " + verb + " frozen"
}
