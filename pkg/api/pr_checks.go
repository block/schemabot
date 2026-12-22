package api

import (
	"slices"

	"github.com/block/schemabot/pkg/checkstate"
)

// PRCheck is one CI result a code host reports on a pull request's head
// commit, such as a check run or a commit status.
type PRCheck struct {
	Name string
	// Status is "completed" once the check has finished. Any other value,
	// empty or one a code host adds later included, means it has not.
	Status     string
	Conclusion string
	// App names the app that created the check, for logs.
	App string
	// FromSchemaBot marks a check a trusted SchemaBot app created. SchemaBot's
	// own checks never gate its applies.
	FromSchemaBot bool
}

// PRChecksVerdict names the checks that keep an apply from starting. The
// apply may start only when all three lists are empty.
type PRChecksVerdict struct {
	// Failing checks finished with a conclusion that does not clear the gate.
	Failing []PRCheck
	// Unfinished checks have not finished.
	Unfinished []PRCheck
	// NotReported are required checks the code host has not reported.
	NotReported []string
	// Narrowed reports that only the required checks counted: required_checks
	// is set and one of them, created by an app other than SchemaBot, has
	// reported.
	Narrowed bool
}

// JudgePRChecks decides whether a pull request's CI lets an apply start. It
// fails closed: a status or conclusion it does not know blocks, and so does a
// required check that has not reported. When required_checks is set and one of
// them has reported, only the required checks count; otherwise every check
// counts except SchemaBot's own.
func (c *ServerConfig) JudgePRChecks(checks []PRCheck) PRChecksVerdict {
	verdict := PRChecksVerdict{Narrowed: c.narrowsToRequiredChecks(checks)}
	for _, check := range checks {
		if check.FromSchemaBot || (verdict.Narrowed && !c.IsCheckRequired(check.Name)) {
			continue
		}
		if check.Status != "completed" {
			verdict.Unfinished = append(verdict.Unfinished, check)
		} else if !checkstate.ConclusionClearsGate(check.Conclusion) {
			verdict.Failing = append(verdict.Failing, check)
		}
	}
	if c == nil {
		return verdict
	}
	for _, name := range c.RequiredChecks {
		if !slices.ContainsFunc(checks, func(check PRCheck) bool { return check.Name == name }) {
			verdict.NotReported = append(verdict.NotReported, name)
		}
	}
	return verdict
}

// narrowsToRequiredChecks reports whether only the required checks gate an
// apply (PRChecksVerdict.Narrowed).
func (c *ServerConfig) narrowsToRequiredChecks(checks []PRCheck) bool {
	if c == nil || len(c.RequiredChecks) == 0 {
		return false
	}
	return slices.ContainsFunc(checks, func(check PRCheck) bool {
		return !check.FromSchemaBot && c.IsCheckRequired(check.Name)
	})
}
