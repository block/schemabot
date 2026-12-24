package api

// RolloutDecision is what a rollout round lets a PR apply of its primary plan do.
type RolloutDecision int

const (
	RolloutBlocked         RolloutDecision = iota // refuse: a target diverged or could not be planned; the zero value
	RolloutPending                                // refuse: the comment cannot show the work left on other targets
	RolloutRunsEveryTarget                        // run the other targets' plans with the primary plan
	RolloutRunsPrimary                            // run the primary plan alone
	RolloutUpToDate                               // nothing to apply
)

// RolloutFacts are what the rollout round and the comment behind the apply say.
type RolloutFacts struct {
	Blocked              bool // a target diverged or could not be planned
	OtherTargetsHaveWork bool // a target other than the primary needs the change
	TargetsPending       bool // some target, the primary included, needs the change
	ShowsEveryTargetPlan bool // the comment renders every target's plan
	PrimaryConverged     bool // the primary plan is empty
}

// DecideRollout returns what the rollout lets the apply do. Another target's
// work runs only when the comment showed its plan (RV-1). An empty primary plan
// speaks only for the primary: a member planned against a schema of its own can
// still need the change, and a member expected to mirror the primary can have
// drifted from it, so the apply is up to date only once the rollout round has
// planned every member and none needs the change (MG-12).
func DecideRollout(f RolloutFacts) RolloutDecision {
	switch {
	case !f.Blocked && f.OtherTargetsHaveWork && f.ShowsEveryTargetPlan:
		return RolloutRunsEveryTarget
	case f.Blocked:
		return RolloutBlocked
	case f.PrimaryConverged && f.TargetsPending:
		return RolloutPending
	case f.PrimaryConverged:
		return RolloutUpToDate
	default:
		return RolloutRunsPrimary
	}
}
