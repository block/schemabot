package api

import (
	"slices"

	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/storage"
)

// PriorEnvironments returns the order an apply to environment is gated on and
// the environments in it that must be clean first. The order is the database's
// environment_order override when configured, otherwise the server-wide order.
//
// On a scoped instance (allowed_environments is configured) other instances
// own some environments, so the database's promotion order is the only source
// of which environments precede the target. A target that order leaves out is
// unlisted: its prior environments cannot be known, so the caller refuses the
// apply rather than check a local-only order that omits the others.
func (c *ServerConfig) PriorEnvironments(database, environment string, environments []string) (order, prior []string, unlisted bool) {
	switch {
	case c == nil:
		order = environments
	case len(c.AllowedEnvironments) > 0:
		order = c.PromotionOrderForDatabase(database)
		if !slices.Contains(order, environment) {
			return order, nil, true
		}
	default:
		order = c.OrderedEnvironmentsForDatabase(database, environments)
	}
	return order, environmentsBefore(order, environment), false
}

func environmentsBefore(order []string, environment string) []string {
	i := slices.Index(order, environment)
	if i <= 0 {
		return nil
	}
	return order[:i]
}

// PriorEnvVerdict is what a prior environment's stored check state says about
// an apply to a later environment. Every verdict but PriorEnvClean blocks the
// apply, the zero value included, so a path that forgets to set one blocks.
type PriorEnvVerdict string

const (
	PriorEnvClean           PriorEnvVerdict = "clean"
	PriorEnvMissing         PriorEnvVerdict = "missing"
	PriorEnvRunning         PriorEnvVerdict = "running"
	PriorEnvOnAnotherCommit PriorEnvVerdict = "on another commit"
	PriorEnvPendingDatabase PriorEnvVerdict = "pending database"
	PriorEnvPendingChanges  PriorEnvVerdict = "pending changes"
	PriorEnvFailed          PriorEnvVerdict = "failed"
)

// JudgeStoredPriorEnvCheck reads a prior environment's stored check state
// against headSHA, the PR head the apply would run.
//
// The stored check state is one row per target, not one per commit, so a
// success recorded on an earlier commit is still in the row after a push. Only
// a success recorded on headSHA is clean; an unknown head matches no row.
//
// The order of the blocking verdicts decides the guidance. A running check is
// reported as running whichever commit it names, since its row is about to
// change anyway and the operator's next step is to wait. A completed row is
// then held to the head: one recorded on another commit asks for a re-check on
// the head, whatever it concluded, because its outcome says nothing about the
// commit being applied. Only a completed row on the head reports its outcome.
func JudgeStoredPriorEnvCheck(check *storage.Check, headSHA string) PriorEnvVerdict {
	switch {
	case check == nil:
		return PriorEnvMissing
	case check.Conclusion == checkstate.ConclusionSuccess && recordedOnHead(check, headSHA):
		return PriorEnvClean
	case check.Status == checkstate.StatusInProgress:
		return PriorEnvRunning
	case !recordedOnHead(check, headSHA):
		return PriorEnvOnAnotherCommit
	case checkstate.IsPendingDatabase(check):
		return PriorEnvPendingDatabase
	case check.Conclusion == checkstate.ConclusionFailure:
		return PriorEnvFailed
	}
	return PriorEnvPendingChanges
}

// StoredPriorEnvCheckMayChange reports whether a prior environment's stored
// check state may still be about to change into an answer for headSHA: it is
// missing, still running, or recorded on a commit other than the PR head. The
// gate re-reads such a row briefly before judging it, since the plan a push
// triggers for the new head runs asynchronously.
func StoredPriorEnvCheckMayChange(check *storage.Check, headSHA string) bool {
	return check == nil || check.Status == checkstate.StatusInProgress || !recordedOnHead(check, headSHA)
}

func recordedOnHead(check *storage.Check, headSHA string) bool {
	return headSHA != "" && check.HeadSHA == headSHA
}
