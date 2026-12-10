package presentation

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/state"
)

// RunningApplyStateText is the state of an apply that holds a database as it
// reads after "is still": the registry's label in lower case, such as
// "running" or "waiting for cutover". A blank state reads as "in progress", and
// a state the registry does not know reads as the state itself. The text is
// stored data, so a surface escapes it for its own markup.
func RunningApplyStateText(applyState string) string {
	if strings.TrimSpace(applyState) == "" {
		return "in progress"
	}
	return strings.ToLower(state.Label(state.NormalizeState(applyState)))
}

// RunningApplyOrigin is the pull request an apply came from, as " from this
// PR" or " from <ref>", and empty for an apply with none or one whose stored
// repository is not a valid owner/name. ref renders the pull request in the
// surface's own markup, such as a link.
func RunningApplyOrigin(repository string, pullRequest int, fromThisPR bool, ref func(repo string, pr int) string) string {
	if fromThisPR {
		return " from this PR"
	}
	repo, pr, ok := caller.PullRequest(fmt.Sprintf("%s#%d", repository, pullRequest))
	if !ok {
		return ""
	}
	return " from " + ref(repo, pr)
}

// RunningApplyClause says which apply holds a plan's database: the apply and
// where it came from, its state, and, when a surface shows several
// environments, the environment. apply, origin and environment arrive in the
// surface's markup; environment is empty when the surface names none. The PR
// plan comment and the CLI plan both open their notice with it, so the same
// plan reads the same on either.
func RunningApplyClause(apply, origin, stateText, environment string) string {
	where := ""
	if environment != "" {
		where = " in " + environment
	}
	return fmt.Sprintf("%s%s, which is still %s on this database%s", apply, origin, stateText, where)
}
