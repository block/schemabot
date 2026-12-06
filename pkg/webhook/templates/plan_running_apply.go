package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/state"
)

// RunningApplyNotice is the apply that holds a plan's database when the plan
// was made, shown so the author knows an apply of this plan is refused until
// that apply ends. It only informs: applying reads the active applies again
// and is the one that refuses.
type RunningApplyNotice struct {
	// ApplyID is the running apply's identifier.
	ApplyID string
	// State is the running apply's state, as the server stores it.
	State string
	// Repository and PullRequest are the pull request the apply came from,
	// empty for an apply started from the CLI.
	Repository  string
	PullRequest int
	// FromThisPR reports that the apply came from the pull request the
	// comment is posted on.
	FromThisPR bool
}

// writePlanRunningApply writes the notice for the plan environment's database
// below the plan summary: which apply is running, the pull request it came
// from, what state it is in, that applying this plan is refused until it ends,
// and the command to run once it has. The apply ID, state and pull request
// come from storage, so each is written as code, as prose that cannot break
// the comment's markup, or as a link built only from a valid owner/name and
// pull request number.
func writePlanRunningApply(sb *strings.Builder, data PlanCommentData) {
	notice := data.RunningApply
	if notice == nil || notice.ApplyID == "" || !environmentHasWork(&data) {
		return
	}
	replan := AppendTenantFlag(appendTargetFlag(appendDatabaseFlag(fmt.Sprintf("schemabot plan -e %s", data.Environment), data.ScopedDatabase), data.Target), data.Tenant)
	fmt.Fprintf(sb, "⏳ %s%s is still %s on this database. Applying this plan is refused until it finishes. Once it ends, run %s again.\n\n",
		inlineCode(notice.ApplyID), notice.origin(data.Repository), runningApplyStateText(notice.State), inlineCode(replan))
}

// origin is " from this PR" or " from <link>" for the pull request the apply
// came from, and empty for an apply with none or one whose stored repository
// is not a valid owner/name.
func (n *RunningApplyNotice) origin(commentRepo string) string {
	if n.FromThisPR {
		return " from this PR"
	}
	repo, pr, ok := caller.PullRequest(fmt.Sprintf("%s#%d", n.Repository, n.PullRequest))
	if !ok {
		return ""
	}
	return " from " + pullRequestRef(commentRepo, repo, pr)
}

// runningApplyStateText is the state of the running apply as it reads after
// "is still": the registry's label in lower case, such as "running" or
// "waiting for cutover". A state the registry does not know reads as the state
// itself.
func runningApplyStateText(applyState string) string {
	if strings.TrimSpace(applyState) == "" {
		return "in progress"
	}
	return escapeProse(strings.ToLower(state.Label(state.NormalizeState(applyState))))
}
