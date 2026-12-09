package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// RunningApplyNotice is the apply that holds a plan's database when the plan
// was made, shown in the comment's footer. It only informs: applying reads the
// active applies again and is the one that refuses.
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

// waitingOnRunningApply reports whether the comment ends in the notice for the
// apply that holds the database, in place of the apply instruction: the plan
// has work to run and names a running apply.
func (d PlanCommentData) waitingOnRunningApply() bool {
	return d.RunningApply != nil && d.RunningApply.ApplyID != "" && environmentHasWork(&d)
}

// writeWaitingOnRunningApply writes, in place of the apply instruction, which
// apply holds the plan's database, the pull request it came from, what state it
// is in, and the command to run once it has finished. The apply ID, state and
// pull request come from storage, so each is escaped or validated. A comment
// for several environments names the environment, so each notice reads as its
// own.
func writeWaitingOnRunningApply(sb *strings.Builder, data PlanCommentData, namesEnvironment bool) {
	notice := data.RunningApply
	replan := AppendTenantFlag(appendNarrowingFlags(appendDatabaseFlag(fmt.Sprintf("schemabot plan -e %s", data.Environment), data.ScopedDatabase), data.Target, data.Shards), data.Tenant)
	environment := ""
	if namesEnvironment {
		environment = escapeProse(data.Environment)
	}
	clause := presentation.RunningApplyClause(ui.CodeSpan(notice.ApplyID), notice.origin(data.Repository),
		escapeProse(presentation.RunningApplyStateText(notice.State)), environment)
	fmt.Fprintf(sb, "%s **Waiting on** %s.\nOnce it finishes, comment:\n```\n%s\n```\n", glyph.Waiting, clause, replan)
}

// origin is " from this PR" or " from <link>" for the pull request the apply
// came from, and empty for an apply with none or one whose stored repository
// is not a valid owner/name.
func (n *RunningApplyNotice) origin(commentRepo string) string {
	return presentation.RunningApplyOrigin(n.Repository, n.PullRequest, n.FromThisPR, func(repo string, pr int) string {
		return pullRequestRef(commentRepo, repo, pr)
	})
}
