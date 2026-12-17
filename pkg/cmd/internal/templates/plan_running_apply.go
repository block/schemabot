package templates

import (
	"fmt"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// RunningApplyNoticeText is the line written below a plan made while an apply
// holds its database: which apply it is, the pull request it came from, its
// state, that the plan is made again once it finishes, and the command that
// watches it. The apply is described as the PR plan comment describes it
// (presentation.RunningApplyClause). A plan that shows several environments
// passes namesEnvironment, so each notice names its own. Server text has
// control runes removed, and the pull request is named only when its
// repository is a valid owner/name. Empty when the plan names no running apply.
func RunningApplyNoticeText(running *apitypes.RunningApplyResponse, environment string, namesEnvironment bool) string {
	if running == nil || running.ApplyID == "" {
		return ""
	}
	applyID := ui.TerminalSafeLine(running.ApplyID)
	origin := presentation.RunningApplyOrigin(running.Repository, running.PullRequest, false, func(repo string, pr int) string {
		return fmt.Sprintf("%s#%d", repo, pr)
	})
	named := ""
	if namesEnvironment {
		named = ui.TerminalSafeLine(environment)
	}
	clause := presentation.RunningApplyClause(applyID, origin,
		ui.TerminalSafeLine(presentation.RunningApplyStateText(running.State)), named)
	watch := cliname.Command("progress", applyID, "-e", ui.TerminalSafeLine(environment))
	return fmt.Sprintf("%s Waiting on %s. Once it finishes, plan again. Watch it: %s", glyph.Waiting, clause, watch)
}

// WriteRunningApplyNotice writes RunningApplyNoticeText, then a blank line,
// when the plan names a running apply.
func WriteRunningApplyNotice(running *apitypes.RunningApplyResponse, environment string, namesEnvironment bool) {
	line := RunningApplyNoticeText(running, environment, namesEnvironment)
	if line == "" {
		return
	}
	fmt.Println(line)
	fmt.Println()
}
