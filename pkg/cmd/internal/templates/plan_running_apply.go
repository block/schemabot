package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// RunningApplyNoticeText is the line written below a plan made while an apply
// holds its database: which apply it is, the pull request it came from, its
// state, that the plan is made again once it finishes, and the command that
// watches it. Server text has control runes removed, and the pull request is
// named only when its repository is a valid owner/name. Empty when the plan
// names no running apply.
func RunningApplyNoticeText(running *apitypes.RunningApplyResponse, environment string) string {
	if running == nil || running.ApplyID == "" {
		return ""
	}
	applyID := ui.TerminalSafeLine(running.ApplyID)
	origin := ""
	if repo, pr, ok := caller.PullRequest(fmt.Sprintf("%s#%d", running.Repository, running.PullRequest)); ok {
		origin = fmt.Sprintf(" from %s#%d", repo, pr)
	}
	watch := cliname.Command("progress", applyID, "-e", ui.TerminalSafeLine(environment))
	return fmt.Sprintf("🚧 Waiting on %s%s, which is still %s on this database. Once it finishes, plan again. Watch it: %s",
		applyID, origin, runningApplyStateText(running.State), watch)
}

// runningApplyStateText is the registry's label for the running apply's state
// in lower case, such as "running" or "waiting for cutover".
func runningApplyStateText(applyState string) string {
	if applyState == "" {
		return "in progress"
	}
	return strings.ToLower(ui.TerminalSafeLine(state.Label(state.NormalizeState(applyState))))
}

// WriteRunningApplyNotice writes RunningApplyNoticeText, then a blank line,
// when the plan names a running apply.
func WriteRunningApplyNotice(running *apitypes.RunningApplyResponse, environment string) {
	line := RunningApplyNoticeText(running, environment)
	if line == "" {
		return
	}
	fmt.Println(line)
	fmt.Println()
}
