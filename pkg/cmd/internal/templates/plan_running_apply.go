package templates

import (
	"fmt"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// RunningApplyNoticeText is the line written above a plan made while an apply
// holds its database: which apply it is, what state it is in, that an apply
// of this plan is refused until it ends, and the command that watches it. The
// state and the apply ID come from the server response, so control runes are
// removed from both. Empty when the plan names no running apply.
func RunningApplyNoticeText(running *apitypes.RunningApplyResponse, environment string) string {
	if running == nil || running.ApplyID == "" {
		return ""
	}
	applyID := ui.TerminalSafeLine(running.ApplyID)
	watch := cliname.Command("status", applyID, "-e", ui.TerminalSafeLine(environment))
	return fmt.Sprintf("⏳ %s is %s on this database; apply is refused until it finishes. Watch it: %s",
		applyID, runningApplyStateText(running.State), watch)
}

// runningApplyStateText is the state of the running apply as it reads after
// "is": the registry's label in lower case, such as "running" or "waiting for
// cutover". A state the registry does not know reads as the state itself.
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

// BeingAppliedByMark is the line shown beneath a statement that a running
// apply is already making.
func BeingAppliedByMark(applyID string) string {
	return "⏳ being applied by " + ui.TerminalSafeLine(applyID)
}

// BeingAppliedSummary is the clause that ends the plan summary when running
// applies are already making some of its table changes, beginning with a space
// so it follows the counts (presentation.BeingAppliedClause). The counts above
// it still include those changes, as the PR comment's do (UX-6), and the
// clause says how many of the table changes are in flight; it never speaks for
// the VSchema changes and finalizes the same summary may count. Empty when no
// table change is.
func BeingAppliedSummary(changes []DDLChange) string {
	var ids []string
	covered := 0
	for _, change := range changes {
		if change.BeingAppliedBy == "" {
			continue
		}
		covered++
		if !slices.Contains(ids, change.BeingAppliedBy) {
			ids = append(ids, change.BeingAppliedBy)
		}
	}
	slices.Sort(ids)
	for i, id := range ids {
		ids[i] = ui.TerminalSafeLine(id)
	}
	return presentation.BeingAppliedClause(covered, len(changes), ids)
}
