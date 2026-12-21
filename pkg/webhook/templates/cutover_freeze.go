package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/ui"
)

// CutoverFreeze says whether a freeze in effect holds an apply's deferred
// cutover, so the footer that offers the cutover command offers the one that
// gets through it. It only informs: the cutover reads the freezes again, and
// its refusal is the one that counts (AZ-10).
type CutoverFreeze struct {
	// Held says a freeze in effect would refuse the cutover now.
	Held bool
	// ApprovedFor is the GitHub login whose approved override lets the
	// cutover through, so the footer offers that login the plain command.
	ApprovedFor string
	// OverrideOnReason says the server's override policy lets the cutover
	// through on its requester's own reason.
	OverrideOnReason bool
	// Approvers are the freeze approver teams. Under the approval policy an
	// override from the pull request needs a member of one to approve it, and
	// with none configured nobody can override from the pull request.
	Approvers []string
}

// writeCutoverFooterAction writes the footer that offers the cutover command.
// When a freeze holds the cutover, it says so, naming the cutover as cutover
// does ("this cutover", or "the cutover for `eu`" in a rollout), and the
// command carries the --override placeholder whenever an override can get it
// through, as the plan comment's apply command does. Under the approval
// policy the command only asks for the override, so the footer names who
// approves it and says to run the command again after. Once an approver has
// approved it, the footer offers its requester the plain command, which the
// gate now lets through.
func writeCutoverFooterAction(sb *strings.Builder, label, cutover, applyID, environment, tenant string, freeze CutoverFreeze) {
	command := AppendTenantFlag(fmt.Sprintf("schemabot cutover %s -e %s", applyID, environment), tenant)
	switch {
	case freeze.Held && freeze.ApprovedFor != "":
		label = fmt.Sprintf("A freeze holds %s. Its override is approved, so @%s can run the cutover now:", cutover, freeze.ApprovedFor)
	case freeze.Held && freeze.OverrideOnReason:
		label = fmt.Sprintf("A freeze holds %s. Wait for the freeze to end, or if the cutover can't wait, run it with your reason:", cutover)
		command += " " + overridePlaceholder
	case freeze.Held && len(freeze.Approvers) > 0:
		teams := make([]string, 0, len(freeze.Approvers))
		for _, team := range freeze.Approvers {
			teams = append(teams, ui.CodeSpan(team))
		}
		label = fmt.Sprintf("A freeze holds %s. Wait for the freeze to end. If the cutover can't wait, run this with your reason to ask for an override. "+
			"A freeze approver other than you and the PR author, a member of %s, must approve it, and then you run the command again:", cutover, joinWithOr(teams))
		command += " " + overridePlaceholder
	case freeze.Held:
		label = fmt.Sprintf("A freeze holds %s. Once the freeze ends, run:", cutover)
	}
	writeFooterAction(sb, label, command)
}
