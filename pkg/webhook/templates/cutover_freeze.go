package templates

import (
	"fmt"
	"strings"
)

// CutoverFreeze says whether a freeze in effect holds an apply's deferred
// cutover, so the footer that offers the cutover command offers the one that
// gets through it. It only informs: the cutover reads the freezes again, and
// its refusal is the one that counts (AZ-10).
type CutoverFreeze struct {
	// Held says a freeze in effect would refuse the cutover now.
	Held bool
	// OffersOverride says an override can get the cutover through from the
	// pull request: on its reason, or with a freeze approver team to approve
	// it. It is the plan comment's test for offering `--override`.
	OffersOverride bool
}

// writeCutoverFooterAction writes the footer that offers the cutover command.
// When a freeze holds the cutover, it says so, naming the cutover as cutover
// does ("this cutover", or "the cutover for `eu`" in a rollout), and the
// command carries the --override placeholder whenever an override can get it
// through, as the plan comment's apply command does.
func writeCutoverFooterAction(sb *strings.Builder, label, cutover, applyID, environment, tenant string, freeze CutoverFreeze) {
	command := AppendTenantFlag(fmt.Sprintf("schemabot cutover %s -e %s", applyID, environment), tenant)
	switch {
	case freeze.Held && freeze.OffersOverride:
		label = fmt.Sprintf("A freeze holds %s. Wait for the freeze to end, or if the cutover can't wait, run it with your reason:", cutover)
		command += " " + overridePlaceholder
	case freeze.Held:
		label = fmt.Sprintf("A freeze holds %s. Once the freeze ends, run:", cutover)
	}
	writeFooterAction(sb, label, command)
}
