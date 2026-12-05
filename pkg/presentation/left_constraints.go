package presentation

import (
	"fmt"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
)

// LeftConstraintNotice is how every surface reads one constraint a cancelled
// schema change added and could not remove.
type LeftConstraintNotice struct {
	// Headline names the constraint, its table, and what it does to writes.
	Headline string
	// Status says whether SchemaBot still retries the drop.
	Status string
	// ActionLabel introduces Removal.
	ActionLabel string
	// Removal is the statement that drops the constraint.
	Removal string
}

// LeftConstraintView is how a surface renders the constraints a cancelled
// schema change left.
type LeftConstraintView struct {
	// Code formats an identifier for the surface, such as wrapping it in
	// backticks for markdown. It is applied to the constraint, table, and
	// deployment names.
	Code func(string) string
	// Text makes engine-supplied prose safe for the surface, such as
	// escaping markdown. It is applied to the constraint's effect and to why
	// SchemaBot stopped retrying, after they are collapsed to one line.
	Text func(string) string
	// NameDeployment names each constraint's deployment, for an apply that
	// ran on more than one or whose deployments the surface cannot tell.
	NameDeployment bool
	// Snapshot marks a surface that is written once and not refreshed, such
	// as a posted PR summary. It reads as of when it was written, since a
	// retry may drop the constraint afterwards.
	Snapshot bool
}

// ReadLeftConstraints reads what a cancelled or failed schema change left on the
// target, as view renders it.
func ReadLeftConstraints(left []apitypes.LeftConstraint, view LeftConstraintView) []LeftConstraintNotice {
	notices := make([]LeftConstraintNotice, 0, len(left))
	for _, c := range left {
		where := view.Code(c.Table)
		if view.NameDeployment {
			where = fmt.Sprintf("%s on deployment %s", view.Code(c.Table), view.Code(c.Deployment))
		}
		verb := "is still on"
		if view.Snapshot {
			verb = "was left on"
		}
		status, action := leftConstraintStatus(c, view)
		notices = append(notices, LeftConstraintNotice{
			Headline:    fmt.Sprintf("Constraint %s %s %s and %s. The %s schema change added it.", view.Code(c.Name), verb, where, view.Text(oneLine(c.Effect)), leftConstraintOutcome(c)),
			Status:      status,
			ActionLabel: action,
			Removal:     c.Removal,
		})
	}
	return notices
}

// leftConstraintOutcome is how the schema change that left c ended, in the
// words the headline uses. A failed apply's release is the only other kind
// SchemaBot records, so anything else reads as the cancel it was before
// releases recorded their outcome.
func leftConstraintOutcome(c apitypes.LeftConstraint) string {
	if c.Outcome == "failed" {
		return "failed"
	}
	return "cancelled"
}

// leftConstraintStatus says whether SchemaBot still retries dropping c, and
// how to introduce the statement that drops it. Once retrying stopped because
// a later apply was planned with the constraint in place, the drop waits for
// that apply and depends on its schema. A snapshot says what was true when it
// was written and asks the reader to drop the constraint only if it is still
// there.
func leftConstraintStatus(c apitypes.LeftConstraint, view LeftConstraintView) (status, action string) {
	if !c.Retrying {
		status = "SchemaBot stopped retrying the drop."
		if reason := oneLine(c.StoppedBecause); reason != "" {
			status = fmt.Sprintf("SchemaBot stopped retrying the drop because %s.", view.Text(strings.TrimSuffix(reason, ".")))
		}
		return status, stoppedDropLabel(c, view)
	}
	next := ""
	if at, err := time.Parse(time.RFC3339, c.NextAttemptAt); err == nil {
		next = ", next at " + at.UTC().Format("15:04 UTC")
	}
	if view.Snapshot {
		return fmt.Sprintf("When this was posted, SchemaBot was retrying the drop%s.", next), "If it is still there and you cannot wait, drop it with:"
	}
	return fmt.Sprintf("SchemaBot retries dropping it until the drop succeeds%s.", next), "To drop it now:"
}

// stoppedDropLabel introduces the drop once SchemaBot stopped retrying it,
// naming each condition the operator checks first.
func stoppedDropLabel(c apitypes.LeftConstraint, view LeftConstraintView) string {
	var wait string
	var conditions []string
	if view.Snapshot {
		conditions = append(conditions, "it is still there")
	}
	switch {
	case c.LaterApply != "" && c.LaterApplyFinished:
		conditions = append(conditions, fmt.Sprintf("the schema of %s does not keep it", view.Code(c.LaterApply)))
	case c.LaterApply != "":
		wait = fmt.Sprintf("Once %s finishes, ", view.Code(c.LaterApply))
		conditions = append(conditions, "its schema does not keep it")
	case c.LaterApplyUnchecked:
		conditions = append(conditions, "no apply created after this one on its deployment keeps it")
	}
	if len(conditions) == 0 {
		return "Drop it with:"
	}
	label := "if " + strings.Join(conditions, " and ") + ", drop it with:"
	if wait == "" {
		return strings.ToUpper(label[:1]) + label[1:]
	}
	return wait + label
}

// oneLine collapses s to one line of printable text.
func oneLine(s string) string {
	return strings.Join(strings.Fields(StripControlText(s)), " ")
}
