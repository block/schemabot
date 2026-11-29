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

// ReadLeftConstraints reads what a cancelled schema change left on the
// target. code formats an identifier for the surface, such as wrapping it in
// backticks for markdown; it is applied to the constraint, table, and
// deployment names. A headline names the deployment only when the
// constraints are on more than one, since otherwise the apply already says
// where it ran.
func ReadLeftConstraints(left []apitypes.LeftConstraint, code func(string) string) []LeftConstraintNotice {
	nameDeployment := spansDeployments(left)
	notices := make([]LeftConstraintNotice, 0, len(left))
	for _, c := range left {
		where := code(c.Table)
		if nameDeployment {
			where = fmt.Sprintf("%s on deployment %s", code(c.Table), code(c.Deployment))
		}
		status, action := leftConstraintStatus(c)
		notices = append(notices, LeftConstraintNotice{
			Headline:    fmt.Sprintf("Constraint %s is still on %s and %s. The cancelled schema change added it.", code(c.Name), where, oneLine(c.Effect)),
			Status:      status,
			ActionLabel: action,
			Removal:     c.Removal,
		})
	}
	return notices
}

// leftConstraintStatus says whether SchemaBot still retries dropping c, and
// how to introduce the statement that drops it now.
func leftConstraintStatus(c apitypes.LeftConstraint) (status, action string) {
	if !c.Retrying {
		status = "SchemaBot stopped retrying the drop."
		if reason := oneLine(c.StoppedBecause); reason != "" {
			status = fmt.Sprintf("SchemaBot stopped retrying the drop because %s.", strings.TrimSuffix(reason, "."))
		}
		return status, "Drop it with:"
	}
	status = "SchemaBot retries dropping it until the drop succeeds."
	if at, err := time.Parse(time.RFC3339, c.NextAttemptAt); err == nil {
		status = fmt.Sprintf("SchemaBot retries dropping it until the drop succeeds, next at %s.", at.UTC().Format("15:04 UTC"))
	}
	return status, "To drop it now:"
}

// spansDeployments reports whether the constraints are on more than one
// deployment.
func spansDeployments(left []apitypes.LeftConstraint) bool {
	for _, c := range left {
		if c.Deployment != left[0].Deployment {
			return true
		}
	}
	return false
}

// oneLine collapses s to one line of printable text.
func oneLine(s string) string {
	return strings.Join(strings.Fields(StripControlText(s)), " ")
}
