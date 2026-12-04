package commands

import "github.com/block/schemabot/pkg/apitypes"

// Control command outcomes reported by --json. A control command records a
// request the driver acts on later, so none of these says the effect landed:
// follow the apply with progress or status to see it.
const (
	// controlOutcomeRequested means SchemaBot recorded the request.
	controlOutcomeRequested = "requested"
	// controlOutcomeAlreadyRequested means an earlier request for the same
	// operation is still pending or already being acted on, so this one
	// added nothing.
	controlOutcomeAlreadyRequested = "already_requested"
	// controlOutcomeStartWithdrawn means a stop withdrew a start that was
	// still queued behind a stopped schema change, so it stays stopped.
	controlOutcomeStartWithdrawn = "start_withdrawn"
	// controlOutcomeNoChange means the apply is already where the command
	// would put it, so nothing was recorded.
	controlOutcomeNoChange = "no_change"
)

// Outcomes only cancel reports. Cancel waits a bounded time for the apply to
// end, so unlike the other commands it can say how the request settled; when
// the wait ends first it reports controlOutcomeRequested.
const (
	// controlOutcomeCancelled means the apply ended cancelled.
	controlOutcomeCancelled = "cancelled"
	// controlOutcomeTookEffect means the cancel ended every part still
	// running, and the apply ended in another state because a part had
	// already failed.
	controlOutcomeTookEffect = "took_effect"
	// controlOutcomeOvertaken means the apply ended on its own before the
	// cancel acted.
	controlOutcomeOvertaken = "overtaken"
	// controlOutcomeDeclined means the schema change declined the cancel and
	// keeps running. A cancel without --auto-approve that the running step
	// would decline is reported the same way, and is never sent.
	controlOutcomeDeclined = "declined"
)

// controlAck is the one document a control command prints with --json, so a
// script or agent reads what the command did rather than a sentence written
// for a person. A refusal prints no acknowledgement: main writes the refusal
// to stdout as the JSON error, with the server's code, and the command exits
// non-zero.
type controlAck struct {
	Operation   string `json:"operation"`
	ApplyID     string `json:"apply_id"`
	Database    string `json:"database,omitempty"`
	Environment string `json:"environment"`
	Outcome     string `json:"outcome"`
	// State is the apply's state when the command read it, before sending
	// the request. Empty when that read failed and the command went ahead.
	State string `json:"state,omitempty"`
	// EndState is the state the apply ended in while the command waited.
	// Only cancel waits.
	EndState string `json:"end_state,omitempty"`
	// Reason is why the schema change declined a cancel.
	Reason string `json:"reason,omitempty"`
}

// writeControlAck prints the acknowledgement for a control command.
func writeControlAck(operation string, flags ControlFlags, outcome, applyState string) error {
	return writeJSON(controlAck{
		Operation:   operation,
		ApplyID:     flags.ApplyID,
		Database:    flags.Database,
		Environment: flags.Environment,
		Outcome:     outcome,
		State:       applyState,
	})
}

// controlOutcomeFor maps the status an accepted control response carries to
// the acknowledgement outcome. A request that joined one already pending or
// under way recorded nothing new, so it is already_requested, not requested.
func controlOutcomeFor(status string) string {
	switch status {
	case apitypes.ControlStatusAlreadyRequested, apitypes.ControlStatusAlreadyInProgress:
		return controlOutcomeAlreadyRequested
	case apitypes.ControlStatusStartWithdrawn:
		return controlOutcomeStartWithdrawn
	default:
		return controlOutcomeRequested
	}
}

// progressState is the state a progress read reported, or empty when the read
// failed and the command went ahead without it.
func progressState(result *apitypes.ProgressResponse) string {
	if result == nil {
		return ""
	}
	return result.State
}
