package commands

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/state"
)

// RevertCmd triggers a revert for a completed schema change during the revert window.
type RevertCmd struct {
	ControlFlags
	JSON bool `help:"Print one JSON acknowledgement of the request instead of text"`
}

// Run executes the revert command.
func (cmd *RevertCmd) Run(g *Globals) error {
	return runRevertWindowCommand(g, &cmd.ControlFlags, cmd.JSON, revertWindowCommand{
		name: "revert", verb: "revert", loading: "Requesting revert...", call: client.CallRevertAPI,
		effect: "SchemaBot will undo this schema change",
	})
}

// SkipRevertCmd skips the revert window, finalizing a completed schema change.
type SkipRevertCmd struct {
	ControlFlags
	JSON bool `help:"Print one JSON acknowledgement of the request instead of text"`
}

// Run executes the skip-revert command.
func (cmd *SkipRevertCmd) Run(g *Globals) error {
	return runRevertWindowCommand(g, &cmd.ControlFlags, cmd.JSON, revertWindowCommand{
		name: "skip-revert", verb: "skip revert", loading: "Skipping revert window...", call: client.CallSkipRevertAPI,
		effect: "SchemaBot will close the revert window and make this schema change permanent",
	})
}

// revertWindowCommand is a control command that acts on an apply in its
// revert window: name is how the request and the JSON acknowledgement name
// it, verb how a refusal does, and effect what SchemaBot does once asked.
type revertWindowCommand struct {
	name, verb, loading, effect string
	call                        func(endpoint, environment, applyID string) (*apitypes.ControlResponse, error)
}

// runRevertWindowCommand refuses an apply that is not in its revert window,
// sends the request, and acknowledges it. When the apply's state cannot be
// read, the request goes ahead and the server decides.
func runRevertWindowCommand(g *Globals, flags *ControlFlags, jsonOut bool, c revertWindowCommand) error {
	if err := flags.RequireApplyID(); err != nil {
		return err
	}
	ep, err := flags.Resolve(g)
	if err != nil {
		return err
	}

	result, err := loadApplyProgress(ep, flags.ApplyID, !jsonOut)
	if notFound, ok := errors.AsType[*NotFoundError](err); ok {
		return notFound
	}
	if err == nil {
		populateControlDisplayFields(&flags.Database, result)
		if !state.IsState(result.State, state.Apply.RevertWindow) {
			return fmt.Errorf("cannot %s: apply is in state %q (expected revert_window)", c.verb, result.State)
		}
	} else {
		slog.Warn("could not verify apply state before "+c.name+", proceeding anyway",
			"apply_id", flags.ApplyID, "environment", flags.Environment, "error", err)
	}

	var resp *apitypes.ControlResponse
	err = withLoading(c.loading, !jsonOut, func() error {
		var callErr error
		resp, callErr = c.call(ep, flags.Environment, flags.ApplyID)
		return callErr
	})
	if err != nil {
		return fmt.Errorf("%s failed: %w", c.name, err)
	}

	if err := checkAccepted(controlResponseWrapper{resp}, c.name); err != nil {
		return err
	}
	if jsonOut {
		return writeControlAck(c.name, *flags, controlOutcomeFor(resp.Status), progressState(result))
	}
	target := formatControlTarget(flags.ApplyID, flags.Database, flags.Environment)
	title := strings.ToUpper(c.name[:1]) + c.name[1:]
	if resp.Status == apitypes.ControlStatusAlreadyRequested {
		fmt.Printf("%s already requested for %s — SchemaBot will finish the existing request\n", title, target)
	} else {
		fmt.Printf("%s requested for %s — %s\n", title, target, c.effect)
	}
	printWatchInstructions(flags.ApplyID, flags.Database, flags.Environment)
	return nil
}
