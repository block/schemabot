package commands

import (
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/state"
)

// SkipRevertCmd skips the revert window, finalizing a completed schema change.
type SkipRevertCmd struct {
	ControlFlags
	JSON bool `help:"Print one JSON acknowledgement of the request instead of text"`
}

// Run executes the skip-revert command.
func (cmd *SkipRevertCmd) Run(g *Globals) error {
	if err := cmd.RequireApplyID(); err != nil {
		return err
	}
	ep, err := cmd.Resolve(g)
	if err != nil {
		return fmt.Errorf("resolve endpoint: %w", err)
	}

	// Check current state
	var result *apitypes.ProgressResponse
	err = withLoading("Loading schema change progress...", !cmd.JSON, func() error {
		var loadErr error
		result, loadErr = client.GetProgress(ep, cmd.ApplyID)
		return loadErr
	})
	if err == nil {
		populateControlDisplayFields(&cmd.Database, result)
		if !state.IsState(result.State, state.Apply.RevertWindow) {
			return fmt.Errorf("cannot skip revert: apply is in state %q (expected revert_window)", result.State)
		}
	} else {
		slog.Warn("could not verify apply state before skip-revert, proceeding anyway",
			"apply_id", cmd.ApplyID, "environment", cmd.Environment, "error", err)
	}

	var resp *apitypes.ControlResponse
	err = withLoading("Skipping revert window...", !cmd.JSON, func() error {
		var skipErr error
		resp, skipErr = client.CallSkipRevertAPI(ep, cmd.Environment, cmd.ApplyID)
		return skipErr
	})
	if err != nil {
		return fmt.Errorf("skip-revert failed: %w", err)
	}

	if err := checkAccepted(controlResponseWrapper{resp}, "skip-revert"); err != nil {
		return err
	}
	if cmd.JSON {
		outcome := controlOutcomeRequested
		if resp.Status == apitypes.ControlStatusAlreadyRequested {
			outcome = controlOutcomeAlreadyRequested
		}
		return writeControlAck("skip-revert", cmd.ControlFlags, outcome, progressState(result))
	}
	target := formatControlTarget(cmd.ApplyID, cmd.Database, cmd.Environment)
	if resp.Status == apitypes.ControlStatusAlreadyRequested {
		fmt.Printf("Skip-revert already requested for %s — SchemaBot will finish the existing request\n", target)
	} else {
		fmt.Printf("Skip-revert requested for %s — SchemaBot will close the revert window and make this schema change permanent\n", target)
	}
	printWatchInstructions(cmd.ApplyID, cmd.Database, cmd.Environment)
	return nil
}
