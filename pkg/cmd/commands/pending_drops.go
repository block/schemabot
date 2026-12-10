package commands

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
)

// PendingDropsCmd inspects the pending drops quarantine, which holds a dropped
// table's data until retention expires, and restores tables from it.
type PendingDropsCmd struct {
	List    PendingDropsListCmd    `cmd:"" default:"withargs" help:"List the tables held in the pending drops quarantine" group:"commands"`
	Restore PendingDropsRestoreCmd `cmd:"" help:"Restore a dropped table from the quarantine by its drop ID" group:"commands"`
}

// PendingDropsListCmd lists the quarantined tables of a database's environment.
type PendingDropsListCmd struct {
	Database    string `short:"d" required:"" help:"Database name"`
	Environment string `short:"e" required:"" help:"Environment whose servers to read"`
	JSON        bool   `help:"Output as JSON"`
}

// Run executes the pending-drops list command.
func (cmd *PendingDropsListCmd) Run(ctx context.Context, g *Globals) error {
	ep, err := resolveEndpoint(g.Endpoint, g.Profile)
	if err != nil {
		return err
	}
	var resp *apitypes.PendingDropsResponse
	err = withLoading("Loading pending drops...", !cmd.JSON, func() error {
		var loadErr error
		resp, loadErr = client.ListPendingDrops(ctx, ep, cmd.Database, cmd.Environment)
		return loadErr
	})
	if err != nil {
		return fmt.Errorf("list pending drops: %w", err)
	}
	if cmd.JSON {
		return writeJSON(resp)
	}
	templates.WritePendingDrops(resp)
	return nil
}

// PendingDropsRestoreCmd renames every copy of a drop back to the table it was
// dropped from, on every target of the database whose apply dropped it.
type PendingDropsRestoreCmd struct {
	DropID      string `arg:"" name:"id" help:"Drop ID, as 'schemabot pending-drops' lists it"`
	Environment string `short:"e" required:"" help:"Environment the table was dropped in"`
	JSON        bool   `help:"Output as JSON"`
}

// Run executes the pending-drops restore command.
func (cmd *PendingDropsRestoreCmd) Run(ctx context.Context, g *Globals) error {
	ep, err := resolveEndpoint(g.Endpoint, g.Profile)
	if err != nil {
		return err
	}
	var resp *apitypes.PendingDropRestoreResponse
	err = withLoading("Restoring "+cmd.DropID+"...", !cmd.JSON, func() error {
		var restoreErr error
		resp, restoreErr = client.RestorePendingDrop(ctx, ep, apitypes.PendingDropRestoreRequest{Environment: cmd.Environment, DropID: cmd.DropID})
		return restoreErr
	})
	if err != nil {
		return fmt.Errorf("restore pending drop: %w", err)
	}
	if cmd.JSON {
		if err := writeJSON(resp); err != nil {
			return err
		}
	} else {
		templates.WritePendingDropRestore(resp)
	}
	// A partial restore fails in both modes, so a script cannot take it for
	// success.
	if !resp.Complete {
		return ErrSilent
	}
	return nil
}
