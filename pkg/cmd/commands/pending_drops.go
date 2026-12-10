package commands

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
)

// PendingDropsCmd inspects the pending drops quarantine, which holds a dropped
// table's data until retention expires.
type PendingDropsCmd struct {
	List PendingDropsListCmd `cmd:"" default:"withargs" help:"List the tables held in the pending drops quarantine" group:"commands"`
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
