package commands

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
)

// PendingDropsCmd inspects the pending drops quarantine, which holds a dropped
// table's data until retention expires.
type PendingDropsCmd struct {
	List    PendingDropsListCmd    `cmd:"" default:"withargs" help:"List the tables held in the pending drops quarantine" group:"commands"`
	Restore PendingDropsRestoreCmd `cmd:"" help:"Rename a quarantined table back to the table it was dropped from" group:"commands"`
}

// PendingDropsListCmd lists the quarantined tables of a database's environment.
type PendingDropsListCmd struct {
	Database    string `short:"d" required:"" help:"Database name"`
	Environment string `short:"e" required:"" help:"Environment whose servers to read"`
	JSON        bool   `help:"Output as JSON"`
}

// Run executes the pending-drops list command.
func (cmd *PendingDropsListCmd) Run(g *Globals) error {
	ep, err := resolveEndpoint(g.Endpoint, g.Profile)
	if err != nil {
		return err
	}
	var resp *apitypes.PendingDropsResponse
	err = withLoading("Loading pending drops...", !cmd.JSON, func() error {
		var loadErr error
		resp, loadErr = client.ListPendingDrops(ep, cmd.Database, cmd.Environment)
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

// PendingDropsRestoreCmd renames a quarantined table back to its source.
type PendingDropsRestoreCmd struct {
	Copy        string `arg:"" help:"Drop ID or quarantined table name, as pending-drops lists it"`
	Database    string `short:"d" help:"Database name; needed only to restore by table name"`
	Environment string `short:"e" required:"" help:"Environment the table was dropped in"`
	JSON        bool   `help:"Output as JSON"`
}

// pendingDropIDPrefix starts every drop ID. No quarantined table name starts
// with it, since those start with the time the table was quarantined.
const pendingDropIDPrefix = "drop-"

// request builds the restore request, naming the copy by drop ID or by table
// name from the argument's shape.
func (cmd *PendingDropsRestoreCmd) request() (apitypes.PendingDropRestoreRequest, error) {
	req := apitypes.PendingDropRestoreRequest{Database: cmd.Database, Environment: cmd.Environment}
	if strings.HasPrefix(cmd.Copy, pendingDropIDPrefix) {
		req.DropID = cmd.Copy
		return req, nil
	}
	if cmd.Database == "" {
		return req, fmt.Errorf("restoring by table name needs -d <database>; pass the copy's drop ID to restore without it")
	}
	req.Table = cmd.Copy
	return req, nil
}

// Run executes the pending-drops restore command.
func (cmd *PendingDropsRestoreCmd) Run(g *Globals) error {
	ep, err := resolveEndpoint(g.Endpoint, g.Profile)
	if err != nil {
		return err
	}
	req, err := cmd.request()
	if err != nil {
		return err
	}
	var resp *apitypes.PendingDropRestoreResponse
	err = withLoading("Restoring "+cmd.Copy+"...", !cmd.JSON, func() error {
		var restoreErr error
		resp, restoreErr = client.RestorePendingDrop(ep, req)
		return restoreErr
	})
	if err != nil {
		return fmt.Errorf("restore pending drop: %w", err)
	}
	if cmd.JSON {
		return writeJSON(resp)
	}
	templates.WritePendingDropRestored(resp)
	return nil
}
