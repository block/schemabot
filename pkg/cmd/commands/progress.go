package commands

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// ProgressCmd watches schema change progress for a specific apply.
// Use "schemabot status -d <database> -e <env>" to check what's active on a database.
type ProgressCmd struct {
	ControlFlags
	Watch bool `short:"w" help:"Watch progress until completion" default:"true" negatable:""`
	JSON  bool `help:"Print one progress snapshot as JSON; never opens the watcher"`
}

// Run executes the progress command.
func (cmd *ProgressCmd) Run(ctx context.Context, g *Globals) error {
	if cmd.ApplyID == "" {
		return fmt.Errorf("apply_id is required (use '%s' to find active applies)", cliname.Command("status", "-d", "<database>"))
	}

	ep, err := g.Resolve()
	if err != nil {
		return err
	}

	// One read of the apply, which the server answers by its ID alone, tells
	// whether it exists and which environment it ran in. The watcher and the
	// resume hint name that environment when -e was omitted.
	var result *apitypes.ProgressResponse
	err = withLoading("Loading schema change progress...", !cmd.JSON, func() error {
		var loadErr error
		result, loadErr = client.GetProgress(ep, cmd.ApplyID)
		return loadErr
	})
	if serverHasNoSuchApply(err) {
		return applyNotFound(cmd.ApplyID)
	}
	if err != nil {
		return err
	}

	// The JSON snapshot carries the environment itself, so it adds no line.
	if !cmd.JSON {
		noteApplyEnvironmentMismatch(cmd.ApplyID, cmd.Environment, result.Environment)
	}

	// JSON is for a caller that reads the output, so it takes one snapshot.
	// The watcher is interactive, and its keys can stop the apply or run its
	// cutover. Without a terminal, as under an agent or in CI, the schema
	// change is followed as log lines until it settles instead.
	if cmd.Watch && !cmd.JSON {
		environment := cmd.Environment
		if environment == "" {
			environment = ui.TerminalSafeLine(result.Environment)
		}
		return followControlledApply(ctx, ep, cmd.ApplyID, environment)
	}

	if cmd.JSON {
		// A set of new objects reads as one row per statement, as it does in
		// the terminal view and the PR comment.
		result.Tables = presentation.ProgressRowsPerStatement(result.DatabaseType, result.ApplyID, result.Tables)
		return writeJSON(result)
	}

	data := templates.ParseProgressResponse(result)
	templates.WriteProgress(data)
	return nil
}
