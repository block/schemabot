package commands

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// newWatchPoller builds the poller that reads the first progress snapshot of a
// watch. It is a variable so a test can drive its retries without real waits.
var newWatchPoller = newProgressPoller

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
	// resume hint name that environment when -e was omitted. A watch reads it
	// through the progress poller, so a transient failure is retried and
	// Ctrl-C cancels the read; a snapshot is one request.
	watching := cmd.Watch && !cmd.JSON
	showLoader := !cmd.JSON
	var result *apitypes.ProgressResponse
	err = withLoading("Loading schema change progress...", showLoader, func() error {
		var loadErr error
		if watching {
			poller := newWatchPoller(ctx, ep, cmd.ApplyID, cmd.Environment)
			result, loadErr = poller.next(func(r progressRetry) {
				if showLoader && loadingSpinnerTerminal() {
					if _, err := fmt.Fprint(loadingSpinnerWriter, "\r\033[2K"); err != nil {
						slog.Debug("could not clear the loading line before a retry notice", "error", err)
					}
				}
				printProgressRetry(r)
			})
			return loadErr
		}
		result, loadErr = client.GetProgressCtx(ctx, ep, cmd.ApplyID)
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
	if watching {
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
