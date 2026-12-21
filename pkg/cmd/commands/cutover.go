package commands

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// CutoverCmd triggers cutover for a deferred schema change.
type CutoverCmd struct {
	ControlFlags
	Watch    bool   `short:"w" help:"Watch progress until completion" default:"true" negatable:""`
	Override string `help:"Why this change can't wait. It lets the change through a freeze, or asks a freeze approver to, as the server's override policy says" name:"override"`
	JSON     bool   `help:"Print one JSON acknowledgement of the request instead of text. Implies --no-watch"`
}

// Run executes the cutover command.
func (cmd *CutoverCmd) Run(ctx context.Context, g *Globals) error {
	if err := cmd.RequireApplyID(); err != nil {
		return err
	}
	ep, err := cmd.Resolve(g)
	if err != nil {
		return err
	}

	// Check current state first
	result, err := loadApplyProgress(ep, cmd.ApplyID, !cmd.JSON)
	if notFound, ok := errors.AsType[*NotFoundError](err); ok {
		return notFound
	}
	if err == nil {
		populateControlDisplayFields(&cmd.Database, result)
		if state.IsState(result.State, state.Apply.Completed) {
			if cmd.JSON {
				return writeControlAck("cutover", cmd.ControlFlags, controlOutcomeNoChange, result.State)
			}
			fmt.Println("✓ Schema change already complete")
			tables := result.Tables
			if len(tables) > 0 {
				// The table names and DDL come from the schema files, so their
				// control runes are removed; the DDL keeps its line breaks.
				fmt.Println("Tables:")
				dialect := schema.DialectForDatabaseType(result.DatabaseType)
				for _, tbl := range tables {
					if tbl.DDL != "" {
						fmt.Printf("  %s:\n%s\n", ui.TerminalSafeLine(tbl.TableName), templates.IndentSQL(ui.TerminalSafe(ddl.FormatDDLForDialect(dialect, tbl.DDL)), "    "))
					}
				}
			}
			return nil
		}
	}

	// Trigger cutover
	var cutoverResult *apitypes.ControlResponse
	err = withLoading("Requesting cutover...", !cmd.JSON, func() error {
		var cutoverErr error
		cutoverResult, cutoverErr = client.CallCutoverAPIWithOverride(ep, cmd.Environment, cmd.ApplyID, cmd.Override)
		return cutoverErr
	})
	err = reportChangeGate(err, cmd.Environment, "cutover", strings.TrimSpace(cmd.Override) != "", cmd.JSON)
	if err != nil {
		return err
	}

	if err := checkAccepted(controlResponseWrapper{cutoverResult}, "cutover"); err != nil {
		return err
	}

	if cmd.JSON {
		return writeControlAck("cutover", cmd.ControlFlags, controlOutcomeFor(cutoverResult.Status), progressState(result))
	}
	switch cutoverResult.Status {
	case apitypes.ControlStatusAlreadyInProgress:
		fmt.Println("✓ Cutover already in progress.")
	case apitypes.ControlStatusAlreadyRequested:
		fmt.Println("✓ Cutover already requested.")
	default:
		fmt.Println("✓ Cutover requested successfully.")
	}
	fmt.Println("🔄 Cutting over...")

	if !cmd.Watch {
		printWatchInstructions(cmd.ApplyID, cmd.Database, cmd.Environment)
		return nil
	}

	// Watch progress until completion - cutover already triggered, so skip
	// waiting instructions. The progress read before the request tells the
	// watch whose cutover was requested.
	return watchAfterCutover(newProgressPoller(ctx, ep, cmd.ApplyID, cmd.Environment), result)
}
