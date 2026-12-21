package commands

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
)

// RollbackCmd rollbacks a database to its schema state before a specific apply.
type RollbackCmd struct {
	ApplyID      string        `arg:"" required:"" help:"Apply ID to rollback"`
	Environment  string        `short:"e" help:"Environment the apply ran in (required). If it is wrong, the refusal names the right one"`
	AutoApprove  bool          `short:"y" help:"Skip confirmation prompt" name:"auto-approve"`
	Watch        bool          `short:"w" help:"Watch progress until completion" default:"true" negatable:""`
	DeferCutover bool          `help:"Defer cutover until manual trigger" name:"defer-cutover"`
	AllowUnsafe  bool          `help:"Allow destructive changes (DROP TABLE, DROP COLUMN, etc.)" name:"allow-unsafe"`
	Output       OutputFormat  `short:"o" help:"Output format of the rollback's progress, as for apply" default:"interactive" enum:"interactive,log,json"`
	LogHeartbeat time.Duration `help:"Interval between progress heartbeats in log mode" default:"10s" name:"log-heartbeat"`
}

// Run executes the rollback command. Under -o json, stdout carries only the
// JSON answer, as for apply.
func (cmd *RollbackCmd) Run(ctx context.Context, g *Globals) error {
	return writeToTerminal(cmd.Output == OutputFormatJSON, func() error { return cmd.run(ctx, g) })
}

func (cmd *RollbackCmd) run(ctx context.Context, g *Globals) error {
	// Read from the format the operator chose, before the watch resolves it
	// for the terminal, so redirecting output never changes the deploy.
	deferDeploy := reviewsDeploy(false, cmd.Watch, cmd.Output)
	cmd.Output = cmd.Output.forTerminal(watchTerminal())
	ep, err := resolveControlFlags(g.Endpoint, g.Profile, cmd.ApplyID, cmd.Environment)
	if err != nil {
		return err
	}

	// Step 1: Generate rollback plan from the specified apply
	var planResult *apitypes.PlanResponse
	err = withLoading("Generating rollback plan...", cmd.Output != OutputFormatJSON, func() error {
		var planErr error
		planResult, planErr = client.CallRollbackPlanAPI(ep, cmd.ApplyID, cmd.Environment)
		return planErr
	})
	if err != nil {
		return applyNotFoundOr(cmd.ApplyID, err)
	}

	database := planResult.Database
	environment := planResult.Environment
	dbType := planResult.DatabaseType

	// Refuse while a schema change is already active on the target, exactly as
	// apply does.
	if err := refuseActiveSchemaChange(database, environment, cmd.Output, func() (*client.ActiveSchemaChange, error) {
		return client.CheckActiveSchemaChange(ep, database, environment)
	}); err != nil {
		return err
	}

	// Check for errors
	if len(planResult.Errors) > 0 {
		return planErrorsRefusal("rollback plan", planResult.Errors, cmd.Output)
	}

	// Check if there are any changes (DDL or VSchema)
	if !planResult.HasChanges() {
		if len(planResult.RollbackKeeps) == 0 && len(planResult.RollbackLeavesAlone) == 0 {
			fmt.Println("No changes. Schema is already at the original state.")
		} else {
			templates.WriteRollbackKeeps(planResult, cmd.ApplyID)
			templates.WriteRollbackLeavesAlone(planResult, cmd.ApplyID)
			fmt.Printf("\n%s\n", presentation.RollbackNothingElse)
		}
		if cmd.Output == OutputFormatJSON {
			return writeNoChangeJSON(noChangeAnswer{
				Database:            database,
				Environment:         environment,
				RollbackKeeps:       planResult.RollbackKeeps,
				RollbackKeepsPlanID: planResult.RollbackKeepsPlanID,
				RollbackLeavesAlone: planResult.RollbackLeavesAlone,
			})
		}
		return nil
	}
	// JSON output refuses a blocked or unsafe rollback before printing the
	// plan, as apply does, so a refused rollback's stdout is only the JSON
	// error: the error itself names each change it refuses.
	unsafeChanges := planResult.UnsafeChanges()
	retry := []string{"rollback", cmd.ApplyID, "-e", cmd.Environment, "--allow-unsafe"}
	if cmd.Output == OutputFormatJSON {
		if err := blockedPlanError("rollback", planResult, false); err != nil {
			return err
		}
		if len(unsafeChanges) > 0 && !cmd.AllowUnsafe {
			return &UnsafeChangesBlockedError{Summary: templates.UnsafeChangesBlockedSummary(unsafeChanges, retry)}
		}
	}
	templates.WriteRollbackPlan(planResult, cmd.ApplyID)
	// A rollback the engine refuses does not run, so what it would leave in
	// place is not listed; the refusal below names what no PR can undo.
	if !planResult.HasBlockedChanges() {
		templates.WriteRollbackRestores(planResult, cmd.ApplyID)
		templates.WriteRollbackEmptyTables(planResult)
		templates.WriteRollbackKeeps(planResult, cmd.ApplyID)
		templates.WriteRollbackLeavesAlone(planResult, cmd.ApplyID)
	}

	// A rollback plan gets the same execution verdicts as an apply plan, and
	// the server refuses to submit a blocked one, so it is refused here,
	// below the plan that shows the refused statement, before any prompt or
	// lock.
	if err := blockedPlanError("rollback", planResult, true); err != nil {
		templates.WriteBlockedChanges(templates.BlockedChangeNotices(planResult), presentation.RollbackBlockedChangesHeading, presentation.RollbackBlockedChangesRemedy)
		templates.WriteRejectedRollbackLabels(planResult)
		return err
	}

	// Unsafe changes need --allow-unsafe, exactly as for apply. Neither the
	// confirmation prompt nor -y stands in for it: a rollback that drops a table
	// is as destructive as an apply that does.
	if len(unsafeChanges) > 0 && !cmd.AllowUnsafe {
		templates.WriteUnsafeChangesBlocked(unsafeChanges, retry)
		return ErrSilent
	}
	if cmd.AllowUnsafe {
		templates.WriteUnsafeWarningAllowed(unsafeChanges, templates.UnsafeConsentAllowFlag)
	}

	// Show options if any flags are set
	templates.WriteOptions(cmd.DeferCutover, false)

	// Step 3: Prompt for confirmation (unless auto-approve)
	if !cmd.AutoApprove {
		confirmed, err := confirmAction(
			"\nDo you want to apply this rollback? Only 'yes' will be accepted: ",
			"\nRollback cancelled.",
		)
		if err != nil {
			return err
		}
		if !confirmed {
			return nil
		}
	}

	// Step 4: Acquire lock and apply the rollback

	// A Ctrl-C during planning or the prompt ends the command here, before
	// any lock is taken on the operator's behalf.
	if ctx.Err() != nil {
		return stoppedBeforeSubmit(ctx, "rollback")
	}

	owner := client.GenerateCLIOwner()

	var existingLock *client.LockInfo
	err = withLoading("Checking database lock...", cmd.Output != OutputFormatJSON, func() error {
		var lockErr error
		existingLock, lockErr = client.GetLock(ep, database, dbType)
		return lockErr
	})
	if err != nil {
		return fmt.Errorf("check lock: %w", err)
	}
	if existingLock != nil && existingLock.Owner != owner {
		templates.WriteLockConflict(templates.LockConflictData{
			Database:     database,
			DatabaseType: dbType,
			Owner:        existingLock.Owner,
			Repository:   existingLock.Repository,
			PullRequest:  existingLock.PullRequest,
			CreatedAt:    existingLock.CreatedAt,
		})
		return fmt.Errorf("database is locked")
	}

	var lockCreated bool
	var lockID int64
	err = withLoading("Acquiring database lock...", cmd.Output != OutputFormatJSON, func() error {
		acquired, created, lockErr := client.AcquireLock(ep, database, dbType, owner, "", 0)
		lockCreated, lockID = created, acquiredLockID(acquired)
		return lockErr
	})
	if errors.Is(err, client.ErrLockHeld) {
		return fmt.Errorf("database is locked by another user")
	}
	if client.ServerMayHaveActed(err) {
		return reportUnansweredLockAcquire(ep, database, dbType, owner, existingLock, cmd.Output != OutputFormatJSON, err)
	}
	if err != nil {
		return fmt.Errorf("acquire lock: %w", err)
	}
	templates.WriteLockAcquired(templates.LockData{
		Database:     database,
		DatabaseType: dbType,
		Owner:        owner,
	})

	fmt.Println("\nApplying rollback...")

	// A rollback has one plan, and it is the plan every member it runs on
	// runs: the server refuses to roll back an apply narrowed to one member,
	// pairs each member of a mirrored environment with this plan, and refuses
	// a rollout-wide rollback where members are planned on their own, since
	// none of them has a rollback plan. So showing this plan shows what runs
	// on every member, though not which members those are.
	applyID, err := applyAndWatch(ctx, ep, planResult, true, database, environment, owner, "", "rollback", lockID, cmd.DeferCutover, deferDeploy, false, cmd.AllowUnsafe, "", cmd.Watch, cmd.Output, cmd.LogHeartbeat)
	if err != nil && lockCreated && neverSubmitted(err) {
		return releaseUnsubmittedLock(ep, database, dbType, owner, lockID, err)
	}
	if err != nil {
		return err
	}
	// A rollback that only restores tables is stored already completed, so no
	// drive releases the lock when it finishes, and the lock this command took
	// is released here. applyAndWatch returns no apply ID for it.
	if applyID == "" && lockCreated {
		return releaseRestoreOnlyRollbackLock(ep, database, dbType, owner, lockID)
	}
	return nil
}

// releaseRestoreOnlyRollbackLock releases the lock this command took for a
// rollback that only restored tables. A lock already gone needs no release.
func releaseRestoreOnlyRollbackLock(ep, database, dbType, owner string, lockID int64) error {
	if lockID == 0 {
		templates.WriteLockKeptWithoutID(database, dbType)
		return nil
	}
	err := client.ReleaseLockIfUnused(ep, database, dbType, owner, lockID)
	if errors.Is(err, client.ErrLockNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("the rollback restored its tables, but releasing the lock on %s failed: %w", database, err)
	}
	templates.WriteLockReleased(database, dbType)
	return nil
}
