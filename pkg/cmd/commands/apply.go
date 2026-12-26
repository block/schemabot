package commands

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// ApplyCmd plans and applies schema changes.
type ApplyCmd struct {
	SchemaDir    string        `short:"s" required:"" help:"Schema directory with schemabot.yaml and .sql files" name:"schema_dir"`
	Environment  string        `short:"e" required:"" help:"Target environment"`
	Target       string        `help:"Plan and apply only this rollout member of the environment: its target, or deployment/target when the name is ambiguous" name:"target"`
	Shards       []string      `help:"Plan and apply the schema change on these shards of a sharded target first. Apply again without --shard to finish. Pass a comma-separated list or repeat the flag, written --shard=-80,80-c0 since a name can start with -" name:"shard"`
	Repository   string        `help:"Repository name (optional, for tracking)"`
	PullRequest  int           `help:"Pull request number (optional, for tracking)" name:"pull-request"`
	AutoApprove  bool          `short:"y" help:"Skip confirmation prompt" name:"auto-approve"`
	Watch        bool          `short:"w" help:"Watch progress until completion" default:"true" negatable:""`
	DeferCutover bool          `help:"Defer cutover until manual trigger (use '${cli_name} cutover')" name:"defer-cutover"`
	DeferDeploy  bool          `help:"Defer deploy until manual trigger (holds at waiting_for_deploy)" name:"defer-deploy"`
	SkipRevert   bool          `help:"Skip revert window after completion (Vitess only)" name:"skip-revert"`
	Branch       string        `help:"Reuse existing PlanetScale branch (syncs with main, skips branch creation)" name:"branch"`
	AllowUnsafe  bool          `help:"Allow destructive changes (DROP TABLE, DROP COLUMN, etc.)" name:"allow-unsafe"`
	Override     string        `help:"Why this change can't wait. It lets the change through a freeze, or asks a freeze approver to, as the server's override policy says" name:"override"`
	Force        bool          `help:"Force acquire lock (breaks existing lock from another owner, after asking you to confirm unless -y is given)"`
	Yield        bool          `help:"Release the lock once the apply has finished (kept while it is still running or stopped)"`
	NoLock       bool          `help:"Don't hold a database lock during the operation" name:"no-lock"`
	Output       OutputFormat  `short:"o" help:"Output format" default:"interactive" enum:"interactive,log,json"`
	LogHeartbeat time.Duration `help:"Interval between progress heartbeats in log mode" default:"10s" name:"log-heartbeat"`
}

// Run executes the apply command. Under -o json, stdout carries only the JSON
// answer: the plan, the lock lines and the prompt go to stderr, where the
// person at the terminal reads them.
func (cmd *ApplyCmd) Run(ctx context.Context, g *Globals) error {
	return writeToTerminal(cmd.Output == OutputFormatJSON, func() error { return cmd.run(ctx, g) })
}

func (cmd *ApplyCmd) run(ctx context.Context, g *Globals) error {
	// Read from the format the operator chose, before the watch resolves it
	// for the terminal, so redirecting output never changes the deploy.
	deferDeploy := reviewsDeploy(cmd.DeferDeploy, cmd.Watch, cmd.Output)
	cmd.Output = cmd.Output.forTerminal(watchTerminal())
	if cmd.NoLock && cmd.Force {
		return fmt.Errorf("--force requires locking to break an existing lock. Remove --no-lock to use it")
	}
	if cmd.NoLock && cmd.Yield {
		return fmt.Errorf("--yield requires locking to release after completion. Remove --no-lock to use it")
	}
	shards, err := normalizeShardNames(cmd.Shards)
	if err != nil {
		return err
	}
	cmd.Shards = shards
	if err := refuseShardsOfPullRequest("apply", cmd.Environment, cmd.Shards, cmd.Repository, cmd.PullRequest); err != nil {
		return err
	}

	// Load config from schema directory
	cfg, err := LoadCLIConfig(cmd.SchemaDir)
	if err != nil {
		return err
	}

	fromProject, err := g.applyProjectProfile(cfg)
	if err != nil {
		return err
	}
	if fromProject && cmd.Output != OutputFormatJSON {
		writeProjectProfile(os.Stdout, g.Profile)
	}

	ep, err := resolveEndpoint(g.Endpoint, g.Profile)
	if err != nil {
		return err
	}

	// Generate owner for locking (used later if we have changes to apply)
	owner := client.GenerateCLIOwner()

	// Check for existing active schema change. A rollout-wide apply asks about
	// the whole database and environment before planning. A targeted apply
	// reserves only its member's deployment, which is known once the plan
	// resolves the member, so it asks after planning, below, about that
	// deployment alone: members of a targets list share one deployment, and one
	// running on another deployment does not conflict with it.
	if cmd.Target == "" {
		if err := refuseActiveSchemaChange(cfg.Database, cmd.Environment, cmd.Output, func() (*client.ActiveSchemaChange, error) {
			return client.CheckActiveSchemaChange(ep, cfg.Database, cmd.Environment)
		}); err != nil {
			return err
		}
	}

	// Step 1: Generate plan
	var planResult *apitypes.PlanResponse
	var ignoredNamespaces []string
	err = withLoading("Generating schema change plan...", cmd.Output != OutputFormatJSON, func() error {
		var planErr error
		planResult, ignoredNamespaces, planErr = client.CallPlanAPIForTarget(ep, cfg.Database, cfg.Type, cmd.Environment, cfg.SchemaDir, cmd.Repository, cmd.PullRequest, cfg.PlanExclusions(),
			// The apply refuses the members its rollout lists as needing
			// attention or as refused, and shows every member's plan before
			// it prompts.
			storage.GroupsEngineExecution(cfg.Type, cmd.DeferCutover), client.PlanNarrowing{Target: cmd.Target, Shards: cmd.Shards}, true)
		return planErr
	})
	if err != nil {
		return err
	}
	if cmd.Output != OutputFormatJSON {
		templates.WriteIgnoredNamespaces(ignoreNamespacesDisclosure(cfg.IgnoreNamespaces, cmd.Environment, ignoredNamespaces, planResult))
	}

	// Validate engine-specific options
	if cmd.SkipRevert && planResult.Engine != "" && !state.IsPlanetScaleEngine(planResult.Engine) {
		return fmt.Errorf("--skip-revert is only supported for Vitess/PlanetScale databases")
	}
	if cmd.DeferDeploy && planResult.Engine != "" && !state.IsPlanetScaleEngine(planResult.Engine) {
		return fmt.Errorf("--defer-deploy is only supported for Vitess/PlanetScale databases")
	}
	if cmd.Branch != "" && planResult.Engine != "" && !state.IsPlanetScaleEngine(planResult.Engine) {
		return fmt.Errorf("--branch is only supported for Vitess/PlanetScale databases")
	}
	if err := validateBranchFlag(cmd.Branch); err != nil {
		return err
	}

	// Check for errors
	if len(planResult.Errors) > 0 {
		return planErrorsRefusal("plan", planResult.Errors, cmd.Output)
	}

	// An apply runs on every member of a rollout, and one the server could
	// not plan has no plan to run, so the apply is refused before it starts.
	if rollout := planResult.WholeRollout(); rollout != nil && len(rollout.Attention) > 0 {
		if cmd.Output == OutputFormatJSON {
			// JSON output prints no member list, so the error itself names
			// each member and what it needs.
			return fmt.Errorf("%d of %d rollout members cannot be applied as planned. Resolve each one, then apply again: %s", len(rollout.Attention), rollout.Members, rolloutAttentionSummary(rollout.Attention))
		}
		templates.WriteRolloutAttention(templates.RolloutNoun(rollout), rollout.Attention)
		return fmt.Errorf("%d of %d rollout members cannot be applied as planned. Resolve each one listed above, then apply again", len(rollout.Attention), rollout.Members)
	}

	// Check if there are any changes (DDL or VSchema) on any rollout member
	if !planResult.RolloutHasChanges() {
		fmt.Println("No changes. Your schema is up-to-date.")
		writeNarrowedTo(planResult)
		// Apply returns here without rendering a plan body, so this is the one
		// place an operator whose target has nothing to reconcile learns which
		// live tables the plan was not shown. Every other path reaches the
		// body, which discloses them on both of its own branches.
		if cmd.Output == OutputFormatJSON {
			return writeNoChangeJSON(noChangeAnswer{Database: cfg.Database, Environment: cmd.Environment})
		}
		templates.WriteExemptTables(planResult.ExemptTables, cmd.Environment)
		writeUnmatchedDropTables(planResult)
		return nil
	}

	// An apply that spans several deployments, one of them with several
	// targets, is refused by apply creation whatever its flags; refusing it
	// here, before the prompt and the lock, leaves nothing held. A rollout
	// already up to date has nothing to apply, so it says so above instead,
	// and an apply that confirms convergence stays a no-op.
	if rollout := planResult.WholeRollout(); rollout != nil && rollout.ShapeRefusal != "" {
		return errors.New(rollout.ShapeRefusal)
	}

	// Each target of a multi-target rollout cuts over as its table finishes,
	// so the server refuses --defer-cutover there; refusing it before the
	// prompt saves confirming an apply that will not start.
	if rollout := planResult.WholeRollout(); cmd.DeferCutover && rollout != nil && rollout.MultiTarget {
		return fmt.Errorf("--defer-cutover is not supported on an apply to more than one target. Apply again without --defer-cutover, or apply one target with --target")
	}

	// A targeted apply's preflight: the plan has resolved its member, and has
	// work that would conflict with a schema change on that deployment.
	if cmd.Target != "" {
		if err := refuseActiveSchemaChange(cfg.Database, cmd.Environment, cmd.Output, func() (*client.ActiveSchemaChange, error) {
			return client.CheckActiveSchemaChangeOnDeployment(ep, cfg.Database, cmd.Environment, planResult.Deployment)
		}); err != nil {
			return err
		}
	}

	// The primary is not listed among rollout member refusals. Its engine's
	// blocked verdict also refuses single-target and narrowed applies, and no
	// unsafe opt-in makes it executable. It is checked before the member
	// refusals, whose remedy is a rerun of the rollout that this verdict would
	// refuse after those members had already changed.
	if err := blockedPlanError("apply", planResult, cmd.Output != OutputFormatJSON); err != nil {
		if cmd.Output != OutputFormatJSON {
			// The refused statement is shown before the refusal, since the
			// remedy, whichever the reason names, starts with reading it.
			OutputPlanResult(planResult, cfg.Database, cmd.Environment, cfg.SchemaDir, true)
			writeNarrowedTo(planResult)
		}
		return err
	}

	// The server lists the members whose own plans apply creation refuses in
	// an apply of the whole rollout from the API, whatever the flags: an
	// unsafe change the primary's plan does not carry, a direct-execution
	// change, or work an apply created from the primary's plan has no place
	// for. Asking for consent here would ask for something the apply cannot
	// act on, so the apply is refused before it locks or prompts, and each
	// member is named with the narrowed apply that runs it under its own plan.
	if rollout := planResult.WholeRollout(); rollout != nil && len(rollout.Refused) > 0 {
		if cmd.Output == OutputFormatJSON {
			// JSON output prints no member list, so the error itself names
			// each refused member, why, and the narrowed apply that runs it.
			return fmt.Errorf("an apply of the whole rollout cannot run the plan of %d of %d rollout members: %s", len(rollout.Refused), rollout.Members, rolloutRefusalSummary(rollout.Refused, cmd.Environment, cfg.SchemaDir))
		}
		return blockRolloutApplyRefused(planResult, rollout, cfg.Database, cmd.Environment, cfg.SchemaDir)
	}

	// Check for unsafe changes
	if len(planResult.RolloutUnsafeChanges()) > 0 && !cmd.AllowUnsafe {
		return blockUnsafeApply(planResult, cfg.Database, cmd.Environment, cfg.SchemaDir, cmd.Target, cmd.Override, cmd.Output)
	}

	// lockBefore is the lock this command saw held before it sent the
	// acquire, which tells a lock it took apart from one its owner already
	// held when the acquire gets no answer.
	var lockBefore *client.LockInfo

	// Check lock availability before showing plan (unless --force will break it anyway or --no-lock skips locking)
	if !cmd.NoLock && !cmd.Force {
		var existingLock *client.LockInfo
		err := withLoading("Checking database lock...", cmd.Output != OutputFormatJSON, func() error {
			var lockErr error
			existingLock, lockErr = client.GetLock(ep, cfg.Database, cfg.Type)
			return lockErr
		})
		if err != nil {
			return fmt.Errorf("check lock: %w", err)
		}
		if existingLock != nil && existingLock.Owner != owner {
			return refuseHeldLock(cfg.Database, cfg.Type, existingLock)
		}
		lockBefore = existingLock
	}

	// takeover is the lock another owner held when --force looked, before the
	// plan and the prompt. The prompt names it and its answer covers only it.
	// It stays nil under -y, which asks nothing, and when no other owner holds
	// the lock.
	var takeover *client.LockInfo
	if cmd.Force && !cmd.AutoApprove {
		var held *client.LockInfo
		err := withLoading("Checking database lock...", cmd.Output != OutputFormatJSON, func() error {
			var lockErr error
			held, lockErr = client.GetLock(ep, cfg.Database, cfg.Type)
			return lockErr
		})
		if err != nil {
			return fmt.Errorf("check lock: %w", err)
		}
		if heldByAnotherOwner(held, owner) {
			if !stdinIsTerminal() {
				return errLockTakeoverNeedsApproval(cfg.Database, cfg.Type, held, "nothing was applied", "take it over")
			}
			if held.ID < 1 {
				return errLockTakeoverUnidentified(cfg.Database, cfg.Type, held, "nothing was applied", "take it over")
			}
			takeover = held
		}
	}

	// Step 2: Show the plan
	OutputPlanResult(planResult, cfg.Database, cmd.Environment, cfg.SchemaDir, true)
	writeNarrowedTo(planResult)

	// Show unsafe warning if --allow-unsafe was used
	if cmd.AllowUnsafe {
		templates.WriteUnsafeWarningAllowed(planResult.RolloutUnsafeChanges(), templates.UnsafeConsentAllowFlag)
	}

	// Show options if any flags are set
	templates.WriteOptions(cmd.DeferCutover, cmd.SkipRevert)

	// Step 3: Prompt for confirmation (unless auto-approve)
	if !cmd.AutoApprove {
		prompt, cancelMsg := templates.ApplyPrompt, "\nApply cancelled."
		if takeover != nil {
			templates.WriteLockTakeoverWarning(lockHolderData(cfg.Database, cfg.Type, takeover), templates.ApplyTakeoverConsequence)
			prompt, cancelMsg = templates.ApplyTakeoverPrompt, "\nApply cancelled. The lock was not changed."
		}
		confirmed, err := confirmAction(prompt, cancelMsg)
		if err != nil {
			return err
		}
		if !confirmed {
			return nil
		}
	}

	// Step 4: Acquire lock and apply the plan

	// A Ctrl-C during planning or the prompt ends the command here, before
	// any lock is taken or released on the operator's behalf.
	if ctx.Err() != nil {
		return stoppedBeforeSubmit(ctx, "apply")
	}

	// lockCreated is set when this command's acquire took the lock rather than
	// finding it already held under this owner, so only a lock this command
	// took is released when its apply is never submitted.
	var lockCreated bool
	// lockID is the lock row the acquire reported, which every release this
	// command sends names, so it never removes a lock it did not take or one
	// an apply still runs under. It is zero from a server that does not
	// report it.
	var lockID int64
	if !cmd.NoLock {
		// If --force, break any existing lock first
		if cmd.Force {
			var existingLock *client.LockInfo
			err := withLoading("Checking database lock...", cmd.Output != OutputFormatJSON, func() error {
				var lockErr error
				existingLock, lockErr = client.GetLock(ep, cfg.Database, cfg.Type)
				return lockErr
			})
			if err != nil {
				return fmt.Errorf("check existing lock: %w", err)
			}
			if heldByAnotherOwner(existingLock, owner) {
				// The operator confirmed the lock shown at the prompt. A
				// different lock now is one they were never shown.
				if !cmd.AutoApprove && !sameLockHeld(takeover, existingLock) {
					return errLockChangedSincePrompt(cfg.Database, cfg.Type, existingLock)
				}
				err := withLoading("Releasing database lock...", cmd.Output != OutputFormatJSON, func() error {
					return client.ForceReleaseLock(ep, cfg.Database, cfg.Type, existingLock.ID)
				})
				if errors.Is(err, client.ErrLockReplaced) {
					return errLockReplacedSinceChecked(ep, cfg.Database, cfg.Type, "nothing was applied", cmd.Output != OutputFormatJSON, err)
				}
				if err != nil {
					return fmt.Errorf("force release lock: %w", err)
				}
				templates.WriteLockForceReleased(cfg.Database, cfg.Type, existingLock.Owner)
				existingLock = nil
			}
			lockBefore = existingLock
		}

		// Acquire the lock
		// answered is the lock the server answered with: the lock taken, or,
		// when another owner holds the database, that owner's lock.
		var answered *client.LockInfo
		err = withLoading("Acquiring database lock...", cmd.Output != OutputFormatJSON, func() error {
			var created bool
			var lockErr error
			answered, created, lockErr = client.AcquireLock(ep, cfg.Database, cfg.Type, owner, cmd.Repository, cmd.PullRequest)
			lockCreated, lockID = created, acquiredLockID(answered)
			return lockErr
		})
		if errors.Is(err, client.ErrLockHeld) {
			return refuseHeldLock(cfg.Database, cfg.Type, answered)
		}
		if client.ServerMayHaveActed(err) {
			return reportUnansweredLockAcquire(ep, cfg.Database, cfg.Type, owner, lockBefore, cmd.Output != OutputFormatJSON, err)
		}
		if err != nil {
			return fmt.Errorf("acquire lock: %w", err)
		}
		templates.WriteLockAcquired(templates.LockData{
			Database:     cfg.Database,
			DatabaseType: cfg.Type,
			Owner:        owner,
		})
	}

	fmt.Println("\nApplying changes...")

	// The plan shown above is the plan of every rollout member, grouped by
	// what each runs. Members the server listed as refused were turned away
	// before the prompt; a member whose own plan apply creation refuses
	// without having listed it is refused by POST /api/apply instead.
	applyID, err := applyAndWatch(ctx, ep, planResult, true, cfg.Database, cmd.Environment, owner, cmd.Override, "apply", lockID, cmd.DeferCutover, deferDeploy, cmd.SkipRevert, cmd.AllowUnsafe, cmd.Branch, cmd.Watch, cmd.Output, cmd.LogHeartbeat)
	if err != nil {
		if lockCreated && neverSubmitted(err) {
			return releaseUnsubmittedLock(ep, cfg.Database, cfg.Type, owner, lockID, err)
		}
		if cmd.Yield && !cmd.NoLock && applyID != "" {
			return errors.Join(err, yieldLock(ep, cfg.Database, cfg.Type, owner, cmd.Environment, applyID, lockID))
		}
		return err
	}

	if cmd.Yield && !cmd.NoLock {
		return yieldLock(ep, cfg.Database, cfg.Type, owner, cmd.Environment, applyID, lockID)
	}

	return nil
}

// shouldYieldLock reports whether --yield may release the database lock. The
// parent must have settled, and so must every operation and table under it: a
// settled parent is not proof its work stopped. A rollout projects cancelled as
// soon as one deployment's operation is cancelled, one failed task fails its
// operation while a sibling task keeps copying, and a stopped operation can be
// started again. A failed parent with no operation rows at all offers no proof
// either way and keeps the lock.
func shouldYieldLock(progress *apitypes.ProgressResponse) bool {
	if !state.IsState(progress.State, state.SettledApplyStates...) {
		return false
	}
	if state.IsState(progress.State, state.Apply.Failed) && len(progress.Operations) == 0 {
		return false
	}
	return childWorkSettled(progress)
}

// childWorkSettled reports whether every operation and table row under the
// apply has reached a state that no driver will write again.
func childWorkSettled(progress *apitypes.ProgressResponse) bool {
	for _, operation := range progress.Operations {
		if !state.IsState(operation.State, state.SettledApplyStates...) {
			return false
		}
	}
	for _, table := range progress.Tables {
		if !state.IsTerminalTaskState(table.Status) {
			return false
		}
	}
	return true
}

// yieldLock releases the database lock for --yield once the apply has settled.
// It reads the apply's state from the server rather than trusting how the
// command got here: an unwatched apply, a stopped one, and a watch the operator
// left all return without the apply having finished. Anything that is not a
// settled state keeps the lock and says how to release it later.
//
// The release names the lock row the acquire reported (lockID), and the
// server releases it only while no apply that can still change runs under it.
// This command's own apply has settled by then, so the condition keeps the
// lock only for an apply another command of the same owner started under the
// same row, and a row taken again since is left alone. A server that reported
// no row ID leaves no safe release, so the lock is kept. A release whose
// result is unknown (see lockReleaseOutcomeUnknown) may have removed the lock,
// so the operator is told it may still be held instead of that it was kept.
func yieldLock(ep, database, dbType, owner, environment, applyID string, lockID int64) error {
	if applyID == "" {
		templates.WriteLockKept(database, dbType, "the server returned no apply ID to check")
		return fmt.Errorf("release lock for %s: the server returned no apply ID", database)
	}
	progress, err := client.GetProgress(ep, applyID)
	if err != nil {
		templates.WriteLockKept(database, dbType, fmt.Sprintf("the state of apply %s could not be read (%v)", applyID, err))
		return fmt.Errorf("read apply %s before releasing lock for %s: %w", applyID, database, err)
	}
	if !shouldYieldLock(progress) {
		templates.WriteLockKept(database, dbType, lockKeptReason(applyID, environment, progress))
		return nil
	}
	if lockID == 0 {
		templates.WriteLockKeptWithoutID(database, dbType)
		return nil
	}
	err = client.ReleaseLockIfUnused(ep, database, dbType, owner, lockID)
	if inUse, ok := errors.AsType[*client.LockInUseError](err); ok {
		templates.WriteLockInUse(database, dbType, inUse.Holder.ApplyID, inUse.Holder.State, inUse.Holder.Environment)
		return nil
	}
	if errors.Is(err, client.ErrLockReplaced) {
		templates.WriteLockReplaced(database, dbType)
		return nil
	}
	// Someone else released the lock, or it is held under another owner now:
	// either way this command has nothing to release, and the apply it ran
	// settled, so this is not a failure.
	if errors.Is(err, client.ErrLockNotFound) {
		templates.WriteUnsubmittedLockAlreadyReleased(database, dbType)
		return nil
	}
	if errors.Is(err, client.ErrLockNotOwned) {
		templates.WriteLockHeldByAnotherOwner(database, dbType)
		return nil
	}
	if lockReleaseOutcomeUnknown(err) {
		templates.WriteLockReleaseUnknown(database, dbType)
		return fmt.Errorf("release lock for %s: %w", database, err)
	}
	if err != nil {
		templates.WriteLockKept(database, dbType, fmt.Sprintf("the server did not release it (%v)", err))
		return fmt.Errorf("release lock for %s: %w", database, err)
	}
	templates.WriteLockReleased(database, dbType)
	return nil
}

// acquiredLockID returns the lock row ID a lock acquire reported, or zero
// when it reported no lock or a server too old to report the ID answered.
func acquiredLockID(lock *client.LockInfo) int64 {
	if lock == nil {
		return 0
	}
	return lock.ID
}

// refuseHeldLock refuses an apply or rollback because another owner holds the
// database lock. It shows who holds it, when held names the lock, and returns
// the refusal, which carries that lock for JSON output.
func refuseHeldLock(database, dbType string, held *client.LockInfo) error {
	if held == nil {
		return &DatabaseLockedError{Database: database}
	}
	templates.WriteLockConflict(templates.LockConflictData{
		Database:     database,
		DatabaseType: dbType,
		Owner:        held.Owner,
		Repository:   held.Repository,
		PullRequest:  held.PullRequest,
		CreatedAt:    held.CreatedAt,
	})
	return &DatabaseLockedError{Database: database, Lock: held}
}

// lockKeptReason says why --yield kept the lock for an apply that
// shouldYieldLock rejected: the parent has not settled, or it has but a
// deployment or table under it is still able to write. The settled cases point
// at the progress command so the operator can see which row is still moving
// before deciding to unlock.
func lockKeptReason(applyID, environment string, progress *apitypes.ProgressResponse) string {
	applyState := state.NormalizeState(progress.State)
	switch {
	case state.IsState(applyState, state.Apply.Stopped):
		return fmt.Sprintf("apply %s is stopped and can still be resumed", applyID)
	case state.IsState(applyState, state.NoActiveChange):
		return fmt.Sprintf("the server reported no state for apply %s", applyID)
	case state.IsState(applyState, state.Apply.Failed) && len(progress.Operations) == 0:
		return fmt.Sprintf("apply %s is failed and the server reported no deployment rows to check (see %s)",
			applyID, templates.ProgressCommand(applyID, environment))
	case state.IsState(applyState, state.SettledApplyStates...):
		return fmt.Sprintf("apply %s is %s, but not every deployment and table under it has stopped yet (see %s)",
			applyID, applyState, templates.ProgressCommand(applyID, environment))
	default:
		return fmt.Sprintf("apply %s has not finished (state: %s)", applyID, applyState)
	}
}

// OutputFormat specifies how progress output is rendered during apply watch.
//
// Three modes are available:
//
//   - interactive (default): Full-screen TUI with progress bars, spinners, and
//     keyboard controls (stop, cutover). Requires a TTY; without one on
//     stdin and stdout, the command uses log instead. Provides a
//     rich, real-time view of progress. Best when a human is watching — local
//     development, production operations, etc.
//
//   - log: Structured logfmt lines (timestamp + key=value pairs).
//     Emits on state transitions (started, completed, failed, cutover,
//     stopped) and periodic heartbeats for tables copying rows (default
//     10s, configurable via --log-heartbeat). First heartbeat fires after
//     2s for quick feedback. Small/instant tables only get start and
//     complete lines. Each line includes apply_id and task_id for
//     correlation. Best for CI, server logs, and non-TTY environments.
//
//     Example:
//
//     2026-03-18T10:00:01Z apply_id=apply-abc msg="Table started" table=users ...
//     2026-03-18T10:00:03Z apply_id=apply-abc msg="Copying rows" table=orders progress=12% ...
//     2026-03-18T10:00:13Z apply_id=apply-abc msg="Copying rows" table=orders progress=45% ...
//     2026-03-18T10:01:30Z apply_id=apply-abc msg="Apply completed" duration=1m29s succeeded=3 failed=0
//
//   - json: One JSON object per poll. Includes full state for programmatic
//     consumption. Best for scripts and tooling that parse output.
type OutputFormat string

const (
	OutputFormatInteractive OutputFormat = "interactive"
	OutputFormatLog         OutputFormat = "log"
	OutputFormatJSON        OutputFormat = "json"
)

// interactive reports whether the format opens the interactive watcher. Every
// format other than log and json does, including the empty format of a
// command built without its flag default, so the watcher and the options sent
// with the apply read a format the same way.
func (f OutputFormat) interactive() bool {
	return f != OutputFormatLog && f != OutputFormatJSON
}

// watchTerminal reports whether a person is at a terminal to drive the
// interactive watcher, which reads keys from stdin and redraws stdout. It is
// a variable that tests can stand in for.
var watchTerminal = func() bool { return ui.IsTerminal(os.Stdin) && ui.IsTerminal(os.Stdout) }

// forTerminal is the format a command follows progress in. The interactive
// watcher needs a terminal on stdin and stdout, so without one, as under an
// agent, in CI, or with output sent to a file, progress follows as log lines,
// as -o log does, rather than failing once the change has started.
func (f OutputFormat) forTerminal(hasTerminal bool) OutputFormat {
	if f.interactive() && !hasTerminal {
		return OutputFormatLog
	}
	return f
}

// reviewsDeploy reports whether a PlanetScale apply holds its deploy request
// for review: when the operator asks with --defer-deploy, or watches in the
// interactive watcher, which shows the deploy request and deploys on a key.
// It reads the format the operator chose, not the one the watch falls back to
// without a terminal, so a redirected stdout still holds the deploy for
// review. Deploying without review is an explicit choice: -o log, -o json, or
// --no-watch.
func reviewsDeploy(deferDeploy, watch bool, chosen OutputFormat) bool {
	return deferDeploy || (watch && chosen.interactive())
}

// followControlledApply follows the apply a control command acted on: in the
// interactive watcher at a terminal, or as log lines without one.
func followControlledApply(ctx context.Context, endpoint, applyID, environment string) error {
	return WatchApplyProgressWithFormat(ctx, endpoint, applyID, environment, true, OutputFormatInteractive.forTerminal(watchTerminal()), 0)
}

// WatchApplyProgressWithFormat polls the progress API by apply ID with the
// specified output format. logHeartbeat controls the interval between progress
// heartbeats in log mode (0 = default 10s).
func WatchApplyProgressWithFormat(ctx context.Context, endpoint, applyID, environment string, allowControlActions bool, format OutputFormat, logHeartbeat time.Duration) error {
	// Use log format for CI/server environments
	if format == OutputFormatLog {
		if logHeartbeat <= 0 {
			logHeartbeat = logHeartbeatDefault
		}
		return watchApplyProgressLog(newProgressPoller(ctx, endpoint, applyID, environment), logHeartbeat)
	}
	if format == OutputFormatJSON {
		return watchApplyProgressJSON(newProgressPoller(ctx, endpoint, applyID, environment))
	}

	// Interactive format: use Bubbletea TUI
	return watchControlledApply(endpoint, applyID, environment, allowControlActions)
}

// cutoverWatch tracks whether the cutover an operator requested has taken
// effect, so the watch can tell an apply that waits for the next deployment
// from one that has not yet acted on the request.
type cutoverWatch struct {
	// requestedFor is the member whose cutover was next when it was
	// requested, empty while it is not known.
	requestedFor string
	// started is set once the apply has been seen cutting over or past its
	// cutover.
	started bool
	// requestBefore is the apply's cutover request as read before this one
	// was sent, nil when there was none or it was not read.
	requestBefore *apitypes.ControlRequestOutcome
	// pendingRevision is the revision of the cutover request last seen
	// pending, nil until one is seen.
	pendingRevision *int64
	// revertWindowShown is set once the revert window's commands have been
	// printed.
	revertWindowShown bool
}

// newCutoverWatch starts a watch from before, the apply's progress read just
// before the request, or nil when it could not be read. An apply already
// cutting over then counts as started.
func newCutoverWatch(before *apitypes.ProgressResponse) *cutoverWatch {
	w := &cutoverWatch{}
	if before != nil {
		w.requestedFor = nextCutoverMember(before)
		if req := before.ControlRequest(string(storage.ControlOperationCutover)); req != nil {
			reqBefore := *req
			w.requestBefore = &reqBefore
		}
		w.observe(before)
	}
	return w
}

// refusal returns the cutover request the apply refused when it is the one
// this watch follows, or nil. A request seen pending is this watch's only at
// that revision: a later revision is a cutover someone else asked for after
// this one settled. With none seen pending, the request is this watch's unless
// it is the settled request already there before this one was sent.
func (w *cutoverWatch) refusal(result *apitypes.ProgressResponse) *apitypes.ControlRequestOutcome {
	req := result.ControlRequest(string(storage.ControlOperationCutover))
	if req == nil || req.Status != string(storage.ControlRequestFailed) {
		return nil
	}
	if w.pendingRevision != nil {
		if req.Revision != *w.pendingRevision {
			return nil
		}
		return req
	}
	if b := w.requestBefore; b != nil && b.Status != string(storage.ControlRequestPending) && req.Revision <= b.Revision {
		return nil
	}
	return req
}

// observe records what one poll shows about the requested cutover. Without a
// read from before the request, the member whose cutover was requested is the
// one next while the request is still pending, since the drive has not yet
// acted on it.
func (w *cutoverWatch) observe(result *apitypes.ProgressResponse) {
	if cutoverRequestPending(result) {
		if w.requestedFor == "" {
			w.requestedFor = nextCutoverMember(result)
		}
		revision := result.ControlRequest(string(storage.ControlOperationCutover)).Revision
		w.pendingRevision = &revision
	}
	if state.IsState(result.State, state.Apply.CuttingOver, state.Apply.RevertWindow, state.Apply.SkippingRevert) {
		w.started = true
	}
}

// nextTurnWaiting reports whether the apply waits on the operator again
// because the requested cutover has taken effect. Three things must hold:
//   - The apply waits on the operator: its next deploy request is ready, or
//     it waits for a cutover the operator runs, which only an apply started
//     with --defer-cutover does. Without it SchemaBot runs the next cutover
//     itself, so the watch follows it.
//   - The cutover request is no longer pending. One request releases every
//     member free to cut over and stays pending until each of them has, so a
//     member that finished first does not end the watch early.
//   - The apply was seen cutting over since the request, or the member whose
//     cutover is next is another than the one requested, which catches a
//     cutover that finished between two polls.
func (w *cutoverWatch) nextTurnWaiting(result *apitypes.ProgressResponse) bool {
	waitsOnOperator := state.IsState(result.State, state.Apply.WaitingForDeploy) ||
		(state.IsState(result.State, state.Apply.WaitingForCutover) && result.Options["defer_cutover"] == "true")
	if !waitsOnOperator || cutoverRequestPending(result) {
		return false
	}
	next := nextCutoverMember(result)
	return w.started || (w.requestedFor != "" && next != "" && next != w.requestedFor)
}

// cutoverRequestPending reports whether the apply's cutover request is still
// waiting for the schema change to act on it.
func cutoverRequestPending(result *apitypes.ProgressResponse) bool {
	req := result.ControlRequest(string(storage.ControlOperationCutover))
	return req != nil && req.Status == string(storage.ControlRequestPending)
}

// revertWindowOpened reports whether this poll is the first to show the
// revert window open, so its commands print once.
func (w *cutoverWatch) revertWindowOpened(result *apitypes.ProgressResponse) bool {
	if w.revertWindowShown || !state.IsState(result.State, state.Apply.RevertWindow) {
		return false
	}
	w.revertWindowShown = true
	return true
}

// tableNameWidth is the width of the longest table name, for aligning the
// completion bars.
func tableNameWidth(tables []*apitypes.TableProgressResponse) int {
	width := 0
	for _, tbl := range tables {
		width = max(width, len(ui.TerminalSafeLine(tbl.TableName)))
	}
	return width
}

// nextCutoverMember names the member whose cutover the rollout runs next, or
// returns empty when no member is ready for its cutover.
func nextCutoverMember(result *apitypes.ProgressResponse) string {
	data := templates.ParseProgressResponse(result)
	next := templates.DeriveRollout(data.State, data.Operations, data.Tables, data.Released).NextAction
	if next.Kind != presentation.NextActionCutover {
		return ""
	}
	return next.Name
}

// printNextTurn tells the operator what the apply waits on now that the
// requested cutover has taken effect, and the command that moves it on.
func printNextTurn(result *apitypes.ProgressResponse, applyID, environment string) {
	if state.IsState(result.State, state.Apply.WaitingForDeploy) {
		fmt.Printf("\nThe deploy request for the next deployment is ready for review.\n%s",
			templates.FormatNextCommand("To deploy it", templates.ControlCommand("start", applyID, environment)))
		return
	}
	data := templates.ParseProgressResponse(result)
	view := templates.RolloutView{
		ApplyID:      applyID,
		Environment:  environment,
		Model:        templates.DeriveRollout(data.State, data.Operations, data.Tables, data.Released),
		DeferCutover: data.Options["defer_cutover"] == "true",
	}
	if next := templates.FormatNextCutover(view); next != "" {
		fmt.Printf("\n%s", next)
		return
	}
	fmt.Printf("\nThe next deployment is waiting for its cutover.\n%s",
		templates.FormatNextCommand("To run its cutover", templates.ControlCommand("cutover", applyID, environment)))
}

// printRevertWindow names the commands that end an open revert window.
func printRevertWindow(applyID, environment string) {
	fmt.Printf("\nThe revert window is open.\n%s%s",
		templates.FormatNextCommand("To undo the schema change", templates.ControlCommand("revert", applyID, environment)),
		templates.FormatNextCommand("To keep its changes and close the window", templates.ControlCommand("skip-revert", applyID, environment)))
}

// watchAfterCutover follows an apply whose cutover was requested. before is
// the apply's progress from before the request, or nil when it was not read.
func watchAfterCutover(poller *progressPoller, before *apitypes.ProgressResponse) error {
	applyID := poller.applyID
	watch := newCutoverWatch(before)

	for {
		result, err := poller.next(printProgressRetry)
		if err != nil {
			return err
		}

		curState := result.State
		if curState == "" {
			return fmt.Errorf("unexpected response: missing state")
		}
		watch.observe(result)
		environment := cmp.Or(poller.environment, result.Environment)

		if state.IsTerminalApplyState(curState) {
			return finishAfterCutover(result, result.Tables, tableNameWidth(result.Tables), applyID)
		}

		// A cutover the apply refused puts it back to waiting for cutover
		// with the request marked failed, so the watch ends with the reason.
		if req := watch.refusal(result); req != nil && state.IsState(curState, state.Apply.WaitingForCutover) {
			return failedCutoverRequest(req.ErrorMessage, controlCommandFor("cutover", poller, result))
		}

		// Under an ordered cutover policy each cutover runs one deployment's,
		// and the apply then waits for the next one's cutover or deploy.
		if watch.nextTurnWaiting(result) {
			printNextTurn(result, applyID, environment)
			return nil
		}

		// A deployment that failed under on_failure: pause holds the rest of
		// the rollout until the operator releases it, so the watch ends there
		// rather than polling an apply that will not move on its own.
		if state.IsState(curState, state.Apply.Paused) {
			fmt.Printf("\nThe rollout is paused after a deployment failed.\n%s",
				templates.FormatNextCommand("To let the held deployments proceed", templates.ControlCommand("release", applyID, environment)))
			return fmt.Errorf("schema change paused after a deployment failed during cutover")
		}

		if watch.revertWindowOpened(result) {
			printRevertWindow(applyID, environment)
		}

		// Still processing, so wait without repeating the cutover instructions.
		if err := poller.pause(pollInterval); err != nil {
			return err
		}
	}
}

// failedCutoverRequest is the error of a cutover request the apply failed. The
// reason is the server's own wording of why, so its control runes are removed.
func failedCutoverRequest(reason, retryCommand string) error {
	text := cutoverRequestFailed("cutover request failed", ui.TerminalSafeLine(reason))
	return authored(fmt.Sprintf("%s. To try again, run '%s'", text, retryCommand), errors.New(text))
}

// cutoverRequestFailed joins a lead-in to the reason a cutover request failed.
// The lead-in claims only that the request failed, because a refusal is not
// the only reason: a cutover whose outcome SchemaBot could not confirm also
// fails its request, and that cutover may have run. A refusal's reason already
// says the cutover did not run.
func cutoverRequestFailed(leadIn, reason string) string {
	if reason = strings.TrimRight(reason, ". "); reason != "" {
		return leadIn + ": " + reason
	}
	return leadIn
}

// finishAfterCutover renders the outcome of an apply that reached a terminal
// state after cutover was triggered and returns the watch's exit. Only a
// completed apply succeeds; a terminal state without its own message still
// fails, so a state added later cannot turn into a silent success.
func finishAfterCutover(result *apitypes.ProgressResponse, tables []*apitypes.TableProgressResponse, maxTableNameLen int, applyID string) error {
	curState := result.State
	switch {
	case state.IsState(curState, state.Apply.Completed):
		// Show green completion bar
		for _, tbl := range tables {
			bar := ui.ProgressBarComplete()
			fmt.Printf("%*s: %s ✓ Complete\n", maxTableNameLen, ui.TerminalSafeLine(tbl.TableName), bar)
		}
		fmt.Printf("\n\n%s\n", templates.FormatApplyCompleteWithSummary(countProgressResponseChanges(tables).summary(), applyID))
		return nil
	case state.IsState(curState, state.Apply.Failed):
		if result.ErrorMessage != "" {
			return fmt.Errorf("cutover failed: %s", result.ErrorMessage)
		}
		return fmt.Errorf("cutover failed")
	case state.IsState(curState, state.Apply.Stopped):
		return fmt.Errorf("schema change was stopped during cutover")
	case state.IsState(curState, state.Apply.Cancelled):
		return fmt.Errorf("schema change was cancelled during cutover. Start a new apply to retry")
	case state.IsState(curState, state.Apply.Reverted):
		return fmt.Errorf("schema change was reverted after cutover. Start a new apply to make it again")
	default:
		return fmt.Errorf("schema change ended in state %s after cutover", curState)
	}
}

// blockUnsafeApply displays the plan and an error when unsafe changes are detected without --allow-unsafe.
// A plan narrowed to one rollout member keeps its target in the retry command,
// and a plan narrowed to some shards keeps its shards, so following the advice
// re-runs the change on what the plan was narrowed to and not across the whole
// rollout.
//
// A freeze in effect would refuse that retry next, so the retry also carries
// --override: the operator's own reason when this command gave one, or a
// placeholder the server refuses until it is replaced with a real reason.
//
// JSON output prints neither the plan nor the warning, so the error itself
// names each unsafe change and the command that permits them, and, when the
// retry carries the --override placeholder, the freezes it is for.
func blockUnsafeApply(planResult *apitypes.PlanResponse, database, environment, schemaDir, target, override string, output OutputFormat) error {
	unsafeChanges := planResult.RolloutUnsafeChanges()
	retry := []string{"apply", "-s", initShellArg(schemaDir), "-e", initShellArg(environment)}
	if target != "" {
		retry = append(retry, "--target", initShellArg(target))
	}
	if len(planResult.NarrowedToShards) > 0 {
		// Each name is quoted on its own, so a comma, which the shell leaves
		// alone, still separates them. The names are the server's echo, so
		// each loses any control rune before it reaches the terminal.
		shards := make([]string, len(planResult.NarrowedToShards))
		for i, shard := range planResult.NarrowedToShards {
			shards[i] = initShellArg(ui.TerminalSafeLine(shard))
		}
		retry = append(retry, "--shard="+strings.Join(shards, ","))
	}
	retry = append(retry, "--allow-unsafe")
	switch {
	case override != "":
		retry = append(retry, "--override", initShellArg(override))
	case anyFreezeInEffect(planResult.Freezes):
		retry = append(retry, "--override", overrideReasonPlaceholder)
	}
	if output == OutputFormatJSON {
		summary := templates.UnsafeChangesBlockedSummary(unsafeChanges, retry)
		if override == "" && anyFreezeInEffect(planResult.Freezes) {
			summary += " " + templates.FrozenRetrySummary(environment, planResult.Freezes)
		}
		return &UnsafeChangesBlockedError{Summary: summary}
	}

	// First show the plan so user can see what changes are proposed, and
	// the freezes that would refuse the apply too, so allowing the unsafe
	// changes is not followed by a second refusal the operator never saw.
	OutputPlanResult(planResult, database, environment, schemaDir, true)
	writeNarrowedTo(planResult)
	writePlanFreezes(environment, planResult)

	// Then show the unsafe changes warning
	templates.WriteUnsafeChangesBlocked(unsafeChanges, retry)
	return ErrSilent
}

// overrideReasonPlaceholder is the reason a suggested command carries in its
// --override, already quoted for the shell. The server refuses a reason
// still in angle brackets, so a command pasted unedited never overrides a
// freeze.
const overrideReasonPlaceholder = `"<why it can't wait>"`

// anyFreezeInEffect reports whether one of freezes blocks changes now.
func anyFreezeInEffect(freezes []apitypes.Freeze) bool {
	return slices.ContainsFunc(freezes, func(f apitypes.Freeze) bool { return f.InEffect })
}

// blockedPlanError returns the refusal for a plan carrying a blocked
// execution verdict, or nil when it carries none. When the output has just
// listed the refused changes with their reasons, it counts them and points
// there rather than repeat the first. Otherwise (JSON output) it lists every
// refused table with its engine's reason, since it is all the reader sees.
func blockedPlanError(command string, plan *apitypes.PlanResponse, listed bool) error {
	changes := templates.BlockedChangeNotices(plan)
	if len(changes) == 0 {
		return nil
	}
	count := templates.BlockedChangeCount(changes)
	// One notice has one reason, however many statements its change takes.
	reason := "each reason names"
	if len(changes) == 1 {
		reason = "its reason names"
	}
	outcome := "nothing was applied"
	next := "then plan again."
	if command == "rollback" {
		outcome = "nothing was rolled back"
		next = "then run the rollback again."
	}
	if listed {
		return &PlanBlockedError{Summary: fmt.Sprintf("%s, because the engine refuses to execute %s (listed above). Make the fix %s, %s", outcome, count, reason, next)}
	}
	// The refused changes sit between the two sentences, so the message still
	// ends in the next action rather than in an engine's reason.
	listing := "The refused changes and their reasons:"
	if len(changes) == 1 {
		listing = "The refused change and its reason:"
	}
	return &PlanBlockedError{Summary: fmt.Sprintf("%s, because the engine refuses to execute %s. %s\n%s\nMake the fix %s, %s",
		outcome, count, listing, strings.Join(templates.BlockedChangeLines(changes), "\n"), reason, next)}
}

// rolloutAttentionSummary names each rollout member that needs attention with
// the server's sanitized description of what it needs, on one line.
func rolloutAttentionSummary(attention []*apitypes.PlanMemberAttentionResponse) string {
	entries := make([]string, 0, len(attention))
	for _, a := range attention {
		entries = append(entries, fmt.Sprintf("%s (%s)", a.Member, a.Detail))
	}
	return strings.Join(entries, "; ")
}

// rolloutRefusalSummary names each refused rollout member with why, on one
// line: the narrowed apply that runs it, or, for a change its engine refuses,
// that no apply runs it. A target that would not print as sent gets no
// command, as in blockRolloutApplyRefused.
func rolloutRefusalSummary(refused []*apitypes.PlanMemberRefusalResponse, environment, schemaDir string) string {
	entries := make([]string, 0, len(refused))
	for _, r := range refused {
		if r.Reason == apitypes.PlanMemberBlocked {
			entries = append(entries, fmt.Sprintf("%s (%s. No apply runs it, so change the schema files)", r.Member, r.Detail))
			continue
		}
		if !ui.PrintsAsSent(r.Target) {
			slog.Debug("leaving a target with a control character out of the refusal's commands", "member", ui.TerminalSafeLine(r.Member))
			entries = append(entries, fmt.Sprintf("%s (%s. Its target name has control characters, so no command is suggested. Fix the name in the deployment config)", r.Member, r.Detail))
			continue
		}
		entries = append(entries, fmt.Sprintf("%s (%s. Run it with: %s)", r.Member, r.Detail, cliname.Command(narrowedApplyRerun(r, environment, schemaDir)...)))
	}
	return strings.Join(entries, "; ")
}

// narrowedApplyRerun is the words of the apply narrowed to one refused member,
// without the binary name, one shell-escaped word per element. It names the member by the selector the server accepts, which
// for a deployment with one target is its target rather than the deployment
// name it is shown under.
func narrowedApplyRerun(r *apitypes.PlanMemberRefusalResponse, environment, schemaDir string) []string {
	rerun := []string{"apply", "-s", initShellArg(schemaDir), "-e", initShellArg(environment), "--target", initShellArg(r.Target)}
	if r.AllowUnsafe {
		rerun = append(rerun, "--allow-unsafe")
	}
	return rerun
}

// blockRolloutApplyRefused displays the plan and refuses an apply of the
// whole rollout that apply creation would refuse for the members the rollout
// lists, naming the narrowed apply that runs each one. A target whose name
// would print changed, because it carries a control or bidi-format rune, gets
// no rerun: a command naming the cleaned name would apply to a target the
// server did not name, so it is left out, as cliname leaves out such a
// routing flag. The member is still listed among the refused.
func blockRolloutApplyRefused(planResult *apitypes.PlanResponse, rollout *apitypes.PlanRolloutResponse, database, environment, schemaDir string) error {
	OutputPlanResult(planResult, database, environment, schemaDir, true)
	var reruns [][]string
	for _, r := range rollout.Refused {
		if r.Reason == apitypes.PlanMemberBlocked {
			continue
		}
		if !ui.PrintsAsSent(r.Target) {
			slog.Debug("leaving a target with a control character out of rerun hints", "member", ui.TerminalSafeLine(r.Member))
			continue
		}
		reruns = append(reruns, narrowedApplyRerun(r, environment, schemaDir))
	}
	templates.WriteRolloutApplyRefused(templates.RolloutNoun(rollout), rollout.Refused, reruns)
	return ErrSilent
}

const (
	// logFirstHeartbeat is the delay before the first progress heartbeat for a table.
	// Shorter than the regular interval so operators see early confirmation of progress.
	logFirstHeartbeat = 2 * time.Second

	// logHeartbeatDefault is the default interval between progress heartbeats per active table.
	logHeartbeatDefault = 10 * time.Second
)

// tableLogState tracks the last-emitted state for a single task to detect changes.
type tableLogState struct {
	status         string    // last emitted status (normalized)
	lastEmit       time.Time // last time a line was emitted for this table
	announced      bool      // whether the "started" line was emitted
	startedAt      time.Time // when we first saw this table (for duration)
	taskID         string    // task ID for this table (for correlation)
	table          string    // the table this row belongs to, shared by the rows of its steps
	heartbeatCount int       // number of progress heartbeats emitted
}

// logEmitter writes structured logfmt lines with an apply_id prefix.
type logEmitter struct {
	applyID          string
	deployRequestURL string           // emitted once when first seen
	nowFunc          func() time.Time // override for testing/preview; defaults to time.Now().UTC()
	// replay is set when the apply had already finished at the first poll,
	// so the log is rebuilt from recorded times rather than watched live.
	replay bool
	// retryReason is the key of the retry reason the log last printed, so each reason
	// prints once while a table waits to retry.
	retryReason string
	// batch, while non-nil, holds the lines of one poll's rows until
	// flushBatch prints them in time order. The rows of one step share its
	// recorded start and end, so printing each row's lines as it is read
	// would step back in time from one row to the next.
	batch []batchedLine
}

// batchedLine is a log line held for flushBatch, with the time it carries.
type batchedLine struct {
	at   time.Time
	line string
}

// startBatch holds the lines emitted until flushBatch.
func (e *logEmitter) startBatch() {
	e.batch = []batchedLine{}
}

// flushBatch prints the held lines ordered by their times, keeping the order
// they were emitted in among lines with the same time, so a row's start still
// prints before its end.
func (e *logEmitter) flushBatch() {
	lines := e.batch
	e.batch = nil
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].at.Before(lines[j].at) })
	for _, l := range lines {
		fmt.Println(l.line)
	}
}

// msgColor returns the ANSI color for a log message based on its content.
func msgColor(msg string) string {
	switch {
	case strings.Contains(msg, "complete"), strings.Contains(msg, "completed"):
		return templates.SGRGreen
	case strings.Contains(msg, "failed"), strings.Contains(msg, "stopped"):
		return templates.SGRRed
	case strings.Contains(msg, "started"), strings.Contains(msg, "Cutting"):
		return templates.SGRYellow
	default:
		return ""
	}
}

// kvColor returns the ANSI color for a key-value pair based on the key name.
func kvColor(key string) string {
	switch key {
	case "table", "keyspace":
		return templates.SGRCyan
	case "progress", "rows", "rows_copied", "eta", "duration":
		return templates.SGRBold
	case "status":
		return templates.SGRYellow
	case "error":
		return templates.SGRRed
	default:
		return templates.SGRDim
	}
}

// emit writes a colored structured log line: timestamp apply_id=... key=value...
func (e *logEmitter) emit(kvs ...string) {
	e.emitAt(time.Time{}, kvs...)
}

// emitAt writes one log line stamped at, or at the current time when at is
// zero. A replay of a finished apply stamps each event with the time it was
// recorded, not the time it is printed.
func (e *logEmitter) emitAt(at time.Time, kvs ...string) {
	now := at.UTC()
	if at.IsZero() {
		now = time.Now().UTC()
		if e.nowFunc != nil {
			now = e.nowFunc()
		}
	}
	kept := make([]string, 0, len(kvs))
	for i := 0; i+1 < len(kvs); i += 2 {
		key, val := kvs[i], kvs[i+1]
		// Skip noisy fields that aren't useful for human readers
		if key == "task_id" {
			continue
		}
		// apply_id is emitted once at start, not on every line
		if key == "apply_id" && e.applyID != "" {
			continue
		}
		kept = append(kept, key, val)
	}
	line := logfmtLine(now, ui.Colors, kept...)
	if e.batch != nil {
		e.batch = append(e.batch, batchedLine{at: now, line: line})
		return
	}
	fmt.Println(line)
}

// logfmtLine renders a timestamp and key/value pairs as one logfmt line. Every
// log-mode surface renders through here so an operator reads one format
// wherever the progress comes from — a schema change the server is driving, or
// a storage convergence running under their own terminal.
//
// colors is the caller's, because the surfaces do not share a stream: one
// writes to stdout and one to stderr, and either can be redirected without the
// other. Without color the line is the same bytes minus the escapes, which is
// what makes a redirected log readable and a scraper's job the same either way.
func logfmtLine(now time.Time, colors bool, kvs ...string) string {
	paint := func(line []byte, code string) []byte {
		if !colors || code == "" {
			return line
		}
		return append(line, code...)
	}
	var line []byte
	line = paint(line, templates.SGRDim)
	line = append(line, now.Format("15:04:05")...)
	line = paint(line, templates.SGRReset)

	for i := 0; i+1 < len(kvs); i += 2 {
		key, val := kvs[i], kvs[i+1]
		line = append(line, ' ')
		if key == "msg" {
			// Message is rendered as just the value, with color. It can carry
			// engine text, so it is held to one line without control runes.
			val = ui.TerminalSafeInline(val)
			c := msgColor(val)
			line = paint(line, c)
			line = append(line, val...)
			if c != "" {
				line = paint(line, templates.SGRReset)
			}
			continue
		}
		line = paint(line, kvColor(key))
		line = append(line, key...)
		line = append(line, '=')
		if logfmtNeedsQuoting(val) {
			line = append(line, '"')
			line = logfmtEscape(line, val)
			line = append(line, '"')
		} else {
			line = append(line, val...)
		}
		line = paint(line, templates.SGRReset)
	}
	return string(line)
}

// logfmtNeedsQuoting returns true if the value needs quoting in logfmt output.
// A value holding any rune the terminal would act on is quoted, so it goes
// through logfmtEscape, which removes it.
func logfmtNeedsQuoting(s string) bool {
	if s == "" {
		return true
	}
	for _, c := range s {
		if c == ' ' || c == '"' || c == '=' || c == '\\' || c < 0x20 {
			return true
		}
	}
	return ui.TerminalSafeLine(s) != s
}

// collapseDDL renders a statement through the shared display formatter for
// the dialect and collapses it onto one line, for output that has room for
// only one line, so it reads as it does on every other surface.
func collapseDDL(dialect schema.Dialect, stmt string) string {
	formatted := ddl.FormatDDLForDialect(dialect, stmt)
	var b strings.Builder
	b.Grow(len(formatted))
	prevSpace := false
	for _, c := range formatted {
		if c == '\n' || c == '\r' || c == '\t' {
			c = ' '
		}
		if c == ' ' && prevSpace {
			continue
		}
		prevSpace = c == ' '
		b.WriteRune(c)
	}
	return strings.TrimSpace(b.String())
}

// logfmtEscape appends val to b, escaping backslashes, quotes, line breaks and
// tabs. Values carry server text, so every other rune a terminal acts on (ESC,
// C1 runes, bidirectional overrides) is dropped rather than printed.
func logfmtEscape(b []byte, val string) []byte {
	for _, c := range val {
		switch c {
		case '\\':
			b = append(b, '\\', '\\')
		case '"':
			b = append(b, '\\', '"')
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		default:
			b = append(b, ui.TerminalSafe(string(c))...)
		}
	}
	return b
}

// watchApplyProgressLog outputs structured, event-based log lines.
//
// Design:
//   - State transitions (started, completed, failed, cutover, stopped) are emitted immediately.
//   - Progress heartbeats fire after 2s (first) then every --log-heartbeat interval (default 10s), only during row copy.
//   - Small/instant tables only get start + complete lines — no progress noise.
//   - A summary line is emitted on terminal states.
func watchApplyProgressLog(poller *progressPoller, heartbeatInterval time.Duration) error {
	log := &logEmitter{}
	tableStates := make(map[string]*tableLogState)
	var lastGlobalState string
	var lastSummary string
	var applyStart time.Time
	// replay is a watch of an apply that had already finished when it was
	// first read, so its lines are stamped with the times the apply
	// recorded rather than the time they are printed.
	var replay, firstRead = false, true
	var revertWindowStart time.Time
	var lastRevertHeartbeat time.Time
	pollInterval := 500 * time.Millisecond
	logRetry := func(r progressRetry) {
		kvs := []string{"msg", "Progress unavailable, retrying",
			"attempt", fmt.Sprintf("%d/%d", r.attempt, maxConsecutiveProgressFailures),
			"retry_in", r.wait.String()}
		if r.cappedFrom > 0 {
			kvs = append(kvs, "retry_capped_from", formatCappedRetryDelay(r.cappedFrom))
		}
		log.emit(append(kvs, "error", r.err.Error())...)
	}

	for {
		result, err := poller.next(logRetry)
		if err != nil {
			return err
		}

		curState := result.State
		if firstRead {
			firstRead = false
			replay = state.IsTerminalApplyState(curState)
			log.replay = replay
		}
		recorded := func(stamp string) time.Time {
			if !replay {
				return time.Time{}
			}
			return parseRecordedTime(stamp)
		}

		// Capture apply ID and start time from first response
		if log.applyID == "" && result.ApplyID != "" {
			// Emit once before setting — subsequent lines filter apply_id
			log.emitAt(recorded(result.StartedAt), "msg", "Apply started", "apply_id", result.ApplyID)
			log.applyID = result.ApplyID
		}
		// Emit deploy request URL once when it first appears. The apply does
		// not record when the deploy request was created, so a replay stamps
		// it with the apply's start, which keeps the URL in the replayed
		// timeline without a time from after the apply finished.
		if log.deployRequestURL == "" {
			if url := ui.TerminalSafeLine(result.Metadata["deploy_request_url"]); url != "" {
				log.deployRequestURL = url
				log.emitAt(recorded(result.StartedAt), "msg", "Deploy request", "url", url)
			}
		}
		if applyStart.IsZero() {
			if result.StartedAt != "" {
				if t, err := time.Parse(time.RFC3339, result.StartedAt); err == nil {
					applyStart = t
				}
			}
			// Watched live, an apply with no recorded start is timed from when
			// it was first seen. A replay leaves the start unknown instead.
			if applyStart.IsZero() && !replay {
				applyStart = time.Now()
			}
		}

		if state.IsState(curState, state.NoActiveChange) {
			return noActiveChangeError(poller.applyID, poller.environment)
		}

		// A set of new objects reads as one row per statement, as it does in
		// the terminal view and the PR comment.
		tables := presentation.ProgressRowsPerStatement(result.DatabaseType, result.ApplyID, result.Tables)

		// The rows a set of new objects reads as name the type, table or
		// index each statement creates, but the set is one step on one table,
		// so the apply summary counts them under that table.
		stepTables := make(map[string]string, len(result.Tables))
		for _, step := range result.Tables {
			if step != nil && step.TaskID != "" {
				stepTables[step.TaskID] = step.TableName
			}
		}

		// Emit per-table events. The rows a set of new objects reads as share
		// the step's task, so each row after the first is told apart by its
		// place in the step, which the statement order keeps stable.
		rowsOfTask := make(map[string]int, len(tables))
		log.startBatch()
		for _, tbl := range tables {
			key := tableLogKey(tbl)
			if n := rowsOfTask[key]; n > 0 {
				rowsOfTask[key]++
				key = fmt.Sprintf("%s#%d", key, n)
			} else {
				rowsOfTask[key] = 1
			}
			ts, ok := tableStates[key]
			if !ok {
				table := tbl.TableName
				if stepTable, ok := stepTables[tbl.TaskID]; ok && tbl.TaskID != "" {
					table = stepTable
				}
				ts = &tableLogState{startedAt: time.Now(), table: fmt.Sprintf("%q/%q/%q/%q", tbl.Keyspace, tbl.Deployment, tbl.Target, table)}
				if started := parseRecordedTime(tbl.StartedAt); !started.IsZero() {
					ts.startedAt = started
				}
				tableStates[key] = ts
			}

			tblStatus := state.NormalizeState(tbl.Status)

			// Announce table on first sight
			if !ts.announced {
				ts.announced = true
				ts.taskID = tbl.TaskID
				ts.lastEmit = time.Now()
				kvs := tableKVs(rowNoun(tbl)+" started", tbl, ts)
				if tbl.DDL != "" {
					kvs = append(kvs, "ddl", collapseDDL(schema.DialectForDatabaseType(result.DatabaseType), tbl.DDL))
				}
				// A row that recorded an end but no start is stamped with its
				// end, so its start never sorts after its completion.
				startedAt := recorded(tbl.StartedAt)
				if startedAt.IsZero() {
					startedAt = recorded(tbl.CompletedAt)
				}
				log.emitAt(startedAt, kvs...)

				// If already in a terminal state (instant DDL), emit completion
				// immediately, and a table first seen waiting to retry says so,
				// since later polls in the same state print nothing.
				if !isActiveStatus(tblStatus) || state.IsState(tblStatus, state.Apply.FailedRetryable) {
					ts.status = tblStatus
					log.emitTableStateChange(tbl, tblStatus, ts, recorded(tbl.CompletedAt))
				} else {
					ts.status = tblStatus
				}
				continue
			}

			// Detect state transitions
			if tblStatus != ts.status {
				ts.status = tblStatus
				ts.lastEmit = time.Now()
				log.emitTableStateChange(tbl, tblStatus, ts, recorded(tbl.CompletedAt))
				continue
			}

			// Time-based heartbeat during active execution.
			// With row data: shows rows copied / total. Without: just status confirmation.
			// First heartbeat fires quickly (2s); subsequent at --log-heartbeat interval.
			if tblStatus == state.Apply.Running {
				interval := heartbeatInterval
				if ts.heartbeatCount == 0 {
					interval = logFirstHeartbeat
				}
				if time.Since(ts.lastEmit) >= interval {
					ts.lastEmit = time.Now()
					ts.heartbeatCount++
					if tbl.RowsTotal > 0 {
						log.emitProgressHeartbeat(tbl, ts)
					} else {
						kvs := append(tableKVs(rowNoun(tbl)+" running", tbl, ts), "status", "in progress")
						kvs = appendShardSummary(kvs, tbl.Shards)
						log.emit(kvs...)
					}
				}
			}
		}
		log.flushBatch()

		// The apply's error names why its last attempt failed. It is the
		// apply's, not any one table's, so it prints once per reason as an
		// apply line while the apply or a table waits to retry.
		if reason, key := retryReason(result, tables); key != log.retryReason {
			log.retryReason = key
			if reason != "" {
				log.emit("msg", "Retrying", "reason", reason)
			}
		}

		// Emit engine status messages (e.g., "Preparing branch sb-...")
		if result.Summary != "" && result.Summary != lastSummary {
			lastSummary = result.Summary
			log.emit("msg", result.Summary)
		}

		// Detect global state transitions
		globalNorm := state.NormalizeState(curState)

		if globalNorm != lastGlobalState {
			// Emit global state changes that aren't covered by per-table events
			switch {
			case state.IsState(curState, state.Apply.WaitingForDeploy):
				log.emit("msg", fmt.Sprintf("Deploy request ready — review it, then run '%s' to deploy",
					templates.ControlCommand("start", poller.applyID, poller.environment)))
			case state.IsState(curState, state.Apply.WaitingForCutover) && lastGlobalState != "":
				log.emit("msg", "Waiting for cutover")
			case state.IsState(curState, state.Apply.Recovering) && lastGlobalState != "":
				log.emit("msg", "Recovering state")
			case state.IsState(curState, state.Apply.CuttingOver):
				log.emit("msg", "Cutting over")
			case state.IsState(curState, state.Apply.RevertWindow):
				revertWindowStart = time.Now()
				lastRevertHeartbeat = time.Now()
				log.emit("msg", fmt.Sprintf("Revert window open — run '%s' to undo or '%s' to finalize", cliname.Command("revert"), cliname.Command("skip-revert")))
			}
			lastGlobalState = globalNorm
		}

		// Revert window heartbeat — emit elapsed time every heartbeat interval
		if state.IsState(curState, state.Apply.RevertWindow) && !revertWindowStart.IsZero() {
			if time.Since(lastRevertHeartbeat) >= heartbeatInterval {
				lastRevertHeartbeat = time.Now()
				elapsed := ui.FormatHumanDuration(time.Since(revertWindowStart))
				if result.Metadata["revert_skipped"] == "true" {
					log.emit("msg", "Finalizing", "elapsed", elapsed)
				} else {
					log.emit("msg", "Revert window open", "elapsed", elapsed)
				}
			}
		}

		// Terminal states — emit summary and exit
		if state.IsTerminalApplyState(curState) {
			var errorMsg string
			if state.IsState(curState, state.Apply.Failed) {
				errorMsg = result.ErrorMessage
			}
			log.emitApplySummary(state.NormalizeState(curState), tableStates, applyStart, parseRecordedTime(result.CompletedAt), recorded(result.CompletedAt), errorMsg)
			return terminalWatchExit(result)
		}

		if err := poller.pause(pollInterval); err != nil {
			return err
		}
		// Ramp up to 5s over the first few polls to avoid hammering the API on long schema changes
		if pollInterval < 5*time.Second {
			pollInterval *= 2
			if pollInterval > 5*time.Second {
				pollInterval = 5 * time.Second
			}
		}
	}
}

// tableOutcomes is each table's outcome from the rows of its steps. A table
// succeeded only when every step completed; otherwise the step that did not
// decides it, a failure first, then a cancel, a stop, and a revert. A row
// with no table of its own counts as a table.
func tableOutcomes(tableStates map[string]*tableLogState) map[string]string {
	severity := []string{state.Apply.Failed, state.Apply.Cancelled, state.Apply.Stopped, state.Apply.Reverted}
	steps := make(map[string][]string, len(tableStates))
	for key, ts := range tableStates {
		table := ts.table
		if table == "" {
			table = key
		}
		steps[table] = append(steps[table], ts.status)
	}
	outcomes := make(map[string]string, len(steps))
	for table, statuses := range steps {
		outcome := ""
		for _, s := range severity {
			if slices.Contains(statuses, s) {
				outcome = s
				break
			}
		}
		if outcome == "" && !slices.ContainsFunc(statuses, func(s string) bool { return s != state.Apply.Completed }) {
			outcome = state.Apply.Completed
		}
		outcomes[table] = outcome
	}
	return outcomes
}

// tableLogKey uses the durable task identity, which distinguishes repeated
// statements on the same member and table. Legacy responses without task IDs
// are scoped by namespace and rollout member; quoting keeps the tuple unambiguous.
func tableLogKey(tbl *apitypes.TableProgressResponse) string {
	if tbl.TaskID != "" {
		return "task:" + tbl.TaskID
	}
	return fmt.Sprintf("legacy:%q/%q/%q/%q", tbl.Keyspace, tbl.Deployment, tbl.Target, tbl.TableName)
}

// parseRecordedTime reads a time the API recorded, or the zero time when
// none was recorded or it does not parse.
func parseRecordedTime(stamp string) time.Time {
	if stamp == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, stamp)
	if err != nil {
		slog.Debug("progress time does not parse; using the time it was observed", "time", stamp, "error", err)
		return time.Time{}
	}
	return t
}

// tableDuration is how long a table's step ran: from its recorded start to
// its recorded end when both are known. Watched live, it is otherwise from
// when the step started or was first seen until now. A replay that lacks
// either recorded time reports no duration, since the time of the replay says
// nothing about how long the step ran.
func (e *logEmitter) tableDuration(tbl *apitypes.TableProgressResponse, ts *tableLogState) (time.Duration, bool) {
	end, start := parseRecordedTime(tbl.CompletedAt), parseRecordedTime(tbl.StartedAt)
	if !end.IsZero() && !start.IsZero() {
		return end.Sub(start), true
	}
	if e.replay {
		slog.Debug("replayed step has no recorded start or end; its duration is left out", "table", tbl.TableName, "task_id", tbl.TaskID)
		return 0, false
	}
	return time.Since(ts.startedAt), true
}

// withDuration appends the duration field when the duration is known.
func withDuration(kvs []string, d time.Duration, known bool) []string {
	if !known {
		return kvs
	}
	return append(kvs, "duration", ui.FormatHumanDuration(d))
}

// retryReason is why a retrying apply failed its last attempt, as text the
// log prints (presentation.RetryReason, made safe for a terminal) and as the
// key the log compares to print each reason once. The key is the failed
// table's own error, since the server records the same attempt's error with
// and without the table's name in front. Both are "" when neither the apply
// nor any of its tables waits to retry, or the server gave no reason.
func retryReason(result *apitypes.ProgressResponse, tables []*apitypes.TableProgressResponse) (text, key string) {
	waiting := state.IsState(result.State, state.Apply.FailedRetryable)
	retrying := 0
	var names []string
	postgres := presentation.IsPostgresEngine(result.Engine)
	for _, tbl := range tables {
		names = append(names, presentation.TableReasonNames(postgres, tbl.Keyspace, tbl.TableName)...)
		if state.IsState(tbl.Status, state.Task.FailedRetryable) {
			retrying++
		}
	}
	if !waiting && retrying == 0 {
		return "", ""
	}
	return ui.TerminalSafeLine(presentation.RetryReason(result.ErrorMessage, names, retrying)),
		presentation.TableTaskError(result.ErrorMessage, names...)
}

// tableKVs returns the common identity and provenance fields for a table log line.
func tableKVs(msg string, tbl *apitypes.TableProgressResponse, ts *tableLogState) []string {
	kvs := []string{"msg", msg, strings.ToLower(rowNoun(tbl)), tbl.TableName}
	taskID := ts.taskID
	if taskID == "" {
		taskID = tbl.TaskID
	}
	if taskID != "" {
		kvs = append(kvs, "task_id", taskID)
	}
	if tbl.Keyspace != "" {
		kvs = append(kvs, "keyspace", tbl.Keyspace)
	}
	if tbl.Deployment != "" {
		kvs = append(kvs, "deployment", tbl.Deployment)
	}
	if tbl.Target != "" {
		kvs = append(kvs, "target", tbl.Target)
	}
	return kvs
}

// rowNoun is what a progress row's log lines call it: "Type" for a row that
// creates or alters a type, "Table" otherwise.
func rowNoun(tbl *apitypes.TableProgressResponse) string {
	if op := ddl.OpToStatementType(tbl.ChangeType); op == ddl.StatementCreateType || op == ddl.StatementAlterType {
		return "Type"
	}
	return "Table"
}

// appendShardSummary appends shard progress info to a log line's key-value pairs.
// For small shard counts, lists each shard. For large counts, shows a summary.
func appendShardSummary(kvs []string, shards []*apitypes.ShardProgressResponse) []string {
	if len(shards) == 0 {
		return kvs
	}

	kvs = append(kvs, "shards", fmt.Sprintf("%d", len(shards)))

	// Summarize by status
	counts := make(map[string]int)
	for _, s := range shards {
		counts[s.Status]++
	}

	var parts []string
	for status, count := range counts {
		parts = append(parts, fmt.Sprintf("%s=%d", status, count))
	}
	sort.Strings(parts)
	kvs = append(kvs, "shard_status", strings.Join(parts, ","))

	return kvs
}

// emitTableStateChange emits a log line for a table state transition.
func (e *logEmitter) emitTableStateChange(tbl *apitypes.TableProgressResponse, tblStatus string, ts *tableLogState, at time.Time) {
	dur, known := e.tableDuration(tbl, ts)
	noun := rowNoun(tbl)

	switch tblStatus {
	case state.Apply.Completed:
		kvs := withDuration(tableKVs(noun+" complete", tbl, ts), dur, known)
		kvs = appendShardSummary(kvs, tbl.Shards)
		e.emitAt(at, kvs...)
	case state.Apply.RevertWindow:
		kvs := withDuration(tableKVs(noun+" deployed — revert window open", tbl, ts), dur, known)
		kvs = appendShardSummary(kvs, tbl.Shards)
		e.emitAt(at, kvs...)
	case state.Apply.Failed:
		e.emitAt(at, withDuration(tableKVs(noun+" failed", tbl, ts), dur, known)...)
	case state.Apply.WaitingForCutover:
		kvs := tableKVs("Waiting for cutover", tbl, ts)
		kvs = appendShardSummary(kvs, tbl.Shards)
		e.emitAt(at, kvs...)
	case state.Apply.Recovering:
		kvs := tableKVs(recoveringLogMessage(tbl), tbl, ts)
		if tbl.RowsTotal > 0 && tbl.PercentComplete < 100 {
			kvs = append(kvs,
				"progress", ui.FormatRowCopyPercent(int(tbl.PercentComplete), tbl.RowsCopied, tbl.RowsTotal),
				"rows", fmt.Sprintf("%s/%s", ui.FormatNumber(ui.ClampRows(tbl.RowsCopied, tbl.RowsTotal)), ui.FormatNumber(tbl.RowsTotal)),
			)
			if tbl.ETASeconds > 0 {
				kvs = append(kvs, "eta", ui.FormatETA(tbl.ETASeconds))
			}
		}
		kvs = appendShardSummary(kvs, tbl.Shards)
		e.emitAt(at, kvs...)
	case state.Apply.CuttingOver:
		kvs := tableKVs("Cutting over", tbl, ts)
		kvs = appendShardSummary(kvs, tbl.Shards)
		e.emitAt(at, kvs...)
	case state.Apply.FailedRetryable:
		kvs := tableKVs(noun+" retrying", tbl, ts)
		kvs = appendShardSummary(kvs, tbl.Shards)
		e.emitAt(at, kvs...)
	case state.Apply.Stopped:
		kvs := tableKVs(noun+" stopped", tbl, ts)
		if tbl.PercentComplete > 0 || tbl.RowsCopied > 0 {
			kvs = append(kvs, "progress", ui.FormatRowCopyPercent(int(tbl.PercentComplete), tbl.RowsCopied, tbl.RowsTotal))
		}
		e.emitAt(at, kvs...)
	default:
		kvs := tableKVs(noun+" status changed", tbl, ts)
		kvs = append(kvs, "status", tblStatus)
		kvs = appendShardSummary(kvs, tbl.Shards)
		e.emitAt(at, kvs...)
	}
}

func recoveringLogMessage(tbl *apitypes.TableProgressResponse) string {
	if tbl.RowsTotal > 0 && tbl.PercentComplete < 100 {
		return "Row copy in progress during restart recovery"
	}
	return "Recovering state"
}

// emitProgressHeartbeat emits a progress line for a table actively copying rows.
func (e *logEmitter) emitProgressHeartbeat(tbl *apitypes.TableProgressResponse, ts *tableLogState) {
	kvs := tableKVs("Copying rows", tbl, ts)
	if ui.EstimateExceeded(tbl.RowsCopied, tbl.RowsTotal) {
		// A table past its row estimate has outlived the figure the ETA was
		// derived from — in a multi-table apply the shared runner estimate can
		// still be nonzero here, so appending it would contradict the
		// "Finalizing copy" wording.
		kvs = append(kvs,
			"progress", "Finalizing copy",
			"rows_copied", fmt.Sprintf("%s so far", ui.FormatNumber(tbl.RowsCopied)),
		)
	} else {
		kvs = append(kvs,
			"progress", ui.FormatRowCopyPercent(int(tbl.PercentComplete), tbl.RowsCopied, tbl.RowsTotal),
			"rows", fmt.Sprintf("%s/%s", ui.FormatNumber(ui.ClampRows(tbl.RowsCopied, tbl.RowsTotal)), ui.FormatNumber(tbl.RowsTotal)),
		)
		if tbl.ETASeconds > 0 {
			kvs = append(kvs, "eta", ui.FormatETA(tbl.ETASeconds))
		}
	}

	kvs = appendShardSummary(kvs, tbl.Shards)
	e.emit(kvs...)
}

// emitApplySummary emits the final summary line when an apply reaches a terminal state.
// It counts tables, not rows: a table can show several rows, one per step of a
// staged change, and it counts once, by the outcome of its steps together.
func (e *logEmitter) emitApplySummary(outcome string, tableStates map[string]*tableLogState, applyStart, applyEnd, at time.Time, errorMsg string) {
	var succeeded, failed, stopped, cancelled, reverted int
	for _, status := range tableOutcomes(tableStates) {
		switch status {
		case state.Apply.Completed:
			succeeded++
		case state.Apply.Failed:
			failed++
		case state.Apply.Stopped:
			stopped++
		case state.Apply.Cancelled:
			cancelled++
		case state.Apply.Reverted:
			reverted++
		}
	}

	// A replay without a recorded end, or without a recorded start, leaves
	// the duration out rather than measuring to the time of the replay.
	end, known := applyEnd, !applyStart.IsZero()
	if end.IsZero() {
		end = time.Now()
		known = known && !e.replay
	}

	total := succeeded + failed + stopped + cancelled + reverted
	kvs := withDuration([]string{"msg", "Apply " + outcome}, end.Sub(applyStart), known)
	kvs = append(kvs, "tables", fmt.Sprintf("%d/%d succeeded", succeeded, total))
	if failed > 0 {
		kvs = append(kvs, "failed", fmt.Sprintf("%d", failed))
	}
	if stopped > 0 {
		kvs = append(kvs, "stopped", fmt.Sprintf("%d", stopped))
	}
	if cancelled > 0 {
		kvs = append(kvs, "cancelled", fmt.Sprintf("%d", cancelled))
	}
	if reverted > 0 {
		kvs = append(kvs, "reverted", fmt.Sprintf("%d", reverted))
	}
	if errorMsg != "" {
		kvs = append(kvs, "error", errorMsg)
	}

	e.emitAt(at, kvs...)
}

// isActiveStatus returns true if the table status represents an active (non-terminal) state.
func isActiveStatus(status string) bool {
	switch status {
	case state.Apply.Completed, state.Apply.Failed, state.Apply.Stopped, state.Apply.Cancelled, state.Apply.Reverted, state.Apply.RevertWindow:
		return false
	default:
		return true
	}
}

// watchApplyProgressJSON outputs JSON lines for programmatic consumption.
func watchApplyProgressJSON(poller *progressPoller) error {
	for {
		result, err := poller.next(printProgressRetry)
		if err != nil {
			return err
		}

		curState := result.State

		// Output JSON on each poll
		line := map[string]string{"state": curState}
		if result.ErrorMessage != "" {
			line["error"] = result.ErrorMessage
		}
		if result.Summary != "" {
			line["summary"] = result.Summary
		}
		if err := json.NewEncoder(jsonStdout()).Encode(line); err != nil {
			return err
		}

		if state.IsTerminalApplyState(curState) {
			return terminalWatchExit(result)
		}
		if state.IsState(curState, state.NoActiveChange) {
			return noActiveChangeError(poller.applyID, poller.environment)
		}

		if err := poller.pause(pollInterval); err != nil {
			return err
		}
	}
}

// validateBranchFlag checks that the --branch flag value is safe to use.
func validateBranchFlag(branch string) error {
	if branch == "main" {
		return fmt.Errorf("cannot reuse the main branch — use a development branch")
	}
	return nil
}
