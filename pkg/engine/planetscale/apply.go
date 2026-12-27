package planetscale

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mysql "github.com/block/mysql"
	ps "github.com/planetscale/planetscale-go/planetscale"

	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"
	"golang.org/x/sync/errgroup"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/lint"
	"github.com/block/schemabot/pkg/psclient"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// noChangesApplyResult builds the result for a converged apply where the deploy
// request reported no schema differences. It is Accepted and carries a resume
// state naming the deploy request, so the drive follows it like any other
// accepted apply: Progress reads the request's no_changes state as completed and
// the drive completes the apply's tasks instead of treating the no-op as a
// failure.
//
// A no-changes deploy request never deploys, so nothing tears it or its branch
// down: the branch's auto-delete fires only when a deploy finishes. SchemaBot
// leaves both in place and logs where they are so an operator can remove them.
func (e *Engine) noChangesApplyResult(req *engine.ApplyRequest, org, message, migrationContext string, meta *psMetadata) (*engine.ApplyResult, error) {
	encoded, err := encodePSMetadata(meta)
	if err != nil {
		return nil, fmt.Errorf("encode metadata for no-changes deploy request #%d: %w", meta.DeployRequestID, err)
	}
	e.logNoChangesDeployRequestLeftInPlace(req, org, meta)
	return &engine.ApplyResult{
		Accepted: true,
		Message:  message,
		ResumeState: &engine.ResumeState{
			MigrationContext: migrationContext,
			Metadata:         encoded,
		},
	}, nil
}

// Log messages for a completed no-changes apply, naming what SchemaBot leaves
// in PlanetScale and what the operator can do about it. A branch SchemaBot
// created is the operator's to delete; an operator-supplied branch is kept.
const (
	noChangesLeftInPlaceMsg = "no-changes deploy request never deploys, so SchemaBot leaves it and its branch in place " +
		"(the branch's auto-delete does not fire). Close the deploy request and delete the branch in PlanetScale"
	noChangesLeftInPlaceOperatorBranchMsg = "no-changes deploy request never deploys, so SchemaBot leaves it in place " +
		"and keeps the operator-supplied branch. Close the deploy request in PlanetScale"
)

// logNoChangesDeployRequestLeftInPlace records the deploy request and branch a
// completed no-changes apply leaves behind in PlanetScale.
func (e *Engine) logNoChangesDeployRequestLeftInPlace(req *engine.ApplyRequest, org string, meta *psMetadata) {
	msg := noChangesLeftInPlaceMsg
	if !deployRequestDeletesBranch(req.Options) {
		msg = noChangesLeftInPlaceOperatorBranchMsg
	}
	e.applyLogger(req).Info(msg,
		"organization", org,
		"planetscale_database", req.Database,
		"deploy_request", meta.DeployRequestID,
		"branch", meta.BranchName,
	)
}

// vschemaDiffsFromChanges extracts the per-keyspace VSchema diffs carried on the
// plan annotations (SchemaChange.Metadata["vschema"]), preserving plan order.
// Returns nil when no namespace changes its VSchema. Each keyspace is kept
// separate so progress views can render and track them independently.
func vschemaDiffsFromChanges(changes []engine.SchemaChange) []vschemaKeyspaceDiff {
	var diffs []vschemaKeyspaceDiff
	for _, sc := range changes {
		if d := sc.Metadata["vschema"]; d != "" {
			diffs = append(diffs, vschemaKeyspaceDiff{Namespace: sc.Namespace, Diff: d})
		}
	}
	return diffs
}

// warnWhenProgressIsDegraded surfaces once per apply that its progress will be
// limited. Per-shard and row-copy progress come from SHOW VITESS_MIGRATIONS,
// which the engine reads over a vtgate MySQL connection. With API credentials
// but no vtgate DSN the apply still runs (DDL goes through the PlanetScale
// API), but progress degrades to the deploy-request state only: no rows, no
// per-shard breakdown. Saying so explains a blank progress bar rather than
// leaving a silent skip. A nil Credentials fails hard in getClient, so it is not
// the degraded-progress case and is not warned here.
func (e *Engine) warnWhenProgressIsDegraded(req *engine.ApplyRequest) {
	if req.Credentials == nil || req.Credentials.DSN != "" {
		return
	}
	e.logger.Warn("vitess apply has no vtgate DSN: per-shard and row-copy progress will be unavailable (deploy-request state only); check the target resolver's vtgate endpoint and credentials",
		"database", req.Database, "plan_id", req.PlanID)
}

// Apply starts executing a schema change plan.
// Creates a PlanetScale branch, applies DDL via MySQL connection to the branch,
// then creates and starts a deploy request.
func (e *Engine) Apply(ctx context.Context, req *engine.ApplyRequest) (result *engine.ApplyResult, retErr error) {
	r := *req
	r.Database = e.resolveDatabase(req.Credentials, req.Database)
	req = &r

	e.logger.Info("applying plan",
		"plan_id", req.PlanID,
		"database", req.Database,
	)

	e.warnWhenProgressIsDegraded(req)

	client, err := e.getClient(req.Credentials)
	if err != nil {
		return nil, fmt.Errorf("get planetscale client: %w", err)
	}

	org := credOrg(req.Credentials)
	main := mainBranch(req.Credentials)

	// Check if resuming
	if req.ResumeState != nil && req.ResumeState.Metadata != "" {
		return e.resumeApply(ctx, client, org, req)
	}

	// The tables the plan was reviewed with ignore_tables withholding are
	// resolved before the branch is created, so an entry that cannot be read
	// stops the apply before it has anything to clean up.
	ignored, err := engine.NewIgnoredTables(req.IgnoreTables)
	if err != nil {
		return nil, fmt.Errorf("apply plan %s to database %s: %w", req.PlanID, req.Database, err)
	}

	emitEvent := e.eventEmitter(req)

	// Track in-flight apply metadata for progress queries during setup.
	migCtx := ""
	if req.ResumeState != nil {
		migCtx = req.ResumeState.MigrationContext
	}
	// persistState persists apply metadata to storage via OnStateChange for crash recovery.
	// On first apply, migCtx is empty until the tern layer assigns one via ResumeState.
	// persistState is a no-op in this window — if the driver crashes before Apply returns,
	// there's no ResumeState to recover from. The tern layer handles this by retrying
	// the full Apply on the next heartbeat recovery cycle.
	// recordedBranch is the branch the persisted resume state names, if any:
	// the branch a resuming driver will look for. recordedDeployRequest is the
	// deploy request it names, if any: the one a resuming driver re-reads.
	var recordedBranch string
	var recordedDeployRequest uint64
	persistState := func(meta *psMetadata) {
		if migCtx == "" || req.OnStateChange == nil {
			return
		}
		encoded, err := encodePSMetadata(meta)
		if err != nil {
			e.logger.Warn("failed to encode apply metadata for persistence", "error", err)
			return
		}
		if err := req.OnStateChange(&engine.ResumeState{
			MigrationContext: migCtx,
			Metadata:         encoded,
		}); err != nil {
			// The apply carries on: a failed save only costs crash recovery.
			// The branch is not treated as recorded, so a drive that ends
			// before its deploy request deletes it rather than keeping a
			// branch no successor can find.
			e.logger.Warn("resume state was not saved; a resuming driver will not find this branch",
				"database", req.Database, "branch", meta.BranchName, "error", err)
			return
		}
		recordedBranch = meta.BranchName
		recordedDeployRequest = meta.DeployRequestID
	}

	// Capture the per-keyspace VSchema diffs carried on the plan annotations so
	// they can be surfaced from stored state alongside the deploy's VSchema
	// status, without a synthetic task row. Empty when no namespace changes its
	// VSchema.
	vschemaDiffs := vschemaDiffsFromChanges(req.Changes)

	// Create or reuse a branch
	existingBranch := operatorBranch(req.Options)
	var branchName string
	branchStart := time.Now()

	// A branch SchemaBot creates exists only to carry this apply's DDL into a
	// deploy request. Once that deploy request exists it owns the teardown
	// (AutoDeleteBranch); until then nothing does, so an apply that fails while
	// preparing the branch would strand it. Branches are quota'd, and the
	// failures in this window are the ordinary ones — DDL the engine refuses —
	// so the strand accumulates until branch creation itself starts failing for
	// unrelated schema changes. ownedBranch names the branch this apply is
	// responsible for; it is cleared once the deploy request takes ownership,
	// and it is never set for an operator-supplied branch, which SchemaBot does
	// not own.
	//
	// A create-deploy-request response lost to a timeout leaves ownedBranch set
	// even though the deploy request may exist server-side. Deleting the branch
	// is still the right cleanup there, not a hazard: deploying is a separate,
	// later call that only runs after the create succeeded client-side, so the
	// orphan carries no running schema change, and the apply records the deploy
	// request identifier only after a successful response, so no retry will
	// ever drive it. Should the API refuse to delete a branch while its deploy
	// request is open, the refusal surfaces on the cleanup's error path with
	// the identifiers for manual reclamation.
	//
	// A drive whose context ends is usually handing the apply back, not
	// failing it: the operator cancels a drive when its lease is lost, when it
	// looks stalled, or when the instance shuts down, and in each case another
	// driver resumes the apply from its stored state. When that state names
	// this branch, the branch is the resume's starting point, and after a lost
	// lease a peer may already be preparing it, so it is kept. A branch the
	// stored state does not name can never be resumed, so it is deleted like
	// any other failure's. So is the branch of a drive an operator cancelled
	// (engine.CancelledByOperator): no driver resumes a cancelled apply, and
	// no deploy request exists yet to tear the branch down.
	ownedBranch := ""
	defer func() {
		if retErr == nil || ownedBranch == "" {
			return
		}
		cancelledByOperator := engine.CancelledByOperator(ctx)
		if ctx.Err() != nil && recordedBranch == ownedBranch && !cancelledByOperator {
			e.applyLogger(req).Info("drive ended before the deploy request was created; keeping the branch for the driver that resumes the apply",
				"organization", org, "planetscale_database", req.Database, "branch", ownedBranch, "apply_error", retErr)
			return
		}
		// A branch the stored state names stays resumable until the delete
		// lands, so its delete follows the drive's context; one it does not
		// name, or one whose apply an operator cancelled, is deleted even
		// after the drive's context ends.
		deleteCtx := ctx
		if recordedBranch != ownedBranch || cancelledByOperator {
			deleteCtx = context.WithoutCancel(ctx)
		}
		e.deleteOwnedBranch(deleteCtx, e.applyLogger(req), client, org, req.Database, ownedBranch, retErr)
	}()

	// Once the deploy request exists, an apply that fails before its deploy
	// begins leaves the deploy request open and deployable, and its
	// auto_delete_branch never fires, so the branch stays against quota. A
	// failure, as opposed to a drive whose context ended, settles the apply
	// failed and no driver comes back for it, so the deploy request is closed
	// and the branch SchemaBot created for it deleted. A drive whose context
	// ended is handing the apply back (or an operator's cancel is retiring the
	// deploy request through the engine's Cancel), so the deploy request is
	// left to whoever takes it over. The apply is not settled failed until this
	// drive returns, and a drive that loses its lease during the cleanup is
	// handed back like any other, so the cleanup runs under the drive's context
	// and stops at the first sign of it ending rather than closing or deleting
	// what a successor resumes against.
	//
	// A deploy whose outcome is unknown (engine.OutcomeUnknownError) is not
	// retired either: the deploy call failed without a refusal, no read of the
	// deploy request can show its deploy did not start, and recovery re-reads
	// this same deploy request, so it and its branch are left in place.
	//
	// A drive whose context ends after the close has landed but before the
	// failure is recorded hands the apply back with stored state naming a
	// deploy request that is now closed and never deployed. A successor that
	// reads it as ready reattaches to it as closed before deploying, and
	// Progress settles the apply as cancelled, not as the failure that caused
	// the close; one that reads it as refused (error) reports the refusal as
	// the apply's failure. The closed deploy request deployed nothing, so the
	// target is safe either way; only the ready case's verdict differs from
	// the failure that caused the close.
	//
	// A deploy whose outcome is unknown is not retired either: the apply pauses
	// for a recovery that re-reads this deploy request and deploys it only if
	// it still reads ready, and the deploy may already be starting, so closing
	// it would undo the recovery and could race the deploy.
	//
	// createdDeployRequest names the deploy request; deployRequestBranch is the
	// branch it took over from ownedBranch, empty for an operator-supplied one.
	var createdDeployRequest uint64
	var deployRequestBranch string
	defer func() {
		if retErr == nil || createdDeployRequest == 0 {
			return
		}
		if ctx.Err() != nil {
			e.logDeployRequestLeftToSuccessor(ctx, req, handedBackDeployRequest{
				org: org, branch: branchName, deployRequest: createdDeployRequest, deployRequestBranch: deployRequestBranch,
				recordedDeployRequest: recordedDeployRequest, recordedBranch: recordedBranch,
			}, retErr)
			return
		}
		if engine.IsOutcomeUnknown(retErr) {
			leaveDeployRequestOfUnknownDeployOutcome(e.applyLogger(req), org, req.Database, createdDeployRequest, branchName, retErr)
			return
		}
		e.retireDeployRequestOfFailedApply(ctx, e.applyLogger(req), client, org, req.Database, createdDeployRequest, deployRequestBranch, retErr)
	}()

	if existingBranch != "" {
		// Reuse existing branch: wait for ready, refresh schema from main, wait again
		branchName = existingBranch
		if branchName == main {
			return nil, engine.NewPermanentError("cannot reuse the %s branch: use a development branch", main)
		}
		persistState(&psMetadata{BranchName: branchName})
		emitEvent(engine.ApplyEvent{
			Message:  fmt.Sprintf("Reusing branch %s", branchName),
			Metadata: map[string]string{"branch": branchName},
			NewState: state.Apply.PreparingBranch,
		})

		// Verify branch exists
		if _, err := client.GetBranch(ctx, &ps.GetDatabaseBranchRequest{
			Organization: org, Database: req.Database, Branch: branchName,
		}); err != nil {
			return nil, fmt.Errorf("branch %s not found: %w", branchName, err)
		}

		// Wait for branch to be ready (may be initializing from a prior create)
		if err := e.waitForBranchReady(ctx, client, org, req.Database, branchName, emitEvent); err != nil {
			return nil, fmt.Errorf("wait for branch %s: %w", branchName, err)
		}

		// Sync with main to pick up latest schema
		emitEvent(engine.ApplyEvent{
			Message:  fmt.Sprintf("Refreshing schema for branch %s from %s", branchName, main),
			Metadata: map[string]string{"branch": branchName},
		})
		if err := client.RefreshSchema(ctx, org, req.Database, branchName); err != nil {
			return nil, fmt.Errorf("refresh schema for branch %s: %w", branchName, err)
		}

		// Wait for sync to complete
		if err := e.waitForBranchReady(ctx, client, org, req.Database, branchName, emitEvent); err != nil {
			return nil, fmt.Errorf("wait for schema refresh %s: %w", branchName, err)
		}
		elapsed := ui.FormatHumanDuration(time.Since(branchStart).Round(time.Second))
		emitEvent(engine.ApplyEvent{
			Message:  fmt.Sprintf("Branch %s schema refreshed (%s)", branchName, elapsed),
			Metadata: map[string]string{"branch": branchName},
			NewState: state.Apply.ApplyingBranchChanges,
		})

	} else {
		// Create a new branch
		branchName = GenerateBranchName(req.Database, req.PlanID)
		persistState(&psMetadata{BranchName: branchName})
		emitEvent(engine.ApplyEvent{
			Message:  fmt.Sprintf("Creating branch %s", branchName),
			Metadata: map[string]string{"branch": branchName},
			NewState: state.Apply.PreparingBranch,
		})

		resumed, err := e.createBranchOrResumeReused(ctx, client, req, branchName)
		if err != nil {
			return nil, err
		}
		if resumed != nil {
			return resumed, nil
		}
		ownedBranch = branchName

		// Wait for branch to be ready
		if err := e.waitForBranchReady(ctx, client, org, req.Database, branchName, emitEvent); err != nil {
			return nil, fmt.Errorf("wait for branch: %w", err)
		}
		elapsed := ui.FormatHumanDuration(time.Since(branchStart).Round(time.Second))
		emitEvent(engine.ApplyEvent{
			Message:  fmt.Sprintf("Branch %s ready (%s)", branchName, elapsed),
			Metadata: map[string]string{"branch": branchName},
			NewState: state.Apply.ApplyingBranchChanges,
		})
	}

	// Get branch credentials for MySQL access (used for DDL apply and validation).
	pwCtx, pwCancel := context.WithTimeout(ctx, 10*time.Second)
	defer pwCancel()

	password, err := client.CreateBranchPassword(pwCtx, &ps.DatabaseBranchPasswordRequest{
		Organization: org,
		Database:     req.Database,
		Branch:       branchName,
		Role:         "admin",
		TTL:          branchPasswordTTL(len(req.SchemaFiles)),
	})
	if err != nil {
		return nil, fmt.Errorf("create branch password: %w", err)
	}

	// For reused branches, verify the branch schema matches main. If the
	// branch has stale DDL from a previous failed apply, RefreshSchema won't
	// remove it — the branch will be ahead of main, producing inverted
	// diffs (e.g., DROP COLUMN instead of ADD COLUMN).
	// Uses MySQL to fetch the branch schema (real-time, no API staleness).
	if existingBranch != "" {
		keyspaces := sortedKeyspaces(req.SchemaFiles)
		if err := e.verifyBranchMatchesMain(ctx, client, org, req.Database, branchName, main, keyspaces, password); err != nil {
			return nil, fmt.Errorf("branch %s has stale changes from a previous apply — delete the branch and retry without --branch: %w", branchName, err)
		}
	}

	// Apply DDL and VSchema changes to all keyspaces
	emitEvent(engine.ApplyEvent{
		Message:  "Applying changes to branch",
		Metadata: map[string]string{"branch": branchName},
		NewState: state.Apply.ApplyingBranchChanges,
	})
	if err := e.applyChangesToBranch(ctx, req.Changes, req.SchemaFiles, password, client, org, req.Database, branchName, emitEvent); err != nil {
		return nil, fmt.Errorf("apply changes to branch: %w", err)
	}
	ddlCount := 0
	for _, sc := range req.Changes {
		ddlCount += len(sc.TableChanges)
	}
	emitEvent(engine.ApplyEvent{
		Message:  fmt.Sprintf("Applied %d DDL changes to branch %s", ddlCount, branchName),
		Metadata: map[string]string{"branch": branchName},
		NewState: state.Apply.ValidatingBranch,
	})

	// Verify the branch now matches the desired schema. If DDL application
	// was partial or the branch had stale state, some tables may still differ.
	// Catch this before creating the deploy request to prevent deploying
	// unexpected changes (e.g., DROP COLUMN when ADD COLUMN was intended).
	//
	// DDL is fetched via MySQL (real-time), but VSchema is fetched via the
	// PlanetScale API which may return stale data after UpdateKeyspaceVSchema.
	// Retry up to 30s to allow the API to converge.
	keyspaces := sortedKeyspaces(req.SchemaFiles)
	if err := e.verifyBranchMatchesDesiredWithRetry(ctx, client, org, req.Database, branchName, keyspaces, req.SchemaFiles, ignored, password); err != nil {
		return nil, fmt.Errorf("branch validation failed after DDL apply: %w", err)
	}
	emitEvent(engine.ApplyEvent{
		Message:  "Branch schema validated — matches desired state",
		Metadata: map[string]string{"branch": branchName},
		NewState: state.Apply.CreatingDeployRequest,
	})

	// Capture existing migration_contexts before deploy so we can discover the new one
	existingContexts := e.captureExistingContexts(ctx, client, req.Database, req.Credentials)

	// Check defer options
	deferCutover := req.Options["defer_cutover"] == "true"
	deferDeploy := req.Options["defer_deploy"] == "true"

	// Create deploy request and wait for it to be ready.
	// The server computes the schema diff asynchronously — poll until the deploy
	// request transitions from "pending" to "ready" (or "no_changes"/"error").
	drStart := time.Now()
	autoDeleteBranch := deployRequestDeletesBranch(req.Options)
	e.logger.Info("creating deploy request",
		"database", req.Database,
		"branch", branchName,
		"auto_delete_branch", autoDeleteBranch,
	)
	dr, err := e.createDeployRequest(ctx, client, org, req.Database, branchName, main, autoDeleteBranch)
	if err != nil {
		return nil, fmt.Errorf("create deploy request: %w", err)
	}
	// The deploy request now owns the branch's teardown.
	createdDeployRequest = dr.Number
	deployRequestBranch = ownedBranch
	ownedBranch = ""
	emitEvent(deployRequestCreatedEvent(dr, branchName))
	persistState(&psMetadata{
		BranchName:            branchName,
		DeployRequestID:       dr.Number,
		DeployRequestURL:      dr.HtmlURL,
		VSchemaDiffs:          vschemaDiffs,
		ExistingMigrationCtxs: existingContexts,
	})
	dr, err = e.waitForDeployRequestPending(ctx, client, org, req.Database, dr, emitEvent)
	if err != nil {
		return nil, err
	}
	if dr.DeploymentState == deployState.Error {
		errMsg := formatDeployRequestError(dr)
		emitEvent(engine.ApplyEvent{
			Message:  errMsg,
			Metadata: map[string]string{"deploy_request_id": fmt.Sprintf("%d", dr.Number)},
		})
		return nil, fmt.Errorf("%s", errMsg)
	}
	if dr.DeploymentState == deployState.NoChanges {
		emitEvent(engine.ApplyEvent{
			Message:  fmt.Sprintf("Deploy request #%d: no changes detected", dr.Number),
			Metadata: map[string]string{"deploy_request_id": fmt.Sprintf("%d", dr.Number)},
		})
		return e.noChangesApplyResult(req, org, "no changes detected", migCtx, &psMetadata{
			BranchName:            branchName,
			DeployRequestID:       dr.Number,
			DeployRequestURL:      dr.HtmlURL,
			VSchemaDiffs:          vschemaDiffs,
			ExistingMigrationCtxs: existingContexts,
		})
	}

	// Log the raw deploy request fields for debugging instant DDL detection.
	if dr.Deployment != nil {
		e.logger.Info("deploy request deployment info",
			"database", req.Database,
			"deploy_request", dr.Number,
			"instant_ddl_eligible", dr.Deployment.InstantDDLEligible,
			"deployment_state", dr.Deployment.State,
		)
	} else {
		e.logger.Warn("deploy request has nil deployment",
			"database", req.Database,
			"deploy_request", dr.Number,
			"deploy_state", dr.DeploymentState,
		)
	}
	useInstant := e.decideInstantDDL(req, dr, deferCutover, "fresh")

	drElapsed := ui.FormatHumanDuration(time.Since(drStart).Round(time.Second))
	readyMsg := fmt.Sprintf("Deploy request #%d ready (%s)", dr.Number, drElapsed)
	if useInstant {
		readyMsg += " — instant DDL eligible"
	}
	emitEvent(engine.ApplyEvent{
		Message: readyMsg,
		Metadata: map[string]string{
			"deploy_request_id":  fmt.Sprintf("%d", dr.Number),
			"deploy_request_url": dr.HtmlURL,
			"instant_ddl":        fmt.Sprintf("%t", useInstant),
		},
	})

	if deferCutover {
		if err := e.verifyCutoverHeld(ctx, client, org, req.Database, dr.Number); err != nil {
			return nil, err
		}
	}

	// Deferred deploy: don't call DeployDeployRequest yet. The user will review
	// the deploy request diff on PlanetScale and trigger via `schemabot cutover`.
	if deferDeploy {
		e.logger.Info("deferring deploy — user must trigger via cutover",
			"database", req.Database,
			"deploy_request", dr.Number,
			"use_instant", useInstant,
		)
		meta, encErr := encodePSMetadata(&psMetadata{
			BranchName:            branchName,
			DeployRequestID:       dr.Number,
			DeployRequestURL:      dr.HtmlURL,
			IsInstant:             useInstant,
			DeferredDeploy:        true,
			VSchemaDiffs:          vschemaDiffs,
			ExistingMigrationCtxs: existingContexts,
		})
		if encErr != nil {
			return nil, fmt.Errorf("encode metadata for deferred deploy request #%d: %w", dr.Number, encErr)
		}
		suffix := ""
		if useInstant {
			suffix = " (instant DDL)"
		}
		return &engine.ApplyResult{
			Accepted: true,
			Message:  fmt.Sprintf("Deploy request #%d ready%s — waiting for deploy", dr.Number, suffix),
			ResumeState: &engine.ResumeState{
				MigrationContext: migCtx,
				Metadata:         meta,
			},
		}, nil
	}

	// Deploy (starts the schema change). PlanetScale may still be validating
	// the deploy request even after it leaves the pending state, and transient
	// API errors may occur; deployDeployRequest absorbs both.
	deployNumber := dr.Number
	dr, err = e.deployDeployRequest(ctx, client, org, req.Database, deployNumber, useInstant, emitEvent)
	if err != nil {
		return nil, e.unknownDeployOutcomeNeedsRecord(err, recordedDeployRequest == deployNumber, req.Database, deployNumber)
	}

	emitEvent(engine.ApplyEvent{
		Message: fmt.Sprintf("Deploy request #%d deployed", dr.Number),
		Metadata: map[string]string{
			"deploy_request_id": fmt.Sprintf("%d", dr.Number),
			"instant_ddl":       fmt.Sprintf("%t", useInstant),
		},
	})

	// Discover migration_context by diffing current SHOW VITESS_MIGRATIONS against
	// the pre-deploy baseline. Retries because Vitess may not have created migrations
	// immediately after the deploy request is submitted.
	migrationContext := e.discoverSchemaChangeContextWithRetry(ctx, client, req.Database, req.Credentials, existingContexts, dr.CreatedAt)

	meta, err := encodePSMetadata(&psMetadata{
		BranchName:            branchName,
		DeployRequestID:       dr.Number,
		DeployRequestURL:      dr.HtmlURL,
		IsInstant:             useInstant,
		VSchemaDiffs:          vschemaDiffs,
		ExistingMigrationCtxs: existingContexts,
	})
	if err != nil {
		return nil, fmt.Errorf("encode metadata for deploy request #%d: %w", dr.Number, err)
	}

	return &engine.ApplyResult{
		Accepted: true,
		Message:  fmt.Sprintf("Deploy request #%d created", dr.Number),
		ResumeState: &engine.ResumeState{
			MigrationContext: migrationContext,
			Metadata:         meta,
		},
	}, nil
}

// handedBackDeployRequest describes a deploy request a drive created and then
// handed back unretired because its context ended: the branch it is on, the
// branch it took over from the drive (empty for an operator-supplied one), and
// what the drive's last landed save names.
type handedBackDeployRequest struct {
	org                   string
	branch                string
	deployRequest         uint64
	deployRequestBranch   string
	recordedDeployRequest uint64
	recordedBranch        string
}

// logDeployRequestLeftToSuccessor logs how the driver that takes over the
// apply finds a deploy request this drive created and left in place. A deploy
// request no landed save names is still found by a resume from the branch the
// stored state names, which adopts the open deploy request it finds there, or
// by a drive that starts the apply again on a branch SchemaBot generated. The
// branch name is a function of the database and the plan, so that drive finds
// the name taken and lists the branch's open deploy requests before it does
// anything else (createBranchOrResumeReused). Nothing else can find it, so
// otherwise the log says to close it by hand.
func (e *Engine) logDeployRequestLeftToSuccessor(ctx context.Context, req *engine.ApplyRequest, h handedBackDeployRequest, retErr error) {
	attrs := []any{"organization", h.org, "planetscale_database", req.Database, "deploy_request", h.deployRequest, "branch", h.branch, "apply_error", retErr}
	cancelled := engine.CancelledByOperator(ctx)
	switch {
	case h.recordedDeployRequest == h.deployRequest:
		e.applyLogger(req).Info("drive ended after the deploy request was created; leaving the deploy request to the driver or control operation that takes over the apply", attrs...)
	case h.recordedBranch == h.branch && !cancelled:
		e.applyLogger(req).Info("drive ended after the deploy request was created, but no save naming it landed; the driver that resumes the apply finds it open on the branch and adopts it", attrs...)
	case h.deployRequestBranch != "" && !cancelled:
		e.applyLogger(req).Info("drive ended after the deploy request was created, but no save naming it landed; the driver that starts the apply again finds the branch name taken, finds the deploy request open on the branch, and adopts it", attrs...)
	default:
		e.applyLogger(req).Warn("drive ended after the deploy request was created, but no save naming it landed and no driver resumes the apply from its branch; close it by hand", attrs...)
	}
}

// createBranchOrResumeReused creates the generated branch for a fresh apply, or
// resumes the apply when the branch name is already taken and the branch carries
// a deploy request. A non-nil result is the outcome of that resume, and the
// caller returns it as the apply's. A nil result and a nil error mean the branch
// is the apply's own, new or reused with no open deploy request, and the drive
// carries on preparing it.
//
// An earlier drive of this apply made a reused branch, and if its saves were
// lost it may also have opened a deploy request on it. Creating another one
// beside it, or failing and deleting a branch that still carries it, would
// leave the first deploy request with nothing tracking it (RC-1).
func (e *Engine) createBranchOrResumeReused(ctx context.Context, client psclient.PSClient, req *engine.ApplyRequest, branchName string) (*engine.ApplyResult, error) {
	org := credOrg(req.Credentials)
	main := mainBranch(req.Credentials)
	_, reused, err := e.createBranch(ctx, client, org, req.Database, branchName, main)
	if err != nil {
		return nil, fmt.Errorf("create branch: %w", err)
	}
	if !reused {
		return nil, nil
	}

	// The branch's open deploy requests are listed before anything else touches
	// it, the same check a resume makes. A listing that fails pauses the apply
	// without claiming the branch, so a failure never deletes a branch whose
	// deploy request could not be read.
	open, err := e.openDeployRequests(ctx, client, org, req.Database, branchName, main)
	if err != nil {
		e.applyLogger(req).Warn("could not list the open deploy requests of a reused branch; pausing the apply and keeping the branch, since a deploy request on it may be deploying",
			"organization", org, "planetscale_database", req.Database, "branch", branchName, "error", err)
		return nil, engine.NewOutcomeUnknownError("check reused branch %s for an open deploy request: %w", branchName, err)
	}
	if len(open) == 0 {
		e.applyLogger(req).Info("the reused branch has no open deploy request; carrying on as its owner",
			"organization", org, "planetscale_database", req.Database, "branch", branchName)
		return nil, nil
	}

	// With an open deploy request the apply is a resume from this branch:
	// resumeApply adopts a single deploy request, refuses several, and does the
	// cleanup of its own failures.
	encoded, err := encodePSMetadata(&psMetadata{BranchName: branchName})
	if err != nil {
		return nil, fmt.Errorf("encode metadata for reused branch %s: %w", branchName, err)
	}
	e.applyLogger(req).Info("the reused branch already has an open deploy request; resuming from the branch instead of creating another",
		"organization", org, "planetscale_database", req.Database, "branch", branchName, "open_deploy_requests", len(open))
	migrationContext := ""
	if req.ResumeState != nil {
		migrationContext = req.ResumeState.MigrationContext
	}
	req.ResumeState = &engine.ResumeState{MigrationContext: migrationContext, Metadata: encoded}
	resumed, err := e.resumeApply(ctx, client, org, req)
	if errors.Is(err, engine.ErrReattachFailed) {
		// A transient failure to reattach leaves the deploy request deploying.
		// The resume callers pause on it, but this is a first dispatch, whose
		// caller pauses only on an unknown outcome and fails the apply on any
		// other error (AV-4). Reported as an unknown outcome, the apply pauses,
		// and its recovery adopts the same deploy request again.
		return nil, engine.NewOutcomeUnknownError("reattach to the open deploy request on reused branch %s: %w", branchName, err)
	}
	if err != nil {
		return nil, err
	}
	return resumed, nil
}

// applyChangesToBranch applies VSchema and DDL changes to all keyspaces.
// VSchema updates are applied sequentially (PlanetScale rejects concurrent
// VSchema writes during schema snapshots). DDL is applied in parallel after
// all VSchema changes are committed.
func (e *Engine) applyChangesToBranch(ctx context.Context, changes []engine.SchemaChange, schemaFiles schema.SchemaFiles, password *ps.DatabaseBranchPassword, client psclient.PSClient, org, database, branchName string, emitEvent func(engine.ApplyEvent)) error {
	if len(changes) == 0 {
		e.logger.Debug("no changes to apply to branch", "branch", branchName)
		return nil
	}

	total := len(changes)
	var applied atomic.Int32

	// Serialize event callbacks — OnEvent mutates shared apply state.
	var eventMu sync.Mutex
	safeEmit := func(event engine.ApplyEvent) {
		eventMu.Lock()
		defer eventMu.Unlock()
		emitEvent(event)
	}

	safeEmit(engine.ApplyEvent{
		Message:  fmt.Sprintf("Applying changes to %d keyspaces on branch %s", total, branchName),
		Metadata: map[string]string{"branch": branchName},
		NewState: state.Apply.ApplyingBranchChanges,
	})

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(maxConcurrentKeyspaces)
	for _, sc := range changes {
		g.Go(func() error {
			if err := e.applyKeyspaceChanges(gCtx, sc, schemaFiles, password, client, org, database, branchName, safeEmit); err != nil {
				return err
			}
			n := int(applied.Add(1))
			safeEmit(engine.ApplyEvent{
				Message:  fmt.Sprintf("Applied keyspace %s (%d/%d)", sc.Namespace, n, total),
				Metadata: map[string]string{"keyspace": sc.Namespace},
			})
			return nil
		})
	}
	return g.Wait()
}

// applyKeyspaceChanges applies VSchema and DDL for a single keyspace with retries.
// A transient failure is retried until maxRetries of them occur in a row. A
// rejection because PlanetScale is taking a schema snapshot of the branch is
// retried with a longer backoff for up to snapshotRetryWait from the first such
// rejection: a snapshot of a large sharded branch can outlast any small attempt
// count, and it clears on its own. The two budgets are independent, so a
// snapshot rejection between transient failures starts their count again.
func (e *Engine) applyKeyspaceChanges(ctx context.Context, sc engine.SchemaChange, schemaFiles schema.SchemaFiles, password *ps.DatabaseBranchPassword, client psclient.PSClient, org, database, branchName string, emitEvent func(engine.ApplyEvent)) error {
	start := time.Now()
	e.logger.Info(fmt.Sprintf("applying changes to keyspace %s on branch %s", sc.Namespace, branchName),
		"keyspace", sc.Namespace,
		"ddl_count", len(sc.TableChanges),
		"has_vschema", sc.Metadata["vschema_changed"] == "true",
		"branch", branchName,
	)

	var lastErr error
	var snapshotSince time.Time
	transientFailures := 0
	for attempt := 1; ; attempt++ {
		err := e.applyKeyspaceChangesOnce(ctx, sc, schemaFiles, password, client, org, database, branchName)
		if err == nil {
			e.logger.Info(fmt.Sprintf("keyspace %s changes applied (%s)", sc.Namespace, time.Since(start).Round(time.Second)), "keyspace", sc.Namespace, "elapsed", time.Since(start).Round(time.Second))
			return nil
		}
		lastErr = err
		e.logger.Error(fmt.Sprintf("keyspace %s apply attempt %d failed", sc.Namespace, attempt), "keyspace", sc.Namespace, "database", database, "branch", branchName, "attempt", attempt, "error", err)
		if !isRetryableEngineError(err) {
			return engine.NewPermanentError("apply keyspace %s: %w", sc.Namespace, err)
		}

		delay := retryDelay(attempt, lastErr)
		var reason string
		if isSnapshotInProgress(err) {
			if snapshotSince.IsZero() {
				snapshotSince = time.Now()
			}
			transientFailures = 0
			left := snapshotRetryWait - time.Since(snapshotSince)
			if delay > left {
				return fmt.Errorf("apply keyspace %s: PlanetScale was still taking a schema snapshot of branch %s after %s (%d attempts): %w", sc.Namespace, branchName, snapshotRetryWait, attempt, lastErr)
			}
			reason = snapshotRetryReason(left)
		} else {
			transientFailures++
			if transientFailures >= maxRetries {
				return fmt.Errorf("apply keyspace %s (after %d transient failures in a row, %d attempts in all): %w", sc.Namespace, transientFailures, attempt, lastErr)
			}
			reason = transientRetryReason(maxRetries - transientFailures)
		}

		e.logger.Warn("retrying keyspace apply", "keyspace", sc.Namespace, "attempt", attempt+1, "delay", delay.Round(time.Millisecond), "error", lastErr)
		emitEvent(keyspaceRetryEvent(sc.Namespace, branchName, attempt+1, delay, reason))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

// keyspaceRetryEvent puts a keyspace retry on the apply's timeline. A schema
// snapshot can defer a keyspace's changes for minutes, and saying so is what
// tells an operator, and the driver, that the apply is waiting rather than
// wedged. The reason is a fixed phrase: the raw error stays in the server log.
func keyspaceRetryEvent(keyspace, branch string, attempt int, delay time.Duration, reason string) engine.ApplyEvent {
	return engine.ApplyEvent{
		Message:  fmt.Sprintf("Retrying keyspace %s on branch %s in %s (attempt %d): %s", keyspace, branch, ui.FormatHumanDuration(delay.Round(time.Second)), attempt, reason),
		Metadata: map[string]string{"keyspace": keyspace, "branch": branch},
	}
}

// snapshotRetryReason says how much of the snapshot window is left, so a retry
// late in the window does not read as though the whole window were still ahead.
func snapshotRetryReason(left time.Duration) string {
	return fmt.Sprintf("PlanetScale is taking a schema snapshot of the branch. SchemaBot retries for up to %s more.", ui.FormatHumanDuration(left.Round(time.Second)))
}

// codeSpans renders names as code spans in an English list, for the tables a
// refusal names.
func codeSpans(names []string) string {
	spans := make([]string, len(names))
	for i, name := range names {
		spans[i] = ui.CodeSpan(name)
	}
	return ui.JoinWithAnd(spans)
}

// transientRetryReason says how many more transient failures in a row the
// keyspace can take before it fails.
func transientRetryReason(left int) string {
	retries := "times"
	if left == 1 {
		retries = "time"
	}
	return fmt.Sprintf("the previous attempt hit a temporary error. SchemaBot retries up to %d more %s. The server log has the cause.", left, retries)
}

// applyKeyspaceChangesOnce applies VSchema and DDL for a single keyspace in one attempt.
func (e *Engine) applyKeyspaceChangesOnce(ctx context.Context, sc engine.SchemaChange, schemaFiles schema.SchemaFiles, password *ps.DatabaseBranchPassword, client psclient.PSClient, org, database, branchName string) error {
	// Apply VSchema first — vtgate needs VSchema to route DDL correctly
	if vschemaContent := getVSchemaContent(sc, schemaFiles); vschemaContent != "" {
		if err := e.updateBranchVSchema(ctx, client, org, database, branchName, sc.Namespace, vschemaContent); err != nil {
			return fmt.Errorf("update vschema for %s: %w", sc.Namespace, err)
		}
		e.logger.Info(fmt.Sprintf("applied vschema for %s on branch %s", sc.Namespace, branchName), "keyspace", sc.Namespace, "branch", branchName)
	}

	if len(sc.TableChanges) == 0 {
		e.logger.Debug("no DDL for keyspace, vschema-only", "keyspace", sc.Namespace, "branch", branchName)
		return nil
	}

	// Build DSN targeting this specific keyspace.
	// TLS is configured automatically when RegisterMTLS has been called.
	mysqlCfg := mysql.NewConfig()
	mysqlCfg.User = password.Username
	mysqlCfg.Passwd = password.PlainText
	mysqlCfg.Net = "tcp"
	mysqlCfg.Addr = password.Hostname
	mysqlCfg.DBName = sc.Namespace
	mysqlCfg.InterpolateParams = true
	if mtlsRegistered.Load() {
		mysqlCfg.TLSConfig = mtlsConfigName
	}
	dsn := mysqlCfg.FormatDSN()

	db, err := sql.Open("block-mysql", dsn)
	if err != nil {
		return fmt.Errorf("open branch connection for %s: %w", sc.Namespace, err)
	}
	defer utils.CloseAndLog(db)

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping branch for %s: %w", sc.Namespace, err)
	}

	for _, tc := range sc.TableChanges {
		e.logger.Info(fmt.Sprintf("applying DDL to %s.%s on branch", sc.Namespace, tc.Table),
			"keyspace", sc.Namespace,
			"table", tc.Table,
			"operation", tc.Operation,
			"ddl", tc.DDL,
		)
		if _, err := db.ExecContext(ctx, tc.DDL); err != nil {
			return fmt.Errorf("execute DDL on %s.%s: %w\nstatement: %s", sc.Namespace, tc.Table, err, tc.DDL)
		}
	}
	return nil
}

// getVSchemaContent extracts the vschema.json content for a keyspace from schema files.
// Returns empty string if no VSchema change is needed.
func getVSchemaContent(sc engine.SchemaChange, schemaFiles schema.SchemaFiles) string {
	if sc.Metadata["vschema_changed"] != "true" {
		return ""
	}
	if ns, ok := schemaFiles[sc.Namespace]; ok && ns != nil {
		if content, ok := ns.Files["vschema.json"]; ok {
			return content
		}
	}
	return ""
}

// updateBranchVSchema updates the VSchema for a keyspace on a branch
// using the PlanetScale SDK's UpdateKeyspaceVSchema endpoint.
func (e *Engine) updateBranchVSchema(ctx context.Context, client psclient.PSClient, org, database, branch, keyspace, vschemaJSON string) error {
	e.logger.Info(fmt.Sprintf("updating VSchema for %s on branch %s", keyspace, branch),
		"branch", branch,
		"keyspace", keyspace,
	)
	_, err := client.UpdateKeyspaceVSchema(ctx, &ps.UpdateKeyspaceVSchemaRequest{
		Organization: org,
		Database:     database,
		Branch:       branch,
		Keyspace:     keyspace,
		VSchema:      vschemaJSON,
	})
	if err != nil {
		return fmt.Errorf("update vschema for keyspace %s on branch %s: %w", keyspace, branch, err)
	}
	return nil
}

// diffBranchForResume diffs the working branch's current schema against the
// desired schema, keyed by keyspace. The result is what the branch differs by,
// not what the resume may run: remainingPlannedChanges bounds it by the plan.
func (e *Engine) diffBranchForResume(currentSchema map[string][]table.TableSchema, schemaFiles schema.SchemaFiles) (map[string][]engine.TableChange, error) {
	diff := make(map[string][]engine.TableChange)
	for _, keyspace := range sortedKeyspaces(schemaFiles) {
		desiredTableSchemas, err := parseDesiredSchemas(keyspace, schemaFiles[keyspace])
		if err != nil {
			return nil, err
		}

		plan, err := lint.PlanChanges(currentSchema[keyspace], desiredTableSchemas, nil, e.linter.SpiritConfig())
		if err != nil {
			return nil, fmt.Errorf("diff keyspace %s for resume: %w", keyspace, err)
		}
		for _, pc := range plan.Changes {
			stmtType, _, classifyErr := ddl.ClassifyStatement(pc.Statement)
			if classifyErr != nil {
				return nil, fmt.Errorf("classify statement in keyspace %s: %w", keyspace, classifyErr)
			}
			diff[keyspace] = append(diff[keyspace], engine.TableChange{
				Table:     pc.TableName,
				Operation: stmtType,
				DDL:       pc.Statement,
			})
		}
	}
	return diff, nil
}

// unknownDeployOutcomeNeedsRecord returns the error a deploy of deploy request
// number ended with. A deploy whose outcome is unknown can only be recovered by
// re-reading the deploy request the stored resume state names, so when recorded
// reports that the resume state does not name it, the error is made permanent:
// a recovery would start the apply over and could deploy a second request
// beside one that may be running.
func (e *Engine) unknownDeployOutcomeNeedsRecord(err error, recorded bool, database string, number uint64) error {
	if !engine.IsOutcomeUnknown(err) || recorded {
		return err
	}
	e.logger.Error("deploy outcome is unknown and the resume state does not name the deploy request; failing the apply rather than pausing it for a recovery that could not find the deploy request",
		"database", database, "deploy_request", number, "error", err)
	return engine.NewPermanentError("deploy request #%d may have started, but the resume state does not name it for recovery: %w", number, err)
}

// saveResumeState records a resume milestone through OnStateChange, reporting
// whether the save landed. A save that does not land costs only crash
// recovery: the apply carries on, and the result it returns carries the same
// state for the caller to store.
func (e *Engine) saveResumeState(req *engine.ApplyRequest, rs *engine.ResumeState, milestone string) bool {
	if req.OnStateChange == nil {
		return false
	}
	if err := req.OnStateChange(rs); err != nil {
		e.logger.Warn("resume state was not saved; the apply continues and returns the state with its result",
			"database", req.Database, "milestone", milestone, "error", err)
		return false
	}
	return true
}

// recordDeployRequestOnResume names the deploy request a resume created or
// adopted in meta and saves it as the apply's resume state, reporting whether
// the save landed. adopted is recorded with it, so a later drive that
// recovers the deploy request knows it was not created by this engine and
// reads back the settings it would otherwise rely on by construction. The
// record carries what the fresh drive's does: the plan's VSchema diffs, so
// the apply renders its VSchema change from stored state, and
// existingContexts, the baseline of Vitess contexts the deploy's own context
// is discovered against. A deploy that may already have started is recorded
// with a nil baseline, since one captured now would hold its own context and
// hide it from the reattach's discovery, which then selects without one.
func (e *Engine) recordDeployRequestOnResume(req *engine.ApplyRequest, meta *psMetadata, dr *ps.DeployRequest, adopted bool, existingContexts map[string]MigrationContextTimestamps) (bool, error) {
	meta.DeployRequestID = dr.Number
	meta.DeployRequestURL = dr.HtmlURL
	meta.DeployRequestAdopted = adopted
	meta.VSchemaDiffs = vschemaDiffsFromChanges(req.Changes)
	meta.ExistingMigrationCtxs = existingContexts
	recordedMeta, err := encodePSMetadata(meta)
	if err != nil {
		return false, fmt.Errorf("encode metadata for deploy request #%d on resume: %w", dr.Number, err)
	}
	return e.saveResumeState(req, &engine.ResumeState{
		MigrationContext: req.ResumeState.MigrationContext,
		Metadata:         recordedMeta,
	}, "deploy request opened on resume, before its diff is computed"), nil
}

// remainingPlannedChanges returns the planned changes a resumed branch still
// needs: each planned table change whose table the branch still differs on,
// with the DDL the plan approved, plus each keyspace whose planned VSchema
// change still has to be written. VSchema writes overwrite the whole VSchema,
// so re-sending one that already landed is harmless.
//
// A branch that differs on a table the plan does not change is refused. The
// branch was cut from main to carry exactly the planned DDL, so such a
// difference means main moved or the branch was touched, and running DDL for
// it would apply a schema change nobody reviewed. For the same reason a
// planned table is refused when what the branch still lacks on it is not the
// reviewed DDL: a table change lands whole, so a planned table either already
// matches or still needs exactly the planned statement, and anything else is a
// change on that table nobody reviewed.
func remainingPlannedChanges(planned []engine.SchemaChange, branchDiff map[string][]engine.TableChange, schemaFiles schema.SchemaFiles) ([]engine.SchemaChange, error) {
	plannedDDL := make(map[string]map[string]string, len(planned))
	for _, sc := range planned {
		tables := make(map[string]string, len(sc.TableChanges))
		for _, tc := range sc.TableChanges {
			name, err := plannedTableName(sc.Namespace, tc)
			if err != nil {
				return nil, err
			}
			tables[name] = tc.DDL
		}
		plannedDDL[sc.Namespace] = tables
	}

	var unplanned, unreviewed []string
	differing := make(map[string]map[string]bool, len(branchDiff))
	for _, keyspace := range slices.Sorted(maps.Keys(branchDiff)) {
		differing[keyspace] = make(map[string]bool, len(branchDiff[keyspace]))
		for _, tc := range branchDiff[keyspace] {
			reviewed, ok := plannedDDL[keyspace][tc.Table]
			if !ok {
				unplanned = append(unplanned, fmt.Sprintf("%s.%s", keyspace, tc.Table))
				continue
			}
			if ddl.Canonicalize(tc.DDL) != ddl.Canonicalize(reviewed) {
				unreviewed = append(unreviewed, fmt.Sprintf("%s.%s", keyspace, tc.Table))
				continue
			}
			differing[keyspace][tc.Table] = true
		}
	}
	if len(unplanned) > 0 {
		return nil, engine.NewPermanentError("The branch differs from the declared schema on %s, which the plan does not change. SchemaBot will not run DDL outside the plan. Plan and apply again.",
			codeSpans(unplanned))
	}
	if len(unreviewed) > 0 {
		return nil, engine.NewPermanentError("The branch still needs changes on %s that differ from the reviewed DDL. SchemaBot will not run DDL outside the plan. Plan and apply again.",
			codeSpans(unreviewed))
	}

	var remaining []engine.SchemaChange
	for _, sc := range planned {
		pending := engine.SchemaChange{Namespace: sc.Namespace, Metadata: sc.Metadata}
		for _, tc := range sc.TableChanges {
			name, err := plannedTableName(sc.Namespace, tc)
			if err != nil {
				return nil, err
			}
			if differing[sc.Namespace][name] {
				pending.TableChanges = append(pending.TableChanges, tc)
			}
		}
		if len(pending.TableChanges) == 0 && getVSchemaContent(sc, schemaFiles) == "" {
			continue
		}
		remaining = append(remaining, pending)
	}
	return remaining, nil
}

// plannedTableName names the table a planned change targets, reading it from
// the DDL when the change does not carry it.
func plannedTableName(keyspace string, tc engine.TableChange) (string, error) {
	if tc.Table != "" {
		return tc.Table, nil
	}
	_, name, err := ddl.ClassifyStatement(tc.DDL)
	if err != nil {
		return "", fmt.Errorf("classify planned statement in keyspace %s: %w", keyspace, err)
	}
	if name == "" {
		return "", fmt.Errorf("planned statement in keyspace %s names no table: %s", keyspace, tc.DDL)
	}
	return name, nil
}

// applyLogger returns the logger scoped to this schema change when the caller
// supplied one, so a line about the apply carries the caller's triage identity
// (apply id, repo, PR, environment), and the engine logger otherwise.
func (e *Engine) applyLogger(req *engine.ApplyRequest) *slog.Logger {
	if req.Logger != nil {
		return req.Logger
	}
	return e.logger
}

// eventEmitter returns a closure that logs a lifecycle event and sends it to
// the caller for apply_logs recording.
func (e *Engine) eventEmitter(req *engine.ApplyRequest) func(engine.ApplyEvent) {
	return func(event engine.ApplyEvent) {
		attrs := []any{"database", req.Database}
		for k, v := range event.Metadata {
			attrs = append(attrs, k, v)
		}
		e.logger.Info(event.Message, attrs...)
		if req.OnEvent != nil {
			req.OnEvent(event)
		}
	}
}

// rowCopyDeclineEvent is the operator-facing event for an instant-eligible
// change that takes the row-copy path instead. It states the trade the decline
// bought, since the operator otherwise sees only that an eligible change took
// the slow path. A change that must keep a revert window outranks the deferred
// cutover as the stated reason: it declines instant DDL even when nothing was
// deferred.
func rowCopyDeclineEvent(needsRevertWindow bool, reason string) engine.ApplyEvent {
	if needsRevertWindow {
		return engine.ApplyEvent{
			Message: fmt.Sprintf("Deploying with a row copy rather than instant DDL: %s. The row copy keeps a revert window open to undo the change.", reason),
		}
	}
	return engine.ApplyEvent{
		Message: "Deploying with a row copy rather than instant DDL: instant DDL swaps the schema as soon as the deploy runs, and this cutover was deferred.",
	}
}

// resumeApply resumes a schema change after restart.
// Handles two crash scenarios:
//   - Branch exists, no deploy request recorded: diff branch against desired schema, apply remaining DDL, then adopt the deploy request already open on the branch or create one, and deploy it; an adopted one whose deploy may have started is reattached instead
//   - Branch exists, deploy request exists: reattach, deploy it when it was created but never started, and rediscover the Vitess migration_context for progress
func (e *Engine) resumeApply(ctx context.Context, client psclient.PSClient, org string, req *engine.ApplyRequest) (_ *engine.ApplyResult, retErr error) {
	meta, err := decodePSMetadata(req.ResumeState.Metadata)
	if err != nil {
		return nil, fmt.Errorf("decode resume state: %w", err)
	}

	emitEvent := e.eventEmitter(req)

	e.logger.Info("resuming apply",
		"branch", meta.BranchName,
		"deploy_request", meta.DeployRequestID,
	)

	// If we have a deploy request ID, the driver crashed after creating it.
	if meta.DeployRequestID != 0 {
		return e.resumeExistingDeployRequest(ctx, client, org, req, meta)
	}

	// No deploy request yet — driver crashed after branch creation but before
	// the deploy request was created. Diff the branch against desired schema
	// to find which planned changes the branch still lacks, then apply only
	// those.
	e.logger.Info("resuming from branch (no deploy request yet)", "branch", meta.BranchName)

	// The branch may have been deleted (by TTL, or by an operator) between the
	// crash and recovery; only then does the resume start fresh. A cancelled
	// drive or a wait that ran out says nothing about the branch, and starting
	// fresh on either would create a branch the drive cannot finish preparing.
	// The fresh drive keeps the apply's MigrationContext, as a first drive
	// carries it, so the branch and deploy request it creates are saved for the
	// next resume rather than left for no driver to find.
	if err := e.waitForBranchReady(ctx, client, org, req.Database, meta.BranchName, emitEvent); err != nil {
		if ctx.Err() == nil && isNotFound(err) {
			e.logger.Warn("branch no longer exists on resume, starting fresh", "branch", meta.BranchName, "error", err)
			req.ResumeState = &engine.ResumeState{MigrationContext: req.ResumeState.MigrationContext}
			return e.Apply(ctx, req)
		}
		return nil, fmt.Errorf("wait for branch %s on resume: %w", meta.BranchName, err)
	}

	// The branch exists and is ready. An earlier drive of this apply may have
	// opened a deploy request on it and ended before a save naming it landed,
	// so the first thing the resume does is find out: until the branch's open
	// deploy requests have been listed and found empty, the branch may carry a
	// deploy request whose deploy may be running, and no failure reclaims it.
	// Once the listing has answered that none is open, nothing else owns the
	// branch's teardown until the deploy request is created, so every exit
	// from there to that point reclaims it. Once the deploy request exists it
	// owns the teardown (auto_delete_branch) and the reclaim is disarmed. A
	// create response lost to a timeout leaves the reclaim armed; deleting the
	// branch is still safe there, for the reasons the fresh drive's cleanup in
	// Apply gives.
	//
	// A resume that creates the deploy request and then fails before its
	// deploy begins leaves it open and deployable exactly as a fresh drive
	// would, so it retires the deploy request under the same rules as the
	// fresh drive's cleanup in Apply: only after a failure, never after the
	// drive's context ended, never after a deploy whose outcome is unknown,
	// only while the deploy request reads as never deployed, and never deleting
	// an operator-supplied branch. Only a deploy
	// request this resume created or adopted is retired; one recovered from
	// stored state is reattached by resumeExistingDeployRequest, which returns
	// before this point.
	//
	// A deploy request the resume adopts, found open on the branch instead of
	// created, is held from the moment it is found exactly as a created one:
	// the branch is never reclaimed from under it. It is retired only when the
	// branch is one SchemaBot generated for this apply. Even there the deploy
	// request is not certainly this apply's: GenerateBranchName derives the
	// name from the database and the plan alone, so another apply of the same
	// plan, or a person, could have opened it. It is retired all the same,
	// because the apply is failing on a branch SchemaBot created and the
	// retirement closes only a deploy request that provably never deployed.
	// On an operator-supplied branch the operator may have opened it, so it is
	// left open rather than closed on their behalf. An adopted deploy request
	// the resume refuses to deploy because it holds auto-cutover is left open
	// with its branch on either kind of branch: whoever opened it chose that
	// setting, and the refusal names it for them.
	//
	// An adopted deploy request whose deploy may already have started is
	// handed to resumeExistingDeployRequest once it is recorded, and from then
	// on that path owns its failure handling, exactly as for a deploy request
	// recovered from stored state, so this cleanup does nothing for it
	// (reattachedDeployRequest).
	//
	// heldDeployRequest names the deploy request this resume created or
	// adopted; recordedDeployRequest names the one the stored resume state
	// carries, once a save naming it has landed. A recorded deploy request is
	// found by the driver or control operation that takes the apply over; an
	// unrecorded one is still found by the driver that resumes the apply, which
	// lists the branch's open deploy requests and adopts it, but not by an
	// operator's cancel, which reads only the stored state.
	var heldDeployRequest, recordedDeployRequest uint64
	var adoptedDeployRequest bool
	// adoptedDeployRequestRefused is set when the resume refuses to deploy the
	// adopted deploy request because it holds auto-cutover.
	var adoptedDeployRequestRefused bool
	// reattachedDeployRequest is set once the adopted deploy request is handed
	// to resumeExistingDeployRequest.
	var reattachedDeployRequest bool
	// branchMayCarryDeployRequest is cleared once the branch's open deploy
	// requests have been listed and none was found.
	branchMayCarryDeployRequest := true
	// branchCarriesDeployRequests is set when the branch has more open deploy
	// requests than the resume can choose between; they carry the branch, so it
	// is not reclaimed.
	var branchCarriesDeployRequests bool
	defer func() {
		if retErr == nil {
			return
		}
		if reattachedDeployRequest {
			e.applyLogger(req).Info("resumed apply failed while reattached to the deploy request it adopted; the reattach handled the failure, so the deploy request and branch are left as it left them",
				"organization", org, "planetscale_database", req.Database, "deploy_request", heldDeployRequest, "branch", meta.BranchName, "apply_error", retErr)
			return
		}
		if heldDeployRequest == 0 {
			if branchCarriesDeployRequests {
				e.applyLogger(req).Info("resumed apply failed on a branch with several open deploy requests; keeping the branch they carry",
					"organization", org, "planetscale_database", req.Database, "branch", meta.BranchName, "apply_error", retErr)
				return
			}
			if branchMayCarryDeployRequest {
				e.applyLogger(req).Info("resumed apply failed before it could tell whether the branch carries an open deploy request; keeping the branch in case one is deploying from it",
					"organization", org, "planetscale_database", req.Database, "branch", meta.BranchName, "apply_error", retErr)
				return
			}
			e.reclaimBranchAfterFailedResume(ctx, client, org, req, meta.BranchName, retErr)
			return
		}
		if ctx.Err() != nil {
			switch {
			case recordedDeployRequest == heldDeployRequest:
				e.applyLogger(req).Info("resumed drive ended after its deploy request was created; leaving the deploy request to the driver or control operation that takes over the apply",
					"organization", org, "planetscale_database", req.Database, "deploy_request", heldDeployRequest, "branch", meta.BranchName, "apply_error", retErr)
			case engine.CancelledByOperator(ctx):
				e.applyLogger(req).Warn("resumed apply was cancelled after its deploy request was opened, but no save naming it landed, so the cancel cannot reach it; close it by hand",
					"organization", org, "planetscale_database", req.Database, "deploy_request", heldDeployRequest, "branch", meta.BranchName, "apply_error", retErr)
			default:
				e.applyLogger(req).Info("resumed drive ended after its deploy request was opened, but no save naming it landed; the driver that resumes the apply finds it open on the branch and adopts it",
					"organization", org, "planetscale_database", req.Database, "deploy_request", heldDeployRequest, "branch", meta.BranchName, "apply_error", retErr)
			}
			return
		}
		if engine.IsOutcomeUnknown(retErr) {
			leaveDeployRequestOfUnknownDeployOutcome(e.applyLogger(req), org, req.Database, heldDeployRequest, meta.BranchName, retErr)
			return
		}
		if adoptedDeployRequestRefused {
			e.applyLogger(req).Warn("resumed apply refused to deploy the open deploy request it adopted because it holds auto-cutover; leaving it open with its branch, since whoever opened it chose that setting; close it in PlanetScale if it should not deploy",
				"organization", org, "planetscale_database", req.Database, "deploy_request", heldDeployRequest, "branch", meta.BranchName, "apply_error", retErr)
			return
		}
		if adoptedDeployRequest && !deployRequestDeletesBranch(req.Options) {
			e.applyLogger(req).Warn("resumed apply failed after adopting an open deploy request on the operator-supplied branch; leaving it open, since the operator may have opened it; close it in PlanetScale if it should not deploy",
				"organization", org, "planetscale_database", req.Database, "deploy_request", heldDeployRequest, "branch", meta.BranchName, "apply_error", retErr)
			return
		}
		ownedBranch := ""
		if deployRequestDeletesBranch(req.Options) {
			ownedBranch = meta.BranchName
		}
		e.retireDeployRequestOfFailedApply(ctx, e.applyLogger(req), client, org, req.Database, heldDeployRequest, ownedBranch, retErr)
	}()

	main := mainBranch(req.Credentials)

	// An earlier drive of this apply may have opened the deploy request and
	// ended before a save naming it landed, so the branch's open deploy
	// requests are listed before any other work touches the branch. One open
	// deploy request from it into main is adopted rather than joined by a
	// second one; it is deployed only once the branch has been validated
	// against the declared schema, as a created one is, and only after its
	// auto-cutover setting has been read back, since this engine did not
	// create it. Several open deploy requests are not chosen between, and a
	// listing that fails does not fall back to creating one: either way the
	// resume could open a duplicate deploy request on the branch. The failed
	// listing pauses the apply rather than failing it, so the next drive lists
	// again instead of leaving a deploy request that may be deploying with
	// nothing tracking it.
	open, err := e.openDeployRequests(ctx, client, org, req.Database, meta.BranchName, main)
	if err != nil {
		return nil, engine.NewOutcomeUnknownError("check branch %s for an open deploy request on resume: %w", meta.BranchName, err)
	}
	var adopted *ps.DeployRequest
	switch len(open) {
	case 0:
		branchMayCarryDeployRequest = false
	case 1:
		adopted = open[0]
		adoptedDeployRequest = true
		heldDeployRequest = adopted.Number
		e.logger.Info("adopting the open deploy request found on the branch on resume instead of creating another",
			"organization", org,
			"database", req.Database,
			"branch", meta.BranchName,
			"deploy_request", adopted.Number,
		)
	default:
		branchCarriesDeployRequests = true
		numbers := make([]string, len(open))
		for i, o := range open {
			numbers[i] = fmt.Sprintf("#%d", o.Number)
		}
		e.logger.Warn("refusing to resume: the branch has several open deploy requests and SchemaBot will not choose which one deploys",
			"organization", org,
			"database", req.Database,
			"branch", meta.BranchName,
			"deploy_requests", numbers,
		)
		return nil, engine.NewPermanentError("Branch %s has %d open deploy requests into %s (%s), and SchemaBot will not pick one. Close them all in PlanetScale, then plan and apply again.",
			ui.CodeSpan(meta.BranchName), len(open), ui.CodeSpan(main), strings.Join(numbers, ", "))
	}

	// An adopted deploy request whose deploy may already have started is past
	// what the rest of this path is built for: the branch's DDL is already
	// being carried to main, so there is nothing left to apply or validate on
	// the branch, and deploying it again would fail the apply over a schema
	// change that is running. It is recorded, as a fresh drive records the
	// deploy request it opens, and then reattached exactly as a recorded one
	// is.
	if adopted != nil && deployMayHaveStarted(adopted) {
		saved, err := e.recordDeployRequestOnResume(req, meta, adopted, true, nil)
		if err != nil {
			return nil, err
		}
		if saved {
			recordedDeployRequest = adopted.Number
		}
		reattachedDeployRequest = true
		emitEvent(deployRequestAdoptedEvent(adopted, meta.BranchName, ""))
		e.logger.Info("the adopted deploy request's deploy may already have started; reattaching to it instead of deploying it",
			"organization", org,
			"database", req.Database,
			"branch", meta.BranchName,
			"deploy_request", adopted.Number,
			"deployment_state", adopted.DeploymentState,
			"deployed_at", formatDeployedAt(adopted.DeployedAt),
		)
		return e.resumeExistingDeployRequest(ctx, client, org, req, meta)
	}

	resumePwCtx, resumePwCancel := context.WithTimeout(ctx, 10*time.Second)
	defer resumePwCancel()
	password, err := client.CreateBranchPassword(resumePwCtx, &ps.DatabaseBranchPasswordRequest{
		Organization: org, Database: req.Database, Branch: meta.BranchName, Role: "admin", TTL: branchPasswordTTL(len(req.SchemaFiles)),
	})
	if err != nil {
		return nil, fmt.Errorf("create branch password on resume: %w", err)
	}

	// The branch schema is read over MySQL, not through the PlanetScale schema
	// API: for a branch that has only just become ready the API can still
	// report its keyspaces as missing, which would turn every existing table
	// into a CREATE.
	// Tables the plan was reviewed with ignore_tables withholding are left out,
	// as the plan left them out.
	keyspaces := sortedKeyspaces(req.SchemaFiles)
	ignored, err := engine.NewIgnoredTables(req.IgnoreTables)
	if err != nil {
		return nil, fmt.Errorf("resume branch %s: %w", meta.BranchName, err)
	}
	branchSchema, err := e.fetchBranchSchemaViaMySQL(ctx, password, keyspaces)
	if err != nil {
		return nil, fmt.Errorf("fetch branch %s schema via MySQL on resume: %w", meta.BranchName, err)
	}
	branchDiff, err := e.diffBranchForResume(withoutIgnoredTables(branchSchema, ignored), req.SchemaFiles)
	if err != nil {
		return nil, fmt.Errorf("diff branch for resume: %w", err)
	}
	remainingChanges, err := remainingPlannedChanges(req.Changes, branchDiff, req.SchemaFiles)
	if err != nil {
		return nil, fmt.Errorf("resume branch %s: %w", meta.BranchName, err)
	}

	if len(remainingChanges) > 0 {
		e.applyLogger(req).Info("applying remaining planned changes on resume", "branch", meta.BranchName, "keyspaces", len(remainingChanges))
		if err := e.applyChangesToBranch(ctx, remainingChanges, req.SchemaFiles, password, client, org, req.Database, meta.BranchName, emitEvent); err != nil {
			return nil, fmt.Errorf("apply remaining changes on resume: %w", err)
		}
	} else {
		e.applyLogger(req).Info("all planned changes already applied on branch", "branch", meta.BranchName)
	}

	// The resumed branch must match the declared schema before a deploy request
	// carries it to main, exactly as a fresh apply's branch must.
	if err := e.verifyBranchMatchesDesiredWithRetry(ctx, client, org, req.Database, meta.BranchName, keyspaces, req.SchemaFiles, ignored, password); err != nil {
		return nil, fmt.Errorf("branch validation failed on resume: %w", err)
	}
	emitEvent(engine.ApplyEvent{
		Message:  "Branch schema validated — matches desired state",
		Metadata: map[string]string{"branch": meta.BranchName},
	})

	// Create deploy request
	deferDeploy := req.Options["defer_deploy"] == "true"
	deferCutover := req.Options["defer_cutover"] == "true"

	// The baseline of Vitess contexts is captured before the deploy is
	// started, as the fresh path captures it before the deploy request exists,
	// so the deploy's own context is never part of it.
	existingContexts := e.captureExistingContexts(ctx, client, req.Database, req.Credentials)

	// The branch has just been validated against the declared schema, so the
	// deploy request adopted from it carries exactly what this resume would
	// deploy. With none to adopt, the resume creates the deploy request the
	// crashed drive never did, and makes the same teardown decision that drive
	// would have made: a branch the operator supplied is never handed to the
	// deploy request for deletion.
	dr := adopted
	if dr == nil {
		autoDeleteBranch := deployRequestDeletesBranch(req.Options)
		e.logger.Info("creating deploy request on resume",
			"database", req.Database,
			"branch", meta.BranchName,
			"auto_delete_branch", autoDeleteBranch,
		)
		dr, err = e.createDeployRequest(ctx, client, org, req.Database, meta.BranchName, main, autoDeleteBranch)
		if err != nil {
			return nil, fmt.Errorf("create deploy request on resume: %w", err)
		}
		heldDeployRequest = dr.Number
		emitEvent(deployRequestCreatedEvent(dr, meta.BranchName))
	}
	// Record the deploy request before waiting on it, as a fresh drive does,
	// so a drive that ends during the wait leaves its successor resuming this
	// deploy request rather than opening a second one on the same branch.
	saved, err := e.recordDeployRequestOnResume(req, meta, dr, adoptedDeployRequest, existingContexts)
	if err != nil {
		return nil, err
	}
	if saved {
		recordedDeployRequest = dr.Number
	}
	if adoptedDeployRequest {
		emitEvent(deployRequestAdoptedEvent(dr, meta.BranchName, state.Apply.ValidatingDeployRequest))
	}
	dr, err = e.waitForDeployRequestPending(ctx, client, org, req.Database, dr, emitEvent)
	if err != nil {
		return nil, fmt.Errorf("wait for deploy request on resume: %w", err)
	}
	if dr.DeploymentState == deployState.Error {
		return nil, fmt.Errorf("deploy request #%d failed on resume (state: %s)", dr.Number, dr.DeploymentState)
	}
	if dr.DeploymentState == deployState.NoChanges {
		return e.noChangesApplyResult(req, org, "no changes detected on resume", req.ResumeState.MigrationContext, meta)
	}

	// A deploy request this engine created holds auto-cutover off by
	// construction; an adopted one was created by someone else, and its
	// setting is only reported once its diff has settled, so it is read back
	// here, before anything below can deploy it or record it as deferred.
	if adoptedDeployRequest {
		if err := e.verifyAdoptedDeployRequestHoldsCutover(ctx, client, org, req.Database, dr.Number); err != nil {
			adoptedDeployRequestRefused = true
			return nil, err
		}
	}

	if deferCutover {
		if err := e.verifyCutoverHeld(ctx, client, org, req.Database, dr.Number); err != nil {
			return nil, err
		}
	}

	useInstant := e.decideInstantDDL(req, dr, deferCutover, "resume")
	meta.IsInstant = useInstant

	// Deferred deploy on resume: don't start the deploy yet.
	if deferDeploy {
		meta.DeferredDeploy = true
		persistMeta, encErr := encodePSMetadata(meta)
		if encErr != nil {
			return nil, fmt.Errorf("encode metadata for deferred deploy on resume: %w", encErr)
		}
		e.saveResumeState(req, &engine.ResumeState{
			MigrationContext: req.ResumeState.MigrationContext,
			Metadata:         persistMeta,
		}, "deferred deploy on resume")
		suffix := ""
		if useInstant {
			suffix = " (instant DDL)"
		}
		return &engine.ApplyResult{
			Accepted: true,
			Message:  fmt.Sprintf("Deploy request #%d ready%s — waiting for deploy", dr.Number, suffix),
			ResumeState: &engine.ResumeState{
				MigrationContext: req.ResumeState.MigrationContext,
				Metadata:         persistMeta,
			},
		}, nil
	}

	persistMeta, err := encodePSMetadata(meta)
	if err != nil {
		return nil, fmt.Errorf("encode metadata on resume: %w", err)
	}
	if e.saveResumeState(req, &engine.ResumeState{
		MigrationContext: req.ResumeState.MigrationContext,
		Metadata:         persistMeta,
	}, "deploy request created on resume") {
		recordedDeployRequest = dr.Number
	}

	// Either save naming the deploy request lets recovery re-read it, so a
	// deploy whose outcome is unknown pauses when the first save landed even
	// if the second did not.
	deployNumber := dr.Number
	recorded := recordedDeployRequest == deployNumber
	dr, err = e.deployDeployRequest(ctx, client, org, req.Database, deployNumber, useInstant, emitEvent)
	if err != nil {
		return nil, fmt.Errorf("deploy on resume: %w", e.unknownDeployOutcomeNeedsRecord(err, recorded, req.Database, deployNumber))
	}

	migrationContext := e.resolveResumeSchemaChangeContext(ctx, client, req, existingContexts, dr.CreatedAt)

	// Persist the rediscovered context now so a crash before this function
	// returns does not lose it — the returned ResumeState alone is not durable.
	e.persistResumeSchemaChangeContext(req, migrationContext, persistMeta)

	e.logger.Info("resumed and deployed", "number", dr.Number, "branch", meta.BranchName, "migration_context", migrationContext)
	return &engine.ApplyResult{
		Accepted: true,
		Message:  fmt.Sprintf("Resumed and deployed request #%d", dr.Number),
		ResumeState: &engine.ResumeState{
			MigrationContext: migrationContext,
			Metadata:         persistMeta,
		},
	}, nil
}

// resumeExistingDeployRequest resumes an apply whose deploy request was already
// created before the crash. It reattaches to the recovered deploy request,
// deploys it when the driver crashed after creation but before the deploy was
// started, records the deferral when the operator deferred the deploy and the
// driver stopped before recording it, and rediscovers the Vitess
// migration_context so per-shard progress keeps working for the rest of the
// apply.
//
// A retryable failure is wrapped with engine.ErrReattachFailed: the resume
// never starts afresh, so the deploy request it failed on is still the one a
// later resume reattaches to, and the caller pauses the apply on that basis. A
// permanent failure, such as a deploy request that failed or cannot be found,
// is the apply's outcome and is returned as it is, since the caller fails the
// apply on it either way.
func (e *Engine) resumeExistingDeployRequest(ctx context.Context, client psclient.PSClient, org string, req *engine.ApplyRequest, meta *psMetadata) (_ *engine.ApplyResult, retErr error) {
	defer func() {
		if engine.IsRetryable(retErr) {
			retErr = fmt.Errorf("%w: %w", engine.ErrReattachFailed, retErr)
		}
	}()
	dr, err := e.getDeployRequest(ctx, client, org, req.Database, meta.DeployRequestID)
	if err != nil {
		// No error here starts the apply fresh: the deploy request this drive
		// created may still be deploying, and a fresh apply would run a second
		// schema change beside it. A not-found fails the apply; any other
		// error propagates so the resume retries against the same deploy
		// request.
		if isDeployRequestNotFound(err) {
			return nil, e.failRecoveredDeployRequestNotFound(req, meta, err)
		}
		return nil, fmt.Errorf("get deploy request #%d on resume: %w", meta.DeployRequestID, err)
	}

	dr, err = e.waitOutRecoveredPendingDeployRequest(ctx, client, org, req, meta, dr)
	if err != nil {
		return nil, err
	}

	// A recovered deploy request that failed is this apply's failure, reported
	// as the fresh path reports it. Starting fresh would not start clean: the
	// fresh apply derives the same branch name and reuses the branch the failed
	// request was cut from, so it would either fail on DDL that branch already
	// carries, hiding the real failure, or deploy the change again without
	// anyone asking for it.
	if dr.DeploymentState == deployState.Error {
		failure := e.failRecoveredDeployRequest(req, meta, dr, formatDeployRequestError(dr))
		e.retireRecoveredRefusedDeployRequest(ctx, client, org, req, meta, dr, failure)
		return nil, failure
	}
	if dr.DeploymentState == deployState.CompleteError {
		return nil, e.failRecoveredDeployRequest(req, meta, dr,
			fmt.Sprintf("deploy request #%d failed while deploying (state: %s)", dr.Number, dr.DeploymentState))
	}

	// A recovered request whose diff settled to no changes has nothing to
	// deploy, reattach to, or record: the schema already matched. Return the
	// same converged result the fresh and branch-resume paths return, instead of
	// spending the context-discovery budget on a change that never ran.
	if dr.DeploymentState == deployState.NoChanges {
		e.logger.Info("recovered deploy request reports no changes on resume",
			"database", req.Database, "deploy_request", dr.Number)
		meta.DeployRequestURL = dr.HtmlURL
		return e.noChangesApplyResult(req, org, "no changes detected on resume", req.ResumeState.MigrationContext, meta)
	}

	meta.DeployRequestURL = dr.HtmlURL
	updatedMeta, err := encodePSMetadata(meta)
	if err != nil {
		return nil, fmt.Errorf("encode metadata for deploy request #%d: %w", meta.DeployRequestID, err)
	}

	migrationContext := req.ResumeState.MigrationContext

	// A deploy request closed before it was deployed — by a cancel or stop
	// whose storage write was lost, or by an operator in the PlanetScale UI —
	// still reads "ready", so without this check a non-deferred recovery would
	// try to deploy it, be refused, and fail the apply with a message about a
	// closed deploy request instead of reporting the cancellation. Nothing can
	// deploy it any more, so reattach without deploying and let Progress report
	// the cancelled outcome. No schema change ran, so there is no Vitess context
	// to rediscover.
	if deployRequestClosedUndeployed(dr) {
		e.logger.Info("deploy request was closed before it was deployed; reattaching so progress reports the cancellation",
			"database", req.Database, "deploy_request", dr.Number, "state", dr.DeploymentState,
			"deferred_deploy", meta.DeferredDeploy)
		return &engine.ApplyResult{
			Accepted: true,
			Message:  fmt.Sprintf("Deploy request #%d was closed before it was deployed", dr.Number),
			ResumeState: &engine.ResumeState{
				MigrationContext: migrationContext,
				Metadata:         updatedMeta,
			},
		}, nil
	}

	// A resume told to only reattach never starts a request that has not
	// started yet, deferred or not.
	if err := e.refuseNeverDeployedOnReattachOnly(ctx, client, org, req, meta, dr); err != nil {
		return nil, err
	}

	// A non-deferred deploy request that crashed after creation but before being
	// deployed sits in "ready" indefinitely: Progress maps "ready" to pending,
	// the deferred-deploy promotion to waiting_for_deploy does not apply, and the
	// tern auto-deploy trigger only fires on waiting_for_deploy. Start the deploy
	// here, mirroring the fresh path, so the schema change actually runs.
	//
	// The gate reads dr just above and then calls DeployDeployRequest, so two
	// resumes racing here could both decide to deploy. That read→call window is
	// self-correcting: the provider accepts at most one deploy and rejects the
	// loser, so a duplicate schema change is never started.
	deferDeploy := req.Options["defer_deploy"] == "true"
	deferCutover := req.Options["defer_cutover"] == "true"

	if deployRequestNeedsResumeDeploy(dr, meta, deferDeploy) {
		// A recorded deploy request that an earlier drive adopted rather than
		// created was opened by someone else, so its auto-cutover setting is
		// not this engine's choice; it is read back here, as the adopting
		// drive reads it before deploying.
		if meta.DeployRequestAdopted {
			if err := e.verifyAdoptedDeployRequestHoldsCutover(ctx, client, org, req.Database, dr.Number); err != nil {
				return nil, err
			}
		}

		// The cutover setting is settled when the deploy request is created and no
		// later call can change it, so a recovered request has to be verified here
		// for the same reason the fresh path verifies before deploying: this drive
		// cannot know how the request it inherited was created. Deploying one whose
		// cutover the backend still owns would let the schema swap itself, which is
		// what the operator deferring the cutover asked to prevent.
		if deferCutover {
			if err := e.verifyCutoverHeld(ctx, client, org, req.Database, dr.Number); err != nil {
				return nil, err
			}
		}

		// The instant decision is taken here, from the recovered request's own
		// eligibility and this drive's inputs, exactly as the fresh path takes it
		// once the request is ready. The record the stopped driver wrote carries
		// no decision — the fresh path stores IsInstant only after the deploy
		// starts — so there is nothing in stored metadata to inherit, and a
		// decision read from it would always be "row copy". Re-taking it keeps
		// the two recovered paths and the fresh path on one gate: instant DDL
		// swaps the schema as the deploy runs, so it is declined while the
		// operator holds the cutover and for a change that must keep a
		// revert window.
		useInstant := e.decideInstantDDL(req, dr, deferCutover, "recovered deploy")
		// Re-encode so stored state carries the decision this drive took:
		// Progress reads IsInstant to shape per-table reporting, and a later
		// consumer of the stored value must see what was actually deployed.
		meta.IsInstant = useInstant
		if updatedMeta, err = encodePSMetadata(meta); err != nil {
			return nil, fmt.Errorf("encode metadata with the instant decision for deploy request #%d: %w", dr.Number, err)
		}

		e.logger.Info("deploying recovered deploy request that was never started",
			"database", req.Database, "deploy_request", dr.Number, "branch", meta.BranchName, "instant_ddl", useInstant)

		// Capture the migration_context baseline before deploying so the new
		// Vitess context can be identified after Vitess creates migrations.
		existingContexts := e.captureExistingContexts(ctx, client, req.Database, req.Credentials)

		deployed, deployErr := e.deployDeployRequest(ctx, client, org, req.Database, dr.Number, useInstant, e.eventEmitter(req))
		if deployErr != nil {
			return nil, fmt.Errorf("recovered deploy request on resume: %w", deployErr)
		}
		dr = deployed

		migrationContext = e.resolveResumeSchemaChangeContext(ctx, client, req, existingContexts, dr.CreatedAt)

		// Persist the rediscovered context now so a crash before this function
		// returns does not lose it — the returned ResumeState alone is not durable.
		e.persistResumeSchemaChangeContext(req, migrationContext, updatedMeta)

		e.logger.Info("resumed and deployed recovered deploy request",
			"database", req.Database, "deploy_request", dr.Number, "branch", meta.BranchName, "migration_context", migrationContext)
		return &engine.ApplyResult{
			Accepted: true,
			Message:  fmt.Sprintf("Resumed and deployed request #%d", dr.Number),
			ResumeState: &engine.ResumeState{
				MigrationContext: migrationContext,
				Metadata:         updatedMeta,
			},
		}, nil
	}

	if deployRequestAwaitsDeferredDeployRecord(dr, meta, deferDeploy) {
		return e.recordRecoveredDeferredDeploy(ctx, client, org, req, meta, dr, deferCutover)
	}

	// Reattach-only path: no deploy was started here. If the stored context is
	// still the tern apply identifier (not a real Vitess context), an earlier
	// crash lost the discovered context, so per-shard progress would stay empty
	// for the rest of the apply. Rediscover it from the current migrations and
	// persist the result. A stored value that is already a real Vitess context is
	// kept as-is.
	if !isRealVitessContext(migrationContext) {
		e.logger.Info("rediscovering Vitess context on reattach; stored value is not a real context",
			"database", req.Database, "deploy_request", dr.Number, "stored_context", migrationContext)
		// The deploy ran in a prior process, so its context is already in SHOW
		// VITESS_MIGRATIONS. Discover against the pre-deploy baseline persisted in
		// engine resume metadata so contexts that predate this deploy are excluded,
		// anchored to the deploy's creation time to disambiguate concurrent changes.
		// Selection keeps only non-terminal candidates, so a completed historical
		// change is never matched and a genuinely finished change yields no
		// candidate — preserving the stored identifier rather than attaching stale
		// progress. The baseline may be empty for applies created before this
		// persistence existed; discovery then falls back to baseline-free selection.
		rediscovered := e.discoverSchemaChangeContextWithRetry(ctx, client, req.Database, req.Credentials, meta.ExistingMigrationCtxs, dr.CreatedAt)
		if rediscovered != "" {
			migrationContext = rediscovered
			e.persistResumeSchemaChangeContext(req, migrationContext, updatedMeta)
		} else {
			e.logger.Warn("Vitess context not found on reattach; per-shard progress will be empty until it is found",
				"database", req.Database, "deploy_request", dr.Number, "stored_context", migrationContext)
		}
	}

	e.logger.Info("reattached to deploy request on resume",
		"database", req.Database, "deploy_request", dr.Number, "state", dr.DeploymentState,
		"deferred_deploy", meta.DeferredDeploy, "has_migration_context", migrationContext != "")
	return &engine.ApplyResult{
		Accepted: true,
		Message:  fmt.Sprintf("Resumed deploy request #%d (state: %s)", dr.Number, dr.DeploymentState),
		ResumeState: &engine.ResumeState{
			MigrationContext: migrationContext,
			Metadata:         updatedMeta,
		},
	}, nil
}

// waitOutRecoveredPendingDeployRequest returns the recovered deploy request
// once PlanetScale has finished computing its schema diff. The deploy request
// ID is persisted before that diff settles, so a driver that stopped inside
// that window recovers a request still in "pending". The resume waits it out
// exactly as the fresh path does: every later decision is taken against the
// settled state, and a request left in "pending" is never deployed by anyone.
func (e *Engine) waitOutRecoveredPendingDeployRequest(ctx context.Context, client psclient.PSClient, org string, req *engine.ApplyRequest, meta *psMetadata, dr *ps.DeployRequest) (*ps.DeployRequest, error) {
	if dr.DeploymentState != deployState.Pending {
		return dr, nil
	}
	e.logger.Info("recovered deploy request is still computing its schema diff, waiting before resuming",
		"database", req.Database, "deploy_request", dr.Number)
	settled, err := e.waitForDeployRequestPending(ctx, client, org, req.Database, dr, e.eventEmitter(req))
	if err == nil {
		return settled, nil
	}
	if isDeployRequestNotFound(err) {
		return nil, e.failRecoveredDeployRequestNotFound(req, meta, err)
	}
	return nil, fmt.Errorf("wait for recovered deploy request #%d on resume: %w", meta.DeployRequestID, err)
}

// refuseNeverDeployedOnReattachOnly fails the apply when the resume may only
// reattach (engine.ApplyOptionReattachOnly) and the recovered deploy request
// was never deployed: it is ready, deferred or not, and has no deploy
// timestamp. The resume asks for this when its re-plan found the target
// drifted from the reviewed plan, and RV-1 refuses to start a change on a
// drifted target. A deploy request that has started is reattached to as usual,
// because it runs whatever SchemaBot decides. The refused request is closed,
// and its branch deleted when SchemaBot owns it, as for a request PlanetScale
// refused, so nobody deploys it later by mistake.
func (e *Engine) refuseNeverDeployedOnReattachOnly(ctx context.Context, client psclient.PSClient, org string, req *engine.ApplyRequest, meta *psMetadata, dr *ps.DeployRequest) error {
	if req.Options[engine.ApplyOptionReattachOnly] != "true" || dr.DeploymentState != deployState.Ready || dr.DeployedAt != nil {
		return nil
	}
	failure := e.failRecoveredDeployRequest(req, meta, dr, fmt.Sprintf(
		"Deploy request #%d was never deployed, and the live schema no longer matches the reviewed plan, so SchemaBot will not deploy it. Plan and apply again.", dr.Number))
	e.retireRecoveredRefusedDeployRequest(ctx, client, org, req, meta, dr, failure)
	return failure
}

// failRecoveredDeployRequest reports a recovered deploy request's failure as
// the apply's own: it records the failure in the apply's events, as the fresh
// path does when its deploy request fails, and returns it as a permanent error
// because the deploy request will not leave its failed state.
func (e *Engine) failRecoveredDeployRequest(req *engine.ApplyRequest, meta *psMetadata, dr *ps.DeployRequest, errMsg string) error {
	e.applyLogger(req).Error("recovered deploy request failed; failing the apply rather than starting the schema change again",
		"database", req.Database, "branch", meta.BranchName, "deploy_request", dr.Number, "state", dr.DeploymentState)
	e.eventEmitter(req)(engine.ApplyEvent{
		Message:  errMsg,
		Metadata: map[string]string{"deploy_request_id": fmt.Sprintf("%d", dr.Number)},
	})
	return engine.NewPermanentError("%s", errMsg)
}

// retireRecoveredRefusedDeployRequest cleans up after a recovered deploy
// request PlanetScale refused before it deployed, as the fresh path's cleanup
// does when its own deploy request is refused: it closes the deploy request
// and deletes the branch when SchemaBot owns it. A drive whose context has
// ended leaves both to the driver that takes over the apply, and the cleanup
// re-reads the deploy request and leaves it in place if a deploy may have
// begun. A refused deploy request is the only failed state cleaned up here: a
// complete_error one deployed, so its deploy request and branch are evidence
// of a change that ran. A deploy request an earlier drive adopted on an
// operator-supplied branch is left open, as the adopting drive's cleanup
// leaves it: the operator may have opened it.
func (e *Engine) retireRecoveredRefusedDeployRequest(ctx context.Context, client psclient.PSClient, org string, req *engine.ApplyRequest, meta *psMetadata, dr *ps.DeployRequest, failure error) {
	if ctx.Err() != nil {
		e.applyLogger(req).Info("resumed drive ended before cleaning up its refused deploy request; leaving the deploy request and branch to the driver that takes over the apply",
			"organization", org, "planetscale_database", req.Database, "deploy_request", dr.Number, "branch", meta.BranchName, "apply_error", failure)
		return
	}
	if meta.DeployRequestAdopted && !deployRequestDeletesBranch(req.Options) {
		e.applyLogger(req).Warn("resumed apply failed on a refused deploy request an earlier drive adopted on the operator-supplied branch; leaving it open, since the operator may have opened it; close it in PlanetScale if it should not deploy",
			"organization", org, "planetscale_database", req.Database, "deploy_request", dr.Number, "branch", meta.BranchName, "apply_error", failure)
		return
	}
	ownedBranch := ""
	if deployRequestDeletesBranch(req.Options) {
		ownedBranch = meta.BranchName
	}
	e.retireDeployRequestOfFailedApply(ctx, e.applyLogger(req), client, org, req.Database, dr.Number, ownedBranch, failure)
}

// isDeployRequestNotFound reports whether err, from any read of a recorded
// deploy request, is PlanetScale's not-found.
func isDeployRequestNotFound(err error) bool {
	var psErr *ps.Error
	return errors.As(err, &psErr) && psErr.Code == ps.ErrNotFound
}

// failRecoveredDeployRequestNotFound fails the apply on a recorded deploy
// request PlanetScale reports as not found. Deploy requests are never
// deleted, so the most likely cause is credentials that cannot see it, and
// where the change stands is unknown. Failing rather than pausing is
// deliberate: it gives the resume the verdict Progress gives a running drive
// for the same read, so the apply's outcome does not depend on which of the
// two reads the deploy request first. A credentials problem PlanetScale
// reports as a permission error still pauses, as every other retryable read
// does.
func (e *Engine) failRecoveredDeployRequestNotFound(req *engine.ApplyRequest, meta *psMetadata, err error) error {
	e.applyLogger(req).Error("deploy request not found on resume; failing the apply rather than starting a second schema change",
		"database", req.Database, "branch", meta.BranchName, "deploy_request", meta.DeployRequestID, "error", err)
	return engine.NewPermanentError("Deploy request #%d was not found on resume (%w). Check that the credentials can read it, then plan and apply again", meta.DeployRequestID, err)
}

// deployRequestNeedsResumeDeploy reports whether a recovered deploy request must
// be deployed during resume. This is the case only for a non-deferred deploy
// request that finished PlanetScale's diff ("ready") but was never started —
// the driver crashed between creating the deploy request and deploying it. A
// deferred deploy is left for the operator-triggered deploy, and a request that
// already has a DeployedAt timestamp is in flight and must not be re-deployed.
// The deferral is read from both the stored metadata and the operator's request:
// the metadata flag is persisted only after the deploy request is created, so a
// crash inside that window leaves a deferred apply whose stored metadata does not
// yet say so, and the request the operator made is what settles it.
func deployRequestNeedsResumeDeploy(dr *ps.DeployRequest, meta *psMetadata, deferDeploy bool) bool {
	return dr.DeploymentState == deployState.Ready && !meta.DeferredDeploy && !deferDeploy && dr.DeployedAt == nil
}

// deployMayHaveStarted reports whether a deploy request may be past the states
// the branch-resume path after creating a deploy request is built for: still
// computing its diff (pending), ready to deploy, settled to no changes, or
// refused (error), each with no deploy timestamp. Anything else — a deploy
// timestamp, a deploy in flight or finished, a revert, or a state not known
// here — may have started a deploy, and only resumeExistingDeployRequest,
// which never deploys a request that is not ready, reattaches to it safely.
func deployMayHaveStarted(dr *ps.DeployRequest) bool {
	if dr.DeployedAt != nil {
		return true
	}
	switch dr.DeploymentState {
	case deployState.Pending, deployState.Ready, deployState.NoChanges, deployState.Error:
		return false
	default:
		return true
	}
}

// deployRequestAwaitsDeferredDeployRecord reports whether a recovered deploy
// request belongs to a deferred deploy whose stored metadata does not yet say
// so. The deferral is recorded only once the deploy request is ready, so a
// driver that stopped before then leaves a ready, undeployed request the
// operator asked to hold with metadata that reads as non-deferred. Until the
// deferral is recorded, progress reports the apply as pending rather than
// waiting for deploy, and the operator-triggered deploy is refused.
func deployRequestAwaitsDeferredDeployRecord(dr *ps.DeployRequest, meta *psMetadata, deferDeploy bool) bool {
	return deferDeploy && !meta.DeferredDeploy && dr.DeploymentState == deployState.Ready && dr.DeployedAt == nil
}

// decideInstantDDL takes the instant DDL decision for a ready deploy request
// through useInstantDDL: instant only when PlanetScale reports the request
// eligible, the operator did not defer the cutover, and no statement needs a
// revert window. Every path that deploys a request decides through here, so a
// fresh apply, a resumed one, and a recovered deploy request always reach the
// same answer for the same change. path names the caller in the log line.
//
// The decision is announced on the apply's timeline whenever it is not the
// obvious one: when an eligible request takes the row-copy path, the event says
// why, and when an instant deploy drops columns, the event says those drops
// have no revert window.
func (e *Engine) decideInstantDDL(req *engine.ApplyRequest, dr *ps.DeployRequest, deferCutover bool, path string) bool {
	instantEligible := dr.Deployment != nil && dr.Deployment.InstantDDLEligible
	needsWindow, windowReason := e.changesNeedRevertWindow(req.Changes, req.Database)
	useInstant := useInstantDDL(dr, deferCutover, needsWindow)
	e.logger.Info("instant DDL decision",
		"database", req.Database,
		"deploy_request", dr.Number,
		"path", path,
		"instant_eligible", instantEligible,
		"use_instant", useInstant,
		"defer_cutover", deferCutover,
		"needs_revert_window", needsWindow,
		"deploy_state", dr.DeploymentState,
	)
	emitEvent := e.eventEmitter(req)
	switch {
	case useInstant:
		if tables := e.tablesDroppingColumns(req.Changes, req.Database); len(tables) > 0 {
			e.logger.Info("running column drops as instant DDL, so they have no revert window",
				"database", req.Database, "deploy_request", dr.Number, "path", path, "tables", tables)
			emitEvent(instantColumnDropEvent(tables))
		}
	case instantEligible && needsWindow:
		e.logger.Info("declining instant DDL because the change must keep a revert window",
			"database", req.Database, "deploy_request", dr.Number, "path", path, "reason", windowReason)
		emitEvent(rowCopyDeclineEvent(true, windowReason))
	case instantEligible:
		e.logger.Info("declining instant DDL so the deferred cutover has a gate to hold",
			"database", req.Database, "deploy_request", dr.Number, "path", path)
		emitEvent(rowCopyDeclineEvent(false, ""))
	default:
		e.logger.Debug("deploy request is not eligible for instant DDL, taking the row-copy path",
			"database", req.Database, "deploy_request", dr.Number, "path", path)
	}
	return useInstant
}

// tablesDroppingColumns returns, in order and without repeats, the tables whose
// statements drop columns, each qualified by its keyspace so that tables of the
// same name in two keyspaces stay apart. It runs only after the instant
// decision, which already sent a statement that cannot be parsed down the
// row-copy path, so a parse failure here is logged and that statement left out
// of the list.
func (e *Engine) tablesDroppingColumns(changes []engine.SchemaChange, database string) []string {
	var tables []string
	seen := map[string]bool{}
	for _, sc := range changes {
		for _, tc := range sc.TableChanges {
			dropping, err := ddl.TablesDroppingColumns(tc.DDL)
			if err != nil {
				e.logger.Warn("could not read which columns a statement drops; leaving it out of the instant column drop announcement",
					"database", database, "namespace", sc.Namespace, "error", err)
				continue
			}
			for _, table := range dropping {
				qualified := qualifiedTable(sc.Namespace, table)
				if seen[qualified] {
					continue
				}
				seen[qualified] = true
				tables = append(tables, qualified)
			}
		}
	}
	return tables
}

// qualifiedTable names a table as keyspace.table, or by its bare name when the
// change carries no keyspace.
func qualifiedTable(namespace, table string) string {
	if namespace == "" {
		return table
	}
	return namespace + "." + table
}

// instantColumnDropEvent tells the operator that the deploy drops columns as
// instant DDL, so the drops take effect at once and cannot be reverted.
func instantColumnDropEvent(tables []string) engine.ApplyEvent {
	quoted := make([]string, len(tables))
	for i, table := range tables {
		quoted[i] = ui.CodeSpan(table)
	}
	return engine.ApplyEvent{
		Message: fmt.Sprintf("Dropping columns from %s as instant DDL. The drop takes effect at once and has no revert window.", strings.Join(quoted, ", ")),
	}
}

// recordRecoveredDeferredDeploy finishes what the fresh deferred path does once
// its deploy request is ready and the driver that created it did not: it
// verifies a deferred cutover is held, takes the instant DDL decision, and
// durably records the deferral so progress reports waiting_for_deploy and the
// operator-triggered deploy is accepted. The deploy itself is left to the
// operator.
func (e *Engine) recordRecoveredDeferredDeploy(ctx context.Context, client psclient.PSClient, org string, req *engine.ApplyRequest, meta *psMetadata, dr *ps.DeployRequest, deferCutover bool) (*engine.ApplyResult, error) {
	if deferCutover {
		if err := e.verifyCutoverHeld(ctx, client, org, req.Database, dr.Number); err != nil {
			return nil, err
		}
	}

	useInstant := e.decideInstantDDL(req, dr, deferCutover, "recovered deferred deploy")

	meta.DeployRequestURL = dr.HtmlURL
	meta.IsInstant = useInstant
	meta.DeferredDeploy = true
	persistMeta, err := encodePSMetadata(meta)
	if err != nil {
		return nil, fmt.Errorf("encode metadata for recovered deferred deploy request #%d: %w", dr.Number, err)
	}
	resumeState := &engine.ResumeState{
		MigrationContext: req.ResumeState.MigrationContext,
		Metadata:         persistMeta,
	}
	if req.OnStateChange != nil {
		e.saveResumeState(req, resumeState, fmt.Sprintf("recovered deferred deploy request #%d", dr.Number))
	} else {
		e.logger.Warn("recovered deferred deploy recorded only in the returned resume state: no OnStateChange callback",
			"database", req.Database, "deploy_request", dr.Number)
	}

	e.logger.Info("recorded deferral on recovered deploy request — operator must trigger the deploy",
		"database", req.Database, "deploy_request", dr.Number, "branch", meta.BranchName, "instant_ddl", useInstant)
	suffix := ""
	if useInstant {
		suffix = " (instant DDL)"
	}
	return &engine.ApplyResult{
		Accepted:    true,
		Message:     fmt.Sprintf("Deploy request #%d ready%s — waiting for deploy", dr.Number, suffix),
		ResumeState: resumeState,
	}, nil
}

// resolveResumeSchemaChangeContext rediscovers the Vitess migration_context after a
// resume deploy. It prefers a freshly discovered context (the one that appeared
// since the pre-deploy baseline). When discovery turns up nothing — Vitess may
// not have created migrations within the bounded discovery window — it preserves
// the stored value rather than clobbering a real context with an empty string.
// A stored value is only a real Vitess context when it already appears in the
// baseline; otherwise it is the tern-assigned apply identifier, which never
// matches SHOW VITESS_MIGRATIONS, so per-shard progress stays empty until a real
// context is found.
func (e *Engine) resolveResumeSchemaChangeContext(ctx context.Context, client psclient.PSClient, req *engine.ApplyRequest, existingContexts map[string]MigrationContextTimestamps, deployCreatedAt time.Time) string {
	stored := req.ResumeState.MigrationContext

	discovered := e.discoverSchemaChangeContextWithRetry(ctx, client, req.Database, req.Credentials, existingContexts, deployCreatedAt)
	if discovered != "" {
		return discovered
	}

	if _, inBaseline := existingContexts[stored]; stored != "" && inBaseline {
		e.logger.Debug("keeping stored Vitess context on resume", "database", req.Database, "context", stored)
		return stored
	}

	e.logger.Warn("Vitess context not discovered on resume; per-shard progress will be empty until it is found",
		"database", req.Database, "stored_context", stored)
	return stored
}

// isRealVitessContext reports whether a migration_context value is a real Vitess
// context (the "<system>:<uuid>" form that appears in SHOW VITESS_MIGRATIONS,
// e.g. "singularity:17694ee9-...") rather than the tern-assigned apply identifier
// (e.g. "apply-1a2b3c..."). The apply identifier never matches a SHOW
// VITESS_MIGRATIONS row, so per-shard progress stays empty until a real context
// is resolved. The colon separating system and uuid is the distinguishing
// marker — tern identifiers never contain one.
func isRealVitessContext(migrationContext string) bool {
	return strings.Contains(migrationContext, ":")
}

// persistResumeSchemaChangeContext durably records a freshly resolved Vitess context
// via OnStateChange so a crash after deploy (but before the resume function
// returns) does not lose it — without persistence the stored ResumeState would
// still hold the tern apply identifier, leaving the next resume with no per-shard
// Vitess progress. It only persists a real Vitess context; an empty or
// apply-identifier value carries no per-shard progress and is left untouched so a
// previously persisted real context is never clobbered.
func (e *Engine) persistResumeSchemaChangeContext(req *engine.ApplyRequest, migrationContext, metadata string) {
	if req.OnStateChange == nil {
		e.logger.Debug("not persisting resume context: no OnStateChange callback",
			"database", req.Database, "context", migrationContext)
		return
	}
	if !isRealVitessContext(migrationContext) {
		e.logger.Debug("not persisting resume context: not a real Vitess context yet",
			"database", req.Database, "context", migrationContext)
		return
	}
	e.logger.Info("persisting rediscovered Vitess context on resume",
		"database", req.Database, "context", migrationContext)
	e.saveResumeState(req, &engine.ResumeState{
		MigrationContext: migrationContext,
		Metadata:         metadata,
	}, "rediscovered Vitess context")
}
