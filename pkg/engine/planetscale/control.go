package planetscale

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/ui"

	ps "github.com/planetscale/planetscale-go/planetscale"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/psclient"
)

var _ engine.ControlResumeValidator = (*Engine)(nil)

// Stop preserves the legacy deploy-request cancel behavior until callers move
// to Cancel.
func (e *Engine) Stop(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	return e.cancelDeployRequest(ctx, engine.ControlStop, req)
}

// Cancel cancels the deploy request permanently.
func (e *Engine) Cancel(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	return e.cancelDeployRequest(ctx, engine.ControlCancel, req)
}

func (e *Engine) cancelDeployRequest(ctx context.Context, operation engine.ControlOperation, req *engine.ControlRequest) (*engine.ControlResult, error) {
	r := *req
	r.Database = e.resolveDatabase(req.Credentials, req.Database)
	req = &r

	meta, client, err := e.controlClient(operation, req)
	if err != nil {
		return nil, err
	}

	if _, err := client.CancelDeployRequest(ctx, &ps.CancelDeployRequestRequest{
		Organization: credOrg(req.Credentials),
		Database:     req.Database,
		Number:       meta.DeployRequestID,
	}); err != nil {
		// Cancel must be idempotent: PlanetScale rejects a cancel of a deploy
		// request that is already closed, and a prior cancel attempt (this
		// driver's or another's) may have closed it. Read the deploy request's
		// live state and classify the rejection: "already cancelled" is the
		// goal state and reads as success; a deploy request that closed by
		// completing means the schema change landed before the cancel arrived,
		// so the caller must reconcile to the completed outcome rather than
		// retry a rejection that can never succeed; a deploy request that has
		// not been deployed is closed instead, since cancel only reaches a
		// queued or running deploy; every other state stays a plain error
		// naming the live state, since reporting a successful cancel there
		// would misrepresent what happened on the target.
		dr, getErr := client.GetDeployRequest(ctx, &ps.GetDeployRequestRequest{
			Organization: credOrg(req.Credentials),
			Database:     req.Database,
			Number:       meta.DeployRequestID,
		})
		if getErr != nil {
			// A deploy request PlanetScale has no record of can never accept the
			// cancel — retrying cannot make it appear.
			var psErr *ps.Error
			if errors.As(getErr, &psErr) && psErr.Code == ps.ErrNotFound {
				return nil, engine.NewPermanentError("cancel deploy request #%d rejected (%w): deploy request not found: %w", meta.DeployRequestID, err, getErr)
			}
			return nil, fmt.Errorf("cancel deploy request #%d (it may have been deleted, and reading its state also failed: %w): %w", meta.DeployRequestID, getErr, err)
		}
		classification, classified := classifyCancelRejection(dr.DeploymentState)
		if !classified {
			// A deployment state with no explicit classification fails toward a
			// plain retryable error — never toward success or a typed completed
			// rejection. The counter surfaces the gap so an operator adds the
			// state to classifyCancelRejection instead of the drive retrying the
			// rejection indefinitely.
			e.logger.Warn("cancel rejected in a deployment state with no explicit classification; the rejection will be retried as a plain error until the state is classified",
				"database", req.Database,
				"deploy_request", meta.DeployRequestID,
				"deployment_state", dr.DeploymentState,
				"error", err)
			metrics.RecordPlanetScaleUnclassifiedCancelRejection(ctx, req.Database, dr.DeploymentState)
		}
		switch classification {
		case cancelRejectionAlreadyCancelled:
			return &engine.ControlResult{
				Accepted:    true,
				Message:     fmt.Sprintf("Deploy request #%d already cancelled", meta.DeployRequestID),
				ResumeState: req.ResumeState,
			}, nil
		case cancelRejectionAlreadyCompleted:
			return nil, engine.NewAlreadyCompletedError("Cancel rejected: deploy request #%d on database %s had already completed. Its deployment state is %q (%w)", meta.DeployRequestID, ui.CodeSpan(req.Database), dr.DeploymentState, err)
		case cancelRejectionUndeployed:
			return e.closeUndeployedDeployRequest(ctx, client, req, meta.DeployRequestID, dr, err)
		case cancelRejectionAlreadyFailed:
			// The provider's rejection text stays in the log: the refusal's
			// reason reaches operator surfaces, so it carries only what
			// SchemaBot knows to be true.
			e.logger.Warn("cancel rejected: the deploy request failed before the cancel arrived; it stays failed",
				"database", req.Database,
				"deploy_request", meta.DeployRequestID,
				"deployment_state", dr.DeploymentState,
				"error", err)
			return nil, engine.NewSettledOutcomeError("Cancel rejected: deploy request #%d on database %s had already failed. Plan and apply again to retry.", meta.DeployRequestID, ui.CodeSpan(req.Database))
		default:
			return nil, fmt.Errorf("cancel deploy request #%d rejected in deployment state %q: %w", meta.DeployRequestID, dr.DeploymentState, err)
		}
	}

	return &engine.ControlResult{
		Accepted:    true,
		Message:     "Deploy request cancelled",
		ResumeState: req.ResumeState,
	}, nil
}

// deployRequestClosed is the deploy request state PlanetScale reports once a
// deploy request is closed, whether by closing it or by its deploy finishing.
const deployRequestClosed = "closed"

// deployRequestOpen is the deploy request state PlanetScale reports while a
// deploy request is neither closed nor finished deploying.
const deployRequestOpen = "open"

// closeUndeployedDeployRequest retires a deploy request whose cancel was
// rejected because it has not been deployed. PlanetScale's cancel only reaches
// a deploy that is queued or running; a deploy request that is still pending
// or ready — a deferred deploy waiting for its start — is retired by closing
// it, which leaves nothing on the target to run. A deploy request a prior
// attempt already closed reads as the goal state, so a retried cancel or stop
// settles instead of closing twice.
func (e *Engine) closeUndeployedDeployRequest(ctx context.Context, client psclient.PSClient, req *engine.ControlRequest, number uint64, dr *ps.DeployRequest, cancelErr error) (*engine.ControlResult, error) {
	if dr.DeployedAt != nil {
		// A deploy request that reports a deploy while its deployment state
		// still reads undeployed is a backend surprise; closing it could race a
		// deploy that has begun, so the rejection surfaces naming the state.
		return nil, fmt.Errorf("cancel deploy request #%d rejected in deployment state %q after it reported a deploy: %w", number, dr.DeploymentState, cancelErr)
	}
	if dr.State == deployRequestClosed {
		e.logger.Info("deploy request was already closed before it was deployed; the cancel settles",
			"database", req.Database,
			"deploy_request", number,
			"deployment_state", dr.DeploymentState)
		return &engine.ControlResult{
			Accepted:    true,
			Message:     fmt.Sprintf("Deploy request #%d already closed before it was deployed", number),
			ResumeState: req.ResumeState,
		}, nil
	}
	e.logger.Info("cancel rejected because the deploy request has not been deployed; closing it instead",
		"database", req.Database,
		"deploy_request", number,
		"deployment_state", dr.DeploymentState)
	closed, closeErr := client.CloseDeployRequest(ctx, &ps.CloseDeployRequestRequest{
		Organization: credOrg(req.Credentials),
		Database:     req.Database,
		Number:       number,
	})
	if closeErr != nil {
		return nil, fmt.Errorf("close undeployed deploy request #%d in deployment state %q after its cancel was rejected (%w): %w", number, dr.DeploymentState, cancelErr, closeErr)
	}
	// The state classified above is one round trip old. A deferred deploy
	// request stays startable from the PlanetScale UI in that window, so the
	// close response — not the backend's acceptance of the close alone — is
	// what proves nothing deployed. A response that reports a deploy means
	// the cancel has not taken effect; the plain error is retryable so the
	// next attempt's cancel reaches the now-queued deploy.
	if closed == nil {
		return nil, fmt.Errorf("close undeployed deploy request #%d after its rejected cancel (%w): close returned no deploy request", number, cancelErr)
	}
	if deployRequestReportsDeploy(closed) {
		return nil, fmt.Errorf("close of deploy request #%d after its rejected cancel (%w) reported a deploy (deployment state %q, deployed at %s). The cancel has not taken effect",
			number, cancelErr, closed.DeploymentState, formatDeployedAt(closed.DeployedAt))
	}
	return &engine.ControlResult{
		Accepted:    true,
		Message:     fmt.Sprintf("Deploy request #%d closed before it was deployed", number),
		ResumeState: req.ResumeState,
	}, nil
}

// deployRequestReportsDeploy reports whether a deploy request carries any
// evidence that its deploy began: a deploy timestamp, or a deployment state
// past the undeployed ones. Either field alone is enough; the two are not
// guaranteed to move together.
func deployRequestReportsDeploy(dr *ps.DeployRequest) bool {
	if dr.DeployedAt != nil {
		return true
	}
	class, classified := classifyCancelRejection(dr.DeploymentState)
	return !classified || class != cancelRejectionUndeployed
}

// deployRequestClosedUndeployed recognises a deploy request that was closed
// before its deploy began — the outcome of a cancel on a deferred deploy
// waiting for its start. Progress reports it as cancelled and resume
// reattaches without deploying. A closed request whose deployment state or
// deploy timestamp reports a deploy was closed by deploying, not by cancel,
// and is not matched here.
func deployRequestClosedUndeployed(dr *ps.DeployRequest) bool {
	return dr.State == deployRequestClosed && !deployRequestReportsDeploy(dr)
}

func formatDeployedAt(t *time.Time) string {
	if t == nil {
		return "never"
	}
	return t.UTC().Format(time.RFC3339)
}

// cancelRejectionClass names how a rejected cancel must be reported, given the
// deployment state the deploy request was observed in after the rejection.
type cancelRejectionClass int

const (
	// cancelRejectionAlreadyCancelled: the deploy request is already cancelled
	// — the cancel's goal state — so the rejection reads as success.
	cancelRejectionAlreadyCancelled cancelRejectionClass = iota
	// cancelRejectionAlreadyCompleted: the deploy request closed by completing
	// before the cancel arrived. The rejection is typed AlreadyCompletedError
	// so the caller reconciles stored state to the completed outcome instead
	// of retrying a rejection that can never succeed.
	cancelRejectionAlreadyCompleted
	// cancelRejectionUndeployed: the deploy request has not been deployed, so
	// there is no queued or running deploy for a cancel to reach. The deploy
	// request is closed instead, which is how PlanetScale retires one that
	// never deployed.
	cancelRejectionUndeployed
	// cancelRejectionAlreadyFailed: the deploy request closed by failing
	// before the cancel arrived. The rejection is typed SettledOutcomeError so
	// the caller resolves the cancel request and records the failure the
	// deploy request reports, rather than relabelling it cancelled or
	// retrying a rejection that can never succeed.
	cancelRejectionAlreadyFailed
	// cancelRejectionStateError: the rejection stays a plain error naming the
	// deploy request's live state — reporting a successful cancel or a
	// completed change there would misrepresent what happened on the target.
	cancelRejectionStateError
)

// classifyCancelRejection maps the deployment state observed after a rejected
// cancel to how the rejection must be reported. Every deployment state
// PlanetScale can report has an explicit classification here; classified is
// false only for a state this enumeration has never seen (one PlanetScale
// added later), which fails toward a plain error and increments the
// unclassified-rejection counter at the call site so the gap gets classified
// instead of retried forever.
func classifyCancelRejection(deploymentState string) (class cancelRejectionClass, classified bool) {
	switch deploymentState {
	case deployState.CompleteCancel, deployState.Cancelled:
		return cancelRejectionAlreadyCancelled, true
	case deployState.InProgressCancel:
		// An earlier cancel was accepted but PlanetScale has not confirmed it,
		// and an unconfirmed cancel can still end in a failed deploy. Reading
		// the rejection as cancelled would settle the apply on an outcome the
		// deploy request has not reached, so it stays a plain error until the
		// deploy request settles on cancelled or failed.
		return cancelRejectionStateError, true
	case deployState.Complete, deployState.NoChanges:
		return cancelRejectionAlreadyCompleted, true
	case deployState.CompletePendingRevert:
		// Deliberately not already-completed: the change is still in its revert
		// window, where the revert and skip-revert paths own the outcome. Once
		// the window closes the deploy request settles to complete and a
		// still-pending cancel reconciles then.
		return cancelRejectionStateError, true
	case deployState.Pending, deployState.Ready:
		// Pending and ready precede the deploy: cancel has nothing to reach,
		// and closing the deploy request is what retires it.
		return cancelRejectionUndeployed, true
	case deployState.Submitting, deployState.Queued, deployState.InProgress, deployState.PendingCutover, deployState.InProgressCutover,
		deployState.InProgressVSchema:
		// A cancel rejected while the deploy request is still live is a
		// backend surprise — surface it as an error naming the state rather
		// than guessing at an outcome.
		return cancelRejectionStateError, true
	case deployState.InProgressRevert, deployState.InProgressRevertVSchema,
		deployState.CompleteRevert, deployState.CompleteRevertError:
		// Reverting or reverted deploy requests are owned by the revert paths;
		// a rejected cancel there must not read as cancelled or completed.
		return cancelRejectionStateError, true
	case deployState.CompleteError, deployState.Error, deployState.Failed:
		// The deploy request closed by failing: the failure is the outcome,
		// and a cancel must not replace it.
		return cancelRejectionAlreadyFailed, true
	default:
		return cancelRejectionStateError, false
	}
}

// Start starts a deferred deploy request. Cancelled deploy requests cannot be restarted.
func (e *Engine) Start(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	r := *req
	r.Database = e.resolveDatabase(req.Credentials, req.Database)
	req = &r

	meta, err := controlMeta(engine.ControlStart, req)
	if err != nil {
		return nil, fmt.Errorf("decode control metadata: %w", err)
	}

	if !meta.DeferredDeploy {
		return nil, fmt.Errorf("start not supported for planetscale engine: cancelled deploy requests cannot be restarted")
	}

	client, err := e.getClient(req.Credentials)
	if err != nil {
		return nil, fmt.Errorf("get planetscale client: %w", err)
	}

	e.logger.Info("starting deferred deploy",
		"deploy_request", meta.DeployRequestID,
		"instant_ddl", meta.IsInstant,
	)
	// The stored IsInstant is trusted as-is: a ControlRequest carries no schema
	// changes to re-classify against, and every writer of this metadata (fresh
	// apply, resume, recovered deploy request) records the already-gated decision
	// — an unsafe or cutover-deferred change is stored with IsInstant=false, so
	// starting from stored state cannot widen the decision.
	dr, deployErr := e.deployDeployRequest(ctx, client, credOrg(req.Credentials), req.Database, meta.DeployRequestID, meta.IsInstant, nil)
	if deployErr != nil {
		var permanent *engine.PermanentError
		if errors.As(deployErr, &permanent) {
			return nil, e.closeRefusedDeployRequest(ctx, client, credOrg(req.Credentials), req.Database, meta, deployErr)
		}
		return nil, deployErr
	}
	return &engine.ControlResult{
		Accepted:    true,
		Message:     fmt.Sprintf("Deploy initiated for deploy request #%d", dr.Number),
		ResumeState: req.ResumeState,
	}, nil
}

// closeRefusedDeployRequest closes the deploy request whose deploy PlanetScale
// refused permanently, so it cannot be deployed from PlanetScale once the
// refusal fails the apply. A permanent refusal means the deploy never started,
// and the close itself re-reads the deploy request and closes it only if it
// still reads as never deployed.
//
// Only a deploy request this engine created is closed. One adopted from the
// branch was opened by someone else, so it is left open for them. The control
// request carries no apply options, so Start cannot tell an operator-supplied
// branch from one SchemaBot created, and leaving it open is the side that
// never closes someone else's deploy request.
//
// It returns refusal unchanged when the deploy request is closed. Otherwise the
// returned error is still permanent and keeps refusal on its chain, and its
// message adds what the operator should do about the deploy request: close it
// when it was left open, or check its deploy when PlanetScale reports one may
// have begun. A close failure's own text stays in the log and off the message.
func (e *Engine) closeRefusedDeployRequest(ctx context.Context, client psclient.PSClient, org, database string, meta *psMetadata, refusal error) error {
	attrs := []any{
		"organization", org,
		"planetscale_database", database,
		"deploy_request", meta.DeployRequestID,
		"deploy_request_url", meta.DeployRequestURL,
		"branch", meta.BranchName,
		"refusal", refusal,
	}
	refused := &refusedDeployRequestNotClosedError{
		refusal:  refusal,
		number:   meta.DeployRequestID,
		url:      meta.DeployRequestURL,
		database: database,
	}
	if meta.DeployRequestAdopted {
		e.logger.Warn("PlanetScale refused the deploy permanently; leaving the deploy request open, since SchemaBot adopted it from the branch rather than creating it; close it in PlanetScale if it should not deploy",
			attrs...)
		refused.reason = refusedDeployRequestAdopted
		return &engine.PermanentError{Err: refused}
	}
	e.logger.Info("PlanetScale refused the deploy permanently; closing the deploy request SchemaBot created so it cannot be deployed after the apply fails",
		attrs...)
	closeErr := e.closeUndeployedDeployRequestOfFailedApply(ctx, e.logger, client, org, database, meta.DeployRequestID, attrs)
	if closeErr == nil {
		return refusal
	}
	refused.closeFailure = closeErr
	refused.reason = refusedDeployRequestCloseFailed
	var mayHaveBegun *deployMayHaveBegunError
	if errors.As(closeErr, &mayHaveBegun) {
		refused.reason = refusedDeployRequestMayHaveDeployed
	}
	return &engine.PermanentError{Err: refused}
}

// refusedDeployRequestReason is why a refused deploy request was not closed.
type refusedDeployRequestReason int

const (
	// refusedDeployRequestCloseFailed: the close failed, so it is still open.
	refusedDeployRequestCloseFailed refusedDeployRequestReason = iota
	// refusedDeployRequestMayHaveDeployed: PlanetScale reports its deploy may
	// have begun, so it was not closed.
	refusedDeployRequestMayHaveDeployed
	// refusedDeployRequestAdopted: SchemaBot adopted it from the branch, so it
	// was left open for whoever opened it.
	refusedDeployRequestAdopted
)

// refusedDeployRequestNotClosedError is a permanent deploy refusal whose
// deploy request SchemaBot did not close. Its message is the refusal's,
// followed by what the operator should do about that deploy request; a close
// failure stays on the chain for errors.Is and the logs, but out of the text
// an operator reads.
type refusedDeployRequestNotClosedError struct {
	refusal      error
	reason       refusedDeployRequestReason
	number       uint64
	url          string
	database     string
	closeFailure error
}

func (e *refusedDeployRequestNotClosedError) Error() string {
	name := fmt.Sprintf("deploy request #%d on database %s", e.number, ui.CodeSpan(e.database))
	if e.url != "" {
		name = fmt.Sprintf("%s (%s)", name, e.url)
	}
	switch e.reason {
	case refusedDeployRequestMayHaveDeployed:
		return fmt.Sprintf("%s. PlanetScale reports %s may have started deploying. Check in PlanetScale whether the change landed before you apply again.", e.refusal.Error(), name)
	case refusedDeployRequestAdopted:
		return fmt.Sprintf("%s. SchemaBot did not open %s, so it left it open. Close it in PlanetScale if it should not deploy.", e.refusal.Error(), name)
	default:
		return fmt.Sprintf("%s. SchemaBot could not close %s, so it is still open. Close it in PlanetScale so it cannot deploy.", e.refusal.Error(), name)
	}
}

func (e *refusedDeployRequestNotClosedError) Unwrap() []error {
	if e.closeFailure == nil {
		return []error{e.refusal}
	}
	return []error{e.refusal, e.closeFailure}
}

// Cutover triggers the final schema swap via ApplyDeployRequest.
func (e *Engine) Cutover(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	r := *req
	r.Database = e.resolveDatabase(req.Credentials, req.Database)
	req = &r

	return e.controlDeployRequest(ctx, engine.ControlCutover, req, "cutover", "Cutover initiated for",
		func(ctx context.Context, client psclient.PSClient, number uint64) (*ps.DeployRequest, error) {
			dr, err := client.ApplyDeployRequest(ctx, &ps.ApplyDeployRequestRequest{
				Organization: credOrg(req.Credentials),
				Database:     req.Database,
				Number:       number,
			})
			if err != nil && isDeployNotStagedError(err) {
				return nil, engine.NewNotReadyError("deploy request has not staged its changes yet: %w", err)
			}
			if err != nil && !cutoverRefusedByPlanetScale(err) {
				return nil, &engine.OutcomeUnknownError{Err: err}
			}
			return dr, err
		})
}

// cutoverRefusedByPlanetScale reports whether a failed cutover call is
// PlanetScale answering that it will not apply the deploy request: an answer
// the SDK types as not found, permission denied, an invalid request or an
// unprocessable one. Every other failure leaves the outcome open. A transport
// failure got no answer, so the cutover may have been applied. An internal
// error, or an answer the SDK cannot read or give a code, does not say the
// cutover was refused either.
func cutoverRefusedByPlanetScale(err error) bool {
	psErr, ok := errors.AsType[*ps.Error](err)
	if !ok {
		return false
	}
	switch psErr.Code {
	case ps.ErrNotFound, ps.ErrPermission, ps.ErrInvalid, ps.ErrRetry:
		return true
	default:
		return false
	}
}

// isDeployNotStagedError reports whether the PlanetScale API rejected a
// cutover because the deploy request has not staged its changes yet. The API
// briefly reports pending_cutover before the staged changes are visible to the
// apply endpoint, so the rejection clears on its own once staging completes.
func isDeployNotStagedError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "changes have not been staged")
}

// Revert rolls back a completed schema change during the revert window.
func (e *Engine) Revert(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	r := *req
	r.Database = e.resolveDatabase(req.Credentials, req.Database)
	req = &r

	return e.controlDeployRequest(ctx, engine.ControlRevert, req, "revert", "Revert initiated for",
		func(ctx context.Context, client psclient.PSClient, number uint64) (*ps.DeployRequest, error) {
			return client.RevertDeployRequest(ctx, &ps.RevertDeployRequestRequest{
				Organization: credOrg(req.Credentials),
				Database:     req.Database,
				Number:       number,
			})
		})
}

// SkipRevert closes the revert window, making the schema change permanent.
func (e *Engine) SkipRevert(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	r := *req
	r.Database = e.resolveDatabase(req.Credentials, req.Database)
	req = &r

	return e.controlDeployRequest(ctx, engine.ControlSkipRevert, req, "skip revert for", "Revert window skipped for",
		func(ctx context.Context, client psclient.PSClient, number uint64) (*ps.DeployRequest, error) {
			return client.SkipRevertDeployRequest(ctx, &ps.SkipRevertDeployRequestRequest{
				Organization: credOrg(req.Credentials),
				Database:     req.Database,
				Number:       number,
			})
		})
}

// controlClient validates the resume-state metadata for a control operation and
// returns it together with a PlanetScale client for the request's credentials.
func (e *Engine) controlClient(operation engine.ControlOperation, req *engine.ControlRequest) (*psMetadata, psclient.PSClient, error) {
	meta, err := controlMeta(operation, req)
	if err != nil {
		return nil, nil, fmt.Errorf("decode control metadata: %w", err)
	}
	client, err := e.getClient(req.Credentials)
	if err != nil {
		return nil, nil, fmt.Errorf("get planetscale client: %w", err)
	}
	return meta, client, nil
}

// controlDeployRequest runs a deploy-request mutation that returns the updated
// deploy request and reports a successful ControlResult. errVerb names the action
// in the failure message; messagePrefix prefixes the success message, both
// followed by "deploy request #<number>".
func (e *Engine) controlDeployRequest(
	ctx context.Context,
	operation engine.ControlOperation,
	req *engine.ControlRequest,
	errVerb string,
	messagePrefix string,
	mutate func(ctx context.Context, client psclient.PSClient, number uint64) (*ps.DeployRequest, error),
) (*engine.ControlResult, error) {
	meta, client, err := e.controlClient(operation, req)
	if err != nil {
		return nil, err
	}

	dr, err := mutate(ctx, client, meta.DeployRequestID)
	if err != nil {
		// A not-ready rejection means the deploy request exists and will accept
		// the operation once its backend catches up, and an unknown outcome means
		// it was never shown to be missing — the deleted-deploy-request hint
		// would misdirect whoever reads the message.
		if engine.IsNotReady(err) || engine.IsOutcomeUnknown(err) {
			return nil, fmt.Errorf("%s deploy request #%d: %w", errVerb, meta.DeployRequestID, err)
		}
		return nil, fmt.Errorf("%s deploy request #%d (may have been deleted): %w", errVerb, meta.DeployRequestID, err)
	}

	return &engine.ControlResult{
		Accepted:    true,
		Message:     fmt.Sprintf("%s deploy request #%d", messagePrefix, dr.Number),
		ResumeState: req.ResumeState,
	}, nil
}

// controlMeta extracts and validates psMetadata from a control request.
func controlMeta(operation engine.ControlOperation, req *engine.ControlRequest) (*psMetadata, error) {
	if req.ResumeState == nil || req.ResumeState.Metadata == "" {
		return nil, fmt.Errorf("no active schema change")
	}
	meta, err := decodePSMetadata(req.ResumeState.Metadata)
	if err != nil {
		return nil, fmt.Errorf("decode resume state: %w", err)
	}
	if err := validateControlMetadata(operation, meta); err != nil {
		return nil, err
	}
	return meta, nil
}

// ValidateControlResumeState checks that the opaque PlanetScale resume state can
// address the deploy request targeted by a control operation.
func (e *Engine) ValidateControlResumeState(operation engine.ControlOperation, resumeState *engine.ResumeState) error {
	return validateControlResumeState(operation, resumeState)
}

func validateControlResumeState(operation engine.ControlOperation, resumeState *engine.ResumeState) error {
	if resumeState == nil || resumeState.Metadata == "" {
		return fmt.Errorf("no active schema change")
	}
	meta, err := decodePSMetadata(resumeState.Metadata)
	if err != nil {
		return fmt.Errorf("decode resume state: %w", err)
	}
	return validateControlMetadata(operation, meta)
}

func validateControlMetadata(operation engine.ControlOperation, meta *psMetadata) error {
	if missing := missingControlMetadata(meta); len(missing) > 0 {
		prefix := "deploy request metadata is incomplete"
		if operation != "" {
			prefix = fmt.Sprintf("%s control resume state is incomplete", operation)
		}
		return fmt.Errorf("%s (missing %s)", prefix, strings.Join(missing, ", "))
	}
	return nil
}

func missingControlMetadata(meta *psMetadata) []string {
	var missing []string
	if meta.BranchName == "" {
		missing = append(missing, "branch_name")
	}
	if meta.DeployRequestID == 0 {
		missing = append(missing, "deploy_request_id")
	}
	if meta.DeployRequestURL == "" {
		missing = append(missing, "deploy_request_url")
	}
	return missing
}
