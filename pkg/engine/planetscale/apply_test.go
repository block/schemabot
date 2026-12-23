package planetscale

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/block/mysql"
	ps "github.com/planetscale/planetscale-go/planetscale"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/psclient"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
)

type permanentVSchemaErrorClient struct {
	psclient.PSClient
	updateCalls int
}

var _ psclient.PSClient = (*permanentVSchemaErrorClient)(nil)

func (c *permanentVSchemaErrorClient) UpdateKeyspaceVSchema(context.Context, *ps.UpdateKeyspaceVSchemaRequest) (*ps.VSchema, error) {
	c.updateCalls++
	return nil, &ps.Error{Code: ps.ErrInvalid}
}

// A schema that is already converged produces a deploy request with no
// differences. The apply must be accepted with a resume state naming that
// deploy request, so the orchestrator follows it like any other accepted apply:
// the next progress poll reads the request's no_changes state as completed and
// the change's tasks complete normally rather than reporting a spurious failure.
func TestNoChangesApplyResultIsAccepted(t *testing.T) {
	req := &engine.ApplyRequest{Database: "testdb"}
	result, err := conformanceEngine(nil).noChangesApplyResult(req, "org", "no changes detected", "apply-1a2b3c4d5e6f7890",
		&psMetadata{BranchName: "schemabot-testdb-same", DeployRequestID: 55, DeployRequestURL: "https://app/dr/55"})
	require.NoError(t, err)
	assert.True(t, result.Accepted)
	assert.Equal(t, "no changes detected", result.Message)
	require.NotNil(t, result.ResumeState, "the drive needs a resume state to follow the deploy request")
	assert.Equal(t, "apply-1a2b3c4d5e6f7890", result.ResumeState.MigrationContext)
	stored, err := decodePSMetadata(result.ResumeState.Metadata)
	require.NoError(t, err)
	assert.Equal(t, uint64(55), stored.DeployRequestID)
	assert.Equal(t, "schemabot-testdb-same", stored.BranchName)

	assert.Equal(t, engine.StateCompleted, noChangesProgressState(t, result.ResumeState),
		"the next progress poll settles the converged apply as completed")
}

// A no-changes deploy request never deploys, so neither it nor its branch is
// torn down by PlanetScale's auto-delete, and SchemaBot leaves both in place.
// The completed apply logs, at info level on the apply's logger, the
// organization, database, deploy request, and branch it left behind and what
// the operator can remove: the deploy request and a branch SchemaBot created,
// or only the deploy request when the branch is operator-supplied.
func TestNoChangesApplyResultLogsWhatItLeavesInPlanetScale(t *testing.T) {
	tests := []struct {
		name    string
		options map[string]string
		branch  string
		wantMsg string
	}{
		{name: "a branch SchemaBot created", branch: "schemabot-testdb-same", wantMsg: noChangesLeftInPlaceMsg},
		{name: "an operator-supplied branch", options: map[string]string{"branch": "my-dev-branch"}, branch: "my-dev-branch", wantMsg: noChangesLeftInPlaceOperatorBranchMsg},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &engine.ApplyRequest{Database: "testdb", Options: tt.options}
			logRecord := captureApplyLogs(t, req)

			_, err := conformanceEngine(nil).noChangesApplyResult(req, "org", "no changes detected", "apply-1a2b3c4d5e6f7890",
				&psMetadata{BranchName: tt.branch, DeployRequestID: 55, DeployRequestURL: "https://app/dr/55"})
			require.NoError(t, err)

			record := logRecord(tt.wantMsg)
			require.NotNil(t, record, "the deploy request and branch left in PlanetScale are logged")
			assert.Equal(t, "INFO", record["level"])
			assert.Equal(t, "apply-1a2b3c4d5e6f7890", record["apply_id"])
			assert.Equal(t, "org", record["organization"])
			assert.Equal(t, "testdb", record["planetscale_database"])
			assert.Equal(t, float64(55), record["deploy_request"])
			assert.Equal(t, tt.branch, record["branch"])
		})
	}
}

// noChangesProgressState polls Progress with rs against a deploy request that
// reports no changes, the read the drive makes after the engine accepts.
func noChangesProgressState(t *testing.T, rs *engine.ResumeState) engine.State {
	t.Helper()
	client := &resumeDeployClient{recovered: &ps.DeployRequest{State: deployRequestClosed, DeploymentState: deployState.NoChanges}}
	e := NewWithClient(slog.New(slog.NewTextHandler(os.Stdout, nil)),
		func(_, _ string) (psclient.PSClient, error) { return client, nil })
	progress, err := e.Progress(t.Context(), &engine.ProgressRequest{
		Database:    "testdb",
		ResumeState: rs,
		Credentials: &engine.Credentials{Metadata: map[string]string{
			"organization": "org",
			"token_name":   "token",
			"token_value":  "secret",
		}},
	})
	require.NoError(t, err)
	require.NotNil(t, progress)
	return progress.State
}

func TestApply_MainBranchReuseIsPermanent(t *testing.T) {
	e := NewWithClient(slog.New(slog.NewTextHandler(os.Stdout, nil)), func(_, _ string) (psclient.PSClient, error) {
		return nil, nil
	})

	_, err := e.Apply(t.Context(), &engine.ApplyRequest{
		Database: "testdb",
		Options: map[string]string{
			"branch": "main",
		},
		Credentials: &engine.Credentials{
			Metadata: map[string]string{
				"organization": "org",
				"token_name":   "token",
				"token_value":  "secret",
				"main_branch":  "main",
			},
		},
	})

	require.Error(t, err)
	assert.False(t, engine.IsRetryable(err))
	assert.Contains(t, err.Error(), "cannot reuse the main branch")
}

func TestApplyKeyspaceChanges_PermanentVSchemaErrorIsPermanent(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &permanentVSchemaErrorClient{}

	err := e.applyKeyspaceChanges(t.Context(),
		engine.SchemaChange{
			Namespace: "testapp",
			Metadata:  map[string]string{"vschema_changed": "true"},
		},
		schema.SchemaFiles{
			"testapp": &schema.Namespace{Files: map[string]string{"vschema.json": "{}"}},
		},
		&ps.DatabaseBranchPassword{},
		client,
		"org",
		"database",
		"branch",
		func(engine.ApplyEvent) {},
	)

	require.Error(t, err)
	assert.False(t, engine.IsRetryable(err))
	assert.Equal(t, 1, client.updateCalls)
}

// pendingPollClient returns the deploy request as pending on every poll until
// a configured number of polls have occurred, then returns an error. With
// failPolls set, the error clears after that many consecutive failures and the
// request is served ready; with failPolls zero the API stays down. This drives
// the pending-poll loop through a transient API failure.
type pendingPollClient struct {
	psclient.PSClient
	number       uint64
	pollErr      error
	pollsBefore  int
	failPolls    int
	getCallCount int
	// script, when set, replaces the counters: poll n is answered by script[n-1]
	// (an error, or a deploy request in the given state), with the last entry
	// repeating once the script runs out.
	script []scriptedPoll
}

type scriptedPoll struct {
	err   error
	state string
}

func (c *pendingPollClient) GetDeployRequest(_ context.Context, req *ps.GetDeployRequestRequest) (*ps.DeployRequest, error) {
	c.getCallCount++
	if len(c.script) > 0 {
		step := c.script[min(c.getCallCount, len(c.script))-1]
		if step.err != nil {
			return nil, step.err
		}
		return &ps.DeployRequest{Number: req.Number, DeploymentState: step.state}, nil
	}
	if c.getCallCount > c.pollsBefore {
		if c.failPolls == 0 || c.getCallCount <= c.pollsBefore+c.failPolls {
			return nil, c.pollErr
		}
		return &ps.DeployRequest{Number: req.Number, DeploymentState: deployState.Ready}, nil
	}
	return &ps.DeployRequest{Number: req.Number, DeploymentState: deployState.Pending}, nil
}

// When PlanetScale keeps failing while a deploy request is still computing its
// schema diff, the apply driver gives up after maxRetries consecutive retryable
// failures and surfaces a wrapped error identifying the deploy request rather
// than panicking on a nil response or polling forever.
func TestWaitForDeployRequestPending_PollErrorIsWrapped(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	apiErr := &ps.Error{Code: ps.ErrInternal}
	client := &pendingPollClient{number: 7, pollErr: apiErr, pollsBefore: 1}

	_, err := e.waitForDeployRequestPending(t.Context(), client, "org", "testdb",
		&ps.DeployRequest{Number: 7, DeploymentState: deployState.Pending}, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "poll deploy request 7")
	assert.ErrorIs(t, err, apiErr)
	assert.Equal(t, 1+maxRetries, client.getCallCount, "retryable failures are tolerated up to the bound, then surfaced")
}

// A single transient API error during the pending poll must not fail the apply:
// the deploy request already exists on PlanetScale, and failing here would
// abandon it (or fork a duplicate beside it on a Vitess resume). The poll
// carries on and returns the settled request once the API recovers.
func TestWaitForDeployRequestPending_TransientPollErrorIsRetried(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &pendingPollClient{number: 8, pollErr: &ps.Error{Code: ps.ErrInternal}, pollsBefore: 1, failPolls: 1}

	dr, err := e.waitForDeployRequestPending(t.Context(), client, "org", "testdb",
		&ps.DeployRequest{Number: 8, DeploymentState: deployState.Pending}, nil)

	require.NoError(t, err)
	require.NotNil(t, dr)
	assert.Equal(t, deployState.Ready, dr.DeploymentState)
	assert.Equal(t, 3, client.getCallCount, "pending, transient failure, then ready")
}

// The retry bound counts consecutive failures, not failures over the whole
// wait: a flaky API that answers between failures never accumulates to the
// bound, so a long diff computation is not failed by scattered errors.
func TestWaitForDeployRequestPending_SuccessfulPollResetsTheRetryBound(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	flake := &ps.Error{Code: ps.ErrInternal}
	client := &pendingPollClient{number: 12, script: []scriptedPoll{
		{err: flake}, {state: deployState.Pending},
		{err: flake}, {state: deployState.Pending},
		{err: flake}, {state: deployState.Pending},
		{err: flake}, {state: deployState.Ready},
	}}

	dr, err := e.waitForDeployRequestPending(t.Context(), client, "org", "testdb",
		&ps.DeployRequest{Number: 12, DeploymentState: deployState.Pending}, nil)

	require.NoError(t, err)
	require.NotNil(t, dr)
	assert.Equal(t, deployState.Ready, dr.DeploymentState)
	assert.Equal(t, 8, client.getCallCount)
}

// Only retryable PlanetScale errors are tolerated. A not-found, or any other
// error that will not clear on its own, fails the poll at once rather than
// burning the retry bound against an answer that is already final.
func TestWaitForDeployRequestPending_NonRetryablePollErrorFailsAtOnce(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	apiErr := &ps.Error{Code: ps.ErrNotFound}
	client := &pendingPollClient{number: 10, pollErr: apiErr, pollsBefore: 1, failPolls: 1}

	_, err := e.waitForDeployRequestPending(t.Context(), client, "org", "testdb",
		&ps.DeployRequest{Number: 10, DeploymentState: deployState.Pending}, nil)

	require.Error(t, err)
	assert.ErrorIs(t, err, apiErr)
	assert.Equal(t, 2, client.getCallCount, "a non-retryable error is not polled past")
}

// A deploy request that never leaves the pending state must not block the apply
// driver forever — cancelling the context stops the poll and returns a wrapped
// error naming the deploy request.
func TestWaitForDeployRequestPending_HonorsContextCancellation(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &pendingPollClient{number: 9, pollErr: errors.New("unreachable"), pollsBefore: 1_000_000}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	done := make(chan error, 1)
	go func() {
		_, err := e.waitForDeployRequestPending(ctx, client, "org", "testdb",
			&ps.DeployRequest{Number: 9, DeploymentState: deployState.Pending}, nil)
		done <- err
	}()

	select {
	case err := <-done:
		require.Error(t, err)
		assert.ErrorIs(t, err, context.Canceled)
		assert.Contains(t, err.Error(), "deploy request 9")
		assert.Equal(t, 0, client.getCallCount)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("waitForDeployRequestPending did not return after context cancellation")
	}
}

// A nil deploy request indicates an upstream caller never created or fetched it;
// the poll loop surfaces a wrapped error naming the database rather than
// dereferencing nil.
func TestWaitForDeployRequestPending_NilDeployRequestIsRejected(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &pendingPollClient{number: 11, pollErr: errors.New("unreachable"), pollsBefore: 1_000_000}

	dr, err := e.waitForDeployRequestPending(t.Context(), client, "org", "testdb", nil, nil)

	require.Error(t, err)
	assert.Nil(t, dr)
	assert.Contains(t, err.Error(), "deploy request is nil")
	assert.Contains(t, err.Error(), "testdb")
	assert.Equal(t, 0, client.getCallCount)
}

// deployRejectionClient rejects DeployDeployRequest with a configured error a
// set number of times before accepting, so tests can drive the deploy retry
// paths (still-validating polls, transient backoff, permanent rejections).
type deployRejectionClient struct {
	psclient.PSClient
	rejectErr   error
	rejections  int
	deployCalls int
}

func (c *deployRejectionClient) DeployDeployRequest(_ context.Context, req *ps.PerformDeployRequest) (*ps.DeployRequest, error) {
	c.deployCalls++
	if c.deployCalls <= c.rejections {
		return nil, c.rejectErr
	}
	return &ps.DeployRequest{Number: req.Number, DeploymentState: deployState.InProgress}, nil
}

// compressDeployValidationWait shrinks the validation poll budget so tests
// exercise the wait loop without real-time delays.
func compressDeployValidationWait(t *testing.T, wait, interval time.Duration) {
	t.Helper()
	origWait, origInterval := deployValidationWait, deployValidationPollInterval
	deployValidationWait, deployValidationPollInterval = wait, interval
	t.Cleanup(func() {
		deployValidationWait, deployValidationPollInterval = origWait, origInterval
	})
}

const stillValidatingMessage = "We're currently validating that these changes are safe to deploy. Please try again in a few moments."

// PlanetScale rejects the deploy call while the deploy request's safety
// validation is still running. The rejection clears on its own, so the deploy
// must be retried until validation completes and the apply proceeds — not
// converted into a terminal failure.
func TestDeployDeployRequest_RetriesWhileStillValidating(t *testing.T) {
	compressDeployValidationWait(t, time.Second, time.Millisecond)
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &deployRejectionClient{rejectErr: errors.New(stillValidatingMessage), rejections: 2}

	dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 124, false, nil)

	require.NoError(t, err)
	require.NotNil(t, dr)
	assert.Equal(t, uint64(124), dr.Number)
	assert.Equal(t, 3, client.deployCalls)
}

// A deploy request whose validation never completes must not hold the apply
// forever: past the bounded wait the deploy fails with an error naming how
// long SchemaBot waited.
func TestDeployDeployRequest_ValidationPastDeadlineFails(t *testing.T) {
	compressDeployValidationWait(t, 100*time.Millisecond, 5*time.Millisecond)
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &deployRejectionClient{rejectErr: errors.New(stillValidatingMessage), rejections: 1_000_000}

	_, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 126, false, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "still validating")
	assert.Contains(t, err.Error(), deployValidationWait.String())
	assert.ErrorContains(t, err, stillValidatingMessage)
}

// Transient PlanetScale API errors on the deploy call retry with backoff up
// to the retry bound, then succeed once the API recovers.
func TestDeployDeployRequest_TransientErrorsRetry(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &deployRejectionClient{rejectErr: &ps.Error{Code: ps.ErrRetry}, rejections: 1}

	dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 7, true, nil)

	require.NoError(t, err)
	require.NotNil(t, dr)
	assert.Equal(t, 2, client.deployCalls)
}

// deployOutcomeUnknownClient fails every deploy call, the first ones with
// earlierDeployErrs in order and the rest with deployErr, and serves a fixed
// deploy request (or getErr) on the re-read, so tests can drive a deploy call
// whose failure does or does not say whether PlanetScale started it. When
// endDrive is set, the drive's context ends while the deploy call is in
// flight, before the call fails with deployErr.
type deployOutcomeUnknownClient struct {
	psclient.PSClient
	earlierDeployErrs []error
	deployErr         error
	reread            *ps.DeployRequest
	getErr            error
	endDrive          context.CancelFunc
	deployCalls       int
	getCalls          int
}

func (c *deployOutcomeUnknownClient) DeployDeployRequest(context.Context, *ps.PerformDeployRequest) (*ps.DeployRequest, error) {
	c.deployCalls++
	if len(c.earlierDeployErrs) > 0 {
		err := c.earlierDeployErrs[0]
		c.earlierDeployErrs = c.earlierDeployErrs[1:]
		return nil, err
	}
	if c.endDrive != nil {
		c.endDrive()
	}
	return nil, c.deployErr
}

func (c *deployOutcomeUnknownClient) GetDeployRequest(context.Context, *ps.GetDeployRequestRequest) (*ps.DeployRequest, error) {
	c.getCalls++
	return c.reread, c.getErr
}

// PlanetScale accepts the deploy but the connection drops before the response
// arrives. The re-read shows the deploy queued, so the deploy is tracked as
// started instead of failing the apply while the schema change runs.
func TestDeployDeployRequest_LostResponseAdoptsStartedDeploy(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &deployOutcomeUnknownClient{
		deployErr: io.ErrUnexpectedEOF,
		reread:    &ps.DeployRequest{Number: 7, DeploymentState: deployState.Queued},
	}

	dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 7, false, nil)

	require.NoError(t, err)
	require.NotNil(t, dr)
	assert.Equal(t, uint64(7), dr.Number)
	assert.Equal(t, deployState.Queued, dr.DeploymentState)
	assert.Equal(t, 1, client.deployCalls)
	assert.Equal(t, 1, client.getCalls)
}

// PlanetScale answers the deploy call by refusing it, so the deploy did not
// start. The refusal is returned unchanged as the apply's failure, whether the
// re-read shows the deploy request still ready or the re-read fails as well:
// an answer from PlanetScale is not an unknown outcome, so the apply fails
// promptly instead of pausing for a recovery that would be refused again.
func TestDeployDeployRequest_RefusedDeployReturnsTheRefusal(t *testing.T) {
	tests := []struct {
		name   string
		code   ps.ErrorCode
		reread *ps.DeployRequest
		getErr error
	}{
		{name: "permission denied, re-read still ready", code: ps.ErrPermission, reread: &ps.DeployRequest{Number: 8, DeploymentState: deployState.Ready}},
		{name: "not found, re-read still ready", code: ps.ErrNotFound, reread: &ps.DeployRequest{Number: 8, DeploymentState: deployState.Ready}},
		{name: "invalid request, re-read still ready", code: ps.ErrInvalid, reread: &ps.DeployRequest{Number: 8, DeploymentState: deployState.Ready}},
		{name: "permission denied, re-read fails", code: ps.ErrPermission, getErr: &ps.Error{Code: ps.ErrPermission}},
		{name: "not found, re-read returns nothing", code: ps.ErrNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			refusal := &ps.Error{Code: tt.code}
			client := &deployOutcomeUnknownClient{deployErr: refusal, reread: tt.reread, getErr: tt.getErr}

			dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 8, false, nil)

			require.Error(t, err)
			assert.Nil(t, dr)
			assert.ErrorIs(t, err, refusal)
			assert.Equal(t, "deploy deploy request #8: ", err.Error(), "the refusal is returned as it was, with nothing about the re-read")
			assert.False(t, engine.IsOutcomeUnknown(err), "a refusal from PlanetScale is not an unknown outcome")
			assert.Equal(t, 1, client.deployCalls)
			assert.Equal(t, 1, client.getCalls)
		})
	}
}

// A deploy call that gets no refusal from PlanetScale (the connection drops,
// PlanetScale answers with an internal error until the retries run out, or a
// retry is refused after an earlier attempt may already have started the
// deploy) while the re-read still shows the deploy request ready does not show
// that the deploy did not start: a deploy still in flight can move the request
// out of ready after the read. The outcome is reported as unknown, which the
// drive pauses for a recovery that deploys the request only if it still reads
// ready.
func TestDeployDeployRequest_UnrefusedDeployStillReadyReportsUnknownOutcome(t *testing.T) {
	shortenKeyspaceRetries(t, time.Millisecond, time.Second)
	tests := []struct {
		name        string
		earlierErrs []error
		deployErr   error
		wantCalls   int
	}{
		{name: "connection dropped", deployErr: io.ErrUnexpectedEOF, wantCalls: 1},
		{name: "internal error until the retries run out", deployErr: &ps.Error{Code: ps.ErrInternal}, wantCalls: maxRetries},
		{name: "an answer the SDK does not type", deployErr: &ps.Error{}, wantCalls: 1},
		{name: "refusal answering a retry", earlierErrs: []error{&ps.Error{Code: ps.ErrInternal}}, deployErr: &ps.Error{Code: ps.ErrInvalid}, wantCalls: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &deployOutcomeUnknownClient{
				earlierDeployErrs: tt.earlierErrs,
				deployErr:         tt.deployErr,
				reread:            &ps.DeployRequest{Number: 8, DeploymentState: deployState.Ready},
			}

			dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 8, false, nil)

			require.Error(t, err)
			assert.Nil(t, dr)
			assert.ErrorIs(t, err, tt.deployErr)
			assert.Contains(t, err.Error(), "deploy request #8 still reads ready")
			assert.True(t, engine.IsOutcomeUnknown(err), "a ready re-read after an unrefused deploy call leaves the outcome unknown")
			assert.True(t, engine.IsRetryable(err))
			assert.Equal(t, tt.wantCalls, client.deployCalls)
			assert.Equal(t, 1, client.getCalls)
		})
	}
}

// When the re-read also fails, or returns no deploy request, nothing shows
// whether the deploy started, so the outcome is reported as unknown, which the
// drive pauses for recovery rather than failing, with every error attached
// rather than either one alone.
func TestDeployDeployRequest_FailedRereadReportsUnknownOutcome(t *testing.T) {
	t.Run("re-read fails", func(t *testing.T) {
		e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
		rereadErr := errors.New("connection reset by peer")
		client := &deployOutcomeUnknownClient{deployErr: io.ErrUnexpectedEOF, getErr: rereadErr}

		dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 9, false, nil)

		require.Error(t, err)
		assert.Nil(t, dr)
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.ErrorIs(t, err, rereadErr)
		assert.Contains(t, err.Error(), "re-reading deploy request #9")
		assert.True(t, engine.IsOutcomeUnknown(err), "a failed re-read leaves the deploy outcome unknown")
		assert.True(t, engine.IsRetryable(err), "an unknown outcome is never a permanent failure")
	})

	t.Run("re-read returns no deploy request", func(t *testing.T) {
		e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
		client := &deployOutcomeUnknownClient{deployErr: io.ErrUnexpectedEOF}

		dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 9, false, nil)

		require.Error(t, err)
		assert.Nil(t, dr)
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.Contains(t, err.Error(), "re-reading deploy request #9 to check whether the deploy started returned no deploy request")
		assert.True(t, engine.IsOutcomeUnknown(err), "an empty re-read leaves the deploy outcome unknown")
		assert.True(t, engine.IsRetryable(err))
	})
}

// A drive whose context ends while its deploy call is in flight is handing the
// apply to the driver that resumes it from stored state, which re-reads the
// deploy request itself. The connection drops as the drive ends, so the deploy
// call fails without an answer from PlanetScale. The ended drive sends no
// re-read and reports both the dropped call and the context's end, not an
// unknown deploy outcome it never observed.
func TestDeployDeployRequest_DriveEndedDuringTheDeployCallSendsNoReread(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	ctx, endDrive := context.WithCancel(t.Context())
	client := &deployOutcomeUnknownClient{
		deployErr: io.ErrUnexpectedEOF,
		endDrive:  endDrive,
		reread:    &ps.DeployRequest{Number: 9, DeploymentState: deployState.Ready},
	}

	dr, err := e.deployDeployRequest(ctx, client, "org", "testdb", 9, false, nil)

	require.Error(t, err)
	assert.Nil(t, dr)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF, "the dropped deploy call stays discoverable")
	assert.ErrorIs(t, err, context.Canceled, "the drive's end stays discoverable")
	assert.Contains(t, err.Error(), "drive ended before deploy request #9 could be re-read")
	assert.False(t, engine.IsOutcomeUnknown(err), "a drive that ended observed no deploy outcome")
	assert.Equal(t, 1, client.deployCalls)
	assert.Zero(t, client.getCalls, "no request reaches PlanetScale once the drive has ended")
}

// A deploy call refused while the deploy request sits in a state that shows no
// accepted deploy, such as a failed state, a no-changes result or a state
// SchemaBot does not know, returns the refusal instead of tracking the request
// as deployed: the drive would otherwise report a deploy that never ran. A
// state that shows the deploy was accepted is still tracked, even without a
// deploy timestamp.
func TestDeployDeployRequest_ErroredUndeployedRequestIsNotAdopted(t *testing.T) {
	for _, deploymentState := range []string{deployState.Error, deployState.Failed, deployState.CompleteError, deployState.NoChanges, "some_future_state"} {
		t.Run(deploymentState+" is not adopted", func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &deployOutcomeUnknownClient{
				deployErr: &ps.Error{Code: ps.ErrNotFound},
				reread:    &ps.DeployRequest{Number: 7, DeploymentState: deploymentState},
			}

			dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 7, false, nil)

			require.Error(t, err)
			assert.Nil(t, dr)
			assert.False(t, engine.IsOutcomeUnknown(err))
		})
	}

	deployedAt := time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)
	for _, accepted := range []*ps.DeployRequest{
		{Number: 7, DeploymentState: deployState.PendingCutover},
		{Number: 7, DeploymentState: deployState.Ready, DeployedAt: &deployedAt},
	} {
		t.Run(accepted.DeploymentState+" with deployed at "+formatDeployedAt(accepted.DeployedAt)+" is adopted", func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &deployOutcomeUnknownClient{deployErr: &ps.Error{Code: ps.ErrNotFound}, reread: accepted}

			dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 7, false, nil)

			require.NoError(t, err)
			assert.Same(t, accepted, dr)
		})
	}
}

// unansweredDeployClient carries an apply to its deploy: the branch is ready
// and its credentials are issued, the deploy request it creates is ready to
// deploy, the deploy call loses its response, and re-reading the deploy
// request fails too, so the deploy outcome is unknown.
type unansweredDeployClient struct {
	branchHandoverClient
}

func (c *unansweredDeployClient) CreateDeployRequest(context.Context, *ps.CreateDeployRequestRequest) (*ps.DeployRequest, error) {
	return &ps.DeployRequest{Number: 93, DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/93"}, nil
}

func (c *unansweredDeployClient) DeployDeployRequest(context.Context, *ps.PerformDeployRequest) (*ps.DeployRequest, error) {
	return nil, io.ErrUnexpectedEOF
}

func (c *unansweredDeployClient) GetDeployRequest(context.Context, *ps.GetDeployRequestRequest) (*ps.DeployRequest, error) {
	return nil, errors.New("connection reset by peer")
}

// unknownOutcomeRecordCases are the ways the resume state can come to name, or
// not name, the deploy request whose deploy outcome is unknown. Only a deploy
// request the stored resume state names can be re-read by recovery, so only
// then is the unknown outcome paused for recovery; otherwise the apply fails.
var unknownOutcomeRecordCases = []struct {
	name          string
	record        bool
	saveErr       error
	wantRetryable bool
}{
	{name: "the resume state names the deploy request", record: true, wantRetryable: true},
	{name: "storage refused the resume state", record: true, saveErr: errors.New("apply apply-0123456789abcdef: storage unavailable"), wantRetryable: false},
	{name: "no resume state is recorded", record: false, wantRetryable: false},
}

// assertUnknownDeployOutcome checks the error a drive whose deploy outcome is
// unknown returns: paused for recovery when the resume state names the deploy
// request, failed when it does not.
func assertUnknownDeployOutcome(t *testing.T, err error, wantRetryable bool) {
	t.Helper()
	require.Error(t, err)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Equal(t, wantRetryable, engine.IsRetryable(err))
	if wantRetryable {
		assert.True(t, engine.IsOutcomeUnknown(err), "the deploy may be running, so it is paused for recovery")
		return
	}
	assert.Contains(t, err.Error(), "deploy request #93 may have started, but the resume state does not name it for recovery")
}

// A fresh apply records its deploy request in the resume state before it
// deploys, and then loses the deploy's response and the re-read. When the save
// landed, the apply is paused for the recovery that re-reads that deploy
// request; when it did not, recovery would start the apply over beside a
// deploy that may be running, so the apply fails instead.
func TestApply_UnknownDeployOutcomePausesOnlyWhenTheDeployRequestIsRecorded(t *testing.T) {
	shortenEngineWaits(t)
	for _, tt := range unknownOutcomeRecordCases {
		t.Run(tt.name, func(t *testing.T) {
			req := &engine.ApplyRequest{
				PlanID:      "plan-0123456789abcdef",
				Database:    "commerce",
				Credentials: conformanceCredentials(),
			}
			var stored []*engine.ResumeState
			if tt.record {
				req.ResumeState = &engine.ResumeState{MigrationContext: "apply-0123456789abcdef"}
				req.OnStateChange = func(rs *engine.ResumeState) error {
					if tt.saveErr != nil {
						return tt.saveErr
					}
					stored = append(stored, rs)
					return nil
				}
			}

			_, err := conformanceEngine(&unansweredDeployClient{}).Apply(t.Context(), req)

			assertUnknownDeployOutcome(t, err, tt.wantRetryable)
			if tt.wantRetryable {
				require.NotEmpty(t, stored)
				meta, decodeErr := decodePSMetadata(stored[len(stored)-1].Metadata)
				require.NoError(t, decodeErr)
				assert.Equal(t, uint64(93), meta.DeployRequestID, "the stored resume state names the deploy request recovery re-reads")
			}
		})
	}
}

// A resumed apply creates the deploy request its crashed drive never did,
// records it, and then loses the deploy's response and the re-read. As on a
// fresh apply, the unknown outcome is paused for recovery only when the
// resume state naming the deploy request was saved.
func TestResumeApply_UnknownDeployOutcomePausesOnlyWhenTheDeployRequestIsRecorded(t *testing.T) {
	shortenEngineWaits(t)
	for _, tt := range unknownOutcomeRecordCases {
		t.Run(tt.name, func(t *testing.T) {
			client := &unansweredDeployClient{}
			req := resumeRequest(t, &psMetadata{BranchName: "schemabot-testdb-1a2b"}, "apply-1a2b3c4d5e6f7890")
			if tt.record {
				req.OnStateChange = func(*engine.ResumeState) error { return tt.saveErr }
			}

			_, err := conformanceEngine(client).resumeApply(t.Context(), client, "org", req)

			assertUnknownDeployOutcome(t, err, tt.wantRetryable)
			assert.Contains(t, err.Error(), "deploy on resume")
		})
	}
}

// A resumed apply saves the deploy request twice: once as it opens it and
// once with the deploy decisions. When only the first save lands, the stored
// state still names the deploy request, so recovery can re-read it and an
// unknown deploy outcome pauses rather than fails.
func TestResumeApply_UnknownDeployOutcomePausesWhenOnlyTheLaterSaveFails(t *testing.T) {
	shortenEngineWaits(t)
	client := &unansweredDeployClient{}
	req := resumeRequest(t, &psMetadata{BranchName: "schemabot-testdb-1a2b"}, "apply-1a2b3c4d5e6f7890")
	var stored []*engine.ResumeState
	req.OnStateChange = func(rs *engine.ResumeState) error {
		if len(stored) > 0 {
			return errors.New("apply apply-1a2b3c4d5e6f7890: storage unavailable")
		}
		stored = append(stored, rs)
		return nil
	}

	_, err := conformanceEngine(client).resumeApply(t.Context(), client, "org", req)

	assertUnknownDeployOutcome(t, err, true)
	require.Len(t, stored, 1, "only the save made as the deploy request was opened landed")
	meta, decodeErr := decodePSMetadata(stored[0].Metadata)
	require.NoError(t, decodeErr)
	assert.Equal(t, uint64(93), meta.DeployRequestID, "the stored resume state names the deploy request recovery re-reads")
}

// A deploy whose outcome is unknown pauses the apply for a recovery that
// re-reads the deploy request named in the resume state. When the resume state
// does not name it, that recovery would start the apply over, so the error is
// made permanent; every other error passes through unchanged.
func TestUnknownDeployOutcomeNeedsRecord(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	unknown := engine.NewOutcomeUnknownError("deploy deploy request #12: %w", io.ErrUnexpectedEOF)
	refused := errors.New("deploy request #12 is closed")

	recorded := e.unknownDeployOutcomeNeedsRecord(unknown, true, "testdb", 12)
	assert.Same(t, unknown, recorded)
	assert.True(t, engine.IsRetryable(recorded))

	unrecorded := e.unknownDeployOutcomeNeedsRecord(unknown, false, "testdb", 12)
	assert.False(t, engine.IsRetryable(unrecorded), "a deploy recovery cannot find is failed, not paused")
	assert.ErrorIs(t, unrecorded, io.ErrUnexpectedEOF)
	assert.Contains(t, unrecorded.Error(), "deploy request #12 may have started, but the resume state does not name it for recovery")

	assert.Same(t, refused, e.unknownDeployOutcomeNeedsRecord(refused, false, "testdb", 12))
}

// lostDeployResponseClient models PlanetScale accepting a deploy whose response
// never arrives: every deploy call starts the deploy and then fails, and the
// first rereadFailures re-reads after the deploy started fail too. Before the
// deploy starts, the deploy request reads ready.
type lostDeployResponseClient struct {
	psclient.PSClient
	rereadErr      error
	rereadFailures int
	started        bool
	getCalls       int
	deployCalls    int
}

func (c *lostDeployResponseClient) GetDeployRequest(_ context.Context, req *ps.GetDeployRequestRequest) (*ps.DeployRequest, error) {
	c.getCalls++
	if c.started && c.rereadFailures > 0 {
		c.rereadFailures--
		return nil, c.rereadErr
	}
	dr := &ps.DeployRequest{Number: req.Number, DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/11"}
	if c.started {
		dr.DeploymentState = deployState.Queued
	}
	return dr, nil
}

func (c *lostDeployResponseClient) DeployDeployRequest(context.Context, *ps.PerformDeployRequest) (*ps.DeployRequest, error) {
	c.deployCalls++
	c.started = true
	return nil, io.ErrUnexpectedEOF
}

func (c *lostDeployResponseClient) DeployRequestAutoCutover(context.Context, string, string, uint64) (bool, error) {
	return false, nil
}

// A recovered deploy request is deployed, PlanetScale starts the deploy but the
// response is lost, and the re-read that would show the deploy started fails
// too. The resume reports an unknown outcome instead of a failure, so the drive
// pauses the apply. The recovery that follows re-reads the same deploy request
// from the same resume state, finds the deploy queued, and reattaches to it
// without deploying again.
func TestResumeExistingDeployRequest_LostResponseThenFailedRereadRecoversWithoutRedeploying(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	rereadErr := errors.New("connection reset by peer")
	client := &lostDeployResponseClient{rereadErr: rereadErr, rereadFailures: 1}
	meta := &psMetadata{BranchName: "schemabot-testdb-lost", DeployRequestID: 11}

	result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", resumeRequest(t, meta, "singularity:real-context"), meta)

	require.Error(t, err)
	assert.Nil(t, result)
	assert.True(t, engine.IsOutcomeUnknown(err), "the deploy may be running, so its outcome is unknown, not failed")
	assert.True(t, engine.IsRetryable(err))
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.ErrorIs(t, err, rereadErr)
	assert.Equal(t, 1, client.deployCalls)

	result, err = e.resumeExistingDeployRequest(t.Context(), client, "org", resumeRequest(t, meta, "singularity:real-context"), meta)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.True(t, result.Accepted)
	assert.Contains(t, result.Message, "Resumed deploy request #11 (state: queued)")
	assert.Equal(t, 1, client.deployCalls, "recovery reattaches to the deploy that started instead of deploying again")
}

// Every retry of a transient deploy error fails, but an earlier attempt
// reached PlanetScale and started the deploy. The re-read after the retry
// budget runs out tracks the running deploy instead of failing the apply.
func TestDeployDeployRequest_RetriesExhaustedAdoptsStartedDeploy(t *testing.T) {
	shortenKeyspaceRetries(t, time.Millisecond, time.Second)
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	deployedAt := time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)
	client := &deployOutcomeUnknownClient{
		deployErr: &ps.Error{Code: ps.ErrInternal},
		reread:    &ps.DeployRequest{Number: 10, DeploymentState: deployState.InProgress, DeployedAt: &deployedAt},
	}

	dr, err := e.deployDeployRequest(t.Context(), client, "org", "testdb", 10, false, nil)

	require.NoError(t, err)
	require.NotNil(t, dr)
	assert.Equal(t, deployState.InProgress, dr.DeploymentState)
	assert.Equal(t, maxRetries, client.deployCalls)
	assert.Equal(t, 1, client.getCalls)
}

// resumeDeployClient returns a fixed deploy request on Get and records whether a
// deploy was started. The recovered deploy request lets resume tests drive the
// reattach path without a live PlanetScale API or vtgate.
type resumeDeployClient struct {
	psclient.PSClient
	recovered    *ps.DeployRequest
	getErr       error
	getCalls     int
	deployCalls  int
	lastDeploy   *ps.PerformDeployRequest
	deployResult *ps.DeployRequest
	// deployErr, when set, is the answer to every deploy call.
	deployErr   error
	autoCutover bool
	// pendingGets is how many Get calls report the deploy request as still
	// computing its schema diff before the recovered state is served.
	pendingGets int
	// goneAfterPending makes every Get after the pending ones report the
	// deploy request as not found.
	goneAfterPending bool
	closed           []uint64
	deletedBranches  []string
}

func (c *resumeDeployClient) CloseDeployRequest(_ context.Context, req *ps.CloseDeployRequestRequest) (*ps.DeployRequest, error) {
	c.closed = append(c.closed, req.Number)
	dr := *c.recovered
	dr.Number = req.Number
	dr.State = deployRequestClosed
	return &dr, nil
}

func (c *resumeDeployClient) DeleteBranch(_ context.Context, req *ps.DeleteDatabaseBranchRequest) error {
	c.deletedBranches = append(c.deletedBranches, req.Branch)
	return nil
}

func (c *resumeDeployClient) DeployRequestAutoCutover(_ context.Context, _, _ string, _ uint64) (bool, error) {
	return c.autoCutover, nil
}

func (c *resumeDeployClient) GetDeployRequest(_ context.Context, req *ps.GetDeployRequestRequest) (*ps.DeployRequest, error) {
	c.getCalls++
	if c.getErr != nil {
		return nil, c.getErr
	}
	if c.goneAfterPending && c.getCalls > c.pendingGets {
		return nil, &ps.Error{Code: ps.ErrNotFound}
	}
	if c.recovered == nil {
		return &ps.DeployRequest{Number: req.Number, DeploymentState: deployState.Pending}, nil
	}
	dr := *c.recovered
	dr.Number = req.Number
	if c.getCalls <= c.pendingGets {
		dr.DeploymentState = deployState.Pending
	}
	return &dr, nil
}

func (c *resumeDeployClient) DeployDeployRequest(_ context.Context, req *ps.PerformDeployRequest) (*ps.DeployRequest, error) {
	c.deployCalls++
	c.lastDeploy = req
	if c.deployErr != nil {
		return nil, c.deployErr
	}
	if c.deployResult != nil {
		return c.deployResult, nil
	}
	dr := *c.recovered
	dr.Number = req.Number
	dr.DeploymentState = deployState.InProgress
	return &dr, nil
}

func resumeRequest(t *testing.T, meta *psMetadata, migrationContext string) *engine.ApplyRequest {
	t.Helper()
	encoded, err := encodePSMetadata(meta)
	require.NoError(t, err)
	return &engine.ApplyRequest{
		Database: "testdb",
		Credentials: &engine.Credentials{
			Metadata: map[string]string{
				"organization": "org",
				"main_branch":  "main",
			},
		},
		ResumeState: &engine.ResumeState{
			MigrationContext: migrationContext,
			Metadata:         encoded,
		},
	}
}

// captureStateChanges installs an OnStateChange callback on req that records every
// persisted ResumeState, so resume tests can assert the engine durably persists a
// rediscovered Vitess context rather than only returning it in the ApplyResult.
func captureStateChanges(req *engine.ApplyRequest) *[]*engine.ResumeState {
	var persisted []*engine.ResumeState
	req.OnStateChange = func(state *engine.ResumeState) error {
		persisted = append(persisted, state)
		return nil
	}
	return &persisted
}

// deployRequestNeedsResumeDeploy gates the resume path that starts a deploy the
// crashed driver never began. It must fire only for a non-deferred deploy
// request that finished validation ("ready") and was never deployed.
func TestDeployRequestNeedsResumeDeploy(t *testing.T) {
	deployedAt := time.Now()
	cases := []struct {
		name        string
		dr          *ps.DeployRequest
		meta        *psMetadata
		deferDeploy bool
		want        bool
	}{
		{
			name: "ready non-deferred not deployed needs deploy",
			dr:   &ps.DeployRequest{DeploymentState: deployState.Ready},
			meta: &psMetadata{},
			want: true,
		},
		{
			name: "ready but deferred is left for operator-triggered deploy",
			dr:   &ps.DeployRequest{DeploymentState: deployState.Ready},
			meta: &psMetadata{DeferredDeploy: true},
			want: false,
		},
		{
			// The metadata flag is persisted after the deploy request is created,
			// so a crash inside that window recovers a deferred apply whose stored
			// metadata does not say so yet. The operator's request is what decides.
			name:        "ready and deferred by request before the flag was stored",
			dr:          &ps.DeployRequest{DeploymentState: deployState.Ready},
			meta:        &psMetadata{},
			deferDeploy: true,
			want:        false,
		},
		{
			name: "ready but already deployed is in flight",
			dr:   &ps.DeployRequest{DeploymentState: deployState.Ready, DeployedAt: &deployedAt},
			meta: &psMetadata{},
			want: false,
		},
		{
			name: "in progress is already running",
			dr:   &ps.DeployRequest{DeploymentState: deployState.InProgress},
			meta: &psMetadata{},
			want: false,
		},
		{
			name: "pending validation is not ready yet",
			dr:   &ps.DeployRequest{DeploymentState: deployState.Pending},
			meta: &psMetadata{},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, deployRequestNeedsResumeDeploy(tc.dr, tc.meta, tc.deferDeploy))
		})
	}
}

// deployRequestAwaitsDeferredDeployRecord gates the resume path that records a
// deferral the stopped driver never wrote. It must fire only for a deferred
// request that is ready, undeployed, and not yet recorded as deferred: a request
// already deployed out of band but still reporting ready must not be recorded
// as waiting for a deploy that has already happened.
func TestDeployRequestAwaitsDeferredDeployRecord(t *testing.T) {
	deployedAt := time.Now()
	cases := []struct {
		name        string
		dr          *ps.DeployRequest
		meta        *psMetadata
		deferDeploy bool
		want        bool
	}{
		{
			name:        "ready, deferred by request, not yet recorded",
			dr:          &ps.DeployRequest{DeploymentState: deployState.Ready},
			meta:        &psMetadata{},
			deferDeploy: true,
			want:        true,
		},
		{
			name:        "deferral already recorded",
			dr:          &ps.DeployRequest{DeploymentState: deployState.Ready},
			meta:        &psMetadata{DeferredDeploy: true},
			deferDeploy: true,
			want:        false,
		},
		{
			name: "not deferred by request",
			dr:   &ps.DeployRequest{DeploymentState: deployState.Ready},
			meta: &psMetadata{},
			want: false,
		},
		{
			name:        "already deployed but still reporting ready",
			dr:          &ps.DeployRequest{DeploymentState: deployState.Ready, DeployedAt: &deployedAt},
			meta:        &psMetadata{},
			deferDeploy: true,
			want:        false,
		},
		{
			name:        "in progress is already running",
			dr:          &ps.DeployRequest{DeploymentState: deployState.InProgress},
			meta:        &psMetadata{},
			deferDeploy: true,
			want:        false,
		},
		{
			name:        "no changes has nothing to hold for the operator",
			dr:          &ps.DeployRequest{DeploymentState: deployState.NoChanges},
			meta:        &psMetadata{},
			deferDeploy: true,
			want:        false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, deployRequestAwaitsDeferredDeployRecord(tc.dr, tc.meta, tc.deferDeploy))
		})
	}
}

// A driver that crashed between creating a non-deferred deploy request and
// starting it leaves the request stuck in "ready", which Progress reports as
// pending forever. Resuming must start the deploy so the schema change actually
// runs. The instant decision is taken from the recovered request's own
// eligibility, as the fresh path would have taken it: the record the stopped
// driver wrote carries no decision, and a stored flag is not what decides.
func TestResumeExistingDeployRequest_DeploysReadyNeverStarted(t *testing.T) {
	tests := []struct {
		name        string
		recovered   *ps.DeployRequest
		meta        *psMetadata
		wantInstant bool
	}{
		{
			name: "an eligible safe change deploys instant without a stored decision",
			recovered: &ps.DeployRequest{
				DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/42",
				Deployment: &ps.Deployment{InstantDDLEligible: true},
			},
			meta:        &psMetadata{BranchName: "schemabot-testdb-abc", DeployRequestID: 42},
			wantInstant: true,
		},
		{
			name:        "a stored instant flag does not make an ineligible request instant",
			recovered:   &ps.DeployRequest{DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/42"},
			meta:        &psMetadata{BranchName: "schemabot-testdb-abc", DeployRequestID: 42, IsInstant: true},
			wantInstant: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &resumeDeployClient{recovered: tt.recovered}
			req := resumeRequest(t, tt.meta, "apply-1a2b3c4d5e6f7890")

			result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, tt.meta)

			require.NoError(t, err)
			require.NotNil(t, result)
			assert.True(t, result.Accepted)
			assert.Equal(t, 1, client.deployCalls)
			require.NotNil(t, client.lastDeploy)
			assert.Equal(t, uint64(42), client.lastDeploy.Number)
			assert.Equal(t, "testdb", client.lastDeploy.Database)
			assert.Equal(t, tt.wantInstant, client.lastDeploy.InstantDDL)
			assert.Contains(t, result.Message, "Resumed and deployed request #42")

			require.NotNil(t, result.ResumeState)
			stored, err := decodePSMetadata(result.ResumeState.Metadata)
			require.NoError(t, err)
			assert.Equal(t, tt.wantInstant, stored.IsInstant, "stored state carries the decision that was deployed")
		})
	}
}

// A retryable failure reattaching to the stored deploy request is marked
// engine.ErrReattachFailed, so the caller knows the deploy request is still the
// one a later resume reattaches to and pauses the apply. A deploy request that
// cannot be found is a permanent failure, returned unmarked: the resume never
// starts afresh, and the caller fails the apply on it.
func TestResumeExistingDeployRequest_MarksRetryableReattachFailures(t *testing.T) {
	rateLimited := errors.New("rate limited")
	tests := []struct {
		name         string
		getErr       error
		wantReattach bool
	}{
		{name: "transient lookup error reattaching", getErr: rateLimited, wantReattach: true},
		{name: "deploy request not found", getErr: &ps.Error{Code: ps.ErrNotFound}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.DiscardHandler))
			client := &resumeDeployClient{getErr: tt.getErr}
			meta := &psMetadata{BranchName: "schemabot-testdb-xyz", DeployRequestID: 7}

			_, err := e.resumeExistingDeployRequest(t.Context(), client, "org", resumeRequest(t, meta, ""), meta)

			require.Error(t, err)
			assert.Equal(t, tt.wantReattach, errors.Is(err, engine.ErrReattachFailed))
			assert.Equal(t, tt.wantReattach, engine.IsRetryable(err), "only a retryable failure is marked; a permanent one fails the apply")
			assert.ErrorIs(t, err, tt.getErr, "the error still carries its cause")
		})
	}
}

// A deploy request that is already in flight when the driver resumes must not be
// re-deployed; resume simply reattaches and preserves the stored progress state.
func TestResumeExistingDeployRequest_InFlightIsNotRedeployed(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &resumeDeployClient{
		recovered: &ps.DeployRequest{DeploymentState: deployState.InProgress, HtmlURL: "https://app/dr/7"},
	}

	meta := &psMetadata{BranchName: "schemabot-testdb-xyz", DeployRequestID: 7}
	req := resumeRequest(t, meta, "singularity:real-context")
	persisted := captureStateChanges(req)

	result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.True(t, result.Accepted)
	assert.Equal(t, 0, client.deployCalls)
	require.NotNil(t, result.ResumeState)
	assert.Equal(t, "singularity:real-context", result.ResumeState.MigrationContext)
	assert.Contains(t, result.Message, "Resumed deploy request #7")
	// A stored real Vitess context is authoritative — resume neither rediscovers
	// nor re-persists it.
	assert.Empty(t, *persisted)
}

// A resume whose re-plan found the target drifted from the reviewed plan asks
// the engine only to reattach (engine.ApplyOptionReattachOnly). A recovered
// deploy request that never deployed, deferred or not, is then refused and
// closed instead of deployed, so a drifted target never gets a schema change
// started on it (RV-1). A request that has started still reattaches, because
// it runs at the provider whatever SchemaBot decides.
func TestResumeExistingDeployRequest_ReattachOnlyNeverStartsADeploy(t *testing.T) {
	deployedAt := time.Now()
	tests := []struct {
		name        string
		recovered   *ps.DeployRequest
		meta        *psMetadata
		wantRefused bool
	}{
		{
			name:        "a ready request that never deployed is refused",
			recovered:   &ps.DeployRequest{DeploymentState: deployState.Ready},
			meta:        &psMetadata{BranchName: "schemabot-testdb-abc", DeployRequestID: 42},
			wantRefused: true,
		},
		{
			name:        "a deferred request that never deployed is refused",
			recovered:   &ps.DeployRequest{DeploymentState: deployState.Ready},
			meta:        &psMetadata{BranchName: "schemabot-testdb-abc", DeployRequestID: 42, DeferredDeploy: true},
			wantRefused: true,
		},
		{
			name:      "a request already deploying reattaches",
			recovered: &ps.DeployRequest{DeploymentState: deployState.InProgress},
			meta:      &psMetadata{BranchName: "schemabot-testdb-abc", DeployRequestID: 42},
		},
		{
			name:      "a deployed request still reporting ready reattaches",
			recovered: &ps.DeployRequest{DeploymentState: deployState.Ready, DeployedAt: &deployedAt},
			meta:      &psMetadata{BranchName: "schemabot-testdb-abc", DeployRequestID: 42},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.DiscardHandler))
			client := &resumeDeployClient{recovered: tt.recovered}
			req := resumeRequest(t, tt.meta, "singularity:real-context")
			req.Options = map[string]string{engine.ApplyOptionReattachOnly: "true"}

			result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, tt.meta)

			assert.Equal(t, 0, client.deployCalls, "a reattach-only resume never starts a deploy")
			if !tt.wantRefused {
				require.NoError(t, err)
				require.NotNil(t, result)
				assert.True(t, result.Accepted)
				assert.Empty(t, client.closed, "a request that started is left running")
				return
			}
			require.Error(t, err)
			assert.False(t, engine.IsRetryable(err), "the refusal fails the apply rather than pausing it")
			assert.Contains(t, err.Error(), "Deploy request #42 was never deployed")
			assert.Equal(t, []uint64{42}, client.closed, "the refused request is closed so nobody deploys it later")
		})
	}
}

// A driver can crash between creating a deploy request and deploying it, and the
// drive that recovers it cannot know how it was created — the setting is fixed at
// creation and the deploy request looks ordinary either way. So a recovered
// request whose cutover the operator deferred is verified before it is deployed,
// exactly as a fresh one is: held, and it deploys; not held, and it is refused
// with the deploy never started.
func TestResumeExistingDeployRequest_VerifiesTheCutoverHoldBeforeDeploying(t *testing.T) {
	tests := []struct {
		name        string
		autoCutover bool
		wantDeploys int
	}{
		{name: "cutover held by the deploy request", autoCutover: false, wantDeploys: 1},
		{name: "cutover owned by the backend", autoCutover: true, wantDeploys: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &resumeDeployClient{
				recovered:   &ps.DeployRequest{DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/31"},
				autoCutover: tt.autoCutover,
			}

			meta := &psMetadata{BranchName: "schemabot-testdb-hold", DeployRequestID: 31}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
			req.Options = map[string]string{"defer_cutover": "true"}

			_, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

			assert.Equal(t, tt.wantDeploys, client.deployCalls)
			if tt.autoCutover {
				require.Error(t, err, "a recovered deploy request that would cut itself over must be refused")
				assert.Contains(t, err.Error(), "auto-cutover")
				return
			}
			require.NoError(t, err)
		})
	}
}

// Instant DDL swaps the schema as the deploy runs, so an instant-eligible deploy
// request recovered on resume must not run instant while the operator holds the
// cutover — that would leave them a gate with the swap already behind it. An
// ordinary resume of the same request deploys instantly.
func TestResumeExistingDeployRequest_DeferredCutoverDeclinesRecoveredInstantDDL(t *testing.T) {
	tests := []struct {
		name        string
		options     map[string]string
		wantInstant bool
	}{
		{name: "cutover deferred declines instant DDL", options: map[string]string{"defer_cutover": "true"}, wantInstant: false},
		{name: "cutover not deferred deploys instant", options: nil, wantInstant: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &resumeDeployClient{
				recovered: &ps.DeployRequest{
					DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/58",
					Deployment: &ps.Deployment{InstantDDLEligible: true},
				},
			}

			meta := &psMetadata{BranchName: "schemabot-testdb-inst", DeployRequestID: 58}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
			req.Options = tt.options

			_, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

			require.NoError(t, err)
			require.Equal(t, 1, client.deployCalls)
			require.NotNil(t, client.lastDeploy)
			assert.Equal(t, tt.wantInstant, client.lastDeploy.InstantDDL)
		})
	}
}

// Instant DDL has no revert window, so an instant-eligible deploy request
// recovered on resume must not run instant when the change destroys data in
// a way that must keep the window — the change would land with no way to
// revert it. The row-copy path keeps the revert window, so instant DDL is
// declined and the deploy still starts. A column drop alone runs instant,
// the way it does on every other engine.
func TestResumeExistingDeployRequest_RevertWindowChangesDeclineRecoveredInstantDDL(t *testing.T) {
	tests := []struct {
		name        string
		changes     []engine.SchemaChange
		wantInstant bool
	}{
		{
			name: "a DROP COLUMN deploys instant",
			changes: []engine.SchemaChange{{
				Namespace:    "orders",
				TableChanges: []engine.TableChange{{DDL: "ALTER TABLE `users` DROP COLUMN `email`"}},
			}},
			wantInstant: true,
		},
		{
			name: "a DROP PRIMARY KEY declines instant DDL",
			changes: []engine.SchemaChange{{
				Namespace:    "orders",
				TableChanges: []engine.TableChange{{DDL: "ALTER TABLE `users` DROP PRIMARY KEY"}},
			}},
			wantInstant: false,
		},
		{
			name: "a DROP TABLE declines instant DDL",
			changes: []engine.SchemaChange{{
				Namespace:    "orders",
				TableChanges: []engine.TableChange{{DDL: "DROP TABLE `users`"}},
			}},
			wantInstant: false,
		},
		{
			name: "a safe additive change deploys instant",
			changes: []engine.SchemaChange{{
				Namespace:    "orders",
				TableChanges: []engine.TableChange{{DDL: "ALTER TABLE `users` ADD COLUMN `phone` VARCHAR(20)"}},
			}},
			wantInstant: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &resumeDeployClient{
				recovered: &ps.DeployRequest{
					DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/61",
					Deployment: &ps.Deployment{InstantDDLEligible: true},
				},
			}

			meta := &psMetadata{BranchName: "schemabot-testdb-drop", DeployRequestID: 61}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
			req.Changes = tt.changes

			_, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

			require.NoError(t, err)
			require.Equal(t, 1, client.deployCalls)
			require.NotNil(t, client.lastDeploy)
			assert.Equal(t, tt.wantInstant, client.lastDeploy.InstantDDL)
		})
	}
}

// A deferred deploy request recovered on resume must wait for the
// operator-triggered deploy rather than being started automatically.
func TestResumeExistingDeployRequest_DeferredIsNotDeployed(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &resumeDeployClient{
		recovered: &ps.DeployRequest{DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/9"},
	}

	meta := &psMetadata{BranchName: "schemabot-testdb-def", DeployRequestID: 9, DeferredDeploy: true}
	req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")

	result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, 0, client.deployCalls)
	assert.Contains(t, result.Message, "Resumed deploy request #9")
}

// A deploy request closed before it was deployed still reads "ready". A
// non-deferred recovery that read only the deployment state would try to deploy
// it, be refused by the backend, and fail the apply with a message about a
// closed deploy request; a deferred one would reattach and wait for a deploy
// that can never come. Both must reattach without deploying, so the next
// Progress poll reports the cancelled outcome; nothing is rediscovered or
// persisted because no schema change ran. A closed request that reports a
// deploy is not treated this way.
func TestResumeExistingDeployRequest_ClosedUndeployedReattachesWithoutDeploying(t *testing.T) {
	tests := []struct {
		name     string
		deferred bool
	}{
		{name: "non-deferred", deferred: false},
		{name: "deferred", deferred: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &resumeDeployClient{
				recovered: &ps.DeployRequest{State: deployRequestClosed, DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/42"},
			}

			meta := &psMetadata{BranchName: "schemabot-testdb-abc", DeployRequestID: 42, DeferredDeploy: tt.deferred}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
			persisted := captureStateChanges(req)

			result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

			require.NoError(t, err)
			require.NotNil(t, result)
			assert.True(t, result.Accepted)
			assert.Equal(t, 0, client.deployCalls, "a closed deploy request must never be deployed")
			assert.Equal(t, "Deploy request #42 was closed before it was deployed", result.Message)
			require.NotNil(t, result.ResumeState)
			assert.Equal(t, "apply-1a2b3c4d5e6f7890", result.ResumeState.MigrationContext)
			decoded, err := decodePSMetadata(result.ResumeState.Metadata)
			require.NoError(t, err)
			assert.Equal(t, uint64(42), decoded.DeployRequestID, "the resume state still addresses the closed deploy request so Progress can report it")
			assert.Equal(t, "https://app/dr/42", decoded.DeployRequestURL)
			assert.Empty(t, *persisted, "no schema change ran, so there is no context to persist")
		})
	}

	t.Run("closed deploy request that reports a deploy is deployed-state, not cancelled", func(t *testing.T) {
		e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
		deployedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		client := &resumeDeployClient{
			recovered: &ps.DeployRequest{State: deployRequestClosed, DeploymentState: deployState.InProgress, DeployedAt: &deployedAt, HtmlURL: "https://app/dr/42"},
		}

		meta := &psMetadata{BranchName: "schemabot-testdb-abc", DeployRequestID: 42}
		req := resumeRequest(t, meta, "singularity:real-context")

		result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

		require.NoError(t, err)
		assert.Equal(t, 0, client.deployCalls)
		assert.Contains(t, result.Message, "Resumed deploy request #42")
	})
}

// A driver that stops after creating a non-deferred deploy request, while
// PlanetScale is still computing its schema diff, recovers the request in
// "pending". Resume waits for the diff to finish and then starts the deploy,
// so the schema change runs instead of sitting in pending forever.
func TestResumeExistingDeployRequest_WaitsOutPendingThenDeploys(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &resumeDeployClient{
		recovered:   &ps.DeployRequest{DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/44"},
		pendingGets: 1,
	}

	meta := &psMetadata{BranchName: "schemabot-testdb-pend", DeployRequestID: 44}
	req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")

	result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, 2, client.getCalls, "resume polls past pending before deciding")
	assert.Equal(t, 1, client.deployCalls)
	require.NotNil(t, client.lastDeploy)
	assert.Equal(t, uint64(44), client.lastDeploy.Number)
	assert.Contains(t, result.Message, "Resumed and deployed request #44")
}

// A driver running a deferred deploy can stop after creating the deploy request
// but before recording the deferral, which is written only once the request is
// ready. Resume records the deferral itself, with the deploy left to the
// operator: progress then reports waiting_for_deploy instead of pending, and the
// operator-triggered deploy is accepted instead of refused. This holds whether
// the recovered request is already ready or still computing its schema diff.
func TestResumeExistingDeployRequest_RecordsDeferralTheStoppedDriverDidNot(t *testing.T) {
	tests := []struct {
		name        string
		pendingGets int
	}{
		{name: "recovered request already ready", pendingGets: 0},
		{name: "recovered request still computing its schema diff", pendingGets: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &resumeDeployClient{
				recovered:   &ps.DeployRequest{DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/52"},
				pendingGets: tt.pendingGets,
			}
			e := NewWithClient(slog.New(slog.NewTextHandler(os.Stdout, nil)),
				func(_, _ string) (psclient.PSClient, error) { return client, nil })

			meta := &psMetadata{BranchName: "schemabot-testdb-defer", DeployRequestID: 52}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
			req.Options = map[string]string{"defer_deploy": "true"}
			persisted := captureStateChanges(req)

			result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, 0, client.deployCalls, "a deferred deploy is left for the operator")
			assert.Contains(t, result.Message, "Deploy request #52 ready — waiting for deploy")

			require.Len(t, *persisted, 1, "the deferral is durably recorded, not only returned")
			stored, err := decodePSMetadata((*persisted)[0].Metadata)
			require.NoError(t, err)
			assert.True(t, stored.DeferredDeploy)
			assert.Equal(t, uint64(52), stored.DeployRequestID)
			assert.Equal(t, "apply-1a2b3c4d5e6f7890", (*persisted)[0].MigrationContext)
			require.NotNil(t, result.ResumeState)
			assert.Equal(t, (*persisted)[0].Metadata, result.ResumeState.Metadata)

			creds := &engine.Credentials{Metadata: map[string]string{
				"organization": "org",
				"token_name":   "token",
				"token_value":  "secret",
			}}
			progress, err := e.Progress(t.Context(), &engine.ProgressRequest{
				Database:    "testdb",
				ResumeState: (*persisted)[0],
				Credentials: creds,
			})
			require.NoError(t, err)
			assert.Equal(t, engine.StateWaitingForDeploy, progress.State)

			started, err := e.Start(t.Context(), &engine.ControlRequest{
				Database:    "testdb",
				ResumeState: (*persisted)[0],
				Credentials: creds,
			})
			require.NoError(t, err)
			assert.True(t, started.Accepted)
			assert.Equal(t, 1, client.deployCalls)
			require.NotNil(t, client.lastDeploy)
			assert.Equal(t, uint64(52), client.lastDeploy.Number)
		})
	}
}

func TestResumeExistingDeployRequest_RecordsInstantDecisionForDeferredStart(t *testing.T) {
	tests := []struct {
		name        string
		options     map[string]string
		changes     []engine.SchemaChange
		wantInstant bool
	}{
		{
			name:        "instant-eligible safe change",
			options:     map[string]string{"defer_deploy": "true"},
			wantInstant: true,
		},
		{
			name:    "column drop",
			options: map[string]string{"defer_deploy": "true"},
			changes: []engine.SchemaChange{{
				Namespace:    "orders",
				TableChanges: []engine.TableChange{{DDL: "ALTER TABLE `users` DROP COLUMN `email`"}},
			}},
			wantInstant: true,
		},
		{
			name:    "change that must keep a revert window",
			options: map[string]string{"defer_deploy": "true"},
			changes: []engine.SchemaChange{{
				Namespace:    "orders",
				TableChanges: []engine.TableChange{{DDL: "ALTER TABLE `events` DROP PARTITION p2020"}},
			}},
			wantInstant: false,
		},
		{
			name:        "deferred cutover",
			options:     map[string]string{"defer_deploy": "true", "defer_cutover": "true"},
			wantInstant: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &resumeDeployClient{
				recovered: &ps.DeployRequest{
					DeploymentState: deployState.Ready,
					HtmlURL:         "https://app/dr/53",
					Deployment:      &ps.Deployment{InstantDDLEligible: true},
				},
			}
			e := NewWithClient(slog.New(slog.NewTextHandler(os.Stdout, nil)),
				func(_, _ string) (psclient.PSClient, error) { return client, nil })
			meta := &psMetadata{BranchName: "schemabot-testdb-instant", DeployRequestID: 53}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
			req.Options = tt.options
			req.Changes = tt.changes
			persisted := captureStateChanges(req)

			_, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)
			require.NoError(t, err)
			require.Len(t, *persisted, 1)
			stored, err := decodePSMetadata((*persisted)[0].Metadata)
			require.NoError(t, err)
			assert.Equal(t, tt.wantInstant, stored.IsInstant)

			started, err := e.Start(t.Context(), &engine.ControlRequest{
				Database:    "testdb",
				ResumeState: (*persisted)[0],
				Credentials: &engine.Credentials{Metadata: map[string]string{
					"organization": "org", "token_name": "token", "token_value": "secret",
				}},
			})
			require.NoError(t, err)
			assert.True(t, started.Accepted)
			require.NotNil(t, client.lastDeploy)
			assert.Equal(t, tt.wantInstant, client.lastDeploy.InstantDDL)
		})
	}
}

// A recovered deferred deploy whose cutover the operator also deferred is only
// recorded as waiting_for_deploy when the deploy request holds the cutover:
// Start trusts the stored record and does not re-verify it, so this resume-time
// check is the only thing standing between the operator's start and a request
// that would swap the schema on its own. A request holding auto-cutover on is
// refused, with nothing recorded and nothing deployed.
func TestResumeExistingDeployRequest_RecoveredDeferralVerifiesTheCutoverHold(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &resumeDeployClient{
		recovered:   &ps.DeployRequest{DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/54"},
		autoCutover: true,
	}
	meta := &psMetadata{BranchName: "schemabot-testdb-hold", DeployRequestID: 54}
	req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
	req.Options = map[string]string{"defer_deploy": "true", "defer_cutover": "true"}
	persisted := captureStateChanges(req)

	_, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "auto-cutover")
	assert.Empty(t, *persisted, "a deferral is never recorded for a request that would cut itself over")
	assert.Equal(t, 0, client.deployCalls)
}

// A recovered deploy request whose diff settles to no changes has nothing to
// deploy, defer, or reattach to. Resume returns the same converged, accepted
// result as the fresh and branch-resume paths rather than reattaching and
// hunting for a Vitess context the change never created.
func TestResumeExistingDeployRequest_NoChangesIsConverged(t *testing.T) {
	tests := []struct {
		name    string
		options map[string]string
	}{
		{name: "non-deferred", options: nil},
		{name: "deferred", options: map[string]string{"defer_deploy": "true"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &resumeDeployClient{
				recovered:   &ps.DeployRequest{DeploymentState: deployState.NoChanges, HtmlURL: "https://app/dr/55"},
				pendingGets: 1,
			}
			meta := &psMetadata{BranchName: "schemabot-testdb-same", DeployRequestID: 55}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
			req.Options = tt.options
			persisted := captureStateChanges(req)

			result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

			require.NoError(t, err)
			require.NotNil(t, result)
			assert.True(t, result.Accepted)
			assert.Equal(t, "no changes detected on resume", result.Message)
			assert.Equal(t, 0, client.deployCalls)
			assert.Empty(t, *persisted, "nothing to record for a change that never ran")

			require.NotNil(t, result.ResumeState, "the resumed drive needs a resume state to settle the apply")
			assert.Equal(t, "apply-1a2b3c4d5e6f7890", result.ResumeState.MigrationContext)
			stored, err := decodePSMetadata(result.ResumeState.Metadata)
			require.NoError(t, err)
			assert.Equal(t, uint64(55), stored.DeployRequestID)
			assert.Equal(t, engine.StateCompleted, noChangesProgressState(t, result.ResumeState),
				"the resumed drive's next progress poll settles the converged apply as completed")
		})
	}
}

// engineRefusingFreshApply returns an engine whose client factory records that it
// was asked for a client and then refuses, and gives req the token credentials a
// fresh Apply needs to reach that factory. resumeExistingDeployRequest is handed
// its client directly, so a factory call can only come from a fresh Apply, the
// path that would create a second branch and deploy request.
func engineRefusingFreshApply(req *engine.ApplyRequest) (*Engine, *bool) {
	req.Credentials.Metadata["token_name"] = "test-token"
	req.Credentials.Metadata["token_value"] = "test-secret"
	freshApplyCalled := false
	e := NewWithClient(slog.New(slog.NewTextHandler(os.Stdout, nil)),
		func(_, _ string) (psclient.PSClient, error) {
			freshApplyCalled = true
			return nil, errors.New("fresh apply must not run")
		})
	return e, &freshApplyCalled
}

// A recovered deploy request that failed is the apply's failure. The resume
// reports it the way the fresh path reports a failed deploy request — the
// failure reason in the error and in the apply's events — and never starts the
// schema change again, which would reuse the failed request's branch.
func TestResumeExistingDeployRequest_FailedDeployRequestFailsTheApply(t *testing.T) {
	tests := []struct {
		name    string
		state   string
		wantMsg string
	}{
		{
			name:    "error",
			state:   deployState.Error,
			wantMsg: "deploy request #5 failed during preparation (state: error)\n  [duplicate_column] column: Duplicate column name 'email' (keyspace: commerce, table: users)",
		},
		{
			name:    "complete_error",
			state:   deployState.CompleteError,
			wantMsg: "deploy request #5 failed while deploying (state: complete_error)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &resumeDeployClient{
				recovered: &ps.DeployRequest{
					DeploymentState: tt.state,
					Deployment: &ps.Deployment{LintErrors: []*ps.DeploymentLintError{{
						LintError: "duplicate_column", SubjectType: "column",
						ErrorDescription: "Duplicate column name 'email'", Keyspace: "commerce", Table: "users",
					}}},
				},
			}
			meta := &psMetadata{BranchName: "schemabot-testdb-err", DeployRequestID: 5}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
			e, freshApplyCalled := engineRefusingFreshApply(req)
			var events []engine.ApplyEvent
			req.OnEvent = func(ev engine.ApplyEvent) { events = append(events, ev) }

			result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

			require.Error(t, err)
			assert.Nil(t, result)
			assert.Equal(t, tt.wantMsg, err.Error())
			assert.False(t, engine.IsRetryable(err), "the deploy request will not leave its failed state")
			assert.False(t, *freshApplyCalled, "no second branch or deploy request is created")
			assert.Equal(t, 0, client.deployCalls)
			require.Len(t, events, 1)
			assert.Equal(t, tt.wantMsg, events[0].Message)
			assert.Equal(t, "5", events[0].Metadata["deploy_request_id"])
			require.NotNil(t, req.ResumeState, "the recovered deploy request stays the apply's record")
			assert.Equal(t, "apply-1a2b3c4d5e6f7890", req.ResumeState.MigrationContext)
			if tt.state == deployState.Error {
				assert.Equal(t, []uint64{5}, client.closed, "a refused deploy request that never deployed is closed, as the fresh path closes its own")
				assert.Equal(t, []string{"schemabot-testdb-err"}, client.deletedBranches, "the branch SchemaBot created for it is reclaimed")
			} else {
				assert.Empty(t, client.closed, "a deploy request that deployed is left as evidence of the change that ran")
				assert.Empty(t, client.deletedBranches)
			}
		})
	}
}

// A recovered deploy request that reads pending and then is reported not
// found while the resume waits for its diff fails the apply the same way a
// not-found on the first read does: the outcome cannot depend on which read
// first missed it.
func TestResumeExistingDeployRequest_NotFoundWhileWaitingIsPermanent(t *testing.T) {
	client := &resumeDeployClient{pendingGets: 1, goneAfterPending: true}
	meta := &psMetadata{BranchName: "schemabot-testdb-gone", DeployRequestID: 13}
	req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
	e, freshApplyCalled := engineRefusingFreshApply(req)

	_, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.Error(t, err)
	assert.False(t, engine.IsRetryable(err), "a deploy request that vanished while pending fails the apply, as at the first read")
	assert.NotErrorIs(t, err, engine.ErrReattachFailed)
	assert.Contains(t, err.Error(), "Deploy request #13 was not found on resume (")
	assert.False(t, *freshApplyCalled)
	assert.Equal(t, 0, client.deployCalls)
}

// A transient error fetching the recovered deploy request must NOT be treated as
// "the deploy request was cleaned up." Starting fresh here would create a new
// branch and a second deploy request while the original is still actively
// deploying. Resume must propagate the transient error so it retries against the
// same deploy request instead of forking a duplicate schema change.
func TestResumeExistingDeployRequest_TransientGetErrorDoesNotFork(t *testing.T) {
	transientErr := &ps.Error{Code: ps.ErrInternal}
	client := &resumeDeployClient{getErr: transientErr}

	meta := &psMetadata{BranchName: "schemabot-testdb-xyz", DeployRequestID: 7}
	req := resumeRequest(t, meta, "singularity:in-flight")
	e, freshApplyCalled := engineRefusingFreshApply(req)

	_, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.Error(t, err)
	assert.ErrorIs(t, err, transientErr)
	assert.Contains(t, err.Error(), "get deploy request #7 on resume")
	// No fresh apply, no second deploy: the original deploy request is untouched.
	assert.False(t, *freshApplyCalled)
	assert.True(t, engine.IsRetryable(err), "a transient read error leaves the resume free to retry the same deploy request")
	assert.Equal(t, 0, client.deployCalls)
	assert.Equal(t, 1, client.getCalls)
	// ResumeState is preserved so the next resume retries the same deploy request.
	require.NotNil(t, req.ResumeState)
	assert.Equal(t, "singularity:in-flight", req.ResumeState.MigrationContext)
}

// A recorded deploy request the provider reports as not found cannot be shown
// to have stopped, so the resume fails the apply permanently instead of starting
// a second schema change beside one that may still be deploying. The error names
// the deploy request and tells the operator what to check.
func TestResumeExistingDeployRequest_NotFoundFailsWithoutStartingFresh(t *testing.T) {
	notFound := &ps.Error{Code: ps.ErrNotFound}
	client := &resumeDeployClient{getErr: notFound}

	meta := &psMetadata{BranchName: "schemabot-testdb-gone", DeployRequestID: 13}
	req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
	e, freshApplyCalled := engineRefusingFreshApply(req)

	result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.Error(t, err)
	assert.Nil(t, result)
	assert.ErrorIs(t, err, notFound)
	assert.False(t, engine.IsRetryable(err), "a retry of this drive cannot learn where the change stands")
	assert.Contains(t, err.Error(), "Deploy request #13 was not found on resume (")
	assert.Contains(t, err.Error(), "). Check that the credentials can read it, then plan and apply again")
	assert.False(t, *freshApplyCalled, "no second branch or deploy request is created")
	assert.Equal(t, 0, client.deployCalls)
	assert.Equal(t, 1, client.getCalls)
	require.NotNil(t, req.ResumeState, "the recorded deploy request stays the apply's record")
	assert.Equal(t, "apply-1a2b3c4d5e6f7890", req.ResumeState.MigrationContext)
}

// When no vtgate DSN is configured, resume cannot rediscover a Vitess context;
// it must preserve the stored identifier as-is rather than blanking it, so the
// apply record keeps whatever progress handle it already had.
func TestResolveResumeSchemaChangeContext_PreservesStoredWithoutDSN(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &resumeDeployClient{recovered: &ps.DeployRequest{}}

	req := &engine.ApplyRequest{
		Database:    "testdb",
		Credentials: &engine.Credentials{Metadata: map[string]string{"organization": "org", "main_branch": "main"}},
		ResumeState: &engine.ResumeState{MigrationContext: "apply-1a2b3c4d5e6f7890"},
	}

	got := e.resolveResumeSchemaChangeContext(t.Context(), client, req, map[string]MigrationContextTimestamps{}, time.Time{})

	assert.Equal(t, "apply-1a2b3c4d5e6f7890", got)
}

// A real Vitess context carries the "<system>:<uuid>" form that appears in SHOW
// VITESS_MIGRATIONS, while the tern-assigned apply identifier ("apply-<hex>")
// does not. Only the former drives per-shard progress, so the two must be
// distinguishable by the colon separator.
func TestIsRealVitessContext(t *testing.T) {
	cases := []struct {
		name             string
		migrationContext string
		want             bool
	}{
		{name: "singularity context is real", migrationContext: "singularity:17694ee9-aaaa-bbbb", want: true},
		{name: "revert context is real", migrationContext: "revert:singularity:17694ee9", want: true},
		{name: "tern apply identifier is not real", migrationContext: "apply-1a2b3c4d5e6f7890", want: false},
		{name: "tern task identifier is not real", migrationContext: "task-1a2b3c4d5e6f7890", want: false},
		{name: "empty is not real", migrationContext: "", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isRealVitessContext(tc.migrationContext))
		})
	}
}

// persistResumeSchemaChangeContext must durably record only a real Vitess context.
// Persisting the tern apply identifier or an empty value would carry no per-shard
// progress and could clobber a previously persisted real context.
func TestPersistResumeSchemaChangeContext(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))

	t.Run("persists real context", func(t *testing.T) {
		req := resumeRequest(t, &psMetadata{}, "")
		persisted := captureStateChanges(req)

		e.persistResumeSchemaChangeContext(req, "singularity:real-context", "encoded-meta")

		require.Len(t, *persisted, 1)
		assert.Equal(t, "singularity:real-context", (*persisted)[0].MigrationContext)
		assert.Equal(t, "encoded-meta", (*persisted)[0].Metadata)
	})

	t.Run("skips apply identifier", func(t *testing.T) {
		req := resumeRequest(t, &psMetadata{}, "")
		persisted := captureStateChanges(req)

		e.persistResumeSchemaChangeContext(req, "apply-1a2b3c4d5e6f7890", "encoded-meta")

		assert.Empty(t, *persisted)
	})

	t.Run("skips empty context", func(t *testing.T) {
		req := resumeRequest(t, &psMetadata{}, "")
		persisted := captureStateChanges(req)

		e.persistResumeSchemaChangeContext(req, "", "encoded-meta")

		assert.Empty(t, *persisted)
	})

	t.Run("no-op when callback is nil", func(t *testing.T) {
		req := resumeRequest(t, &psMetadata{}, "")
		req.OnStateChange = nil

		assert.NotPanics(t, func() {
			e.persistResumeSchemaChangeContext(req, "singularity:real-context", "encoded-meta")
		})
	})
}

// When the resume deploy path resolves a real Vitess context, it must persist
// that context via OnStateChange before returning. Otherwise a crash after the
// deploy starts but before the apply returns would leave storage holding the
// tern apply identifier, with no per-shard Vitess progress for the rest of the
// apply. The stored value here is already a real context, so resolution returns
// it deterministically without a live vtgate, and the persist must fire.
func TestResumeExistingDeployRequest_PersistsRealContextOnDeploy(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &resumeDeployClient{
		recovered: &ps.DeployRequest{DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/42"},
	}

	meta := &psMetadata{BranchName: "schemabot-testdb-abc", DeployRequestID: 42}
	req := resumeRequest(t, meta, "singularity:real-context")
	persisted := captureStateChanges(req)

	result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, 1, client.deployCalls)
	assert.Equal(t, "singularity:real-context", result.ResumeState.MigrationContext)

	require.Len(t, *persisted, 1)
	assert.Equal(t, "singularity:real-context", (*persisted)[0].MigrationContext)
	assert.NotEmpty(t, (*persisted)[0].Metadata)
}

// On the reattach-only path (deploy already in flight from a prior process), a
// stored value that is still the tern apply identifier means an earlier crash
// lost the discovered Vitess context. Resume must attempt rediscovery so
// per-shard progress can recover. Without a vtgate DSN discovery turns up
// nothing, so the stored identifier is preserved and nothing is persisted —
// proving the rediscovery branch is gated on the value being a non-real context
// without clobbering it.
func TestResumeExistingDeployRequest_ReattachRediscoversWhenApplyIdentifier(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &resumeDeployClient{
		recovered: &ps.DeployRequest{DeploymentState: deployState.InProgress, HtmlURL: "https://app/dr/7"},
	}

	meta := &psMetadata{BranchName: "schemabot-testdb-xyz", DeployRequestID: 7}
	req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
	persisted := captureStateChanges(req)

	result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, 0, client.deployCalls)
	require.NotNil(t, result.ResumeState)
	assert.Equal(t, "apply-1a2b3c4d5e6f7890", result.ResumeState.MigrationContext)
	// Discovery found no real context (no DSN), so the apply identifier is kept
	// rather than persisted.
	assert.Empty(t, *persisted)
}

// declineEventMessages filters the operator-facing events down to the row-copy
// decline announcements, so tests can assert the decline reached the apply's
// timeline and not only the engine log.
func declineEventMessages(events []engine.ApplyEvent) []string {
	var msgs []string
	for _, event := range events {
		if strings.Contains(event.Message, "Deploying with a row copy rather than instant DDL") {
			msgs = append(msgs, event.Message)
		}
	}
	return msgs
}

func instantColumnDropMessages(events []engine.ApplyEvent) []string {
	var msgs []string
	for _, event := range events {
		if strings.Contains(event.Message, "as instant DDL. The drop takes effect at once") {
			msgs = append(msgs, event.Message)
		}
	}
	return msgs
}

// branchResumeClient serves the branch-resume path — a driver that crashed
// after creating the branch but before the deploy request existed — without a
// live PlanetScale API. The branch is ready, its schema already matches the
// desired files (no remaining DDL to run), and the deploy request this resume
// creates is instant-DDL eligible so the instant decision is actually reached.
// Listing deploy requests returns listed and records the request; listing
// keyspaces returns keyspaces. Reading a deploy request's auto-cutover setting
// answers autoCutover, or fails with autoCutoverErr, and is counted.
type branchResumeClient struct {
	psclient.PSClient
	deployCalls      int
	lastDeploy       *ps.PerformDeployRequest
	lastCreate       *ps.CreateDeployRequestRequest
	listed           []*ps.DeployRequest
	lastList         *ps.ListDeployRequestsRequest
	keyspaces        []string
	autoCutover      bool
	autoCutoverErr   error
	autoCutoverReads int
}

func (c *branchResumeClient) DeployRequestAutoCutover(context.Context, string, string, uint64) (bool, error) {
	c.autoCutoverReads++
	return c.autoCutover, c.autoCutoverErr
}

func (c *branchResumeClient) GetBranch(_ context.Context, req *ps.GetDatabaseBranchRequest) (*ps.DatabaseBranch, error) {
	return &ps.DatabaseBranch{Name: req.Branch, Ready: true}, nil
}

func (c *branchResumeClient) CreateBranchPassword(context.Context, *ps.DatabaseBranchPasswordRequest) (*ps.DatabaseBranchPassword, error) {
	return &ps.DatabaseBranchPassword{}, nil
}

func (c *branchResumeClient) ListDeployRequests(_ context.Context, req *ps.ListDeployRequestsRequest) ([]*ps.DeployRequest, error) {
	c.lastList = req
	return c.listed, nil
}

// ListKeyspaces returns the keyspaces of the main branch, which the context
// baseline is captured across.
func (c *branchResumeClient) ListKeyspaces(context.Context, *ps.ListKeyspacesRequest) ([]*ps.Keyspace, error) {
	keyspaces := make([]*ps.Keyspace, len(c.keyspaces))
	for i, name := range c.keyspaces {
		keyspaces[i] = &ps.Keyspace{Name: name}
	}
	return keyspaces, nil
}

// GetDeployRequest reads back a listed deploy request, as a reattach to an
// adopted one does.
func (c *branchResumeClient) GetDeployRequest(_ context.Context, req *ps.GetDeployRequestRequest) (*ps.DeployRequest, error) {
	for _, dr := range c.listed {
		if dr.Number == req.Number {
			read := *dr
			return &read, nil
		}
	}
	return nil, &ps.Error{Code: ps.ErrNotFound}
}

func (c *branchResumeClient) CreateDeployRequest(_ context.Context, req *ps.CreateDeployRequestRequest) (*ps.DeployRequest, error) {
	c.lastCreate = req
	return &ps.DeployRequest{
		Number:          77,
		HtmlURL:         "https://app/dr/77",
		DeploymentState: deployState.Ready,
		Deployment:      &ps.Deployment{InstantDDLEligible: true},
	}, nil
}

func (c *branchResumeClient) DeployDeployRequest(_ context.Context, req *ps.PerformDeployRequest) (*ps.DeployRequest, error) {
	c.deployCalls++
	c.lastDeploy = req
	return &ps.DeployRequest{Number: req.Number, DeploymentState: deployState.InProgress}, nil
}

// A resume that recovers a branch whose deploy request was never created takes
// the instant DDL decision fresh, exactly as a fresh apply does, and announces
// it on the apply's timeline, not only in the engine log. A change that must
// keep a revert window deploys with a row copy and says why. A column drop
// runs as instant DDL and says that it has no revert window. An additive
// change keeps instant DDL and announces nothing.
func TestResumeApply_BranchResumeDecidesInstantDDLAndAnnouncesIt(t *testing.T) {
	tests := []struct {
		name            string
		ddl             string
		wantInstant     bool
		wantDecline     string
		wantColumnDrops string
	}{
		{
			name:        "a change that must keep a revert window declines instant DDL and announces the row copy",
			ddl:         "ALTER TABLE `users` DROP PRIMARY KEY",
			wantInstant: false,
			wantDecline: "DROP PRIMARY KEY",
		},
		{
			name:            "a column drop keeps instant DDL and announces it has no revert window",
			ddl:             "ALTER TABLE `users` DROP COLUMN `email`",
			wantInstant:     true,
			wantColumnDrops: "Dropping columns from `orders.users` as instant DDL. The drop takes effect at once and has no revert window.",
		},
		{
			name:        "an additive change keeps instant DDL",
			ddl:         "ALTER TABLE `users` ADD COLUMN `phone` VARCHAR(20)",
			wantInstant: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &branchResumeClient{}

			meta := &psMetadata{BranchName: "schemabot-testdb-crash"}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
			req.Changes = []engine.SchemaChange{{
				Namespace:    "orders",
				TableChanges: []engine.TableChange{{DDL: tt.ddl}},
			}}
			var events []engine.ApplyEvent
			req.OnEvent = func(event engine.ApplyEvent) { events = append(events, event) }

			result, err := e.resumeApply(t.Context(), client, "org", req)

			require.NoError(t, err)
			require.NotNil(t, result)
			assert.True(t, result.Accepted)
			require.Equal(t, 1, client.deployCalls)
			require.NotNil(t, client.lastDeploy)
			assert.Equal(t, tt.wantInstant, client.lastDeploy.InstantDDL)

			// The decision that deployed is the decision that was persisted.
			require.NotNil(t, result.ResumeState)
			stored, decodeErr := decodePSMetadata(result.ResumeState.Metadata)
			require.NoError(t, decodeErr)
			assert.Equal(t, tt.wantInstant, stored.IsInstant)

			declines := declineEventMessages(events)
			if tt.wantDecline == "" {
				assert.Empty(t, declines)
			} else {
				require.Len(t, declines, 1)
				assert.Contains(t, declines[0], tt.wantDecline)
				assert.Contains(t, declines[0], "revert window")
			}

			columnDrops := instantColumnDropMessages(events)
			if tt.wantColumnDrops == "" {
				assert.Empty(t, columnDrops)
			} else {
				assert.Equal(t, []string{tt.wantColumnDrops}, columnDrops)
			}
		})
	}
}

// A resume that creates the deploy request a crashed drive never created hands
// the branch to that deploy request for deletion only when SchemaBot created
// the branch. An apply run against an operator-supplied branch keeps that
// branch after the deploy, exactly as a fresh drive would; a branch SchemaBot
// generated is still deleted by the deploy request.
func TestResumeApply_BranchResumeDeletesOnlySchemaBotBranch(t *testing.T) {
	tests := []struct {
		name           string
		branch         string
		options        map[string]string
		wantAutoDelete bool
	}{
		{
			name:           "an operator-supplied branch is kept after the deploy",
			branch:         "my-dev-branch",
			options:        map[string]string{"branch": "my-dev-branch"},
			wantAutoDelete: false,
		},
		{
			name:           "a branch SchemaBot generated is deleted by the deploy request",
			branch:         "schemabot-testdb-crash",
			options:        nil,
			wantAutoDelete: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &branchResumeClient{}

			req := resumeRequest(t, &psMetadata{BranchName: tt.branch}, "apply-1a2b3c4d5e6f7890")
			req.Options = tt.options

			result, err := e.resumeApply(t.Context(), client, "org", req)

			require.NoError(t, err)
			require.NotNil(t, result)
			assert.True(t, result.Accepted)
			require.NotNil(t, client.lastCreate)
			assert.Equal(t, tt.branch, client.lastCreate.Branch)
			assert.Equal(t, "main", client.lastCreate.IntoBranch)
			assert.Equal(t, tt.wantAutoDelete, client.lastCreate.AutoDeleteBranch)
		})
	}
}

// A drive that opened the deploy request and ended before any save naming it
// landed leaves stored state that names only the branch. The resume that
// follows finds that deploy request open on the branch and adopts it: it
// records and deploys it instead of opening a second deploy request beside it.
// When the earlier drive had already started its deploy, the adopted deploy
// request is recorded and reattached to, as a recorded one is, and never
// deployed a second time. Only a deploy request that is open, from the resumed
// branch, into the main branch is adopted; with none, the resume creates one
// as it always does.
func TestResumeApply_AdoptsTheOpenDeployRequestOnItsBranch(t *testing.T) {
	shortenEngineWaits(t)
	const branch = "schemabot-testdb-crash"
	const adoptedURL = "https://app/dr/58"
	adoptable := &ps.DeployRequest{Number: 58, Branch: branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.Ready, HtmlURL: adoptedURL}
	fromAnotherBranch := &ps.DeployRequest{Number: 59, Branch: "schemabot-testdb-other", IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.Ready}
	intoAnotherBranch := &ps.DeployRequest{Number: 60, Branch: branch, IntoBranch: "staging", State: deployRequestOpen, DeploymentState: deployState.Ready}
	closed := &ps.DeployRequest{Number: 61, Branch: branch, IntoBranch: "main", State: deployRequestClosed, DeploymentState: deployState.Ready}
	deployedAt := time.Date(2026, 10, 15, 9, 30, 0, 0, time.UTC)
	inProgress := &ps.DeployRequest{Number: 62, Branch: branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.InProgress, HtmlURL: "https://app/dr/62"}
	pendingCutover := &ps.DeployRequest{Number: 63, Branch: branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.PendingCutover, HtmlURL: "https://app/dr/63"}
	readyButDeployed := &ps.DeployRequest{Number: 64, Branch: branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.Ready, DeployedAt: &deployedAt, HtmlURL: "https://app/dr/64"}

	tests := []struct {
		name       string
		listed     []*ps.DeployRequest
		wantCreate bool
		wantNumber uint64
		wantURL    string
		// wantReattach is set when the adopted deploy request's deploy has
		// started, so the resume reattaches to it rather than deploying it.
		wantReattach bool
	}{
		{name: "the one open deploy request on the branch is adopted",
			listed: []*ps.DeployRequest{adoptable}, wantNumber: 58, wantURL: adoptedURL},
		{name: "deploy requests from another branch, into another branch, or closed are not adopted",
			listed: []*ps.DeployRequest{fromAnotherBranch, intoAnotherBranch, closed}, wantCreate: true, wantNumber: 77, wantURL: "https://app/dr/77"},
		{name: "a branch with no deploy request gets a new one",
			wantCreate: true, wantNumber: 77, wantURL: "https://app/dr/77"},
		{name: "an adopted deploy request already deploying is reattached, not deployed again",
			listed: []*ps.DeployRequest{inProgress}, wantNumber: 62, wantURL: "https://app/dr/62", wantReattach: true},
		{name: "an adopted deploy request waiting at its cutover is reattached, not deployed again",
			listed: []*ps.DeployRequest{pendingCutover}, wantNumber: 63, wantURL: "https://app/dr/63", wantReattach: true},
		{name: "an adopted deploy request that reads ready but carries a deploy timestamp is reattached, not deployed again",
			listed: []*ps.DeployRequest{readyButDeployed}, wantNumber: 64, wantURL: "https://app/dr/64", wantReattach: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &branchResumeClient{listed: tt.listed}
			req := resumeRequest(t, &psMetadata{BranchName: branch}, "apply-1a2b3c4d5e6f7890")
			var saved []*psMetadata
			req.OnStateChange = func(rs *engine.ResumeState) error {
				meta, err := decodePSMetadata(rs.Metadata)
				require.NoError(t, err)
				saved = append(saved, meta)
				return nil
			}

			result, err := conformanceEngine(client).resumeApply(t.Context(), client, "org", req)

			require.NoError(t, err)
			require.NotNil(t, result)
			assert.True(t, result.Accepted)
			require.NotNil(t, client.lastList)
			assert.Equal(t, ps.ListDeployRequestsRequest{Organization: "org", Database: "testdb", Branch: branch, IntoBranch: "main", State: "open"}, *client.lastList)
			if tt.wantCreate {
				require.NotNil(t, client.lastCreate)
				assert.Equal(t, branch, client.lastCreate.Branch)
			} else {
				assert.Nil(t, client.lastCreate, "no deploy request is created beside the adopted one")
			}
			if tt.wantReattach {
				assert.Zero(t, client.deployCalls, "a deploy request whose deploy started is never deployed again")
				assert.Equal(t, fmt.Sprintf("Resumed deploy request #%d (state: %s)", tt.wantNumber, tt.listed[0].DeploymentState), result.Message)
			} else {
				require.Equal(t, 1, client.deployCalls)
				assert.Equal(t, tt.wantNumber, client.lastDeploy.Number)
			}
			require.NotEmpty(t, saved)
			assert.Equal(t, tt.wantNumber, saved[0].DeployRequestID, "the deploy request is recorded before the resume waits on it")
			assert.Equal(t, tt.wantURL, saved[0].DeployRequestURL)
			assert.Equal(t, branch, saved[0].BranchName)
			assert.Equal(t, !tt.wantCreate, saved[0].DeployRequestAdopted, "the record says whether the deploy request was adopted rather than created")
			stored, err := decodePSMetadata(result.ResumeState.Metadata)
			require.NoError(t, err)
			assert.Equal(t, tt.wantNumber, stored.DeployRequestID)
			assert.Equal(t, !tt.wantCreate, stored.DeployRequestAdopted)
			if tt.wantCreate {
				assert.Zero(t, client.autoCutoverReads, "a deploy request this engine created holds auto-cutover off by construction")
			} else if !tt.wantReattach {
				assert.Equal(t, 1, client.autoCutoverReads, "an adopted deploy request's auto-cutover setting is read back before it is deployed")
			}
		})
	}
}

// An open deploy request found on the branch was not created by this engine, so
// the resume does not know it was created with auto-cutover off. It deploys
// only after reading that setting back, and refuses one that holds auto-cutover
// on, since PlanetScale would then swap the schema without SchemaBot's cutover
// (CO-4). A setting that cannot be read is refused the same way. The refusal
// is permanent, since the setting cannot change, and leaves the deploy request
// open with its branch, on an operator-supplied branch and a generated one
// alike: whoever opened it chose that setting.
func TestResumeApply_RefusesToDeployAnAdoptedDeployRequestHoldingAutoCutover(t *testing.T) {
	shortenEngineWaits(t)
	tests := []struct {
		name           string
		branch         string
		options        map[string]string
		autoCutover    bool
		autoCutoverErr error
		wantErr        string
	}{
		{name: "auto-cutover on, on an operator-supplied branch",
			branch: "feature-add-phone", options: map[string]string{"branch": "feature-add-phone"}, autoCutover: true,
			wantErr: "Deploy request #58 was not deployed. SchemaBot did not create it, and its auto-cutover is on"},
		{name: "auto-cutover on, on a branch SchemaBot generated",
			branch: "schemabot-testdb-crash", autoCutover: true,
			wantErr: "Deploy request #58 was not deployed. SchemaBot did not create it, and its auto-cutover is on"},
		{name: "the auto-cutover setting cannot be read",
			branch: "schemabot-testdb-crash", autoCutoverErr: errors.New("planetscale unavailable"),
			wantErr: "Deploy request #58 was not deployed. SchemaBot did not create it and could not confirm that its auto-cutover is off ("},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adopted := &ps.DeployRequest{Number: 58, Branch: tt.branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.Ready}
			client := &branchResumeClient{listed: []*ps.DeployRequest{adopted}, autoCutover: tt.autoCutover, autoCutoverErr: tt.autoCutoverErr}
			req := resumeRequest(t, &psMetadata{BranchName: tt.branch}, "apply-1a2b3c4d5e6f7890")
			req.Options = tt.options
			logRecord := captureApplyLogs(t, req)

			_, err := conformanceEngine(client).resumeApply(t.Context(), client, "org", req)

			require.ErrorContains(t, err, tt.wantErr)
			assert.Contains(t, err.Error(), "auto-cutover")
			assert.False(t, engine.IsRetryable(err), "the setting cannot change after creation, so no later drive would find it different")
			assert.Zero(t, client.deployCalls, "a deploy request that would cut over on its own is never deployed")
			assert.Nil(t, client.lastCreate, "no deploy request is created beside the adopted one")
			record := logRecord("resumed apply refused to deploy the open deploy request it adopted because it holds auto-cutover; leaving it open with its branch, since whoever opened it chose that setting; close it in PlanetScale if it should not deploy")
			require.NotNil(t, record, "the refusal is logged on the apply's logger")
			assert.Equal(t, "WARN", record["level"])
			assert.Equal(t, float64(58), record["deploy_request"])
			assert.Equal(t, tt.branch, record["branch"])
		})
	}
}

// A drive that adopted a deploy request, recorded it, and ended before
// deploying it leaves stored state naming the deploy request as adopted. The
// drive that recovers it reads its auto-cutover setting back before deploying,
// as the adopting drive would have, and refuses one that holds auto-cutover
// on. A recorded deploy request this engine created is deployed without the
// read: it holds auto-cutover off by construction.
func TestResumeExistingDeployRequest_RefusesToDeployAnAdoptedDeployRequestHoldingAutoCutover(t *testing.T) {
	tests := []struct {
		name        string
		adopted     bool
		autoCutover bool
		wantDeploys int
		wantErr     string
	}{
		{name: "an adopted deploy request holding auto-cutover on is refused", adopted: true, autoCutover: true,
			wantErr: "Deploy request #58 was not deployed. SchemaBot did not create it, and its auto-cutover is on"},
		{name: "an adopted deploy request holding auto-cutover off is deployed", adopted: true, wantDeploys: 1},
		{name: "a deploy request this engine created is deployed without reading the setting", autoCutover: true, wantDeploys: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &resumeDeployClient{
				recovered:   &ps.DeployRequest{DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/58"},
				autoCutover: tt.autoCutover,
			}
			meta := &psMetadata{BranchName: "schemabot-testdb-crash", DeployRequestID: 58, DeployRequestAdopted: tt.adopted}
			req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")

			result, err := conformanceEngine(client).resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

			assert.Equal(t, tt.wantDeploys, client.deployCalls)
			if tt.wantErr == "" {
				require.NoError(t, err)
				require.NotNil(t, result)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			assert.False(t, engine.IsRetryable(err))
			assert.Empty(t, client.closed, "the refused deploy request is left open for whoever opened it")
			assert.Empty(t, client.deletedBranches)
		})
	}
}

// An adopted deploy request deployed under a deferred cutover goes through the
// same gate as a created one: the cutover is confirmed held before the deploy,
// instant DDL is declined so the deploy parks at the cutover rather than
// swapping the schema as it runs. The adoption
// read and the deferral read are the same setting, so one that holds
// auto-cutover on is refused before either deploys it.
func TestResumeApply_AdoptedDeployRequestWithDeferredCutoverIsHeldAtTheCutover(t *testing.T) {
	shortenEngineWaits(t)
	const branch = "schemabot-testdb-crash"
	tests := []struct {
		name        string
		autoCutover bool
		wantErr     string
	}{
		{name: "a held cutover deploys with a row copy and parks at the cutover"},
		{name: "a cutover the deploy request would take itself is refused", autoCutover: true,
			wantErr: "Deploy request #58 was not deployed. SchemaBot did not create it, and its auto-cutover is on"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adopted := &ps.DeployRequest{Number: 58, Branch: branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.Ready,
				HtmlURL: "https://app/dr/58", Deployment: &ps.Deployment{InstantDDLEligible: true}}
			client := &branchResumeClient{listed: []*ps.DeployRequest{adopted}, autoCutover: tt.autoCutover}
			req := resumeRequest(t, &psMetadata{BranchName: branch}, "apply-1a2b3c4d5e6f7890")
			req.Options = map[string]string{"defer_cutover": "true"}

			result, err := conformanceEngine(client).resumeApply(t.Context(), client, "org", req)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Zero(t, client.deployCalls)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, result)
			require.Equal(t, 1, client.deployCalls)
			assert.Equal(t, uint64(58), client.lastDeploy.Number)
			assert.False(t, client.lastDeploy.InstantDDL, "instant DDL would swap the schema as the deploy runs, past the cutover the operator holds")
			assert.Nil(t, client.lastCreate, "no deploy request is created beside the adopted one")
			stored, err := decodePSMetadata(result.ResumeState.Metadata)
			require.NoError(t, err)
			assert.True(t, stored.DeployRequestAdopted)
			assert.False(t, stored.IsInstant)
		})
	}
}

// A resume that brings a deploy request into the apply records and announces
// it as the fresh drive does. A deploy request the resume creates is announced
// with the creation event; one it adopts is announced as adopted, claiming no
// cutover request it did not make. The record saved before the resume waits on
// the deploy request carries the plan's per-keyspace VSchema diffs and the
// baseline of Vitess contexts captured before the deploy request existed, so
// the apply renders its VSchema change and discovers its own context from
// stored state. A deploy request whose deploy may already have started is
// recorded without that baseline, which would already hold its own context.
func TestResumeApply_RecordsAndAnnouncesTheDeployRequestAsTheFreshDriveDoes(t *testing.T) {
	shortenEngineWaits(t)
	const branch = "schemabot-testdb-crash"
	const vschemaDiff = `{"tables":{"orders":{"column_vindexes":[{"column":"customer_id","name":"hash"}]}}}`
	adoptedReady := &ps.DeployRequest{Number: 58, Branch: branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/58"}
	adoptedDeploying := &ps.DeployRequest{Number: 62, Branch: branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.InProgress, HtmlURL: "https://app/dr/62"}
	wantDiffs := []vschemaKeyspaceDiff{{Namespace: "orders", Diff: vschemaDiff}}
	// The fake vtgate reports one running schema change on the orders
	// keyspace, under context vtctl:orders and with no timestamps.
	wantBaseline := map[string]MigrationContextTimestamps{"vtctl:orders": {}}

	tests := []struct {
		name         string
		listed       []*ps.DeployRequest
		wantEvent    engine.ApplyEvent
		wantBaseline map[string]MigrationContextTimestamps
	}{
		{name: "a deploy request the resume creates is announced as created",
			wantEvent: engine.ApplyEvent{
				Message: "Deploy request #77 created, requesting SchemaBot hold the cutover, validating...",
				Metadata: map[string]string{
					"deploy_request_id": "77", "deploy_request_url": "https://app/dr/77", "branch": branch, "requested_auto_cutover": "false",
				},
				NewState: state.Apply.ValidatingDeployRequest,
			},
			wantBaseline: wantBaseline},
		{name: "an adopted deploy request that has not deployed is announced as adopted",
			listed: []*ps.DeployRequest{adoptedReady},
			wantEvent: engine.ApplyEvent{
				Message:  "Resuming deploy request #58, already open on branch schemabot-testdb-crash",
				Metadata: map[string]string{"deploy_request_id": "58", "deploy_request_url": "https://app/dr/58", "branch": branch},
				NewState: state.Apply.ValidatingDeployRequest,
			},
			wantBaseline: wantBaseline},
		{name: "an adopted deploy request already deploying is announced as adopted and recorded without a baseline",
			listed: []*ps.DeployRequest{adoptedDeploying},
			wantEvent: engine.ApplyEvent{
				Message:  "Resuming deploy request #62, already open on branch schemabot-testdb-crash",
				Metadata: map[string]string{"deploy_request_id": "62", "deploy_request_url": "https://app/dr/62", "branch": branch},
			}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := mysql.NewConfig()
			cfg.User = "schemabot"
			cfg.Net = "tcp"
			cfg.Addr = "vtgate.internal:3306"
			cfg.DBName = "orders"
			dsn := cfg.FormatDSN()

			client := &branchResumeClient{listed: tt.listed, keyspaces: []string{"orders"}}
			e := conformanceEngine(client)
			e.vtgateDBs[dsn] = openSessionVtgate(t, &sessionVtgate{defaultKeyspace: "orders", tables: map[string]string{"orders": "orders"}})
			req := resumeRequest(t, &psMetadata{BranchName: branch}, "apply-1a2b3c4d5e6f7890")
			req.Credentials.DSN = dsn
			// A deferred deploy stops the resume once the deploy request is
			// recorded, before any deploy whose context discovery would poll.
			req.Options = map[string]string{"defer_deploy": "true"}
			req.Changes = []engine.SchemaChange{{Namespace: "orders", Metadata: map[string]string{"vschema": vschemaDiff}}}
			var events []engine.ApplyEvent
			req.OnEvent = func(event engine.ApplyEvent) { events = append(events, event) }
			var saved []*psMetadata
			req.OnStateChange = func(rs *engine.ResumeState) error {
				meta, err := decodePSMetadata(rs.Metadata)
				require.NoError(t, err)
				saved = append(saved, meta)
				return nil
			}

			_, err := e.resumeApply(t.Context(), client, "org", req)

			require.NoError(t, err)
			var announced []engine.ApplyEvent
			for _, event := range events {
				created := strings.Contains(event.Message, " created, requesting SchemaBot hold the cutover")
				adopted := strings.HasPrefix(event.Message, "Resuming deploy request #")
				if created || adopted {
					announced = append(announced, event)
				}
			}
			require.Len(t, announced, 1, "the deploy request is announced exactly once")
			assert.Equal(t, tt.wantEvent, announced[0])
			require.NotEmpty(t, saved)
			assert.Equal(t, wantDiffs, saved[0].VSchemaDiffs, "the first record names the deploy request with the plan's VSchema diffs")
			assert.Equal(t, tt.wantBaseline, saved[0].ExistingMigrationCtxs)
		})
	}
}

// noChangesBranchResumeClient serves the branch-resume path like
// branchResumeClient, but the deploy request the resume creates settles to no
// changes because the branch already matches main.
type noChangesBranchResumeClient struct {
	branchResumeClient
}

func (c *noChangesBranchResumeClient) CreateDeployRequest(_ context.Context, req *ps.CreateDeployRequestRequest) (*ps.DeployRequest, error) {
	c.lastCreate = req
	return &ps.DeployRequest{Number: 42, State: "open", DeploymentState: deployState.NoChanges, HtmlURL: "https://app/dr/42"}, nil
}

// A resume that recovers a branch whose deploy request was never created, and
// whose new deploy request reports no changes, completes like the fresh path:
// the resume state names the deploy request it created, so the resumed drive's
// next progress poll reads its no_changes state as completed instead of
// polling a branch with no deploy request forever. Nothing is deployed, and
// the deploy request and branch left in PlanetScale are logged.
func TestResumeApply_BranchResumeNoChangesNamesTheDeployRequest(t *testing.T) {
	shortenEngineWaits(t)
	client := &noChangesBranchResumeClient{}
	req := resumeRequest(t, &psMetadata{BranchName: "schemabot-testdb-1a2b"}, "apply-1a2b3c4d5e6f7890")
	logRecord := captureApplyLogs(t, req)

	result, err := conformanceEngine(client).resumeApply(t.Context(), client, "org", req)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.True(t, result.Accepted)
	assert.Equal(t, "no changes detected on resume", result.Message)
	assert.Equal(t, 0, client.deployCalls)
	require.NotNil(t, result.ResumeState, "the resumed drive needs a resume state to settle the apply")
	assert.Equal(t, "apply-1a2b3c4d5e6f7890", result.ResumeState.MigrationContext)
	stored, err := decodePSMetadata(result.ResumeState.Metadata)
	require.NoError(t, err)
	assert.Equal(t, uint64(42), stored.DeployRequestID)
	assert.Equal(t, "https://app/dr/42", stored.DeployRequestURL)
	assert.Equal(t, "schemabot-testdb-1a2b", stored.BranchName)
	assert.Equal(t, engine.StateCompleted, noChangesProgressState(t, result.ResumeState),
		"the resumed drive's next progress poll settles the converged apply as completed")

	record := logRecord(noChangesLeftInPlaceMsg)
	require.NotNil(t, record, "the deploy request and branch left in PlanetScale are logged")
	assert.Equal(t, float64(42), record["deploy_request"])
	assert.Equal(t, "schemabot-testdb-1a2b", record["branch"])
}

// When resume declines instant DDL on an eligible recovered request, the
// decision must be visible everywhere it can be read later: the deploy runs
// with a row copy, the apply's timeline carries the announcement, and the
// returned metadata stores IsInstant=false. Metadata that reported instant
// would mislead Progress and any later consumer of the stored value about how
// the deploy actually ran.
func TestResumeExistingDeployRequest_NarrowedDecisionIsPersistedAndAnnounced(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &resumeDeployClient{
		recovered: &ps.DeployRequest{
			DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/63",
			Deployment: &ps.Deployment{InstantDDLEligible: true},
		},
	}

	meta := &psMetadata{BranchName: "schemabot-testdb-narrow", DeployRequestID: 63}
	req := resumeRequest(t, meta, "apply-1a2b3c4d5e6f7890")
	req.Changes = []engine.SchemaChange{{
		Namespace:    "orders",
		TableChanges: []engine.TableChange{{DDL: "ALTER TABLE `users` DROP COLUMN `fax`, DROP PRIMARY KEY"}},
	}}
	var events []engine.ApplyEvent
	req.OnEvent = func(event engine.ApplyEvent) { events = append(events, event) }

	result, err := e.resumeExistingDeployRequest(t.Context(), client, "org", req, meta)

	require.NoError(t, err)
	require.NotNil(t, client.lastDeploy)
	assert.False(t, client.lastDeploy.InstantDDL)

	declines := declineEventMessages(events)
	require.Len(t, declines, 1)
	assert.Contains(t, declines[0], "DROP PRIMARY KEY")
	assert.Contains(t, declines[0], "revert window")
	assert.Empty(t, instantColumnDropMessages(events))

	require.NotNil(t, result.ResumeState)
	stored, err := decodePSMetadata(result.ResumeState.Metadata)
	require.NoError(t, err)
	assert.False(t, stored.IsInstant)
}

// The instant column drop announcement is the only notice that a drop has no
// revert window, so it has to name every table it covers. Two keyspaces can
// each have a `users` table, and a drop on both is two tables, not one.
func TestTablesDroppingColumnsKeepsKeyspacesApart(t *testing.T) {
	e := &Engine{logger: slog.New(slog.DiscardHandler)}
	changes := []engine.SchemaChange{
		{Namespace: "commerce", TableChanges: []engine.TableChange{
			{DDL: "ALTER TABLE `users` DROP COLUMN `fax`"},
			{DDL: "ALTER TABLE `users` DROP COLUMN `pager`"},
		}},
		{Namespace: "billing", TableChanges: []engine.TableChange{{DDL: "ALTER TABLE `users` DROP COLUMN `fax`"}}},
	}
	tables := e.tablesDroppingColumns(changes, "app")
	assert.Equal(t, []string{"commerce.users", "billing.users"}, tables)
	assert.Equal(t,
		"Dropping columns from `commerce.users`, `billing.users` as instant DDL. The drop takes effect at once and has no revert window.",
		instantColumnDropEvent(tables).Message)
}
