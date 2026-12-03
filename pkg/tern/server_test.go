package tern

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
)

type progressErrorClient struct {
	Client
	err error
}

func (c progressErrorClient) Progress(context.Context, *ternv1.ProgressRequest) (*ternv1.ProgressResponse, error) {
	return nil, c.err
}

type logsErrorClient struct {
	Client
	err error
}

func (c logsErrorClient) Logs(context.Context, *ternv1.LogsRequest) (*ternv1.LogsResponse, error) {
	return nil, c.err
}

type startErrorClient struct {
	Client
	err error
}

func (c startErrorClient) Start(context.Context, *ternv1.StartRequest) (*ternv1.StartResponse, error) {
	return nil, c.err
}

type stopErrorClient struct {
	Client
	err error
}

func (c stopErrorClient) Stop(context.Context, *ternv1.StopRequest) (*ternv1.StopResponse, error) {
	return nil, c.err
}

type applyErrorClient struct {
	Client
	err error
}

func (c applyErrorClient) Apply(context.Context, *ternv1.ApplyRequest) (*ternv1.ApplyResponse, error) {
	return nil, c.err
}

type pullSchemaErrorClient struct {
	Client
	err error
}

func (c pullSchemaErrorClient) PullSchema(context.Context, *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	return nil, c.err
}

type planErrorClient struct {
	Client
	err error
}

func (c planErrorClient) Plan(context.Context, *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	return nil, c.err
}

func (c planErrorClient) PlanDiff(context.Context, *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	return nil, c.err
}

type noopControlClient struct {
	Client
}

func TestServerProgressMapsMissingApplyDataToNotFound(t *testing.T) {
	testCases := []struct {
		name string
		err  error
	}{
		{
			name: "missing apply",
			err:  fmt.Errorf("get apply missing: %w", storage.ErrApplyNotFound),
		},
		{
			name: "missing tasks",
			err:  fmt.Errorf("get tasks for apply missing: %w", storage.ErrTaskNotFound),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := NewServer(progressErrorClient{err: tc.err}, slog.Default())

			_, err := server.Progress(t.Context(), &ternv1.ProgressRequest{
				ApplyId:     "missing",
				Environment: "staging",
			})
			require.Error(t, err)
			assert.Equal(t, codes.NotFound, status.Code(err))
		})
	}
}

// A remote caller of logs, start, or stop must be able to tell an apply that
// does not exist from a storage failure by status code alone: the two cases
// call for different operator actions and the error text is the only other
// thing that crosses the gRPC boundary.
func TestServerApplyLookupsMapErrorsToStatusCode(t *testing.T) {
	calls := map[string]func(ctx context.Context, err error) error{
		"logs": func(ctx context.Context, err error) error {
			_, callErr := NewServer(logsErrorClient{err: err}, slog.Default()).Logs(ctx, &ternv1.LogsRequest{ApplyId: "apply-123"})
			return callErr
		},
		"start": func(ctx context.Context, err error) error {
			_, callErr := NewServer(startErrorClient{err: err}, slog.Default()).Start(ctx, &ternv1.StartRequest{ApplyId: "apply-123"})
			return callErr
		},
		"stop": func(ctx context.Context, err error) error {
			_, callErr := NewServer(stopErrorClient{err: err}, slog.Default()).Stop(ctx, &ternv1.StopRequest{ApplyId: "apply-123"})
			return callErr
		},
	}
	testCases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{name: "missing apply", err: fmt.Errorf("load apply apply-123: %w", storage.ErrApplyNotFound), want: codes.NotFound},
		{name: "storage failure", err: errors.New("load apply apply-123: read applies row: i/o timeout"), want: codes.Internal},
	}

	for name, call := range calls {
		for _, tc := range testCases {
			t.Run(name+" "+tc.name, func(t *testing.T) {
				err := call(t.Context(), tc.err)
				require.Error(t, err)
				assert.Equal(t, tc.want, status.Code(err))
				assert.Contains(t, status.Convert(err).Message(), "apply-123")
			})
		}
	}
}

func TestServerApplyMapsEngineRetryabilityToStatusCode(t *testing.T) {
	// The data plane must preserve engine retryability across gRPC so the
	// control-plane operator can pause retryable errors without retrying
	// known-permanent engine failures.
	testCases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{
			name: "retryable engine error",
			err:  errors.New("engine temporarily unavailable"),
			want: codes.Internal,
		},
		{
			name: "permanent engine error",
			err:  engine.NewPermanentError("schema change cannot be applied"),
			want: codes.FailedPrecondition,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := NewServer(applyErrorClient{err: tc.err}, slog.Default())

			_, err := server.Apply(t.Context(), &ternv1.ApplyRequest{PlanId: "plan-123"})
			require.Error(t, err)
			assert.Equal(t, tc.want, status.Code(err))
		})
	}
}

func TestServerPullSchemaMapsKnownErrorsToStatusCode(t *testing.T) {
	testCases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{
			name: "unsupported type",
			err:  fmt.Errorf("vitess is not supported yet: %w", ErrPullSchemaUnsupportedType),
			want: codes.Unimplemented,
		},
		{
			name: "invalid request",
			err:  fmt.Errorf("request type mismatch: %w", ErrPullSchemaInvalidRequest),
			want: codes.InvalidArgument,
		},
		{
			name: "unexpected error",
			err:  errors.New("database unavailable"),
			want: codes.Internal,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := NewServer(pullSchemaErrorClient{err: tc.err}, slog.Default())

			_, err := server.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders"})
			require.Error(t, err)
			assert.Equal(t, tc.want, status.Code(err))
		})
	}
}

// endsWithContextClient fails a pull the way the Go MySQL driver does once its
// context ends mid-read: with an error that does not wrap the context's own.
type endsWithContextClient struct {
	Client
}

func (endsWithContextClient) PullSchema(ctx context.Context, _ *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	<-ctx.Done()
	return nil, errors.New("load live schema: invalid connection")
}

// A pull that ends because its caller hung up or ran out of budget is answered
// with the context's own status, not Internal: the read did not fail, it was
// stopped, and an Internal answer would count every abandoned namespace read as
// a data-plane failure.
func TestServerPullSchemaAnswersAnEndedContextWithItsOwnStatus(t *testing.T) {
	server := NewServer(endsWithContextClient{}, slog.Default())

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := server.PullSchema(cancelled, &ternv1.PullSchemaRequest{Database: "orders"})
	assert.Equal(t, codes.Canceled, status.Code(err))

	expired, stop := context.WithTimeout(t.Context(), time.Millisecond)
	defer stop()
	_, err = server.PullSchema(expired, &ternv1.PullSchemaRequest{Database: "orders"})
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
}

// A plan the engine refuses is the schema files' to fix, so the server answers
// FailedPrecondition, which callers do not alert on, with the refusal's own
// text: a wrap added on the way out, which can name an address, stays in this
// server's log. Any other plan failure is the server's and stays Internal.
func TestServerPlanMapsRefusalToFailedPrecondition(t *testing.T) {
	const refusal = "keyspace orders has no schema file for 1 sequence table(s)"
	testCases := []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantMessage string
	}{
		{
			name:        "engine refused the plan under a wrap that names an address",
			err:         fmt.Errorf("plan keyspace orders via 10.0.0.5:3306: %w", &engine.PlanRefusedError{Err: errors.New(refusal)}),
			wantCode:    codes.FailedPrecondition,
			wantMessage: refusal,
		},
		{
			name:        "engine failed",
			err:         errors.New("connect to topology: connection refused"),
			wantCode:    codes.Internal,
			wantMessage: "connect to topology: connection refused",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := NewServer(planErrorClient{err: tc.err}, slog.Default())

			_, err := server.Plan(t.Context(), &ternv1.PlanRequest{Database: "orders"})
			require.Error(t, err)
			assert.Equal(t, tc.wantCode, status.Code(err))
			assert.Equal(t, tc.wantMessage, status.Convert(err).Message())

			_, err = server.PlanDiff(t.Context(), &ternv1.PlanRequest{Database: "orders"})
			require.Error(t, err)
			assert.Equal(t, tc.wantCode, status.Code(err), "a rollout member is planned with PlanDiff")
			assert.Equal(t, tc.wantMessage, status.Convert(err).Message())
		})
	}
}

// planWithEngineClient plans through the local client's engine path and
// returns whatever error that path produces, unchanged, so the server maps the
// error the engine path really returns.
type planWithEngineClient struct {
	Client
	local *LocalClient
	files schema.SchemaFiles
}

func (c planWithEngineClient) Plan(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	_, err := c.local.planWithEngine(ctx, req, req.GetDatabase(), c.files)
	return nil, err
}

func (c planWithEngineClient) PlanDiff(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	_, err := c.local.planWithEngine(ctx, req, req.GetDatabase(), c.files)
	return nil, err
}

// A refusal the engine path returns for a declared schema reaches the remote
// caller as FailedPrecondition with its message intact, through Plan and
// through the PlanDiff a rollout member is planned with, so the operator who
// sees it is told what to change and the data plane is not reported as failing.
func TestServerPlanMapsEnginePathRefusalToFailedPrecondition(t *testing.T) {
	local, err := NewLocalClient(LocalConfig{
		Database:  "orders",
		Type:      storage.DatabaseTypeMySQL,
		TargetDSN: "user:pass@tcp(localhost:3306)/orders",
	}, nil, slog.Default())
	require.NoError(t, err)
	server := NewServer(planWithEngineClient{
		local: local,
		files: schema.SchemaFiles{"orders": {Files: map[string]string{"orders.sql": "CREATE TABLE orders (id INT)"}}},
	}, slog.Default())

	req := &ternv1.PlanRequest{
		Database:             "orders",
		UnselectedNamespaces: []string{"ns_1"},
	}
	const refusal = "a targets entry that selects namespaces is not supported for MySQL targets whose DSN names a database"

	_, err = server.Plan(t.Context(), req)
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, status.Convert(err).Message(), refusal)

	_, err = server.PlanDiff(t.Context(), req)
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, status.Convert(err).Message(), refusal)
}

func TestServerApplyScopedRPCsRequireApplyID(t *testing.T) {
	server := NewServer(noopControlClient{}, slog.Default())

	testCases := []struct {
		name string
		call func(context.Context) error
	}{
		{
			name: "progress",
			call: func(ctx context.Context) error {
				_, err := server.Progress(ctx, &ternv1.ProgressRequest{})
				return err
			},
		},
		{
			name: "batch progress",
			call: func(ctx context.Context) error {
				_, err := server.BatchProgress(ctx, &ternv1.BatchProgressRequest{})
				return err
			},
		},
		{
			name: "cutover",
			call: func(ctx context.Context) error {
				_, err := server.Cutover(ctx, &ternv1.CutoverRequest{})
				return err
			},
		},
		{
			name: "stop",
			call: func(ctx context.Context) error {
				_, err := server.Stop(ctx, &ternv1.StopRequest{})
				return err
			},
		},
		{
			name: "start",
			call: func(ctx context.Context) error {
				_, err := server.Start(ctx, &ternv1.StartRequest{})
				return err
			},
		},
		{
			name: "revert",
			call: func(ctx context.Context) error {
				_, err := server.Revert(ctx, &ternv1.RevertRequest{})
				return err
			},
		},
		{
			name: "skip revert",
			call: func(ctx context.Context) error {
				_, err := server.SkipRevert(ctx, &ternv1.SkipRevertRequest{})
				return err
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call(t.Context())
			require.Error(t, err)
			assert.Equal(t, codes.InvalidArgument, status.Code(err))
			assert.Contains(t, err.Error(), "apply_id is required")
		})
	}
}

type healthErrorClient struct {
	Client
	err error
}

func (c healthErrorClient) Health(context.Context) error {
	return c.err
}

// newHealthTestServer builds a server whose logs land in the returned buffer, so
// a test can assert on the health-check causes the RPC itself never returns.
func newHealthTestServer(client Client) (*Server, *bytes.Buffer) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return NewServer(client, logger), &logs
}

// The health RPC answers the control plane's deployment-health poll and
// deliberately returns a sanitized Unavailable, so the underlying cause never
// reaches the caller. It must be logged server-side, with the real error
// attached, or an unhealthy deployment is unexplainable from logs alone.
func TestServerHealthLogsUnderlyingFailure(t *testing.T) {
	server, logs := newHealthTestServer(healthErrorClient{err: errors.New("dial tcp 10.0.0.1:3306: connect: connection refused")})

	_, err := server.Health(t.Context(), &ternv1.HealthRequest{})

	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.NotContains(t, err.Error(), "3306", "the caller must only see the sanitized message")

	logged := logs.String()
	assert.Contains(t, logged, "tern health check failed")
	assert.Contains(t, logged, "connection refused")
}

// An embedder that wires no logger still gets the cause: the only record of why
// a deployment reports unhealthy must not depend on the server being configured.
func TestServerHealthFallsBackToTheDefaultLogger(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	server := NewServer(healthErrorClient{err: errors.New("ping: connection refused")}, nil)

	_, err := server.Health(t.Context(), &ternv1.HealthRequest{})

	require.Error(t, err)
	assert.Contains(t, logs.String(), "connection refused")
}

// A caller that hangs up mid-check — a control plane shutting down, a dropped
// connection — says nothing about deployment health and is already recorded on
// the caller's side, so it must not raise a warning here. The request context is
// what decides that: an error shaped like a cancellation proves nothing on its
// own, and an expired deadline is the opposite case and stays at warn, because
// the check outran its budget.
func TestServerHealthDowngradesCallerCancellation(t *testing.T) {
	testCases := []struct {
		name      string
		clientErr error
		cancelCtx bool
		wantLevel string
		wantMsg   string
	}{
		{
			name:      "caller cancelled",
			clientErr: context.Canceled,
			cancelCtx: true,
			wantLevel: "DEBUG",
			wantMsg:   "tern health check abandoned by its caller",
		},
		{
			name:      "caller cancelled after a real failure",
			clientErr: errors.New("ping: connection refused"),
			cancelCtx: true,
			wantLevel: "DEBUG",
			wantMsg:   "tern health check abandoned by its caller",
		},
		{
			name:      "cancellation error without a hangup",
			clientErr: context.Canceled,
			wantLevel: "WARN",
			wantMsg:   "tern health check failed",
		},
		{
			name:      "deadline exceeded",
			clientErr: context.DeadlineExceeded,
			wantLevel: "WARN",
			wantMsg:   "tern health check failed",
		},
		{
			name:      "backend failure",
			clientErr: errors.New("ping: connection refused"),
			wantLevel: "WARN",
			wantMsg:   "tern health check failed",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.cancelCtx {
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelled
			}

			server, logs := newHealthTestServer(healthErrorClient{err: tc.clientErr})

			_, err := server.Health(ctx, &ternv1.HealthRequest{})

			require.Error(t, err)
			assert.Equal(t, codes.Unavailable, status.Code(err), "the caller sees the same sanitized error either way")

			logged := logs.String()
			assert.Contains(t, logged, "level="+tc.wantLevel)
			assert.Contains(t, logged, tc.wantMsg)
		})
	}
}

// A healthy deployment is polled continuously by the control plane; logging
// those would bury the apply-path logs an operator reads during a schema change.
func TestServerHealthDoesNotLogWhenHealthy(t *testing.T) {
	server, logs := newHealthTestServer(healthErrorClient{})

	resp, err := server.Health(t.Context(), &ternv1.HealthRequest{})

	require.NoError(t, err)
	assert.Equal(t, "ok", resp.GetStatus())
	assert.Empty(t, logs.String())
}

// liveDriverPools is a driver pool store that answers ListLive
// with fixed servers, or with err.
type liveDriverPools struct {
	storage.DriverPoolStore
	servers []*storage.DriverPool
	err     error
}

func (s liveDriverPools) ListLive(context.Context) ([]*storage.DriverPool, error) {
	return s.servers, s.err
}

// A control plane checks a deferred apply against what the deployment reports
// over gRPC: the drivers of its live servers together, the ones of them that
// may hold a deferred cutover (all but the one each server keeps for other
// work), and the max_drivers_per_apply it runs one apply under.
func TestDriverCapacitySumsTheLiveServersDrivers(t *testing.T) {
	servers := liveDriverPools{servers: []*storage.DriverPool{
		{ServerID: "host-a/1/operator", Drivers: 4},
		{ServerID: "host-b/1/operator", Drivers: 6},
		{ServerID: "host-c/1/operator", Drivers: 1},
	}}
	client := newRetryTestClient(t, NewServer(noopControlClient{}, slog.Default(), WithDriverCapacity(servers, 16)))

	capacity, err := client.DriverCapacity(t.Context())

	require.NoError(t, err)
	assert.Equal(t, &DriverCapacity{LiveServers: 3, Drivers: 11, DeferredCutoverDrivers: 9, MaxDriversPerApply: 16}, capacity)
}

// A deployment that does not report its driver capacity answers
// Unimplemented, as one running an older SchemaBot does, and the client reads
// that as no capacity rather than as a failure, so apply creation refuses to
// defer the cutover of operations sent there instead of erroring.
func TestDriverCapacityIsNilWhenTheDeploymentDoesNotReportIt(t *testing.T) {
	client := newRetryTestClient(t, NewServer(noopControlClient{}, slog.Default()))

	capacity, err := client.DriverCapacity(t.Context())

	require.NoError(t, err)
	assert.Nil(t, capacity)
}

// A deployment that cannot read its own driver pools answers
// Unavailable, which the client returns as an error, so apply creation refuses
// a deferred apply with that error rather than admitting it against an
// unknown capacity. Health is unaffected, so the deployment keeps serving
// every apply that does not defer its cutover.
func TestDriverCapacityFailsWhenDriverPoolsCannotBeRead(t *testing.T) {
	servers := liveDriverPools{err: errors.New("read driver pools: connection refused")}
	server := NewServer(healthErrorClient{}, slog.Default(), WithDriverCapacity(servers, 2))
	client := newRetryTestClient(t, server)

	capacity, err := client.DriverCapacity(t.Context())

	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(errors.Unwrap(err)))
	assert.Nil(t, capacity)
	require.NoError(t, client.Health(t.Context()))
}

// conflictReadFailureStorage serves a stored plan and an unused idempotency
// key, and fails every read of the database's tasks.
type conflictReadFailureStorage struct {
	storage.Storage
	plan *storage.Plan
}

func (s conflictReadFailureStorage) Plans() storage.PlanStore {
	return conflictReadFailurePlanStore{plan: s.plan}
}

func (conflictReadFailureStorage) Applies() storage.ApplyStore {
	return conflictReadFailureApplyStore{}
}

func (conflictReadFailureStorage) Tasks() storage.TaskStore {
	return conflictReadFailureTaskStore{}
}

type conflictReadFailurePlanStore struct {
	storage.PlanStore
	plan *storage.Plan
}

func (s conflictReadFailurePlanStore) Get(context.Context, string) (*storage.Plan, error) {
	return s.plan, nil
}

type conflictReadFailureApplyStore struct {
	storage.ApplyStore
}

func (conflictReadFailureApplyStore) GetByIdempotencyKey(context.Context, string) (*storage.Apply, error) {
	return nil, nil
}

type conflictReadFailureTaskStore struct {
	storage.TaskStore
}

func (conflictReadFailureTaskStore) GetNonTerminalByDatabase(context.Context, string) ([]*storage.Task, error) {
	return nil, errors.New("tasks storage unavailable")
}

func TestServerApplyReportsAFailedConflictReadAsRetryable(t *testing.T) {
	// A dispatch whose conflict check cannot read the database's active tasks
	// was never judged, so a later send may succeed. The data plane answers
	// with a retryable gRPC error rather than a rejection, because the control
	// plane fails the work on any rejection: a re-sent dispatch could not
	// otherwise tell a transient storage failure from a refusal that will
	// never pass.
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
		storage: conflictReadFailureStorage{plan: &storage.Plan{
			PlanIdentifier: "plan-123",
			Database:       "testdb",
			DatabaseType:   storage.DatabaseTypeMySQL,
		}},
		logger: slog.Default(),
	}
	server := NewServer(client, slog.Default())

	resp, err := server.Apply(t.Context(), &ternv1.ApplyRequest{
		PlanId:         "plan-123",
		Database:       "testdb",
		Type:           storage.DatabaseTypeMySQL,
		Environment:    "staging",
		IdempotencyKey: "key-123",
	})
	require.Error(t, err)
	assert.Nil(t, resp, "a failed conflict read is not a rejection")
	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Contains(t, err.Error(), "tasks storage unavailable")
	assert.True(t, isRetryableRemoteApplyError(err), "the control plane retries a failed conflict read")
}

// A pull the target refuses is the owner's to fix, so the server answers
// FailedPrecondition with the refusal's own text. The wraps added on the way
// out and the refusal's cause can name the host, so they stay in this log.
func TestServerPullSchemaAnswersARefusalWithItsText(t *testing.T) {
	const refusal = "the connection to the target does not keep one PostgreSQL session"
	err := fmt.Errorf("pull PostgreSQL schema: %w", &engine.PlanRefusedError{
		Err: engine.OperatorErrorf(errors.New("dial db.internal.example:6543"), "%s", refusal),
	})
	server := NewServer(pullSchemaErrorClient{err: err}, slog.Default())

	_, got := server.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders"})
	require.Error(t, got)
	assert.Equal(t, codes.FailedPrecondition, status.Code(got))
	assert.Equal(t, refusal, status.Convert(got).Message())
}
