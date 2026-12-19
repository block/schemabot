package tern

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/proto/ternconv"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

// Server wraps a Client as a gRPC TernServer.
// Each RPC delegates to the underlying Client implementation.
type Server struct {
	client Client
	logger *slog.Logger
	// storageSchema answers the storage-schema RPCs for this instance's own
	// storage database. It is nil unless the embedder supplies one with
	// WithStorageSchemaService, and while it is nil those RPCs are refused
	// rather than answered against something else.
	storageSchema StorageSchemaService
	// driverCapacity answers DriverCapacity from this instance's own driver_pools
	// table. It is nil unless the embedder supplies it with
	// WithDriverCapacity, and while it is nil the RPC answers Unimplemented,
	// which tells a caller not to count on this deployment's drivers.
	driverCapacity *driverCapacitySource
}

// driverCapacitySource is what DriverCapacity reads: the live operator
// servers and this instance's per-apply driver cap.
type driverCapacitySource struct {
	servers            storage.DriverPoolStore
	maxDriversPerApply int
}

var _ ternv1.TernServer = (*Server)(nil)

// ServerOption customizes the gRPC server's capabilities.
type ServerOption func(*Server)

// WithStorageSchemaService lets this gRPC endpoint answer for the storage
// database of the instance serving it. An embedder supplies an adapter bound
// to its own storage DSN and dialect; without one, the storage-schema RPCs
// report Unimplemented, which is what tells a caller to upgrade this data
// plane rather than leaving it to read some other database's schema.
func WithStorageSchemaService(service StorageSchemaService) ServerOption {
	return func(s *Server) { s.storageSchema = service }
}

// WithDriverCapacity lets this endpoint report the drivers its operators run,
// read from driver_pools in this instance's own storage, and
// how many operations of one apply they run at once. Every operation a control
// plane sends here runs on one of these drivers, so the control plane refuses
// a deferred apply that could never have all its operations here waiting at
// once.
//
// Documented in docs/embedding.md (Resolve targets); update it in the same change.
func WithDriverCapacity(servers storage.DriverPoolStore, maxDriversPerApply int) ServerOption {
	return func(s *Server) {
		s.driverCapacity = &driverCapacitySource{servers: servers, maxDriversPerApply: maxDriversPerApply}
	}
}

// NewServer creates a gRPC server wrapping a Client. The logger carries the
// health-check causes the RPC sanitizes out of its response, so an embedder
// that wires its own logger sees them with the rest of its structured output
// and can attach its deployment identifiers to them. A nil logger falls back
// to the default rather than dropping the only record of the cause.
func NewServer(client Client, logger *slog.Logger, opts ...ServerOption) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{client: client, logger: logger}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// StorageSchemaPlan reports the DDL outstanding on this instance's own storage
// database. Read-only, and correspondingly cheap to serve: no lock, no DDL.
func (s *Server) StorageSchemaPlan(ctx context.Context, req *ternv1.StorageSchemaPlanRequest) (*ternv1.StorageSchemaPlanResponse, error) {
	if s.storageSchema == nil {
		return nil, s.refuseStorageSchema(ctx, "StorageSchemaPlan")
	}
	resp, err := s.storageSchema.StorageSchemaPlan(ctx, req)
	if err != nil {
		// The caller sees a sanitized message, so this log is the only place
		// the cause survives — and a diff that cannot be computed is exactly
		// what an operator is trying to see during a failed deploy.
		s.logger.ErrorContext(ctx, "storage schema plan failed", "error", err)
		return nil, storageSchemaStatus(err, "storage schema plan failed")
	}
	return resp, nil
}

// StorageSchemaApply converges this instance's own storage schema by running
// its startup bootstrap, under the same advisory lock a boot takes.
func (s *Server) StorageSchemaApply(ctx context.Context, req *ternv1.StorageSchemaApplyRequest) (*ternv1.StorageSchemaApplyResponse, error) {
	if s.storageSchema == nil {
		return nil, s.refuseStorageSchema(ctx, "StorageSchemaApply", "caller", req.GetCaller())
	}
	s.logger.InfoContext(ctx, "converging storage schema on control plane request",
		"allow_destructive", req.GetAllowDestructive(), "caller", req.GetCaller())
	resp, err := s.storageSchema.StorageSchemaApply(ctx, req)
	if err != nil {
		s.logger.ErrorContext(ctx, "storage schema convergence failed",
			"allow_destructive", req.GetAllowDestructive(), "caller", req.GetCaller(), "error", err)
		return nil, storageSchemaStatus(err, "storage schema convergence failed")
	}
	return resp, nil
}

// storageSchemaStatus is what the caller gets when a storage schema RPC fails:
// the code that says whose problem it is, and a message that names no
// infrastructure.
//
// A caller-caused failure is answered InvalidArgument and carries its own
// reason, because the caller wrote the input the reason is about and can
// correct it. Everything else is Internal and carries only a pointer to the
// logs, because the cause is the data plane's own — a DSN, a host, a driver
// error — and none of it belongs on a wire that reaches an operator's
// workstation.
func storageSchemaStatus(err error, summary string) error {
	if errors.Is(err, ErrInvalidStorageSchemaRequest) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return status.Errorf(codes.Internal, "%s; see data plane logs", summary)
}

// errStorageSchemaUnsupported is what an endpoint without a storage-schema
// adapter answers. Unimplemented rather than Internal or FailedPrecondition:
// the caller's own Unimplemented branch names the upgrade, and an embedder
// that never wired the adapter is in exactly the same position as one running
// a release from before the RPC existed.
var errStorageSchemaUnsupported = status.Error(codes.Unimplemented,
	"this deployment does not serve storage schema requests; it is running a release that predates them, or its embedder did not register the storage schema service")

// refuseStorageSchema records a storage-schema RPC arriving at an endpoint
// with no adapter, and returns the refusal. The caller's Unimplemented branch
// cannot distinguish the two causes the refusal names — an older release, or
// an embedder that registered nothing — but this deployment's own logs can:
// a release that predates the RPC never reaches this line, so a record of it
// here says the binary serves the RPC and the wiring is what is missing.
func (s *Server) refuseStorageSchema(ctx context.Context, rpc string, attrs ...any) error {
	s.logger.WarnContext(ctx, "refusing storage schema request: no storage schema service registered on this endpoint",
		append([]any{"rpc", rpc}, attrs...)...)
	return errStorageSchemaUnsupported
}

// Register registers the server on the given grpc.Server.
func (s *Server) Register(srv *grpc.Server) {
	ternv1.RegisterTernServer(srv, s)
}

func (s *Server) Health(ctx context.Context, req *ternv1.HealthRequest) (*ternv1.HealthResponse, error) {
	if err := s.client.Health(ctx); err != nil {
		// The caller only ever sees a sanitized Unavailable, so this log is the
		// only record of why a deployment stopped reporting healthy — without it
		// the control plane marks the deployment down with no attributable cause.
		if callerAbandonedHealthCheck(ctx) {
			s.logger.DebugContext(ctx, "tern health check abandoned by its caller", "error", err)
		} else {
			s.logger.WarnContext(ctx, "tern health check failed; reporting deployment unavailable to caller", "error", err)
		}
		return nil, status.Error(codes.Unavailable, "service unavailable")
	}
	return &ternv1.HealthResponse{Status: "ok"}, nil
}

// DriverCapacity reports the drivers this instance's live servers
// run, the ones of them that may hold a deferred cutover, and how many
// operations of one apply they run at once.
func (s *Server) DriverCapacity(ctx context.Context, req *ternv1.DriverCapacityRequest) (*ternv1.DriverCapacityResponse, error) {
	if s.driverCapacity == nil {
		s.logger.DebugContext(ctx, "driver capacity requested from an endpoint that does not report it")
		return nil, status.Error(codes.Unimplemented, "this endpoint does not report its driver capacity")
	}
	servers, err := s.driverCapacity.servers.ListLive(ctx)
	if err != nil {
		s.logger.WarnContext(ctx, "could not read the live servers; deferred applies sent to this deployment will be refused until it answers", "error", err)
		return nil, status.Error(codes.Unavailable, "driver capacity unavailable")
	}
	resp := &ternv1.DriverCapacityResponse{
		LiveServers:        int32(len(servers)),
		MaxDriversPerApply: int32(s.driverCapacity.maxDriversPerApply),
	}
	for _, server := range servers {
		resp.Drivers += int32(server.Drivers)
		resp.DeferredCutoverDrivers += int32(storage.DeferredCutoverDrivers(server.Drivers))
	}
	return resp, nil
}

// callerAbandonedHealthCheck reports whether a failed health check ended because
// the caller hung up rather than because the deployment is unhealthy. A control
// plane shutting down or dropping the connection teaches this side nothing, and
// the caller already records it.
//
// The request context is the signal, not the returned error: gRPC cancels the
// handler context when the client disconnects, so a real hangup always shows up
// here, while an error merely wrapping context.Canceled can come from a
// sub-context the check cancelled itself — a genuine failure that must stay at
// warn.
//
// An expired deadline is deliberately excluded: it means the health check itself
// outran the caller's budget, which is a genuine unhealthy signal, and this side
// is the only one that knows what the check was waiting on.
//
// A hangup landing after the check already failed for a real cause files that
// cause at debug. The signal is delayed rather than lost: the deployment is
// still unhealthy on the caller's next poll, which warns then.
func callerAbandonedHealthCheck(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.Canceled)
}

func (s *Server) PullSchema(ctx context.Context, req *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	resp, err := s.client.PullSchema(ctx, req)
	if err != nil {
		// A read the caller abandoned or ran out of budget for says nothing
		// about the target, so it is answered with the context's own status
		// rather than Internal. The caller owns that outcome and logs it once;
		// an Internal answer here would count every abandoned namespace read
		// as a data-plane failure.
		if ctxErr := ctx.Err(); ctxErr != nil {
			s.logger.DebugContext(ctx, "pull schema ended with its request context",
				"database", req.GetDatabase(), "environment", req.GetEnvironment(),
				"namespace", req.GetNamespace(), "context_error", ctxErr, "error", err)
			return nil, status.FromContextError(ctxErr).Err()
		}
		if missing, ok := engine.CallerMissingNamespace(err); ok {
			// The requested namespace does not exist, so every retry is refused
			// the same way. The status names the namespaces the target has; its
			// message is the refusal's own text when the engine worded one.
			s.logger.WarnContext(ctx, "pull schema refused: the requested namespace does not exist on the target",
				"database", req.GetDatabase(), "environment", req.GetEnvironment(), "namespace", missing.Namespace, "error", err)
			text := missing.Error()
			if refusal, ok := errors.AsType[*engine.PlanRefusedError](err); ok {
				text, _ = refusal.AuthoredText()
			}
			return nil, missingNamespaceStatusError(missing, text)
		}
		if refusal, ok := errors.AsType[*engine.PlanRefusedError](err); ok {
			// The target refused what the pull needs, and every retry meets the
			// same target. The caller reads the refusal's own text; the wraps
			// this server added and the refusal's cause can name the host, so
			// they stay in this log.
			s.logger.WarnContext(ctx, "pull schema refused; the caller is answered with the refusal's text",
				"database", req.GetDatabase(), "environment", req.GetEnvironment(), "error", err)
			text, _ := refusal.AuthoredText()
			return nil, status.Error(codes.FailedPrecondition, text)
		}
		return nil, status.Error(pullSchemaErrorCode(err), err.Error())
	}
	return resp, nil
}

func pullSchemaErrorCode(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	if errors.Is(err, ErrPullSchemaUnsupportedType) {
		return codes.Unimplemented
	}
	if errors.Is(err, ErrPullSchemaInvalidRequest) {
		return codes.InvalidArgument
	}
	return codes.Internal
}

func (s *Server) ResolveNamespaces(ctx context.Context, req *ternv1.ResolveNamespacesRequest) (*ternv1.ResolveNamespacesResponse, error) {
	resp, err := ResolveNamespacesWith(ctx, s.client, req)
	if err != nil {
		// UNIMPLEMENTED is left to mean a data plane that predates the RPC, so
		// the control plane can tell an upgrade from an engine that has no
		// answer: this data plane serves the RPC, and its engine declines.
		code := codes.Internal
		if errors.Is(err, ErrResolveNamespacesUnsupported) {
			code = codes.FailedPrecondition
		}
		return nil, status.Error(code, err.Error())
	}
	return resp, nil
}

func (s *Server) CompareSchemaFileChange(ctx context.Context, req *ternv1.CompareSchemaFileChangeRequest) (*ternv1.CompareSchemaFileChangeResponse, error) {
	resp, err := s.client.CompareSchemaFileChange(ctx, req)
	if err != nil {
		code := codes.Internal
		if errors.Is(err, ErrCompareSchemaFileChangeUnsupported) {
			code = codes.Unimplemented
		}
		return nil, status.Error(code, err.Error())
	}
	return resp, nil
}

func (s *Server) Plan(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	resp, err := s.client.Plan(ctx, req)
	if err != nil {
		return nil, s.planStatusError(ctx, req, err)
	}
	return resp, nil
}

// planStatusError maps a Plan or PlanDiff failure to its gRPC status. A plan
// the engine refused is the schema files' or the target's to fix, not a fault
// of this server, so it is FailedPrecondition, which callers do not alert on,
// and its message is the refusal's own text: the wraps this server added on
// the way out can name addresses and are logged here instead, and so is the
// cause of a refusal SchemaBot worded itself. The statements
// the refusal names in the schema files travel as a PlanRefusal detail, so the
// caller can point at each one. Any other failure is Internal and carries the
// whole error.
func (s *Server) planStatusError(ctx context.Context, req *ternv1.PlanRequest, err error) error {
	refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
	if !ok {
		return status.Error(codes.Internal, err.Error())
	}
	s.logger.WarnContext(ctx, "plan refused; the caller is answered with the refusal's text and the statements it names",
		"database", req.GetDatabase(), "environment", req.GetEnvironment(), "problems", len(refusal.Problems), "error", err)
	text, _ := refusal.AuthoredText()
	st, detailErr := ternconv.PlanRefusalStatus(text, refusal.Problems)
	if detailErr != nil {
		s.logger.WarnContext(ctx, "plan refusal answered with its text only; the caller cannot point at each statement",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "error", detailErr)
	}
	return st.Err()
}

func (s *Server) PlanDiff(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	resp, err := s.client.PlanDiff(ctx, req)
	if err != nil {
		return nil, s.planStatusError(ctx, req, err)
	}
	return resp, nil
}

func (s *Server) Apply(ctx context.Context, req *ternv1.ApplyRequest) (*ternv1.ApplyResponse, error) {
	resp, err := s.client.Apply(ctx, req)
	if err != nil {
		return nil, status.Error(applyErrorCode(err), err.Error())
	}
	return resp, nil
}

// applyErrorCode preserves engine retryability across the gRPC boundary for
// operator-driven dispatch.
func applyErrorCode(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	if !engine.IsRetryable(err) {
		return codes.FailedPrecondition
	}
	return codes.Internal
}

func (s *Server) Progress(ctx context.Context, req *ternv1.ProgressRequest) (*ternv1.ProgressResponse, error) {
	if err := requireApplyID(req.ApplyId); err != nil {
		return nil, err
	}
	resp, err := s.client.Progress(ctx, req)
	if err != nil {
		return nil, status.Error(progressErrorCode(err), err.Error())
	}
	return resp, nil
}

// BatchProgress answers Progress for several operations of one apply. A
// client that cannot batch is reported Unimplemented, which tells the caller
// to ask Progress once per operation.
func (s *Server) BatchProgress(ctx context.Context, req *ternv1.BatchProgressRequest) (*ternv1.BatchProgressResponse, error) {
	if err := requireApplyID(req.GetApplyId()); err != nil {
		return nil, err
	}
	batcher, ok := s.client.(BatchProgressClient)
	if !ok {
		s.logger.DebugContext(ctx, "batch progress requested from an endpoint whose client does not batch; the caller will ask once per operation",
			"apply_id", req.GetApplyId())
		return nil, status.Error(codes.Unimplemented, "this endpoint does not answer batch progress")
	}
	resp, err := batcher.BatchProgress(ctx, req)
	if err != nil {
		if errors.Is(err, ErrBatchProgressUnsupported) {
			s.logger.DebugContext(ctx, "batch progress requested for an apply whose client does not batch; the caller will ask once per operation",
				"apply_id", req.GetApplyId())
			return nil, status.Error(codes.Unimplemented, err.Error())
		}
		return nil, status.Error(progressErrorCode(err), err.Error())
	}
	return resp, nil
}

func (s *Server) Logs(ctx context.Context, req *ternv1.LogsRequest) (*ternv1.LogsResponse, error) {
	if err := requireApplyID(req.GetApplyId()); err != nil {
		return nil, err
	}
	resp, err := s.client.Logs(ctx, req)
	if err != nil {
		return nil, status.Error(applyLookupErrorCode(err), err.Error())
	}
	return resp, nil
}

// applyLookupErrorCode carries the difference between an apply that does not
// exist and a storage failure across the gRPC boundary, so a remote caller can
// branch on the status code the way an in-process caller branches on the
// sentinel.
func applyLookupErrorCode(err error) codes.Code {
	if errors.Is(err, storage.ErrApplyNotFound) {
		return codes.NotFound
	}
	if errors.Is(err, ErrLogsTargetNotInApply) {
		return codes.NotFound
	}
	if errors.Is(err, ErrLogsShardNotInApply) {
		return codes.NotFound
	}
	return codes.Internal
}

func (s *Server) Cutover(ctx context.Context, req *ternv1.CutoverRequest) (*ternv1.CutoverResponse, error) {
	if err := requireApplyID(req.ApplyId); err != nil {
		return nil, err
	}
	resp, err := s.client.Cutover(ctx, req)
	if err != nil {
		return nil, status.Error(cutoverErrorCode(err), err.Error())
	}
	return resp, nil
}

// applyOutOfScopeError is a control refused because its apply belongs to
// another database than the client's.
type applyOutOfScopeError struct{ error }

func (e applyOutOfScopeError) Unwrap() error { return e.error }

// cutoverErrorCode tells a remote caller apart a cutover the data plane
// refused from one it may have recorded. A missing apply and an apply of
// another database are refusals, so they get their own codes. Anything else
// stays Internal, which the caller reads as an unknown outcome, because a
// storage failure can come after the request was recorded.
func cutoverErrorCode(err error) codes.Code {
	var outOfScope applyOutOfScopeError
	if errors.As(err, &outOfScope) {
		return codes.FailedPrecondition
	}
	return applyLookupErrorCode(err)
}

func (s *Server) Stop(ctx context.Context, req *ternv1.StopRequest) (*ternv1.StopResponse, error) {
	if err := requireApplyID(req.ApplyId); err != nil {
		return nil, err
	}
	resp, err := s.client.Stop(ctx, req)
	if err != nil {
		return nil, status.Error(applyLookupErrorCode(err), err.Error())
	}
	return resp, nil
}

func (s *Server) Cancel(ctx context.Context, req *ternv1.CancelRequest) (*ternv1.CancelResponse, error) {
	if err := requireApplyID(req.ApplyId); err != nil {
		return nil, err
	}
	resp, err := s.client.Cancel(ctx, req)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return resp, nil
}

func (s *Server) Start(ctx context.Context, req *ternv1.StartRequest) (*ternv1.StartResponse, error) {
	if err := requireApplyID(req.ApplyId); err != nil {
		return nil, err
	}
	resp, err := s.client.Start(ctx, req)
	if err != nil {
		return nil, status.Error(applyLookupErrorCode(err), err.Error())
	}
	return resp, nil
}

func (s *Server) Revert(ctx context.Context, req *ternv1.RevertRequest) (*ternv1.RevertResponse, error) {
	if err := requireApplyID(req.ApplyId); err != nil {
		return nil, err
	}
	resp, err := s.client.Revert(ctx, req)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return resp, nil
}

func (s *Server) SkipRevert(ctx context.Context, req *ternv1.SkipRevertRequest) (*ternv1.SkipRevertResponse, error) {
	if err := requireApplyID(req.ApplyId); err != nil {
		return nil, err
	}
	resp, err := s.client.SkipRevert(ctx, req)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return resp, nil
}

func requireApplyID(applyID string) error {
	if applyID == "" {
		return status.Error(codes.InvalidArgument, "apply_id is required")
	}
	return nil
}
