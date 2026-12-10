package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	postgresengine "github.com/block/schemabot/pkg/engine/postgres"
	"github.com/block/schemabot/pkg/lint"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/proto/ternconv"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

const applyOperationKeyMaxLen = 255

// finalizerOperationKeySegment ends every group_finalizer key. The rollout
// projection and the claim query read the finalizer's scope back as the key in
// front of it (state.FinalizerFinalizesWork), so it is that package's constant.
const finalizerOperationKeySegment = state.GroupFinalizerKeySegment

// PlanRequest is the HTTP request body for POST /api/plan.
type PlanRequest struct {
	Database    string                         `json:"database"`
	Environment string                         `json:"environment"`
	Type        string                         `json:"type"` // database type; must match the server's configured type for the database
	SchemaFiles map[string]*ternv1.SchemaFiles `json:"schema_files"`
	Repository  string                         `json:"repository,omitempty"`
	PullRequest *int32                         `json:"pull_request,omitempty"`
	// HeadSHA is the PR HEAD SHA at the time the schema files were discovered.
	// Persisted on the plan record and used at apply-confirm time to detect the
	// cross-delivery race where HEAD advances between plan and confirm.
	// Optional — absent for non-webhook callers (e.g. CLI plan invocations without a PR).
	HeadSHA    *string `json:"head_sha,omitempty"`
	SchemaPath string  `json:"-"`
	// IgnoredNamespaces lists the namespaces the caller removed from
	// SchemaFiles per the config's ignore_namespaces, resolved for the
	// environment. Forwarded to the data plane so it can refuse engine shapes
	// that cannot honor the exclusion.
	IgnoredNamespaces []string `json:"ignored_namespaces,omitempty"`
	// IgnoreNamespaces is the config's ignore_namespaces resolved for the
	// environment, whether or not a schema directory matched an entry.
	// IgnoredNamespaces names only the entries that removed a directory, so
	// an entry whose directory is gone appears here alone.
	IgnoreNamespaces []string `json:"ignore_namespaces,omitempty"`
	// IgnoreTables lists the live tables the config's ignore_tables withholds
	// from the planner, so a table no schema file declares is not proposed for
	// DROP TABLE. Unlike ignored namespaces the exclusion cannot be expressed
	// by leaving files out of the request — the tables are on the target, not
	// in the repository — so the data plane applies it and reports what it
	// actually withheld through exempt_tables on the response.
	IgnoreTables []string `json:"ignore_tables,omitempty"`
	// DropTables lists live tables the config's drop_tables asks the planner
	// to drop although no schema file declares them, including tables the
	// engine otherwise skips by their names. Each entry is one exact table
	// name. Like IgnoreTables the tables are on the target, not in the
	// repository, so the data plane applies the list, and the stored plan
	// records it so every re-plan of the plan proposes the same drops.
	DropTables       []string `json:"drop_tables,omitempty"`
	DropHiddenTables []string `json:"drop_hidden_tables,omitempty"`

	// SourceTrusted is set by the GitHub webhook path after SchemaBot has
	// discovered the PR source itself. It is deliberately not JSON-decodable:
	// direct API clients cannot attest repo/path ownership.
	SourceTrusted bool `json:"-"`

	// GroupedExecution reports whether an apply of this plan will hand the
	// engine every ALTER at once or one table at a time. Engines predicting what
	// an apply will do to unfinished work already on the target need the
	// grouping the apply will actually run under; see engine.PlanRequest.
	GroupedExecution bool `json:"grouped_execution,omitempty"`

	// Target narrows the plan to one rollout member of the environment, named
	// by its target or by deployment/target. Empty plans the rollout primary,
	// the way every plan did before members could be selected. A narrowed plan
	// speaks for its one member only, so it never records stored check state.
	Target string `json:"target,omitempty"`

	// Shards narrows the plan to some of the shards it changes, as a canary
	// rollout's first step: an apply of it changes those shards alone, and
	// an apply of every shard finishes the rollout. A shard named here is that
	// shard of every namespace the plan changes it in. Empty plans every
	// shard together. Only an engine that applies a plan to some shards first
	// can be narrowed this way (engine.ShardSubsetApply), only for a database
	// with one target, and a narrowed plan never passes a check.
	Shards []string `json:"shards,omitempty"`

	// RendersRollout is the HTTP caller's capability flag: it reads the
	// response's rollout block and shows the operator what applies on every
	// member. It is not operator consent. POST /api/plan
	// refuses a rollout-wide plan of an environment with more than one member
	// without it (refusePlanRolloutUnrenderedByCaller). The webhook calls the
	// service in process and renders the rollout itself, so it never sets it.
	RendersRollout bool `json:"renders_rollout,omitempty"`

	// Restores are the tables a rollback plan restores from quarantine,
	// recorded on its stored plan. Only the rollback planner sets them.
	Restores rollbackRestores `json:"-"`

	// EmptyTables are the dropped tables a rollback plan creates again
	// without their rows, recorded on its stored plan so the plan keeps
	// saying so. Only the rollback planner sets them.
	EmptyTables map[string][]storage.PlanEmptyTable `json:"-"`
}

type unsupportedPullSchemaError struct {
	DatabaseType string
}

func (e *unsupportedPullSchemaError) Error() string {
	return fmt.Sprintf("pull schema is not supported for %s databases on this deployment", e.DatabaseType)
}

// unsupportedLintDialectError reports a pull request that asked for linting on
// a database whose dialect has no schema-shape audit. Failing the request is
// deliberate: silently returning zero violations would read as a clean audit.
type unsupportedLintDialectError struct {
	DatabaseType string
}

func (e *unsupportedLintDialectError) Error() string {
	return fmt.Sprintf("schema linting on pull is not supported for %s databases", e.DatabaseType)
}

// unlintablePulledTableError reports a pulled table entry whose DDL the schema
// linters cannot audit — it failed classification, or it is not a CREATE TABLE
// statement. Failing the request is deliberate: skipping the entry would
// silently turn the audit into a partial result.
type unlintablePulledTableError struct {
	Database  string
	Namespace string
	Table     string
	Detail    string
}

func (e *unlintablePulledTableError) Error() string {
	return fmt.Sprintf("lint pulled schema for database %q namespace %q: table %q %s", e.Database, e.Namespace, e.Table, e.Detail)
}

// databaseTypeMismatchError reports a request whose declared database type
// disagrees with the server's configured type for that database. The declared
// type is a caller assertion checked against server config — the one source
// of truth for the type vocabulary — so a mismatch is a caller defect (400),
// not a server failure.
type databaseTypeMismatchError struct {
	Database    string
	RequestType string
	ConfigType  string
}

func (e *databaseTypeMismatchError) Error() string {
	return fmt.Sprintf("database %q type %q does not match server config type %q", e.Database, e.RequestType, e.ConfigType)
}

// requestedRouteNotConfigured reports whether err means the request named a
// database or environment this server has no configuration for. Both are the
// same class of defect — the caller asked for a route that does not exist —
// so the handlers map them to 400 rather than a server failure.
func requestedRouteNotConfigured(err error) bool {
	var dbNotConfigured *DatabaseNotConfiguredError
	var envNotConfigured *EnvironmentNotConfiguredError
	return errors.As(err, &dbNotConfigured) || errors.As(err, &envNotConfigured)
}

// unconfiguredRouteMessage is the 400 body of a request that names a database
// or environment this server has no configuration for, sent under
// route_not_configured so the CLI prints it as the whole answer. It is the
// answer itself, without the step that found the miss, and it names where the right
// value is: the databases command for an unknown database, and the database's
// own environments for an unknown environment, so the caller picks one rather
// than guessing again.
func (s *Service) unconfiguredRouteMessage(err error) string {
	if envErr, ok := errors.AsType[*EnvironmentNotConfiguredError](err); ok {
		environments, listErr := s.config.DatabaseEnvironments(envErr.Database)
		if listErr != nil {
			s.logger.Warn("could not list the database's environments for the unconfigured environment answer; answering without them",
				"database", envErr.Database, "environment", envErr.Environment, "error", listErr)
			return fmt.Sprintf("database %q has no environment %q on this server. Use an environment this server configures for it.", envErr.Database, envErr.Environment)
		}
		return fmt.Sprintf("database %q has no environment %q on this server. Use one of its environments: %s.", envErr.Database, envErr.Environment, strings.Join(environments, ", "))
	}
	if dbErr, ok := errors.AsType[*DatabaseNotConfiguredError](err); ok {
		return fmt.Sprintf("database %q is not configured on this server. Run `schemabot databases` to list the configured ones.", dbErr.Database)
	}
	return err.Error()
}

// RemoteDeploymentUnavailableError carries routing metadata for remote
// schema change service availability failures so callers can render actionable
// operator-facing errors without parsing strings.
type RemoteDeploymentUnavailableError struct {
	Deployment string
	Target     string
	Err        error
}

func (e *RemoteDeploymentUnavailableError) Error() string {
	if e.Target == "" {
		return fmt.Sprintf("remote deployment %q unavailable: %v", e.Deployment, e.Err)
	}
	return fmt.Sprintf("remote deployment %q target %q unavailable: %v", e.Deployment, e.Target, e.Err)
}

func (e *RemoteDeploymentUnavailableError) Unwrap() error {
	return e.Err
}

// ternClientUnavailableError is a failure to build the client for a deployment
// that a later attempt can clear, such as a secrets backend call that failed.
// A deployment missing from the server configuration, a configuration entry
// that can never produce a client, and a resolution that panicked are not this
// error: no retry changes them. Every other build failure is treated as one a
// later attempt can clear, so a permanent failure is answered as retryable
// until it is given a marker of its own.
type ternClientUnavailableError struct {
	Deployment string
	Err        error
}

func (e *ternClientUnavailableError) Error() string {
	return fmt.Sprintf("client for deployment %q unavailable: %v", e.Deployment, e.Err)
}

func (e *ternClientUnavailableError) Unwrap() error {
	return e.Err
}

// ternClientFailure classifies a failure to build the client for deployment.
// Only a failure a later attempt can clear is marked as unavailable, so the
// plan and apply handlers answer it with a retryable 503. The other failures
// keep their own handling.
func ternClientFailure(deployment string, err error) error {
	if ternClientFailureIsPermanent(err) {
		return err
	}
	return &ternClientUnavailableError{Deployment: deployment, Err: err}
}

// ternClientFailureIsPermanent reports whether a client build failure repeats
// on every attempt: the deployment is missing from the server configuration,
// its configuration can never produce a client, or the resolution panicked.
func ternClientFailureIsPermanent(err error) bool {
	return errors.Is(err, errTernDeploymentNotConfigured) ||
		errors.Is(err, errTernClientConfig) ||
		errors.Is(err, errTernClientPanicked)
}

// engineUnavailableTarget reports whether err means the schema change engine
// behind a deployment could not be reached, because its remote data plane did
// not answer or because its client could not be built. It names the
// deployment, and the target when one is known, for the server log.
func engineUnavailableTarget(err error) (deployment, target string, ok bool) {
	if remote, found := errors.AsType[*RemoteDeploymentUnavailableError](err); found {
		return remote.Deployment, remote.Target, true
	}
	if client, found := errors.AsType[*ternClientUnavailableError](err); found {
		return client.Deployment, "", true
	}
	return "", "", false
}

// RemotePlanRefusalError is a remote data plane declining to plan the declared
// schema, answered as FailedPrecondition, which the data plane sends only for
// an engine's plan refusal. Its text is the refusal's own, without the gRPC
// framing, so the pull request reads the same explanation a local refusal
// gives. It wraps the status, so the status code and the statements the
// refusal names still read through it.
type RemotePlanRefusalError struct {
	Err error
}

func (e *RemotePlanRefusalError) Error() string { return planRefusalReason(e.Err) }

func (e *RemotePlanRefusalError) Unwrap() error { return e.Err }

// handlePullSchema handles POST /api/pull requests.
func (s *Service) handlePullSchema(w http.ResponseWriter, r *http.Request) {
	var req apitypes.PullSchemaRequest
	if err := decodeStrictJSONBody(r, &req); err != nil {
		s.writeBodyDecodeError(w, err)
		return
	}
	req.Database = storage.CanonicalKey(req.Database)
	req.Environment = storage.CanonicalKey(req.Environment)
	req.Type = storage.CanonicalKey(req.Type)
	req.App = storage.CanonicalKey(strings.TrimSpace(req.App))

	if req.App != "" && req.Database != "" {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "database and app both select the database. Set exactly one")
		return
	}
	if req.Database == "" && req.App == "" {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "database or app is required")
		return
	}
	if req.Environment == "" {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "environment is required")
		return
	}
	if _, err := pullCatalogDetail(req.CatalogDetail); err != nil {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
		return
	}

	// Spend the caller's budget once the request is well-formed and before
	// either selector resolves, so a malformed request costs nothing while
	// every request that puts the server to work is counted. A request naming
	// a database this server does not route — or an app no database declares —
	// still spends budget: route resolution is server-side work, and a client
	// looping on unresolvable names is exactly the runaway the budget exists
	// to bound.
	if !s.checkPullCallerBudget(w, r, req.Database, req.App, req.Environment) {
		return
	}

	// App is an alternate selector, not an additional filter: resolving it to
	// a database here means everything downstream — the target budget, routing,
	// authorization of the route — sees the same request shape either way. The
	// resolution itself was paid for by the caller budget above, so cycling
	// through unresolvable apps is bounded exactly like cycling through
	// unknown database names.
	if req.App != "" {
		database, err := s.config.withDatabaseSnapshot().DatabaseForApp(req.App)
		if err != nil {
			s.logger.Warn("pull schema rejected for unresolvable app", "app", req.App, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
			return
		}
		req.Database = database
	}

	// The target budget is keyed on the resolved database, so a by-app pull
	// and a by-name pull of the same database drain one shared bucket rather
	// than each selector minting its own.
	if !s.checkPullTargetBudget(w, r, req.Database, req.Environment) {
		return
	}

	// The budget ends the reads before the server-wide write timeout does, so
	// a pull that cannot finish answers 504 instead of running on after its
	// answer can no longer be delivered.
	ctx, cancel := context.WithTimeout(r.Context(), s.pullBudget)
	defer cancel()
	resp, err := s.ExecutePullSchema(ctx, req)
	if err != nil {
		if callerAbandonedRequest(r.Context(), err) {
			s.logger.Warn("pull schema abandoned: the caller closed the request before the pull finished",
				"database", req.Database, "environment", req.Environment, "error", err)
			return
		}
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
			s.logger.Error("pull schema did not finish within its budget",
				"database", req.Database, "environment", req.Environment, "budget", s.pullBudget, "error", err)
			s.writeError(w, http.StatusGatewayTimeout, pullBudgetExceededMessage(req.Database, req.Environment, s.pullBudget))
			return
		}
		if typeMismatchErr, ok := errors.AsType[*databaseTypeMismatchError](err); ok {
			s.logger.Warn("pull schema rejected for mismatched database type", "database", req.Database, "environment", req.Environment, "request_type", typeMismatchErr.RequestType, "config_type", typeMismatchErr.ConfigType)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
			return
		}
		if requestedRouteNotConfigured(err) {
			s.logger.Warn("pull schema rejected for unconfigured database route", "database", req.Database, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeRouteNotConfigured, s.unconfiguredRouteMessage(err))
			return
		}
		if unselectedErr, ok := errors.AsType[*UnselectedPullNamespaceError](err); ok {
			s.logger.Warn("pull schema rejected for namespaces no targets entry selects", "database", req.Database, "environment", req.Environment, "namespaces", unselectedErr.Namespaces, "selectable_namespaces", unselectedErr.Selectable)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
			return
		}
		if unsupportedErr, ok := errors.AsType[*unsupportedPullSchemaError](err); ok {
			s.logger.Warn("pull schema rejected for unsupported database type", "database", req.Database, "environment", req.Environment, "type", unsupportedErr.DatabaseType)
			s.writeError(w, http.StatusNotImplemented, err.Error())
			return
		}
		if lintDialectErr, ok := errors.AsType[*unsupportedLintDialectError](err); ok {
			s.logger.Warn("pull schema lint rejected for unsupported dialect", "database", req.Database, "environment", req.Environment, "type", lintDialectErr.DatabaseType)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
			return
		}
		if unlintableErr, ok := errors.AsType[*unlintablePulledTableError](err); ok {
			s.logger.Warn("pull schema lint rejected unlintable pulled table", "database", req.Database, "environment", req.Environment, "namespace", unlintableErr.Namespace, "table", unlintableErr.Table, "detail", unlintableErr.Detail)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
			return
		}
		if unavailableErr, ok := errors.AsType[*RemoteDeploymentUnavailableError](err); ok {
			s.logger.Error("pull schema failed because remote deployment is unavailable",
				"database", req.Database,
				"environment", req.Environment,
				"deployment", unavailableErr.Deployment,
				"target", unavailableErr.Target,
				"error", err)
			s.writeErrorCode(w, http.StatusServiceUnavailable, apitypes.ErrCodeEngineUnavailable, pullUnavailableMessage(req.Database, req.Environment))
			return
		}
		// A namespace the target does not have is the caller's to correct, and
		// no retry changes the answer, so it is a 404 that names the namespaces
		// to ask for rather than a failure the caller is told to retry.
		if missing, ok := engine.CallerMissingNamespace(err); ok {
			s.logger.Warn("pull schema rejected for a namespace the target does not have",
				"database", req.Database, "environment", req.Environment, "namespace", missing.Namespace,
				"available_count", len(missing.Available), "error", err)
			s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeNotFound, missingPullNamespaceMessage(req.Database, missing))
			return
		}
		// A refusal, such as a target reached through a transaction-mode
		// pooler, is the request's answer: every retry meets the same target,
		// so it is the owner's to fix and is answered with its own text.
		if text, ok := authoredPlanFailureText(err); ok {
			s.logger.Warn("pull schema rejected", "database", req.Database, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "pull schema failed: "+text)
			return
		}
		s.logger.Error("pull schema failed", "database", req.Database, "environment", req.Environment, "error", err)
		s.writeError(w, http.StatusInternalServerError, pullFailureMessage(req.Database, req.Environment))
		return
	}

	s.writeJSON(w, http.StatusOK, resp)
}

// ExecutePullSchema resolves a configured database route and fetches its live schema.
func (s *Service) ExecutePullSchema(ctx context.Context, req apitypes.PullSchemaRequest) (*apitypes.PullSchemaResponse, error) {
	ctx, span := otel.Tracer("schemabot").Start(ctx, "ExecutePullSchema",
		trace.WithAttributes(
			attribute.String("database", req.Database),
			attribute.String("environment", req.Environment),
			attribute.String("type", req.Type),
		),
	)
	defer span.End()

	// The member set is read once and everything below works from that read: the
	// primary is its first member (explicit deployment_order when set, otherwise
	// alphabetical), the route ExecutePlan resolves and the deployment
	// createStoredApply records, and every other member is pulled from the same
	// list, so a config reloaded mid-pull cannot pair one placement's primary
	// with another's members.
	targets, err := s.config.ResolveDatabaseTargets(req.Database, req.Environment)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "resolve target")
		return nil, fmt.Errorf("resolve target for %s/%s: %w", req.Database, req.Environment, err)
	}
	if len(targets) == 0 {
		err := fmt.Errorf("database %q environment %q resolved no deployments", req.Database, req.Environment)
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "resolve target")
		return nil, fmt.Errorf("resolve target for %s/%s: %w", req.Database, req.Environment, err)
	}
	resolvedTarget := targets[0]
	if req.Type != "" && req.Type != resolvedTarget.DatabaseType {
		typeErr := &databaseTypeMismatchError{Database: req.Database, RequestType: req.Type, ConfigType: resolvedTarget.DatabaseType}
		span.RecordError(typeErr)
		span.SetStatus(otelcodes.Error, "type mismatch")
		return nil, typeErr
	}
	dialect := schema.DialectForDatabaseType(resolvedTarget.DatabaseType)
	if req.Lint && !pullLintSupported(dialect) {
		lintErr := &unsupportedLintDialectError{DatabaseType: resolvedTarget.DatabaseType}
		span.RecordError(lintErr)
		span.SetStatus(otelcodes.Error, "lint dialect unsupported")
		return nil, lintErr
	}
	namespaces, err := pullNamespaces(dialect, req.Namespaces)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "invalid namespaces")
		return nil, err
	}
	if err := requireSelectablePullNamespaces(req, targets, namespaces); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "unselected namespaces")
		return nil, err
	}
	catalogDetail, err := pullCatalogDetail(req.CatalogDetail)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "invalid catalog detail")
		return nil, err
	}

	planning, err := s.config.MemberPlanningFor(req.Database, req.Environment)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "resolve member planning")
		return nil, fmt.Errorf("resolve member planning for %s/%s: %w", req.Database, req.Environment, err)
	}

	// An environment whose targets each hold their own schema has no one target
	// whose schema is the environment's, so every member is pulled: each
	// namespace comes from the first member holding it, and each member is
	// reported with how it differs.
	// Members expected to hold the same schema are not compared: pulling them
	// would cost one round trip per member to learn what the deployments
	// contract already asserts, and any difference there is drift for the
	// review-time rollup to block on, not divergence for a pull to describe.
	var merged *ternv1.PullSchemaResponse
	var members []*apitypes.TargetDivergence
	if planning == PlanIndependent {
		merged, members, err = s.pullRolloutMembers(ctx, req, targets, namespaces, catalogDetail)
	} else {
		s.logger.Debug("pull reads only the primary target; this environment's members are expected to hold the same schema",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", resolvedTarget.Deployment,
			"target", resolvedTarget.Target)
		merged, err = s.pullTargetSchema(ctx, req, resolvedTarget, namespaces, catalogDetail)
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "pull schema failed")
		return nil, err
	}

	span.SetAttributes(attribute.Int("table_count", int(merged.TableCount)))
	s.logger.Info("ExecutePullSchema: pull schema response",
		"database", merged.Database,
		"type", merged.Type,
		"environment", merged.Environment,
		"table_count", merged.TableCount,
		"namespace_count", len(merged.Namespaces),
		"member_target_count", len(members),
	)

	httpResp := pullSchemaResponseFromProto(merged)
	// Echo the database's app identifier whether the request selected it by
	// name or by app, so callers joining on the app never need a second
	// lookup. The proto carries no app: it is config metadata, not tern's.
	if dbConfig, ok := s.config.DatabaseConfigs()[req.Database]; ok {
		httpResp.App = dbConfig.App
	}
	httpResp.Targets = members
	if req.Lint {
		if err := lintPulledNamespaces(httpResp, dialect); err != nil {
			span.RecordError(err)
			span.SetStatus(otelcodes.Error, "lint pulled schema")
			return nil, err
		}
	}
	return httpResp, nil
}

// pullLintSupported reports whether a dialect has a schema-shape audit for
// pulled tables: Spirit's linters for the MySQL family, the PostgreSQL audit
// in pkg/lint for PostgreSQL.
func pullLintSupported(dialect schema.Dialect) bool {
	return dialect == schema.DialectMySQL || dialect == schema.DialectPostgres
}

// lintPulledNamespaces runs the schema-shape linters (primary key types,
// charsets, and other properties of the schema itself) over every pulled table
// and attaches the violations to each namespace, using the same linter config
// a plan uses. A pull carries no proposed change, so the diff-based linters a
// plan also runs (unsafe drops, invisible-index-before-drop) never apply here:
// a clean pull audit says the existing schema is well-shaped, not that any
// particular change to it is safe. Results are sorted for a stable response
// body regardless of table iteration order.
func lintPulledNamespaces(resp *apitypes.PullSchemaResponse, dialect schema.Dialect) error {
	linter := lint.New()
	for name, ns := range resp.Namespaces {
		results, err := lintPulledTables(linter, dialect, resp.Database, name, ns.Tables)
		if err != nil {
			return err
		}
		violations := make([]*apitypes.LintViolationResponse, 0, len(results))
		for _, r := range results {
			violations = append(violations, &apitypes.LintViolationResponse{
				Message:    r.Message,
				Table:      r.Table,
				Column:     r.Column,
				Linter:     r.Linter,
				Severity:   r.Severity,
				Suggestion: r.Suggestion,
			})
		}
		sort.Slice(violations, func(i, j int) bool {
			if violations[i].Table != violations[j].Table {
				return violations[i].Table < violations[j].Table
			}
			if violations[i].Column != violations[j].Column {
				return violations[i].Column < violations[j].Column
			}
			if violations[i].Linter != violations[j].Linter {
				return violations[i].Linter < violations[j].Linter
			}
			return violations[i].Message < violations[j].Message
		})
		ns.Lint = violations
	}
	return nil
}

// lintPulledTables audits one namespace's tables with the dialect's linter.
// Every pulled table entry must be a table definition the audit covers in
// full; an entry of another kind would go unlinted and turn the audit into a
// partial result, so it fails the request as an unlintablePulledTableError.
func lintPulledTables(linter *lint.Linter, dialect schema.Dialect, database, namespace string, tables map[string]string) ([]lint.Result, error) {
	switch dialect {
	case schema.DialectPostgres:
		results, err := linter.LintPostgresSchema(tables)
		if unlintable, ok := errors.AsType[*lint.UnlintableTableError](err); ok {
			return nil, &unlintablePulledTableError{
				Database:  database,
				Namespace: namespace,
				Table:     unlintable.Table,
				Detail:    unlintable.Detail,
			}
		}
		if err != nil {
			return nil, fmt.Errorf("lint pulled schema for database %q namespace %q: %w", database, namespace, err)
		}
		return results, nil
	case schema.DialectMySQL:
		// Spirit's linters silently pass over statement kinds other than
		// CREATE TABLE, so the kind is checked up front.
		for tableName, tableDDL := range tables {
			stmtType, _, err := ddl.ClassifyStatement(tableDDL)
			if err != nil {
				return nil, &unlintablePulledTableError{
					Database:  database,
					Namespace: namespace,
					Table:     tableName,
					Detail:    fmt.Sprintf("cannot be classified: %v", err),
				}
			}
			if stmtType != ddl.StatementCreateTable {
				return nil, &unlintablePulledTableError{
					Database:  database,
					Namespace: namespace,
					Table:     tableName,
					Detail:    fmt.Sprintf("is a %s statement, expected CREATE TABLE", stmtType),
				}
			}
		}
		results, err := linter.LintSchema(tables)
		if err != nil {
			return nil, fmt.Errorf("lint pulled schema for database %q namespace %q: %w", database, namespace, err)
		}
		return results, nil
	default:
		return nil, fmt.Errorf("lint pulled schema for database %q namespace %q: no schema audit for dialect %q", database, namespace, dialect)
	}
}

func pullNamespaces(dialect schema.Dialect, namespaces []string) ([]string, error) {
	if len(namespaces) == 0 {
		return []string{""}, nil
	}
	result := make([]string, 0, len(namespaces))
	seenOutput := make(map[string]struct{}, len(namespaces))
	for _, namespace := range namespaces {
		if strings.TrimSpace(namespace) != namespace || namespace == "" {
			return nil, operatorMessagef("pull namespace %q must be non-empty and contain no leading or trailing whitespace", namespace)
		}
		if strings.Contains(namespace, "..") || strings.ContainsAny(namespace, `/\`) {
			return nil, operatorMessagef("pull namespace %q must be a single path component", namespace)
		}
		if schema.HasNamespaceEnvironmentPlaceholder(namespace) {
			return nil, operatorMessagef("pull namespace %q must be a concrete live namespace. Resolve {env} or $ENV before calling pull", namespace)
		}
		if schema.IsReservedPullNamespaceForDialect(dialect, namespace) {
			return nil, operatorMessagef("pull namespace %q is reserved and cannot be pulled", namespace)
		}
		if _, ok := seenOutput[namespace]; ok {
			return nil, operatorMessagef("duplicate pull namespace %q", namespace)
		}
		seenOutput[namespace] = struct{}{}
		result = append(result, namespace)
	}
	return result, nil
}

func pullCatalogDetail(detail string) (ternv1.PullCatalogDetail, error) {
	switch detail {
	case "", "basic":
		return ternv1.PullCatalogDetail_PULL_CATALOG_DETAIL_BASIC, nil
	case "detailed":
		return ternv1.PullCatalogDetail_PULL_CATALOG_DETAIL_DETAILED, nil
	default:
		return ternv1.PullCatalogDetail_PULL_CATALOG_DETAIL_BASIC, fmt.Errorf("catalog_detail %q must be basic or detailed", detail)
	}
}

func mergePullSchemaResponse(merged, resp *ternv1.PullSchemaResponse, requestedNamespace string) error {
	if resp == nil {
		return fmt.Errorf("pull schema response is empty")
	}
	if requestedNamespace != "" {
		if len(resp.Namespaces) != 1 {
			return fmt.Errorf("pull namespace %q returned %d namespaces, but 1 was expected", requestedNamespace, len(resp.Namespaces))
		}
		for responseNamespace, pulled := range resp.Namespaces {
			if responseNamespace != requestedNamespace {
				return fmt.Errorf("pull namespace %q returned namespace %q", requestedNamespace, responseNamespace)
			}
			if _, ok := merged.Namespaces[responseNamespace]; ok {
				return fmt.Errorf("pull schema response contains duplicate namespace %q", responseNamespace)
			}
			merged.Namespaces[responseNamespace] = pulled
		}
		merged.TableCount += resp.TableCount
		return nil
	}
	for responseNamespace, pulled := range resp.Namespaces {
		if _, ok := merged.Namespaces[responseNamespace]; ok {
			return fmt.Errorf("pull schema response contains duplicate namespace %q", responseNamespace)
		}
		merged.Namespaces[responseNamespace] = pulled
	}
	merged.TableCount += resp.TableCount
	return nil
}

// ApplyRequest is the HTTP request body for POST /api/apply.
type ApplyRequest struct {
	PlanID         string            `json:"plan_id"`
	Environment    string            `json:"environment"`
	Options        map[string]string `json:"options,omitempty"`
	Caller         string            `json:"caller,omitempty"`          // Identity of the caller (e.g., "cli:user@host")
	InstallationID int64             `json:"installation_id,omitempty"` // GitHub App installation ID (for PR comment tracking)
	// Target narrows the apply to one rollout member, named by its target or
	// by deployment/target. Empty applies the whole rollout.
	Target string `json:"target,omitempty"`
	// RendersRollout is the HTTP caller's capability flag: it shows the
	// operator the plan every rollout member runs. It is not operator consent;
	// see apitypes.ApplyRequest.RendersRollout.
	RendersRollout bool `json:"renders_rollout,omitempty"`
	// ShowsRestores is the HTTP caller's capability flag: it showed the
	// operator the tables the rollback plan restores from quarantine; see
	// apitypes.ApplyRequest.ShowsRestores.
	ShowsRestores bool `json:"shows_restores,omitempty"`
	// Override is the reason to ask for a freeze override when a freeze
	// refuses the apply; see apitypes.ApplyRequest.Override.
	Override string `json:"override,omitempty"`
	// LockID names the database lock row the caller holds for this apply; see
	// apitypes.ApplyRequest.LockID. Apply creation refuses the apply when that
	// row is no longer the lock held on the plan's database, so an apply sent
	// under a lock released before the server read it does not run with no
	// lock. Absent, the apply records whatever lock is held, or none.
	LockID *int64 `json:"lock_id,omitempty"`
	// freezeOverride is the approved override request that admitted this
	// apply, set by the server after the change gates and never by a caller.
	freezeOverride *storage.FreezeOverrideRequest
	// restoresFromQuarantine is set by ExecuteApply, which restores the
	// tables a rollback plan restores from quarantine before it stores the
	// apply. The trusted enqueue path leaves it unset and refuses such a plan.
	restoresFromQuarantine bool
	// viaHTTP is set by POST /api/apply, the one entry point whose caller has
	// to say it rendered the rollout. The webhook and the trusted enqueue path
	// call the service in process and leave it unset.
	viaHTTP bool
	// ExpectedLockOwner and ExpectedPendingPlanID are internal webhook guards;
	// direct API callers cannot assert a lock intent through JSON.
	ExpectedLockOwner     string `json:"-"`
	ExpectedPendingPlanID string `json:"-"`
	// ConfirmedMemberWork is an internal webhook guard, set only by a pull
	// request apply that checked every other target's statements, execution
	// modes and unsafe verdicts against the round whose comment disclosed each
	// target's direct and unsafe changes under that target: the comment an
	// apply-confirm was given against, or the one the apply command posted. Without it, apply
	// creation refuses another target's direct-execution change, and an unsafe
	// change the primary plan does not carry: no other caller confirms them.
	// Direct API callers cannot assert it through JSON.
	ConfirmedMemberWork bool `json:"-"`
	// RepositoryDropTables is the trusted PR configuration before adding the
	// command's one-time drops. A drop listed in both still gates the PR.
	RepositoryDropTables []string `json:"-"`
}

// handlePlan handles POST /api/plan requests.
func (s *Service) handlePlan(w http.ResponseWriter, r *http.Request) {
	var req PlanRequest
	if err := decodeStrictJSONBody(r, &req); err != nil {
		s.writeBodyDecodeError(w, err)
		return
	}
	req.Database = storage.CanonicalKey(req.Database)
	req.Environment = storage.CanonicalKey(req.Environment)
	req.Type = storage.CanonicalKey(req.Type)
	req.Repository = storage.CanonicalKey(req.Repository)

	if req.Database == "" {
		s.writeError(w, http.StatusBadRequest, "database is required")
		return
	}
	if req.Environment == "" {
		s.writeError(w, http.StatusBadRequest, "environment is required")
		return
	}
	if req.Type == "" {
		s.writeError(w, http.StatusBadRequest, "type is required")
		return
	}
	if warning, err := validateSchemaFiles(req.SchemaFiles); err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	} else if warning != "" {
		s.logger.Warn("plan request has empty schema files", "warning", warning, "database", req.Database)
	}
	// The same rule schemabot.yaml is held to, so a request that reaches the
	// API without passing through a config parser cannot carry an entry the
	// data plane would read differently from the caller, such as a pattern
	// that does not compile.
	if err := schema.ValidateIgnoreTables(req.IgnoreTables); err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	// drop_tables entries are exact table names only, checked by the same
	// rule the engine indexes them with, so a malformed entry fails here
	// rather than at a data plane that may read it differently.
	if _, err := engine.NewDroppedTables(req.DropTables); err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	// The overlap is a plan refusal the repository fixes in schemabot.yaml, so
	// it is answered as every other refusal is, 422 schema_refused.
	if err := refuseDropTablesAlsoIgnored(req.DropTables, req.IgnoreTables); err != nil {
		if !s.refusedSchema(w, req, err) {
			s.writeError(w, http.StatusBadRequest, err.Error())
		}
		return
	}

	// Planning stages a change against a specific database and reads its live
	// schema, so it takes the same per-database authorization as apply.
	if !s.authorizeDirectWrite(w, r, "plan", req.Database, req.Environment) {
		return
	}

	if err := s.refusePlanRolloutUnrenderedByCaller(req); err != nil {
		if _, ok := errors.AsType[*RolloutUnrenderedError](err); ok {
			s.logger.Warn("plan rejected: the caller does not render the plan of every rollout member",
				"database", req.Database, "environment", req.Environment, "repository", req.Repository, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "plan rejected: "+err.Error())
			return
		}
		if requestedRouteNotConfigured(err) {
			s.logger.Warn("plan rejected for unconfigured database route", "database", req.Database, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeRouteNotConfigured, s.unconfiguredRouteMessage(err))
			return
		}
		s.logger.Error("plan failed: the environment's rollout members did not resolve, so the rollout rendering check refuses the plan",
			"database", req.Database, "environment", req.Environment, "repository", req.Repository, "error", err)
		s.writeError(w, http.StatusInternalServerError, planFailureMessage(req.Database, req.Environment, err))
		return
	}

	ctx, cancel := s.extendOperatorWriteDeadline(w, r, s.planBudget)
	defer cancel()
	primaryPlan, resp, err := s.ExecutePlanProto(ctx, req)
	if err != nil {
		if callerAbandonedRequest(r.Context(), err) {
			s.logger.Warn("plan abandoned: the caller closed the request before the plan finished",
				"database", req.Database, "environment", req.Environment, "repository", req.Repository, "error", err)
			return
		}
		if planBudgetExceeded(ctx) {
			s.writePlanBudgetExceeded(w, req, err)
			return
		}
		if _, refused := errors.AsType[*PRSchemaAdmissionError](err); refused {
			s.writeError(w, http.StatusConflict, err.Error())
			return
		}
		if typeMismatchErr, ok := errors.AsType[*databaseTypeMismatchError](err); ok {
			s.logger.Warn("plan rejected for mismatched database type", "database", req.Database, "environment", req.Environment, "request_type", typeMismatchErr.RequestType, "config_type", typeMismatchErr.ConfigType)
			s.writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if requestedRouteNotConfigured(err) {
			s.logger.Warn("plan rejected for unconfigured database route", "database", req.Database, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeRouteNotConfigured, s.unconfiguredRouteMessage(err))
			return
		}
		if NamespacePlacementRefused(err) {
			s.logger.Warn("plan rejected for namespace placement the targets entries and schema files disagree on", "database", req.Database, "environment", req.Environment, "error", err)
			s.writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		// A plan proposing drops in namespaces the target's entry does not
		// select is refused the same way on every retry until the configuration,
		// the schema files or the planning deployment changes, so it is the
		// request's answer rather than a server fault. A drop check that
		// stopped on a schema file that would not parse is answered 422
		// schema_refused below, since the same files stop it the same way. A
		// drop check that failed for any other reason stays a server error:
		// SchemaBot failed to perform the check, which says nothing about the
		// request.
		if _, ok := errors.AsType[*UnselectedTableDropError](err); ok {
			s.logger.Warn("plan rejected for proposing drops in namespaces the target's entry does not select", "database", req.Database, "environment", req.Environment, "error", err)
			s.writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if _, ok := errors.AsType[*ShardNarrowingError](err); ok {
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
			return
		}
		if _, ok := errors.AsType[*RolloutMemberSelectionError](err); ok {
			s.logger.Warn("plan rejected for a target that names no single rollout member", "database", req.Database, "environment", req.Environment, "selector", req.Target, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
			return
		}
		if _, ok := errors.AsType[*SourcePolicyError](err); ok {
			s.writeErrorCode(w, http.StatusForbidden, apitypes.ErrCodeSourcePolicyDenied, rejectionMessage("plan", apitypes.ErrCodeSourcePolicyDenied, err))
			return
		}
		if _, ok := errors.AsType[*DropTablesInUseError](err); ok {
			s.writeErrorCode(w, http.StatusConflict, apitypes.ErrCodeActiveApplyExists, rejectionMessage("plan", apitypes.ErrCodeActiveApplyExists, err))
			return
		}
		if deployment, target, ok := engineUnavailableTarget(err); ok {
			s.logger.Error("plan failed because the schema change engine is unavailable",
				"database", req.Database, "environment", req.Environment, "repository", req.Repository,
				"deployment", deployment, "target", target, "error", err)
			s.writeErrorCode(w, http.StatusServiceUnavailable, apitypes.ErrCodeEngineUnavailable, planUnavailableMessage(req.Database, req.Environment))
			return
		}
		if s.refusedSchema(w, req, err) {
			return
		}
		PlanFailureLog(s.logger, err)("plan failed", "database", req.Database, "environment", req.Environment, "repository", req.Repository, "error", err)
		s.writeError(w, http.StatusInternalServerError, planFailureMessage(req.Database, req.Environment, err))
		return
	}

	// An apply of a rollout runs on every member, so the plan an operator
	// reviews before it describes every member, not only the primary.
	// A plan that cannot say what an apply of it refuses fails, rather than
	// returning an empty refusal list that reads as nothing being refused. The
	// error says which step failed.
	rollout, err := s.planRollout(ctx, req, primaryPlan, resp)
	if err != nil {
		if callerAbandonedRequest(r.Context(), err) {
			s.logger.Warn("plan abandoned: the caller closed the request before the rollout's members were planned",
				"database", req.Database, "environment", req.Environment, "repository", req.Repository, "plan_id", resp.PlanID, "error", err)
			return
		}
		if planBudgetExceeded(ctx) {
			s.writePlanBudgetExceeded(w, req, err)
			return
		}
		if s.refusedSchema(w, req, err) {
			return
		}
		PlanFailureLog(s.logger, err)("plan failed: the rollout's member plans could not be completed", "database", req.Database, "environment", req.Environment, "repository", req.Repository, "plan_id", resp.PlanID, "error", err)
		s.writeError(w, http.StatusInternalServerError, planRolloutFailureMessage(req.Database, req.Environment, err))
		return
	}
	// A budget that runs out while members are being diffed fails the rollout
	// above. This check covers a budget that ran out after the rollout
	// returned, so the freeze and running-apply lookups below never run on
	// an expired plan.
	if planBudgetExceeded(ctx) {
		s.writePlanBudgetExceeded(w, req, ctx.Err())
		return
	}
	resp.Rollout = rollout
	// The freeze lookup shares the plan's budget, so a slow freeze store
	// cannot hold the finished plan past the write deadline. A lookup the
	// budget ends leaves the freezes off, which the apply checks again.
	resp.Freezes = s.planResponseFreezes(ctx, req.Database, req.Environment, req.Repository, resp)
	// The running-apply lookup shares the plan's budget; one that fails
	// leaves the notice off.
	s.AnnotatePlanRunningApply(ctx, req, resp)

	s.writeJSON(w, http.StatusOK, resp)
}

// ExecutePlan executes a plan request via the Tern client, stores the result,
// and returns the plan response. This is the shared implementation used by both
// the HTTP handler and the webhook handler.
func (s *Service) ExecutePlan(ctx context.Context, req PlanRequest) (*apitypes.PlanResponse, error) {
	_, resp, err := s.ExecutePlanProto(ctx, req)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// ExecutePlanProto runs a plan and returns both the plan proto of the member it
// plans (the primary, or for a narrowed plan the member it names) and its API
// projection. The proto is the baseline the review-time
// drift rollup compares deployments against, so it is exposed alongside the API
// response rather than reconstructed from storage.
func (s *Service) ExecutePlanProto(ctx context.Context, req PlanRequest) (*ternv1.PlanResponse, *apitypes.PlanResponse, error) {
	ctx, span := otel.Tracer("schemabot").Start(ctx, "ExecutePlan",
		trace.WithAttributes(
			attribute.String("database", req.Database),
			attribute.String("environment", req.Environment),
			attribute.String("type", req.Type),
		),
	)
	defer span.End()

	// Every plan attempt is counted exactly once, here, whatever path it
	// leaves by: it counts as a success only once its response is stored.
	planStart := time.Now()
	deployment := ""
	status := "error"
	defer func() {
		metrics.RecordPlan(ctx, req.Repository, req.Database, deployment, req.Environment, status)
		metrics.RecordPlanDuration(ctx, time.Since(planStart), req.Repository, req.Database, deployment, req.Environment, status)
	}()

	if warning, err := validateSchemaFiles(req.SchemaFiles); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "invalid schema files")
		return nil, nil, err
	} else if warning != "" {
		s.logger.Warn("plan request has empty schema files", "warning", warning, "database", req.Database)
	}

	var err error
	req, err = req.withHiddenTableDrops()
	if err != nil {
		return nil, nil, err
	}
	resolvedTarget, narrowedTo, err := s.planMember(req)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "resolve target")
		return nil, nil, fmt.Errorf("resolve target for %s/%s: %w", req.Database, req.Environment, err)
	}
	deployment = resolvedTarget.Deployment
	if req.Type != resolvedTarget.DatabaseType {
		typeErr := &databaseTypeMismatchError{Database: req.Database, RequestType: req.Type, ConfigType: resolvedTarget.DatabaseType}
		span.RecordError(typeErr)
		span.SetStatus(otelcodes.Error, "type mismatch")
		return nil, nil, typeErr
	}
	prInt := 0
	if req.PullRequest != nil {
		prInt = int(*req.PullRequest)
	}
	trustedSchemaPath := ""
	if req.SourceTrusted {
		trustedSchemaPath = req.SchemaPath
	}
	// Source policy checks only apply to SchemaBot-discovered PR sources. Direct
	// operator/API plans remain available through the existing endpoint access
	// model until the dedicated auth layer is added. The check runs before
	// namespace placement, so a plan whose source the policy denies is
	// reported, counted and logged as a source policy block rather than as
	// whatever placement defect its files also carry.
	if !req.SourceTrusted {
		s.logger.Debug("skipping source policy for direct plan request",
			"database", req.Database,
			"environment", req.Environment,
			"repository", req.Repository,
			"pull_request", prInt)
	} else {
		if err := s.config.AuthorizePlanSource(PlanSourcePolicyRequest{
			Database:    req.Database,
			Repository:  req.Repository,
			PullRequest: prInt,
			SchemaPath:  trustedSchemaPath,
		}); err != nil {
			reason := sourcePolicyReason(err)
			span.RecordError(err)
			span.SetStatus(otelcodes.Error, "source policy")
			metrics.RecordSourcePolicyBlock(ctx, "plan", req.Database, req.Environment, reason)
			s.logger.Warn("plan blocked by source policy",
				"database", req.Database,
				"environment", req.Environment,
				"repository", req.Repository,
				"pull_request", prInt,
				"schema_path", req.SchemaPath,
				"reason", reason,
				"error", err)
			return nil, nil, fmt.Errorf("source policy: %w", err)
		}
	}

	// Every declared namespace must be held by some rollout member, on every
	// plan of the environment and not only a pull request review, so a lone
	// target selecting a subset cannot report a clean plan that leaves the rest
	// planned nowhere.
	targets, err := s.config.ResolveDatabaseTargets(req.Database, req.Environment)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "resolve targets")
		return nil, nil, fmt.Errorf("resolve targets for %s/%s: %w", req.Database, req.Environment, err)
	}
	if err := requireNamespaceCoverage(req, targets); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "namespace coverage")
		return nil, nil, err
	}
	if err := refuseShardNarrowingOfRollout(req, targets, narrowedTo); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "shard narrowing")
		s.logger.Warn("plan refused: its shard narrowing does not fit the environment's rollout",
			"database", req.Database, "environment", req.Environment, "repository", req.Repository,
			"pull_request", req.PullRequest, "shards", req.Shards, "narrowed_to", narrowedTo,
			"rollout_targets", len(targets), "error", err)
		return nil, nil, err
	}
	// The planned member (the primary, or for a narrowed plan the member it
	// names) plans, and its plan row records, only the namespaces its targets
	// entry selects. req is this call's copy, so narrowing it here leaves the
	// caller's request, which the other members are planned from, untouched.
	plannedSchemaFiles, err := memberSchemaFiles(req, resolvedTarget)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "select namespaces")
		return nil, nil, err
	}
	if len(resolvedTarget.Namespaces) > 0 {
		s.logger.Info("plan covers only the namespaces its rollout member's targets entry selects: the primary's, or for a narrowed plan the named member's",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", deployment,
			"target", resolvedTarget.Target,
			"narrowed_to", narrowedTo,
			"repository", req.Repository,
			"namespaces", resolvedTarget.Namespaces,
			"declared_namespace_count", len(req.SchemaFiles))
	}
	unselected := unselectedNamespaces(req.SchemaFiles, resolvedTarget)
	declaredSchemaFiles := req.SchemaFiles
	req.SchemaFiles = plannedSchemaFiles

	client, err := s.TernClient(deployment, req.Environment)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "tern client")
		return nil, nil, fmt.Errorf("database %q (%s): %w", req.Database, req.Environment, ternClientFailure(deployment, err))
	}

	directExecution, err := s.config.DirectExecutionPolicyFor(req.Database, req.Environment, resolvedTarget.DatabaseType)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "direct execution policy")
		return nil, nil, fmt.Errorf("resolve direct_execution policy for database %q environment %q: %w", req.Database, req.Environment, err)
	}
	ternReq := &ternv1.PlanRequest{
		Database:          req.Database,
		Type:              resolvedTarget.DatabaseType,
		SchemaFiles:       req.SchemaFiles,
		Repository:        req.Repository,
		Environment:       req.Environment,
		Target:            resolvedTarget.Target,
		SchemaPath:        trustedSchemaPath,
		IgnoredNamespaces: req.IgnoredNamespaces,
		IgnoreNamespaces:  req.IgnoreNamespaces,
		// The namespaces the planned member's entry (the primary's, or for a
		// narrowed plan the named member's) leaves to other targets, so an
		// engine that diffs the whole target as one unit refuses rather than
		// planning their live tables as drops.
		UnselectedNamespaces:      unselected,
		SelectedNamespaces:        resolvedTarget.Namespaces,
		ReportUnmanagedNamespaces: true,
		IgnoreTables:              req.IgnoreTables,
		DropTables:                req.DropTables,
		// Always stated, never left absent: absence tells the data plane the
		// caller predates the grouping choice, and this caller has made one.
		GroupedExecution: new(req.GroupedExecution),
		// The verdict on a statement the engine refuses belongs to this
		// server's configuration, wherever the statement runs. A data plane
		// resolving an opaque target has no registration for the database to
		// read a policy from, so an unstated one leaves it blocked there.
		DirectExecution: tern.DirectExecutionPolicyProto(directExecution),
		NarrowToShards:  storage.NormalizeShardNarrowing(req.Shards),
	}
	if req.PullRequest != nil {
		ternReq.PullRequest = *req.PullRequest
	}
	if req.HeadSHA != nil {
		ternReq.HeadSha = *req.HeadSHA
	}

	s.logger.Info("ExecutePlan: planning on target",
		"database", req.Database,
		"type", resolvedTarget.DatabaseType,
		"deployment", deployment,
		"target", resolvedTarget.Target,
		"is_remote", client.IsRemote(),
		"schema_file_count", len(req.SchemaFiles),
	)
	if len(req.IgnoredNamespaces) > 0 {
		// The desired state is deliberately partial: the caller withheld these
		// namespaces per the config's ignore_namespaces. Recorded so an operator
		// tracing "why does this plan not touch namespace X" finds the answer in
		// server logs.
		s.logger.Info("plan request excludes ignored namespaces",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", deployment,
			"repository", req.Repository,
			"ignored_namespaces", req.IgnoredNamespaces,
		)
	}
	if len(req.IgnoreTables) > 0 {
		// The live-schema view is deliberately partial: the config withholds
		// these tables from the planner. Recorded so an operator tracing "why
		// does this plan not touch table X" finds the answer in server logs.
		s.logger.Info("plan request withholds live tables named by ignore_tables",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", deployment,
			"repository", req.Repository,
			"ignore_tables", req.IgnoreTables,
		)
	}
	if len(req.DropTables) > 0 {
		s.logger.Info("plan request asks to drop live tables named by drop_tables",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", deployment,
			"repository", req.Repository,
			"drop_tables", req.DropTables,
		)
	}
	if err := refuseDropTablesAlsoIgnored(req.DropTables, req.IgnoreTables); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "drop_tables entry also ignored")
		return nil, nil, err
	}
	if err := s.refuseDropsOfUnsettledApplyWorkTables(ctx, req.Database, resolvedTarget.DatabaseType, req.Environment, req.DropTables); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "drop_tables working table in use")
		return nil, nil, err
	}

	ctx, err = s.withPRSchemaPlanAdmission(ctx, client, req.Repository, int(ternReq.PullRequest), ternReq.HeadSha)
	if err != nil {
		return nil, nil, err
	}
	resp, err := planWithHiddenDropSupport(ctx, client, ternReq, req.DropHiddenTables)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "plan failed")
		planFailureAttrs := []any{
			"database", req.Database,
			"type", resolvedTarget.DatabaseType,
			"deployment", deployment,
			"target", resolvedTarget.Target,
			"environment", req.Environment,
			"repository", req.Repository,
			"pull_request", prInt,
			"endpoint", client.Endpoint(),
			"is_remote", client.IsRemote(),
			"error", err,
		}
		switch {
		case isPlanRefusal(err):
			s.logger.Warn("ExecutePlan: engine refused the plan; it plans once the change the refusal names is made to the schema files or the target", planFailureAttrs...)
		case planStopped(ctx, err):
			s.logger.Debug("ExecutePlan: client.Plan ended because the plan stopped; its caller reports the stop", planFailureAttrs...)
		default:
			s.logger.Error("ExecutePlan: client.Plan failed", planFailureAttrs...)
		}
		if client.IsRemote() && grpcstatus.Code(err) == grpccodes.Unavailable {
			return nil, nil, &RemoteDeploymentUnavailableError{
				Deployment: deployment,
				Target:     resolvedTarget.Target,
				Err:        err,
			}
		}
		if client.IsRemote() && grpcstatus.Code(err) == grpccodes.FailedPrecondition {
			return nil, nil, &RemotePlanRefusalError{Err: err}
		}
		return nil, nil, err
	}
	span.SetAttributes(attribute.String("plan_id", resp.PlanId), attribute.Int("change_count", len(resp.Changes)))

	s.logger.Info("ExecutePlan: plan response",
		"plan_id", resp.PlanId,
		"change_count", len(resp.Changes),
	)
	for _, ch := range resp.Changes {
		for _, tc := range ch.TableChanges {
			s.logger.Info("ExecutePlan: table change",
				"table", tc.TableName,
				"change_type", tc.ChangeType.String(),
				"ddl_len", len(tc.Ddl),
			)
		}
	}

	// A plan the control plane refuses is counted as an error, never as a
	// success, so the plan is recorded as a success only once both refusals
	// have passed it.
	if err := s.refuseDropsOfWithheldTables(req, resp, deployment); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "withheld table drops")
		return nil, nil, err
	}
	s.reportDropTablesNotPlanned(req, resp, deployment)
	if err := s.refuseDropsOfUnselectedTables(req, declaredSchemaFiles, unselected, resolvedTarget, resp.Changes, resp.Shards); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "unselected namespace drops")
		return nil, nil, err
	}

	hiddenDrops, err := hiddenTableDropReport(req.DropHiddenTables, []DeploymentPlanDiff{{
		Deployment: deployment, Target: resolvedTarget.Target, Engine: resp.Engine,
		Changes: resp.Changes, Shards: resp.Shards, UnmatchedDropTables: resp.UnmatchedDropTables,
	}}, req.Shards)
	if err != nil {
		return nil, nil, err
	}

	s.normalizeExecutionVerdicts(resp, req.Database, deployment)

	route := storedPlanRoute{
		DatabaseType:     resolvedTarget.DatabaseType,
		Deployment:       deployment,
		Target:           resolvedTarget.Target,
		DirectExecution:  resolvedDirectExecution(directExecution),
		NarrowedTo:       narrowedTo,
		NarrowedToShards: storage.NormalizeShardNarrowing(req.Shards),
	}
	if err := refuseUnrunnablePlanShardNarrowing(req, resp, route); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "shard narrowing")
		s.logger.Warn("plan refused: an apply could not run it on the shards it is narrowed to",
			"database", req.Database, "environment", req.Environment, "deployment", deployment,
			"target", resolvedTarget.Target, "repository", req.Repository, "pull_request", prInt,
			"plan_id", resp.PlanId, "shards", route.NarrowedToShards,
			"applies_shard_subsets", resp.GetAppliesShardSubsets(), "error", err)
		return nil, nil, err
	}
	if client.IsRemote() {
		if err := s.refuseOversizedApplyRequest(req, resp.PlanId, resp.Changes, resp.Shards, route); err != nil {
			span.RecordError(err)
			span.SetStatus(otelcodes.Error, "apply request over the size limit")
			return nil, nil, err
		}
	}
	if err := s.storePlanResponse(ctx, req, resp, route); err != nil {
		return nil, nil, err
	}

	planResp := planResponseFromProto(resp)
	// The plan names its database and that database's type: a client renders
	// the plan's statements under the type's dialect, and without one it has
	// no parser to format them with (UX-14).
	planResp.Database = req.Database
	planResp.DatabaseType = resolvedTarget.DatabaseType
	planResp.HiddenTableDrops = hiddenDrops
	planResp.UnmatchedDropTables = withoutHiddenDropNames(planResp.UnmatchedDropTables, req.DropHiddenTables)
	// Record the rollout member this plan was created against (the primary, or
	// for a narrowed plan the member it names) so the review-time drift rollup
	// can verify the baseline still maps to that member at rollup time. Both halves are needed: one deployment can address several
	// targets, so the deployment alone does not identify the member.
	planResp.Deployment = deployment
	planResp.Target = resolvedTarget.Target
	planResp.SelectedNamespaces = slices.Clone(resolvedTarget.Namespaces)
	planResp.NarrowedTo = narrowedTo
	planResp.NarrowedToShards = route.NarrowedToShards
	planResp.KeepNarrowedShards()
	status = "success"
	return resp, planResp, nil
}

// planMember resolves the rollout member a plan is made against: the member
// the request's target selector names, or the rollout primary when it names
// none. narrowedTo is the member's MemberID when the selection leaves other
// members of the rollout out, and empty when the plan speaks for the whole
// rollout.
func (s *Service) planMember(req PlanRequest) (member routing.ExecutionTarget, narrowedTo string, err error) {
	if req.Target == "" {
		member, err = s.config.ResolvePrimaryDatabaseTarget(req.Database, req.Environment)
		return member, "", err
	}
	member, narrows, err := s.resolveRolloutMember(req.Database, req.Environment, req.Target)
	if err != nil {
		return routing.ExecutionTarget{}, "", err
	}
	if !narrows {
		s.logger.Info("plan target names the environment's only rollout member; the plan speaks for the whole rollout",
			"database", req.Database,
			"environment", req.Environment,
			"repository", req.Repository,
			"selector", req.Target,
			"deployment", member.Deployment,
			"target", member.Target)
		return member, "", nil
	}
	s.logger.Info("plan narrowed to one rollout member; the plan speaks for that member only",
		"database", req.Database,
		"environment", req.Environment,
		"repository", req.Repository,
		"selector", req.Target,
		"deployment", member.Deployment,
		"target", member.Target)
	return member, member.MemberID(), nil
}

// normalizeExecutionVerdicts normalizes a whole plan response, for the paths
// that hold one. A nil response is a no-op so callers that may not have reached
// a planner do not have to guard the call themselves.
func (s *Service) normalizeExecutionVerdicts(resp *ternv1.PlanResponse, database, deployment string) {
	if resp == nil {
		return
	}
	s.normalizePlanExecutionVerdicts(resp.Changes, resp.Shards, database, deployment)
}

// normalizePlanExecutionVerdicts validates every table change's execution-mode
// verdict against its closed vocabulary — empty (executable), "blocked", or
// "direct" — before the plan is stored or returned. The verdict crosses the
// wire as a free-form string and everything except "blocked" executes as the
// engine's default path downstream, so a value this build does not recognize
// (a skewed remote planner, a newer plan contract) must fail closed rather
// than run.
//
// It takes the plan's parts rather than a response because not every path that
// stores a plan holds one: a member planned against its own live schema arrives
// from the non-persisting diff RPC, and its changes reach storage through the
// same shared writer. Normalizing there is what keeps the vocabulary enforced
// once for every plan row, whichever RPC produced it.
func (s *Service) normalizePlanExecutionVerdicts(changes []*ternv1.SchemaChange, shards []*ternv1.ShardPlan, database, deployment string) {
	for _, change := range changes {
		if change == nil {
			continue
		}
		for _, tc := range change.TableChanges {
			s.normalizeExecutionVerdict(tc, database, deployment)
		}
	}
	for _, shard := range shards {
		if shard == nil {
			continue
		}
		for _, tc := range shard.Changes {
			s.normalizeExecutionVerdict(tc, database, deployment)
		}
	}
}

func (s *Service) normalizeExecutionVerdict(tc *ternv1.TableChange, database, deployment string) {
	if tc == nil || recognizedExecutionMode(tc.ExecutionMode) {
		return
	}
	s.logger.Warn("plan response carried an unrecognized execution-mode verdict; the change will be blocked",
		"database", database,
		"deployment", deployment,
		"table", tc.TableName,
		"execution_mode", tc.ExecutionMode,
	)
	// The quoted verdict is planner output, so the reason is neutralized like
	// any other cause an engine composes from text it did not write.
	tc.ModeReason = engine.SanitizeBlockedCause(fmt.Sprintf("planner returned execution-mode verdict %q, which this SchemaBot build does not recognize. The change is blocked because SchemaBot cannot tell how the statement would run. Upgrade SchemaBot, then plan again", tc.ExecutionMode))
	tc.ExecutionMode = engine.ExecutionModeBlocked
}

// recognizedExecutionMode reports whether mode is in the closed execution-mode
// vocabulary: empty (the engine executes the statement on its default path),
// blocked, or direct.
func recognizedExecutionMode(mode string) bool {
	return mode == "" ||
		strings.EqualFold(mode, engine.ExecutionModeBlocked) ||
		strings.EqualFold(mode, engine.ExecutionModeDirect)
}

// storedPlanRoute is what a stored plan row is stamped with beyond the request:
// the member the plan was produced for, and — for a member planned against its
// own live schema — the primary plan it was produced alongside.
type storedPlanRoute struct {
	DatabaseType string
	Deployment   string
	Target       string

	// PrimaryPlanIdentifier names the primary plan of this member's review
	// round. Empty for the primary plan itself and for every plan of an
	// environment whose members all run it.
	PrimaryPlanIdentifier string

	// DirectExecution is the policy this route's execution verdicts were
	// judged under, stamped on the row so the apply that runs them runs under
	// the same one. Nil records nothing, which reads back at admission as a
	// plan whose policy the configuration still decides — so a producer that
	// resolved an answer states it, disabled included, and only a producer
	// with no answer to give leaves this unset.
	DirectExecution *storage.DirectExecutionPolicy

	// NarrowedTo is the MemberID of the one rollout member a narrowed plan was
	// made for, stamped on the row so apply creation can hold the plan to that
	// member. Empty for a plan of the whole rollout.
	NarrowedTo string

	// NarrowedToShards names, sorted, the shards a plan narrowed to some of
	// its shards was made for, stamped on the row so apply creation changes
	// those shards alone. Empty for a plan of every shard.
	NarrowedToShards []string
}

// refuseDropsOfWithheldTables refuses a plan that proposes dropping a table the
// request asked to withhold. Every path that turns a PlanRequest into a stored
// plan runs it, the rollback re-plan included: a rollback is planned against
// the same target by the same data plane, so a build that discards the
// exclusion answers it the same way, and the refusal is only worth anything
// where the plan would otherwise be stored and surfaced for review.
//
// A configured entry that withheld nothing is ordinarily a typo, a case
// mismatch, or a stale entry for a table that no longer exists — the table it
// names is fully reconciled, so it is surfaced as a warning rather than letting
// the config imply an exclusion that is not happening.
//
// A plan that proposes dropping a table the config withholds is something
// else: a planner that honored the config never sees that table, so the
// exclusion reached a data plane that did not apply it. That is a build that
// predates the field and discarded it, or one that predates pattern entries
// and read a pattern as a literal table name. The check matches the drops
// against the whole config, with the same matcher the engines withhold by, so
// it holds for either, and letting such a plan through would turn a reviewed
// exclusion into the drop it was written to prevent.
func (s *Service) refuseDropsOfWithheldTables(req PlanRequest, resp *ternv1.PlanResponse, deployment string) error {
	ignored, err := engine.NewIgnoredTables(req.IgnoreTables)
	if err != nil {
		return fmt.Errorf("check the plan from deployment %q against ignore_tables: %w", deployment, err)
	}
	if ignored.Empty() {
		return nil
	}
	var prInt int
	if req.PullRequest != nil {
		prInt = int(*req.PullRequest)
	}
	unmatched := ignored.Unmatched(withheldTablesFromProto(resp.ExemptTables))
	unmatched, redundant := splitEntriesSkippedByNaming(unmatched, resp.ExemptTables)
	if len(redundant) > 0 {
		s.logger.Info("ignore_tables entries name tables the planner already skips by their names; the entries are not needed",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", deployment,
			"repository", req.Repository,
			"pull_request", prInt,
			"redundant_entries", redundant,
		)
	}
	if len(unmatched) > 0 {
		s.logger.Warn("ignore_tables entries matched no live table and withheld nothing",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", deployment,
			"repository", req.Repository,
			"pull_request", prInt,
			"unmatched_entries", unmatched,
		)
	}
	return s.refuseWithheldDrops(req, ignored, deployment, resp.Changes, resp.Shards)
}

// refuseWithheldDrops refuses a plan or diff whose namespace or per-shard
// changes drop a table ignored withholds. A rollout member's diff runs it too:
// the member's diff becomes its stored plan, so a member planned by a data
// plane that did not apply the exclusion would otherwise stage the drop the
// primary's plan was refused for.
func (s *Service) refuseWithheldDrops(req PlanRequest, ignored engine.IgnoredTables, deployment string, changes []*ternv1.SchemaChange, shards []*ternv1.ShardPlan) error {
	dropped := plannedDropsWithheldBy(changes, shards, ignored)
	if len(dropped) == 0 {
		return nil
	}
	var prInt int
	if req.PullRequest != nil {
		prInt = int(*req.PullRequest)
	}
	s.logger.Error("plan proposes dropping tables that ignore_tables withholds",
		"database", req.Database,
		"environment", req.Environment,
		"deployment", deployment,
		"repository", req.Repository,
		"pull_request", prInt,
		"tables", dropped,
	)
	upgrade := "Upgrade that deployment to a build that supports ignore_tables"
	if ignored.HasPatterns() {
		upgrade = "Upgrade that deployment to a build that supports ignore_tables patterns"
	}
	if len(dropped) == 1 {
		return operatorMessagef(
			"the plan from deployment %q proposes dropping %q, which ignore_tables withholds. That deployment's planner did not apply the exclusion, so the plan is refused rather than reviewed as a drop. %s",
			deployment, dropped[0], upgrade)
	}
	return operatorMessagef(
		"the plan from deployment %q proposes dropping %s, which ignore_tables withholds. That deployment's planner did not apply the exclusion, so the plan is refused rather than reviewed as drops. %s",
		deployment, quotedTableList(dropped), upgrade)
}

// reportDropTablesNotPlanned logs when the data plane planned as if the request
// carried no drop_tables: an entry the plan does not drop is still disclosed
// as a table the planner skips by its name, which a planner that read the list
// would have dropped instead. That is a build that predates the field and
// discarded it. The plan is not refused, because the table is left in place
// and stays disclosed, the outcome the repository had before it asked for the
// drop; the warning tells an operator why the drop is missing.
//
// An entry the plan neither drops nor skips names no live table, ordinarily
// because the drop already landed and the entry is stale, or because of a
// typo. It plans nothing, so it is logged at Info for an operator tracing why
// a listed table was not dropped.
func (s *Service) reportDropTablesNotPlanned(req PlanRequest, resp *ternv1.PlanResponse, deployment string) {
	ignored := dropTablesEntriesStillSkipped(req.DropTables, resp.Changes, resp.Shards, resp.ExemptTables)
	var prInt int
	if req.PullRequest != nil {
		prInt = int(*req.PullRequest)
	}
	if unmatched := dropTablesEntriesUnmatched(req.DropTables, ignored, resp.Changes, resp.Shards); len(unmatched) > 0 {
		s.logger.Info("drop_tables entries name no live table, so the plan drops nothing for them; remove the entries once their drops have landed",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", deployment,
			"repository", req.Repository,
			"pull_request", prInt,
			"unmatched_entries", unmatched,
		)
	}
	if len(ignored) == 0 {
		return
	}
	s.logger.Warn("plan does not drop drop_tables entries that the planner still skips by their names; the deployment's planner did not apply drop_tables, so those tables stay in place",
		"database", req.Database,
		"environment", req.Environment,
		"deployment", deployment,
		"repository", req.Repository,
		"pull_request", prInt,
		"ignored_entries", ignored,
	)
}

// quotedTableList renders table names for an operator-facing message, quoted
// so a name with a space or a trailing character reads as one name.
func quotedTableList(names []string) string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, fmt.Sprintf("%q", name))
	}
	return strings.Join(quoted, ", ")
}

// resolvedDirectExecution renders a policy the configuration resolved into the
// form the plan row records. A resolver that returned nothing means no grant
// was in force, and the plan records that as a disabled policy rather than as
// nothing: a row holding nothing is read as one written before the column
// existed and sends admission back to the configuration, which is exactly the
// drift this record exists to remove.
//
// This is for producers that ran the resolver. A producer carrying a policy
// forward from somewhere else passes it through unchanged, so a source that
// itself recorded nothing stays recorded as nothing.
func resolvedDirectExecution(policy *storage.DirectExecutionPolicy) *storage.DirectExecutionPolicy {
	if policy == nil {
		return &storage.DirectExecutionPolicy{Enabled: false}
	}
	return policy
}

func (s *Service) storePlanResponse(ctx context.Context, req PlanRequest, resp *ternv1.PlanResponse, route storedPlanRoute) error {
	return s.storePlan(ctx, req, resp.PlanId, resp.Changes, resp.Shards, route)
}

// storePlan writes one plan row for a single rollout member: the changes and
// shards that member would run, stamped with the member's own route and the
// request's PR context. It is the one place a plan row is built, so the primary
// member's plan and a non-primary member's independently produced plan
// are stored identically and are indistinguishable to everything downstream.
//
// planIdentifier is the plan's external identifier — minted by the planner for
// the primary, minted here for a member whose plan came from the non-persisting
// diff RPC.
//
// An identifier that is already stored is not an error: a re-plan of unchanged
// content re-stores the same plan, and the row already there is that plan. It is
// held to this member's route, though (keepStoredPlanOnRoute).
func (s *Service) storePlan(ctx context.Context, req PlanRequest, planIdentifier string, changes []*ternv1.SchemaChange, shards []*ternv1.ShardPlan, route storedPlanRoute) error {
	if planIdentifier == "" {
		return fmt.Errorf("store plan for database %s deployment %q target %q: plan has no identifier", req.Database, route.Deployment, route.Target)
	}
	s.normalizePlanExecutionVerdicts(changes, shards, req.Database, route.Deployment)
	storedPlan, err := planRow(req, planIdentifier, changes, shards, route)
	if err != nil {
		return err
	}
	// An identifier the planner supplied can already name a stored row when a
	// plan is delivered twice, or when the planner stored the row itself, and
	// re-storing it keeps that row rather than failing. A member's identifier is
	// minted here per call, so it never collides and this only ever forgives the
	// supplied kind.
	_, err = s.storage.Plans().Create(ctx, storedPlan)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, storage.ErrPlanIDExists):
		return s.keepStoredPlanOnRoute(ctx, storedPlan)
	default:
		return fmt.Errorf("store plan %s: %w", planIdentifier, err)
	}
}

// planRow builds the plan row storePlan writes for one rollout member. An
// apply is dispatched from this row, so it is also what the apply request a
// plan would produce is measured from (refuseOversizedApplyRequest).
func planRow(req PlanRequest, planIdentifier string, changes []*ternv1.SchemaChange, shards []*ternv1.ShardPlan, route storedPlanRoute) (*storage.Plan, error) {
	prInt := 0
	if req.PullRequest != nil {
		prInt = int(*req.PullRequest)
	}
	trustedSchemaPath := ""
	if req.SourceTrusted {
		trustedSchemaPath = req.SchemaPath
	}
	headSHA := ""
	if req.HeadSHA != nil {
		headSHA = *req.HeadSHA
	}
	namespaces, err := protoChangesToNamespaces(changes, req.SchemaFiles)
	if err != nil {
		return nil, fmt.Errorf("convert plan namespaces: %w", err)
	}
	storedShards, err := protoShardPlansToStorage(shards)
	if err != nil {
		return nil, fmt.Errorf("convert plan shards: %w", err)
	}
	storedPlan := &storage.Plan{
		PlanIdentifier:        planIdentifier,
		Database:              req.Database,
		DatabaseType:          route.DatabaseType,
		Deployment:            route.Deployment,
		Target:                route.Target,
		Repository:            req.Repository,
		PullRequest:           prInt,
		SchemaPath:            trustedSchemaPath,
		Environment:           req.Environment,
		SchemaFiles:           protoToSchemaFiles(req.SchemaFiles),
		Namespaces:            namespaces,
		Shards:                storedShards,
		HeadSHA:               headSHA,
		PrimaryPlanIdentifier: route.PrimaryPlanIdentifier,
		DirectExecution:       route.DirectExecution,
		NarrowedTo:            route.NarrowedTo,
		NarrowedToShards:      route.NarrowedToShards,
		CreatedAt:             time.Now(),
	}
	storedPlan.RecordRestores(req.Restores)
	storedPlan.RecordEmptyTables(req.EmptyTables)
	storedPlan.RecordIgnoreTables(req.IgnoreTables)
	if len(req.DropHiddenTables) > 0 && len(storedPlan.Namespaces) == 0 {
		for namespace := range req.SchemaFiles {
			storedPlan.Namespaces[namespace] = &storage.NamespacePlanData{}
		}
		if len(storedPlan.Namespaces) == 0 {
			storedPlan.Namespaces["default"] = &storage.NamespacePlanData{}
		}
	}
	storedPlan.RecordDropTables(req.DropTables)
	storedPlan.RecordHiddenTableDrops(req.DropHiddenTables)
	return storedPlan, nil
}

// keepStoredPlanOnRoute holds the row already stored under a plan's identifier
// to the rollout member the service planned it for.
//
// A planner sharing this storage, such as a local client or a target router
// serving this server's own requests, stores the row for a plan with changes
// before the service does, stamped with the route it knows: the database it was
// configured with as the deployment, the target it resolved, and no narrowing.
// The service keeps that row, so the row has to name the member: an apply finds
// the primary target among the rollout's members by the plan's deployment and
// target, and a row stamped with anything else reads as a member with no stored
// plan, refused after the operator has confirmed. The row of a plan narrowed to
// one member also has to record the narrowing, since that is what holds an
// apply of the plan to that member rather than letting it run across the
// rollout.
//
// A row for another database or environment is not this plan at all, and a row
// that already records a different narrowing was held to other members; either
// fails the plan rather than being taken for it.
func (s *Service) keepStoredPlanOnRoute(ctx context.Context, plan *storage.Plan) error {
	plans := s.storage.Plans()
	existing, err := plans.Get(ctx, plan.PlanIdentifier)
	if err != nil {
		return fmt.Errorf("load plan %s already stored under its identifier: %w", plan.PlanIdentifier, err)
	}
	if existing == nil {
		return fmt.Errorf("plan %s was reported as already stored, but no row carries its identifier", plan.PlanIdentifier)
	}
	if existing.Database != plan.Database || existing.Environment != plan.Environment {
		return fmt.Errorf("plan %s for database %q environment %q collides with a stored plan for database %q environment %q",
			plan.PlanIdentifier, plan.Database, plan.Environment, existing.Database, existing.Environment)
	}
	if storedNarrowingConflicts(existing.NarrowedTo, plan.NarrowedTo) {
		s.logger.Error("plan refused: the row already stored under its identifier records a different narrowing, so it is not this plan",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment,
			"narrowed_to", plan.NarrowedTo, "stored_narrowed_to", existing.NarrowedTo)
		return fmt.Errorf("plan %s narrowed to %q collides with a stored plan narrowed to %q. Plan again", plan.PlanIdentifier, plan.NarrowedTo, existing.NarrowedTo)
	}
	// The data plane records the shard narrowing on the row it stores, so a row
	// recording another is a different plan under the same identifier, and is
	// never restamped into this one.
	if shardsNarrowingConflicts(existing.NarrowedToShards, plan.NarrowedToShards) {
		s.logger.Error("plan refused: the row already stored under its identifier records a different shard narrowing, so it is not this plan",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment,
			"narrowed_to_shards", plan.NarrowedToShards, "stored_narrowed_to_shards", existing.NarrowedToShards)
		return fmt.Errorf("plan %s narrowed to shards %v collides with a stored plan narrowed to shards %v. Plan again", plan.PlanIdentifier, plan.NarrowedToShards, existing.NarrowedToShards)
	}
	if existing.Deployment == plan.Deployment && existing.Target == plan.Target && existing.NarrowedTo == plan.NarrowedTo {
		return nil
	}
	s.logger.Info("plan row stored by the planner names a different route; restamping it with the rollout member it was planned for",
		"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment,
		"stored_deployment", existing.Deployment, "stored_target", existing.Target, "stored_narrowed_to", existing.NarrowedTo,
		"deployment", plan.Deployment, "target", plan.Target, "narrowed_to", plan.NarrowedTo)
	if err := plans.UpdateRoute(ctx, plan.PlanIdentifier, plan.Deployment, plan.Target, plan.NarrowedTo); err != nil {
		return fmt.Errorf("restamp plan %s with its rollout member: %w", plan.PlanIdentifier, err)
	}
	return nil
}

// storedNarrowingConflicts reports whether a row already stored under a plan's
// identifier records a narrowing other than the one the plan was made under. A
// row with no narrowing is the planner's own write and takes the plan's. A row
// with one was already held to a member, and neither widening it to the whole
// rollout nor moving it to another member leaves it the same plan.
func storedNarrowingConflicts(stored, planned string) bool {
	return stored != "" && stored != planned
}

// handleApply handles POST /api/apply requests.
//
// Every 4xx it answers means no apply was stored: each refusal is decided
// before createStoredApply stores the apply, or is the store itself refusing
// and rolling back. The CLI relies on that to release the lock it took for a
// refused apply, so a refusal added after the apply is stored must answer 5xx,
// which the CLI reads as an unknown outcome and keeps its lock for. Two 5xx
// answers also mean nothing was stored, and the CLI releases its lock for them
// too: change_gate_unavailable and engine_unavailable. Both are decided before
// the store, so neither may be sent after it.
func (s *Service) handleApply(w http.ResponseWriter, r *http.Request) {
	var req ApplyRequest
	if err := decodeStrictJSONBody(r, &req); err != nil {
		s.writeBodyDecodeError(w, err)
		return
	}
	req.Environment = storage.CanonicalKey(req.Environment)

	if req.PlanID == "" {
		s.writeError(w, http.StatusBadRequest, "plan_id is required")
		return
	}
	if req.Environment == "" {
		s.writeError(w, http.StatusBadRequest, "environment is required")
		return
	}
	if req.LockID != nil && *req.LockID < 1 {
		s.writeError(w, http.StatusBadRequest, "lock_id must be the positive lock ID a lock acquire reported")
		return
	}
	override, ok := s.overrideReasonFromRequest(w, r, req.Override)
	if !ok {
		return
	}
	req.Override = override

	if !s.authorizeDirectWriteForStoredPlan(w, r, "apply", req.PlanID, req.Environment) {
		return
	}

	req.viaHTTP = true
	ctx, cancel := s.extendOperatorWriteDeadline(w, r, s.planBudget)
	defer cancel()
	resp, applyID, err := s.ExecuteApply(ctx, req)
	if err != nil {
		if _, refused := errors.AsType[*PRSchemaAdmissionError](err); refused {
			s.writeError(w, http.StatusConflict, err.Error())
			return
		}
		if s.writeChangeGateError(w, "apply", err) {
			return
		}
		if errors.Is(err, errPlanLookupFailed) {
			s.logger.Error("apply failed to load the stored plan", "plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusInternalServerError, apitypes.ErrCodeStorageError, storedPlanLookupFailedMessage("apply", req.PlanID))
			return
		}
		if errors.Is(err, storage.ErrPlanNotFound) {
			s.logger.Warn("apply rejected because the stored plan does not exist", "plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeNotFound, storedPlanNotFoundMessage(req.PlanID))
			return
		}
		if _, ok := errors.AsType[*PlanEnvironmentMismatchError](err); ok {
			s.logger.Warn("apply rejected because the stored plan was created for another environment", "plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply rejected: "+err.Error())
			return
		}
		if _, ok := errors.AsType[*PlanRoutingMetadataError](err); ok {
			s.logger.Warn("apply rejected because the stored plan lacks routing metadata", "plan_id", req.PlanID,
				"environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply rejected: "+err.Error())
			return
		}
		if errors.Is(err, storage.ErrActiveApplyExists) {
			s.logger.Warn("apply blocked by active apply", "plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusConflict, apitypes.ErrCodeActiveApplyExists, WithRestoredTables(activeApplyConflictMessage(err), err))
			return
		}
		if _, ok := errors.AsType[*DropTablesInUseError](err); ok {
			s.writeErrorCode(w, http.StatusConflict, apitypes.ErrCodeActiveApplyExists, rejectionMessage("apply", apitypes.ErrCodeActiveApplyExists, err))
			return
		}
		if released, ok := errors.AsType[*applyLockReleasedError](err); ok {
			s.logger.Warn("apply rejected: the database lock it would record was released or acquired again while it was being queued; no apply was created",
				"plan_id", req.PlanID, "database", released.Database, "environment", req.Environment, "error", released.Err)
			s.writeErrorCode(w, http.StatusConflict, apitypes.ErrCodeLockChanged, WithRestoredTables(rejectionMessage("apply", apitypes.ErrCodeLockChanged, err), err))
			return
		}
		if _, ok := errors.AsType[*SourcePolicyError](err); ok {
			s.writeErrorCode(w, http.StatusForbidden, apitypes.ErrCodeSourcePolicyDenied, rejectionMessage("apply", apitypes.ErrCodeSourcePolicyDenied, err))
			return
		}
		if _, ok := errors.AsType[*UnsupportedFeatureError](err); ok {
			s.logger.Warn("apply rejected because the database type does not support a requested feature", "plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply rejected: "+err.Error())
			return
		}
		// A rollout member's refusal is matched before the plan refusals it may
		// wrap: its kind decides the response, and the log names the member
		// whose plan stopped the apply.
		if refused, ok := errors.AsType[*MemberPlanRefusedError](err); ok {
			status, code := memberPlanRefusalResponse(refused.Refusal)
			s.logger.Warn("apply rejected: a rollout member's own plan cannot run in an apply created from the primary's plan",
				"plan_id", req.PlanID, "environment", req.Environment, "member", refused.MemberID, "refusal", refused.Refusal.String(), "error", err)
			s.writeErrorCode(w, status, code, rejectionMessage("apply", code, err))
			return
		}
		if _, ok := errors.AsType[*unsafeOptInRequiredError](err); ok {
			s.logger.Warn("apply rejected because the plan carries an unsafe change without allow_unsafe",
				"plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeUnsafeOptInRequired, rejectionMessage("apply", apitypes.ErrCodeUnsafeOptInRequired, err))
			return
		}
		if _, ok := errors.AsType[*blockedPlanError](err); ok {
			s.logger.Warn("apply rejected because the plan carries a change the engine refuses",
				"plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusUnprocessableEntity, apitypes.ErrCodePlanBlocked, rejectionMessage("apply", apitypes.ErrCodePlanBlocked, err))
			return
		}
		if _, ok := errors.AsType[*RolloutMemberSelectionError](err); ok {
			s.logger.Warn("apply rejected for a target that names no single rollout member", "plan_id", req.PlanID, "environment", req.Environment, "selector", req.Target, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply rejected: "+err.Error())
			return
		}
		if _, ok := errors.AsType[*ShardNarrowingError](err); ok {
			s.logger.Warn("apply rejected: its plan is narrowed to shards this apply cannot run on alone", "plan_id", req.PlanID, "environment", req.Environment, "selector", req.Target, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply rejected: "+err.Error())
			return
		}
		if _, ok := errors.AsType[*PlanMemberMismatchError](err); ok {
			s.logger.Warn("apply rejected because its plan was made for a different rollout member than the apply would run on", "plan_id", req.PlanID, "environment", req.Environment, "selector", req.Target, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply rejected: "+err.Error())
			return
		}
		if _, ok := errors.AsType[*MemberWorkRefusedError](err); ok {
			s.logger.Warn("apply rejected: a rollout member's own plan carries work an apply of the whole rollout cannot run", "plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply rejected: "+err.Error())
			return
		}
		if _, ok := errors.AsType[*RolloutUnrenderedError](err); ok {
			s.logger.Warn("apply rejected: the caller does not render the plan of every rollout member", "plan_id", req.PlanID, "environment", req.Environment, "caller", req.Caller, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply rejected: "+err.Error())
			return
		}
		if _, ok := errors.AsType[*RolloutShapeRefusedError](err); ok {
			s.logger.Warn("apply rejected: the multi-target rollout does not run what the apply asked for", "plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "apply rejected: "+err.Error())
			return
		}
		if refusal, ok := errors.AsType[*pendingDropRestoreRefusal](err); ok {
			s.logger.Warn("apply rejected: a rollback could not restore its tables from quarantine", "plan_id", req.PlanID, "environment", req.Environment, "error", err)
			s.writeErrorCode(w, refusal.status, refusal.code, WithRestoredTables(refusal.message, err))
			return
		}
		if refused, ok := errors.AsType[*DeferredCutoverCapacityError](err); ok {
			s.writeErrorCode(w, deferredCutoverRefusalStatus(refused), apitypes.ErrCodeDeferredCutoverCapacity, rejectionMessage("apply", apitypes.ErrCodeDeferredCutoverCapacity, err))
			return
		}
		if storageErr, ok := errors.AsType[*applyStorageError](err); ok {
			s.logger.Error("apply failed: storage failure while queueing the apply",
				append(storageErr.LogAttrs(), "environment", req.Environment, "error", err)...)
			s.writeErrorCode(w, http.StatusInternalServerError, apitypes.ErrCodeStorageError, WithRestoredTables(applyStorageFailedMessage(req.PlanID), err))
			return
		}
		attrs := []any{"plan_id", req.PlanID}
		if planErr, ok := errors.AsType[*applyPlanError](err); ok {
			attrs = planErr.LogAttrs()
		}
		if _, target, ok := engineUnavailableTarget(err); ok {
			s.logger.Error("apply was not attempted because the schema change engine is unavailable; no apply was recorded",
				append(attrs, "environment", req.Environment, "target", target, "error", err)...)
			s.writeErrorCode(w, http.StatusServiceUnavailable, apitypes.ErrCodeEngineUnavailable, applyUnavailableMessage(req.PlanID))
			return
		}
		s.logger.Error("apply failed", append(attrs, "environment", req.Environment, "error", err)...)
		s.writeError(w, http.StatusInternalServerError, WithRestoredTables(applyFailureMessage(req.PlanID, err), err))
		return
	}

	_ = applyID // HTTP handler doesn't need the stored apply ID

	s.writeJSON(w, http.StatusOK, resp)
}

// applyMetricStatusRejected is the apply metric status for a request refused
// because its plan carries a change the caller has to resolve. It is kept
// apart from "error" so server-failure alerting does not count it.
const applyMetricStatusRejected = "rejected"

func applyMetricStatusForError(err error) string {
	if errors.Is(err, storage.ErrActiveApplyExists) {
		return "conflict"
	}
	// A lock released while the apply was being queued is a race with the
	// operator who released it, not a server failure.
	if _, ok := errors.AsType[*applyLockReleasedError](err); ok {
		return "conflict"
	}
	// A rollback whose quarantined copy cannot be restored refuses for the
	// state of the database, as a restore command would, not for a fault.
	if _, ok := errors.AsType[*pendingDropRestoreRefusal](err); ok {
		return "conflict"
	}
	if isPlanAdmissionRefusal(err) {
		return applyMetricStatusRejected
	}
	// A rollout shape the apply cannot run is the request's to change.
	if _, ok := errors.AsType[*RolloutShapeRefusedError](err); ok {
		return applyMetricStatusRejected
	}
	// So is a deferred cutover wider than the drivers that can run it.
	if _, ok := errors.AsType[*DeferredCutoverCapacityError](err); ok {
		return applyMetricStatusRejected
	}
	// So is a shard narrowing the apply cannot run.
	if _, ok := errors.AsType[*ShardNarrowingError](err); ok {
		return applyMetricStatusRejected
	}
	// So is a drop of another apply's working table, until that apply settles.
	if _, ok := errors.AsType[*DropTablesInUseError](err); ok {
		return applyMetricStatusRejected
	}
	// So is a change gate refusal. A gate that could not decide is a server
	// failure.
	if status, _, ok := changeGateErrorStatus(err); ok && status < http.StatusInternalServerError {
		return applyMetricStatusRejected
	}
	return "error"
}

// isPlanAdmissionRefusal reports whether apply creation refused the request
// because a plan, the apply's own or a rollout member's, carries a blocked
// change or an unsafe change the request did not consent to. Only the request
// can resolve either, so neither is a server failure.
func isPlanAdmissionRefusal(err error) bool {
	if _, ok := errors.AsType[*blockedPlanError](err); ok {
		return true
	}
	_, ok := errors.AsType[*unsafeOptInRequiredError](err)
	return ok
}

// UnsupportedFeatureError identifies an apply option that the target database
// cannot execute. Callers may present this operator-actionable rejection
// without exposing an internal failure.
type UnsupportedFeatureError struct {
	Database     string
	DatabaseType string
	Feature      schema.Feature
}

func (e *UnsupportedFeatureError) Error() string {
	return fmt.Sprintf("database %q: %s is not supported for database_type: %s", e.Database, e.Feature, e.DatabaseType)
}

// errPlanLookupFailed marks an apply that could not read its stored plan. The
// storage read failed, so the request is neither accepted nor known to be
// wrong: it is a server failure, kept apart from a plan that does not exist.
var errPlanLookupFailed = errors.New("plan lookup failed")

// storedPlanLookupFailedMessage is the response for an operation whose stored
// plan could not be read. The storage error stays in the server log; the
// caller learns only that the read failed and that retrying is safe.
func storedPlanLookupFailedMessage(operation, planID string) string {
	return fmt.Sprintf("%s failed: failed to get plan %s. See server logs, then retry", operation, planID)
}

// storedPlanNotFoundMessage is the response for an operation that names a
// plan SchemaBot has no record of.
func storedPlanNotFoundMessage(planID string) string {
	return fmt.Sprintf("no plan found with ID %q on this server. Check the plan_id or create a new plan.", planID)
}

// applyStorageError marks a storage read or write that failed while queueing
// an apply for a plan that was already loaded and validated. The request was
// valid; the server could not record it. The error text carries the SQL
// driver's message, so it belongs in server logs: callers that present the
// failure answer with applyStorageFailedMessage instead. Refusals storage
// reports as sentinels (an active apply on the target, a changed lock intent)
// are not wrapped in it, because each has an answer of its own.
type applyStorageError struct {
	// Operation names the storage step that failed, for logs.
	Operation string
	// Plan is the loaded plan the apply was being queued for; its routing
	// and provenance identify the attempt in logs.
	Plan *storage.Plan
	// ApplyIdentifier and Caller name the apply being queued and who asked
	// for it, as the stored row would have recorded them. A failure reported
	// before either is known leaves them empty for the caller to fill.
	ApplyIdentifier string
	Caller          string
	Err             error
}

func (e *applyStorageError) Error() string {
	return fmt.Sprintf("%s: %v", e.Operation, e.Err)
}

func (e *applyStorageError) Unwrap() error { return e.Err }

// LogAttrs returns the triage attributes for the failed attempt: the plan's
// identity, routing and PR provenance, the apply being queued, who asked for
// it, and the storage step that failed. Append call-specific attributes after
// it.
func (e *applyStorageError) LogAttrs() []any {
	attrs := []any{
		"plan_id", e.Plan.PlanIdentifier,
		"database", e.Plan.Database,
		"database_type", e.Plan.DatabaseType,
		"deployment", e.Plan.Deployment,
		"apply_id", e.ApplyIdentifier,
		"operation", e.Operation,
	}
	if e.Plan.Repository != "" {
		attrs = append(attrs, "repo", e.Plan.Repository)
	}
	if e.Plan.PullRequest > 0 {
		attrs = append(attrs, "pr", e.Plan.PullRequest)
	}
	if e.Caller != "" {
		attrs = append(attrs, "caller", e.Caller)
	}
	return attrs
}

// applyStorageFailedMessage is the response for an apply whose storage step
// failed after its plan was validated. The storage error stays in the server
// log. While an apply the failed write did store is still active, it holds its
// target and a retry is refused as a conflict; once it has run to the end,
// nothing refuses the retry, so the caller checks the apply's state first.
func applyStorageFailedMessage(planID string) string {
	return fmt.Sprintf("apply failed: storage error while queueing plan %s. See server logs and check for a stored apply before retrying", planID)
}

// operatorMessageError is text SchemaBot wrote for the person reading the
// response. It wraps no storage, driver, engine, or RPC error, and it says what
// to change or do next, so a 500 answer carries it as written. It has no
// Unwrap on purpose: whatever an outer wrap added stays out of the response.
type operatorMessageError struct {
	message string
}

func (e *operatorMessageError) Error() string { return e.message }

// operatorMessagef builds an operatorMessageError. Use it only for a message
// that wraps no cause and names the next step; any error that wraps a cause
// belongs in the server log instead. Naming a configured deployment, target,
// or rollout member is fine: the plan response and the apply refusals show
// those names already. What stays out is anything a cause carries, such as an
// address, a DSN, or a driver's text.
func operatorMessagef(format string, args ...any) error {
	return &operatorMessageError{message: fmt.Sprintf(format, args...)}
}

// authoredMessage returns the text of the operatorMessageError in err's chain.
func authoredMessage(err error) (string, bool) {
	authored, ok := errors.AsType[*operatorMessageError](err)
	if !ok {
		return "", false
	}
	return authored.message, true
}

// refusedSchema answers a plan that failed for the declared schema as written
// with 422 schema_refused, the refusal's own text and the statements it
// names, and reports whether it did. The text names the remedy, a change to
// the files or a condition to wait for, and until it is followed planning
// again gets the same answer. It is the request's answer rather than a server
// fault, and a client that retries a 5xx would only repeat it. The answer is
// bounded the way a remote data plane bounds its own, whichever engine
// refused, so a file set with hundreds of refusals still gets a small body.
func (s *Service) refusedSchema(w http.ResponseWriter, req PlanRequest, err error) bool {
	text, ok := schemaRefusalText(err)
	if !ok {
		return false
	}
	s.logger.Warn("plan refused for the declared schema as written",
		"database", req.Database, "environment", req.Environment, "repository", req.Repository, "error", err)
	problems, omitted := PlanRefusalProblems(err)
	text, problems, cut := ternconv.BoundPlanRefusal(text, problems)
	omitted += cut
	s.writeJSON(w, http.StatusUnprocessableEntity, apitypes.ErrorResponse{
		Error:           text,
		ErrorCode:       apitypes.ErrCodeSchemaRefused,
		Problems:        planProblemsToAPI(problems),
		ProblemsOmitted: omitted,
	})
	return true
}

// planProblemsToAPI converts a refusal's statements to the API's shape, nil
// when there are none.
func planProblemsToAPI(problems []engine.PlanProblem) []apitypes.PlanProblem {
	if len(problems) == 0 {
		return nil
	}
	out := make([]apitypes.PlanProblem, len(problems))
	for i, p := range problems {
		out[i] = apitypes.PlanProblem{File: p.File, Line: p.Line, Message: p.Message, Statement: p.Statement}
	}
	return out
}

// authoredPlanFailureText returns the text of a plan failure that is meant for
// the reader, and only that text, without any wrap an outer caller added: a
// SchemaBot-written message, or a refusal of the declared schema.
func authoredPlanFailureText(err error) (string, bool) {
	if text, ok := authoredMessage(err); ok {
		return text, true
	}
	return schemaRefusalText(err)
}

// schemaRefusalText returns the text of a plan failure caused by the declared
// schema as written, and only that text, without any wrap an outer caller
// added:
//   - the engine declining the declared schema, which describes the change to
//     make to the schema files or to the target, from a local engine (its own
//     text, without the cause of a refusal SchemaBot worded itself) or a remote
//     data plane that answered FailedPrecondition (the status message, without
//     the "rpc error" framing);
//   - a schema file the drop check could not parse, as the parser's complaint.
func schemaRefusalText(err error) (string, bool) {
	if refusal, ok := errors.AsType[*engine.PlanRefusedError](err); ok {
		text, _ := refusal.AuthoredText()
		return text, true
	}
	if grpcstatus.Code(err) == grpccodes.FailedPrecondition {
		// Convert(err).Message() would carry the whole wrap chain for a wrapped
		// status error, so read the message from the status itself.
		var carrier interface{ GRPCStatus() *grpcstatus.Status }
		if errors.As(err, &carrier) {
			return carrier.GRPCStatus().Message(), true
		}
	}
	if check, ok := errors.AsType[*UnselectedTableDropCheckError](err); ok {
		if parseErr, parse := errors.AsType[*schemaFileParseError](check.Err); parse {
			// The parser's complaint names the file and the statement, which
			// is what its author fixes; the drop check that read the file is
			// SchemaBot's own step and stays in the server log.
			text, _ := parseErr.AuthoredText()
			return text, true
		}
	}
	return "", false
}

// The closing sentences of the fixed 500 messages. The cause is in the server
// log, never in the response.
const (
	internalFailureTail = "The cause is in the SchemaBot server log."
	retryFailureTail    = "If it keeps failing, the cause is in the SchemaBot server log."
)

// pullFailureMessage is the 500 body of a failed pull. The cause can be a
// storage, driver, or engine error carrying addresses or credentials, so it
// stays in the server log. A pull changes nothing, so it can be repeated.
func pullFailureMessage(database, environment string) string {
	return fmt.Sprintf("pull schema failed for database %q in environment %q: SchemaBot hit an internal error while reading the live schema. "+
		"Retry in a moment. %s", database, environment, retryFailureTail)
}

// missingPullNamespaceMessage is the 404 body of a pull of a namespace the
// target does not have. It names the namespaces the target does have, in name
// order and bounded, so the caller picks one instead of guessing again. A target
// that could not list its namespaces gets the refusal without the list. The
// requested namespace is caller input and the available ones come from the
// target, so each is rendered through pullIdentifier before it joins a message
// the CLI prints to a terminal (AV-19).
func missingPullNamespaceMessage(database string, missing *engine.MissingNamespaceError) string {
	requested := pullIdentifier(missing.Namespace)
	available := slices.Sorted(slices.Values(missing.Available))
	if len(available) == 0 {
		return fmt.Sprintf("Namespace %s doesn't exist in %s.", requested, pullIdentifier(database))
	}
	listed := available
	more := ""
	if len(available) > engine.MissingNamespaceListed {
		listed = available[:engine.MissingNamespaceListed]
		more = fmt.Sprintf(", and %d more", len(available)-engine.MissingNamespaceListed)
	}
	names := make([]string, len(listed))
	for i, name := range listed {
		names[i] = pullIdentifier(name)
	}
	return fmt.Sprintf("Namespace %s doesn't exist in %s. Namespaces: %s%s.", requested, pullIdentifier(database), strings.Join(names, ", "), more)
}

// pullIdentifier renders a name in a pull message as a code span. A name that
// is plain printable text keeps the backtick form. A name with a control or
// other non-printable character, invalid UTF-8, or a backtick is rendered in Go
// quoted form instead, such as "a\nb", so no raw control byte reaches the
// terminal, the name cannot break out of the span, and it stays distinct from a
// real name that merely lacks those characters.
func pullIdentifier(name string) string {
	if isPlainPullIdentifier(name) {
		return "`" + name + "`"
	}
	return strconv.Quote(name)
}

// isPlainPullIdentifier reports whether name can sit in a backtick code span as
// written.
func isPlainPullIdentifier(name string) bool {
	if !utf8.ValidString(name) {
		return false
	}
	return !strings.ContainsFunc(name, func(r rune) bool { return r == '`' || !strconv.IsPrint(r) })
}

// callerAbandonedRequest reports whether a failed pull or plan ended because
// the caller closed the request. The request context is the signal: an error
// that merely wraps context.Canceled can come from a sibling read the request
// cancelled itself after a genuine failure, which must still be logged as that
// failure. There is no one left to answer, so the handler writes nothing.
func callerAbandonedRequest(requestCtx context.Context, err error) bool {
	return isCancellation(err) && errors.Is(requestCtx.Err(), context.Canceled)
}

// planStopped reports whether a plan failed because its own context was
// cancelled, not because planning went wrong.
func planStopped(ctx context.Context, err error) bool {
	return isCancellation(err) && errors.Is(ctx.Err(), context.Canceled)
}

// isCancellation reports whether err is a cancellation, in-process or from a
// remote data plane. A cancelled gRPC call returns a codes.Canceled status,
// which does not wrap context.Canceled.
func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || grpcstatus.Code(err) == grpccodes.Canceled
}

// pullBudgetExceededMessage is the 504 body of a pull that did not finish
// within its budget.
func pullBudgetExceededMessage(database, environment string, budget time.Duration) string {
	return fmt.Sprintf("pull schema for database %q in environment %q did not finish within %s. "+
		"Pull fewer namespaces with --namespace, or retry in a moment.", database, environment, budget)
}

// planBudgetExceeded reports whether a plan failed because the plan budget on
// ctx ran out, whatever error the planner returned on its way out: a remote
// data plane reports the deadline as its own status rather than as
// context.DeadlineExceeded.
func planBudgetExceeded(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.DeadlineExceeded)
}

// writePlanBudgetExceeded answers a plan that did not finish within the plan
// budget with a 504 that says so, rather than a 500 that reads as a fault.
func (s *Service) writePlanBudgetExceeded(w http.ResponseWriter, req PlanRequest, err error) {
	s.logger.Error("plan did not finish within the plan budget",
		"database", req.Database, "environment", req.Environment, "repository", req.Repository,
		"budget", s.planBudget, "error", err)
	s.writeError(w, http.StatusGatewayTimeout, planBudgetExceededMessage("plan", req.Database, req.Environment, s.planBudget))
}

// planBudgetExceededMessage is the 504 body of a plan that did not finish
// within the plan budget.
func planBudgetExceededMessage(operation, database, environment string, budget time.Duration) string {
	return fmt.Sprintf("%s for database %q in environment %q did not finish within %s, the longest a plan may take. "+
		"Retry it. If it runs out again, the cause is in the SchemaBot server log.", operation, database, environment, budget)
}

// pullUnavailableMessage is the 503 body of a pull whose remote deployment
// could not be reached. The connection error names the address it dialed, so
// it stays in the server log with the deployment and target.
func pullUnavailableMessage(database, environment string) string {
	return fmt.Sprintf("pull schema failed for database %q in environment %q: SchemaBot could not reach the deployment that serves it. "+
		"Retry in a moment. %s", database, environment, retryFailureTail)
}

// planUnavailableMessage is the 503 body of a plan whose deployment could not
// be reached. The cause can name the address it dialed, so it stays in the
// server log with the deployment and target.
func planUnavailableMessage(database, environment string) string {
	return fmt.Sprintf("plan failed for database %q in environment %q: SchemaBot could not reach the deployment that serves it. "+
		"Plan again in a moment. %s", database, environment, retryFailureTail)
}

// applyUnavailableMessage is the 503 body of an apply whose deployment could
// not be reached. The client is resolved before any apply is stored, so the
// message says nothing was recorded and the apply can be sent again. The cause
// stays in the server log.
func applyUnavailableMessage(planID string) string {
	return fmt.Sprintf("apply failed for plan %s: SchemaBot could not reach the deployment that runs it. "+
		"The apply was not attempted and nothing was recorded. Apply again in a moment. %s", planID, retryFailureTail)
}

// planFailureMessage is the 500 body of a failed plan. The cause stays in the
// server log unless it is text written for the reader.
func planFailureMessage(database, environment string, err error) string {
	if text, ok := authoredPlanFailureText(err); ok {
		return text
	}
	return fmt.Sprintf("plan failed for database %q in environment %q: SchemaBot hit an internal error. "+
		"Plan again in a moment. %s", database, environment, retryFailureTail)
}

// planRolloutFailureMessage is the 500 body of a plan whose rollout members
// could not all be planned. It does not say whether any member plan was
// recorded, because that depends on how far planning got.
func planRolloutFailureMessage(database, environment string, err error) string {
	if text, ok := authoredPlanFailureText(err); ok {
		return text
	}
	return fmt.Sprintf("plan failed for database %q in environment %q: SchemaBot could not finish planning every rollout member. "+
		"Plan again in a moment. %s", database, environment, retryFailureTail)
}

// applyFailureMessage is the 500 body of an apply that failed inside SchemaBot.
// The apply may already be recorded when the failure happens, so the message
// tells the caller to check the schema change before applying again.
func applyFailureMessage(planID string, err error) string {
	if text, ok := authoredMessage(err); ok {
		return "apply failed: " + text
	}
	return fmt.Sprintf("apply failed for plan %s: SchemaBot hit an internal error. "+
		"The apply may already be recorded, so check the schema change's status before applying again. %s", planID, internalFailureTail)
}

// activeApplyConflictMessage tells the operator which apply holds the target
// and what to do before applying again. Each state names only the controls
// that state accepts. The store's own account names internal deployments, so
// it stays in the server log.
func activeApplyConflictMessage(err error) string {
	conflict, ok := errors.AsType[*storage.ActiveApplyError](err)
	if !ok {
		return "another apply is still in progress on this database. Wait for it to finish, then apply again."
	}
	id := conflict.HolderApplyID
	where := fmt.Sprintf("on %s in %s", conflict.Database, conflict.Environment)
	switch {
	case state.IsState(conflict.HolderState, state.Apply.Stopped):
		return fmt.Sprintf("%s is stopped %s. Start or cancel it, then apply again.", id, where)
	case state.IsState(conflict.HolderState, state.Apply.Paused):
		return fmt.Sprintf("%s is paused %s. Release or cancel it, then apply again.", id, where)
	case state.IsState(conflict.HolderState, state.Apply.WaitingForDeploy):
		return fmt.Sprintf("%s is waiting for its deploy %s. Start or cancel it, then apply again.", id, where)
	case state.IsState(conflict.HolderState, state.Apply.WaitingForCutover):
		return fmt.Sprintf("%s is waiting for its cutover %s. Run its cutover or cancel it, then apply again.", id, where)
	case state.IsState(conflict.HolderState, state.Apply.RevertWindow):
		// The cutover already ran, so stop and cancel are rejected here.
		return fmt.Sprintf("%s is in its revert window %s. Skip-revert or revert it, then apply again.", id, where)
	case state.IsState(conflict.HolderState, state.Apply.FailedRetryable):
		// The driver retries it without an operator, so waiting is enough,
		// and cancel abandons it instead.
		return fmt.Sprintf("%s is retrying after an error %s. Wait for it to finish or cancel it, then apply again.", id, where)
	case state.IsTerminalApplyState(conflict.HolderState):
		// An ended apply accepts no control, so the only step is to wait for
		// its operation still in progress.
		return fmt.Sprintf("%s has ended, but part of its work is still in progress %s. Wait for that to finish, then apply again.", id, where)
	default:
		return fmt.Sprintf("%s is still in progress %s. Wait for it to finish, then apply again.", id, where)
	}
}

// isApplyCreationStorageRefusal reports whether storing an apply failed with
// a refusal storage decides on the merits rather than a storage failure: the
// target already has an active apply, or the lock no longer carries the intent
// the apply was created under. Each has its own answer, so it keeps its
// sentinel and is never presented as a storage error.
func isApplyCreationStorageRefusal(err error) bool {
	if errors.Is(err, storage.ErrActiveApplyExists) {
		return true
	}
	return errors.Is(err, storage.ErrLockIntentChanged)
}

// isRecordedLockGone reports whether storing an apply failed because the lock
// row it would record was released, or released and acquired again, after
// apply creation read it. Storage locks that row in the transaction that
// creates the apply, so a release that checks for applies before it deletes
// the row cannot interleave with the create; the create refuses instead.
func isRecordedLockGone(err error) bool {
	if errors.Is(err, storage.ErrLockNotFound) {
		return true
	}
	return errors.Is(err, storage.ErrLockReplaced)
}

// applyLockReleasedError refuses an apply whose database lock was released,
// or released and acquired again, while the apply was being queued. No apply
// was created.
type applyLockReleasedError struct {
	Database string
	// NamedLockID is the lock row the caller named, or 0 when it named none.
	NamedLockID int64
	Err         error
}

// Error names which of the two happened, since they need different next steps:
// a released lock has to be taken again, and a lock taken again may now be
// someone else's. A caller that named its lock row is the command that took
// it, and taking it is that command's first step, so it is told to run the
// command again and shown the row it named rather than how the lock was lost.
func (e *applyLockReleasedError) Error() string {
	replaced := errors.Is(e.Err, storage.ErrLockReplaced)
	if e.NamedLockID != 0 && replaced {
		return fmt.Sprintf("this apply names lock row %d, but another lock is held on database %q now, so nothing was queued. Run the command again to see who holds it", e.NamedLockID, e.Database)
	}
	if e.NamedLockID != 0 {
		return fmt.Sprintf("this apply names lock row %d, but no lock is held on database %q now, so nothing was queued. Run the command again", e.NamedLockID, e.Database)
	}
	if replaced {
		return fmt.Sprintf("the lock on database %q was released and taken again while this apply was being queued, so nothing was queued. Check who holds it with `schemabot locks`, then apply again", e.Database)
	}
	return fmt.Sprintf("the lock on database %q was released while this apply was being queued, so nothing was queued. Take the lock again, then apply again", e.Database)
}

func (e *applyLockReleasedError) Unwrap() error { return e.Err }

// refuseNamedLockNotHeld refuses an apply whose caller named the lock row it
// holds (namedLockID) when held, the lock apply creation read for the
// database, is not that row: the lock was released before the read, or
// released and taken again. Recording the read lock instead would run the
// apply under no lock, or under someone else's. A caller that named no lock is
// not checked, and its apply records whatever lock is held, or none.
func refuseNamedLockNotHeld(database, databaseType string, namedLockID *int64, held *storage.Lock) error {
	if namedLockID == nil {
		return nil
	}
	if held == nil {
		return &applyLockReleasedError{Database: database, NamedLockID: *namedLockID, Err: fmt.Errorf(
			"the apply names lock row %d for %s/%s, but no lock is held: %w", *namedLockID, database, databaseType, storage.ErrLockNotFound)}
	}
	if held.ID != *namedLockID {
		return &applyLockReleasedError{Database: database, NamedLockID: *namedLockID, Err: fmt.Errorf(
			"the apply names lock row %d for %s/%s, but lock row %d is held: %w", *namedLockID, database, databaseType, held.ID, storage.ErrLockReplaced)}
	}
	return nil
}

// PlanNotFoundError identifies an apply that names a plan SchemaBot has no
// record of. It matches storage.ErrPlanNotFound, and carries the plan
// identifier so a caller can name the plan without presenting the error text.
type PlanNotFoundError struct {
	PlanID string
	// Cause is the store's own report of the missing plan, kept for the log
	// line when the store attached a reason to it. Nil when the store answered
	// with no plan and no error.
	Cause error
}

func (e *PlanNotFoundError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%v: %s", e.Cause, e.PlanID)
	}
	return fmt.Sprintf("%s: %s", storage.ErrPlanNotFound, e.PlanID)
}

func (e *PlanNotFoundError) Unwrap() []error {
	if e.Cause == nil {
		return []error{storage.ErrPlanNotFound}
	}
	return []error{storage.ErrPlanNotFound, e.Cause}
}

// PlanEnvironmentMismatchError identifies an apply that names a different
// environment than the one its stored plan was created for. The plan was
// reviewed for its own environment only, so the request is refused as a
// caller error rather than applied somewhere it was not reviewed for.
type PlanEnvironmentMismatchError struct {
	PlanID               string
	PlanEnvironment      string
	RequestedEnvironment string
}

func (e *PlanEnvironmentMismatchError) Error() string {
	return fmt.Sprintf("plan %s was created for environment %q, not %q. Apply it to %q or create a plan for %q",
		e.PlanID, e.PlanEnvironment, e.RequestedEnvironment, e.PlanEnvironment, e.RequestedEnvironment)
}

// PlanRoutingMetadataError identifies a stored plan that lacks one of the
// server-side routing fields (deployment, target) the operator needs to
// dispatch it. The plan cannot be repaired from the apply request, so the
// caller is told to create a new plan rather than retry this one.
type PlanRoutingMetadataError struct {
	PlanID string
	Field  string
}

func (e *PlanRoutingMetadataError) Error() string {
	return fmt.Sprintf("plan %s is missing server-side routing metadata field %q. Create a new plan and retry apply",
		e.PlanID, e.Field)
}

// ExecuteApply queues an apply request in storage and returns once the work is
// durable. Operator drivers own dispatching queued work through the Tern
// client so request cancellation cannot orphan in-memory execution.
//
// Flow:
//  1. Load the plan from SchemaBot storage (source of truth for database, DDL changes).
//  2. Resolve the Tern client to validate the deployment/environment.
//  3. Create a pending Apply record and pending Task records from the plan.
//  4. Attach any pending observer to the stored apply before dispatch can start.
//  5. Wake an operator driver so fresh applies usually start immediately.
//  6. Return the SchemaBot apply_identifier to the HTTP caller.
//
// Returns the API response, the stored apply ID (0 if not stored), and any error.
func (s *Service) ExecuteApply(ctx context.Context, req ApplyRequest) (*apitypes.ApplyResponse, int64, error) {
	ctx, span := otel.Tracer("schemabot").Start(ctx, "ExecuteApply",
		trace.WithAttributes(
			attribute.String("plan_id", req.PlanID),
			attribute.String("environment", req.Environment),
		),
	)
	defer span.End()

	plan, err := s.loadPlanForApply(ctx, span, req)
	if err != nil {
		return nil, 0, err
	}
	if err := s.authorizeStoredPlanSource(ctx, span, plan, req); err != nil {
		return nil, 0, &applyPlanError{Plan: plan, Err: err}
	}
	req.restoresFromQuarantine = true
	resp, storedApplyID, err := s.queueValidatedApply(ctx, span, plan, req)
	if err != nil {
		return nil, 0, &applyPlanError{Plan: plan, Err: err}
	}
	return resp, storedApplyID, nil
}

// applyPlanError carries the stored plan an apply failed for once the plan
// loaded, so a caller's failure log can name the database and deployment
// without reading the plan again. It reads and matches exactly as its cause
// does, so every refusal keeps its own text and handling.
type applyPlanError struct {
	Plan *storage.Plan
	Err  error
}

func (e *applyPlanError) Error() string { return e.Err.Error() }

func (e *applyPlanError) Unwrap() error { return e.Err }

// LogAttrs returns the plan's identity, routing, and PR provenance. Append
// call-specific attributes after it.
func (e *applyPlanError) LogAttrs() []any {
	attrs := []any{
		"plan_id", e.Plan.PlanIdentifier,
		"database", e.Plan.Database,
		"database_type", e.Plan.DatabaseType,
		"deployment", e.Plan.Deployment,
	}
	if e.Plan.Repository != "" {
		attrs = append(attrs, "repo", e.Plan.Repository)
	}
	if e.Plan.PullRequest > 0 {
		attrs = append(attrs, "pr", e.Plan.PullRequest)
	}
	return attrs
}

// EnqueueAuthorizedApply queues an apply for a stored plan without evaluating
// source policy. The caller asserts that source authorization for this apply
// already happened — for example, a control plane that evaluated source policy
// against its own database config before dispatching to this deployment, or a
// host process that gates its own callers.
//
// This entry point exists because source policy can only be evaluated where
// the database config lives. A deployment that executes applies dispatched by
// a separate control plane has no database config, so re-evaluating the
// policy there can only fail closed.
//
// It is intentionally not reachable from SchemaBot's HTTP API. All execution
// invariants still apply: the plan must exist, match the requested
// environment, and carry stored routing metadata, and storage still enforces
// one active apply per target.
//
// Keep in sync with AZ-14 in docs/invariants.md: no HTTP or webhook handler
// may call this, and TestEnqueueAuthorizedApplyHasNoInRepositoryCaller fails
// on any caller in this repository that is not listed with its reason.
//
// Documented in docs/embedding.md (The authorization boundary); update it in the same change.
func (s *Service) EnqueueAuthorizedApply(ctx context.Context, req ApplyRequest) (*apitypes.ApplyResponse, int64, error) {
	ctx, span := otel.Tracer("schemabot").Start(ctx, "EnqueueAuthorizedApply",
		trace.WithAttributes(
			attribute.String("plan_id", req.PlanID),
			attribute.String("environment", req.Environment),
		),
	)
	defer span.End()

	plan, err := s.loadPlanForApply(ctx, span, req)
	if err != nil {
		return nil, 0, err
	}
	s.logger.Info("queueing apply without source policy evaluation; caller asserted source authorization",
		"plan_id", req.PlanID,
		"database", plan.Database,
		"deployment", plan.Deployment,
		"environment", req.Environment,
		"repository", plan.Repository,
		"pull_request", plan.PullRequest,
		"schema_path", plan.SchemaPath,
		"caller", req.Caller)
	// Restoring a table needs the database's configured targets, which this
	// entry point's caller may not have, so a plan that restores one is
	// refused here rather than applied without its restores.
	if len(plan.Restores()) > 0 {
		s.logger.Error("apply refused: the plan restores tables from quarantine, which only an apply through the SchemaBot API does",
			"plan_id", req.PlanID, "database", plan.Database, "deployment", plan.Deployment, "environment", req.Environment, "caller", req.Caller)
		return nil, 0, fmt.Errorf("plan %s restores tables from quarantine, so it can only be applied through the SchemaBot API", req.PlanID)
	}
	return s.queueValidatedApply(ctx, span, plan, req)
}

// loadPlanForApply loads the stored plan for an apply request and enforces the
// execution invariants every queue path requires: the plan exists, was created
// for the requested environment, and carries the server-side routing metadata
// (deployment, target) the operator needs to dispatch it.
//
// The apply counter is keyed by the plan's repository, database, and
// deployment, so a failed or empty lookup deliberately records nothing: there
// is no plan to attribute the failure to, and a sentinel-labelled point would
// only dilute the per-database series. Those failures stay on the span and in
// the handler's log line. Every invariant checked after the plan loads records
// an error against the plan's own labels.
func (s *Service) loadPlanForApply(ctx context.Context, span trace.Span, req ApplyRequest) (*storage.Plan, error) {
	// Load plan first; it is the source of truth for database, type, and routing.
	plan, err := s.storage.Plans().Get(ctx, req.PlanID)
	if err != nil {
		span.RecordError(err)
		if errors.Is(err, storage.ErrPlanNotFound) {
			// A store that reports a missing plan as the sentinel rather than
			// a nil plan is still a caller error, not a storage failure; the
			// reason it attached stays on the error for the log line.
			span.SetStatus(otelcodes.Error, "plan not found")
			return nil, &PlanNotFoundError{PlanID: req.PlanID, Cause: err}
		}
		span.SetStatus(otelcodes.Error, "plan lookup failed")
		return nil, fmt.Errorf("%w for %s: %w", errPlanLookupFailed, req.PlanID, err)
	}
	if plan == nil {
		planErr := &PlanNotFoundError{PlanID: req.PlanID}
		span.RecordError(planErr)
		span.SetStatus(otelcodes.Error, "plan not found")
		return nil, planErr
	}
	span.SetAttributes(attribute.String("database", plan.Database))
	if plan.Environment != req.Environment {
		applyErr := &PlanEnvironmentMismatchError{
			PlanID:               req.PlanID,
			PlanEnvironment:      plan.Environment,
			RequestedEnvironment: req.Environment,
		}
		span.RecordError(applyErr)
		span.SetStatus(otelcodes.Error, "environment mismatch")
		metrics.RecordApply(ctx, plan.Repository, plan.Database, plan.Deployment, req.Environment, "error")
		return nil, applyErr
	}
	if plan.Deployment == "" {
		applyErr := &PlanRoutingMetadataError{PlanID: req.PlanID, Field: "deployment"}
		span.RecordError(applyErr)
		span.SetStatus(otelcodes.Error, "missing stored deployment")
		metrics.RecordApply(ctx, plan.Repository, plan.Database, plan.Deployment, req.Environment, "error")
		return nil, applyErr
	}
	if plan.Target == "" {
		applyErr := &PlanRoutingMetadataError{PlanID: req.PlanID, Field: "target"}
		span.RecordError(applyErr)
		span.SetStatus(otelcodes.Error, "missing stored target")
		metrics.RecordApply(ctx, plan.Repository, plan.Database, plan.Deployment, req.Environment, "error")
		return nil, applyErr
	}
	return plan, nil
}

// authorizeStoredPlanSource evaluates source policy for a stored plan before
// it is queued. Source policy is evaluated for plans created from SchemaBot's
// trusted GitHub PR discovery path. Direct operator/API plans do not have a
// server-discovered schema path today; those remain governed by endpoint
// access until the dedicated auth layer is added.
func (s *Service) authorizeStoredPlanSource(ctx context.Context, span trace.Span, plan *storage.Plan, req ApplyRequest) error {
	if plan.SchemaPath == "" {
		s.logger.Debug("skipping source policy for apply because stored plan has no trusted schema path",
			"plan_id", req.PlanID,
			"database", plan.Database,
			"deployment", plan.Deployment,
			"environment", req.Environment,
			"repository", plan.Repository,
			"pull_request", plan.PullRequest)
		return nil
	}
	if err := s.config.AuthorizePlanSource(PlanSourcePolicyRequest{
		Database:    plan.Database,
		Repository:  plan.Repository,
		PullRequest: plan.PullRequest,
		SchemaPath:  plan.SchemaPath,
	}); err != nil {
		reason := sourcePolicyReason(err)
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "source policy")
		metrics.RecordApply(ctx, plan.Repository, plan.Database, plan.Deployment, req.Environment, "error")
		metrics.RecordSourcePolicyBlock(ctx, "apply", plan.Database, req.Environment, reason)
		s.logger.Warn("apply blocked by source policy",
			"plan_id", req.PlanID,
			"database", plan.Database,
			"deployment", plan.Deployment,
			"environment", req.Environment,
			"repository", plan.Repository,
			"pull_request", plan.PullRequest,
			"schema_path", plan.SchemaPath,
			"reason", reason,
			"error", err)
		return fmt.Errorf("source policy for plan %s: %w", req.PlanID, err)
	}
	return nil
}

// queueValidatedApply stores the pending apply and tasks for a validated plan
// and wakes an operator driver. Callers must have run loadPlanForApply first;
// gated entry points also run authorizeStoredPlanSource before queueing.
func (s *Service) queueValidatedApply(ctx context.Context, span trace.Span, plan *storage.Plan, req ApplyRequest) (*apitypes.ApplyResponse, int64, error) {
	deployment := plan.Deployment
	deferredCutover := storage.ApplyOptionsFromMap(req.Options).DeferCutover
	if deferredCutover && !schema.SupportsFeature(plan.DatabaseType, schema.FeatureDeferredCutover) {
		err := &UnsupportedFeatureError{Database: plan.Database, DatabaseType: plan.DatabaseType, Feature: schema.FeatureDeferredCutover}
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "unsupported apply feature")
		metrics.RecordApply(ctx, plan.Repository, plan.Database, plan.Deployment, req.Environment, "error")
		s.logger.Warn("apply rejected because the database type does not support a requested feature",
			"plan_id", req.PlanID,
			"database", plan.Database,
			"database_type", plan.DatabaseType,
			"deployment", plan.Deployment,
			"environment", req.Environment,
			"repository", plan.Repository,
			"pull_request", plan.PullRequest,
			"error", err)
		return nil, 0, err
	}

	client, err := s.TernClient(deployment, req.Environment)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "tern client")
		metrics.RecordApply(ctx, plan.Repository, plan.Database, plan.Deployment, req.Environment, "error")
		return nil, 0, fmt.Errorf("database %q (%s): %w", plan.Database, req.Environment, ternClientFailure(deployment, err))
	}

	options := maps.Clone(req.Options)
	if options == nil {
		options = make(map[string]string)
	}
	options["target"] = plan.Target

	enqueueStart := time.Now()
	recordApplyResult := func(status string) {
		metrics.RecordApply(ctx, plan.Repository, plan.Database, plan.Deployment, req.Environment, status)
		metrics.RecordApplyDuration(ctx, time.Since(enqueueStart), plan.Repository, plan.Database, plan.Deployment, req.Environment, status)
	}
	recordApplyError := func(status string, err error) {
		metricStatus := applyMetricStatusForError(err)
		span.RecordError(err)
		// A refused request is the caller's to resolve, so the span keeps an
		// unset status rather than counting as a server error.
		if metricStatus != applyMetricStatusRejected {
			span.SetStatus(otelcodes.Error, status)
		}
		recordApplyResult(metricStatus)
	}
	recordApplyOutcome := func(status string, err error) {
		if err != nil {
			recordApplyError(status, err)
			return
		}
		recordApplyResult("success")
	}

	attachObserver := func(storedApplyID int64) {
		observer := s.consumePendingObserver(plan.Database, deployment, req.Environment)
		if observer == nil {
			return
		}
		type applyIDSetter interface{ SetApplyID(int64) }
		if setter, ok := observer.(applyIDSetter); ok {
			setter.SetApplyID(storedApplyID)
		}
		client.SetObserver(storedApplyID, observer)
		// A rollout's claims in this process must not attach a second
		// observer beside the one the command just attached.
		s.rememberResumeObserver(storedApplyID, 0)
	}

	// Recovery remains available after the PR closes or its exception is revoked.
	// Both guards are internal. Storage verifies the owner and exact rollback pin
	// in the transaction that creates the apply, including after a concurrent repin.
	admitCtx := ctx
	if !isPinnedRollback(plan, req) {
		if err := s.admitPRSchemaWork(ctx, plan.Repository, plan.PullRequest, plan.HeadSHA); err != nil {
			return nil, 0, err
		}
		// A rollback undoes a change, so the change gates never hold it. Only
		// the webhook's pinned rollback is known to be one: the rollback
		// option is the caller's to set.
		gatedCtx, override, err := s.checkChangeGates(ctx, s.applyChangeGateInput(plan, req), resolveCaller(ctx, req.Caller))
		if err != nil {
			recordApplyError("change gate", err)
			return nil, 0, err
		}
		admitCtx = gatedCtx
		if override != nil {
			req.freezeOverride = override
		}
	}
	// A rollback whose only work is restoring tables from quarantine has
	// nothing for a drive to run, so its apply is stored already completed.
	if isRestoreOnlyRollback(plan, req) {
		resp, storedApplyID, err := s.restoreOnlyRollback(admitCtx, plan, req, options)
		recordApplyOutcome("restore from quarantine", err)
		return resp, storedApplyID, err
	}
	applyIdentifier, storedApplyID, err := s.enqueueApply(admitCtx, plan, req, options, attachObserver)
	if err != nil {
		err = s.changeGateAdmissionError(ctx, changeGateCheckpointStart, req.Environment, err)
		recordApplyError("enqueue apply", err)
		return nil, 0, err
	}
	if storedApplyID <= 0 {
		applyErr := fmt.Errorf("accepted apply missing stored apply id")
		recordApplyError("apply missing stored id", applyErr)
		return nil, 0, applyErr
	}

	span.SetAttributes(attribute.String("apply_id", applyIdentifier), attribute.Bool("accepted", true))
	recordApplyResult("success")
	metrics.AdjustActiveApplies(ctx, 1, plan.Database, plan.Deployment, req.Environment)
	s.wakeOperator(applyIdentifier, plan.Database, req.Environment)

	resp := &apitypes.ApplyResponse{
		Accepted: true,
		ApplyID:  applyIdentifier,
		Restored: rollbackRestoresMade(plan, req),
	}
	if req.freezeOverride != nil {
		resp.FreezeOverride = req.freezeOverride.Identifier
	}
	return resp, storedApplyID, nil
}

// applyChangeGateInput is what the change gates decide on for an apply of
// plan, before the apply is created.
func (s *Service) applyChangeGateInput(plan *storage.Plan, req ApplyRequest) changeGateInput {
	return changeGateInput{
		Checkpoint:  changeGateCheckpointStart,
		Environment: req.Environment,
		Deployments: s.changeGateDeployments(plan.Database, req.Environment, plan.Deployment, req.Target != ""),
		Database:    plan.Database,
		Repository:  plan.Repository,
		Action:      storage.FreezeOverrideActionApply,
		ResolveTargetID: func(ctx context.Context) (string, error) {
			return s.applyOverrideTargetFor(ctx, plan, req)
		},
		Override: strings.TrimSpace(req.Override),
	}
}

// CheckApplyChangeGates asks the change gates about an apply of req before
// the caller commits to it, so that a refusal can be the caller's whole
// answer: a PR command refused by a freeze takes no lock and announces no
// apply. It returns what ExecuteApply's gate would return now: nil when
// nothing blocks the apply or an override would admit it,
// *ChangeGateRefusedError when a gate refuses it, and
// *ChangeGateUnavailableError when one could not decide. A refusal is the
// apply's answer, so an override request the approval policy asks for is
// recorded here. An admission is not: nothing is recorded, and ExecuteApply
// runs the gates again and is the one that admits the apply (AZ-10), so a
// freeze that starts in between still refuses it.
func (s *Service) CheckApplyChangeGates(ctx context.Context, req ApplyRequest) error {
	ctx, span := otel.Tracer("schemabot").Start(ctx, "CheckApplyChangeGates",
		trace.WithAttributes(
			attribute.String("plan_id", req.PlanID),
			attribute.String("environment", req.Environment),
		),
	)
	defer span.End()

	plan, err := s.loadPlanForApply(ctx, span, req)
	if err != nil {
		return err
	}
	if isPinnedRollback(plan, req) {
		return nil
	}
	in := s.applyChangeGateInput(plan, req)
	in.Precheck = true
	_, _, err = s.checkChangeGates(ctx, in, resolveCaller(ctx, req.Caller))
	return err
}

// isPinnedRollback reports whether req is the webhook's pinned PR rollback of
// plan. Storage verifies the owner and the exact rollback pin in the
// transaction that creates the apply, so the request cannot claim it falsely.
func isPinnedRollback(plan *storage.Plan, req ApplyRequest) bool {
	return req.ExpectedLockOwner != "" && plan.PlanIdentifier != "" &&
		req.ExpectedPendingPlanID == storage.RollbackPendingPlanPrefix+plan.PlanIdentifier
}

func (s *Service) enqueueApply(
	ctx context.Context,
	plan *storage.Plan,
	req ApplyRequest,
	options map[string]string,
	onApplyCreated func(int64),
) (string, int64, error) {
	applyIdentifier := engine.NewApplyID()
	apply, storedApplyID, err := s.createStoredApply(ctx, plan, req, options, applyIdentifier)
	if err != nil {
		return "", 0, err
	}
	if onApplyCreated != nil {
		onApplyCreated(storedApplyID)
	}
	return apply.ApplyIdentifier, storedApplyID, nil
}

// applyDirectExecution resolves the policy an apply created from this plan
// runs under. The plan's own record is authoritative: it is what the plan's
// execution verdicts were computed against, and a configuration change
// between review and apply must not move the statement to a different bound
// than the one the operator saw. A plan stored before the column existed
// recorded nothing, and falls back to configuration the way admission
// resolved it then.
func (s *Service) applyDirectExecution(plan *storage.Plan, environment string) (*storage.DirectExecutionPolicy, error) {
	if plan.DirectExecution != nil {
		return plan.DirectExecution, nil
	}
	policy, err := s.config.DirectExecutionPolicyFor(plan.Database, environment, plan.DatabaseType)
	if err != nil {
		return nil, fmt.Errorf("resolve direct_execution policy for database %q environment %q: %w", plan.Database, environment, err)
	}
	return policy, nil
}

func (s *Service) createStoredApply(
	ctx context.Context,
	plan *storage.Plan,
	req ApplyRequest,
	options map[string]string,
	applyIdentifier string,
) (*storage.Apply, int64, error) {
	now := time.Now()
	applyOpts := storage.ApplyOptionsFromMap(options)
	applyOpts.HiddenTableCleanup = len(plan.HiddenTableDrops()) > 0
	// The apply runs under the policy its plan's execution verdicts were
	// judged under, never under one the caller named in its options.
	// Recording it here is what lets the drive that eventually runs the
	// statement — a later one, possibly on another pod or after this server
	// has been reconfigured — route it under the policy the operator
	// reviewed.
	directExecution, err := s.applyDirectExecution(plan, req.Environment)
	if err != nil {
		return nil, 0, err
	}
	applyOpts.DirectExecution = directExecution
	// Blocked changes reject before unsafe changes because no opt-in can make a
	// statement the engine refuses executable.
	if err := rejectBlockedStoredPlan(plan); err != nil {
		return nil, 0, err
	}
	if err := rejectUnsafeStoredPlanWithoutOptIn(plan, applyOpts); err != nil {
		return nil, 0, err
	}
	// A plan an older server stored may carry a drop_tables entry the rule
	// now refuses, such as the cutover sentinel, so its recorded list is
	// held to the same rule a new plan is.
	if _, err := engine.NewDroppedTables(plan.DropTables()); err != nil {
		return nil, 0, &blockedPlanError{cause: err}
	}
	// An apply stopped after this plan was made is checked here: storage
	// admits a new apply past a stopped one.
	if err := s.refuseDropsOfUnsettledApplyWorkTables(ctx, plan.Database, plan.DatabaseType, req.Environment, plan.DropTables()); err != nil {
		return nil, 0, err
	}

	targets, narrowedTo, err := s.applyTargets(plan, req)
	if err != nil {
		return nil, 0, err
	}
	if applyOpts.HiddenTableCleanup {
		if err := s.validateHiddenDropApplyScope(ctx, plan, req, targets, narrowedTo); err != nil {
			return nil, 0, err
		}
	}
	if err := refuseApplyRolloutUnrenderedByCaller(plan, req, targets, narrowedTo); err != nil {
		return nil, 0, err
	}
	if err := RefuseUnsupportedRolloutShape(plan.Database, req.Environment, targets, applyOpts.DeferCutover); err != nil {
		return nil, 0, err
	}
	// A narrowed apply records the member it ran on, so a later rollback can
	// tell it changed that member alone and not the whole rollout.
	applyOpts.NarrowedTo = narrowedTo
	// An apply of a plan narrowed to some shards changes those shards alone,
	// and records them so its success is never read as every shard having the
	// change.
	if err := refuseShardNarrowedApplyOfRollout(plan, targets, narrowedTo); err != nil {
		return nil, 0, err
	}
	applyOpts.NarrowedToShards = storage.NormalizeShardNarrowing(plan.NarrowedToShards)
	// The stored row is held to the rules its plan was: a data plane that
	// shares this storage records the row before the control plane judges the
	// narrowing, so a refused plan can still be found by its identifier.
	if err := refuseShardNarrowingOfPlan(plan, applyOpts.NarrowedToShards); err != nil {
		s.logger.Warn("apply refused: an apply could not run the plan on the shards it is narrowed to",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", req.Environment,
			"narrowed_to_shards", applyOpts.NarrowedToShards, "error", err)
		return nil, 0, err
	}
	if err := refuseHTTPApplyOfPullRequestShardNarrowing(plan, req); err != nil {
		s.logger.Warn("apply refused: a pull request's plan narrowed to shards is applied from the pull request, which blocks its check first",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", req.Environment,
			"repository", plan.Repository, "pull_request", plan.PullRequest,
			"narrowed_to_shards", applyOpts.NarrowedToShards)
		return nil, 0, err
	}
	// A pinned rollback is recorded so its later start or cutover passes the
	// change gates as its creation did.
	applyOpts.PinnedRollback = isPinnedRollback(plan, req)
	// Only the server records the override that admitted the apply.
	if req.freezeOverride != nil {
		applyOpts.FreezeOverride = req.freezeOverride.Identifier
	}
	// This plane records every copy the apply moves into pending drops, and
	// its drivers expire those copies when its quarantine is on, so it asks
	// the target to mark them, which keeps older releases' cleaners off them
	// and lets the drivers drop them. The value comes
	// from this server's configuration alone, never from the caller's options.
	applyOpts.MarkPendingDropCopies = s.config.PendingDropsEnabled()

	// Attribute the apply to the authenticated caller when the request carried a
	// real identity (API auth enabled); see resolveCaller.
	caller := resolveCaller(ctx, req.Caller)

	var lockID int64
	lock, err := s.storage.Locks().Get(ctx, plan.Database, plan.DatabaseType)
	if err != nil {
		return nil, 0, &applyStorageError{
			Operation:       fmt.Sprintf("lookup lock for %s/%s", plan.Database, plan.DatabaseType),
			Plan:            plan,
			ApplyIdentifier: applyIdentifier,
			Caller:          caller,
			Err:             err,
		}
	}
	if err := refuseNamedLockNotHeld(plan.Database, plan.DatabaseType, req.LockID, lock); err != nil {
		return nil, 0, err
	}
	if lock != nil {
		lockID = lock.ID
	}

	apply := &storage.Apply{
		ApplyIdentifier:       applyIdentifier,
		LockID:                lockID,
		ExpectedLockOwner:     req.ExpectedLockOwner,
		ExpectedPendingPlanID: req.ExpectedPendingPlanID,
		PlanID:                plan.ID,
		Database:              plan.Database,
		DatabaseType:          plan.DatabaseType,
		Repository:            plan.Repository,
		PullRequest:           plan.PullRequest,
		Environment:           req.Environment,
		Deployment:            targets[0].Deployment,
		Caller:                caller,
		InstallationID:        req.InstallationID,
		Engine:                storage.EngineForType(plan.DatabaseType),
		State:                 state.Apply.Pending,
		CreatedAt:             now,
		UpdatedAt:             now,
	}

	taskChanges := applyTaskChanges(plan)
	cutoverPolicy := s.config.CutoverPolicyFor(plan.Database, req.Environment)
	onFailure := s.config.OnFailure(plan.Database, req.Environment)
	members, err := s.resolveApplyMembers(ctx, plan, req.Environment, targets)
	if err != nil {
		// The member-plan lookup reports its storage failure without the apply
		// it was queueing or who asked for it; name both here, where they are
		// known, so the failure log can be matched to the attempt.
		if storageErr, ok := errors.AsType[*applyStorageError](err); ok && storageErr.ApplyIdentifier == "" {
			storageErr.ApplyIdentifier = applyIdentifier
			storageErr.Caller = caller
		}
		return nil, 0, err
	}
	// Admission is per member, because the plan a member runs is the plan it was
	// paired with. A member planned against its own live schema carries DDL the
	// apply's plan does not, so the checks above clear the apply's plan and say
	// nothing about that member's — and the tasks built below come from the
	// member's. Members that run the apply's plan re-clear the same checks here,
	// which is a no-op rather than a second verdict.
	//
	// A member's direct-execution verdict is the verdict of the target that
	// runs the statement (RV-4), so its task carries it, whether or not the
	// primary plan has work. Only a pull request apply confirms it: the
	// comment behind it names each target's direct changes under that target,
	// and the apply re-checks each target's statements, execution modes and
	// unsafe verdicts against that comment's round before it creates the apply. No other caller
	// confirms another target's direct change, the CLI included, though it
	// shows each target's notice, so a member's direct change is refused for
	// it, and runs from an apply narrowed to that member.
	//
	// Every member's unsafe change needs the opt-in, as the primary plan's
	// does: one --allow-unsafe consents for every target, the way it does for a
	// single target (RV-3). That comment also lists each target's unsafe
	// changes under that target, so a pull request apply runs them. Any other
	// caller was shown only the primary plan's disclosure, so for it a
	// member's unsafe change runs only when the primary plan carries the same
	// change.
	if err := validateHiddenDropApply(plan, members, applyOpts.AllowUnsafe); err != nil {
		return nil, 0, err
	}
	names := applyMemberDisplayNames(members)
	for i, member := range members {
		if err := rejectUnapplyableMemberPlan(member, names[i], plan, applyOpts); err != nil {
			return nil, 0, err
		}
		if !req.ConfirmedMemberWork {
			if err := rejectUnconfirmedMemberDirectExecution(member, plan); err != nil {
				return nil, 0, err
			}
			if err := rejectMemberUndisclosedUnsafe(member, names[i], plan); err != nil {
				return nil, 0, err
			}
		}
	}
	// An apply whose own plan has no work exists only to run the other members'
	// own plans, since its primary target is already at the desired schema.
	if !plan.HasWork() {
		for _, member := range members {
			if err := rejectMemberWorkAnEmptyPrimaryPlanCannotCarry(member); err != nil {
				return nil, 0, err
			}
		}
	}
	groups, shardedFanout, err := buildApplyOperationGroups(plan, taskChanges, members, req.Environment, applyOpts, cutoverPolicy, onFailure, now)
	if err != nil {
		return nil, 0, err
	}
	if shardedFanout {
		s.logger.Info("createStoredApply: queueing sharded apply operation groups",
			"plan_id", plan.PlanIdentifier,
			"database", plan.Database,
			"database_type", plan.DatabaseType,
			"environment", req.Environment,
			"deployment_count", len(targets),
			"operation_group_count", len(groups))
	}
	logRolloutShape(s.logger, plan, req.Environment, members, groups, shardedFanout)
	if err := req.prepareHiddenDropCheckClaim(apply, plan, groups, &applyOpts); err != nil {
		return nil, 0, err
	}
	apply.Options = storage.MarshalApplyOptions(applyOpts)
	if applyOpts.DeferCutover {
		refused, err := s.deferredCutoverCapacityRefusal(ctx, plan, req.Environment, applyIdentifier, caller, groups)
		if err != nil {
			return nil, 0, &applyStorageError{
				Operation:       "admit deferred cutover",
				Plan:            plan,
				ApplyIdentifier: applyIdentifier,
				Caller:          caller,
				Err:             err,
			}
		}
		if refused != nil {
			return nil, 0, refused
		}
	}

	// A rollback restores its quarantined tables once every check above has
	// admitted it and before its apply exists. Should storing the apply fail
	// after that, the tables stay restored, and planning the rollback again
	// finds them on the target and plans only the rest.
	if err := s.restoreRollbackDrops(ctx, plan, req); err != nil {
		return nil, 0, err
	}

	// This is the last point a caller can be refused with a 4xx: the store
	// either commits the apply or rolls back and stores nothing. Past it the
	// apply exists, and handleApply's callers treat a 4xx as proof it does not.
	// This plane admits the apply, so it tracks the tables the apply drops.
	apply.RecordsPendingDrops = true
	storedApplyID, err := s.storage.Applies().CreateWithGroupedOperations(ctx, apply, groups)
	if err != nil {
		return nil, 0, s.keepRestoresNamed(plan, req, rollbackRestoreLabels(plan, req), applyCreationError(plan, req.LockID, apply, err))
	}
	apply.ID = storedApplyID

	if logStore := s.storage.ApplyLogs(); logStore != nil {
		if err := logStore.Append(ctx, &storage.ApplyLog{
			ApplyID:   storedApplyID,
			Level:     storage.LogLevelInfo,
			EventType: storage.LogEventInfo,
			Source:    storage.LogSourceSchemaBot,
			Message:   fmt.Sprintf("Apply queued: %s", applyIdentifier),
			NewState:  state.Apply.Pending,
			CreatedAt: now,
		}); err != nil {
			s.logger.Warn("failed to log queued apply", "apply_id", applyIdentifier, "error", err)
		}
	}
	s.logFreezeOverrideForApply(ctx, apply, caller, storage.LogEventInfo, req.freezeOverride)

	return apply, storedApplyID, nil
}

// applyCreationError classifies err, the failure to store the apply of plan:
// a lock released while the apply was queued, a refusal storage made for the
// state of the database, or a storage failure.
func applyCreationError(plan *storage.Plan, namedLockID *int64, apply *storage.Apply, err error) error {
	if isRecordedLockGone(err) {
		released := &applyLockReleasedError{Database: plan.Database, Err: err}
		if namedLockID != nil {
			released.NamedLockID = *namedLockID
		}
		return released
	}
	if isApplyCreationStorageRefusal(err) {
		return fmt.Errorf("store apply and tasks: %w", err)
	}
	return &applyStorageError{
		Operation:       "store apply and tasks",
		Plan:            plan,
		ApplyIdentifier: apply.ApplyIdentifier,
		Caller:          apply.Caller,
		Err:             err,
	}
}

// MemberPlanRefusal is why apply creation refused one rollout member's own plan.
type MemberPlanRefusal int

const (
	// MemberPlanBlocked is a change the member's engine refuses to execute.
	MemberPlanBlocked MemberPlanRefusal = iota
	// MemberPlanUndisclosedUnsafe is an unsafe change the primary plan does
	// not carry, for a caller that was shown only the primary plan's
	// disclosure, so no opt-in covers it.
	MemberPlanUndisclosedUnsafe
	// MemberPlanUnsafeWithoutOptIn is an unsafe change on an apply created
	// without the unsafe opt-in.
	MemberPlanUnsafeWithoutOptIn
)

// String names the refusal kind for logs.
func (r MemberPlanRefusal) String() string {
	switch r {
	case MemberPlanBlocked:
		return "blocked"
	case MemberPlanUndisclosedUnsafe:
		return "undisclosed_unsafe"
	case MemberPlanUnsafeWithoutOptIn:
		return "unsafe_without_opt_in"
	}
	return fmt.Sprintf("unknown(%d)", int(r))
}

// memberPlanRefusalResponse is the HTTP status and error code for a refused
// rollout member's plan. A blocked or unconsented unsafe member change gets
// the status and code the apply's own plan would, because the caller's remedy
// is the same. An undisclosed unsafe change has no opt-in remedy, so it never
// carries the code that tells the caller to retry with allow_unsafe=true.
func memberPlanRefusalResponse(refusal MemberPlanRefusal) (int, string) {
	switch refusal {
	case MemberPlanBlocked:
		return http.StatusUnprocessableEntity, apitypes.ErrCodePlanBlocked
	case MemberPlanUnsafeWithoutOptIn:
		return http.StatusBadRequest, apitypes.ErrCodeUnsafeOptInRequired
	case MemberPlanUndisclosedUnsafe:
		return http.StatusBadRequest, apitypes.ErrCodeInvalidRequest
	}
	return http.StatusBadRequest, apitypes.ErrCodeInvalidRequest
}

// MemberPlanRefusedError is apply creation refusing one rollout member's own
// plan. It names the member the way an operator addresses it and the table or
// namespace the refused change is on, so a caller can tell the operator which
// target stopped the apply from fields SchemaBot controls, without presenting
// the underlying error.
type MemberPlanRefusedError struct {
	// MemberID is the member's full identifier, for logs.
	MemberID string
	// Target is the member the way the plan comment names it.
	Target  string
	Refusal MemberPlanRefusal
	// Table is the refused change's table, empty for a VSchema change.
	Table string
	// Namespace is the refused VSchema change's namespace, empty for a table
	// change.
	Namespace string
	Err       error
}

func (e *MemberPlanRefusedError) Error() string {
	return fmt.Sprintf("rollout member %s: %v", e.MemberID, e.Err)
}

func (e *MemberPlanRefusedError) Unwrap() error {
	return e.Err
}

// MemberWorkRefusedError is apply creation refusing an apply of the whole
// rollout because one member's own plan carries work that apply cannot run as
// planned: another target's direct-execution change, work an apply from an
// already converged primary plan cannot carry, or work outside the apply's
// shape. The remedy is the operator's, an apply narrowed to that member, so it
// is a refused request rather than a server failure.
type MemberWorkRefusedError struct {
	Err error
}

func (e *MemberWorkRefusedError) Error() string {
	return e.Err.Error()
}

func (e *MemberWorkRefusedError) Unwrap() error {
	return e.Err
}

// applyMemberDisplayNames names each member the way the plan comment does, so a
// refusal names the target the operator already read it under.
func applyMemberDisplayNames(members []applyMember) []string {
	targets := make([]routing.ExecutionTarget, len(members))
	for i, m := range members {
		targets[i] = m.Target
	}
	return routing.DisplayNames(targets)
}

// applyTargets resolves the rollout members an apply creates operations for.
//
// A narrowed apply runs on the one member its target selector names. Narrowing
// needs the configured member set to select from, so a config that cannot
// resolve the environment fails the apply rather than falling back to the
// plan's stored route, which could be a different member than the one named.
//
// A rollout-wide apply runs from the rollout primary's plan: the plan the
// other members are verified against, or that they mirror. A plan made for any
// other member (a narrowed plan, or one stranded by a deployment_order change)
// describes a schema no other member was planned against, so running it
// rollout-wide is refused. So is a plan narrowed to the primary itself: it was
// made to speak for the primary alone, and the operator who reviewed it was
// told it covers that one member.
//
// narrowedTo is the MemberID of the one member a narrowed apply runs on, and
// empty when the apply runs on the whole rollout, including when the target
// names the only member of a single-member environment.
func (s *Service) applyTargets(plan *storage.Plan, req ApplyRequest) (targets []routing.ExecutionTarget, narrowedTo string, err error) {
	if req.Target != "" {
		member, narrows, err := s.resolveRolloutMember(plan.Database, req.Environment, req.Target)
		if err != nil {
			return nil, "", err
		}
		if !planIsForMember(plan, member) {
			return nil, "", &PlanMemberMismatchError{
				Database:    plan.Database,
				Environment: req.Environment,
				PlanID:      plan.PlanIdentifier,
				PlanMember:  planMemberID(plan),
				ApplyMember: member.MemberID(),
				Narrowed:    true,
			}
		}
		if !narrows {
			s.logger.Info("apply target names the environment's only rollout member; the apply runs on the whole rollout",
				"plan_id", plan.PlanIdentifier,
				"database", plan.Database,
				"environment", req.Environment,
				"selector", req.Target,
				"deployment", member.Deployment,
				"target", member.Target)
			return []routing.ExecutionTarget{member}, "", nil
		}
		s.logger.Info("apply narrowed to one rollout member; the rest of the rollout is not touched",
			"plan_id", plan.PlanIdentifier,
			"database", plan.Database,
			"environment", req.Environment,
			"repository", plan.Repository,
			"pull_request", plan.PullRequest,
			"selector", req.Target,
			"deployment", member.Deployment,
			"target", member.Target)
		return []routing.ExecutionTarget{member}, member.MemberID(), nil
	}

	if plan.NarrowedTo != "" {
		return nil, "", &PlanMemberMismatchError{
			Database:     plan.Database,
			Environment:  req.Environment,
			PlanID:       plan.PlanIdentifier,
			PlanMember:   plan.NarrowedTo,
			PlanNarrowed: true,
		}
	}

	// The plan already carries the resolved primary (deployment, target) from
	// plan time, and is authoritative for single-deployment applies and the
	// config-light trusted control-plane enqueue path. Multi-deployment fan-out
	// additionally needs the full ordered target set, which only the server
	// config knows; use it only when it defines more than one deployment so
	// single-deployment creation stays unchanged and does not depend on
	// database config being present.
	targets = []routing.ExecutionTarget{{
		DatabaseType: plan.DatabaseType,
		Deployment:   plan.Deployment,
		Target:       plan.Target,
	}}
	resolved, err := s.config.ResolveDatabaseTargets(plan.Database, req.Environment)
	if err != nil {
		if len(plan.HiddenTableDrops()) > 0 {
			return nil, "", err
		}
		s.logger.Debug("createStoredApply: using plan's stored target; config did not resolve database targets",
			"database", plan.Database, "environment", req.Environment, "error", err)
		return targets, "", nil
	}
	if len(resolved) <= 1 {
		if len(plan.HiddenTableDrops()) > 0 {
			return resolved, "", nil
		}
		return targets, "", nil
	}
	if !planIsForMember(plan, resolved[0]) {
		return nil, "", &PlanMemberMismatchError{
			Database:    plan.Database,
			Environment: req.Environment,
			PlanID:      plan.PlanIdentifier,
			PlanMember:  planMemberID(plan),
			ApplyMember: resolved[0].MemberID(),
		}
	}
	return resolved, "", nil
}

// PlanMemberMismatchError reports an apply whose plan was made for a different
// rollout member than the one the apply would run it on: a narrowed apply that
// names a member other than its plan's, a rollout-wide apply of a plan made
// for a member other than the rollout primary, or a rollout-wide apply of a
// plan narrowed to one member. It is the caller's request that pairs the two,
// not a server failure, and the message names the selector that would pair
// them.
type PlanMemberMismatchError struct {
	Database    string
	Environment string
	PlanID      string
	// PlanMember is the MemberID the plan was made for.
	PlanMember string
	// ApplyMember is the MemberID the apply would run the plan on: the named
	// member for a narrowed apply, the rollout primary otherwise.
	ApplyMember string
	// Narrowed is true when the apply named a member.
	Narrowed bool
	// PlanNarrowed is true when the plan was narrowed to PlanMember and the
	// apply runs the whole rollout. ApplyMember is empty then: the plan is
	// refused rollout-wide whichever member it was made for.
	PlanNarrowed bool
}

func (e *PlanMemberMismatchError) Error() string {
	if e.PlanNarrowed {
		return fmt.Sprintf("apply for %s/%s runs the whole rollout, but plan %s was narrowed to rollout member %s and speaks for that member only. Apply it with target %s, or plan the whole environment",
			e.Database, e.Environment, e.PlanID, e.PlanMember, e.PlanMember)
	}
	if e.Narrowed {
		return fmt.Sprintf("apply for %s/%s names rollout member %s, but plan %s was made for %s. Re-plan with target %s, or apply the plan with target %s",
			e.Database, e.Environment, e.ApplyMember, e.PlanID, e.PlanMember, e.ApplyMember, e.PlanMember)
	}
	return fmt.Sprintf("apply for %s/%s runs the whole rollout, but plan %s was made for rollout member %s, not the rollout primary %s. Apply it with target %s, or plan the whole environment",
		e.Database, e.Environment, e.PlanID, e.PlanMember, e.ApplyMember, e.PlanMember)
}

// planIsForMember reports whether a plan was made against the given member.
func planIsForMember(plan *storage.Plan, member routing.ExecutionTarget) bool {
	return plan.Deployment == member.Deployment && plan.Target == member.Target
}

// planMemberID names the rollout member a plan was made for.
func planMemberID(plan *storage.Plan) string {
	return routing.ExecutionTarget{Deployment: plan.Deployment, Target: plan.Target}.MemberID()
}

// rejectUnapplyableMemberPlan runs a rollout member's own plan through the same
// admission checks the apply's plan cleared, naming the member so an operator
// reading the refusal knows which target's plan carries the change rather than
// looking for it in the plan they reviewed.
//
// Blocked changes reject before unsafe ones for the same reason they do there:
// no opt-in can make a statement the engine refuses executable. A member's
// unsafe change then needs the opt-in the apply's plan needs for its own.
func rejectUnapplyableMemberPlan(member applyMember, target string, applyPlan *storage.Plan, applyOpts storage.ApplyOptions) error {
	if err := rejectBlockedStoredPlan(member.Plan); err != nil {
		return &MemberPlanRefusedError{
			MemberID: member.MemberID(), Target: target, Refusal: MemberPlanBlocked,
			Table: member.Plan.BlockedChanges()[0].Table, Err: err,
		}
	}
	if member.Plan == applyPlan {
		return nil
	}
	if err := rejectUnsafeStoredPlanWithoutOptIn(member.Plan, applyOpts); err != nil {
		refused := &MemberPlanRefusedError{
			MemberID: member.MemberID(), Target: target, Refusal: MemberPlanUnsafeWithoutOptIn, Err: err,
		}
		if unsafe := member.Plan.UnsafeDDLChanges(); len(unsafe) > 0 {
			refused.Table = unsafe[0].Table
		} else if unsafe := member.Plan.UnsafeVSchemaChanges(); len(unsafe) > 0 {
			refused.Namespace = unsafe[0].Namespace
		}
		return refused
	}
	return nil
}

// blockedPlanError identifies an apply refused because its plan carries a
// change the engine will not execute. No retry or apply option can make that
// statement executable, so the caller has to change the schema and plan again;
// it is a refusal of the request, not a server failure.
type blockedPlanError struct {
	cause error
}

func (e *blockedPlanError) Error() string { return e.cause.Error() }

func (e *blockedPlanError) Unwrap() error { return e.cause }

// rejectBlockedStoredPlan returns the plan's blocked-change refusal as a
// blockedPlanError, or nil when the plan has no blocked change.
func rejectBlockedStoredPlan(plan *storage.Plan) error {
	if err := plan.BlockedApplyError(); err != nil {
		return &blockedPlanError{cause: err}
	}
	return nil
}

// unsafeOptInRequiredError identifies an apply refused because its plan
// carries an unsafe change and the request did not consent to it. The same
// request with allow_unsafe=true can succeed, so the caller is told exactly
// that. A table change names its table; a VSchema change names its namespace.
type unsafeOptInRequiredError struct {
	PlanID    string
	VSchema   bool
	Table     string
	Namespace string
	Reason    string
}

func (e *unsafeOptInRequiredError) Error() string {
	if e.VSchema {
		return fmt.Sprintf("stored plan %s contains an unsafe VSchema change in namespace %q: %s. Retry with allow_unsafe=true", e.PlanID, e.Namespace, e.Reason)
	}
	return fmt.Sprintf("stored plan %s contains unsafe change for table %q: %s. Retry with allow_unsafe=true", e.PlanID, e.Table, e.Reason)
}

// rejectUnconfirmedMemberDirectExecution refuses a member planned on its own
// whose plan runs direct-execution DDL, for an apply that carries no
// confirmation of that member's verdict. A member running the apply's plan
// runs exactly the statements, and the verdicts, of the plan being applied.
//
// This holds even when the primary plan runs the identical statement directly,
// unlike an unsafe change the primary plan also carries
// (rejectMemberUndisclosedUnsafe). An unsafe change's consequence is the
// statement's own, so disclosing it for one target discloses it for every
// target running it. A direct statement's consequence is its table's: it blocks
// that table's writes for as long as the statement runs, and the primary plan
// names the primary target's table with the size the planner measured there.
// Another target's copy of the table was measured on its own and can be any
// size under the bound. Only a pull request apply-confirm confirms that
// target's verdict, given on the comment that shows it with its own measured
// reason under that target. A rollout-wide apply over the API confirms no
// other target's verdict, so that target's direct change runs from an apply
// narrowed to it, where its plan is the plan being applied.
func rejectUnconfirmedMemberDirectExecution(member applyMember, applyPlan *storage.Plan) error {
	if member.Plan == applyPlan {
		return nil
	}
	if table := firstDirectExecutionTableExcept(member.Plan, applyPlan.HiddenTableDrops()); table != "" {
		return &MemberWorkRefusedError{Err: fmt.Errorf("rollout member %s: plan %s runs table %q as direct-execution DDL, and an apply of the whole rollout from plan %s runs another target's direct-execution DDL only from a pull request apply-confirm on the comment that discloses it under that target. Plan and apply the member with its target to run its own plan",
			member.MemberID(), member.Plan.PlanIdentifier, table, applyPlan.PlanIdentifier)}
	}
	return nil
}

// firstDirectExecutionTable returns the table of the first change the plan
// routes to direct execution, across namespace-level and per-shard changes, or
// "" when it routes none.
func firstDirectExecutionTableExcept(plan *storage.Plan, hiddenDrops []string) string {
	for _, change := range plan.FlatDDLChanges() {
		if change.DirectExecution() && !isRequestedHiddenDrop(hiddenDrops, change) {
			return change.Table
		}
	}
	for _, shard := range plan.Shards {
		for _, change := range shard.Changes {
			if change.DirectExecution() {
				return change.Table
			}
		}
	}
	return ""
}

// rejectMemberWorkAnEmptyPrimaryPlanCannotCarry refuses a member's work that
// an apply created from an empty primary plan cannot run as it was planned. The
// PR apply refuses the same work before it asks for confirmation; this is the
// check every caller creating such an apply passes through.
func rejectMemberWorkAnEmptyPrimaryPlanCannotCarry(member applyMember) error {
	if reason := MemberWorkAConvergedPrimaryPlanCannotRun(member.Plan); reason != "" {
		return &MemberWorkRefusedError{Err: fmt.Errorf("rollout member %s: plan %s %s, which an apply whose primary target is already at the desired schema cannot run",
			member.MemberID(), member.Plan.PlanIdentifier, reason)}
	}
	return nil
}

// MemberWorkAConvergedPrimaryPlanCannotRun describes the first thing in a
// member's plan that an apply created from an empty primary plan cannot run as
// it was planned, or returns "" when there is none. The description names only
// tables and namespaces, so it is fit for a PR comment.
//
// The apply's shape, whether a per-shard fan-out, a finalizer, or one work
// operation per member, is chosen from the apply's own plan, so an empty one
// leaves every member on one work operation per member. Per-shard changes and
// finalizer work have no place in that shape, and a member carrying only them
// would be settled as having nothing to do while its target never got the
// change. Blocked changes never run. Unsafe and direct-execution changes are
// not refused: the plan comment discloses each under the member that runs it,
// an unsafe change still needs the opt-in, and apply-confirm re-checks that
// each member's statements, execution modes and unsafe verdicts are the ones confirmed. A
// caller shown only the primary plan is refused a member's unsafe change at
// apply creation instead (rejectMemberUndisclosedUnsafe).
func MemberWorkAConvergedPrimaryPlanCannotRun(plan *storage.Plan) string {
	if plan.BlockedApplyError() != nil {
		return "carries changes its target's engine refuses"
	}
	if shards := changingShardsByNamespace(plan.Shards); len(shards) > 0 {
		return "carries per-shard changes"
	}
	if namespaces := plan.FinalizerNamespaces(); len(namespaces) > 0 {
		return fmt.Sprintf("finalizes namespaces %v", namespaces)
	}
	return ""
}

// rejectMemberUndisclosedUnsafe refuses a member planned on its own whose plan
// carries an unsafe change the primary plan does not, for an apply whose
// caller was shown only the primary plan, whatever the command's flags. That
// caller's unsafe opt-in was given against the primary plan's disclosure, so a
// member's unsafe change runs under it only when the primary plan carries the
// same change, which the disclosure named (RV-3). A member running the apply's
// plan runs exactly the changes that disclosure names.
//
// The refusal is a MemberPlanRefusedError naming the target, the way the plan
// comment names it, and the change's table or namespace.
func rejectMemberUndisclosedUnsafe(member applyMember, target string, applyPlan *storage.Plan) error {
	if member.Plan == applyPlan {
		return nil
	}
	change, ok := firstUndisclosedMemberUnsafeChange(applyPlan, member.Plan)
	if !ok {
		return nil
	}
	return &MemberPlanRefusedError{
		MemberID: member.MemberID(), Target: target, Refusal: MemberPlanUndisclosedUnsafe,
		Table: change.Table, Namespace: change.Namespace,
		Err: fmt.Errorf("plan %s %s, so the disclosure on the primary target's plan %s never named it and no opt-in covers it",
			member.Plan.PlanIdentifier, change.description(), applyPlan.PlanIdentifier),
	}
}

// undisclosedUnsafeChange is an unsafe change in a member's own plan that the
// primary plan does not carry: a table change, or, when Table is empty, a
// namespace's VSchema change.
type undisclosedUnsafeChange struct {
	Table string
	// Namespace is the VSchema change's namespace, empty for a table change.
	Namespace string
	// StatementDiffers is set for a table change on a table the primary plan
	// also changes unsafely, with a statement that is not the one it discloses.
	StatementDiffers bool
}

func (c undisclosedUnsafeChange) description() string {
	switch {
	case c.Table != "" && c.StatementDiffers:
		return fmt.Sprintf("carries an unsafe change for table %q whose statement differs from the one the primary target's plan discloses for that table", c.Table)
	case c.Table != "":
		return fmt.Sprintf("carries an unsafe change for table %q that the primary target's plan does not carry", c.Table)
	default:
		return fmt.Sprintf("carries an unsafe VSchema change in namespace %q that the primary target's plan does not carry", c.Namespace)
	}
}

// firstUndisclosedMemberUnsafeChange returns the first unsafe change in the
// member's own plan that the primary plan does not carry, and whether there
// is one. An empty primary plan discloses nothing, so every unsafe member
// change is undisclosed.
//
// A table change is the same when it touches the same namespace's table with
// the same operation and a statement sameUnsafeStatement reads as the same; a
// VSchema change, when it is the same namespace's change for the same reason.
// The whole statement is compared, not each of its clauses: a member whose
// ALTER drops the column the reviewed ALTER drops, without the column the
// reviewed ALTER also adds, runs a statement the disclosure never showed, and
// the description says the statements differ so the operator knows which.
func firstUndisclosedMemberUnsafeChange(primary, member *storage.Plan) (undisclosedUnsafeChange, bool) {
	disclosed := primary.UnsafeDDLChanges()
	for _, change := range member.UnsafeDDLChanges() {
		if isRequestedHiddenDrop(primary.HiddenTableDrops(), change) {
			continue
		}
		if slices.ContainsFunc(disclosed, func(named storage.TableChange) bool {
			return sameUnsafeTableChange(member.DatabaseType, named, change)
		}) {
			continue
		}
		differs := slices.ContainsFunc(disclosed, func(named storage.TableChange) bool {
			return named.Namespace == change.Namespace && named.Table == change.Table
		})
		return undisclosedUnsafeChange{Table: change.Table, StatementDiffers: differs}, true
	}
	disclosedVSchema := primary.UnsafeVSchemaChanges()
	for _, change := range member.UnsafeVSchemaChanges() {
		if !slices.Contains(disclosedVSchema, change) {
			return undisclosedUnsafeChange{Namespace: change.Namespace}, true
		}
	}
	return undisclosedUnsafeChange{}, false
}

func sameUnsafeTableChange(databaseType string, a, b storage.TableChange) bool {
	return a.Namespace == b.Namespace && a.Table == b.Table && a.Operation == b.Operation && sameUnsafeStatement(databaseType, a.DDL, b.DDL)
}

// sameUnsafeStatement reports whether two statements for one namespace's table
// are the same change the way the comment groups targets: canonicalized by the
// dialect's parser with the schema qualifier of the relation they change
// removed (ddl.StatementParser.CanonicalizeUnqualified, the form the review-time
// rollup keys members on). Two targets that map one namespace to differently
// named physical schemas render one change with two qualifiers, and the comment
// shows them as one group, so the disclosure of one names the other. A statement
// the parser cannot read canonicalizes to itself, and a dialect without a parser
// compares byte for byte, so an unreadable statement only ever reads as
// undisclosed.
func sameUnsafeStatement(databaseType, a, b string) bool {
	if a == b {
		return true
	}
	parser, err := ddl.ParserForDialect(schema.DialectForDatabaseType(databaseType))
	if err != nil {
		return false
	}
	return parser.CanonicalizeUnqualified(a) == parser.CanonicalizeUnqualified(b)
}

func rejectUnsafeStoredPlanWithoutOptIn(plan *storage.Plan, applyOpts storage.ApplyOptions) error {
	if applyOpts.AllowUnsafe {
		return nil
	}
	if unsafeChanges := plan.UnsafeDDLChanges(); len(unsafeChanges) > 0 {
		change := unsafeChanges[0]
		return &unsafeOptInRequiredError{PlanID: plan.PlanIdentifier, Table: change.Table, Reason: change.UnsafeOptInReason()}
	}
	if vschemaChanges := plan.UnsafeVSchemaChanges(); len(vschemaChanges) > 0 {
		change := vschemaChanges[0]
		return &unsafeOptInRequiredError{PlanID: plan.PlanIdentifier, VSchema: true, Namespace: change.Namespace, Reason: change.Reason}
	}
	return nil
}

// applyTaskChanges returns the per-table DDL changes that become apply tasks.
// VSchema application is no longer modeled as a synthetic task: PlanetScale
// surfaces its VSchema status/diff from engine resume metadata, and a sharded
// apply runs VSchema as a task-less group_finalizer derived from the plan.
func applyTaskChanges(plan *storage.Plan) []storage.TableChange {
	return plan.FlatDDLChanges()
}

func buildApplyOperationGroups(
	plan *storage.Plan,
	taskChanges []storage.TableChange,
	members []applyMember,
	environment string,
	applyOpts storage.ApplyOptions,
	cutoverPolicy string,
	onFailure string,
	now time.Time,
) ([]*storage.ApplyOperationWithTasks, bool, error) {
	// Fan a plan out per shard whenever it carries per-shard changes. Only an
	// instance-local sharded engine (Strata) produces those, so an
	// externally-authoritative engine (e.g. PlanetScale) — whose plans never
	// carry per-shard changes — is never fanned out, regardless of transport.
	keys := newMemberOperationKeys(members)
	shape := operationShapeOf(plan, taskChanges)
	for _, member := range members {
		if err := rejectMemberWorkOutsideShape(member, plan, shape); err != nil {
			return nil, false, err
		}
	}
	if err := refuseShardNarrowingOutsideShape(plan, applyOpts.NarrowedToShards, shape); err != nil {
		return nil, false, err
	}
	if shape == operationShapeSharded {
		groups, err := buildShardedApplyOperationGroups(plan, members, keys, environment, applyOpts, cutoverPolicy, onFailure, now)
		if err != nil {
			return nil, false, err
		}
		return groups, true, nil
	}

	// A finalizer-only plan carries no per-table work: its only change is one
	// or more namespaces' finalizers — a VSchema document to apply, or a
	// finalize the engine asked for — which are never modeled as task rows.
	// Shape it as one deployment-scoped task-less group_finalizer per target —
	// the kind whose drive finalizes every such namespace from the plan in a
	// single engine apply — so no work operation is ever created without tasks
	// to drive. One operation, not one per namespace: a branch-based engine
	// stands up one branch covering the whole deployment and validates every
	// keyspace in it, so splitting the namespaces across operations would have
	// each drive validating keyspaces whose VSchema it never applied.
	if shape == operationShapeFinalizer {
		groups := make([]*storage.ApplyOperationWithTasks, 0, len(members))
		for _, member := range members {
			operationKey, err := keys.qualify(member, finalizerOperationKeySegment)
			if err != nil {
				return nil, false, err
			}
			operation := newPendingApplyOperation(member, plan, operationKey, cutoverPolicy, onFailure, now)
			operation.OperationKind = storage.ApplyOperationKindGroupFinalizer
			if memberAlreadyConverged(member, plan) {
				// A member planned on its own that already holds the change has
				// no namespace to finalize, so a finalizer driven from its plan
				// could never run. It is recorded as the settled work it is, as
				// the other shapes record it; the primary plan has finalizer
				// work, so the apply keeps a drivable operation.
				settleAlreadyConverged(operation, now)
			}
			groups = append(groups, &storage.ApplyOperationWithTasks{Operation: operation})
		}
		return groups, false, nil
	}

	// Past this point the apply runs as one work operation per target with no
	// finalizer. That shape carries a VSchema change inside the work itself,
	// but it has nowhere to run a finalize the engine asked for, so refuse the
	// plan rather than complete an apply that skipped it.
	for _, member := range members {
		if namespaces := member.Plan.EngineFinalizedNamespaces(); len(namespaces) > 0 {
			return nil, false, operatorMessagef("plan %s asks to finalize namespaces %v after their DDL, but its changes carry no per-shard plan to schedule a group finalizer behind. Re-plan, and report this if it repeats",
				member.Plan.PlanIdentifier, namespaces)
		}
	}

	if runsTableByTable(keys, members) {
		groups, err := buildTableStepOperationGroups(plan, members, keys, environment, applyOpts, cutoverPolicy, onFailure, now)
		if err != nil {
			return nil, false, err
		}
		return groups, false, nil
	}

	groups := make([]*storage.ApplyOperationWithTasks, 0, len(members))
	for _, member := range members {
		// A member planned on its own runs its own changes, not the apply plan's:
		// its target holds a schema the apply plan never described.
		memberChanges := applyTaskChanges(member.Plan)
		tasks := buildApplyTasks(member.Plan, storage.NewPlanChangeOrdinals(member.Plan), memberChanges, environment, applyOpts, "", now)
		operationKey, err := keys.qualify(member, "")
		if err != nil {
			return nil, false, err
		}
		groups = append(groups, &storage.ApplyOperationWithTasks{
			Operation: newPendingApplyOperation(member, plan, operationKey, cutoverPolicy, onFailure, now),
			Tasks:     tasks,
		})
	}
	settleConvergedMemberOperations(groups, now)
	return groups, false, nil
}

// settleConvergedMemberOperations records the members that had nothing left to
// run as completed at creation, once the rollout is known to have work
// somewhere. A member planned on its own can already hold the reviewed change,
// so its plan has nothing left to run, and it still belongs to the rollout:
// dropping it would make the apply silently address fewer targets than the
// operator asked for, while a pending work operation with no tasks can never be
// driven and would halt the rollout. So it is recorded as the already-settled
// work it is.
//
// "Already settled" only means anything against an apply that is going
// somewhere. When no member has work, the apply has nothing to drive at all,
// and settling its operations would turn that into an apply admitted with every
// operation terminal before a driver ever saw it — holding the database lock
// with nothing left to resolve it. An apply must keep at least one drivable
// operation, so an empty one is left pending for storage to refuse.
func settleConvergedMemberOperations(groups []*storage.ApplyOperationWithTasks, now time.Time) {
	drivable := false
	for _, group := range groups {
		if len(group.Tasks) > 0 {
			drivable = true
			break
		}
	}
	if !drivable {
		return
	}
	for _, group := range groups {
		if len(group.Tasks) > 0 {
			continue
		}
		settleAlreadyConverged(group.Operation, now)
	}
}

// settleAlreadyConverged records an operation as the completed work of a target
// that already held the change, so nothing runs there. It is completed but never
// started: no driver claims it and nothing runs on its target. Leaving StartedAt
// unset keeps it out of the earliest-start calculation the apply's progress
// summary makes. The AlreadyConverged mark is what tells it apart from an
// operation a reaper settled to its parent's outcome, which is completed and
// never started too but says nothing about its target's schema.
func settleAlreadyConverged(op *storage.ApplyOperation, now time.Time) {
	op.State = state.ApplyOperation.Completed
	op.CompletedAt = &now
	op.AlreadyConverged = true
}

// memberAlreadyConverged reports whether a member runs a plan of its own that
// has nothing left to do. A member running the apply's plan is never settled
// here: its work is the apply's.
func memberAlreadyConverged(member applyMember, applyPlan *storage.Plan) bool {
	return member.Plan != applyPlan && !member.Plan.HasWork()
}

// operationShape is how an apply's work is laid out as operations. One shape is
// chosen per apply, from the apply's own plan, and every member is built into
// it.
type operationShape int

const (
	// operationShapePerMember is one work operation per member carrying that
	// member's table changes, with any VSchema change riding inside the work.
	operationShapePerMember operationShape = iota
	// operationShapeSharded is one work operation per changing shard and table,
	// plus a finalizer per namespace that needs one.
	operationShapeSharded
	// operationShapeFinalizer is one task-less finalizer per member.
	operationShapeFinalizer
)

func (s operationShape) String() string {
	switch s {
	case operationShapeSharded:
		return "per-shard operations"
	case operationShapeFinalizer:
		return "a namespace finalizer only"
	default:
		return "one table-by-table work operation per target"
	}
}

// operationShapeOf is the shape a plan's work is laid out in when it is the
// apply's own plan.
func operationShapeOf(plan *storage.Plan, taskChanges []storage.TableChange) operationShape {
	switch {
	case canBuildShardedOperationGroups(plan, taskChanges):
		return operationShapeSharded
	case len(taskChanges) == 0 && len(plan.FinalizerNamespaces()) > 0:
		return operationShapeFinalizer
	default:
		return operationShapePerMember
	}
}

// rejectMemberWorkOutsideShape refuses a member whose own plan has work the
// apply's shape has no place for.
//
// A member planned against its own live schema can need a different shape than
// the primary plan: a target whose only change is its VSchema, one with
// per-shard changes under the primary plan without them, or the reverse. Built
// into the apply's shape anyway, that work gets no operation at all, or an
// operation with no tasks that is settled as done, and the member reads as
// converged while its target never got the change. So the member must need the
// same shape, and outside the per-shard shape every namespace with changing
// shards must carry the table statements its work is built from. The reviewed
// plan is held to the second rule as well, since it chose the shape without
// being checked against it. A member with no work fits every shape.
func rejectMemberWorkOutsideShape(member applyMember, applyPlan *storage.Plan, shape operationShape) error {
	if reason := memberWorkOutsideShape(member.Plan, applyPlan, shape); reason != "" {
		return &MemberWorkRefusedError{Err: fmt.Errorf("rollout member %s: plan %s %s, so the apply was not created rather than mark the target done without its change",
			member.MemberID(), member.Plan.PlanIdentifier, reason)}
	}
	return nil
}

// memberWorkOutsideShape describes the work in memberPlan that an apply of
// shape, chosen from applyPlan, has no place for, or returns "" when it fits.
func memberWorkOutsideShape(memberPlan, applyPlan *storage.Plan, shape operationShape) string {
	if !memberPlan.HasWork() {
		return ""
	}
	memberChanges := applyTaskChanges(memberPlan)
	if memberPlan != applyPlan {
		if needs := operationShapeOf(memberPlan, memberChanges); needs != shape {
			return fmt.Sprintf("needs %s, but this apply runs %s, chosen from the primary target's plan", needs, shape)
		}
	}
	if shape == operationShapeSharded {
		return ""
	}
	if namespaces := shardWorkWithoutTableChanges(memberPlan, memberChanges); len(namespaces) > 0 {
		return fmt.Sprintf("has per-shard changes in namespaces %v with no table statements to run them from, and this apply runs %s", namespaces, shape)
	}
	return ""
}

// MemberWorkThePrimaryPlanCannotRun describes the first thing in a member's
// own plan that apply creation refuses for a pull request apply-confirm when
// the apply is created from primary, or returns "" when there is none: a
// blocked change, or work the apply's shape has no place for. It asks what
// createStoredApply asks of each member, so a caller can refuse before it pins
// a confirmation that apply creation would refuse. A member's direct-execution
// and unsafe changes are not among them: the comment discloses each under the
// target that runs it, and an unsafe change needs the opt-in like the primary
// plan's own. The description names only tables, namespaces, and the apply's
// shape, so it is fit for a PR comment.
func MemberWorkThePrimaryPlanCannotRun(primary, member *storage.Plan) string {
	if member.BlockedApplyError() != nil {
		return "carries changes its target's engine refuses"
	}
	return memberWorkOutsideShape(member, primary, operationShapeOf(primary, applyTaskChanges(primary)))
}

// shardWorkWithoutTableChanges returns, in sorted order, the namespaces whose
// shards have changes of their own while the plan carries no table change for
// the namespace. Outside the per-shard shape a namespace's work is built from
// its table changes alone, so those shards' changes would have no operation.
func shardWorkWithoutTableChanges(plan *storage.Plan, taskChanges []storage.TableChange) []string {
	withTableChanges := make(map[string]bool, len(taskChanges))
	for _, change := range taskChanges {
		withTableChanges[change.Namespace] = true
	}
	var namespaces []string
	for namespace := range changingShardsByNamespace(plan.Shards) {
		if !withTableChanges[namespace] {
			namespaces = append(namespaces, namespace)
		}
	}
	sort.Strings(namespaces)
	return namespaces
}

// buildNamespaceFinalizerOperations builds one task-less group_finalizer per
// namespace in the plan that needs one — its VSchema changes, or the engine
// asked to finalize it — for one target. The finalizer runs once the
// namespace's shard work (if any) completes; it is driven from the plan
// (reconstructed by namespace at drive time), not from a synthetic task. A
// namespace with no shard work still gets a finalizer so its VSchema change or
// requested finalize is never dropped.
func buildNamespaceFinalizerOperations(
	applyPlan *storage.Plan,
	member applyMember,
	keys memberOperationKeys,
	cutoverPolicy string,
	onFailure string,
	now time.Time,
) ([]*storage.ApplyOperationWithTasks, error) {
	namespaces := member.Plan.FinalizerNamespaces()
	groups := make([]*storage.ApplyOperationWithTasks, 0, len(namespaces))
	for _, namespace := range namespaces {
		if err := validateOperationKeyPart("namespace", namespace); err != nil {
			return nil, err
		}
		operationKey, err := keys.qualify(member, finalizerOperationKey(namespace))
		if err != nil {
			return nil, err
		}
		if len(operationKey) > applyOperationKeyMaxLen {
			return nil, fmt.Errorf("operation key for namespace %q finalizer exceeds %d characters", namespace, applyOperationKeyMaxLen)
		}
		operation := newPendingApplyOperation(member, applyPlan, operationKey, cutoverPolicy, onFailure, now)
		operation.OperationKind = storage.ApplyOperationKindGroupFinalizer
		groups = append(groups, &storage.ApplyOperationWithTasks{
			Operation: operation,
		})
	}
	return groups, nil
}

func canBuildShardedOperationGroups(plan *storage.Plan, taskChanges []storage.TableChange) bool {
	if plan == nil || len(plan.Shards) == 0 || len(taskChanges) == 0 {
		return false
	}
	shardsByNamespace := changingShardsByNamespace(plan.Shards)
	if len(shardsByNamespace) == 0 {
		return false
	}
	hasWorkChange := false
	for _, ddlChange := range taskChanges {
		if ddlChange.DDL == "" || ddlChange.Table == "" {
			return false
		}
		if len(shardsByNamespace[ddlChange.Namespace]) == 0 {
			return false
		}
		hasWorkChange = true
	}
	return hasWorkChange
}

func buildShardedApplyOperationGroups(
	applyPlan *storage.Plan,
	members []applyMember,
	keys memberOperationKeys,
	environment string,
	applyOpts storage.ApplyOptions,
	cutoverPolicy string,
	onFailure string,
	now time.Time,
) ([]*storage.ApplyOperationWithTasks, error) {
	groups := make([]*storage.ApplyOperationWithTasks, 0, len(members)*(len(applyPlan.Shards)+1))
	// One group per (member, operation key). A member is identified by its
	// deployment and target together, so two targets of one deployment get their
	// own groups instead of one member's shard work being folded into the other's.
	groupsByMemberAndKey := make(map[string]*storage.ApplyOperationWithTasks)
	for _, member := range members {
		if memberAlreadyConverged(member, applyPlan) {
			// A member planned on its own that already holds the change has no
			// changing shard and no namespace to finalize, so it would get no
			// operation at all and the apply would address fewer targets than
			// the rollout has. It is recorded as the settled work it is, as the
			// other shapes record it; the primary plan has per-shard work, so the
			// apply keeps a drivable operation.
			operationKey, err := keys.qualify(member, "")
			if err != nil {
				return nil, err
			}
			operation := newPendingApplyOperation(member, applyPlan, operationKey, cutoverPolicy, onFailure, now)
			settleAlreadyConverged(operation, now)
			groups = append(groups, &storage.ApplyOperationWithTasks{Operation: operation})
			continue
		}
		// A member planned on its own carries its own shards and changes; a member
		// of a mirrored environment carries the apply's plan, so this is the same
		// shard set for every member there.
		shardsByNamespace := changingShardsByNamespace(member.Plan.Shards)
		if len(applyOpts.NarrowedToShards) > 0 {
			shardsByNamespace = shardsNamed(shardsByNamespace, applyOpts.NarrowedToShards)
		}
		namespaces := make([]string, 0, len(shardsByNamespace))
		for namespace := range shardsByNamespace {
			namespaces = append(namespaces, namespace)
		}
		sort.Strings(namespaces)

		for _, namespace := range namespaces {
			for _, shard := range shardsByNamespace[namespace] {
				// Each shard is driven from its own changes; it is in
				// shardsByNamespace only because those changes are non-empty.
				// A task's ordinal is its change's position among the shard's
				// changes to its table, the list the drive reads its engine
				// record from (storage.PlanShardChangesByTable).
				changesToTable := map[string]int{}
				for _, ddlChange := range shard.Changes {
					// Fail closed on a malformed per-shard change rather than building
					// an operation key or engine request from empty/mismatched fields.
					if strings.TrimSpace(ddlChange.Table) == "" || strings.TrimSpace(ddlChange.DDL) == "" || strings.TrimSpace(ddlChange.Operation) == "" {
						return nil, fmt.Errorf("namespace %q shard %q has a change with an empty table, DDL, or operation", namespace, shard.Shard)
					}
					if ddlChange.Namespace != "" && ddlChange.Namespace != namespace {
						return nil, fmt.Errorf("namespace %q shard %q change for table %q has mismatched namespace %q", namespace, shard.Shard, ddlChange.Table, ddlChange.Namespace)
					}
					if err := validateShardOperationKeyParts(namespace, shard.Shard, ddlChange.Table); err != nil {
						return nil, err
					}
					operationKey, err := keys.qualify(member, storage.ShardOperationKey(namespace, shard.Shard, ddlChange.Table))
					if err != nil {
						return nil, err
					}
					if len(operationKey) > applyOperationKeyMaxLen {
						return nil, fmt.Errorf("operation key for namespace %q shard %q table %q exceeds %d characters", namespace, shard.Shard, ddlChange.Table, applyOperationKeyMaxLen)
					}
					if len(shard.Placement) > storage.PlacementMaxLen {
						return nil, fmt.Errorf("placement for namespace %q shard %q exceeds %d characters", namespace, shard.Shard, storage.PlacementMaxLen)
					}
					groupKey := member.MemberID() + "\x00" + operationKey
					group := groupsByMemberAndKey[groupKey]
					if group == nil {
						operation := newPendingApplyOperation(member, applyPlan, operationKey, cutoverPolicy, onFailure, now)
						operation.Placement = shard.Placement
						group = &storage.ApplyOperationWithTasks{Operation: operation}
						groupsByMemberAndKey[groupKey] = group
						groups = append(groups, group)
					}
					task := buildApplyTask(member.Plan, ddlChange, environment, applyOpts, shard.Shard, now)
					changesToTable[ddlChange.Table]++
					task.PlanChangeOrdinal = changesToTable[ddlChange.Table]
					group.Tasks = append(group.Tasks, task)
				}
			}
		}
		// A namespace's finalizer runs once every shard has the change, so an
		// apply narrowed to some shards holds it for the apply that finishes
		// the rollout, which plans the shards changed here as having none.
		if len(applyOpts.NarrowedToShards) > 0 {
			continue
		}
		finalizers, err := buildNamespaceFinalizerOperations(applyPlan, member, keys, cutoverPolicy, onFailure, now)
		if err != nil {
			return nil, err
		}
		groups = append(groups, finalizers...)
	}
	return groups, nil
}

// memberOperationKeys decides how one apply's operation keys are qualified.
//
// An operation is unique on (apply, deployment, operation key), so a deployment
// addressing several targets needs the target in the key or its members collide
// on one row. A deployment addressing one target does not: its key is already
// unique, and naming the target would change the shape of every key every
// existing reader parses, for no gain. So the target leads the key exactly where
// the deployment stops identifying the member — the same rule that decides
// whether an operator sees a member named "eu" or "eu/shop-002".
//
// Keeping both shapes live is what makes widening the rule later a change to
// this one predicate: readers already recover the scoped key by matching the
// operation's own target rather than by counting components.
type memberOperationKeys struct {
	multiTargetDeployments map[string]bool
}

func newMemberOperationKeys(members []applyMember) memberOperationKeys {
	targets := make([]routing.ExecutionTarget, len(members))
	for i, member := range members {
		targets[i] = member.Target
	}
	return memberOperationKeys{multiTargetDeployments: routing.MultiTargetDeployments(targets)}
}

// qualify returns the operation key for one member's scoped work. scopedKey is
// the key within the member — a shard key, a finalizer key, or empty for work
// covering the whole target.
func (k memberOperationKeys) qualify(member applyMember, scopedKey string) (string, error) {
	if !k.multiTargetDeployments[member.Target.Deployment] {
		return scopedKey, nil
	}
	// The config that admits a target refuses the delimiter in its name, but a
	// stored plan can carry a target from a config that no longer applies. A key
	// that cannot be split back into the target it came from is not recoverable
	// once written, so it is refused here too.
	if err := validateOperationKeyPart("target", member.Target.Target); err != nil {
		return "", err
	}
	return storage.TargetOperationKey(member.Target.Target, scopedKey), nil
}

func validateShardOperationKeyParts(namespace, shard, table string) error {
	for _, part := range []struct {
		label string
		value string
	}{
		{label: "namespace", value: namespace},
		{label: "shard", value: shard},
		{label: "table", value: table},
	} {
		if err := validateOperationKeyPart(part.label, part.value); err != nil {
			return err
		}
	}
	return nil
}

func validateOperationKeyPart(label, value string) error {
	if strings.Contains(value, storage.OperationKeyDelimiter) {
		return fmt.Errorf("operation key %s component %q contains reserved delimiter %q", label, value, storage.OperationKeyDelimiter)
	}
	return nil
}

func changingShardsByNamespace(shards []storage.ShardPlan) map[string][]storage.ShardPlan {
	shardsByNamespace := make(map[string][]storage.ShardPlan)
	for _, shard := range shards {
		// A shard is changing iff it carries its own changes.
		if len(shard.Changes) == 0 {
			continue
		}
		shardsByNamespace[shard.Namespace] = append(shardsByNamespace[shard.Namespace], shard)
	}
	for namespace := range shardsByNamespace {
		sort.Slice(shardsByNamespace[namespace], func(i, j int) bool {
			return shardsByNamespace[namespace][i].Shard < shardsByNamespace[namespace][j].Shard
		})
	}
	return shardsByNamespace
}

func finalizerOperationKey(namespace string) string {
	return namespace + storage.OperationKeyDelimiter + finalizerOperationKeySegment
}

// newPendingApplyOperation builds one member's pending operation.
//
// applyPlan is the plan the apply itself was created from. PlanID is stamped
// only when the member runs a different plan, so an operation names a plan of
// its own exactly when it was planned on its own — every other operation runs
// its apply's plan, which is what an unset PlanID already means.
func newPendingApplyOperation(member applyMember, applyPlan *storage.Plan, operationKey, cutoverPolicy, onFailure string, now time.Time) *storage.ApplyOperation {
	op := &storage.ApplyOperation{
		Deployment:    member.Target.Deployment,
		OperationKey:  operationKey,
		OperationKind: storage.ApplyOperationKindWork,
		Target:        member.Target.Target,
		State:         state.ApplyOperation.Pending,
		CutoverPolicy: cutoverPolicy,
		OnFailure:     onFailure,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if member.Plan != nil && applyPlan != nil && member.Plan.ID != applyPlan.ID {
		op.PlanID = member.Plan.ID
	}
	return op
}

func buildApplyTasks(
	plan *storage.Plan,
	ordinals *storage.PlanChangeOrdinals,
	taskChanges []storage.TableChange,
	environment string,
	applyOpts storage.ApplyOptions,
	shard string,
	now time.Time,
) []*storage.Task {
	tasks := make([]*storage.Task, 0, len(taskChanges))
	for _, ddlChange := range taskChanges {
		tasks = append(tasks, buildApplyTask(plan, ddlChange, environment, applyOpts, shard, now))
	}
	ordinals.Assign(tasks)
	return tasks
}

// buildApplyTask is the pending task row for one of plan's changes, with the
// engine the plan's database type runs on and the apply's options.
func buildApplyTask(plan *storage.Plan, ddlChange storage.TableChange, environment string, applyOpts storage.ApplyOptions, shard string, now time.Time) *storage.Task {
	task := storage.NewPlanTask(plan, ddlChange, shard, now)
	task.Environment, task.Engine, task.Options = environment, storage.EngineForType(plan.DatabaseType), storage.MarshalApplyOptions(applyOpts)
	return task
}

// rollbackDrops says what a rollback plan does with a table the apply dropped.
type rollbackDrops int

const (
	// rollbackCreatesDrops plans a dropped table as a CREATE, which brings
	// it back empty.
	rollbackCreatesDrops rollbackDrops = iota
	// rollbackRestoresDrops plans a dropped table whose copy is still in
	// quarantine as a restore of that copy, rows included, and keeps the
	// CREATE for any other dropped table.
	rollbackRestoresDrops
)

// ExecuteRollbackPlanForApply generates a rollback plan for a specific apply,
// planning every table the apply dropped as a CREATE. A rollback for a client
// that does not show restores plans this way.
func (s *Service) ExecuteRollbackPlanForApply(ctx context.Context, apply *storage.Apply) (*apitypes.PlanResponse, error) {
	return s.executeRollbackPlan(ctx, apply, rollbackCreatesDrops)
}

// ExecuteRollbackPlanRestoringDrops generates a rollback plan for a specific
// apply that restores each table the apply dropped from its quarantined copy,
// when the copy is still there.
func (s *Service) ExecuteRollbackPlanRestoringDrops(ctx context.Context, apply *storage.Apply) (*apitypes.PlanResponse, error) {
	return s.executeRollbackPlan(ctx, apply, rollbackRestoresDrops)
}

func (s *Service) executeRollbackPlan(ctx context.Context, apply *storage.Apply, dropsMode rollbackDrops) (*apitypes.PlanResponse, error) {
	// Every caller resolves the apply through the rollback source guardrails
	// first, so a nil apply is a programmer invariant violation: an internal
	// failure that retrying the same request cannot repair.
	if apply == nil {
		return nil, terminalControlf("apply is required")
	}
	if !state.IsState(apply.State, state.Apply.Completed) {
		return nil, controlConflictf("apply %s is in state %q. Only completed applies can be rolled back", apply.ApplyIdentifier, apply.State)
	}
	if err := refuseShardNarrowedRollback(apply); err != nil {
		s.logger.Warn("rollback refused: the apply changed only some shards, and a rollback would run on every shard",
			append(apply.LogAttrs(), "narrowed_to_shards", apply.GetOptions().NarrowedToShards)...)
		return nil, err
	}
	plan, err := s.storage.Plans().GetByID(ctx, apply.PlanID)
	if err != nil {
		return nil, fmt.Errorf("get rollback source plan: %w", err)
	}
	if plan == nil {
		return nil, terminalControlf("plan not found for apply %s", apply.ApplyIdentifier)
	}
	if !rollbackSourcePlanMatchesApply(plan, apply) {
		return nil, terminalControlf("source plan %s belongs to %s/%s/%s, not apply %s for %s/%s/%s",
			plan.PlanIdentifier, plan.Database, plan.DatabaseType, plan.Environment,
			apply.ApplyIdentifier, apply.Database, apply.DatabaseType, apply.Environment)
	}
	schemaFiles, err := rollbackSchemaFiles(plan)
	if err != nil {
		return nil, authoredTerminalControlf("rollback source plan is invalid: %w", err)
	}

	deployment, err := storedDeploymentForApply(apply)
	if err != nil {
		return nil, authoredTerminalControlf("rollback source apply is invalid: %w", err)
	}
	if plan.Target == "" {
		return nil, terminalControlf("plan %s is missing server-side routing metadata field %q. Create a new plan and retry rollback", plan.PlanIdentifier, "target")
	}
	if err := s.refuseMultiTargetRollback(ctx, apply, routing.ExecutionTarget{Deployment: deployment, Target: plan.Target}); err != nil {
		return nil, err
	}
	// A deployment missing from the server configuration, or configured in a way
	// that can never produce a client, fails the same way on every attempt, so
	// that answer is terminal. A secrets lookup for the DSN or token that failed
	// can clear on a later attempt, so it stays retryable. The raw cause can carry DSN or host
	// fragments and goes only to the server log; the returned error carries a
	// message SchemaBot wrote, because the webhook posts it to the PR.
	client, err := s.TernClient(deployment, apply.Environment)
	if err != nil {
		s.logger.Error("failed to create Tern client",
			append(apply.LogAttrs(),
				"operation", "rollback_plan", "error", err)...)
		return nil, controlTernClientFailure(apply, deployment, err)
	}

	prNumber := int32(apply.PullRequest)
	req := PlanRequest{
		Database:    apply.Database,
		Environment: apply.Environment,
		Type:        apply.DatabaseType,
		SchemaFiles: schemaFiles,
		Repository:  apply.Repository,
		PullRequest: &prNumber,
		// The rollback restores the schema the source plan captured, and that
		// capture never included the tables the plan's ignore_tables withheld.
		// Withholding them again is what keeps the rollback from proposing to
		// drop tables the repository asked SchemaBot to leave alone, and
		// carrying them on the request is what puts them on the rollback's own
		// stored plan, so a re-plan of *that* plan withholds them too.
		IgnoreTables: plan.IgnoreTables(),
		// The plan's drop_tables is deliberately not carried. A rollback
		// restores the schema the apply started from and never drops a table
		// of its own accord: a listed table that is still on the target is
		// left in place, skipped by its name as before the list existed.
	}
	recordedIgnoreTables := req.IgnoreTables
	ignored, err := engine.NewIgnoredTables(req.IgnoreTables)
	if err != nil {
		return nil, authoredTerminalControlf("rollback plan for database %q (%s): check the plan against ignore_tables: %w", apply.Database, apply.Environment, err)
	}
	// The rollback is worked out on diffs, which the data plane does not
	// store, so a candidate SchemaBot discards is never a plan anyone can
	// list or apply. The diff it settles on is the plan it stores.
	full, err := s.requestRollbackDiff(ctx, client, apply, deployment, plan.Target, req, recordedIgnoreTables)
	if err != nil {
		return nil, err
	}
	// A rollback runs only the inverse of the apply it reverses. The originals
	// cover every table of the namespace, so a table the apply never changed
	// still shows a difference when it drifted after the plan, such as a
	// column added outside SchemaBot or an index another apply left behind.
	// Those tables are re-planned withheld, as ignore_tables withholds a
	// table, so the engine plans and the apply runs only the apply's own
	// tables; the response names them instead of changing them.
	// A data plane that discards the exclusion answers with a drop of a
	// withheld table; that is refused for what it is before the plan is
	// scoped, since scoping would withhold the table again and fail on the
	// same answer with a less precise reason.
	if err := s.refuseWithheldDrops(req, ignored, deployment, full.GetChanges(), full.GetShards()); err != nil {
		return nil, authoredTerminalControlf("rollback plan for database %q (%s): %w", apply.Database, apply.Environment, err)
	}
	// A table the apply dropped comes back from its quarantined copy, rows
	// included, while every copy is still there. The rollback withholds it
	// like a table it leaves alone, so the plan does not create it empty.
	drops, err := s.rollbackRestoresFor(ctx, dropsMode, apply, plan, full)
	if err != nil {
		return nil, err
	}
	restores := drops.restores
	checked := full
	leftAlone := rollbackTablesOutsideSource(full, plan)
	if withheld := rollbackWithheldTableNames(leftAlone, restores); len(withheld) > 0 {
		withheldLabel := rollbackWithheldDescription(apply, leftAlone, restores)
		scopedReq := req
		scopedReq.IgnoreTables = append(slices.Clone(req.IgnoreTables), withheld...)
		scopedFiles, err := withoutRollbackLeftTables(apply.DatabaseType, req.SchemaFiles, withheld)
		if err != nil {
			s.logger.Warn("rollback plan could not leave the tables it withholds out of its schema files",
				append(apply.LogAttrs(), "operation", "rollback_plan", "withheld", withheld, "error", err)...)
			return nil, authoredTerminalControlf("rollback plan for database %q (%s): SchemaBot couldn't leave %s out of the schema files captured before it, "+
				"so it can't roll back only this apply. To undo it, revert its schema files in a new pull request",
				apply.Database, apply.Environment, withheldLabel)
		}
		scopedReq.SchemaFiles = scopedFiles
		scoped, err := s.requestRollbackDiff(ctx, client, apply, deployment, plan.Target, scopedReq, recordedIgnoreTables)
		if err != nil {
			return nil, err
		}
		if err := rollbackScopeKeptSourceChanges(full, scoped, plan, restores.keys()); err != nil {
			s.logger.Warn("rollback plan could not be scoped to the tables the source apply changed",
				append(apply.LogAttrs(), "operation", "rollback_plan", "withheld", withheld, "error", err)...)
			return nil, authoredTerminalControlf("rollback plan for database %q (%s): leaving out %s also changed the plan for the tables it did, "+
				"so SchemaBot can't roll back only this apply. To undo it, revert its schema files in a new pull request",
				apply.Database, apply.Environment, withheldLabel)
		}
		s.logger.Info("rollback plan withholds the tables the source apply did not change and the tables it restores from quarantine",
			append(apply.LogAttrs(), "operation", "rollback_plan", "left_alone", rollbackLeftTableNames(leftAlone), "restores", restores.tableNames())...)
		req, checked = scopedReq, scoped
		req.Restores = restores
	}
	// The plan stored is the diff checked above, under an identifier minted
	// here, as a rollout member's plan is. Asking the data plane to plan it
	// again would store whatever the target looked like by then, before
	// SchemaBot could check it, so a plan it refused would still be stored.
	resp := planResponseForDiff(checked)
	resp.ExemptTables = withoutRollbackScopeExemptions(resp.ExemptTables, rollbackWithheldTableNames(leftAlone, restores))
	if err := s.refuseDropsOfWithheldTables(req, resp, deployment); err != nil {
		return nil, authoredTerminalControlf("rollback plan for database %q (%s): %w", apply.Database, apply.Environment, err)
	}
	s.normalizeExecutionVerdicts(resp, apply.Database, deployment)
	route := storedPlanRoute{
		DatabaseType: apply.DatabaseType,
		Deployment:   deployment,
		Target:       plan.Target,
		// The rollback's plan records the same policy its request stated, so
		// the apply admitted from it runs the reversal under the policy the
		// forward change was admitted with rather than under one resolved
		// again from a configuration that has moved on since. A source apply
		// that recorded nothing carries nothing forward: its own dispatch
		// deferred to the configuration, and the reversal does the same.
		DirectExecution: apply.GetOptions().DirectExecution,
	}
	// The kept changes come from the source plan alone, so they are listed
	// before the rollback plan is stored: a source plan that cannot be read
	// refuses the rollback without leaving a stored plan behind.
	kept, err := RollbackKeptChanges(plan)
	if err != nil {
		return nil, fmt.Errorf("list the changes a rollback of apply %s keeps: %w", apply.ApplyIdentifier, err)
	}
	req.EmptyTables = drops.empty.stored()
	if err := s.storePlanResponse(ctx, req, resp, route); err != nil {
		return nil, err
	}

	out := planResponseFromProto(resp)
	out.RollbackKeeps = kept
	if len(out.RollbackKeeps) > 0 {
		out.RollbackKeepsPlanID = plan.PlanIdentifier
	}
	out.RollbackLeavesAlone = leftAlone
	out.RollbackRestores = restores.response()
	out.RollbackEmptyTables = drops.empty
	return out, nil
}

// rollbackTablesOutsideSource lists the tables a rollback plan changes that the
// source plan did not, in the order the plan names them. The source plan's
// changes are what its apply ran, so any other table's difference from the
// captured originals is drift the apply did not cause.
func rollbackTablesOutsideSource(resp rollbackPlannedChanges, source *storage.Plan) []*apitypes.RollbackLeftTable {
	sourceTables := rollbackSourceTables(source)
	var outside []*apitypes.RollbackLeftTable
	seen := make(map[rollbackTableKey]bool)
	for key := range rollbackPlanTableDDL(resp) {
		if sourceTables[key] || seen[key] {
			continue
		}
		seen[key] = true
		outside = append(outside, &apitypes.RollbackLeftTable{Namespace: key.namespace, Name: key.table})
	}
	slices.SortFunc(outside, func(a, b *apitypes.RollbackLeftTable) int {
		return strings.Compare(a.Namespace+"."+a.Name, b.Namespace+"."+b.Name)
	})
	return outside
}

// rollbackScopeKeptSourceChanges checks that withholding the tables outside
// the source plan and the tables it restores left the rollback with exactly
// the statements the full rollback plan had for the source plan's other
// tables, and none for any withheld table. Withholding is by table name across every namespace, so a name
// shared with a table the apply changed, or a change the engine plans
// differently once a table is withheld, fails the check rather than
// silently narrowing the reversal.
func rollbackScopeKeptSourceChanges(full, scoped rollbackPlannedChanges, source *storage.Plan, restored map[rollbackTableKey]bool) error {
	sourceTables := rollbackSourceTables(source)
	// A restored table is withheld like a table the source apply did not
	// change: the scoped plan must not touch it.
	maps.DeleteFunc(sourceTables, func(key rollbackTableKey, _ bool) bool { return restored[key] })
	want := rollbackPlanTableDDL(full)
	got := rollbackPlanTableDDL(scoped)
	for key := range got {
		if !sourceTables[key] {
			return fmt.Errorf("the scoped plan still changes table %s.%s", key.namespace, key.table)
		}
	}
	for key, ddls := range want {
		if !sourceTables[key] {
			continue
		}
		if !slices.Equal(ddls, got[key]) {
			return fmt.Errorf("the scoped plan changes table %s.%s differently", key.namespace, key.table)
		}
	}
	for key := range got {
		if _, ok := want[key]; !ok {
			return fmt.Errorf("the scoped plan changes table %s.%s, which the full plan did not", key.namespace, key.table)
		}
	}
	return nil
}

// rollbackTableKey names a table within its namespace.
type rollbackTableKey struct{ namespace, table string }

// rollbackSourceTables is the set of tables the source plan changed.
func rollbackSourceTables(source *storage.Plan) map[rollbackTableKey]bool {
	tables := make(map[rollbackTableKey]bool)
	for _, tc := range source.FlatDDLChanges() {
		tables[rollbackTableKey{namespace: tc.Namespace, table: tc.Table}] = true
	}
	return tables
}

// rollbackPlannedChanges is what a rollback plan or diff plans: its namespace
// changes and its per-shard plans.
type rollbackPlannedChanges interface {
	GetChanges() []*ternv1.SchemaChange
	GetShards() []*ternv1.ShardPlan
}

// planResponseForDiff is the plan a rollback stores: the diff SchemaBot
// checked, under a newly minted identifier, with everything the diff
// discloses.
func planResponseForDiff(diff *ternv1.PlanDiffResponse) *ternv1.PlanResponse {
	return &ternv1.PlanResponse{
		PlanId:                   engine.NewPlanID(),
		Engine:                   diff.GetEngine(),
		Changes:                  diff.GetChanges(),
		LintViolations:           diff.GetLintViolations(),
		Errors:                   diff.GetErrors(),
		Shards:                   diff.GetShards(),
		ExistingCopies:           diff.GetExistingCopies(),
		ExemptTables:             diff.GetExemptTables(),
		UnmatchedDropTables:      diff.GetUnmatchedDropTables(),
		IgnoredManagedNamespaces: diff.GetIgnoredManagedNamespaces(),
		AppliesShardSubsets:      diff.GetAppliesShardSubsets(),
	}
}

// rollbackStatement is one statement a plan runs on a table, with the shard
// it runs on, empty for a namespace-wide change. Two plans that run the same
// SQL on different shards are different plans.
type rollbackStatement struct{ shard, ddl string }

// rollbackPlanTableDDL is every statement a plan response runs, keyed by the
// table it changes, across the namespace changes and the per-shard plans.
func rollbackPlanTableDDL(resp rollbackPlannedChanges) map[rollbackTableKey][]rollbackStatement {
	ddls := make(map[rollbackTableKey][]rollbackStatement)
	add := func(namespace, shard string, tc *ternv1.TableChange) {
		if tc.GetNamespace() != "" {
			namespace = tc.GetNamespace()
		}
		key := rollbackTableKey{namespace: namespace, table: tc.GetTableName()}
		ddls[key] = append(ddls[key], rollbackStatement{shard: shard, ddl: tc.GetDdl()})
	}
	for _, change := range resp.GetChanges() {
		for _, tc := range change.GetTableChanges() {
			add(change.GetNamespace(), "", tc)
		}
	}
	for _, shard := range resp.GetShards() {
		for _, tc := range shard.GetChanges() {
			add(shard.GetNamespace(), shard.GetShard(), tc)
		}
	}
	return ddls
}

// withoutRollbackLeftTables returns the captured schema files without the
// declarations of the named tables, so they can be withheld by ignore_tables,
// which the engine refuses for a table a schema file declares. An
// ignore_tables entry withholds its table in every namespace, so a
// declaration of that name is left out of every namespace too; the scoped
// plan's comparison with the full one refuses a rollback that loses a change
// the source apply made by it. A PostgreSQL file declares one table, together
// with its indexes, row security and comments, so a file on a withheld table
// is left out whole. A MySQL file can declare several, so it keeps every
// statement that is not on a withheld table. Every other file is passed
// through as it was captured.
func withoutRollbackLeftTables(databaseType string, files map[string]*ternv1.SchemaFiles, names []string) (map[string]*ternv1.SchemaFiles, error) {
	withheld := make(map[string]bool, len(names))
	for _, name := range names {
		withheld[name] = true
	}
	dialect := schema.DialectForDatabaseType(databaseType)
	parser, err := ddl.ParserForDialect(dialect)
	if err != nil {
		return nil, fmt.Errorf("parser for database type %q: %w", databaseType, err)
	}
	out := make(map[string]*ternv1.SchemaFiles, len(files))
	for ns, nsFiles := range files {
		kept := make(map[string]string, len(nsFiles.GetFiles()))
		changed := false
		for name, content := range nsFiles.GetFiles() {
			if !strings.HasSuffix(name, ".sql") {
				kept[name] = content
				continue
			}
			rewritten, fileChanged, err := withoutDeclarationsOfTables(dialect, parser, content, withheld)
			if err != nil {
				return nil, fmt.Errorf("namespace %q file %q: %w", ns, name, err)
			}
			switch {
			case !fileChanged:
				kept[name] = content
			case rewritten != "":
				kept[name] = rewritten
			}
			changed = changed || fileChanged
		}
		if !changed {
			out[ns] = nsFiles
			continue
		}
		out[ns] = &ternv1.SchemaFiles{Files: kept}
	}
	return out, nil
}

// withoutDeclarationsOfTables removes one schema file's declarations of the
// given tables. It reports whether it removed any, and returns an empty
// string when nothing is left.
func withoutDeclarationsOfTables(dialect schema.Dialect, parser ddl.StatementParser, content string, tables map[string]bool) (string, bool, error) {
	if dialect == schema.DialectPostgres {
		table, err := ddl.PostgresDesiredFileTable(content)
		if err != nil {
			return "", false, err
		}
		if tables[table] {
			return "", true, nil
		}
		return content, false, nil
	}
	return withoutStatementsOnTables(parser, content, tables)
}

// withoutStatementsOnTables removes from one schema file every statement that
// creates, alters or indexes one of the given tables. It reports whether it
// removed any, and returns an empty string when it removed them all.
func withoutStatementsOnTables(parser ddl.StatementParser, content string, tables map[string]bool) (string, bool, error) {
	statements, err := parser.Split(content)
	if err != nil {
		return "", false, fmt.Errorf("split statements: %w", err)
	}
	var kept []string
	changed := false
	for _, statement := range statements {
		kind, table, err := parser.Classify(statement)
		if err != nil {
			return "", false, fmt.Errorf("classify statement: %w", err)
		}
		if isTableScopedStatement(kind) && tables[table] {
			changed = true
			continue
		}
		kept = append(kept, strings.TrimRight(strings.TrimSpace(statement), ";")+";\n")
	}
	return strings.Join(kept, "\n"), changed, nil
}

// isTableScopedStatement reports whether a schema file statement declares part
// of a table, so leaving the table out of the file leaves the statement out too.
func isTableScopedStatement(kind ddl.StatementType) bool {
	switch kind {
	case ddl.StatementCreateTable, ddl.StatementAlterTable, ddl.StatementCreateIndex:
		return true
	default:
		return false
	}
}

// rollbackLeftTableNames is the withheld table names a scoped rollback adds to
// its ignore_tables, one per name.
func rollbackLeftTableNames(tables []*apitypes.RollbackLeftTable) []string {
	var names []string
	for _, table := range tables {
		names = append(names, table.Name)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// rollbackLeftTableLabels names each table a rollback leaves alone by its
// namespace and name.
func rollbackLeftTableLabels(tables []*apitypes.RollbackLeftTable) []string {
	labels := make([]string, 0, len(tables))
	for _, table := range tables {
		labels = append(labels, table.Namespace+"."+table.Name)
	}
	return labels
}

// withoutRollbackScopeExemptions drops, from a scoped rollback plan's withheld
// tables, the ones withheld only to scope the rollback, so the response does
// not report them as withheld by the repository's ignore_tables. A scoping
// entry withholds its name in every namespace, so the name is dropped from
// every namespace's list; none of the recorded entries can match it, or the
// table would have been withheld before the rollback was scoped.
func withoutRollbackScopeExemptions(groups []*ternv1.ExemptTables, withheld []string) []*ternv1.ExemptTables {
	scoped := make(map[string]bool, len(withheld))
	for _, name := range withheld {
		scoped[name] = true
	}
	var kept []*ternv1.ExemptTables
	for _, group := range groups {
		if group == nil || group.GetReason() != engine.ExemptReasonIgnoreTables {
			kept = append(kept, group)
			continue
		}
		var tables []string
		for _, table := range group.GetTables() {
			if !scoped[table] {
				tables = append(tables, table)
			}
		}
		if len(tables) > 0 {
			kept = append(kept, &ternv1.ExemptTables{Namespace: group.GetNamespace(), Tables: tables, Reason: group.GetReason()})
		}
	}
	return kept
}

// requestRollbackDiff asks the engine for the diff a rollback plan of apply
// would run, without storing a plan, and classifies a failure.
func (s *Service) requestRollbackDiff(ctx context.Context, client tern.Client, apply *storage.Apply, deployment, target string, req PlanRequest, recorded []string) (*ternv1.PlanDiffResponse, error) {
	resp, err := client.PlanDiff(ctx, rollbackTernPlanRequest(apply, target, req))
	if err != nil {
		return nil, rollbackPlanFailure(client, apply, deployment, target, err, recorded)
	}
	if resp == nil {
		return nil, &terminalControlError{err: fmt.Errorf("rollback plan for database %q (%s): deployment %q target %q returned no diff",
			apply.Database, apply.Environment, deployment, target)}
	}
	return resp, nil
}

// rollbackTernPlanRequest is the engine request for a rollback plan of apply.
func rollbackTernPlanRequest(apply *storage.Apply, target string, req PlanRequest) *ternv1.PlanRequest {
	prNumber := int32(0)
	if req.PullRequest != nil {
		prNumber = *req.PullRequest
	}
	return &ternv1.PlanRequest{
		Database:     req.Database,
		Type:         req.Type,
		SchemaFiles:  req.SchemaFiles,
		Repository:   req.Repository,
		PullRequest:  prNumber,
		Environment:  req.Environment,
		Target:       target,
		IgnoreTables: req.IgnoreTables,
		// A rollback's own statements are planned under the policy the apply
		// it reverses was admitted under, read off that apply rather than
		// resolved again from configuration. The two can differ: a rollback
		// runs after the forward apply, and configuration changes in between.
		// Re-resolving would let a grant withdrawn since dispatch refuse the
		// statement that undoes a change it allowed, leaving the schema on
		// the target the operator is trying to walk back.
		DirectExecution: tern.DirectExecutionPolicyProto(apply.GetOptions().DirectExecution),
	}
}

// rollbackPlanFailure classifies a failed rollback plan or diff request.
func rollbackPlanFailure(client tern.Client, apply *storage.Apply, deployment, target string, err error, recorded []string) error {
	// Mirror ExecutePlanProto's transport classification: only remote
	// unavailability is worth retrying, because the same rollback plan
	// request is safe to re-send. Every other failure is the engine's
	// deterministic answer for this stored plan, so it is terminal for
	// durable command processing.
	if client.IsRemote() && grpcstatus.Code(err) == grpccodes.Unavailable {
		return &RemoteDeploymentUnavailableError{
			Deployment: deployment,
			Target:     target,
			Err:        err,
		}
	}
	failure := &terminalControlError{err: fmt.Errorf("rollback plan for database %q (%s): %w%s",
		apply.Database, apply.Environment, err, recordedIgnoreTablesNote(recorded))}
	// A refusal is the engine's answer for whoever edits the schema
	// files, so the requester sees it. Any other Plan failure can carry
	// driver or transport text and stays in the server log.
	if isPlanRefusal(err) {
		failure.shown = fmt.Sprintf("rollback plan for database %q (%s): %s%s",
			apply.Database, apply.Environment, planRefusalReason(err), recordedIgnoreTablesNote(recorded))
	}
	return failure
}

// RollbackKeptChanges lists the source plan's changes that a rollback of its
// apply leaves in place, so the rollback says what it does not undo rather
// than reading as a full restore, or as no change at all when nothing else
// needs undoing. It is exported so a rollback command that posts a stored
// rollback plan again lists them as the first post did.
func RollbackKeptChanges(plan *storage.Plan) ([]*apitypes.RollbackKeptChange, error) {
	var kept []*apitypes.RollbackKeptChange
	keptChanges, err := plan.RollbackKeptChanges()
	if err != nil {
		return nil, err
	}
	for _, tc := range keptChanges {
		change := &apitypes.RollbackKeptChange{Namespace: tc.Namespace, Name: tc.Table, DDL: tc.DDL}
		if ddl.OpToStatementType(tc.Operation) == ddl.StatementAlterType {
			label, err := postgresengine.AddedEnumLabelLiteral(tc.DDL)
			if err != nil {
				return nil, fmt.Errorf("type %s.%s in plan %s: %w", tc.Namespace, tc.Table, plan.PlanIdentifier, err)
			}
			change.Label = label
		}
		kept = append(kept, change)
	}
	return kept, nil
}

// refuseMultiTargetRollback refuses a rollback of an apply in an environment
// with more than one target. Rollback is not currently supported across multiple
// targets: a rollback is one plan, made against the target the apply ran its
// plan from (RV-9), and a rollout of several targets either runs each from a
// plan of its own or reaches targets that plan was never made against. The
// remedy that does undo the apply on every target is an apply of schema files
// without the change, which plans each target against its own live schema.
//
// Three records can each show more than one target, and any of them refuses:
// the operations the apply ran (the targets it actually reached), a narrowing
// to one member (which only a rollout of several has), and the environment's
// routing now (the targets a rollback apply would reach). Operations that
// cannot be read refuse the rollback, since they are the only record of where
// the apply ran. Routing that cannot be resolved is left to apply creation
// when the apply ran on one target, as it is for any other single-target
// rollback.
func (s *Service) refuseMultiTargetRollback(ctx context.Context, apply *storage.Apply, applyPrimary routing.ExecutionTarget) error {
	ranOn, err := s.targetsApplyRanOn(ctx, apply, applyPrimary)
	if err != nil {
		s.logger.Error("rollback refused: the apply's operations could not be read to tell which targets it ran on",
			append(apply.LogAttrs(), "error", err)...)
		return fmt.Errorf("rollback of apply %s: %w", apply.ApplyIdentifier, err)
	}
	narrowedTo := apply.GetOptions().NarrowedTo

	unsupported := &RolloutRollbackUnsupportedError{ApplyID: apply.ApplyIdentifier, RanOn: len(ranOn)}
	members, err := s.config.ResolveDatabaseTargets(apply.Database, apply.Environment)
	if err != nil {
		if len(ranOn) <= 1 && narrowedTo == "" {
			s.logger.Debug("rollback target check skipped: the apply ran on one target, and config did not resolve the environment's targets; apply creation holds the plan to its stored target",
				append(apply.LogAttrs(), "error", err)...)
			return nil
		}
		s.logger.Warn("rollback refusal cannot compare the apply's targets with the current routing: config did not resolve the environment's targets",
			append(apply.LogAttrs(), "error", err)...)
	} else {
		unsupported.Targets = len(members)
		unsupported.RoutingChecked = true
		routed := make(map[string]bool, len(members))
		for _, member := range members {
			routed[member.MemberID()] = true
		}
		for _, memberID := range ranOn {
			if !routed[memberID] {
				unsupported.Unrouted = append(unsupported.Unrouted, memberID)
			}
		}
	}

	if len(ranOn) <= 1 && narrowedTo == "" && unsupported.Targets <= 1 {
		return nil
	}
	s.logger.Warn("rollback refused: rollback is not supported for an apply in an environment with multiple targets",
		append(apply.LogAttrs(), "ran_on", ranOn, "narrowed_to", narrowedTo, "environment_targets", unsupported.Targets, "unrouted", unsupported.Unrouted)...)
	unsupported.reason = multiTargetRollbackReason(apply)
	return rolloutRollbackConflict(unsupported)
}

// targetsApplyRanOn lists the targets an apply's operations ran on, as sorted
// rollout member IDs. A sharded target runs several operations and counts
// once, and a group finalizer runs no target's work of its own. An apply with
// no operation rows ran on the target its plan was made against.
func (s *Service) targetsApplyRanOn(ctx context.Context, apply *storage.Apply, applyPrimary routing.ExecutionTarget) ([]string, error) {
	opStore := s.storage.ApplyOperations()
	if opStore == nil {
		return nil, fmt.Errorf("apply operations store is not available")
	}
	ops, err := opStore.ListByApply(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("list apply_operations for apply %s: %w", apply.ApplyIdentifier, err)
	}
	seen := map[string]bool{}
	var ranOn []string
	for _, op := range ops {
		if op.OperationKind == storage.ApplyOperationKindGroupFinalizer {
			continue
		}
		member := routing.ExecutionTarget{Deployment: op.Deployment, Target: op.Target}
		if member.Target == "" && member.Deployment == applyPrimary.Deployment {
			member = applyPrimary
		}
		if id := member.MemberID(); !seen[id] {
			seen[id] = true
			ranOn = append(ranOn, id)
		}
	}
	if len(ranOn) == 0 {
		s.logger.Debug("rollback target check: the apply recorded no operations, so it ran on the target its plan was made against",
			apply.LogAttrs()...)
		return []string{applyPrimary.MemberID()}, nil
	}
	slices.Sort(ranOn)
	return ranOn, nil
}

// multiTargetRollbackReason is the refusal's message for callers that pass it
// on as text, such as the CLI.
func multiTargetRollbackReason(apply *storage.Apply) string {
	return fmt.Sprintf("rollback isn't currently supported for schema changes across multiple targets. Undo apply %s by applying schema files without the change", apply.ApplyIdentifier)
}

// RolloutRollbackUnsupportedError is a rollback refused because the apply's
// environment has more than one target, and rollback is not currently supported for
// multiple targets. A caller that can name the remedy in its own terms, such
// as a PR whose schema files can be reverted and applied again, reads it with
// errors.As instead of passing the message on.
type RolloutRollbackUnsupportedError struct {
	// ApplyID is the apply the rollback was asked to reverse.
	ApplyID string
	// RanOn is how many targets the apply ran on.
	RanOn int
	// Targets is how many targets the environment routes to now; zero when
	// the routing could not be resolved.
	Targets int
	// RoutingChecked is set when the targets the apply ran on were compared
	// with the ones the environment routes to now; Unrouted lists those it no
	// longer routes to, which an apply of the previous schema would not reach.
	RoutingChecked bool
	Unrouted       []string
	reason         string
}

func (e *RolloutRollbackUnsupportedError) Error() string {
	return e.reason
}

// rolloutRollbackConflict is the conflict a refused rollout rollback returns,
// carrying the typed error so a caller can read it with errors.As.
func rolloutRollbackConflict(unsupported *RolloutRollbackUnsupportedError) error {
	return &controlOperationHTTPError{status: http.StatusConflict, err: unsupported}
}

func rollbackSourcePlanMatchesApply(plan *storage.Plan, apply *storage.Apply) bool {
	return plan.Database == apply.Database &&
		plan.DatabaseType == apply.DatabaseType &&
		plan.Environment == apply.Environment
}

// recordedIgnoreTablesNote qualifies a failed rollback re-plan with where its
// exclusions came from. The rollback restores a snapshot the entries were never
// checked against, so an engine can refuse a contradiction the primary plan
// never had — and its remedy, removing the entry, reads as a config edit. The
// entries are the source plan's frozen record, so that edit changes nothing and
// the operator's way out is a pull request that restores the schema. Empty when
// the plan recorded none, which is every rollback of a plan that withheld
// nothing.
func recordedIgnoreTablesNote(entries []string) string {
	if len(entries) == 0 {
		return ""
	}
	return ". This rollback uses the plan's recorded ignore_tables, not schemabot.yaml"
}

func rollbackSchemaFiles(plan *storage.Plan) (map[string]*ternv1.SchemaFiles, error) {
	schemaFiles := make(map[string]*ternv1.SchemaFiles)
	for ns, nsData := range plan.Namespaces {
		if nsData == nil || !nsData.OriginalFilesCaptured {
			return nil, fmt.Errorf("no original schema files available for rollback namespace %q", ns)
		}
		files := make(map[string]string, len(nsData.OriginalFiles))
		maps.Copy(files, nsData.OriginalFiles)
		schemaFiles[ns] = &ternv1.SchemaFiles{Files: files}
	}
	if len(schemaFiles) == 0 {
		return nil, fmt.Errorf("no namespaces available for rollback")
	}
	return schemaFiles, nil
}

// validateSchemaFiles checks that schema_files has at least one namespace and
// that every namespace carries a non-null value. An empty Files map within a
// namespace is valid (signals "drop all tables"), so we only reject when
// schema_files itself is missing or a namespace value is null.
//
// A null namespace value (e.g. JSON `{"default": null}`) is rejected as a hard
// error: it cannot be converted to schema files and is almost always a
// malformed request.
//
// Returns a warning message if any namespace has an empty (but non-null) files
// map (could indicate a JSON field name bug like "sql_files" instead of
// "files"). Callers should log this but not reject the request.
func validateSchemaFiles(schemaFiles map[string]*ternv1.SchemaFiles) (warning string, err error) {
	if len(schemaFiles) == 0 {
		return "", fmt.Errorf("schema_files is required: must contain at least one namespace (JSON field for files is \"files\", not \"sql_files\")")
	}
	for ns, sf := range schemaFiles {
		if sf == nil {
			return "", fmt.Errorf("schema_files[%q] is null: each namespace must be an object with a \"files\" map", ns)
		}
		if len(sf.GetFiles()) == 0 {
			warning = fmt.Sprintf("schema_files[%q] has no files — if this is unintentional, check that the JSON field is \"files\" (not \"sql_files\")", ns)
		}
	}
	return warning, nil
}

// isPlanRefusal reports whether a Plan failure is the engine declining the
// declared schema as written, from a local engine or from a remote data plane
// that answered FailedPrecondition. The operator resolves it with the change
// the refusal names, to the schema files or the target, so it is not a
// SchemaBot fault and is not logged as an error.
func isPlanRefusal(err error) bool {
	if engine.IsPlanRefused(err) {
		return true
	}
	return grpcstatus.Code(err) == grpccodes.FailedPrecondition
}

// PlanFailureLog returns the log call for a failed plan: Warn for a plan the
// engine refused, which the operator acts on and SchemaBot did not cause, and
// Error for every other failure.
func PlanFailureLog(logger *slog.Logger, err error) func(msg string, args ...any) {
	if isPlanRefusal(err) {
		return logger.Warn
	}
	return logger.Error
}

// PlanRefusalProblems returns the statements in the schema files a refused
// plan names, from a local engine's refusal or from the detail a remote data
// plane attaches to its FailedPrecondition answer, and how many more a remote
// data plane refused without listing them to keep its answer bounded. It
// returns nil and 0 for a failure that is not a refusal, for a refusal about
// the target rather than the files, and for a remote data plane that predates
// the detail, whose refusal text still describes every problem.
func PlanRefusalProblems(err error) ([]engine.PlanProblem, int) {
	if refusal, ok := errors.AsType[*engine.PlanRefusedError](err); ok {
		return refusal.Problems, 0
	}
	var remote interface{ GRPCStatus() *grpcstatus.Status }
	if errors.As(err, &remote) {
		return ternconv.PlanProblemsFromStatus(remote.GRPCStatus())
	}
	return nil, 0
}

// planRefusalReason is a refusal's own text, without the gRPC status prefix a
// remote data plane's answer carries. It reads the status itself, since
// grpcstatus.FromError puts the whole wrapped text back into the message. A
// local refusal gives its authored text, so a refusal whose cause quotes code
// on the target keeps that cause in the server log.
func planRefusalReason(err error) string {
	if refusal, ok := errors.AsType[*engine.PlanRefusedError](err); ok {
		text, _ := refusal.AuthoredText()
		return text
	}
	var remote interface{ GRPCStatus() *grpcstatus.Status }
	if errors.As(err, &remote) {
		if st := remote.GRPCStatus(); st != nil {
			return st.Message()
		}
	}
	return err.Error()
}
