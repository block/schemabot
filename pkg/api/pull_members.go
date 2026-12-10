package api

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/tern"
)

// pullMemberConcurrency bounds how many rollout members are pulled at once. Each
// member costs one live-schema read per namespace against an often remote
// target, so a cap keeps a wide environment's pull from opening an unbounded
// number of concurrent connections across regions. Members are separate
// databases, so the cap protects the data planes serving the reads rather than
// any one target; a sharded environment of dozens of members has to finish
// inside the caller's pull budget.
const pullMemberConcurrency = 16

// pullNamespaceConcurrency bounds how many of one target's namespaces are read
// at once. Every namespace of a target lives on the same database server, so
// the namespaces in flight share that target's connection budget
// (pullTargetConnections) rather than each opening its own.
const pullNamespaceConcurrency = 4

// pullTargetConnections bounds how many connections one pull opens to a single
// target: the namespaces that pull reads at once share it, rather than each
// namespace call taking a full budget of its own. The bound is per pull, not
// global. N pulls of the same target at once hold up to N times this many
// connections, and nothing reads the server's own connection limit. It matches
// how many table reads the data plane overlaps for one namespace, so a target
// with a single namespace gets every read it can use.
const pullTargetConnections = 8

// pullConnectionsPerNamespace splits a target's connection budget across the
// namespaces read at once, so a target pulled with every namespace in flight
// still sees no more than pullTargetConnections. Each read keeps at least one
// connection.
func pullConnectionsPerNamespace(namespaceCount int) uint32 {
	inFlight := min(max(namespaceCount, 1), pullNamespaceConcurrency)
	return uint32(max(pullTargetConnections/inFlight, 1))
}

// pullTargetSchema fetches one execution target's live schema, one call per
// namespace, and merges the results into a single response.
//
// It is the single place a target is pulled from, so the primary target whose
// schema the caller materializes and a non-primary rollout member pulled only to
// compare against it are fetched identically and fail the same way.
func (s *Service) pullTargetSchema(
	ctx context.Context,
	req apitypes.PullSchemaRequest,
	target routing.ExecutionTarget,
	namespaces []string,
	catalogDetail ternv1.PullCatalogDetail,
) (*ternv1.PullSchemaResponse, error) {
	// Each member gets its own span rather than recording on the caller's. A
	// rollout pulls its members concurrently, so one span per member is what
	// attributes a slow or failing read to the member that owns it; statuses from
	// several members on one shared span would describe whichever finished last.
	ctx, span := otel.Tracer("schemabot").Start(ctx, "pullTargetSchema",
		trace.WithAttributes(
			attribute.String("database", req.Database),
			attribute.String("environment", req.Environment),
			attribute.String("deployment", target.Deployment),
			attribute.String("target", target.Target),
		))
	defer span.End()
	start := time.Now()

	// Routing comes first: a member the pull reads nothing from never resolves
	// its deployment's client, so that deployment cannot fail or stall the pull.
	selectedByConfig := pullsTargetSelection(target, namespaces)
	namespaces = s.memberPullNamespaces(req, target, namespaces)
	connectionsPerCall := pullConnectionsPerNamespace(len(namespaces))

	merged := &ternv1.PullSchemaResponse{
		Database:    req.Database,
		Type:        target.DatabaseType,
		Environment: req.Environment,
		Namespaces:  make(map[string]*ternv1.PulledNamespace),
	}
	if len(namespaces) == 0 {
		s.logger.Debug("ExecutePullSchema: target selects none of the requested namespaces; nothing to read",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", target.Deployment,
			"target", target.Target,
			"selected_namespaces", target.Namespaces)
		return merged, nil
	}

	client, err := s.ternClientContext(ctx, target.Deployment, req.Environment)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "resolve tern client failed")
		return nil, fmt.Errorf("database %q (%s): %w", req.Database, req.Environment, err)
	}

	isRemoteTarget := client.IsRemote()
	s.logger.Info("ExecutePullSchema: calling PullSchema",
		"database", req.Database,
		"type", target.DatabaseType,
		"deployment", target.Deployment,
		"target", target.Target,
		"environment", req.Environment,
		"pull_call_count", len(namespaces),
		"explicit_namespace_count", len(req.Namespaces),
		"max_connections_per_call", connectionsPerCall,
		"is_remote", isRemoteTarget,
	)

	// Each namespace is pulled in its own call, so every call names the whole
	// set: a reference from one pulled namespace into another is held to the
	// rules a plan of the files from all of them applies.
	importNamespaces := slices.DeleteFunc(slices.Clone(namespaces), func(namespace string) bool { return namespace == "" })

	// The namespaces are read concurrently under a small cap, so a target pinning
	// several schemas costs about its slowest read rather than the sum of them.
	// Responses land in fixed positions and are merged in request order after
	// every read finishes, so the result does not depend on which read finished
	// first.
	responses := make([]*ternv1.PullSchemaResponse, len(namespaces))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(pullNamespaceConcurrency)
	for i, namespace := range namespaces {
		g.Go(func() error {
			// A read queued behind the cap does not start once the pull has
			// stopped, so a cancelled pull ends with the reads already in flight.
			if err := gctx.Err(); err != nil {
				s.logger.Debug("ExecutePullSchema: namespace read not started because the pull already stopped",
					"database", req.Database, "environment", req.Environment,
					"target", target.MemberID(), "namespace", namespace, "context_error", err)
				return fmt.Errorf("pull namespace %q of target %s not started: %w", namespace, target.MemberID(), err)
			}
			resp, err := s.pullTargetNamespace(gctx, req, target, client, namespace, selectedByConfig, importNamespaces, catalogDetail, connectionsPerCall)
			if err != nil {
				span.RecordError(err, trace.WithAttributes(attribute.String("namespace", namespace)))
				span.SetStatus(otelcodes.Error, "pull schema failed")
				return err
			}
			responses[i] = resp
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	for i, namespace := range namespaces {
		if err := mergePullSchemaResponse(merged, responses[i], namespace); err != nil {
			span.RecordError(err, trace.WithAttributes(attribute.String("namespace", namespace)))
			span.SetStatus(otelcodes.Error, "merge pull schema response")
			return nil, err
		}
	}

	span.SetAttributes(attribute.Int("table_count", int(merged.TableCount)))
	// How long each target took is what tells a slow environment's pull apart
	// from a slow target: in a wide rollout the slowest members decide whether
	// the pull fits its budget.
	s.logger.Info("ExecutePullSchema: target pulled",
		"database", req.Database,
		"environment", req.Environment,
		"deployment", target.Deployment,
		"target", target.Target,
		"pull_call_count", len(namespaces),
		"table_count", merged.TableCount,
		"max_connections_per_call", connectionsPerCall,
		"duration_ms", time.Since(start).Milliseconds(),
	)
	return merged, nil
}

// pullTargetNamespace reads one namespace of one target and classifies a
// failure into the error the pull answers with.
//
// A read that ended because its context did, whether the caller hung up, the
// pull's budget ran out, or a sibling read failed first, is logged at debug: the
// read did not fail, it was stopped, and the pull logs the outcome that stopped
// it once. Logging each abandoned read at error would turn one cancelled pull
// of a wide environment into an error per member and namespace.
func (s *Service) pullTargetNamespace(
	ctx context.Context,
	req apitypes.PullSchemaRequest,
	target routing.ExecutionTarget,
	client tern.Client,
	namespace string,
	selectedByConfig bool,
	importNamespaces []string,
	catalogDetail ternv1.PullCatalogDetail,
	maxConnections uint32,
) (*ternv1.PullSchemaResponse, error) {
	resp, pullErr := client.PullSchema(ctx, &ternv1.PullSchemaRequest{
		Database:      req.Database,
		Type:          target.DatabaseType,
		Target:        target.Target,
		Environment:   req.Environment,
		Namespace:     namespace,
		CatalogDetail: catalogDetail,
		// Passed through rather than decided here: only the caller knows
		// whether it reports every skipped table.
		SkipUnrepresentableTables: req.SkipUnrepresentableTables,
		ImportNamespaces:          importNamespaces,
		MaxConnections:            maxConnections,
	})
	if pullErr == nil {
		return resp, nil
	}
	isRemoteTarget := client.IsRemote()
	logAttrs := []any{
		"database", req.Database,
		"type", target.DatabaseType,
		"deployment", target.Deployment,
		"target", target.Target,
		"environment", req.Environment,
		"namespace", namespace,
		"endpoint", client.Endpoint(),
		"is_remote", isRemoteTarget,
		"error", pullErr,
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		s.logger.Debug("ExecutePullSchema: namespace read stopped with its context",
			append(logAttrs, "context_error", ctxErr)...)
		return nil, fmt.Errorf("pull namespace %q of target %s: %w", namespace, target.MemberID(), ctxErr)
	}
	s.logger.Error("ExecutePullSchema: routing client PullSchema failed", logAttrs...)
	if isRemoteTarget && grpcstatus.Code(pullErr) == grpccodes.Unavailable {
		return nil, &RemoteDeploymentUnavailableError{
			Deployment: target.Deployment,
			Target:     target.Target,
			Err:        pullErr,
		}
	}
	// Whether pull is supported is the data plane's answer — it depends
	// on which engine backs the deployment — so the 501 is derived from
	// the pull attempt instead of gating on database type. One sentinel
	// check covers both routes: the local client returns
	// ErrPullSchemaUnsupportedType directly, and the gRPC client
	// re-derives the same sentinel from the remote data plane's own
	// unsupported verdict (infrastructure Unimplemented errors
	// deliberately fall through as ordinary failures).
	if errors.Is(pullErr, tern.ErrPullSchemaUnsupportedType) {
		return nil, &unsupportedPullSchemaError{DatabaseType: target.DatabaseType}
	}
	if missing, ok := engine.CallerMissingNamespace(pullErr); ok && selectedByConfig {
		return nil, s.selectedNamespaceMissingRefusal(req, target, missing, pullErr)
	}
	return nil, pullErr
}

// pullsTargetSelection reports whether a pull of target reads the namespaces
// its entry selects because the caller named none, so every namespace the
// member is asked for was chosen by the server's configuration.
func pullsTargetSelection(target routing.ExecutionTarget, namespaces []string) bool {
	return len(target.Namespaces) > 0 && len(namespaces) == 1 && namespaces[0] == ""
}

// selectedNamespaceMissingRefusal answers a pull that finds a namespace the
// target's entry selects missing on the target. The caller named no namespace,
// so asking for another one changes nothing: the selection is server
// configuration, and the refusal sends the operator there. It is marked a
// configuration refusal, so it is never answered as the caller's 404.
func (s *Service) selectedNamespaceMissingRefusal(req apitypes.PullSchemaRequest, target routing.ExecutionTarget, missing *engine.MissingNamespaceError, cause error) error {
	s.logger.Warn("pull schema refused: a namespace the target's entry selects does not exist on the target",
		"database", req.Database,
		"environment", req.Environment,
		"deployment", target.Deployment,
		"target", target.Target,
		"namespace", missing.Namespace,
		"selected_namespaces", target.Namespaces,
		"error", cause)
	return &engine.PlanRefusedError{Err: engine.OperatorErrorf(&engine.ConfigurationRefusalError{Err: cause},
		"namespace %s is selected for %s in the server config but doesn't exist on the target. "+
			"Create it on the target, or remove it from the target's namespaces in the server config. The server log names the target",
		pullIdentifier(missing.Namespace), pullIdentifier(req.Database))}
}

// memberPullNamespaces narrows the namespaces a pull asks one target for to the
// namespaces its targets entry selects. A target that selects none is pulled
// exactly as requested.
//
// A pull of every namespace becomes one call per selected namespace, so the
// data plane is asked for names rather than left to discover them: the
// selection outranks a live scan, and a target DSN bound to a different
// database refuses a named namespace instead of answering with its own. An
// explicitly requested namespace the target does not select is left out, since
// the configuration does not place it there.
func (s *Service) memberPullNamespaces(req apitypes.PullSchemaRequest, target routing.ExecutionTarget, namespaces []string) []string {
	selected, skipped := routeMemberNamespaces(target, namespaces)
	for _, namespace := range skipped {
		s.logger.Debug("pull skips a requested namespace the target's entry does not select",
			"database", req.Database,
			"environment", req.Environment,
			"deployment", target.Deployment,
			"target", target.Target,
			"namespace", namespace,
			"selected_namespaces", target.Namespaces)
	}
	return selected
}

// routeMemberNamespaces is the routing rule memberPullNamespaces applies,
// without logging: the namespaces the pull asks target for, and the requested
// ones it skips because the target's entry does not select them. The pull's
// counts read the same rule, so a member counted as routed is always a member
// the pull reads.
func routeMemberNamespaces(target routing.ExecutionTarget, namespaces []string) (selected, skipped []string) {
	if len(target.Namespaces) == 0 {
		return namespaces, nil
	}
	if len(namespaces) == 1 && namespaces[0] == "" {
		return slices.Clone(target.Namespaces), nil
	}
	selected = make([]string, 0, len(namespaces))
	for _, namespace := range namespaces {
		if !target.Holds(namespace) {
			skipped = append(skipped, namespace)
			continue
		}
		selected = append(selected, namespace)
	}
	return selected, skipped
}

// memberRouted reports whether a pull asks target for at least one namespace.
// A target whose entry selects none of the requested namespaces is not read.
func memberRouted(target routing.ExecutionTarget, namespaces []string) bool {
	selected, _ := routeMemberNamespaces(target, namespaces)
	return len(selected) > 0
}

// membersRouted counts the targets a pull asks for at least one namespace.
func membersRouted(targets []routing.ExecutionTarget, namespaces []string) int {
	routed := 0
	for _, target := range targets {
		if memberRouted(target, namespaces) {
			routed++
		}
	}
	return routed
}

// slowestRoutedMember returns the index of the routed member whose read took
// longest, or -1 when the pull routed to none.
func slowestRoutedMember(targets []routing.ExecutionTarget, namespaces []string, durations []time.Duration) int {
	slowest := -1
	for i, target := range targets {
		if !memberRouted(target, namespaces) {
			continue
		}
		if slowest < 0 || durations[i] > durations[slowest] {
			slowest = i
		}
	}
	return slowest
}

// requireSelectablePullNamespaces refuses an explicitly requested namespace that
// no targets entry of the environment selects. When every entry selects
// namespaces, their union is every namespace the environment places, so a name
// outside it is one no target would be asked for: answering with an empty
// schema would read as a namespace that exists and holds no tables. An entry
// selecting nothing holds every namespace, so an environment with one places
// any name, and a pull of every namespace names none to check.
func requireSelectablePullNamespaces(req apitypes.PullSchemaRequest, targets []routing.ExecutionTarget, namespaces []string) error {
	if len(namespaces) == 1 && namespaces[0] == "" {
		return nil
	}
	var unselected []string
	for _, namespace := range namespaces {
		if !slices.ContainsFunc(targets, func(target routing.ExecutionTarget) bool { return target.Holds(namespace) }) {
			unselected = append(unselected, namespace)
		}
	}
	if len(unselected) == 0 {
		return nil
	}
	// Every entry selects namespaces once one is unheld, so their union is the
	// whole set a pull can name.
	selectable := map[string]bool{}
	for _, target := range targets {
		for _, namespace := range target.Namespaces {
			selectable[namespace] = true
		}
	}
	return &UnselectedPullNamespaceError{
		Database:    req.Database,
		Environment: req.Environment,
		Namespaces:  unselected,
		Selectable:  slices.Sorted(maps.Keys(selectable)),
	}
}

// UnselectedPullNamespaceError reports requested pull namespaces that no targets
// entry of the environment selects.
type UnselectedPullNamespaceError struct {
	Database    string
	Environment string
	// Namespaces are the requested namespaces no entry selects, in request order.
	Namespaces []string
	// Selectable are the namespaces the environment's entries select, sorted.
	Selectable []string
}

func (e *UnselectedPullNamespaceError) Error() string {
	return fmt.Sprintf("database %q environment %q has no targets entry selecting namespaces [%s]; the selectable namespaces are [%s]",
		e.Database, e.Environment, strings.Join(e.Namespaces, ", "), strings.Join(e.Selectable, ", "))
}

// pullRolloutMembers pulls every rollout member of an environment whose members
// hold their own schemas, and returns the schema a caller materializes together
// with every member and how it differs.
//
// No single member's schema is the environment's when members hold different
// namespaces, so the schema is assembled namespace by namespace: each comes from
// its baseline member, the first in rollout order holding it (see
// apitypes.BaselineTarget). Where every member holds every namespace, that is
// the primary for all of them. Each later member holding a namespace is compared
// with the namespace's baseline, so a member is never reported as missing a
// namespace its entry does not place on it.
//
// The primary is listed rather than left implicit so the response names the
// whole member set. A caller reconciling an environment against its own shard
// inventory can then read the members straight off the payload, instead of
// having to know which member the schema came from.
//
// Divergence is what a multi-target environment is for, so it is reported rather
// than treated as an error — but a member that cannot be pulled, or whose DDL
// cannot be compared, fails the request. Reporting "no divergence" for a member
// that was never successfully compared would describe the environment as
// converged on the strength of a comparison that did not happen.
func (s *Service) pullRolloutMembers(
	ctx context.Context,
	req apitypes.PullSchemaRequest,
	targets []routing.ExecutionTarget,
	namespaces []string,
	catalogDetail ternv1.PullCatalogDetail,
) (*ternv1.PullSchemaResponse, []*apitypes.TargetDivergence, error) {
	dialect := schema.DialectForDatabaseType(targets[0].DatabaseType)
	parser, err := ddl.ParserForDialect(dialect)
	if err != nil {
		return nil, nil, fmt.Errorf("compare targets of %s/%s: %w", req.Database, req.Environment, err)
	}

	// Members are pulled concurrently under a small cap. Each one is a live-schema
	// read per namespace against an often remote target, so a serial fan-out costs
	// a wide environment the sum of its members' read times on every pull. Results
	// are written into fixed positions, so the response keeps configuration order
	// whatever order the reads finish in.
	pulled := make([]*ternv1.PullSchemaResponse, len(targets))
	canonical := make([]map[namespaceTable]string, len(targets))
	durations := make([]time.Duration, len(targets))
	var finished atomic.Int32
	start := time.Now()
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(pullMemberConcurrency)
	for i, target := range targets {
		g.Go(func() error {
			// A member queued behind the cap does not start, or wait on a client
			// resolution, once the pull has stopped.
			if err := gctx.Err(); err != nil {
				s.logger.Debug("ExecutePullSchema: rollout member read not started because the pull already stopped",
					"database", req.Database, "environment", req.Environment,
					"target", target.MemberID(), "context_error", err)
				return fmt.Errorf("pull rollout member %s not started: %w", target.MemberID(), err)
			}
			memberStart := time.Now()
			memberSchema, err := s.pullTargetSchema(gctx, req, target, namespaces, catalogDetail)
			if err != nil {
				return fmt.Errorf("pull rollout member %s: %w", target.MemberID(), err)
			}
			// A member the pull does not route to reads nothing, so it neither
			// counts as finished nor competes for the slowest read.
			if memberRouted(target, namespaces) {
				durations[i] = time.Since(memberStart)
				finished.Add(1)
			}
			memberTables, err := canonicalTablesByNamespace(parser, memberSchema)
			if err != nil {
				return fmt.Errorf("canonicalize schema of rollout member %s: %w", target.MemberID(), err)
			}
			pulled[i] = memberSchema
			canonical[i] = memberTables
			return nil
		})
	}
	// One member's failure fails the pull. Reporting the members that did succeed
	// would describe the environment as compared when part of it was not, which is
	// the reading this whole comparison exists to prevent.
	routed := membersRouted(targets, namespaces)
	if err := g.Wait(); err != nil {
		// The failing read is logged where it failed; this line says how far
		// the environment got, which is what tells a pull that ran out of
		// budget part-way through from one that failed on its first member.
		s.logger.Info("ExecutePullSchema: rollout member pull stopped before every member finished",
			"database", req.Database,
			"environment", req.Environment,
			"member_count", len(targets),
			"members_routed", routed,
			"members_finished", finished.Load(),
			"duration_ms", time.Since(start).Milliseconds(),
			"error", err)
		return nil, nil, err
	}
	summary := []any{
		"database", req.Database,
		"environment", req.Environment,
		"member_count", len(targets),
		"members_routed", routed,
		"duration_ms", time.Since(start).Milliseconds(),
	}
	if slowest := slowestRoutedMember(targets, namespaces, durations); slowest >= 0 {
		summary = append(summary,
			"slowest_target", targets[slowest].MemberID(),
			"slowest_duration_ms", durations[slowest].Milliseconds())
	}
	s.logger.Info("ExecutePullSchema: rollout members pulled", summary...)

	// Every member is planned from the same schema files, so a table one member
	// skipped has no file on any of them. It is skipped for the environment:
	// listed once, left out of the schema, left out of each member's table
	// count, and left out of the comparison, where it would otherwise read as
	// missing from the members that skipped it.
	skipped := skippedTablesAcrossMembers(pulled)

	members := make([]*apitypes.TargetDivergence, len(targets))
	for i, target := range targets {
		members[i] = &apitypes.TargetDivergence{
			Deployment: target.Deployment,
			Target:     target.Target,
			TableCount: tablesOutsideSkipped(pulled[i], skipped),
			Primary:    i == 0,
			Namespaces: slices.Clone(target.Namespaces),
		}
	}
	for i := range canonical {
		maps.DeleteFunc(canonical[i], func(key namespaceTable, _ string) bool {
			if key.kind != "" {
				return false
			}
			_, ok := skipped[key.namespace][key.table]
			return ok
		})
	}

	merged := &ternv1.PullSchemaResponse{
		Database:    req.Database,
		Type:        targets[0].DatabaseType,
		Environment: req.Environment,
		Namespaces:  make(map[string]*ternv1.PulledNamespace),
	}
	for i, memberSchema := range pulled {
		for namespace, content := range memberSchema.Namespaces {
			if apitypes.BaselineTarget(members, namespace) != i {
				continue
			}
			withholdSkippedTables(content, skipped[namespace])
			merged.Namespaces[namespace] = content
			merged.TableCount += int32(len(content.GetTables()))
		}
	}
	// A namespace's baseline member may not hold the namespace at all while
	// another member skipped a table in it. The namespace still reports that
	// table, so the caller adds it to ignore_tables instead of never hearing
	// of it.
	for namespace, tables := range skipped {
		if _, ok := merged.Namespaces[namespace]; ok {
			continue
		}
		s.logger.Info("pull reports skipped tables in a namespace its baseline member does not hold",
			"database", req.Database,
			"environment", req.Environment,
			"namespace", namespace,
			"skipped_tables", len(tables))
		content := &ternv1.PulledNamespace{Tables: map[string]string{}}
		withholdSkippedTables(content, tables)
		merged.Namespaces[namespace] = content
	}

	// Each namespace's baseline is resolved once, so comparing every member
	// costs one pass over each member's tables rather than a pass over every
	// other member's.
	owners := make(map[string]int)
	baselineTables := make(map[string]map[namespaceTable]string)
	for i, memberTables := range canonical {
		for key, tableDDL := range memberTables {
			owner, ok := owners[key.namespace]
			if !ok {
				owner = apitypes.BaselineTarget(members, key.namespace)
				owners[key.namespace] = owner
			}
			if owner != i {
				continue
			}
			if baselineTables[key.namespace] == nil {
				baselineTables[key.namespace] = make(map[namespaceTable]string)
			}
			baselineTables[key.namespace][key] = tableDDL
		}
	}

	for i, member := range members {
		baseline := make(map[namespaceTable]string)
		for namespace, tables := range baselineTables {
			if owners[namespace] != i && member.Holds(namespace) {
				maps.Copy(baseline, tables)
			}
		}
		compared := make(map[namespaceTable]string)
		for key, tableDDL := range canonical[i] {
			if owners[key.namespace] != i {
				compared[key] = tableDDL
			}
		}
		member.DivergedTables = divergedTables(baseline, compared)
	}
	return merged, members, nil
}

// skippedTablesAcrossMembers collects, per namespace, every table any member
// skipped, with the reason the first member in rollout order gave.
func skippedTablesAcrossMembers(pulled []*ternv1.PullSchemaResponse) map[string]map[string]string {
	skipped := make(map[string]map[string]string)
	for _, memberSchema := range pulled {
		for namespace, content := range memberSchema.GetNamespaces() {
			for _, table := range content.GetSkippedTables() {
				if skipped[namespace] == nil {
					skipped[namespace] = make(map[string]string)
				}
				if _, ok := skipped[namespace][table.GetTable()]; !ok {
					skipped[namespace][table.GetTable()] = table.GetReason()
				}
			}
		}
	}
	return skipped
}

// tablesOutsideSkipped counts the tables a member wrote that the environment
// did not skip, so a member's table count matches the schema the pull returns.
func tablesOutsideSkipped(memberSchema *ternv1.PullSchemaResponse, skipped map[string]map[string]string) int32 {
	var count int32
	for namespace, content := range memberSchema.GetNamespaces() {
		for table := range content.GetTables() {
			if _, ok := skipped[namespace][table]; !ok {
				count++
			}
		}
	}
	return count
}

// withholdSkippedTables makes a namespace's baseline report every table the
// environment skipped, and removes those tables from its schema, so the
// caller adds them to ignore_tables rather than writing a file one member
// cannot plan from.
func withholdSkippedTables(content *ternv1.PulledNamespace, skipped map[string]string) {
	if len(skipped) == 0 {
		return
	}
	for table := range skipped {
		delete(content.Tables, table)
		delete(content.TableCatalog, table)
	}
	if content.NamespaceCatalog != nil {
		content.NamespaceCatalog.TableCount = int32(len(content.Tables))
	}
	content.SkippedTables = make([]*ternv1.SkippedTable, 0, len(skipped))
	for _, table := range slices.Sorted(maps.Keys(skipped)) {
		content.SkippedTables = append(content.SkippedTables, &ternv1.SkippedTable{Table: table, Reason: skipped[table]})
	}
}

// namespaceTable identifies one pulled schema object within its namespace.
// kind is empty for a table and apitypes.DivergedEnumType for an enum type, so
// a table and an enum type that share a name are compared separately.
type namespaceTable struct {
	namespace string
	kind      string
	table     string
}

// canonicalTablesByNamespace reduces a pulled schema to the canonical form of
// each table's and each enum type's DDL, which is what two targets are compared
// by: a difference in whitespace or keyword case is the same schema, and must
// not be reported as divergence. Enum types are compared because the schema a
// pull returns carries the baseline's enum types, and a target whose labels
// differ would otherwise read as agreeing with it.
//
// Canonicalization re-renders the parsed tree in the order it was written, so it
// does not reorder clauses. Two targets holding the same columns and indexes in
// a different order therefore compare as different and are reported as diverged.
// That over-reports rather than under-reports — the comparison never calls two
// different schemas equal — so an operator is sent to look at a table that turns
// out to agree, which costs attention rather than correctness. Making the
// comparison order-insensitive belongs in the dialect's canonical form, where
// every consumer of it would benefit, not in a set comparison built here.
//
// A table or enum type whose DDL the dialect's parser cannot canonicalize fails
// the request.
// Comparing raw text for it would report every formatting difference as a
// schema difference, and skipping it would drop a table out of the comparison
// without saying so.
func canonicalTablesByNamespace(parser ddl.StatementParser, pulled *ternv1.PullSchemaResponse) (map[namespaceTable]string, error) {
	canonical := make(map[namespaceTable]string)
	for namespace, ns := range pulled.Namespaces {
		if ns == nil {
			return nil, fmt.Errorf("namespace %q has no pulled content", namespace)
		}
		for table, tableDDL := range ns.Tables {
			stmtType, _, err := parser.Classify(tableDDL)
			if err != nil {
				return nil, fmt.Errorf("namespace %q table %q: DDL rejected by the statement parser: %w", namespace, table, err)
			}
			if stmtType != ddl.StatementCreateTable {
				return nil, fmt.Errorf("namespace %q table %q: expected a CREATE TABLE statement, got %s", namespace, table, stmtType)
			}
			canonical[namespaceTable{namespace: namespace, table: table}] = parser.Canonicalize(tableDDL)
		}
		for enumType, enumDDL := range ns.EnumTypes {
			if _, _, err := parser.Classify(enumDDL); err != nil {
				return nil, fmt.Errorf("namespace %q enum type %q: DDL rejected by the statement parser: %w", namespace, enumType, err)
			}
			canonical[namespaceTable{namespace: namespace, kind: apitypes.DivergedEnumType, table: enumType}] = parser.Canonicalize(enumDDL)
		}
	}
	return canonical, nil
}

// divergedTables reports every table and enum type the two targets do not agree
// on, sorted for a stable response body: tables before enum types within a
// namespace. An object only one target holds is as much a divergence as one
// both hold with different DDL, so all three cases are reported together and
// distinguished by Difference.
func divergedTables(primary, member map[namespaceTable]string) []apitypes.DivergedTable {
	diverged := make([]apitypes.DivergedTable, 0)
	for key, primaryDDL := range primary {
		memberDDL, ok := member[key]
		if !ok {
			diverged = append(diverged, divergedTable(key, apitypes.DivergenceOnlyOnPrimary))
			continue
		}
		if memberDDL != primaryDDL {
			diverged = append(diverged, divergedTable(key, apitypes.DivergenceDiffers))
		}
	}
	for key := range member {
		if _, ok := primary[key]; !ok {
			diverged = append(diverged, divergedTable(key, apitypes.DivergenceOnlyOnTarget))
		}
	}
	sort.Slice(diverged, func(i, j int) bool {
		if diverged[i].Namespace != diverged[j].Namespace {
			return diverged[i].Namespace < diverged[j].Namespace
		}
		if diverged[i].Kind != diverged[j].Kind {
			return diverged[i].Kind < diverged[j].Kind
		}
		return diverged[i].Table < diverged[j].Table
	})
	if len(diverged) == 0 {
		return nil
	}
	return diverged
}

func divergedTable(key namespaceTable, difference string) apitypes.DivergedTable {
	return apitypes.DivergedTable{Namespace: key.namespace, Table: key.table, Kind: key.kind, Difference: difference}
}
