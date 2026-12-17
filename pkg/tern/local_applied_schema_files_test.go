package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// appliedHistoryStorage serves a fixed apply history: the applies of the
// database, each apply's operations, and the plans they ran.
type appliedHistoryStorage struct {
	storage.Storage
	applies []*storage.Apply
	ops     map[int64][]*storage.ApplyOperation
	plans   map[int64]*storage.Plan
	// planReads counts the plans read, which is what the walk pays for.
	planReads int
	// applyLoads counts the loads of the database's applies.
	applyLoads int
}

func (s *appliedHistoryStorage) Applies() storage.ApplyStore {
	return appliedHistoryApplies{storage: s}
}

func (s *appliedHistoryStorage) ApplyOperations() storage.ApplyOperationStore {
	return appliedHistoryOps{ops: s.ops}
}

func (s *appliedHistoryStorage) Plans() storage.PlanStore {
	return appliedHistoryPlans{storage: s}
}

type appliedHistoryApplies struct {
	storage.ApplyStore
	storage *appliedHistoryStorage
}

func (a appliedHistoryApplies) GetByDatabase(context.Context, string, string, string) ([]*storage.Apply, error) {
	a.storage.applyLoads++
	return a.storage.applies, nil
}

type appliedHistoryOps struct {
	storage.ApplyOperationStore
	ops map[int64][]*storage.ApplyOperation
}

func (o appliedHistoryOps) ListByApply(_ context.Context, applyID int64) ([]*storage.ApplyOperation, error) {
	return o.ops[applyID], nil
}

type appliedHistoryPlans struct {
	storage.PlanStore
	storage *appliedHistoryStorage
}

func (p appliedHistoryPlans) GetByID(_ context.Context, id int64) (*storage.Plan, error) {
	p.storage.planReads++
	return p.storage.plans[id], nil
}

// historyClient is a PostgreSQL client for database testapp over history.
func historyClient(history storage.Storage) *LocalClient {
	return &LocalClient{
		config:  LocalConfig{Database: "testapp", Type: storage.DatabaseTypePostgres},
		storage: history,
		logger:  slog.Default(),
	}
}

// lastApplied looks up namespace in history.
func lastApplied(t *testing.T, history *appliedHistory, namespace string) *schema.Namespace {
	t.Helper()
	files, err := history.LastApplied(t.Context(), namespace)
	require.NoError(t, err, namespace)
	return files
}

func appliedNamespace(file, content string) *schema.Namespace {
	return &schema.Namespace{Files: map[string]string{file: content}}
}

// The schema files a plan compares against are, for each namespace the
// plan covers, the files of the apply that last completed it on this
// deployment. An apply that changed only another namespace, an apply that
// ran only on another deployment, and a newer apply that failed leave that
// answer alone.
func TestAppliedHistoryTakesEachNamespaceFromItsLastCompletedApply(t *testing.T) {
	now := time.Now()
	at := func(ago time.Duration) *time.Time {
		completed := now.Add(-ago)
		return &completed
	}
	publicV1 := appliedNamespace("users.sql", "CREATE TABLE users (id bigint) -- v1")
	publicV2 := appliedNamespace("users.sql", "CREATE TABLE users (id bigint) -- v2")
	audit := appliedNamespace("log.sql", "CREATE TABLE log (id bigint)")
	retired := appliedNamespace("old.sql", "CREATE TABLE old (id bigint)")

	history := &appliedHistoryStorage{
		applies: []*storage.Apply{
			// Created last, failed: never the files last applied.
			{ID: 5, ApplyIdentifier: "apply-failed", PlanID: 50, State: state.Apply.Failed},
			// Completed last, but changed only the audit namespace.
			{ID: 4, ApplyIdentifier: "apply-audit", PlanID: 40, State: state.Apply.Completed, CompletedAt: at(time.Minute)},
			// Completed after public v2, on another deployment only.
			{ID: 3, ApplyIdentifier: "apply-elsewhere", PlanID: 30, State: state.Apply.Completed, CompletedAt: at(2 * time.Minute)},
			// Created before public v2 but completed after it: still the
			// latest for public, by completion time.
			{ID: 1, ApplyIdentifier: "apply-public-v2", PlanID: 10, State: state.Apply.Completed, CompletedAt: at(3 * time.Minute)},
			{ID: 2, ApplyIdentifier: "apply-public-v1", PlanID: 20, State: state.Apply.Completed, CompletedAt: at(time.Hour)},
		},
		ops: map[int64][]*storage.ApplyOperation{
			3: {{ApplyID: 3, Deployment: "other", PlanID: 30}},
			// A rollout operation on this deployment runs its own plan.
			1: {{ApplyID: 1, Deployment: "testapp", PlanID: 11}, {ApplyID: 1, Deployment: "other", PlanID: 12}},
		},
		plans: map[int64]*storage.Plan{
			50: {SchemaFiles: schema.SchemaFiles{"public": appliedNamespace("users.sql", "failed")}},
			40: {SchemaFiles: schema.SchemaFiles{"audit": audit}},
			30: {SchemaFiles: schema.SchemaFiles{"public": appliedNamespace("users.sql", "elsewhere")}},
			10: {SchemaFiles: schema.SchemaFiles{"public": appliedNamespace("users.sql", "apply plan, not this deployment's")}},
			11: {SchemaFiles: schema.SchemaFiles{"public": publicV2}},
			20: {SchemaFiles: schema.SchemaFiles{"public": publicV1, "retired": retired}},
		},
	}
	applied := historyClient(history).newAppliedHistory("staging")
	require.NotNil(t, applied)

	assert.Equal(t, publicV2, lastApplied(t, applied, "public"))
	assert.Equal(t, audit, lastApplied(t, applied, "audit"))
	assert.Equal(t, retired, lastApplied(t, applied, "retired"))
	assert.Nil(t, lastApplied(t, applied, "billing"), "a namespace no completed apply addressed has no files last applied")
}

// A lookup reads the history back only as far as the namespace it asks
// about, and a later lookup resumes where the walk stopped. However many
// applies other namespaces completed since, a namespace's last applied
// files are still found: an unread namespace is never reported as never
// applied.
func TestAppliedHistoryReadsBackOnlyAsFarAsTheNamespace(t *testing.T) {
	const newer = 26
	now := time.Now()
	billing := appliedNamespace("invoices.sql", "CREATE TABLE invoices (id bigint); ALTER TABLE invoices ENABLE ROW LEVEL SECURITY;")
	history := &appliedHistoryStorage{plans: map[int64]*storage.Plan{}}
	for i := range newer + 1 {
		id := int64(i + 1)
		completed := now.Add(-time.Duration(i) * time.Minute)
		history.applies = append(history.applies, &storage.Apply{
			ID: id, ApplyIdentifier: fmt.Sprintf("apply-%d", id), PlanID: id,
			State: state.Apply.Completed, CompletedAt: &completed,
		})
		history.plans[id] = &storage.Plan{SchemaFiles: schema.SchemaFiles{"public": appliedNamespace("users.sql", fmt.Sprintf("-- v%d", id))}}
	}
	// The oldest apply is the only one that addressed billing.
	history.plans[newer+1].SchemaFiles = schema.SchemaFiles{"billing": billing}
	applied := historyClient(history).newAppliedHistory("staging")

	assert.Equal(t, appliedNamespace("users.sql", "-- v1"), lastApplied(t, applied, "public"))
	assert.Equal(t, 1, history.planReads, "the newest apply addressed public, so nothing older is read")

	assert.Equal(t, billing, lastApplied(t, applied, "billing"),
		"billing's files are found behind every newer apply to public")
	assert.Equal(t, newer+1, history.planReads, "the walk resumes after the applies already read")

	assert.Equal(t, billing, lastApplied(t, applied, "billing"))
	assert.Nil(t, lastApplied(t, applied, "audit"))
	assert.Equal(t, newer+1, history.planReads, "every apply is read at most once per plan")
}

// A remapped target's engine asks under the physical namespace, and the
// stored plans carry the logical one.
func TestAppliedHistoryReadsARemappedNamespaceUnderItsLogicalName(t *testing.T) {
	completed := time.Now()
	app := appliedNamespace("users.sql", "CREATE TABLE users (id bigint)")
	history := &appliedHistoryStorage{
		applies: []*storage.Apply{{ID: 1, ApplyIdentifier: "apply-1", PlanID: 1, State: state.Apply.Completed, CompletedAt: &completed}},
		plans:   map[int64]*storage.Plan{1: {SchemaFiles: schema.SchemaFiles{"app": app}}},
	}
	client := historyClient(history)
	client.config.SchemaOverrides = map[string]string{"app": "app_staging"}

	assert.Equal(t, app, lastApplied(t, client.newAppliedHistory("staging"), "app_staging"))
}

// A plan that names no environment reads no history, rather than every
// environment's.
func TestAppliedHistoryNeedsAnEnvironment(t *testing.T) {
	assert.Nil(t, historyClient(&appliedHistoryStorage{}).newAppliedHistory(""))
}

// historyUnavailableStorage fails every read of apply history.
type historyUnavailableStorage struct{ storage.Storage }

func (historyUnavailableStorage) Applies() storage.ApplyStore { return historyUnavailableApplies{} }

type historyUnavailableApplies struct{ storage.ApplyStore }

func (historyUnavailableApplies) GetByDatabase(context.Context, string, string, string) ([]*storage.Apply, error) {
	return nil, errors.New("apply history unavailable")
}

// Only PostgreSQL can look up the files last applied, so a Vitess plan
// neither pays for the history nor fails when it cannot be read. A
// PostgreSQL lookup over unreadable history fails rather than reading as
// never applied.
func TestPlanWithEngineReadsAppliedHistoryOnlyForPostgres(t *testing.T) {
	var seen *engine.PlanRequest
	eng := fakePlanEngine{planFn: func(_ context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
		seen = req
		return &engine.PlanResult{NoChanges: true}, nil
	}}
	files := schema.SchemaFiles{"commerce": appliedNamespace("users.sql", "CREATE TABLE users (id bigint)")}
	req := &ternv1.PlanRequest{Environment: "staging"}

	vitess := &LocalClient{
		config:            LocalConfig{Database: "testapp", Type: storage.DatabaseTypeVitess},
		planetscaleEngine: eng,
		storage:           historyUnavailableStorage{},
		logger:            slog.Default(),
	}
	_, err := vitess.planWithEngine(t.Context(), req, "testapp", files)
	require.NoError(t, err, "a Vitess plan does not read apply history")
	require.NotNil(t, seen)
	assert.Nil(t, seen.AppliedSchemaFiles)

	postgres := &LocalClient{
		config:         LocalConfig{Database: "testapp", Type: storage.DatabaseTypePostgres},
		postgresEngine: eng,
		storage:        historyUnavailableStorage{},
		logger:         slog.Default(),
	}
	_, err = postgres.planWithEngine(t.Context(), req, "testapp", files)
	require.NoError(t, err, "the history is read only when the engine looks a namespace up")
	require.NotNil(t, seen.AppliedSchemaFiles)
	_, err = seen.AppliedSchemaFiles(t.Context(), "commerce")
	require.ErrorContains(t, err, "apply history unavailable", "a lookup fails closed without its history")
}

func managedAmong(t *testing.T, history *appliedHistory, namespaces, ignored, unselected, selected []string) []string {
	t.Helper()
	got, _, err := history.Managed(t.Context(), namespaces, ignored, unselected, selected)
	require.NoError(t, err)
	return got
}

// A namespace was managed when a completed apply addressed it. A failed apply
// does not count, and a namespace the plan's configuration withholds is never
// reported, whatever the history holds.
func TestAppliedHistoryManagedCountsCompletedAppliesOnly(t *testing.T) {
	completed := time.Now()
	history := &appliedHistoryStorage{
		applies: []*storage.Apply{
			{ID: 1, ApplyIdentifier: "apply-applied", PlanID: 10, State: state.Apply.Completed, CompletedAt: &completed},
			{ID: 2, ApplyIdentifier: "apply-failed", PlanID: 20, State: state.Apply.Failed},
		},
		plans: map[int64]*storage.Plan{
			10: {SchemaFiles: schema.SchemaFiles{"applied": appliedNamespace("a.sql", "CREATE TABLE a (id bigint)")}},
			20: {SchemaFiles: schema.SchemaFiles{"failed": appliedNamespace("f.sql", "CREATE TABLE f (id bigint)")}},
		},
	}
	applied := historyClient(history).newAppliedHistory("staging")
	require.NotNil(t, applied)

	assert.Equal(t, []string{"applied"}, managedAmong(t, applied, []string{"applied", "failed", "never_seen"}, nil, nil, nil))
	assert.Empty(t, managedAmong(t, applied, []string{"applied"}, []string{"applied"}, nil, nil), "an ignored namespace is left alone")
	assert.Empty(t, managedAmong(t, applied, []string{"applied"}, nil, []string{"applied"}, nil), "an unselected namespace is left alone")

	managed, ignoredManaged, err := applied.Managed(t.Context(), []string{"applied", "failed", "never_seen"}, []string{"applied", "failed", "never_seen"}, nil, nil)
	require.NoError(t, err)
	assert.Empty(t, managed)
	assert.Equal(t, []string{"applied"}, ignoredManaged,
		"an ignored namespace a completed apply addressed is reported as kept out, so its ignore_namespaces entry excludes something")
}

// A namespace the engine names under its physical schema is looked up under the
// canonical name the stored plans carry, and a schema no override maps is not
// one SchemaBot managed.
func TestAppliedHistoryManagedReadsARemappedNamespaceUnderItsCanonicalName(t *testing.T) {
	completed := time.Now()
	history := &appliedHistoryStorage{
		applies: []*storage.Apply{{ID: 1, ApplyIdentifier: "apply-1", PlanID: 10, State: state.Apply.Completed, CompletedAt: &completed}},
		plans:   map[int64]*storage.Plan{10: {SchemaFiles: schema.SchemaFiles{"orders": appliedNamespace("o.sql", "CREATE TABLE o (id bigint)")}}},
	}
	client := historyClient(history)
	client.config.SchemaOverrides = map[string]string{"orders": "orders_tenant_7"}
	applied := client.newAppliedHistory("staging")
	require.NotNil(t, applied)

	assert.Equal(t, []string{"orders_tenant_7"}, managedAmong(t, applied, []string{"orders_tenant_7", "orders", "public"}, nil, nil, nil))
	assert.Empty(t, managedAmong(t, applied, []string{"orders_tenant_7"}, []string{"orders"}, nil, nil), "the config names the canonical namespace, not the physical schema")

	_, ignoredManaged, err := applied.Managed(t.Context(), []string{"orders_tenant_7"}, []string{"orders"}, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"orders_tenant_7"}, ignoredManaged, "the config names the canonical namespace, and the engine is answered with its physical schema")
}

// The target's selection is part of the policy: a namespace the entry does not
// select belongs to another target and is never disclosed, however it is
// written (an unselected list or a selected one).
func TestAppliedHistoryManagedHonoursTheTargetsSelection(t *testing.T) {
	completed := time.Now()
	history := &appliedHistoryStorage{
		applies: []*storage.Apply{{ID: 1, ApplyIdentifier: "apply-1", PlanID: 10, State: state.Apply.Completed, CompletedAt: &completed}},
		plans: map[int64]*storage.Plan{10: {SchemaFiles: schema.SchemaFiles{
			"ns1": appliedNamespace("a.sql", "CREATE TABLE a (id bigint)"),
			"ns2": appliedNamespace("b.sql", "CREATE TABLE b (id bigint)"),
		}}},
	}
	applied := historyClient(history).newAppliedHistory("staging")
	require.NotNil(t, applied)

	assert.Equal(t, []string{"ns1"}, managedAmong(t, applied, []string{"ns1", "ns2", "ns3"}, nil, nil, []string{"ns1"}))
	assert.Equal(t, []string{"ns2"}, managedAmong(t, applied, []string{"ns1", "ns2"}, nil, []string{"ns1"}, nil))
}

// The policy handed to the engine is the whole one the request states, not the
// namespaces the current files hold: a namespace whose directory is gone is
// withheld by the ignore list or the selection exactly as before.
func TestPlanWithEnginePassesTheWholePolicyToTheManagedLookup(t *testing.T) {
	completed := time.Now()
	var got []string
	eng := fakePlanEngine{planFn: func(ctx context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
		answer, err := req.NamespacesManaged(ctx, []string{"removed", "ignored", "configured", "other_target", "elsewhere"})
		got = answer.Managed
		return &engine.PlanResult{NoChanges: true}, err
	}}
	names := []string{"removed", "ignored", "other_target", "configured"}
	files := make(schema.SchemaFiles, len(names))
	for _, name := range names {
		files[name] = appliedNamespace(name+".sql", "CREATE TABLE "+name+" (id bigint)")
	}
	client := &LocalClient{
		config:         LocalConfig{Database: "testapp", Type: storage.DatabaseTypePostgres},
		postgresEngine: eng,
		storage: &appliedHistoryStorage{
			applies: []*storage.Apply{{ID: 1, ApplyIdentifier: "apply-1", PlanID: 10, State: state.Apply.Completed, CompletedAt: &completed}},
			plans:   map[int64]*storage.Plan{10: {SchemaFiles: files}},
		},
		logger: slog.Default(),
	}
	req := &ternv1.PlanRequest{
		Environment:               "staging",
		IgnoredNamespaces:         []string{"ignored"},
		IgnoreNamespaces:          []string{"configured"},
		UnselectedNamespaces:      []string{"other_target"},
		SelectedNamespaces:        []string{"removed", "ignored", "configured"},
		ReportUnmanagedNamespaces: true,
	}
	_, err := client.planWithEngine(t.Context(), req, "testapp", schema.SchemaFiles{"live": appliedNamespace("users.sql", "CREATE TABLE users (id bigint)")})
	require.NoError(t, err)

	assert.Equal(t, []string{"removed"}, got)
}

// An internal re-plan, such as a rollback that plans only the namespaces its
// source apply changed, does not ask which namespaces SchemaBot managed: every
// namespace it leaves out would read as unmanaged. Its history still serves the
// engine's removed-declaration lookups.
func TestPlanWithEngineLooksUpManagedNamespacesOnlyForAReviewPlan(t *testing.T) {
	var seen *engine.PlanRequest
	eng := fakePlanEngine{planFn: func(_ context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
		seen = req
		return &engine.PlanResult{NoChanges: true}, nil
	}}
	client := &LocalClient{
		config:         LocalConfig{Database: "testapp", Type: storage.DatabaseTypePostgres},
		postgresEngine: eng,
		storage:        historyUnavailableStorage{},
		logger:         slog.Default(),
	}
	files := schema.SchemaFiles{"orders": appliedNamespace("orders.sql", "CREATE TABLE orders (id bigint)")}

	_, err := client.planWithEngine(t.Context(), &ternv1.PlanRequest{Environment: "staging"}, "testapp", files)
	require.NoError(t, err)
	require.NotNil(t, seen)
	assert.NotNil(t, seen.AppliedSchemaFiles, "the re-plan still reads what was last applied")
	assert.Nil(t, seen.NamespacesManaged, "an internal re-plan reports no namespace as unmanaged")

	_, err = client.planWithEngine(t.Context(), &ternv1.PlanRequest{Environment: "staging", ReportUnmanagedNamespaces: true}, "testapp", files)
	require.NoError(t, err)
	assert.NotNil(t, seen.NamespacesManaged, "a review plan looks the managed namespaces up")
}

// The history loads the database's applies once for a plan, including when no
// apply has completed, however many namespaces the engine asks about.
func TestAppliedHistoryLoadsAppliesOncePerPlan(t *testing.T) {
	history := &appliedHistoryStorage{}
	applied := historyClient(history).newAppliedHistory("staging")
	require.NotNil(t, applied)

	assert.Nil(t, lastApplied(t, applied, "a"))
	assert.Nil(t, lastApplied(t, applied, "b"))
	assert.Empty(t, managedAmong(t, applied, []string{"c", "d"}, nil, nil, nil))
	assert.Equal(t, 1, history.applyLoads, "a history with no completed apply is still loaded once")
}

// A completed apply that ran on another deployment adds nothing to this
// one's history.
func TestAppliedHistoryIgnoresAppliesOfAnotherDeployment(t *testing.T) {
	completed := time.Now()
	history := &appliedHistoryStorage{
		applies: []*storage.Apply{
			{ID: 1, ApplyIdentifier: "apply-elsewhere", PlanID: 10, Deployment: "other", State: state.Apply.Completed, CompletedAt: &completed},
			{ID: 2, ApplyIdentifier: "apply-here", PlanID: 20, Deployment: "testapp", State: state.Apply.Completed, CompletedAt: &completed},
		},
		plans: map[int64]*storage.Plan{
			10: {SchemaFiles: schema.SchemaFiles{"elsewhere": appliedNamespace("e.sql", "CREATE TABLE e (id bigint)")}},
			20: {SchemaFiles: schema.SchemaFiles{"here": appliedNamespace("h.sql", "CREATE TABLE h (id bigint)")}},
		},
	}
	applied := historyClient(history).newAppliedHistory("staging")
	require.NotNil(t, applied)

	assert.Equal(t, []string{"here"}, managedAmong(t, applied, []string{"here", "elsewhere"}, nil, nil, nil))
}

// On a target that maps canonical namespaces to physical schemas, the plan
// names each namespace ignore_namespaces kept out by the canonical name its
// ignore_namespaces entry uses, in name order.
func TestCanonicalizePlanResultNamesIgnoredManagedNamespacesCanonically(t *testing.T) {
	client := &LocalClient{
		config: LocalConfig{
			Database:        "testapp",
			Type:            storage.DatabaseTypePostgres,
			SchemaOverrides: map[string]string{"orders": "orders_tenant_7", "billing": "billing_tenant_7"},
		},
		logger: slog.Default(),
	}
	result := &engine.PlanResult{IgnoredManagedNamespaces: []string{"orders_tenant_7", "billing_tenant_7"}}

	require.NoError(t, client.canonicalizePlanResult(result))

	assert.Equal(t, []string{"billing", "orders"}, result.IgnoredManagedNamespaces)
}
