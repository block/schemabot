package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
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
	// addressed is what the stored plans of the route addressed, as the plan
	// store reports it.
	addressed []string
	// planReads counts the plans read, which is what the walk pays for.
	planReads int
	// applyLoads counts the loads of the database's applies.
	applyLoads int
	// routes and asked record the route and the candidate namespaces of each
	// addressed-namespace query.
	routes []storage.PlanRoute
	asked  [][]string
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

func (p appliedHistoryPlans) ListAddressedNamespaces(_ context.Context, route storage.PlanRoute, namespaces []string) ([]string, error) {
	p.storage.routes = append(p.storage.routes, route)
	p.storage.asked = append(p.storage.asked, namespaces)
	var found []string
	for _, namespace := range namespaces {
		if slices.Contains(p.storage.addressed, namespace) {
			found = append(found, namespace)
		}
	}
	return found, nil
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
	applied := historyClient(history).newAppliedHistory("staging", "testapp")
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
	applied := historyClient(history).newAppliedHistory("staging", "testapp")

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

	assert.Equal(t, app, lastApplied(t, client.newAppliedHistory("staging", "testapp"), "app_staging"))
}

// A plan that names no environment reads no history, rather than every
// environment's.
func TestAppliedHistoryNeedsAnEnvironment(t *testing.T) {
	assert.Nil(t, historyClient(&appliedHistoryStorage{}).newAppliedHistory("", "testapp"))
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
	got, err := history.Managed(t.Context(), namespaces, ignored, unselected, selected)
	require.NoError(t, err)
	return got
}

func managed(t *testing.T, history *appliedHistory, namespace string, ignored, unselected []string) bool {
	t.Helper()
	return len(managedAmong(t, history, []string{namespace}, ignored, unselected, nil)) == 1
}

// A namespace was managed when a completed apply or a stored plan addressed
// it. A plan that was never applied counts, a failed apply does not, and a
// namespace the plan's configuration withholds is never reported, whatever the
// history holds.
func TestAppliedHistoryManagedCountsAppliedAndPlannedNamespaces(t *testing.T) {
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
		addressed: []string{"planned", "ignored"},
	}
	applied := historyClient(history).newAppliedHistory("staging", "testapp")
	require.NotNil(t, applied)

	assert.True(t, managed(t, applied, "applied", nil, nil), "a completed apply addressed it")
	assert.True(t, managed(t, applied, "planned", nil, nil), "a stored plan addressed it")
	assert.False(t, managed(t, applied, "failed", nil, nil), "a failed apply is not history, and no stored plan addressed it")
	assert.False(t, managed(t, applied, "never_seen", nil, nil), "no apply or plan addressed it")
	assert.False(t, managed(t, applied, "planned", []string{"planned"}, nil), "an ignored namespace is left alone")
	assert.False(t, managed(t, applied, "applied", nil, []string{"applied"}), "an unselected namespace is left alone")
	assert.Equal(t, []string{"planned"}, applied.ignoredManagedNamespaces(),
		"an ignore entry that kept a managed namespace out is reported; an unselected one is not")
}

// A namespace the engine names under its physical schema is looked up under the
// canonical name the stored plans carry, and a schema no override maps is not
// one SchemaBot managed.
func TestAppliedHistoryManagedReadsARemappedNamespaceUnderItsCanonicalName(t *testing.T) {
	history := &appliedHistoryStorage{addressed: []string{"orders"}}
	client := historyClient(history)
	client.config.SchemaOverrides = map[string]string{"orders": "orders_tenant_7"}
	applied := client.newAppliedHistory("staging", "testapp")
	require.NotNil(t, applied)

	assert.True(t, managed(t, applied, "orders_tenant_7", nil, nil))
	assert.False(t, managed(t, applied, "orders", nil, nil), "the canonical name is not a physical schema of this target")
	assert.False(t, managed(t, applied, "public", nil, nil))
	assert.False(t, managed(t, applied, "orders_tenant_7", []string{"orders"}, nil), "the config names the canonical namespace, not the physical schema")
}

// The target's selection is part of the policy: a namespace the entry does not
// select belongs to another target and is never disclosed, however it is
// written (an unselected list or a selected one).
func TestAppliedHistoryManagedHonoursTheTargetsSelection(t *testing.T) {
	history := &appliedHistoryStorage{addressed: []string{"ns1", "ns2"}}
	applied := historyClient(history).newAppliedHistory("staging", "testapp")
	require.NotNil(t, applied)

	assert.Equal(t, []string{"ns1"}, managedAmong(t, applied, []string{"ns1", "ns2", "ns3"}, nil, nil, []string{"ns1"}),
		"only the selected namespace that was managed is reported")
	assert.Equal(t, []string{"ns2"}, managedAmong(t, applied, []string{"ns1", "ns2"}, nil, []string{"ns1"}, nil))
}

// The policy handed to the engine is the whole one the request states, not the
// namespaces the current files hold: a namespace whose directory is gone is
// withheld by the ignore list or the selection exactly as before.
func TestPlanWithEnginePassesTheWholePolicyToTheManagedLookup(t *testing.T) {
	var got []string
	eng := fakePlanEngine{planFn: func(ctx context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
		var err error
		got, err = req.NamespacesManaged(ctx, []string{"removed", "ignored", "configured", "other_target", "elsewhere"})
		return &engine.PlanResult{NoChanges: true}, err
	}}
	client := &LocalClient{
		config:         LocalConfig{Database: "testapp", Type: storage.DatabaseTypePostgres},
		postgresEngine: eng,
		storage:        &appliedHistoryStorage{addressed: []string{"removed", "ignored", "other_target", "configured"}},
		logger:         slog.Default(),
	}
	req := &ternv1.PlanRequest{
		Environment:          "staging",
		IgnoredNamespaces:    []string{"ignored"},
		IgnoreNamespaces:     []string{"configured"},
		UnselectedNamespaces: []string{"other_target"},
		SelectedNamespaces:   []string{"removed", "ignored", "configured"},
	}
	files := schema.SchemaFiles{"live": appliedNamespace("users.sql", "CREATE TABLE users (id bigint)")}
	result, err := client.planWithEngine(t.Context(), req, "testapp", files)
	require.NoError(t, err)

	assert.Equal(t, []string{"removed"}, got)
	assert.Equal(t, []string{"configured", "ignored"}, result.IgnoredManagedNamespaces,
		"the entries that kept a managed namespace out are reported with the plan")
}

// The history loads the database's applies once for a plan, including when no
// apply has completed, however many namespaces the engine asks about.
func TestAppliedHistoryLoadsAppliesOncePerPlan(t *testing.T) {
	history := &appliedHistoryStorage{}
	applied := historyClient(history).newAppliedHistory("staging", "testapp")
	require.NotNil(t, applied)

	assert.Nil(t, lastApplied(t, applied, "a"))
	assert.Nil(t, lastApplied(t, applied, "b"))
	assert.False(t, managed(t, applied, "c", nil, nil))
	assert.False(t, managed(t, applied, "d", nil, nil))
	assert.Equal(t, 1, history.applyLoads, "a history with no completed apply is still loaded once")
	assert.Equal(t, [][]string{{"c"}, {"d"}}, history.asked, "the stored plans are asked about each namespace once, never about the whole route")
}

// The stored plans are read for this deployment and target in this
// environment, and a completed apply that ran on another deployment adds
// nothing to this one's history.
func TestAppliedHistoryIsScopedToTheCurrentTargetAndDeployment(t *testing.T) {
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
	applied := historyClient(history).newAppliedHistory("staging", "testapp-east")
	require.NotNil(t, applied)

	assert.True(t, managed(t, applied, "here", nil, nil))
	assert.False(t, managed(t, applied, "elsewhere", nil, nil), "an apply that ran on another deployment is not this deployment's history")
	require.Len(t, history.routes, 1)
	assert.Equal(t, storage.PlanRoute{
		Database:     "testapp",
		DatabaseType: storage.DatabaseTypePostgres,
		Environment:  "staging",
		Deployment:   "testapp",
		Target:       "testapp-east",
	}, history.routes[0], "the stored plans read are those of this route")
}

// The stored plans are asked only about the namespaces no completed apply
// addressed, and never twice about the same one.
func TestAppliedHistoryAsksStoredPlansOnlyAboutUnappliedNamespaces(t *testing.T) {
	completed := time.Now()
	history := &appliedHistoryStorage{
		applies:   []*storage.Apply{{ID: 1, ApplyIdentifier: "apply-1", PlanID: 10, State: state.Apply.Completed, CompletedAt: &completed}},
		plans:     map[int64]*storage.Plan{10: {SchemaFiles: schema.SchemaFiles{"applied": appliedNamespace("a.sql", "CREATE TABLE a (id bigint)")}}},
		addressed: []string{"planned"},
	}
	applied := historyClient(history).newAppliedHistory("staging", "testapp")
	require.NotNil(t, applied)

	assert.Equal(t, []string{"applied", "planned"}, managedAmong(t, applied, []string{"applied", "planned", "unknown"}, nil, nil, nil))
	assert.Equal(t, []string{"planned"}, managedAmong(t, applied, []string{"planned", "unknown"}, nil, nil, nil))
	assert.Equal(t, [][]string{{"planned", "unknown"}}, history.asked,
		"the applied namespace is not asked about, and nothing is asked twice")
}
