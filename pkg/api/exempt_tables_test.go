package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPlanResponseFromProtoCarriesExemptTables(t *testing.T) {
	response := planResponseFromProto(&ternv1.PlanResponse{ExemptTables: []*ternv1.ExemptTables{{
		Namespace: "app", Tables: []string{"orders_archive_2024"}, Reason: "archive naming",
	}}})
	require.Len(t, response.ExemptTables, 1)
	assert.Equal(t, "app", response.ExemptTables[0].Namespace)
	assert.Equal(t, []string{"orders_archive_2024"}, response.ExemptTables[0].Tables)
	assert.Equal(t, "archive naming", response.ExemptTables[0].Reason)
}

// The drop_tables entries a plan reports naming no live table reach the plan
// response in the order the engine reported them, so both surfaces can say
// the entry drops nothing.
func TestPlanResponseFromProtoCarriesUnmatchedDropTables(t *testing.T) {
	response := planResponseFromProto(&ternv1.PlanResponse{UnmatchedDropTables: []string{"_orders_olds", "`_jobs_old`"}})
	assert.Equal(t, []string{"_orders_olds", "`_jobs_old`"}, response.UnmatchedDropTables)

	assert.Empty(t, planResponseFromProto(&ternv1.PlanResponse{}).UnmatchedDropTables,
		"a plan whose entries all matched reports none")
}

// apitypes carries its own copy of the exemption-reason vocabulary because it
// is dependency-free by design. This package imports both, so it is where the
// two are held together: a rename on the engine side that missed the wire side
// would leave the unmatched-entry report unable to tell a configured exclusion
// that withheld a table from one that withheld nothing.
func TestExemptReasonIgnoreTablesMatchesTheEngine(t *testing.T) {
	assert.Equal(t, engine.ExemptReasonIgnoreTables, apitypes.ExemptReasonIgnoreTables)
}

// Only the exclusions the repository asked for answer whether a configured
// ignore_tables entry matched anything, so the engine's own exemptions are not
// counted as tables the config withheld.
func TestWithheldTablesFromProtoCountsOnlyConfiguredExclusions(t *testing.T) {
	assert.Empty(t, withheldTablesFromProto(nil))

	withheld := withheldTablesFromProto([]*ternv1.ExemptTables{
		{Namespace: "app", Tables: []string{"legacy_audit_log"}, Reason: engine.ExemptReasonIgnoreTables},
		{Namespace: "app", Tables: []string{"orders_archive_2024"}, Reason: "archive naming"},
		nil,
		{Namespace: "billing", Tables: []string{"legacy_audit_log", "flyway_schema_history"}, Reason: engine.ExemptReasonIgnoreTables},
	})
	assert.Equal(t, []string{"flyway_schema_history", "legacy_audit_log"}, withheld)
}

func TestPlanResponseWithheldTables(t *testing.T) {
	assert.Nil(t, (*apitypes.PlanResponse)(nil).WithheldTables())

	response := planResponseFromProto(&ternv1.PlanResponse{ExemptTables: []*ternv1.ExemptTables{
		{Namespace: "app", Tables: []string{"legacy_audit_log"}, Reason: engine.ExemptReasonIgnoreTables},
		{Namespace: "app", Tables: []string{"orders_archive_2024"}, Reason: "archive naming"},
		{Namespace: "billing", Tables: []string{"legacy_audit_log"}, Reason: engine.ExemptReasonIgnoreTables},
	}})
	assert.Equal(t, []string{"legacy_audit_log"}, response.WithheldTables())
}

// The repository's ignore_tables travels to the data plane on the plan request
// — the tables live on the target, so the planner is the only thing that can
// withhold them — and the reviewed list is recorded on the stored plan, so a
// rollback, a resume, or a member's drift check is asked for the same
// exclusions instead of proposing to drop the tables the plan never captured.
// drop_tables travels and is recorded the same way, so every re-plan of the
// plan proposes the drops it was reviewed with.
func TestExecutePlanCarriesIgnoreAndDropTablesAndRecordsTheReviewedConfig(t *testing.T) {
	plans := &capturingPlanStore{}
	mockClient := &mockTernClient{planResp: &ternv1.PlanResponse{
		PlanId: "plan-ignore-tables",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "payments",
			TableChanges: []*ternv1.TableChange{{
				TableName: "users", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Ddl: "ALTER TABLE `users` ADD COLUMN `note` varchar(50)",
			}},
		}},
		ExemptTables: []*ternv1.ExemptTables{
			{Namespace: "payments", Tables: []string{"flyway_schema_history"}, Reason: engine.ExemptReasonIgnoreTables},
			{Namespace: "payments", Tables: []string{"orders_archive_2024"}, Reason: "archive naming"},
		},
	}}
	svc := withheldDropService(plans, mockClient)

	resp, err := svc.ExecutePlan(t.Context(), PlanRequest{
		Database:    "payments",
		Environment: "staging",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key, note varchar(50))"}},
		},
		// "never_existed" withholds nothing; the plan proceeds and the caller
		// is left able to report the unmatched entry.
		IgnoreTables: []string{"flyway_schema_history", "never_existed"},
		DropTables:   []string{"_users_old", "_orders_old"},
	})
	require.NoError(t, err)

	require.NotNil(t, mockClient.planReq)
	assert.Equal(t, []string{"flyway_schema_history", "never_existed"}, mockClient.planReq.GetIgnoreTables())
	assert.Equal(t, []string{"_users_old", "_orders_old"}, mockClient.planReq.GetDropTables(),
		"the data plane is sent the drop list as the request states it")

	require.NotNil(t, resp)
	assert.Equal(t, []string{"flyway_schema_history"}, resp.WithheldTables(),
		"only the config's own exclusions answer whether a configured entry matched anything")

	require.NotNil(t, plans.created)
	assert.Equal(t, []string{"flyway_schema_history", "never_existed"}, plans.created.IgnoreTables(),
		"the stored plan keeps the reviewed config, not the subset that matched here: "+
			"an entry this target lacks still names a table a member target holds, and a member "+
			"re-planning under the narrower subset would propose dropping it")
	assert.Equal(t, []string{"_orders_old", "_users_old"}, plans.created.DropTables(),
		"the stored plan keeps the reviewed drop list for every re-plan of it")
}

// An entry that withheld nothing while the plan proposes dropping the very
// table it names can only mean the exclusion never reached the planner: the
// target holds the table, so a data plane that honored the request would have
// withheld it. Every other unmatched shape names a table that is not there to
// drop. The plan is refused rather than stored and reviewed as a drop, which
// is the change the entry was written to prevent.
func TestExecutePlanRefusesADropOfAWithheldTable(t *testing.T) {
	plans := &capturingPlanStore{}
	mockClient := &mockTernClient{planResp: &ternv1.PlanResponse{
		PlanId: "plan-unhonored",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "payments",
			TableChanges: []*ternv1.TableChange{{
				TableName: "flyway_schema_history", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP,
				Ddl: "DROP TABLE `flyway_schema_history`",
			}},
		}},
	}}
	svc := withheldDropService(plans, mockClient)

	_, err := svc.ExecutePlan(t.Context(), PlanRequest{
		Database:    "payments",
		Environment: "staging",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}},
		},
		IgnoreTables: []string{"flyway_schema_history"},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "flyway_schema_history")
	assert.Contains(t, err.Error(), "ignore_tables withholds")
	assert.Contains(t, err.Error(), "Upgrade that deployment to a build that supports ignore_tables",
		"the error names the remedy")
	assert.Nil(t, plans.created, "a plan that would drop a withheld table is not stored")
}

// An entry that matched nothing because the table is not on the target is the
// ordinary typo, and it is reported rather than refused: the plan proceeds and
// the unmatched entry reaches the pull request comment. Only a drop of a table
// the config withholds proves the exclusion was not applied.
func TestExecutePlanKeepsPlanningWhenAnUnmatchedEntryIsNotDropped(t *testing.T) {
	plans := &capturingPlanStore{}
	mockClient := &mockTernClient{planResp: &ternv1.PlanResponse{
		PlanId: "plan-typo",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "payments",
			TableChanges: []*ternv1.TableChange{{
				TableName: "legacy_audit_log", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP,
				Ddl: "DROP TABLE `legacy_audit_log`",
			}},
		}},
	}}
	svc := withheldDropService(plans, mockClient)

	// The entry names one table; the plan drops a different one.
	resp, err := svc.ExecutePlan(t.Context(), PlanRequest{
		Database:    "payments",
		Environment: "staging",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}},
		},
		IgnoreTables: []string{"flyway_schema_hist"},
	})

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.NotNil(t, plans.created, "the plan is stored and the unmatched entry is reported, not refused")
}

// withheldDropService wires a service whose staging plan for payments is
// answered by client, so a test can hand it the plan a data plane returned.
// No apply is unsettled on the database.
func withheldDropService(plans storage.PlanStore, client tern.Client) *Service {
	return dropTablesService(plans, &unsettledApplyStore{}, nil, client)
}

// dropTablesService is withheldDropService with the applies that have not
// settled and their operations, which a plan or apply carrying drop_tables
// reads to protect their working tables.
func dropTablesService(plans storage.PlanStore, applies storage.ApplyStore, operations storage.ApplyOperationStore, client tern.Client) *Service {
	cfg := &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"payments": {
				Type:         storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {Target: "payments-staging-target", Deployment: DefaultDeployment}},
			},
		},
		TernDeployments: TernConfig{DefaultDeployment: {"staging": "localhost:9090"}},
	}
	return New(&dropTablesStorage{
		mockStorageWithPlanLookup: mockStorageWithPlanLookup{plans: plans, operations: operations},
		applies:                   applies,
	}, cfg, map[string]tern.Client{
		DefaultDeployment + "/staging": client,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// dropTablesStorage serves the plans and operations of
// mockStorageWithPlanLookup and the applies a test sets.
type dropTablesStorage struct {
	mockStorageWithPlanLookup
	applies storage.ApplyStore
}

func (m *dropTablesStorage) Applies() storage.ApplyStore { return m.applies }

// unsettledApplyStore answers GetUnsettled with the applies a test sets, or
// with err.
type unsettledApplyStore struct {
	storage.ApplyStore
	unsettled []*storage.Apply
	err       error
}

func (s *unsettledApplyStore) GetUnsettled(context.Context) ([]*storage.Apply, error) {
	return s.unsettled, s.err
}

// GetRecent reports no apply running on the database, so a plan through this
// store names none.
func (s *unsettledApplyStore) GetRecent(context.Context, storage.RecentAppliesFilter) ([]*storage.Apply, error) {
	return nil, nil
}

// A data plane built before pattern entries reads "/^relay_\d+_feed$/" as the
// name of a table, withholds nothing, and plans every live member of the
// family as a drop. The server matches those drops against the config with the
// same matcher the engines withhold by, so the plan is refused rather than
// stored and reviewed as the drops the pattern was written to prevent, and the
// remedy names the capability that deployment lacks.
func TestExecutePlanRefusesDropsOfAPatternWithheldFamily(t *testing.T) {
	plans := &capturingPlanStore{}
	mockClient := &mockTernClient{planResp: &ternv1.PlanResponse{
		PlanId: "plan-literal-pattern",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "payments",
			TableChanges: []*ternv1.TableChange{
				{TableName: "relay_2_feed", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP, Ddl: "DROP TABLE `relay_2_feed`"},
				{TableName: "relay_1_feed", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP, Ddl: "DROP TABLE `relay_1_feed`"},
				{TableName: "relay_settings", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP, Ddl: "DROP TABLE `relay_settings`"},
			},
		}},
		// The plain entry was honored, so every entry but the pattern matched.
		ExemptTables: []*ternv1.ExemptTables{{
			Namespace: "payments", Tables: []string{"flyway_schema_history"}, Reason: engine.ExemptReasonIgnoreTables,
		}},
	}}
	svc := withheldDropService(plans, mockClient)

	_, err := svc.ExecutePlan(t.Context(), PlanRequest{
		Database:    "payments",
		Environment: "staging",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}},
		},
		IgnoreTables: []string{"flyway_schema_history", `/^relay_\d+_feed$/`},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), `proposes dropping "relay_1_feed", "relay_2_feed", which ignore_tables withholds`)
	assert.NotContains(t, err.Error(), "relay_settings", "a drop the config does not withhold is left to review")
	assert.Contains(t, err.Error(), "Upgrade that deployment to a build that supports ignore_tables patterns")
	assert.Nil(t, plans.created, "a plan that would drop a withheld table is not stored")
}

// A sharded plan carries its executable drops per shard as well as per
// namespace, so a data plane that read the pattern as a literal name and
// planned the family's drops only on its shards is refused the same way.
func TestExecutePlanRefusesShardDropsOfAPatternWithheldFamily(t *testing.T) {
	plans := &capturingPlanStore{}
	mockClient := &mockTernClient{planResp: &ternv1.PlanResponse{
		PlanId: "plan-literal-pattern-shards",
		Shards: []*ternv1.ShardPlan{{
			Shard:     "-80",
			Namespace: "payments",
			Changes:   dropsPlan("payments", "relay_1_feed", "relay_settings")[0].TableChanges,
		}},
	}}
	svc := withheldDropService(plans, mockClient)

	_, err := svc.ExecutePlan(t.Context(), PlanRequest{
		Database:    "payments",
		Environment: "staging",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}},
		},
		IgnoreTables: []string{`/^relay_\d+_feed$/`},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), `proposes dropping "relay_1_feed", which ignore_tables withholds`)
	assert.NotContains(t, err.Error(), "relay_settings")
	assert.Nil(t, plans.created, "a plan that would drop a withheld table on a shard is not stored")
}

// A table dropped on every shard is one table to look at, so the refusal names
// it once rather than once per shard and per namespace change.
func TestPlannedDropsWithheldByNamesEachTableOnce(t *testing.T) {
	ignored, err := engine.NewIgnoredTables([]string{`/^relay_\d+_feed$/`})
	require.NoError(t, err)
	var shards []*ternv1.ShardPlan
	for _, shard := range []string{"-40", "40-80", "80-c0", "c0-"} {
		shards = append(shards, &ternv1.ShardPlan{Shard: shard, Namespace: "payments", Changes: dropsPlan("payments", "relay_1_feed", "relay_2_feed")[0].TableChanges})
	}
	assert.Equal(t, []string{"relay_1_feed", "relay_2_feed"},
		plannedDropsWithheldBy(dropsPlan("payments", "relay_1_feed"), shards, ignored))
}

// A rollout member's diff becomes its stored plan, so a member whose data plane
// did not apply a pattern, and plans a withheld table's drop, blocks the review
// rollup instead of staging the drop the primary's plan would be refused for.
func TestRollupReviewTimeDrift_MemberDropOfWithheldTableBlocks(t *testing.T) {
	primary := routing.ExecutionTarget{Deployment: "eu", Target: "orders-001", Namespaces: []string{"ns_0"}}
	reviewed := &ternv1.PlanResponse{PlanId: "plan-primary", Engine: ternv1.Engine_ENGINE_SPIRIT}
	client := &mockTernClient{planDiffResp: &ternv1.PlanDiffResponse{
		Engine: ternv1.Engine_ENGINE_SPIRIT,
		Shards: []*ternv1.ShardPlan{{Shard: "-80", Changes: dropsPlan("", "relay_7_feed")[0].TableChanges}},
	}}
	plans := &recordingPlanStore{}
	svc := namespaceSelectionService(t, client, plans)
	req := placedNamespacesRequest()
	req.IgnoreTables = []string{`/^relay_\d+_feed$/`}

	rollup, err := svc.RollupReviewTimeDrift(t.Context(), req, reviewed, primary)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	require.Len(t, rollup.Entries, 2)
	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
	require.Error(t, rollup.Entries[1].Err)
	assert.Contains(t, rollup.Entries[1].Err.Error(), `proposes dropping "relay_7_feed", which ignore_tables withholds`)
	assert.Contains(t, rollup.Entries[1].Err.Error(), "Upgrade that deployment to a build that supports ignore_tables patterns")
	assert.Empty(t, plans.created, "the refused member plan is never stored")
}

// A pattern the plan matched is not reported as unmatched, and the plan that
// honored it is stored with the entries as written, so an apply, a resume and
// a rollback re-plan withhold by the same pattern the plan was reviewed under.
func TestExecutePlanRecordsPatternEntriesAsWritten(t *testing.T) {
	plans := &capturingPlanStore{}
	mockClient := &mockTernClient{planResp: &ternv1.PlanResponse{
		PlanId: "plan-pattern",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "payments",
			TableChanges: []*ternv1.TableChange{{
				TableName: "users", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Ddl: "ALTER TABLE `users` ADD COLUMN `note` varchar(50)",
			}},
		}},
		ExemptTables: []*ternv1.ExemptTables{{
			Namespace: "payments", Tables: []string{"relay_1_feed", "relay_2_feed"}, Reason: engine.ExemptReasonIgnoreTables,
		}},
	}}
	svc := withheldDropService(plans, mockClient)

	resp, err := svc.ExecutePlan(t.Context(), PlanRequest{
		Database:    "payments",
		Environment: "staging",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}},
		},
		IgnoreTables: []string{`/^relay_\d+_feed$/`},
	})

	require.NoError(t, err)
	assert.Equal(t, []string{`/^relay_\d+_feed$/`}, mockClient.planReq.GetIgnoreTables(), "the data plane is sent the pattern, not names resolved here")
	assert.Equal(t, []string{"relay_1_feed", "relay_2_feed"}, resp.WithheldTables())
	require.NotNil(t, plans.created)
	assert.Equal(t, []string{`/^relay_\d+_feed$/`}, plans.created.IgnoreTables())
}

// POST /api/plan holds ignore_tables to the rule schemabot.yaml is, so a
// pattern that does not compile is the request's error, answered before any
// data plane is asked to plan.
func TestPlanHandler_InvalidIgnoreTablesPatternIsBadRequest(t *testing.T) {
	mockClient := &mockTernClient{planResp: &ternv1.PlanResponse{PlanId: "plan-unused"}}
	svc := withheldDropService(&capturingPlanStore{}, mockClient)
	body, err := json.Marshal(PlanRequest{
		Database:    "payments",
		Environment: "staging",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}},
		},
		IgnoreTables: []string{`/relay_(\d+_feed/`},
	})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	svc.handlePlan(rec, req)

	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), `ignore_tables entry \"/relay_(\\d+_feed/\" is not a valid regular expression`)
	assert.Nil(t, mockClient.planReq, "no data plane is asked to plan")
}

// rollbackSourcePlanStore answers the rollback's source-plan lookup and
// captures the rollback plan it stores.
type rollbackSourcePlanStore struct {
	capturingPlanStore
	source *storage.Plan
}

func (s *rollbackSourcePlanStore) GetByID(context.Context, int64) (*storage.Plan, error) {
	return s.source, nil
}

// newRollbackExemptService wires a service whose rollback re-plan is answered
// by resp, against a completed apply whose source plan was reviewed under an
// ignore_tables config.
func newRollbackExemptService(plans storage.PlanStore, resp *ternv1.PlanResponse) (*Service, *storage.Apply) {
	return newRollbackExemptServiceWithClient(plans, &mockTernClient{planResp: resp})
}

// newRollbackExemptServiceWithClient is newRollbackExemptService for a rollback
// whose re-plan is answered by something other than a plan, such as an engine
// refusal.
func newRollbackExemptServiceWithClient(plans storage.PlanStore, client tern.Client) (*Service, *storage.Apply) {
	return newRollbackServiceWithStorage(&mockStorageWithPlanLookup{plans: plans}, client, storage.DatabaseTypeMySQL)
}

// newRollbackServiceWithStorage is newRollbackExemptServiceWithClient over a
// storage the test builds, such as one that records pending drops, for a
// payments database of dbType.
func newRollbackServiceWithStorage(store storage.Storage, client tern.Client, dbType string) (*Service, *storage.Apply) {
	apply := &storage.Apply{
		ID: 1, ApplyIdentifier: "apply_rollback", PlanID: 10,
		Database: "payments", DatabaseType: dbType,
		Repository: "org/repo", PullRequest: 7, Environment: "staging",
		Deployment: DefaultDeployment, State: state.Apply.Completed,
	}
	cfg := &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"payments": {
				Type:         dbType,
				Environments: map[string]EnvironmentConfig{"staging": {Target: "payments-staging-target", Deployment: DefaultDeployment}},
			},
		},
		TernDeployments: TernConfig{DefaultDeployment: {"staging": "localhost:9090"}},
	}
	svc := New(store, cfg, map[string]tern.Client{
		DefaultDeployment + "/staging": client,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return svc, apply
}

// rollbackSourcePlan is a completed apply's plan, reviewed under an
// ignore_tables config. Its captured original files never included the
// withheld table, which is why the rollback must be asked to withhold it again.
func rollbackSourcePlan() *storage.Plan {
	plan := &storage.Plan{
		ID: 10, PlanIdentifier: "plan_source", Database: "payments",
		DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
		Deployment: DefaultDeployment, Target: "payments-staging-target",
		Namespaces: map[string]*storage.NamespacePlanData{
			"payments": {
				Tables: []storage.TableChange{
					{Namespace: "payments", Table: "users", Operation: "alter", DDL: "ALTER TABLE `users` ADD COLUMN `note` text"},
				},
				OriginalFiles:         map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"},
				OriginalFilesCaptured: true,
			},
		},
	}
	plan.RecordIgnoreTables([]string{"flyway_schema_history"})
	return plan
}

// A rollback re-plans the source plan's captured files against the live target,
// so it needs the same exclusions — and its own stored plan needs them too: a
// resume or a further rollback reads them back off that row, and a row that
// forgot them re-plans the withheld tables as drops. The source plan's
// drop_tables is never carried: a rollback restores the earlier schema and
// does not drop a table the apply left in place.
func TestExecuteRollbackPlanCarriesIgnoreTablesButNeverDropTables(t *testing.T) {
	source := rollbackSourcePlan()
	source.RecordDropTables([]string{"_users_old"})
	plans := &rollbackSourcePlanStore{source: source}
	svc, apply := newRollbackExemptService(plans, &ternv1.PlanResponse{
		PlanId: "plan_rollback",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "payments",
			TableChanges: []*ternv1.TableChange{{
				TableName: "users", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Ddl: "ALTER TABLE `users` DROP COLUMN `note`",
			}},
		}},
		ExemptTables: []*ternv1.ExemptTables{{
			Namespace: "payments",
			Tables:    []string{"flyway_schema_history"},
			Reason:    apitypes.ExemptReasonIgnoreTables,
		}},
	})

	resp, err := svc.ExecuteRollbackPlanForApply(t.Context(), apply)
	require.NoError(t, err)
	require.NotNil(t, resp)

	client := svc.ternClients[DefaultDeployment+"/staging"].(*mockTernClient)
	require.NotNil(t, client.planDiffReq)
	assert.Equal(t, []string{"flyway_schema_history"}, client.planDiffReq.GetIgnoreTables(),
		"the rollback re-plan withholds what the source plan was reviewed under")
	assert.Empty(t, client.planDiffReq.GetDropTables(),
		"the rollback re-plan is never asked to drop what the source plan listed")

	require.NotNil(t, plans.created)
	assert.Equal(t, []string{"flyway_schema_history"}, plans.created.IgnoreTables(),
		"the rollback's own stored plan keeps them for a re-plan of itself")
	assert.Empty(t, plans.created.DropTables(),
		"the rollback's own stored plan records no drop list")
}

// A rollback re-plans schema files the recorded ignore_tables were never
// checked against, so an engine can refuse a contradiction the primary plan
// never had. That refusal tells the operator to edit the entry, which does
// nothing here: the rollback reads the entries frozen on the source plan, so
// the same edit leaves the same refusal. The failure says where the entries
// came from, so nobody spends the outage editing config.
func TestExecuteRollbackPlanSaysItsIgnoreTablesCameFromThePlan(t *testing.T) {
	ignored, err := engine.NewIgnoredTables([]string{"flyway_schema_history"})
	require.NoError(t, err)
	plans := &rollbackSourcePlanStore{source: rollbackSourcePlan()}
	svc, apply := newRollbackExemptServiceWithClient(plans, &mockTernClient{
		planErr: ignored.RefuseDeclared("payments", []string{"flyway_schema_history"}),
	})

	_, err = svc.ExecuteRollbackPlanForApply(t.Context(), apply)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "Remove the entry or the schema file",
		"the engine's own refusal still reaches the operator")
	assert.Contains(t, err.Error(), "This rollback uses the plan's recorded ignore_tables, not schemabot.yaml",
		"the remedy above it points at a config edit that cannot change a frozen record")
	assert.True(t, IsTerminalControlError(err))
	assert.Nil(t, plans.created)
}

// A rollback whose source plan recorded nothing has no provenance to explain,
// so its failures read as the engine wrote them.
func TestExecuteRollbackPlanWithoutIgnoreTablesAddsNoNote(t *testing.T) {
	source := rollbackSourcePlan()
	source.Namespaces["payments"].IgnoreTables = nil
	plans := &rollbackSourcePlanStore{source: source}
	svc, apply := newRollbackExemptServiceWithClient(plans,
		&mockTernClient{planErr: errors.New("plan the restored schema: target unreachable")})

	_, err := svc.ExecuteRollbackPlanForApply(t.Context(), apply)

	require.Error(t, err)
	assert.NotContains(t, err.Error(), "recorded ignore_tables")
}

// The refusal that protects the primary plan protects a rollback plan the same
// way. A data plane that discards the exclusion answers a rollback with a drop
// of the withheld table, and storing that plan would surface it for review as
// an ordinary drop.
func TestExecuteRollbackPlanRefusesADropOfAWithheldTable(t *testing.T) {
	plans := &rollbackSourcePlanStore{source: rollbackSourcePlan()}
	svc, apply := newRollbackExemptService(plans, &ternv1.PlanResponse{
		PlanId: "plan_rollback_unhonored",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "payments",
			TableChanges: []*ternv1.TableChange{{
				TableName: "flyway_schema_history", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP,
				Ddl: "DROP TABLE `flyway_schema_history`",
			}},
		}},
	})

	_, err := svc.ExecuteRollbackPlanForApply(t.Context(), apply)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "ignore_tables withholds")
	assert.Contains(t, err.Error(), "flyway_schema_history")
	assert.True(t, IsTerminalControlError(err),
		"the same data plane answers every retry the same way, so the failure must not be re-driven")
	assert.Nil(t, plans.created, "a rollback plan that would drop a withheld table is not stored")
}

// An ignore_tables entry naming a "_" table withholds nothing, because the
// MySQL planner skips the table by its name first. That entry is redundant,
// not a typo, so it is told apart from an entry that reached no table at all.
func TestSplitEntriesSkippedByNaming(t *testing.T) {
	groups := []*ternv1.ExemptTables{
		{Namespace: "app", Tables: []string{"flyway_schema_history"}, Reason: engine.ExemptReasonIgnoreTables},
		{Namespace: "app", Tables: []string{"_orders_old"}, Reason: engine.ExemptReasonLeadingUnderscore},
		{Namespace: "ns85", Tables: []string{"t85"}, Reason: engine.ExemptReasonUnmanagedNamespace},
	}
	unmatched, redundant := splitEntriesSkippedByNaming([]string{"_orders_old", "flyway_schema_histroy", "t85"}, groups)
	assert.Equal(t, []string{"flyway_schema_histroy", "t85"}, unmatched, "a table in an unmanaged namespace is not skipped by its name")
	assert.Equal(t, []string{"_orders_old"}, redundant)
}

// A data plane that read drop_tables drops a "_" table the list names instead
// of skipping it by its name. One that still discloses such an entry as skipped,
// and plans no drop of it, did not apply the list, and only those entries are
// reported: an entry the plan drops, one the plan neither drops nor skips
// because the table is not there, or one in a namespace SchemaBot never
// managed, is what a data plane that read the list answers.
func TestDropTablesEntriesStillSkipped(t *testing.T) {
	changes := []*ternv1.SchemaChange{{
		Namespace: "app",
		TableChanges: []*ternv1.TableChange{{
			TableName: "_users_old", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP,
			Ddl: "DROP TABLE `_users_old`",
		}},
	}}
	groups := []*ternv1.ExemptTables{
		{Namespace: "app", Tables: []string{"_orders_old", "_invoices_old"}, Reason: engine.ExemptReasonLeadingUnderscore},
		{Namespace: "app", Tables: []string{"_refunds_old"}, Reason: engine.ExemptReasonIgnoreTables},
		{Namespace: "ns85", Tables: []string{"t85"}, Reason: engine.ExemptReasonUnmanagedNamespace},
	}

	got := dropTablesEntriesStillSkipped(
		[]string{"_orders_old", "_users_old", "_refunds_old", "never_existed", "_orders_old", "t85"},
		changes, nil, groups)

	assert.Equal(t, []string{"_orders_old"}, got, "a table in an unmanaged namespace is not one the data plane skipped by its name")
	assert.Nil(t, dropTablesEntriesStillSkipped(nil, changes, nil, groups), "a plan with no drop_tables has nothing to report")
}

// A drop_tables entry the plan neither drops nor still skips names no live
// table, such as one whose drop already landed. Only those entries are
// reported, once each: a dropped entry is planned, and a still-skipped one is
// the separate answer of a data plane that did not apply the list. A drop
// planned on one shard counts as planned.
func TestDropTablesEntriesUnmatched(t *testing.T) {
	changes := []*ternv1.SchemaChange{{
		Namespace: "app",
		TableChanges: []*ternv1.TableChange{{
			TableName: "_users_old", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP,
			Ddl: "DROP TABLE `_users_old`",
		}},
	}}
	shards := []*ternv1.ShardPlan{{
		Namespace: "app", Shard: "-80",
		Changes: []*ternv1.TableChange{{
			TableName: "_invoices_old", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP,
			Ddl: "DROP TABLE `_invoices_old`",
		}},
	}}

	got := dropTablesEntriesUnmatched(
		[]string{"_users_old", "_orders_old", "_payouts_old", "_invoices_old", "_payouts_old"},
		[]string{"_orders_old"}, changes, shards)

	assert.Equal(t, []string{"_payouts_old"}, got)
	assert.Nil(t, dropTablesEntriesUnmatched(nil, nil, changes, shards), "a plan with no drop_tables has nothing to report")
}

// A drop_tables entry that names no live table plans nothing, and the plan
// still succeeds. The server logs the entry with the identifiers an operator
// needs to find the config, since that log is the only sign the entry is stale
// and should be removed.
func TestPlanHandler_LogsDropTablesEntriesThatNameNoLiveTable(t *testing.T) {
	mockClient := &mockTernClient{planResp: &ternv1.PlanResponse{PlanId: "plan-stale-entry"}}
	svc := withheldDropService(&capturingPlanStore{}, mockClient)
	var logs bytes.Buffer
	svc.logger = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	pr := int32(42)
	body, err := json.Marshal(PlanRequest{
		Database:    "payments",
		Environment: "staging",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}},
		},
		Repository:  "acme/payments",
		PullRequest: &pr,
		DropTables:  []string{"_payouts_old"},
	})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	svc.handlePlan(rec, req)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var entry map[string]any
	for line := range bytes.Lines(logs.Bytes()) {
		var record map[string]any
		require.NoError(t, json.Unmarshal(line, &record))
		if record["unmatched_entries"] != nil {
			entry = record
		}
	}
	require.NotNil(t, entry, "the stale entry is logged: %s", logs.String())
	assert.Equal(t, "INFO", entry["level"])
	assert.Equal(t, []any{"_payouts_old"}, entry["unmatched_entries"])
	assert.Equal(t, "payments", entry["database"])
	assert.Equal(t, "staging", entry["environment"])
	assert.Equal(t, DefaultDeployment, entry["deployment"])
	assert.Equal(t, "acme/payments", entry["repository"])
	assert.InDelta(t, 42, entry["pull_request"], 0)
}

// POST /api/plan holds drop_tables to the rule the engine indexes it by, so an
// entry that is not one exact table name is the request's error, answered
// before any data plane is asked to plan.
func TestPlanHandler_InvalidDropTablesEntryIsBadRequest(t *testing.T) {
	mockClient := &mockTernClient{planResp: &ternv1.PlanResponse{PlanId: "plan-unused"}}
	svc := withheldDropService(&capturingPlanStore{}, mockClient)
	body, err := json.Marshal(PlanRequest{
		Database:    "payments",
		Environment: "staging",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}},
		},
		DropTables: []string{`/^_users_old$/`},
	})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	svc.handlePlan(rec, req)

	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), `drop_tables entry \"/^_users_old$/\" must be an exact table name`)
	assert.Nil(t, mockClient.planReq, "no data plane is asked to plan")
}
