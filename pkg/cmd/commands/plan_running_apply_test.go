package commands

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

const runningApplyID = "apply-1f64c5fbf68b4792"

// pgIndexPlan is a PostgreSQL plan that creates one index, as the apply
// running on the database is already doing.
func pgIndexPlan(runningApply *apitypes.RunningApplyResponse, beingAppliedBy string) *apitypes.PlanResponse {
	return &apitypes.PlanResponse{
		Engine:       "postgres",
		Database:     "testdb",
		DatabaseType: "postgres",
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "public",
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName:      "nn",
				Namespace:      "public",
				ChangeType:     "ALTER",
				DDL:            "CREATE INDEX CONCURRENTLY nn_conc2_idx ON public.nn USING btree (id, note);",
				BeingAppliedBy: beingAppliedBy,
			}},
		}},
		RunningApply: runningApply,
	}
}

// A plan made while an apply is building one of its indexes opens on a line
// naming that apply and the command that watches it, marks the statement the
// apply is already making, and ends in a summary that says so, so the reader
// does not apply the index again.
func TestPlanNamesTheApplyAlreadyMakingItsChange(t *testing.T) {
	plan := pgIndexPlan(&apitypes.RunningApplyResponse{ApplyID: runningApplyID, State: "running"}, runningApplyID)

	out := stripAnsi(captureStdout(func() {
		outputMultiEnvPlanResult(map[string]*apitypes.PlanResponse{"development": plan}, "testdb", "testdb")
	}))

	notice := "⏳ " + runningApplyID + " is running on this database; apply is refused until it finishes. Watch it: schemabot status " + runningApplyID + " -e development\n"
	require.Contains(t, out, notice)
	assert.Less(t, strings.Index(out, notice), strings.Index(out, "CREATE INDEX CONCURRENTLY"), "the notice is above the plan")
	assert.Contains(t, out, "USING btree (id, note);\n       ⏳ being applied by "+runningApplyID+"\n")
	assert.Contains(t, out, "📋 Plan: 1 table to alter (1 of 1 table change being applied by "+runningApplyID+")\n")
}

// A plan with no running apply renders as it always did.
func TestPlanWithoutARunningApplyHasNoNoticeOrMarks(t *testing.T) {
	out := stripAnsi(captureStdout(func() {
		outputMultiEnvPlanResult(map[string]*apitypes.PlanResponse{"development": pgIndexPlan(nil, "")}, "testdb", "testdb")
	}))

	assert.NotContains(t, out, "⏳")
	assert.NotContains(t, out, "being applied by")
}

// A running apply that is making none of the plan's changes is still named,
// since an apply of the plan is refused for it, and no statement is marked.
func TestPlanNamesARunningApplyThatCoversNoStatement(t *testing.T) {
	out := stripAnsi(captureStdout(func() {
		outputMultiEnvPlanResult(map[string]*apitypes.PlanResponse{
			"development": pgIndexPlan(&apitypes.RunningApplyResponse{ApplyID: runningApplyID, State: "waiting_for_cutover"}, ""),
		}, "testdb", "testdb")
	}))

	assert.Contains(t, out, "⏳ "+runningApplyID+" is waiting for cutover on this database; apply is refused until it finishes.")
	assert.NotContains(t, out, "being applied by")
}

// Environments whose plans carry the same statements but a different running
// apply are not folded into one combined section, which would show one
// environment's notice for both or hide it.
func TestPlansDifferingOnlyInTheRunningApplyRenderApart(t *testing.T) {
	staging := pgIndexPlan(nil, "")
	production := pgIndexPlan(&apitypes.RunningApplyResponse{ApplyID: runningApplyID, State: "running"}, runningApplyID)

	out := stripAnsi(captureStdout(func() {
		outputMultiEnvPlanResult(map[string]*apitypes.PlanResponse{"staging": staging, "production": production}, "testdb", "testdb")
	}))

	assert.NotContains(t, out, "Staging & Production")
	assert.Equal(t, 1, strings.Count(out, "⏳ "+runningApplyID+" is running"), out)
	assert.Contains(t, out, "-e production\n")
}

// `apply -o json` refused because a schema change is already running prints one
// JSON error object on stdout and nothing else there: the error code the API
// uses for the same refusal, the running apply's identifier and state, and the
// database and environment it holds. The command still fails, and nothing is
// planned or applied.
func TestApplyJSONRefusalNamesTheRunningApply(t *testing.T) {
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(apitypes.StatusResponse{
			Applies: []*apitypes.ActiveApplyResponse{{ApplyID: runningApplyID, Database: "testdb", Environment: "development", State: "running"}},
		}))
	}))
	t.Cleanup(server.Close)

	var err error
	out := captureStdout(func() {
		err = refuseActiveSchemaChange("testdb", "development", OutputFormatJSON, func() (*client.ActiveSchemaChange, error) {
			return client.CheckActiveSchemaChange(server.URL, "testdb", "development")
		})
	})

	assert.Empty(t, out, "JSON output writes no guidance for a person on stdout")
	var refusal *ActiveSchemaChangeError
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, "active_apply_exists", refusal.ErrorCode())
	applyID, applyState, database, environment := refusal.ActiveApply()
	assert.Equal(t, runningApplyID, applyID)
	assert.Equal(t, "running", applyState)
	assert.Equal(t, "testdb", database)
	assert.Equal(t, "development", environment)
	assert.Equal(t, "schema change already in progress: "+runningApplyID+" (running) holds testdb in development; apply is refused until it finishes. Watch it: schemabot status "+runningApplyID+" -e development", refusal.Error())
	assert.Equal(t, []string{"GET /api/status"}, requests)
}

// The same refusal for a person still prints the guidance and the short error,
// as before.
func TestInteractiveRefusalKeepsItsGuidance(t *testing.T) {
	var err error
	out := stripAnsi(captureStdout(func() {
		err = refuseActiveSchemaChange("testdb", "development", OutputFormatInteractive, func() (*client.ActiveSchemaChange, error) {
			return &client.ActiveSchemaChange{ApplyID: runningApplyID, State: "running"}, nil
		})
	}))

	require.EqualError(t, err, "schema change already in progress")
	assert.Contains(t, out, "⏳ Schema Change In Progress")
	assert.Contains(t, out, "To watch and manage: ")
}

// runningApplyStorage is planOnlyStorage for a database an apply is running
// on: the apply and the stored plan it was created from.
type runningApplyStorage struct {
	planOnlyStorage
	apply *storage.Apply
	plan  *storage.Plan
}

func (s runningApplyStorage) Applies() storage.ApplyStore { return runningApplyStore{apply: s.apply} }
func (s runningApplyStorage) Plans() storage.PlanStore    { return runningApplyPlanStore{plan: s.plan} }

// ApplyOperations serves an apply that recorded no operations, so its plan runs
// on the member the plan was made for.
func (runningApplyStorage) ApplyOperations() storage.ApplyOperationStore {
	return runningApplyOperationStore{}
}

type runningApplyOperationStore struct {
	storage.ApplyOperationStore
}

func (runningApplyOperationStore) ListByApply(context.Context, int64) ([]*storage.ApplyOperation, error) {
	return nil, nil
}

type runningApplyStore struct {
	storage.ApplyStore
	apply *storage.Apply
}

func (runningApplyStore) GetUnsettled(context.Context) ([]*storage.Apply, error) { return nil, nil }

func (s runningApplyStore) GetRecent(context.Context, storage.RecentAppliesFilter) ([]*storage.Apply, error) {
	return []*storage.Apply{s.apply}, nil
}

type runningApplyPlanStore struct {
	discardingPlanStore
	plan *storage.Plan
}

func (s runningApplyPlanStore) GetByID(context.Context, int64) (*storage.Plan, error) {
	return s.plan, nil
}

// `schemabot plan` against a server whose database has an apply running opens
// on the notice naming it and marks the statement that apply is already making.
// The CLI talks to the server's own plan endpoint, so the output shows what the
// server actually returns.
func TestPlanCmd_NamesTheApplyRunningOnTheDatabase(t *testing.T) {
	cfg := &api.ServerConfig{
		Databases: map[string]api.DatabaseConfig{
			"testdb": {Type: storage.DatabaseTypeMySQL, Environments: map[string]api.EnvironmentConfig{
				"staging": {Deployment: "remote", Target: "testdb"},
			}},
		},
		TernDeployments: api.TernConfig{"remote": {"staging": "remote:9090"}},
	}
	store := runningApplyStorage{
		apply: &storage.Apply{
			ID: 4, ApplyIdentifier: runningApplyID, PlanID: 9, Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL,
			Environment: "staging", Deployment: "remote", State: "running",
		},
		plan: &storage.Plan{
			ID: 9, Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL, Deployment: "remote", Target: "testdb",
			Namespaces: map[string]*storage.NamespacePlanData{"testdb": {Tables: []storage.TableChange{
				{Namespace: "testdb", Table: "_jobs_old", Operation: "drop", DDL: "DROP TABLE `_jobs_old`"},
			}}},
		},
	}
	svc := api.New(store, cfg, map[string]tern.Client{"remote/staging": &unmatchedDropTablesTernClient{}}, slog.New(slog.DiscardHandler))
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	dir := writeTestSchemaDir(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"),
		[]byte("database: testdb\ntype: mysql\ndrop_tables:\n  - _jobs_old\n"), 0o644))

	cmd := PlanCmd{SchemaDir: dir, Environment: "staging"}
	var runErr error
	out := stripAnsi(captureStdout(func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) }))
	require.NoError(t, runErr, out)

	notice := "⏳ " + runningApplyID + " is running on this database; apply is refused until it finishes. Watch it: schemabot status " + runningApplyID + " -e staging\n"
	require.Contains(t, out, notice, out)
	assert.Less(t, strings.Index(out, notice), strings.Index(out, "DROP TABLE `_jobs_old`"), "the notice is above the plan")
	assert.Contains(t, out, "DROP TABLE `_jobs_old`;\n       ⏳ being applied by "+runningApplyID+"\n", out)
	assert.Contains(t, out, "being applied by "+runningApplyID+")", out)
}
