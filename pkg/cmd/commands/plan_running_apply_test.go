package commands

import (
	"context"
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

// samePlan is a plan of one statement, with running as the apply holding its
// database.
func samePlan(running *apitypes.RunningApplyResponse) *apitypes.PlanResponse {
	return &apitypes.PlanResponse{
		Engine:       "spirit",
		Database:     "testdb",
		DatabaseType: "mysql",
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace:    "testdb",
			TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "ALTER", DDL: "ALTER TABLE `orders` ADD COLUMN `note` text"}},
		}},
		RunningApply: running,
	}
}

// Environments whose plans carry the same statements but a different running
// apply are not folded into one combined section, which would show one
// environment's notice for both or hide it.
func TestPlansDifferingOnlyInTheRunningApplyRenderApart(t *testing.T) {
	staging := samePlan(nil)
	production := samePlan(&apitypes.RunningApplyResponse{ApplyID: runningApplyID, State: "running"})

	out := stripAnsi(captureStdout(func() {
		outputMultiEnvPlanResult(map[string]*apitypes.PlanResponse{"staging": staging, "production": production}, "testdb", "testdb")
	}))

	assert.NotContains(t, out, "Staging & Production")
	assert.Equal(t, 1, strings.Count(out, "⏳ "+runningApplyID+" is still running"), out)
	assert.Contains(t, out, "-e production\n")
}

// `apply -o json` refused because a schema change is already running returns
// an error carrying the code the API uses for the same refusal, and writes
// nothing to stdout, so the JSON error is the only thing a caller parses.
func TestApplyJSONRefusalCarriesTheActiveApplyCode(t *testing.T) {
	var err error
	out := captureStdout(func() {
		err = refuseActiveSchemaChange("testdb", "development", OutputFormatJSON, func() (*client.ActiveSchemaChange, error) {
			return &client.ActiveSchemaChange{ApplyID: runningApplyID, State: "running"}, nil
		})
	})

	assert.Empty(t, out, "JSON output writes no guidance for a person on stdout")
	var refusal *ActiveSchemaChangeError
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, apitypes.ErrCodeActiveApplyExists, refusal.ErrorCode())
	assert.Contains(t, refusal.Error(), runningApplyID)
}

// runningApplyStorage is planOnlyStorage for a database an apply is running
// on.
type runningApplyStorage struct {
	planOnlyStorage
	apply *storage.Apply
}

func (s runningApplyStorage) Applies() storage.ApplyStore { return runningApplyStore{apply: s.apply} }

type runningApplyStore struct {
	storage.ApplyStore
	apply *storage.Apply
}

func (runningApplyStore) GetUnsettled(context.Context) ([]*storage.Apply, error) { return nil, nil }

func (s runningApplyStore) GetRecent(context.Context, storage.RecentAppliesFilter) ([]*storage.Apply, error) {
	return []*storage.Apply{s.apply}, nil
}

// `schemabot plan` against a server whose database has an apply running ends
// on a notice, below the plan, naming that apply, the PR it came from, and the
// command that watches it. The CLI talks to the server's own plan endpoint, so
// the output shows what the server actually returns.
func TestPlanCmd_NamesTheApplyRunningOnTheDatabase(t *testing.T) {
	cfg := &api.ServerConfig{
		Databases: map[string]api.DatabaseConfig{
			"testdb": {Type: storage.DatabaseTypeMySQL, Environments: map[string]api.EnvironmentConfig{
				"staging": {Deployment: "remote", Target: "testdb"},
			}},
		},
		TernDeployments: api.TernConfig{"remote": {"staging": "remote:9090"}},
	}
	store := runningApplyStorage{apply: &storage.Apply{
		ID: 4, ApplyIdentifier: runningApplyID, Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL,
		Environment: "staging", Deployment: "remote", State: "running", Repository: "block/x", PullRequest: 482,
	}}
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

	notice := "⏳ " + runningApplyID + " from block/x#482 is still running on this database. Applying this plan is refused until it finishes. Watch it: schemabot progress " + runningApplyID + " -e staging\n"
	require.Equal(t, 1, strings.Count(out, notice), out)
	assert.Greater(t, strings.Index(out, notice), strings.Index(out, "📋 Plan"), "the notice is below the plan summary")
}
