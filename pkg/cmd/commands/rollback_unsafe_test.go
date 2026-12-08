package commands

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rollbackAPIServer serves a rollback plan and accepts the lock and apply
// calls that follow it. It records each request line and the options of every
// apply submitted, so a test can tell whether a rollback reached the apply and
// what consent it carried. A watched rollback finds the apply completed.
func rollbackAPIServer(t *testing.T, plan apitypes.PlanResponse) (endpoint string, requests func() []string, applyOptions func() []map[string]string) {
	t.Helper()
	return rollbackAPIServerEnding(t, plan, state.Apply.Completed)
}

// rollbackAPIServerEnding is rollbackAPIServer whose submitted apply reports
// endState to the first progress poll, so a watched rollback ends there.
func rollbackAPIServerEnding(t *testing.T, plan apitypes.PlanResponse, endState string) (endpoint string, requests func() []string, applyOptions func() []map[string]string) {
	t.Helper()
	var mu sync.Mutex
	var seen []string
	var submitted []map[string]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		line := r.Method + " " + r.URL.Path
		mu.Lock()
		seen = append(seen, line)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch line {
		case "POST /api/rollback/plan":
			assert.NoError(t, json.NewEncoder(w).Encode(plan))
		case "GET /api/status":
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.StatusResponse{}))
		case "GET /api/locks/shop/mysql":
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"lock": nil}))
		case "POST /api/locks/acquire":
			_, err := w.Write([]byte(`{"lock":{"id":57,"database":"shop","database_type":"mysql"},"created":true}`))
			assert.NoError(t, err)
		case "POST /api/apply":
			var request apitypes.ApplyRequest
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&request))
			mu.Lock()
			submitted = append(submitted, request.Options)
			mu.Unlock()
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ApplyResponse{Accepted: true, ApplyID: "apply-example-91"}))
		case "GET /api/progress/apply/apply-example-91":
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ProgressResponse{
				ApplyID: "apply-example-91", Database: "shop", Environment: "production", State: endState,
			}))
		default:
			assert.Fail(t, "unexpected rollback request", line)
			http.Error(w, "unexpected request", http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	requests = func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}
	applyOptions = func() []map[string]string {
		mu.Lock()
		defer mu.Unlock()
		return append([]map[string]string(nil), submitted...)
	}
	return server.URL, requests, applyOptions
}

// A rollback whose plan drops a table needs --allow-unsafe, the same consent an
// apply needs. With -y and without the flag it is refused before any lock or
// apply request, and the refusal names the command that permits it. With the
// flag, the apply carries allow_unsafe; a rollback with no unsafe changes and
// no flag does not send it.
func TestRollbackUnsafeChangesRequireAllowUnsafe(t *testing.T) {
	dropPlan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "mysql", Environment: "production",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "refunds", ChangeType: "drop", DDL: "DROP TABLE `refunds`;"}}}}}
	indexPlan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "mysql", Environment: "production",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`);"}}}}}
	lockAndApply := []string{"POST /api/rollback/plan", "GET /api/status", "GET /api/locks/shop/mysql", "POST /api/locks/acquire", "POST /api/apply"}

	t.Run("auto-approve without allow-unsafe is refused", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		endpoint, requests, applyOptions := rollbackAPIServer(t, dropPlan)
		var runErr error
		output := stripAnsi(captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		}))
		require.ErrorIs(t, runErr, ErrSilent)
		assert.Contains(t, output, "Apply blocked: 1 unsafe change(s) detected")
		assert.Contains(t, output, "refunds: DROP TABLE removes all data")
		assert.Contains(t, output, "rollback apply-example-90 -e production --allow-unsafe")
		assert.Equal(t, []string{"POST /api/rollback/plan", "GET /api/status"}, requests())
		assert.Empty(t, applyOptions())
	})

	t.Run("a recorded wrapper route does not repeat the environment", func(t *testing.T) {
		// A wrapper that records the environment under its long spelling must
		// not add it to a retry that already names the environment with -e.
		cliname.SetRoute(cliname.Flag{Name: "--environment", Value: "development"}, cliname.Flag{Name: "--profile", Value: "prod"})
		t.Cleanup(func() { cliname.SetRoute() })
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		endpoint, _, applyOptions := rollbackAPIServer(t, dropPlan)
		var runErr error
		output := stripAnsi(captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		}))
		require.ErrorIs(t, runErr, ErrSilent)
		assert.Contains(t, output, "rollback apply-example-90 -e production --allow-unsafe --profile prod")
		assert.NotContains(t, output, "--environment development")
		assert.Empty(t, applyOptions())
	})

	t.Run("interactive without allow-unsafe is refused before the prompt", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		endpoint, requests, applyOptions := rollbackAPIServer(t, dropPlan)
		var runErr error
		output := stripAnsi(captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production"}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		}))
		require.ErrorIs(t, runErr, ErrSilent)
		assert.Contains(t, output, "rollback apply-example-90 -e production --allow-unsafe")
		assert.NotContains(t, output, "Do you want to apply this rollback?")
		assert.Equal(t, []string{"POST /api/rollback/plan", "GET /api/status"}, requests())
		assert.Empty(t, applyOptions())
	})

	t.Run("auto-approve with allow-unsafe sends consent", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		endpoint, requests, applyOptions := rollbackAPIServer(t, dropPlan)
		var runErr error
		output := stripAnsi(captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true, AllowUnsafe: true}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		}))
		require.NoError(t, runErr)
		assert.Contains(t, output, "Unsafe Changes (--allow-unsafe enabled)")
		assert.Contains(t, output, "Rollback started: apply-example-91")
		assert.Equal(t, lockAndApply, requests())
		submitted := applyOptions()
		require.Len(t, submitted, 1)
		assert.Equal(t, "true", submitted[0]["allow_unsafe"])
	})

	t.Run("safe rollback does not send allow-unsafe", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		endpoint, requests, applyOptions := rollbackAPIServer(t, indexPlan)
		var runErr error
		output := stripAnsi(captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		}))
		require.NoError(t, runErr)
		assert.NotContains(t, output, "Unsafe Changes")
		assert.Equal(t, lockAndApply, requests())
		submitted := applyOptions()
		require.Len(t, submitted, 1)
		assert.NotContains(t, submitted[0], "allow_unsafe")
	})
}

// A keyspace whose shards diverged carries the drop only one shard needs in
// the plan's shard rows, while the namespace-level changes keep the safe ALTER
// its sibling runs. The rollback's gate judges the shard rows too: without
// --allow-unsafe it is refused before any lock or apply request, naming the
// shard's dropped column, and the preview lists the shard's statement, so the
// operator who then re-runs with the flag consents to a change they were shown.
func TestRollbackShardOnlyUnsafeChangeRequiresAllowUnsafe(t *testing.T) {
	t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
	safeAlter := "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`);"
	shardDrop := "ALTER TABLE `orders` DROP COLUMN `legacy`;"
	plan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "vitess", Environment: "production",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: safeAlter}}}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "shop", Shard: "-80", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: safeAlter}}},
			{Namespace: "shop", Shard: "80-", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: shardDrop, IsUnsafe: true, UnsafeReason: `Column "legacy" is dropped`}}},
		}}
	endpoint, requests, applyOptions := rollbackAPIServer(t, plan)

	var runErr error
	output := stripAnsi(captureStdout(func() {
		cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true}
		runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
	}))

	require.ErrorIs(t, runErr, ErrSilent)
	assert.Contains(t, output, "Apply blocked: 1 unsafe change(s) detected")
	assert.Contains(t, output, `orders: Column "legacy" is dropped`)
	assert.Contains(t, output, "DROP COLUMN `legacy`")
	assert.Contains(t, output, "rollback apply-example-90 -e production --allow-unsafe")
	assert.Equal(t, []string{"POST /api/rollback/plan", "GET /api/status"}, requests())
	assert.Empty(t, applyOptions())
}

// blockedRollbackDDL and blockedRollbackReason are a statement Spirit refuses
// and the reason the engine composes for it when direct execution is on but
// the table's size could not be read.
const (
	blockedRollbackDDL    = "ALTER TABLE `orders` DROP PRIMARY KEY;"
	blockedRollbackReason = "dropping primary key is not supported. Direct execution is on, but SchemaBot could not read the table's size. Plan again."
)

// A rollback whose plan carries a blocked execution verdict is refused below
// the plan that shows the refused statement, before the prompt, any lock, or
// the apply, whatever the consent flags. The refusal points at the list above
// it, which names the table and the engine's reason and ends on running the
// rollback again.
func TestRollbackCmd_BlockedPlanRefusesBeforeLock(t *testing.T) {
	t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
	plan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "mysql", Environment: "production",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{
			TableName: "orders", ChangeType: "alter", DDL: blockedRollbackDDL,
			ExecutionMode: engine.ExecutionModeBlocked, ModeReason: blockedRollbackReason,
		}}}}}
	endpoint, requests, applyOptions := rollbackAPIServer(t, plan)
	var runErr error
	output := stripAnsi(captureStdout(func() {
		cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true, AllowUnsafe: true}
		runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
	}))
	assert.EqualError(t, runErr, "nothing was rolled back, because the engine refuses to execute 1 change (listed above). Make the fix its reason names, then run the rollback again.")
	assert.Contains(t, output, "- orders: "+blockedRollbackReason)
	assert.Contains(t, output, "DROP PRIMARY KEY")
	assert.Contains(t, output, presentation.RollbackBlockedChangesRemedy, "the list ends on running the rollback again")
	assert.Contains(t, output, "Cannot roll back: 1 change the engine refuses to execute")
	assert.NotContains(t, output, "Cannot apply", "a rollback's refusal names the rollback")
	assert.NotContains(t, output, "Do you want to apply this rollback?")
	assert.Equal(t, []string{"POST /api/rollback/plan", "GET /api/status"}, requests())
	assert.Empty(t, applyOptions())
}

// A rollback with -o json and --no-watch ends its stdout with the submitted
// apply as one JSON object, as apply does, so a script reads the new apply ID
// without parsing text. An unsafe rollback under -o json is refused before
// it prints the plan, with an error that names each unsafe change and the
// command that allows it, so its stdout holds only the JSON error.
func TestRollbackJSONOutput(t *testing.T) {
	indexPlan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "mysql", Environment: "production",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`);"}}}}}
	dropPlan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "mysql", Environment: "production",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "refunds", ChangeType: "drop", DDL: "DROP TABLE `refunds`;"}}}}}

	t.Run("submission ends stdout with the new apply", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		endpoint, requests, _ := rollbackAPIServer(t, indexPlan)
		var runErr error
		output := captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true, Output: OutputFormatJSON}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		})
		require.NoError(t, runErr)
		lines := strings.Split(strings.TrimSpace(output), "\n")
		var submitted map[string]string
		require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &submitted), output)
		assert.Equal(t, map[string]string{"apply_id": "apply-example-91", "database": "shop", "environment": "production"}, submitted)
		assert.NotContains(t, output, "Rollback started")
		assert.Equal(t, []string{"POST /api/rollback/plan", "GET /api/status", "GET /api/locks/shop/mysql", "POST /api/locks/acquire", "POST /api/apply"}, requests())
	})

	t.Run("a plan with errors is refused in the error", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		erroredPlan := indexPlan
		erroredPlan.Errors = []string{"orders: column `status` no longer exists", "refunds: table is missing"}
		endpoint, requests, applyOptions := rollbackAPIServer(t, erroredPlan)
		var runErr error
		output := captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true, Output: OutputFormatJSON}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		})
		require.EqualError(t, runErr, "rollback plan has errors: orders: column `status` no longer exists; refunds: table is missing")
		assert.NotContains(t, output, "Errors:")
		assert.Equal(t, []string{"POST /api/rollback/plan", "GET /api/status"}, requests())
		assert.Empty(t, applyOptions())
	})

	t.Run("an unsafe rollback is refused in the error", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		endpoint, requests, applyOptions := rollbackAPIServer(t, dropPlan)
		var runErr error
		output := stripAnsi(captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true, Output: OutputFormatJSON}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		}))
		blocked, ok := errors.AsType[*UnsafeChangesBlockedError](runErr)
		require.True(t, ok, "the refusal carries the API's code for JSON output: %v", runErr)
		assert.Equal(t, apitypes.ErrCodeUnsafeOptInRequired, blocked.ErrorCode())
		assert.NotErrorIs(t, runErr, ErrSilent)
		assert.Contains(t, runErr.Error(), "1 unsafe change(s)")
		assert.Contains(t, runErr.Error(), "refunds: DROP TABLE removes all data")
		assert.Contains(t, runErr.Error(), "rollback apply-example-90 -e production --allow-unsafe")
		assert.Empty(t, strings.TrimSpace(output), "a refused rollback prints no plan before its JSON error")
		assert.Equal(t, []string{"POST /api/rollback/plan", "GET /api/status"}, requests())
		assert.Empty(t, applyOptions())
	})

	t.Run("a blocked rollback is refused in the error", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		blockedPlan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "mysql", Environment: "production",
			Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{
				TableName: "orders", ChangeType: "alter", DDL: blockedRollbackDDL,
				ExecutionMode: engine.ExecutionModeBlocked, ModeReason: blockedRollbackReason,
			}}}}}
		endpoint, requests, applyOptions := rollbackAPIServer(t, blockedPlan)
		var runErr error
		output := stripAnsi(captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true, AllowUnsafe: true, Output: OutputFormatJSON}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		}))
		require.Error(t, runErr)
		assert.NotErrorIs(t, runErr, ErrSilent)
		assert.Equal(t, "nothing was rolled back, because the engine refuses to execute 1 change. The refused change and its reason:\n- orders: dropping primary key is not supported. Direct execution is on, but SchemaBot could not read the table's size. Plan again.\nMake the fix its reason names, then run the rollback again.", runErr.Error(),
			"the error lists each refused table itself, since no plan is printed above it")
		assert.Empty(t, strings.TrimSpace(output), "a refused rollback prints no plan before its JSON error")
		assert.Equal(t, []string{"POST /api/rollback/plan", "GET /api/status"}, requests())
		assert.Empty(t, applyOptions())
	})
}

// A watched rollback with -o log or -o json follows the apply in that format,
// as apply does, and exits by the same rule: success only when the apply
// completed. A failed rollback leaves the schema change off the target, so the
// command fails.
func TestRollbackWatchesInLogAndJSONFormats(t *testing.T) {
	plan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "mysql", Environment: "production",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`);"}}}}}
	watch := []string{"POST /api/rollback/plan", "GET /api/status", "GET /api/locks/shop/mysql", "POST /api/locks/acquire", "POST /api/apply", "GET /api/progress/apply/apply-example-91"}

	run := func(t *testing.T, endState string, format OutputFormat) (string, []string, error) {
		t.Helper()
		t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
		endpoint, requests, _ := rollbackAPIServerEnding(t, plan, endState)
		var runErr error
		output := stripAnsi(captureStdout(func() {
			cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true, Watch: true, Output: format, LogHeartbeat: time.Second}
			runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
		}))
		return output, requests(), runErr
	}

	t.Run("log format completes", func(t *testing.T) {
		output, requests, runErr := run(t, state.Apply.Completed, OutputFormatLog)
		require.NoError(t, runErr, output)
		assert.Contains(t, output, "Apply completed")
		assert.Equal(t, watch, requests)
	})

	t.Run("log format fails when the rollback fails", func(t *testing.T) {
		output, requests, runErr := run(t, state.Apply.Failed, OutputFormatLog)
		require.Error(t, runErr, output)
		assert.Contains(t, output, "Apply failed")
		assert.Equal(t, watch, requests)
	})

	t.Run("json format streams the apply's state", func(t *testing.T) {
		output, requests, runErr := run(t, state.Apply.Completed, OutputFormatJSON)
		require.NoError(t, runErr, output)
		lines := strings.Split(strings.TrimSpace(output), "\n")
		var last map[string]any
		require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &last), output)
		assert.Equal(t, state.Apply.Completed, last["state"])
		assert.Equal(t, watch, requests)
	})

	t.Run("json format fails when the rollback fails", func(t *testing.T) {
		output, _, runErr := run(t, state.Apply.Failed, OutputFormatJSON)
		require.Error(t, runErr, output)
	})
}

// A watched rollback in the interactive format, including one built without
// its format flag's default, opens the interactive watcher and defers a
// PlanetScale deploy so the operator can review the deploy request first, as
// apply does.
func TestRollbackInteractiveWatchDefersThePlanetScaleDeploy(t *testing.T) {
	plan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "mysql", Environment: "production", Engine: "planetscale",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`);"}}}}}
	for name, format := range map[string]OutputFormat{"interactive": OutputFormatInteractive, "no format set": ""} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
			watches := stubControlWatch(t)
			endpoint, _, applyOptions := rollbackAPIServer(t, plan)
			var runErr error
			output := captureStdout(func() {
				cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true, Watch: true, Output: format}
				runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
			})
			require.NoError(t, runErr, output)
			submitted := applyOptions()
			require.Len(t, submitted, 1)
			assert.Equal(t, "true", submitted[0]["defer_deploy"])
			require.Len(t, *watches, 1, "the interactive watcher opens on the rollback")
			assert.Equal(t, "apply-example-91", (*watches)[0].applyID)
		})
	}
}

// An interactive watch defers a PlanetScale deploy so the operator can review
// the deploy request first. A rollback watched with -o log or -o json has no
// one to review it, so it deploys on its own, as apply does in those formats,
// and an explicit --defer-cutover is still sent.
func TestRollbackNonInteractiveWatchDoesNotDeferThePlanetScaleDeploy(t *testing.T) {
	plan := apitypes.PlanResponse{PlanID: "plan-example-rollback", Database: "shop", DatabaseType: "mysql", Environment: "production", Engine: "planetscale",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`);"}}}}}
	for _, format := range []OutputFormat{OutputFormatLog, OutputFormatJSON} {
		t.Run(string(format), func(t *testing.T) {
			t.Setenv("SCHEMABOT_TOKEN", "fictional-rollback-test")
			endpoint, _, applyOptions := rollbackAPIServerEnding(t, plan, state.Apply.Completed)
			var runErr error
			output := captureStdout(func() {
				cmd := RollbackCmd{ApplyID: "apply-example-90", Environment: "production", AutoApprove: true, Watch: true, DeferCutover: true, Output: format, LogHeartbeat: time.Second}
				runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
			})
			require.NoError(t, runErr, output)
			submitted := applyOptions()
			require.Len(t, submitted, 1)
			assert.NotContains(t, submitted[0], "defer_deploy")
			assert.Equal(t, "true", submitted[0]["defer_cutover"])
		})
	}
}
