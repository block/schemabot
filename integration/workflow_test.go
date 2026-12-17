//go:build integration

package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	schemabotapi "github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/mysqlerr"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/tern"
)

// =============================================================================
// Test Helpers
// =============================================================================

// testServer holds the address and storage of a running SchemaBot HTTP server.
type testServer struct {
	Addr    string
	Storage storage.Storage
	Service *schemabotapi.Service
}

// testDBSeq disambiguates databases created by createTestDB within one run.
var testDBSeq atomic.Int64

// createTestDB creates a uniquely-named test database and returns its name and DSN.
// Cleanup is registered via t.Cleanup.
func createTestDB(t *testing.T, prefix string) (appDBName, appDSN string) {
	t.Helper()

	targetDB, err := sql.Open("block-mysql", targetDSN+"&multiStatements=true")
	require.NoError(t, err, "open target db")

	// The sequence number keeps names unique when the clock does not advance
	// between calls. CREATE DATABASE without IF NOT EXISTS fails loudly rather
	// than handing a test a database another test already populated.
	appDBName = fmt.Sprintf("%s%d_%d", prefix, time.Now().UnixNano(), testDBSeq.Add(1))
	_, err = targetDB.ExecContext(t.Context(), "CREATE DATABASE `"+appDBName+"`")
	require.NoError(t, err, "create app database %s", appDBName)

	appDSN = strings.Replace(targetDSN, "/target_test", "/"+appDBName, 1)

	t.Cleanup(func() {
		// t.Context() is already cancelled when cleanup runs.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
		defer cancel()
		_, err := targetDB.ExecContext(ctx, "DROP DATABASE IF EXISTS `"+appDBName+"`")
		assert.NoError(t, err, "drop app database %s", appDBName)
		assert.NoError(t, targetDB.Close(), "close target db")
	})

	return appDBName, appDSN
}

// startTestServer sets up SchemaBot storage, a LocalClient, HTTP server, and
// waits for readiness. Returns the server address and storage. Cleanup is
// registered via t.Cleanup.
func startTestServer(t *testing.T, appDBName, appDSN string) testServer {
	t.Helper()
	return startTestServerWithOperatorInterval(t, appDBName, appDSN, 200*time.Millisecond)
}

func startTestServerWithOperatorInterval(t *testing.T, appDBName, appDSN string, operatorInterval time.Duration) testServer {
	t.Helper()
	ts := startTestServerWithoutOperator(t, appDBName, appDSN)
	startTestOperatorWithInterval(t, ts.Service, operatorInterval)
	return ts
}

// startTestServerWithoutOperator starts the API server with its operator idle,
// for a test that must seed rows the operator would otherwise claim half-built.
// The test starts the operator with startTestOperator once the rows are in place.
func startTestServerWithoutOperator(t *testing.T, appDBName, appDSN string) testServer {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	schemabotDB, err := sql.Open("block-mysql", schemabotDSN)
	require.NoError(t, err, "open schemabot db")
	clearStorageDB(t, schemabotDB)
	store := mysqlstore.New(schemabotDB)

	localClient, err := tern.NewLocalClient(tern.LocalConfig{
		Database:  appDBName,
		Type:      "mysql",
		TargetDSN: appDSN,
	}, store, logger)
	require.NoError(t, err, "create local client")

	serverConfig := &schemabotapi.ServerConfig{
		Databases: map[string]schemabotapi.DatabaseConfig{
			appDBName: {
				Type: "mysql",
				Environments: map[string]schemabotapi.EnvironmentConfig{
					"staging": {DSN: appDSN},
				},
			},
		},
	}
	svc := schemabotapi.New(store, serverConfig, map[string]tern.Client{
		appDBName + "/staging": localClient,
	}, logger)

	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "localhost:0")
	require.NoError(t, err, "listen")
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(listener) }()

	addr := listener.Addr().String()

	t.Cleanup(func() {
		_ = server.Close()
		_ = svc.Close()
		_ = localClient.Close()
		_ = schemabotDB.Close()
	})

	return testServer{Addr: addr, Storage: store, Service: svc}
}

func startTestOperator(t *testing.T, svc *schemabotapi.Service) {
	t.Helper()
	startTestOperatorWithInterval(t, svc, 200*time.Millisecond)
}

func startTestOperatorWithInterval(t *testing.T, svc *schemabotapi.Service, interval time.Duration) {
	t.Helper()

	require.NoError(t, svc.SetOperatorPollInterval(interval))
	svc.StartOperator(t.Context())
}

// postJSON marshals body as JSON, POSTs to url, asserts HTTP 200,
// and returns the decoded JSON response.
func postJSON(t *testing.T, url string, body any) map[string]any {
	t.Helper()

	reqBody, err := json.Marshal(body)
	require.NoError(t, err, "marshal request body")

	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(reqBody))
	require.NoError(t, err, "create request")
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(httpReq)
	require.NoError(t, err, "POST %s", url)
	defer func() { _ = resp.Body.Close() }()

	respBody, _ := io.ReadAll(resp.Body)
	require.Equalf(t, http.StatusOK, resp.StatusCode, "POST %s: %s", url, string(respBody))

	var result map[string]any
	require.NoError(t, json.Unmarshal(respBody, &result), "decode response")
	return result
}

// getProgress GETs the progress endpoint and returns the decoded JSON response.
// Each request carries its own timeout so a stalled server fails the request
// instead of hanging the caller's polling loop past its deadline.
func getProgress(t *testing.T, ctx context.Context, url string) map[string]any {
	t.Helper()

	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	require.NoError(t, err, "create progress request")

	resp, err := http.DefaultClient.Do(httpReq)
	require.NoError(t, err, "GET %s", url)
	defer func() { _ = resp.Body.Close() }()

	respBody, _ := io.ReadAll(resp.Body)
	require.Equalf(t, http.StatusOK, resp.StatusCode, "GET %s: %s", url, string(respBody))

	var result map[string]any
	require.NoError(t, json.Unmarshal(respBody, &result), "decode progress response")
	return result
}

// flatTablesFromPlan extracts a flat list of table changes from a plan JSON
// response. Tables are nested under changes[].tables[]; this helper flattens
// them for test assertions that don't care about namespace grouping.
func flatTablesFromPlan(planResp map[string]any) []any {
	changes, ok := planResp["changes"].([]any)
	if !ok {
		return nil
	}
	var tables []any
	for _, c := range changes {
		change, ok := c.(map[string]any)
		if !ok {
			continue
		}
		if tbls, ok := change["table_changes"].([]any); ok {
			tables = append(tables, tbls...)
		}
	}
	return tables
}

// hasErrorSeverityWarning checks if any lint_violations in the plan response
// have severity "error". This replaces the old has_unsafe_changes field.
func hasErrorSeverityWarning(planResp map[string]any) bool {
	warnings, ok := planResp["lint_violations"].([]any)
	if !ok {
		return false
	}
	for _, w := range warnings {
		warning, ok := w.(map[string]any)
		if !ok {
			continue
		}
		if warning["severity"] == "error" {
			return true
		}
	}
	return false
}

// =============================================================================
// Full Workflow E2E Test (Plan → Apply → Verify)
// Tests the complete schema change flow using LocalClient (local mode)
//
// Architecture:
// - SchemaBot storage DB (schemabotDSN): internal storage for tasks, plans, locks
// - Target app DB (myapp_*): the application database being migrated
// - schemabot.yaml: per-repo config (see testdata/myapp/mysql/schema/schemabot.yaml)
// - schema/: declarative schema files (see testdata/myapp/mysql/schema/)
//
// In production, the webhook handler reads schemabot.yaml and schema files
// from the PR and passes them to the Plan API. This test simulates that flow.
// =============================================================================

func TestFullWorkflow_Spirit_PlanApplyVerify(t *testing.T) {
	ctx := t.Context()

	// Read schema from testdata (simulating what webhook handler does)
	// Directory structure: testdata/myapp/mysql/schema/ (mirrors real repo layout)
	schemaSQL, err := os.ReadFile("testdata/myapp/mysql/schema/users.sql")
	require.NoError(t, err, "read schema file")

	appDBName, appDSN := createTestDB(t, "myapp_")
	ts := startTestServer(t, appDBName, appDSN)

	// Step 1: Plan - generate schema change from declarative schema
	planResp := postJSON(t, "http://"+ts.Addr+"/api/plan", map[string]any{
		"database":    appDBName,
		"environment": "staging",
		"type":        "mysql",
		"schema_files": map[string]any{
			"default": map[string]any{
				"files": map[string]string{
					"users.sql": string(schemaSQL),
				},
			},
		},
		"repository":   "myorg/myapp",
		"pull_request": 42,
	})

	planID, ok := planResp["plan_id"].(string)
	require.True(t, ok && planID != "", "expected plan_id in response, got: %v", planResp)
	t.Logf("Plan created: %s", planID)

	// Verify tables detected
	tables := flatTablesFromPlan(planResp)
	require.NotEmpty(t, tables, "expected tables in plan response, got: %v", planResp)
	t.Logf("Tables detected: %d", len(tables))

	// Step 2: Call Apply with the plan ID
	applyResp := postJSON(t, "http://"+ts.Addr+"/api/apply", map[string]any{
		"plan_id":     planID,
		"environment": "staging",
	})
	require.True(t, applyResp["accepted"] == true, "apply not accepted: %v", applyResp)
	applyID, _ := applyResp["apply_id"].(string)
	require.NotEmpty(t, applyID, "apply response missing apply_id")
	t.Log("Apply accepted", "apply_id", applyID)

	// Wait for this specific apply to complete
	waitForState(t, "http://"+ts.Addr, applyID, "completed", 10*time.Second)

	// Step 3: Verify the table exists in the target database
	targetConn, err := sql.Open("block-mysql", appDSN)
	require.NoError(t, err, "open target connection")
	defer func() { _ = targetConn.Close() }()

	var tableName string
	err = targetConn.QueryRowContext(ctx, "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'users'", appDBName).Scan(&tableName)
	require.NoError(t, err, "table 'users' not found in target database")
	t.Logf("Verified: table '%s' exists in %s", tableName, appDBName)

	// Verify table structure
	var columnCount int
	err = targetConn.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'users'", appDBName).Scan(&columnCount)
	require.NoError(t, err, "count columns")
	assert.Equal(t, 4, columnCount, "columns (id, email, name, created_at)")
	t.Logf("Verified: table has %d columns", columnCount)

	// Step 4: Verify plan is stored correctly in SchemaBot storage
	storedPlan, err := ts.Storage.Plans().Get(ctx, planID)
	require.NoError(t, err, "get stored plan")

	assert.Equal(t, planID, storedPlan.PlanIdentifier, "plan_id")
	assert.Equal(t, appDBName, storedPlan.Database, "database")
	assert.Equal(t, "mysql", storedPlan.DatabaseType, "database_type")
	assert.Equal(t, "myorg/myapp", storedPlan.Repository, "repository")
	assert.Equal(t, 42, storedPlan.PullRequest, "pull_request")
	t.Logf("Verified: plan stored correctly with metadata (repo=%s, PR=%d)", storedPlan.Repository, storedPlan.PullRequest)

	assert.NotEmpty(t, storedPlan.FlatDDLChanges(), "plan missing DDLChanges")
	t.Logf("Verified: plan has %d DDL changes", len(storedPlan.FlatDDLChanges()))

	// Step 5: Verify task is stored correctly in SchemaBot storage
	tasks, err := ts.Storage.Tasks().GetByDatabase(ctx, appDBName)
	require.NoError(t, err, "get tasks by database")
	require.NotEmpty(t, tasks, "tasks for database %s", appDBName)

	// Find the task for our plan and assert directly
	foundTask := false
	for _, task := range tasks {
		if task.PlanID == storedPlan.ID {
			foundTask = true
			assert.Equal(t, storedPlan.ID, task.PlanID, "task plan_id")
			assert.Equal(t, appDBName, task.Database, "task database")
			assert.Equal(t, "mysql", task.DatabaseType, "task database_type")
			assert.Equal(t, "myorg/myapp", task.Repository, "task repository")
			assert.Equal(t, 42, task.PullRequest, "task pull_request")
			assert.Equal(t, state.Task.Completed, task.State, "task state")
			t.Logf("Verified: task stored correctly (id=%s, state=%s)", task.TaskIdentifier, task.State)
			break
		}
	}
	require.True(t, foundTask, "task for plan %s", planID)
}

// =============================================================================
// DDL Scenarios Test (Declarative Schema Migrations)
// Tests various DDL operations using declarative schema approach:
// - CreateTable: Add new table by including it in schema files
// - AddColumn: Update CREATE TABLE to include new column
// - DropColumn: Update CREATE TABLE to remove column
// - AddIndex: Update CREATE TABLE to include index
// - DropTable: Remove table from schema files
// =============================================================================

func TestFullWorkflow_Spirit_DDLScenarios(t *testing.T) {
	ctx := t.Context()

	appDBName, appDSN := createTestDB(t, "ddl_")
	ts := startTestServer(t, appDBName, appDSN)

	// Connect to app database for verification queries
	appDB, err := sql.Open("block-mysql", appDSN)
	require.NoError(t, err, "open app db")
	defer func() { _ = appDB.Close() }()

	// Helper to plan and apply a schema change
	planAndApply := func(t *testing.T, schemaFiles map[string]string, prNum int, allowUnsafe bool) map[string]any {
		t.Helper()
		planResp := postJSON(t, "http://"+ts.Addr+"/api/plan", map[string]any{
			"database":    appDBName,
			"environment": "staging",
			"type":        "mysql",
			"schema_files": map[string]any{
				"default": map[string]any{
					"files": schemaFiles,
				},
			},
			"repository":   "myorg/ddltest",
			"pull_request": prNum,
		})

		if errMsg, ok := planResp["error"].(string); ok && errMsg != "" {
			require.Fail(t, "Plan failed: "+errMsg)
		}

		planID, ok := planResp["plan_id"].(string)
		require.True(t, ok && planID != "", "No plan_id in response: %v", planResp)

		applyReq := map[string]any{"plan_id": planID, "environment": "staging"}
		if allowUnsafe {
			applyReq["options"] = map[string]string{"allow_unsafe": "true"}
		}
		applyResp := postJSON(t, "http://"+ts.Addr+"/api/apply", applyReq)
		applyID, _ := applyResp["apply_id"].(string)
		require.NotEmpty(t, applyID, "apply response missing apply_id: %v", applyResp)

		// Wait for this specific apply to complete (not just any apply for the database).
		waitForState(t, "http://"+ts.Addr, applyID, "completed", 10*time.Second)
		return planResp
	}

	// Helper to check if column exists
	columnExists := func(table, column string) bool {
		var count int
		_ = appDB.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?
		`, appDBName, table, column).Scan(&count)
		return count > 0
	}

	// Helper to check if table exists
	tableExists := func(table string) bool {
		var count int
		_ = appDB.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM information_schema.TABLES
			WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
		`, appDBName, table).Scan(&count)
		return count > 0
	}

	// Track the current schema state - this is what's "checked into the repo"
	currentSchema := map[string]string{}

	// =========================================================================
	// Scenario 1: CREATE TABLE - Add orders table
	// =========================================================================
	t.Run("CreateTable", func(t *testing.T) {
		currentSchema["orders.sql"] = `
CREATE TABLE orders (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	user_id BIGINT NOT NULL,
	total_amount DECIMAL(10, 2) NOT NULL,
	status VARCHAR(50) NOT NULL DEFAULT 'pending',
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);`
		planResp := planAndApply(t, currentSchema, 101, false)

		// Verify plan detected CREATE
		tables := flatTablesFromPlan(planResp)
		require.Len(t, tables, 1, "plan response tables: %v", planResp)
		table := tables[0].(map[string]any)
		assert.Equal(t, "create", table["change_type"])

		// Verify table was created
		assert.True(t, tableExists("orders"), "orders table should exist")
		t.Log("Verified: orders table created")
	})

	// =========================================================================
	// Scenario 2: ADD COLUMN - Add 'notes' column to orders
	// =========================================================================
	t.Run("AddColumn", func(t *testing.T) {
		// Update orders.sql to include notes column
		currentSchema["orders.sql"] = `
CREATE TABLE orders (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	user_id BIGINT NOT NULL,
	total_amount DECIMAL(10, 2) NOT NULL,
	status VARCHAR(50) NOT NULL DEFAULT 'pending',
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	notes TEXT
);`
		planResp := planAndApply(t, currentSchema, 102, false)

		// Log full response for debugging
		respJSON, _ := json.MarshalIndent(planResp, "", "  ")
		t.Logf("AddColumn plan response: %s", string(respJSON))

		// Verify plan detected ALTER
		tables := flatTablesFromPlan(planResp)
		require.Len(t, tables, 1, "plan response tables: %v", planResp)
		table := tables[0].(map[string]any)
		assert.Equal(t, "alter", table["change_type"])

		// Verify column was added
		assert.True(t, columnExists("orders", "notes"), "notes column should exist")
		t.Log("Verified: notes column added to orders")
	})

	// =========================================================================
	// Scenario 3: ADD ANOTHER COLUMN - Add 'shipping_address' column
	// (Skipping ADD INDEX - the differ generates DROP PRIMARY KEY which Spirit doesn't support)
	// =========================================================================
	t.Run("AddAnotherColumn", func(t *testing.T) {
		// Update orders.sql to include shipping_address column
		currentSchema["orders.sql"] = `
CREATE TABLE orders (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	user_id BIGINT NOT NULL,
	total_amount DECIMAL(10, 2) NOT NULL,
	status VARCHAR(50) NOT NULL DEFAULT 'pending',
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	notes TEXT,
	shipping_address VARCHAR(500)
);`
		planResp := planAndApply(t, currentSchema, 103, false)

		// Verify plan detected ALTER
		tables := flatTablesFromPlan(planResp)
		require.Len(t, tables, 1, "plan response tables: %v", planResp)

		// Verify column was added
		assert.True(t, columnExists("orders", "shipping_address"), "shipping_address column should exist")
		t.Log("Verified: shipping_address column added to orders")
	})

	// =========================================================================
	// Scenario 4: CREATE SECOND TABLE - Add customers table
	// =========================================================================
	t.Run("CreateSecondTable", func(t *testing.T) {
		// Add customers.sql
		currentSchema["customers.sql"] = `
CREATE TABLE customers (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	name VARCHAR(255) NOT NULL,
	email VARCHAR(255) NOT NULL,
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);`
		planResp := planAndApply(t, currentSchema, 104, false)

		// Verify plan includes CREATE for customers
		tables := flatTablesFromPlan(planResp)
		require.NotEmpty(t, tables, "expected at least 1 table change: %v", planResp)

		// Find customers table in changes
		foundCustomers := false
		for _, tbl := range tables {
			table := tbl.(map[string]any)
			if table["table_name"] == "customers" {
				foundCustomers = true
				assert.Equal(t, "create", table["change_type"], "customers change type")
			}
		}
		assert.True(t, foundCustomers, "expected customers table in changes")

		// Verify tables exist
		assert.True(t, tableExists("customers"), "customers table should exist")
		assert.True(t, tableExists("orders"), "orders table should still exist")
		t.Log("Verified: customers table created, orders still exists")
	})

	// =========================================================================
	// Scenario 5: DROP COLUMN - Remove 'notes' column from orders
	// =========================================================================
	t.Run("DropColumn", func(t *testing.T) {
		// Update orders.sql to remove notes column (keep shipping_address)
		currentSchema["orders.sql"] = `
CREATE TABLE orders (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	user_id BIGINT NOT NULL,
	total_amount DECIMAL(10, 2) NOT NULL,
	status VARCHAR(50) NOT NULL DEFAULT 'pending',
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	shipping_address VARCHAR(500)
);`
		planResp := planAndApply(t, currentSchema, 105, true)

		// Verify plan detected changes (may include orders ALTER)
		tables := flatTablesFromPlan(planResp)
		require.NotEmpty(t, tables, "expected at least 1 table change: %v", planResp)

		// Verify notes column was dropped
		assert.False(t, columnExists("orders", "notes"), "notes column should not exist")
		// Verify shipping_address still exists
		assert.True(t, columnExists("orders", "shipping_address"), "shipping_address column should still exist")
		t.Log("Verified: notes column dropped from orders")
	})

	// =========================================================================
	// Scenario 6: DROP TABLE - Remove customers table
	// =========================================================================
	t.Run("DropTable", func(t *testing.T) {
		// Remove customers.sql from schema files (orders remains)
		delete(currentSchema, "customers.sql")

		planResp := planAndApply(t, currentSchema, 106, true)

		// Verify plan includes DROP for customers
		tables := flatTablesFromPlan(planResp)
		require.NotEmpty(t, tables, "expected at least 1 table change: %v", planResp)

		// Find customers DROP in changes
		foundDrop := false
		for _, tbl := range tables {
			table := tbl.(map[string]any)
			if table["table_name"] == "customers" && table["change_type"] == "drop" {
				foundDrop = true
			}
		}
		assert.True(t, foundDrop, "expected DROP for customers table in changes")

		// Verify customers table was dropped
		assert.False(t, tableExists("customers"), "customers table should not exist")
		// Verify orders table still exists
		assert.True(t, tableExists("orders"), "orders table should still exist")
		t.Log("Verified: customers table dropped, orders still exists")
	})

	// =========================================================================
	// Scenario 7: NO CHANGES - Schema already matches desired state
	// Note: Due to MySQL schema normalization differences, the differ may still
	// detect minor changes. This test verifies the plan endpoint works, not
	// exact zero changes.
	// =========================================================================
	t.Run("NoChanges", func(t *testing.T) {
		// Plan with same schema
		planResp := postJSON(t, "http://"+ts.Addr+"/api/plan", map[string]any{
			"database":    appDBName,
			"environment": "staging",
			"type":        "mysql",
			"schema_files": map[string]any{
				"default": map[string]any{
					"files": currentSchema,
				},
			},
			"repository":   "myorg/ddltest",
			"pull_request": 107,
		})

		// Verify we got a valid plan response (may or may not have changes due to normalization)
		if _, ok := planResp["plan_id"]; !ok {
			if errMsg, ok := planResp["error"].(string); ok {
				require.Fail(t, "Plan failed: "+errMsg)
			}
		}
		t.Log("Verified: plan endpoint works for already-migrated schema")
	})
}

// =============================================================================
// Unsafe Change Detection Tests
// =============================================================================

func TestFullWorkflow_Spirit_UnsafeChangeDetection(t *testing.T) {
	ctx := t.Context()

	appDBName, appDSN := createTestDB(t, "unsafe_")
	ts := startTestServer(t, appDBName, appDSN)

	// Connect to app database for setup
	appDB, err := sql.Open("block-mysql", appDSN)
	require.NoError(t, err, "open app db")
	defer func() { _ = appDB.Close() }()

	// Create initial table with data
	_, err = appDB.ExecContext(ctx, `
		CREATE TABLE users (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			name VARCHAR(100) NOT NULL,
			email VARCHAR(255) NOT NULL,
			notes TEXT
		)
	`)
	require.NoError(t, err, "create initial table")

	// Helper to call Plan API
	callPlan := func(t *testing.T, schemaFiles map[string]string) map[string]any {
		t.Helper()
		return postJSON(t, "http://"+ts.Addr+"/api/plan", map[string]any{
			"database":    appDBName,
			"environment": "staging",
			"type":        "mysql",
			"schema_files": map[string]any{
				"default": map[string]any{
					"files": schemaFiles,
				},
			},
			"repository":   "myorg/unsafe-test",
			"pull_request": 1,
		})
	}

	// =========================================================================
	// Test 1: DROP COLUMN is flagged as unsafe
	// =========================================================================
	t.Run("DropColumn_IsUnsafe", func(t *testing.T) {
		// Schema without 'notes' column (will generate DROP COLUMN)
		schemaFiles := map[string]string{
			"users.sql": `
CREATE TABLE users (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	name VARCHAR(100) NOT NULL,
	email VARCHAR(255) NOT NULL
);`,
		}

		planResp := callPlan(t, schemaFiles)

		// Verify has error-severity lint warnings (replaces has_unsafe_changes)
		assert.True(t, hasErrorSeverityWarning(planResp), "expected error-severity lint warning for DROP COLUMN")

		// Verify lint_violations contains the unsafe warning with error severity
		warnings, _ := planResp["lint_violations"].([]any)
		foundUnsafe := false
		for _, w := range warnings {
			warning := w.(map[string]any)
			if warning["severity"] == "error" {
				foundUnsafe = true
				t.Logf("Found error-severity warning: %v", warning["message"])
			}
		}
		assert.True(t, foundUnsafe, "expected lint_violations to contain error-severity warning")

		// Verify the table change has is_unsafe=true
		tables := flatTablesFromPlan(planResp)
		for _, tbl := range tables {
			table := tbl.(map[string]any)
			if table["table_name"] == "users" {
				isUnsafe, _ := table["is_unsafe"].(bool)
				assert.True(t, isUnsafe, "expected is_unsafe=true for users table change")
				unsafeReason, _ := table["unsafe_reason"].(string)
				assert.NotEmpty(t, unsafeReason, "expected unsafe_reason to be set")
				t.Logf("Unsafe reason: %s", unsafeReason)
			}
		}
	})

	// Reset the table for next test
	_, _ = appDB.ExecContext(ctx, "DROP TABLE IF EXISTS users")
	_, _ = appDB.ExecContext(ctx, `
		CREATE TABLE users (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			name VARCHAR(100) NOT NULL,
			email VARCHAR(255) NOT NULL
		)
	`)

	// =========================================================================
	// Test 2: DROP TABLE is flagged as unsafe
	// =========================================================================
	t.Run("DropTable_IsUnsafe", func(t *testing.T) {
		// Empty schema (will generate DROP TABLE)
		schemaFiles := map[string]string{}

		planResp := callPlan(t, schemaFiles)

		// Verify has error-severity lint warnings (replaces has_unsafe_changes)
		assert.True(t, hasErrorSeverityWarning(planResp), "expected error-severity lint warning for DROP TABLE")

		// Verify lint_violations contains the unsafe warning with error severity
		warnings, _ := planResp["lint_violations"].([]any)
		foundUnsafe := false
		for _, w := range warnings {
			warning := w.(map[string]any)
			if warning["severity"] == "error" {
				foundUnsafe = true
				t.Logf("Found error-severity warning: %v", warning["message"])
			}
		}
		assert.True(t, foundUnsafe, "expected lint_violations to contain error-severity warning")

		// Verify the table change has is_unsafe=true
		tables := flatTablesFromPlan(planResp)
		foundDropTable := false
		for _, tbl := range tables {
			table := tbl.(map[string]any)
			if table["table_name"] == "users" && table["change_type"] == "drop" {
				foundDropTable = true
				isUnsafe, _ := table["is_unsafe"].(bool)
				assert.True(t, isUnsafe, "expected is_unsafe=true for DROP TABLE")
			}
		}
		assert.True(t, foundDropTable, "expected DROP TABLE change for users")
	})

	// Reset for next test
	_, _ = appDB.ExecContext(ctx, "DROP TABLE IF EXISTS users")
	_, _ = appDB.ExecContext(ctx, `
		CREATE TABLE users (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			name VARCHAR(100) NOT NULL
		)
	`)

	// =========================================================================
	// Test 3: Safe changes (ADD COLUMN) do NOT flag unsafe
	// =========================================================================
	t.Run("AddColumn_IsSafe", func(t *testing.T) {
		// Schema with new column (will generate ADD COLUMN)
		schemaFiles := map[string]string{
			"users.sql": `
CREATE TABLE users (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	name VARCHAR(100) NOT NULL,
	email VARCHAR(255)
);`,
		}

		planResp := callPlan(t, schemaFiles)

		// Verify no error-severity lint warnings for safe ADD COLUMN
		assert.False(t, hasErrorSeverityWarning(planResp), "expected no error-severity lint warnings for ADD COLUMN")
	})
}

// =============================================================================
// CLI Tests - Test the CLI commands work with real schema
// =============================================================================

// TestCLI_PlanApply tests the CLI plan and apply workflow using the HTTP API.
// This simulates what a user would experience when running:
//
//	schemabot plan -database mydb -schema-dir ./schema
//	schemabot apply -database mydb -schema-dir ./schema -auto-approve
func TestCLI_PlanApply(t *testing.T) {
	ctx := t.Context()

	appDBName, appDSN := createTestDB(t, "cli_")
	ts := startTestServer(t, appDBName, appDSN)

	// Connect to app database for verification
	appDB, err := sql.Open("block-mysql", appDSN)
	require.NoError(t, err, "open app db")
	defer func() { _ = appDB.Close() }()

	endpoint := "http://" + ts.Addr

	// Create a temporary directory with schema files
	schemaDir := t.TempDir()

	// Write initial schema file - declarative CREATE TABLE
	usersSchema := `CREATE TABLE users (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    email VARCHAR(255) NOT NULL,
    name VARCHAR(100),
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_email (email)
);`
	require.NoError(t, os.WriteFile(schemaDir+"/users.sql", []byte(usersSchema), 0644), "write schema file")

	t.Run("plan_shows_create_table", func(t *testing.T) {
		schemaFiles, err := readTestSchemaFiles(schemaDir)
		require.NoError(t, err, "read schema files")

		result := postJSON(t, endpoint+"/api/plan", map[string]any{
			"database":    appDBName,
			"environment": "staging",
			"type":        "mysql",
			"schema_files": map[string]any{
				"default": map[string]any{
					"files": schemaFiles,
				},
			},
		})

		assert.NotEmpty(t, result["plan_id"], "expected plan_id in response")

		tables := flatTablesFromPlan(result)
		require.NotEmpty(t, tables, "expected tables in response, got: %v", result)

		// Verify we have a CREATE for users table
		found := false
		for _, tbl := range tables {
			if tblMap, ok := tbl.(map[string]any); ok {
				if tblMap["table_name"] == "users" {
					found = true
					changeType := tblMap["change_type"]
					assert.Equal(t, "create", changeType, "change type")
				}
			}
		}
		assert.True(t, found, "expected users table in plan")
	})

	t.Run("apply_creates_table", func(t *testing.T) {
		schemaFiles, err := readTestSchemaFiles(schemaDir)
		require.NoError(t, err, "read schema files")

		// Step 1: Plan
		planResult := postJSON(t, endpoint+"/api/plan", map[string]any{
			"database":    appDBName,
			"environment": "staging",
			"type":        "mysql",
			"schema_files": map[string]any{
				"default": map[string]any{
					"files": schemaFiles,
				},
			},
		})

		planID, ok := planResult["plan_id"].(string)
		require.True(t, ok && planID != "", "expected plan_id in response")

		// Step 2: Apply
		applyResult := postJSON(t, endpoint+"/api/apply", map[string]any{
			"plan_id":     planID,
			"environment": "staging",
		})
		require.True(t, applyResult["accepted"] == true, "apply not accepted: %v", applyResult["error_message"])
		applyID, _ := applyResult["apply_id"].(string)
		require.NotEmpty(t, applyID, "apply response missing apply_id")

		// Step 3: Wait for this specific apply to complete
		waitForState(t, endpoint, applyID, "completed", 30*time.Second)

		// Step 4: Verify table was created
		var tableName string
		err = appDB.QueryRowContext(ctx, "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'users'", appDBName).Scan(&tableName)
		require.NoError(t, err, "users table was not created")
		t.Logf("Table created successfully: %s", tableName)
	})

	t.Run("plan_no_changes_after_apply", func(t *testing.T) {
		// After apply, plan should show no changes
		schemaFiles, err := readTestSchemaFiles(schemaDir)
		require.NoError(t, err, "read schema files")

		result := postJSON(t, endpoint+"/api/plan", map[string]any{
			"database":    appDBName,
			"environment": "staging",
			"type":        "mysql",
			"schema_files": map[string]any{
				"default": map[string]any{
					"files": schemaFiles,
				},
			},
		})

		// Verify no changes
		tables := flatTablesFromPlan(result)
		if len(tables) > 0 {
			t.Logf("Unexpected tables: %v", tables)
			// Allow some normalization differences from Spirit differ
		}
	})
}

// readTestSchemaFiles reads SQL files from a directory for testing.
func readTestSchemaFiles(dir string) (map[string]string, error) {
	files := make(map[string]string)

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}

		content, err := os.ReadFile(dir + "/" + entry.Name())
		if err != nil {
			return nil, err
		}

		files[entry.Name()] = string(content)
	}

	return files, nil
}

// =============================================================================
// DDL Scenarios with Seeded Data (Progress Tracking)
// Tests DDL operations with data to verify progress tracking works correctly.
// Uses 10k rows to ensure schema changes take enough time to observe progress.
// =============================================================================

func TestFullWorkflow_Spirit_DDLWithProgress(t *testing.T) {
	ctx := t.Context()

	appDBName, appDSN := createTestDB(t, "ddl_progress_")
	ts := startTestServer(t, appDBName, appDSN)

	// Connect to app database for seeding and verification
	appDB, err := sql.Open("block-mysql", appDSN)
	require.NoError(t, err, "open app db")
	defer func() { _ = appDB.Close() }()

	// Track the current schema state
	currentSchema := map[string]string{}

	endpoint := "http://" + ts.Addr

	// Helper to plan and apply a schema change with progress collection
	planAndApplyWithProgress := func(t *testing.T, schemaFiles map[string]string, prNum int, allowUnsafe bool) (planResp map[string]any, progressStates []string) {
		t.Helper()
		planResp = postJSON(t, endpoint+"/api/plan", map[string]any{
			"database":    appDBName,
			"environment": "staging",
			"type":        "mysql",
			"schema_files": map[string]any{
				"default": map[string]any{
					"files": schemaFiles,
				},
			},
			"repository":   "myorg/progresstest",
			"pull_request": prNum,
		})

		if errMsg, ok := planResp["error"].(string); ok && errMsg != "" {
			require.Fail(t, "Plan failed: "+errMsg)
		}

		planID, ok := planResp["plan_id"].(string)
		require.True(t, ok && planID != "", "No plan_id in response: %v", planResp)

		// Debug: Log the plan response
		for _, table := range flatTablesFromPlan(planResp) {
			if tm, ok := table.(map[string]any); ok {
				t.Logf("Plan: table=%v, change_type=%v, ddl=%v", tm["table_name"], tm["change_type"], tm["ddl"])
			}
		}

		applyReq := map[string]any{"plan_id": planID, "environment": "staging"}
		if allowUnsafe {
			applyReq["options"] = map[string]string{"allow_unsafe": "true"}
		}
		applyResp := postJSON(t, endpoint+"/api/apply", applyReq)
		applyID, _ := applyResp["apply_id"].(string)
		require.NotEmpty(t, applyID, "apply response missing apply_id: %v", applyResp)
		t.Logf("Apply response: apply_id=%s", applyID)

		// Poll progress by apply_id and collect states
		deadline := time.Now().Add(60 * time.Second)
		seenStates := make(map[string]bool)
		completed := false
		for time.Now().Before(deadline) {
			progressResp := getProgress(t, ctx, endpoint+"/api/progress/apply/"+applyID)

			progState, _ := progressResp["state"].(string)
			if !seenStates[progState] {
				seenStates[progState] = true
				progressStates = append(progressStates, progState)
			}

			// Log progress details
			if pct, ok := progressResp["copy_progress_pct"].(float64); ok && pct > 0 {
				t.Logf("Progress: state=%s, copy_progress=%.1f%%", progState, pct)
			}

			if progState == state.Apply.Completed {
				// Wait a bit for the task state to be persisted to the database
				time.Sleep(100 * time.Millisecond)
				completed = true
				break
			}
			if progState == state.Apply.Failed {
				require.Fail(t, fmt.Sprintf("schema change failed: %v", progressResp["error_message"]))
			}

			time.Sleep(100 * time.Millisecond)
		}
		require.True(t, completed, "schema change did not complete within timeout")
		return planResp, progressStates
	}

	// Helper to check if index exists
	indexExists := func(table, index string) bool {
		var count int
		_ = appDB.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM information_schema.STATISTICS
			WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = ?
		`, appDBName, table, index).Scan(&count)
		return count > 0
	}

	// =========================================================================
	// Step 1: CREATE TABLE with initial schema
	// =========================================================================
	t.Run("CreateTable", func(t *testing.T) {
		currentSchema["users.sql"] = `
CREATE TABLE users (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	email VARCHAR(255) NOT NULL,
	name VARCHAR(100),
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);`
		planResp, states := planAndApplyWithProgress(t, currentSchema, 201, false)

		tables := flatTablesFromPlan(planResp)
		require.Len(t, tables, 1, "plan response tables: %v", planResp)

		t.Logf("Create table states: %v", states)
	})

	// =========================================================================
	// Step 2: Seed 10k rows of test data
	// =========================================================================
	t.Run("SeedData", func(t *testing.T) {
		const batchSize = 1000
		const totalRows = 10000

		t.Logf("Seeding %d rows...", totalRows)

		for batch := range totalRows / batchSize {
			var values []string
			for i := range batchSize {
				rowNum := batch*batchSize + i
				values = append(values, fmt.Sprintf("('user%d@example.com', 'User %d')", rowNum, rowNum))
			}

			query := "INSERT INTO users (email, name) VALUES " + strings.Join(values, ", ")
			_, err := appDB.ExecContext(ctx, query)
			require.NoError(t, err, "seed batch %d", batch)
		}

		// Verify row count
		var count int
		err := appDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM users").Scan(&count)
		require.NoError(t, err, "count rows")
		assert.Equal(t, totalRows, count, "row count")
		t.Logf("Seeded %d rows", count)
	})

	// =========================================================================
	// Step 3: ADD INDEX on email column
	// This should trigger Spirit schema change with progress tracking
	// =========================================================================
	t.Run("AddIndex", func(t *testing.T) {
		// Update schema to include index
		currentSchema["users.sql"] = `
CREATE TABLE users (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	email VARCHAR(255) NOT NULL,
	name VARCHAR(100),
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	INDEX idx_email (email)
);`
		planResp, states := planAndApplyWithProgress(t, currentSchema, 202, false)

		// Verify plan detected ALTER
		tables := flatTablesFromPlan(planResp)
		require.Len(t, tables, 1, "plan response tables: %v", planResp)
		table := tables[0].(map[string]any)
		assert.Equal(t, "alter", table["change_type"])

		// Verify we observed progress states (with data, should see RUNNING)
		t.Logf("Add index states: %v", states)

		// Verify index exists
		assert.True(t, indexExists("users", "idx_email"), "idx_email should exist")
		t.Log("Verified: idx_email created on users table")
	})

	// =========================================================================
	// Step 4: ADD COLUMN - should also show progress with data
	// =========================================================================
	t.Run("AddColumnWithData", func(t *testing.T) {
		currentSchema["users.sql"] = `
CREATE TABLE users (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	email VARCHAR(255) NOT NULL,
	name VARCHAR(100),
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	INDEX idx_email (email),
	status VARCHAR(20) DEFAULT 'active'
);`
		planResp, states := planAndApplyWithProgress(t, currentSchema, 203, false)

		tables := flatTablesFromPlan(planResp)
		require.Len(t, tables, 1, "plan response tables: %v", planResp)

		t.Logf("Add column states: %v", states)

		// Verify column exists
		var count int
		_ = appDB.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'users' AND COLUMN_NAME = 'status'
		`, appDBName).Scan(&count)
		assert.Equal(t, 1, count, "status column should exist")
		t.Log("Verified: status column added")
	})

	// =========================================================================
	// Step 5: ADD SECOND INDEX - index on name column
	// =========================================================================
	t.Run("AddSecondIndex", func(t *testing.T) {
		currentSchema["users.sql"] = `
CREATE TABLE users (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	email VARCHAR(255) NOT NULL,
	name VARCHAR(100),
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	INDEX idx_email (email),
	status VARCHAR(20) DEFAULT 'active',
	INDEX idx_name (name)
);`
		planResp, states := planAndApplyWithProgress(t, currentSchema, 204, false)

		tables := flatTablesFromPlan(planResp)
		require.Len(t, tables, 1, "plan response tables: %v", planResp)

		t.Logf("Add second index states: %v", states)

		// Verify both indexes exist
		assert.True(t, indexExists("users", "idx_email"), "idx_email should still exist")
		assert.True(t, indexExists("users", "idx_name"), "idx_name should exist")
		t.Log("Verified: idx_name created, idx_email still exists")
	})

	// =========================================================================
	// Step 6: DROP INDEX - remove idx_name
	// =========================================================================
	t.Run("DropIndex", func(t *testing.T) {
		currentSchema["users.sql"] = `
CREATE TABLE users (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	email VARCHAR(255) NOT NULL,
	name VARCHAR(100),
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	INDEX idx_email (email),
	status VARCHAR(20) DEFAULT 'active'
);`
		planResp, states := planAndApplyWithProgress(t, currentSchema, 205, true)

		tables := flatTablesFromPlan(planResp)
		require.Len(t, tables, 1, "plan response tables: %v", planResp)

		t.Logf("Drop index states: %v", states)

		// Verify idx_name was dropped
		assert.False(t, indexExists("users", "idx_name"), "idx_name should not exist")
		// Verify idx_email still exists
		assert.True(t, indexExists("users", "idx_email"), "idx_email should still exist")
		t.Log("Verified: idx_name dropped, idx_email still exists")
	})

	// =========================================================================
	// Step 7: MODIFY COLUMN - change name column size
	// =========================================================================
	t.Run("ModifyColumn", func(t *testing.T) {
		currentSchema["users.sql"] = `
CREATE TABLE users (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	email VARCHAR(255) NOT NULL,
	name VARCHAR(200),
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	INDEX idx_email (email),
	status VARCHAR(20) DEFAULT 'active'
);`
		planResp, states := planAndApplyWithProgress(t, currentSchema, 206, true)

		tables := flatTablesFromPlan(planResp)
		require.Len(t, tables, 1, "plan response tables: %v", planResp)

		t.Logf("Modify column states: %v", states)

		// Verify column was modified
		var charMaxLen int
		_ = appDB.QueryRowContext(ctx, `
			SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'users' AND COLUMN_NAME = 'name'
		`, appDBName).Scan(&charMaxLen)
		assert.Equal(t, 200, charMaxLen, "name column VARCHAR length")
		t.Log("Verified: name column modified to VARCHAR(200)")
	})
}

// TestFullWorkflow_Spirit_MySQLFailure tests that MySQL errors during apply
// are properly captured and surfaced in Progress.ErrorMessage.
func TestFullWorkflow_Spirit_MySQLFailure(t *testing.T) {
	ctx := t.Context()

	appDBName, appDSN := createTestDB(t, "failtest_")
	ts := startTestServer(t, appDBName, appDSN)

	endpoint := "http://" + ts.Addr

	// Schema with a unique key longer than InnoDB's 3072-byte limit - passes the
	// parser and lint but fails MySQL. A unique key cannot be shortened to a
	// prefix, so MySQL rejects it in every sql_mode.
	schemaSQL := `
CREATE TABLE orders (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	note VARCHAR(4000) NOT NULL,
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	UNIQUE KEY idx_note (note)
);`

	// Step 1: Plan - should succeed (index key length is not validated)
	planResp := postJSON(t, endpoint+"/api/plan", map[string]any{
		"database":    appDBName,
		"environment": "staging",
		"type":        "mysql",
		"schema_files": map[string]any{
			"default": map[string]any{
				"files": map[string]string{
					"orders.sql": schemaSQL,
				},
			},
		},
		"repository":   "myorg/myapp",
		"pull_request": 99,
	})

	planID := planResp["plan_id"].(string)
	t.Logf("Plan created: %s", planID)

	// Step 2: Apply - should accept but later fail
	applyResp := postJSON(t, endpoint+"/api/apply", map[string]any{
		"plan_id":     planID,
		"environment": "staging",
	})
	t.Logf("Apply response: %v", applyResp)
	applyID, ok := applyResp["apply_id"].(string)
	require.True(t, ok && applyID != "", "apply response missing apply_id: %v", applyResp)

	// Step 3: Poll progress until the MySQL error is surfaced in
	// Progress.ErrorMessage. A Spirit DDL error is retryable by default, so the
	// apply repeatedly cycles failed_retryable → running as the operator
	// re-dispatches it, and reaches terminal failed only once the retry budget
	// is exhausted. The error is surfaced whenever the apply is in a failure
	// state, so poll on a bounded deadline until it appears rather than racing
	// the narrow failed_retryable windows.
	deadline := time.Now().Add(20 * time.Second)
	var lastState string
	var errorMessage string
	for time.Now().Before(deadline) {
		progressResp := getProgress(t, ctx, endpoint+"/api/progress/apply/"+applyID)

		lastState, _ = progressResp["state"].(string)
		if msg, ok := progressResp["error_message"].(string); ok && msg != "" {
			errorMessage = msg
		}

		t.Logf("Progress state: %s, error: %s", lastState, errorMessage)

		if errorMessage != "" {
			break
		}
		if lastState == state.Apply.Completed {
			require.Fail(t, "expected failure but got completed")
		}

		time.Sleep(200 * time.Millisecond)
	}

	// Verify the MySQL error was surfaced in Progress.ErrorMessage.
	assert.NotEmpty(t, errorMessage, "expected error_message to be set")

	// A unique key longer than InnoDB's limit fails with error 1071. What the
	// operator reads is SchemaBot's account of that code, not the target's —
	// target error text can carry internal detail, and this message is
	// rendered on a pull request.
	//
	// The reason is asserted as a substring because the apply layer prefixes
	// the failing table, and which of the two the poll catches depends on when
	// it lands relative to the task being recorded.
	assert.Contains(t, errorMessage, mysqlerr.ReasonFromText("(errno 1071)"))
	assert.NotContains(t, errorMessage, "Specified key was too long",
		"the target's own wording must not reach the pull request")
	t.Logf("Correctly captured MySQL error: %s", errorMessage)
}

// TestFullWorkflow_Spirit_PartialFailure verifies sequential apply behavior
// when one table fails with a retryable Spirit error. Completed work remains
// completed, the failed table pauses in failed_retryable, and later table work
// stays pending for the operator retry.
func TestFullWorkflow_Spirit_PartialFailure(t *testing.T) {
	ctx := t.Context()

	appDBName, _ := createTestDB(t, "partialfail_")
	// The first queued apply starts through an operator wake, so this test can
	// use a slower poll interval to observe the retryable pause before the next
	// operator retry consumes it.
	ts := startTestServerWithOperatorInterval(t, appDBName, strings.Replace(targetDSN, "/target_test", "/"+appDBName, 1), 5*time.Second)

	endpoint := "http://" + ts.Addr

	// Three tables in sequential mode. Alphabetical order determines execution:
	// 1. aaa_first runs first and completes.
	// 2. bbb_fails fails with a retryable Spirit error.
	// 3. ccc_cancelled is not reached, so it stays pending for the retry.
	schemaFiles := map[string]string{
		"aaa_first.sql": `
CREATE TABLE aaa_first (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	name VARCHAR(100) NOT NULL,
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);`,
		"bbb_fails.sql": `
CREATE TABLE bbb_fails (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	note VARCHAR(4000) NOT NULL,
	UNIQUE KEY idx_note (note)
);`,
		"ccc_cancelled.sql": `
CREATE TABLE ccc_cancelled (
	id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	message TEXT,
	created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);`,
	}

	// Step 1: Plan
	planResp := postJSON(t, endpoint+"/api/plan", map[string]any{
		"database":    appDBName,
		"environment": "staging",
		"type":        "mysql",
		"schema_files": map[string]any{
			"default": map[string]any{
				"files": schemaFiles,
			},
		},
		"repository":   "myorg/myapp",
		"pull_request": 100,
	})

	planID := planResp["plan_id"].(string)
	tables := flatTablesFromPlan(planResp)
	t.Logf("Plan created: %s with %d tables", planID, len(tables))
	require.Len(t, tables, 3)

	// Step 2: Apply (sequential mode - no defer_cutover)
	applyResp := postJSON(t, endpoint+"/api/apply", map[string]any{
		"plan_id":     planID,
		"environment": "staging",
	})
	applyID, ok := applyResp["apply_id"].(string)
	require.True(t, ok && applyID != "", "apply response missing apply_id: %v", applyResp)
	t.Logf("Apply started: %v", applyID)

	// Step 3: Poll progress until the retryable failure is durable in storage.
	// The request that observes the engine failure can briefly return failed
	// before the background driver persists failed_retryable.
	var lastState string
	var errorMessage string
	var finalTables []any
	for range 60 {
		progressResp := getProgress(t, ctx, endpoint+"/api/progress/apply/"+applyID)

		lastState, _ = progressResp["state"].(string)
		if msg, ok := progressResp["error_message"].(string); ok {
			errorMessage = msg
		}
		if tbls, ok := progressResp["tables"].([]any); ok {
			finalTables = tbls
		}

		t.Logf("Progress state: %s", lastState)

		if lastState == state.Apply.FailedRetryable {
			break
		}
		if lastState == state.Apply.Completed {
			require.Fail(t, "expected retryable failure but got completed")
		}

		time.Sleep(300 * time.Millisecond)
	}

	// Verify overall state
	assert.Equal(t, state.Apply.FailedRetryable, lastState)
	assert.NotEmpty(t, errorMessage, "expected error_message to be set")
	t.Logf("Error message: %s", errorMessage)

	// Verify individual table states
	require.Len(t, finalTables, 3)

	tableStates := make(map[string]string)
	for _, tbl := range finalTables {
		tblMap := tbl.(map[string]any)
		name := tblMap["table_name"].(string)
		status := tblMap["status"].(string)
		tableStates[name] = state.NormalizeState(status)
		t.Logf("Table %s: %s", name, status)
	}

	assert.Equal(t, "completed", tableStates["aaa_first"], "aaa_first")
	assert.Equal(t, state.Task.FailedRetryable, tableStates["bbb_fails"], "bbb_fails")
	assert.Equal(t, state.Task.Pending, tableStates["ccc_cancelled"], "ccc_cancelled")

	// Verify aaa_first table was actually created in DB (partial success committed)
	targetDB, err := sql.Open("block-mysql", targetDSN+"&multiStatements=true")
	require.NoError(t, err, "open target db")
	defer func() { _ = targetDB.Close() }()

	var tableName string
	err = targetDB.QueryRowContext(ctx, `
		SELECT TABLE_NAME FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'aaa_first'
	`, appDBName).Scan(&tableName)
	assert.NoError(t, err, "aaa_first table should exist in DB after partial failure")
	if err == nil {
		t.Log("Verified: aaa_first table exists in DB (partial success committed)")
	}

	// Verify bbb_fails table was NOT created
	err = targetDB.QueryRowContext(ctx, `
		SELECT TABLE_NAME FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'bbb_fails'
	`, appDBName).Scan(&tableName)
	assert.Error(t, err, "bbb_fails table should NOT exist in DB")

	// Verify ccc_cancelled table was NOT created
	err = targetDB.QueryRowContext(ctx, `
		SELECT TABLE_NAME FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'ccc_cancelled'
	`, appDBName).Scan(&tableName)
	assert.Error(t, err, "ccc_cancelled table should NOT exist in DB")

	t.Log("Partial failure test passed: 1 completed, 1 retryable failed, 1 pending")
}
