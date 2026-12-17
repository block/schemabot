package commands

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// stripAnsi removes ANSI escape codes from a string.
var ansiRegex = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func stripAnsi(s string) string {
	return ansiRegex.ReplaceAllString(s, "")
}

// captureStdout captures stdout during a function call.
// Reads from the pipe concurrently to avoid deadlock when output exceeds the pipe buffer.
func captureStdout(f func()) string {
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w

	var buf bytes.Buffer
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(&buf, r)
		close(done)
	}()

	f()

	utils.CloseAndLog(w)
	os.Stdout = old
	<-done
	return buf.String()
}

// planWithTables creates a PlanResponse with tables in a single "default" namespace.
func planWithTables(tables ...*apitypes.TableChangeResponse) *apitypes.PlanResponse {
	return &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{
			{Namespace: "default", TableChanges: tables},
		},
	}
}

// planWithTablesAndEngine creates a PlanResponse with an engine and tables in a single "default" namespace.
func planWithTablesAndEngine(engine string, tables ...*apitypes.TableChangeResponse) *apitypes.PlanResponse {
	return &apitypes.PlanResponse{
		Engine: engine,
		Changes: []*apitypes.SchemaChangeResponse{
			{Namespace: "default", TableChanges: tables},
		},
	}
}

func writeTestSchemaDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte("database: testdb\ntype: mysql\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "users.sql"), []byte("CREATE TABLE `users` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"), 0o644))
	return dir
}

func TestPlanCmd_ServerErrorHumanOutput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/plan", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, err := w.Write([]byte(`{"error":"plan failed: read secret file /secrets/db-passwords/test-password: no such file or directory","error_code":"plan_failed"}`))
		require.NoError(t, err)
	}))
	t.Cleanup(server.Close)

	cmd := PlanCmd{SchemaDir: writeTestSchemaDir(t), Environment: "staging"}
	var runErr error
	output := captureStdout(func() {
		runErr = cmd.Run(&Globals{Endpoint: server.URL})
	})

	require.ErrorIs(t, runErr, ErrSilent)
	plainOutput := stripAnsi(output)
	assert.Contains(t, plainOutput, "Plan failed")
	assert.Contains(t, plainOutput, "Database: testdb")
	assert.Contains(t, plainOutput, "Environment: staging")
	assert.Contains(t, plainOutput, "API status: HTTP 500")
	assert.Contains(t, plainOutput, "Error code: plan_failed")
	assert.Contains(t, plainOutput, "read secret file /secrets/db-passwords/test-password")
}

// A plan refused for the schema files as written prints the refusal and its
// code, without the HTTP status: the fix is an edit to the files, not a retry.
func TestPlanCmd_SchemaRefusalOmitsTheHTTPStatus(t *testing.T) {
	const refusal = `plan failed: plan PostgreSQL table "h_coll": unsupported schema change: column "code" collation change`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/plan", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		body, err := json.Marshal(apitypes.ErrorResponse{Error: refusal, ErrorCode: apitypes.ErrCodeSchemaRefused})
		require.NoError(t, err)
		_, err = w.Write(body)
		require.NoError(t, err)
	}))
	t.Cleanup(server.Close)

	cmd := PlanCmd{SchemaDir: writeTestSchemaDir(t), Environment: "staging"}
	var runErr error
	output := captureStdout(func() {
		runErr = cmd.Run(&Globals{Endpoint: server.URL})
	})

	require.ErrorIs(t, runErr, ErrSilent)
	plainOutput := stripAnsi(output)
	assert.Contains(t, plainOutput, "Plan failed\n  Database: testdb\n  Environment: staging\n  Error code: schema_refused\n", plainOutput)
	assert.Contains(t, plainOutput, `column "code" collation change`, plainOutput)
	assert.NotContains(t, plainOutput, "API status", plainOutput)
}

// A plan refused for its schema files reports the API's schema_refused code
// in --json output, so an agent does not read the refusal as a server fault to
// retry; any other failure keeps the generic api_error code.
func TestPlanErrorCode(t *testing.T) {
	refused := fmt.Errorf("plan staging: %w", &client.APIError{Status: http.StatusUnprocessableEntity, ErrorCode: apitypes.ErrCodeSchemaRefused})
	assert.Equal(t, apitypes.ErrCodeSchemaRefused, planErrorCode(refused))

	uncoded := &client.APIError{Status: http.StatusInternalServerError}
	assert.Equal(t, "api_error", planErrorCode(uncoded))

	assert.Equal(t, "api_error", planErrorCode(errors.New("dial tcp: connection refused")))
}

func TestPlanCmd_EnvironmentDiscoveryServerErrorHumanOutput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/databases/testdb/environments", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, err := w.Write([]byte(`{"error":"database target unavailable","error_code":"target_unavailable"}`))
		require.NoError(t, err)
	}))
	t.Cleanup(server.Close)

	cmd := PlanCmd{SchemaDir: writeTestSchemaDir(t)}
	var runErr error
	output := captureStdout(func() {
		runErr = cmd.Run(&Globals{Endpoint: server.URL})
	})

	require.ErrorIs(t, runErr, ErrSilent)
	plainOutput := stripAnsi(output)
	assert.Contains(t, plainOutput, "Plan failed")
	assert.Contains(t, plainOutput, "Database: testdb")
	assert.NotContains(t, plainOutput, "Environment:")
	assert.Contains(t, plainOutput, "API status: HTTP 503")
	assert.Contains(t, plainOutput, "Error code: target_unavailable")
	assert.Contains(t, plainOutput, "database target unavailable")
}

func TestOutputPlanRequestError_ConnectionErrorHumanOutput(t *testing.T) {
	err := client.FormatConnectionError("http://127.0.0.1:65535", errors.New("dial tcp 127.0.0.1:65535: connect: connection refused"))

	var rendered bool
	output := captureStdout(func() {
		rendered = outputPlanRequestError("testdb", "staging", err)
	})

	require.True(t, rendered)
	plainOutput := stripAnsi(output)
	assert.Contains(t, plainOutput, "Plan failed")
	assert.Contains(t, plainOutput, "Database: testdb")
	assert.Contains(t, plainOutput, "Environment: staging")
	assert.Contains(t, plainOutput, "Error: cannot connect to http://127.0.0.1:65535")
	assert.NotContains(t, plainOutput, "API status:")
	assert.NotContains(t, plainOutput, "Error code:")
}

func TestPlanFingerprint_IdenticalPlans(t *testing.T) {
	plan1 := planWithTables(
		&apitypes.TableChangeResponse{
			DDL:        "CREATE TABLE users (id BIGINT PRIMARY KEY)",
			ChangeType: "CREATE",
			TableName:  "users",
		},
	)

	plan2 := planWithTables(
		&apitypes.TableChangeResponse{
			DDL:        "CREATE TABLE users (id BIGINT PRIMARY KEY)",
			ChangeType: "CREATE",
			TableName:  "users",
		},
	)

	fp1 := planFingerprint(plan1)
	fp2 := planFingerprint(plan2)

	assert.Equal(t, fp2, fp1, "Expected identical fingerprints for identical plans")
}

// Two environments that run the same DDL but where only one refuses it are
// different plans to read: rendering them as one would attribute one
// environment's refusal to the other, or hide it.
func TestPlanFingerprint_RefusalSetsPlansApart(t *testing.T) {
	change := func(mode, reason string) *apitypes.TableChangeResponse {
		return &apitypes.TableChangeResponse{
			DDL: "ALTER TABLE events ADD COLUMN kind text", ChangeType: "ALTER", TableName: "events",
			ExecutionMode: mode, ModeReason: reason,
		}
	}
	staging := planFingerprint(planWithTables(change("", "")))
	production := planFingerprint(planWithTables(change("blocked", "the table is 1.4 GiB")))
	otherReason := planFingerprint(planWithTables(change("blocked", "the table is 2.0 GiB")))

	assert.NotEqual(t, staging, production, "a refusal on one environment only sets the plans apart")
	assert.NotEqual(t, production, otherReason, "refusals for different reasons set the plans apart")

	// Two environments that plan the same statements but refuse a different
	// one on the same table, for the same reason, name different statements.
	kind := &apitypes.TableChangeResponse{DDL: "ALTER TABLE events ADD COLUMN kind text", ChangeType: "ALTER", TableName: "events"}
	note := &apitypes.TableChangeResponse{DDL: "ALTER TABLE events ADD COLUMN note text", ChangeType: "ALTER", TableName: "events"}
	refuse := func(tc *apitypes.TableChangeResponse) *apitypes.TableChangeResponse {
		blocked := *tc
		blocked.ExecutionMode, blocked.ModeReason = "blocked", "the change needs a full copy of the table"
		return &blocked
	}
	refusesKind := planFingerprint(planWithTables(refuse(kind), note))
	refusesNote := planFingerprint(planWithTables(kind, refuse(note)))
	assert.NotEqual(t, refusesKind, refusesNote, "refusing different statements sets the plans apart")
}

// Staging and production run the same change in schemas `a` and `b`, but
// only `a`'s is unsafe on staging and only `b`'s on production. The two render
// apart, so neither environment's warning names the other's schema.
func TestPlanFingerprint_UnsafeSchemaSetsPlansApart(t *testing.T) {
	narrow := func(namespace string, unsafe bool) *apitypes.SchemaChangeResponse {
		return &apitypes.SchemaChangeResponse{
			Namespace: namespace,
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName: "legacy", Namespace: namespace, DDL: "ALTER TABLE `legacy` MODIFY COLUMN `note` varchar(32)", ChangeType: "alter",
				IsUnsafe: unsafe, UnsafeReason: "narrows a column that holds longer values",
			}},
		}
	}
	plan := func(aUnsafe, bUnsafe bool) *apitypes.PlanResponse {
		return &apitypes.PlanResponse{Database: "ledger", DatabaseType: "mysql", Changes: []*apitypes.SchemaChangeResponse{narrow("a", aUnsafe), narrow("b", bUnsafe)}}
	}
	assert.NotEqual(t, planFingerprint(plan(true, false)), planFingerprint(plan(false, true)))
	assert.Equal(t, planFingerprint(plan(true, false)), planFingerprint(plan(true, false)))
}

// A plan that only refuses schema files runs no statement, yet it is not a
// plan with no changes: environments that refuse different files, or the
// same file for different reasons, render apart.
func TestPlanFingerprint_RefusedOnlyPlansAreNotNoChanges(t *testing.T) {
	refused := func(reason string) *apitypes.PlanResponse {
		return planWithTables(&apitypes.TableChangeResponse{TableName: "accounts", ExecutionMode: "blocked", ModeReason: reason})
	}
	staging := planFingerprint(refused("public/accounts.sql: run ALTER SEQUENCE public.accounts_id_seq AS bigint on the target first"))
	production := planFingerprint(refused("public/accounts.sql, line 3: function public.next_id() does not exist"))

	assert.NotEqual(t, "no-changes", staging)
	assert.NotEqual(t, staging, production, "different fixes for the same file set the plans apart")
}

// Each environment proves a change catalog-only against its own catalog, and
// the label renders above the DDL, so two environments that run the same DDL
// with different proofs render apart rather than under the first one's label.
func TestPlanFingerprint_CatalogOnlyLabelSetsPlansApart(t *testing.T) {
	change := func(catalogOnly bool) *apitypes.TableChangeResponse {
		return &apitypes.TableChangeResponse{
			DDL: "ALTER TABLE accounts ALTER COLUMN display_name SET NOT NULL", ChangeType: "ALTER", TableName: "accounts",
			CatalogOnly: catalogOnly,
		}
	}
	assert.NotEqual(t, planFingerprint(planWithTables(change(false))), planFingerprint(planWithTables(change(true))))
	assert.Equal(t, planFingerprint(planWithTables(change(true))), planFingerprint(planWithTables(change(true))))
}

func TestPlanFingerprint_DifferentPlans(t *testing.T) {
	plan1 := planWithTables(
		&apitypes.TableChangeResponse{
			DDL:        "CREATE TABLE users (id BIGINT PRIMARY KEY)",
			ChangeType: "CREATE",
			TableName:  "users",
		},
	)

	plan2 := planWithTables(
		&apitypes.TableChangeResponse{
			DDL:        "ALTER TABLE users ADD COLUMN name VARCHAR(255)",
			ChangeType: "ALTER",
			TableName:  "users",
		},
	)

	fp1 := planFingerprint(plan1)
	fp2 := planFingerprint(plan2)

	assert.NotEqual(t, fp1, fp2, "Expected different fingerprints for different plans")
}

func TestPlanFingerprint_IncludesShardOnlyStatements(t *testing.T) {
	const baseDDL = "ALTER TABLE users ADD COLUMN email VARCHAR(255)"
	base := &apitypes.TableChangeResponse{Namespace: "commerce", TableName: "users", DDL: baseDDL, ChangeType: "ALTER"}
	shardOnly := &apitypes.TableChangeResponse{Namespace: "commerce", TableName: "users", DDL: baseDDL + ", ADD INDEX idx_email (email)", ChangeType: "ALTER"}
	plan := func(extra bool) *apitypes.PlanResponse {
		changes := []*apitypes.TableChangeResponse{base}
		if extra {
			changes = append(changes, shardOnly)
		}
		return &apitypes.PlanResponse{
			Changes: []*apitypes.SchemaChangeResponse{{Namespace: "commerce", TableChanges: []*apitypes.TableChangeResponse{base}}},
			Shards:  []*apitypes.ShardPlanResponse{{Namespace: "commerce", Shard: "-80", Changes: changes}},
		}
	}

	assert.Equal(t, planFingerprint(plan(false)), planFingerprint(plan(false)))
	assert.NotEqual(t, planFingerprint(plan(false)), planFingerprint(plan(true)))
}

func TestPlanFingerprint_VSchemaOnlyPlans(t *testing.T) {
	vschemaOnly := func(diff string) *apitypes.PlanResponse {
		return &apitypes.PlanResponse{
			Changes: []*apitypes.SchemaChangeResponse{{
				Namespace: "commerce",
				Metadata:  map[string]string{apitypes.VSchemaDiffMetadataKey: diff},
			}},
		}
	}

	fp1 := planFingerprint(vschemaOnly(`+ "sequence": true`))
	fp2 := planFingerprint(vschemaOnly(`+ "sequence": true`))
	fpOther := planFingerprint(vschemaOnly(`- "sequence": true`))

	assert.NotEqual(t, "no-changes", fp1, "a VSchema-only plan carries work and must not fingerprint as no-changes")
	assert.Equal(t, fp1, fp2, "identical VSchema-only plans must dedupe")
	assert.NotEqual(t, fp1, fpOther, "plans with differing VSchema diffs must not dedupe")
}

// Two environments whose plans differ only in which keyspaces the engine asks
// to finalize do different work, so they are rendered separately rather than
// collapsed into one plan. A plan that only finalizes is not a clean one.
func TestPlanFingerprint_FinalizeRequests(t *testing.T) {
	finalizing := func(namespaces ...string) *apitypes.PlanResponse {
		plan := &apitypes.PlanResponse{}
		for _, ns := range namespaces {
			plan.Changes = append(plan.Changes, &apitypes.SchemaChangeResponse{
				Namespace: ns,
				Metadata:  map[string]string{apitypes.NeedsFinalizerMetadataKey: "true"},
			})
		}
		return plan
	}

	payments := planFingerprint(finalizing("payments"))
	assert.NotEqual(t, "no-changes", payments, "a finalize-only plan carries work and must not fingerprint as no-changes")
	assert.Equal(t, payments, planFingerprint(finalizing("payments")), "identical finalize-only plans must dedupe")
	assert.Equal(t, planFingerprint(finalizing("ledger", "payments")), planFingerprint(finalizing("payments", "ledger")), "order is not work")
	assert.NotEqual(t, payments, planFingerprint(finalizing("ledger")), "plans finalizing different keyspaces must not dedupe")
}

func TestPlanFingerprint_NoChanges(t *testing.T) {
	plan := &apitypes.PlanResponse{}

	fp := planFingerprint(plan)
	assert.Equal(t, "no-changes", fp, "Expected 'no-changes' fingerprint for empty plan")
}

func TestPlanFingerprint_Errors(t *testing.T) {
	plan := &apitypes.PlanResponse{
		Errors: []string{"syntax error in schema"},
	}

	fp := planFingerprint(plan)
	assert.True(t, strings.HasPrefix(fp, "errors:"), "Expected fingerprint to start with 'errors:', got %q", fp)
}

func TestOutputMultiEnvPlanResult_IdenticalPlans(t *testing.T) {
	// Both staging and production have the same plan
	results := map[string]*apitypes.PlanResponse{
		"staging": planWithTablesAndEngine("mysql",
			&apitypes.TableChangeResponse{
				DDL:        "CREATE TABLE users (id BIGINT PRIMARY KEY)",
				ChangeType: "CREATE",
				TableName:  "users",
			},
		),
		"production": planWithTablesAndEngine("mysql",
			&apitypes.TableChangeResponse{
				DDL:        "CREATE TABLE users (id BIGINT PRIMARY KEY)",
				ChangeType: "CREATE",
				TableName:  "users",
			},
		),
	}

	output := captureStdout(func() {
		outputMultiEnvPlanResult(results, "testapp", "testapp")
	})

	// Should NOT show separate environment headers for identical plans
	assert.NotContains(t, output, "Staging\n", "Expected no separate 'Staging' header for identical plans")
	assert.NotContains(t, output, "\nProduction\n", "Expected no separate 'Production' header for identical plans")
	assert.Contains(t, output, "Staging & Production")
}

// The combined plan of identical environments names no environment, as the
// PR comment's does, so a plain directory whose name holds an environment's
// name, such as staging_reports, is named as the directory to restore on both
// surfaces.
func TestOutputMultiEnvPlanResult_IdenticalPlansNameTheDirectoryToRestore(t *testing.T) {
	plan := func() *apitypes.PlanResponse {
		result := planWithTablesAndEngine("postgres", &apitypes.TableChangeResponse{
			DDL: "CREATE TABLE users (id bigint PRIMARY KEY)", ChangeType: "CREATE", TableName: "users",
		})
		result.ExemptTables = []*apitypes.ExemptTablesResponse{{
			Namespace: "staging_reports", Tables: []string{"daily"}, Reason: engine.ExemptReasonUnmanagedNamespace,
		}}
		return result
	}
	results := map[string]*apitypes.PlanResponse{"staging": plan(), "production": plan()}

	output := captureStdout(func() {
		outputMultiEnvPlanResult(results, "testapp", "testapp")
	})

	assert.Contains(t, output, "Staging & Production")
	assert.Contains(t, output, `Restore "staging_reports/" to keep managing them`)
	assert.NotContains(t, output, "the schema directory that declared")
}

func TestOutputMultiEnvPlanResult_DifferentPlans(t *testing.T) {
	// Staging has CREATE, production has ALTER (different plans)
	results := map[string]*apitypes.PlanResponse{
		"staging": planWithTablesAndEngine("mysql",
			&apitypes.TableChangeResponse{
				DDL:        "CREATE TABLE users (id BIGINT PRIMARY KEY)",
				ChangeType: "CREATE",
				TableName:  "users",
			},
		),
		"production": planWithTablesAndEngine("mysql",
			&apitypes.TableChangeResponse{
				DDL:        "ALTER TABLE users ADD COLUMN name VARCHAR(255)",
				ChangeType: "ALTER",
				TableName:  "users",
			},
		),
	}

	output := captureStdout(func() {
		outputMultiEnvPlanResult(results, "testapp", "testapp")
	})

	// Different plans get separate environment headers
	// Should show separate Staging and Production sections
	// Note: Headers may have ANSI codes, so we don't check for trailing newline
	assert.Contains(t, output, "Staging", "Expected 'Staging' header for different plans")
	assert.Contains(t, output, "Production", "Expected 'Production' header for different plans")

	// Verify the correct DDL appears in each section
	// Strip ANSI codes since the output is colorized
	plainOutput := stripAnsi(output)
	assert.Contains(t, plainOutput, "CREATE TABLE", "Expected CREATE TABLE in output")
	assert.Contains(t, plainOutput, "ALTER TABLE", "Expected ALTER TABLE in output")
}

func TestOutputMultiEnvPlanResult_OneEnvNoChanges(t *testing.T) {
	// Staging has changes, production has no changes
	results := map[string]*apitypes.PlanResponse{
		"staging": planWithTablesAndEngine("mysql",
			&apitypes.TableChangeResponse{
				DDL:        "CREATE TABLE users (id BIGINT PRIMARY KEY)",
				ChangeType: "CREATE",
				TableName:  "users",
			},
		),
		"production": {
			Engine: "mysql",
		},
	}

	output := captureStdout(func() {
		outputMultiEnvPlanResult(results, "testapp", "testapp")
	})

	// Only staging has changes — separate sections shown
	// Should show separate sections
	// Note: Headers may have ANSI codes, so we don't check for trailing newline
	assert.Contains(t, output, "Staging", "Expected 'Staging' header")
	assert.Contains(t, output, "Production", "Expected 'Production' header")

	// Production should show no changes message
	assert.Contains(t, output, "No schema changes detected", "Expected 'No schema changes detected' for production")
}

func TestOutputMultiEnvPlanResult_BothNoChanges(t *testing.T) {
	// Both environments have no changes
	results := map[string]*apitypes.PlanResponse{
		"staging": {
			Engine: "mysql",
		},
		"production": {
			Engine: "mysql",
		},
	}

	output := captureStdout(func() {
		outputMultiEnvPlanResult(results, "testapp", "testapp")
	})

	// Both have no changes, so they're treated as "different" (no-changes fingerprint)
	// The implementation shows separate sections in this case
	// Count how many times we see the no-changes message
	noChangesCount := strings.Count(output, "No schema changes detected")
	assert.Equal(t, 2, noChangesCount, "Expected 2 'No schema changes detected' messages")
}

// Staging and production share a plan but a third environment drops a column.
// The plan renders one section per environment so the third environment's
// DROP COLUMN is shown rather than folded under the shared plan's heading.
// When all three plans match, they still collapse into one combined section.
func TestOutputMultiEnvPlanResult_ThreeEnvironments(t *testing.T) {
	addIndex := func() *apitypes.PlanResponse {
		return planWithTablesAndEngine("mysql", &apitypes.TableChangeResponse{
			DDL:        "ALTER TABLE users ADD INDEX idx_email (email)",
			ChangeType: "ALTER",
			TableName:  "users",
		})
	}
	dropColumn := planWithTablesAndEngine("mysql", &apitypes.TableChangeResponse{
		DDL:        "ALTER TABLE users DROP COLUMN nickname",
		ChangeType: "ALTER",
		TableName:  "users",
	})

	t.Run("one environment differs", func(t *testing.T) {
		results := map[string]*apitypes.PlanResponse{
			"staging":    addIndex(),
			"production": addIndex(),
			"sandbox":    dropColumn,
		}

		output := stripAnsi(captureStdout(func() {
			outputMultiEnvPlanResult(results, "testapp", "testapp")
		}))

		assert.NotContains(t, output, "Staging & Production & Sandbox")
		assert.Contains(t, output, "\nSandbox\n     ~ users\n       ALTER TABLE users DROP COLUMN nickname;")
		assert.Equal(t, 2, strings.Count(output, "ADD INDEX idx_email (email)"), "staging and production each render their own ADD INDEX")
	})

	t.Run("all environments match", func(t *testing.T) {
		results := map[string]*apitypes.PlanResponse{
			"staging":    addIndex(),
			"production": addIndex(),
			"sandbox":    addIndex(),
		}

		output := stripAnsi(captureStdout(func() {
			outputMultiEnvPlanResult(results, "testapp", "testapp")
		}))

		assert.Contains(t, output, "Staging & Production & Sandbox")
		assert.Equal(t, 1, strings.Count(output, "ADD INDEX idx_email (email)"), "the shared plan renders once")
	})

	t.Run("an environment with no plan renders as not configured", func(t *testing.T) {
		results := map[string]*apitypes.PlanResponse{
			"staging":    addIndex(),
			"production": addIndex(),
			"sandbox":    nil,
		}

		output := stripAnsi(captureStdout(func() {
			outputMultiEnvPlanResult(results, "testapp", "testapp")
		}))

		assert.NotContains(t, output, "Staging & Production & Sandbox")
		assert.Contains(t, output, "\nSandbox\n(not configured)\n")
		assert.Equal(t, 2, strings.Count(output, "ADD INDEX idx_email (email)"), "staging and production each render their own ADD INDEX")
	})

	t.Run("staging with no plan still names the engine from the next environment", func(t *testing.T) {
		results := map[string]*apitypes.PlanResponse{
			"staging":    nil,
			"production": addIndex(),
			"sandbox":    addIndex(),
		}

		output := stripAnsi(captureStdout(func() {
			outputMultiEnvPlanResult(results, "testapp", "testapp")
		}))

		assert.Contains(t, output, "\nStaging\n(not configured)\n")
		assert.Equal(t, 2, strings.Count(output, "ADD INDEX idx_email (email)"), "production and sandbox each render their own ADD INDEX")
	})
}

func dropIndexPlan(unsafeReason string) *apitypes.PlanResponse {
	return planWithTablesAndEngine("mysql", &apitypes.TableChangeResponse{
		DDL:          "ALTER TABLE users DROP INDEX idx_email",
		ChangeType:   "ALTER",
		TableName:    "users",
		IsUnsafe:     unsafeReason != "",
		UnsafeReason: unsafeReason,
	})
}

// Staging made idx_email invisible before the drop; production and sandbox
// did not. All three plan the same DROP INDEX, but only staging's plan is
// clean, so production's and sandbox's unsafe finding must still be shown
// rather than folded under staging's section.
func TestOutputMultiEnvPlanResult_SameDDLDifferentUnsafeVerdict(t *testing.T) {
	const reason = `Index "idx_email" should be made invisible before dropping to ensure it's not needed`
	results := map[string]*apitypes.PlanResponse{
		"staging":    dropIndexPlan(""),
		"production": dropIndexPlan(reason),
		"sandbox":    dropIndexPlan(reason),
	}

	output := stripAnsi(captureStdout(func() { outputMultiEnvPlanResult(results, "testapp", "testapp") }))

	assert.NotContains(t, output, "Staging & Production & Sandbox")
	assert.Equal(t, 2, strings.Count(output, reason), "production and sandbox each disclose their own unsafe finding")
}

// Only sandbox's plan carries an advisory lint finding; it must not be folded
// under staging's clean plan.
func TestOutputMultiEnvPlanResult_SameDDLDifferentLint(t *testing.T) {
	sandbox := dropIndexPlan("")
	sandbox.LintResults = []*apitypes.LintViolationResponse{{Message: "sandbox-only advisory finding", Table: "users", Severity: "warning", Linter: "probe"}}
	results := map[string]*apitypes.PlanResponse{
		"staging":    dropIndexPlan(""),
		"production": dropIndexPlan(""),
		"sandbox":    sandbox,
	}

	output := stripAnsi(captureStdout(func() { outputMultiEnvPlanResult(results, "testapp", "testapp") }))

	assert.NotContains(t, output, "Staging & Production & Sandbox")
	assert.Contains(t, output, "sandbox-only advisory finding")
}

// The same statement under a different keyspace is a different section: a
// sandbox that alters the table in a second keyspace is not folded under the
// staging section that names only the first.
func TestOutputMultiEnvPlanResult_SameDDLDifferentNamespace(t *testing.T) {
	inKeyspace := func(namespace string) *apitypes.PlanResponse {
		alter := &apitypes.TableChangeResponse{Namespace: namespace, DDL: "ALTER TABLE users ADD INDEX idx_email (email)", ChangeType: "ALTER", TableName: "users"}
		return &apitypes.PlanResponse{Engine: "planetscale", Changes: []*apitypes.SchemaChangeResponse{{Namespace: namespace, TableChanges: []*apitypes.TableChangeResponse{alter}}}}
	}
	results := map[string]*apitypes.PlanResponse{
		"staging":    inKeyspace("commerce"),
		"production": inKeyspace("commerce"),
		"sandbox":    inKeyspace("archive"),
	}

	output := stripAnsi(captureStdout(func() { outputMultiEnvPlanResult(results, "testapp", "testapp") }))

	assert.NotContains(t, output, "Staging & Production & Sandbox")
	assert.Contains(t, output, "archive")
	assert.Equal(t, 3, strings.Count(output, "ADD INDEX idx_email (email)"), "each environment renders its own section")
}

func TestSortEnvironments(t *testing.T) {
	tests := []struct {
		name     string
		input    []string
		expected []string
	}{
		{
			name:     "staging and production",
			input:    []string{"production", "staging"},
			expected: []string{"staging", "production"},
		},
		{
			name:     "with other environments",
			input:    []string{"production", "dev", "staging"},
			expected: []string{"staging", "production", "dev"},
		},
		{
			name:     "alphabetical when equal priority",
			input:    []string{"gamma", "alpha", "beta"},
			expected: []string{"alpha", "beta", "gamma"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := make([]string, len(tt.input))
			copy(input, tt.input)
			sortEnvironments(input)

			for i, exp := range tt.expected {
				assert.Equal(t, exp, input[i], "index %d: expected %q, got %q (full: %v)", i, exp, input[i], input)
			}
		})
	}
}

func TestWritePlanHeader(t *testing.T) {
	output := captureStdout(func() {
		templates.WritePlanHeader(templates.PlanHeaderData{
			Database:   "mydb",
			SchemaName: "myschema",
			IsMySQL:    true,
		})
	})

	// Check for required elements
	assert.Contains(t, output, "MySQL Schema Change Plan", "Expected 'MySQL Schema Change Plan' in header")
	assert.Contains(t, output, "Database: mydb", "Expected 'Database: mydb' in header")
	assert.Contains(t, output, "Schema name: myschema", "Expected 'Schema name: myschema' in header")
	// Check for box characters
	assert.Contains(t, output, "╭", "Expected opening box-drawing character in header")
	assert.Contains(t, output, "╯", "Expected closing box-drawing character in header")
}

// A PostgreSQL plan's header carries only the title and the database. The
// schema directory's name is left out, since in PostgreSQL "schema" means a
// namespace, which the plan's namespace headers name.
func TestWritePlanHeaderPostgresShowsTitleAndDatabase(t *testing.T) {
	output := captureStdout(func() {
		templates.WritePlanHeader(templates.PlanHeaderData{
			Engine:     "postgres",
			Database:   "shop",
			SchemaName: "schema",
			IsMySQL:    true,
		})
	})

	border := strings.Repeat("─", 45)
	assert.Equal(t, "╭"+border+"╮\n"+
		"│  "+fmt.Sprintf("%-43s", "PostgreSQL Schema Change Plan")+"│\n"+
		"│"+strings.Repeat(" ", 45)+"│\n"+
		"│  "+fmt.Sprintf("%-43s", "Database: shop")+"│\n"+
		"╰"+border+"╯\n\n", output)
}

func TestWritePlanHeader_Vitess(t *testing.T) {
	output := captureStdout(func() {
		templates.WritePlanHeader(templates.PlanHeaderData{
			Database:   "mydb",
			SchemaName: "myschema",
			IsMySQL:    false,
		})
	})

	assert.Contains(t, output, "Vitess Schema Change Plan", "Expected 'Vitess Schema Change Plan' in header")
}

func TestWritePlanHeader_Apply(t *testing.T) {
	output := captureStdout(func() {
		templates.WritePlanHeader(templates.PlanHeaderData{
			Database:   "mydb",
			SchemaName: "myschema",
			IsMySQL:    true,
			IsApply:    true,
		})
	})

	assert.Contains(t, output, "MySQL Schema Change Apply", "Expected 'MySQL Schema Change Apply' in header")
}

func TestWriteSQLChanges(t *testing.T) {
	changes := []templates.DDLChange{
		{ChangeType: "CREATE", TableName: "users", DDL: "CREATE TABLE users (id BIGINT PRIMARY KEY)"},
		{ChangeType: "ALTER", TableName: "orders", DDL: "ALTER TABLE orders ADD COLUMN total INT"},
		{ChangeType: "DROP", TableName: "legacy", DDL: "DROP TABLE legacy"},
	}

	output := captureStdout(func() {
		templates.WriteSQLChanges(changes, schema.DialectMySQL)
	})

	// Check table names with symbols on their own line, DDL indented below
	plainOutput := stripAnsi(output)
	assert.Contains(t, plainOutput, "+ users", "Expected '+ users' (create symbol with table name)")
	assert.Contains(t, plainOutput, "~ orders", "Expected '~ orders' (alter symbol with table name)")
	assert.Contains(t, plainOutput, "- legacy", "Expected '- legacy' (drop symbol with table name)")
	assert.Contains(t, plainOutput, "CREATE TABLE", "Expected CREATE TABLE DDL")
	assert.Contains(t, plainOutput, "ALTER TABLE", "Expected ALTER TABLE DDL")
	assert.Contains(t, plainOutput, "DROP TABLE", "Expected DROP TABLE DDL")
}

// The CLI plan labels a change the engine proved touches only the catalog
// with the words the plan comment uses, beneath its DDL, and leaves the rest
// unlabelled.
func TestWriteSQLChangesLabelsCatalogOnly(t *testing.T) {
	changes := []templates.DDLChange{
		{ChangeType: "ALTER", TableName: "orders", DDL: "ALTER TABLE orders ALTER COLUMN note SET DEFAULT ''", CatalogOnly: true},
		{ChangeType: "ALTER", TableName: "users", DDL: "ALTER TABLE users ALTER COLUMN name TYPE varchar(20)"},
	}
	output := stripAnsi(captureStdout(func() {
		templates.WriteSQLChanges(changes, schema.DialectPostgres)
	}))

	assert.Contains(t, output, "     ~ orders\n       ALTER TABLE orders\n           ALTER COLUMN note SET DEFAULT '';\n       "+glyph.Info+" Changes the catalog only. The table is not rewritten.\n")
	assert.Equal(t, 1, strings.Count(output, "Changes the catalog only"), output)
}

// The plan summary counts tables, not statements: the rows here name distinct
// tables so each one is a table to create, alter, or drop.
func TestWritePlanSummary(t *testing.T) {
	tests := []struct {
		name     string
		changes  []templates.DDLChange
		expected string
	}{
		{
			name: "single create",
			changes: []templates.DDLChange{
				{ChangeType: "CREATE", TableName: "users"},
			},
			expected: "1 table to create",
		},
		{
			name: "multiple creates",
			changes: []templates.DDLChange{
				{ChangeType: "CREATE", TableName: "users"},
				{ChangeType: "CREATE", TableName: "orders"},
			},
			expected: "2 tables to create",
		},
		{
			name: "single alter",
			changes: []templates.DDLChange{
				{ChangeType: "ALTER", TableName: "users"},
			},
			expected: "1 table to alter",
		},
		{
			name: "multiple alters",
			changes: []templates.DDLChange{
				{ChangeType: "ALTER", TableName: "users"},
				{ChangeType: "ALTER", TableName: "orders"},
			},
			expected: "2 tables to alter",
		},
		{
			name: "repeated alters on one table",
			changes: []templates.DDLChange{
				{ChangeType: "ALTER", TableName: "users"},
				{ChangeType: "ALTER", TableName: "users"},
			},
			expected: "1 table to alter",
		},
		{
			name: "single drop",
			changes: []templates.DDLChange{
				{ChangeType: "DROP", TableName: "legacy"},
			},
			expected: "1 table to drop",
		},
		{
			name: "multiple drops",
			changes: []templates.DDLChange{
				{ChangeType: "DROP", TableName: "legacy"},
				{ChangeType: "DROP", TableName: "archive"},
				{ChangeType: "DROP", TableName: "staging_copy"},
			},
			expected: "3 tables to drop",
		},
		{
			name: "mixed changes",
			changes: []templates.DDLChange{
				{ChangeType: "CREATE", TableName: "users"},
				{ChangeType: "ALTER", TableName: "orders"},
				{ChangeType: "DROP", TableName: "legacy"},
			},
			expected: "1 table to create, 1 table to alter, 1 table to drop",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			output := captureStdout(func() {
				templates.WritePlanSummary(tt.changes)
			})

			assert.Contains(t, output, tt.expected, "Expected summary to contain %q", tt.expected)
		})
	}
}

func TestWriteNoChanges(t *testing.T) {
	output := captureStdout(func() {
		templates.WriteNoChanges()
	})

	assert.Contains(t, output, "✓", "Expected checkmark in no-changes output")
	assert.Contains(t, output, "No schema changes detected", "Expected 'No schema changes detected'")
}

func TestFormatTimeAgo(t *testing.T) {
	tests := []struct {
		name     string
		offset   time.Duration
		expected string
	}{
		{"just now", 30 * time.Second, "just now"},
		{"1 minute", 1 * time.Minute, "1 minute ago"},
		{"5 minutes", 5 * time.Minute, "5 minutes ago"},
		{"1 hour", 1 * time.Hour, "1 hour ago"},
		{"3 hours", 3 * time.Hour, "3 hours ago"},
		{"1 day", 25 * time.Hour, "1 day ago"},
		{"3 days", 73 * time.Hour, "3 days ago"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create a time in the past
			pastTime := time.Now().Add(-tt.offset)
			result := ui.FormatTimeAgo(pastTime)
			assert.Equal(t, tt.expected, result, "FormatTimeAgo()")
		})
	}
}

func TestFormatHumanDuration(t *testing.T) {
	tests := []struct {
		name     string
		duration time.Duration
		expected string
	}{
		{"sub-second", 500 * time.Millisecond, "< 1s"},
		{"5 seconds", 5 * time.Second, "5s"},
		{"30 seconds", 30 * time.Second, "30s"},
		{"1 minute exact", 1 * time.Minute, "1m"},
		{"1m 30s", 90 * time.Second, "1m 30s"},
		{"5 minutes exact", 5 * time.Minute, "5m"},
		{"5m 30s", 5*time.Minute + 30*time.Second, "5m 30s"},
		{"1 hour exact", 1 * time.Hour, "1h"},
		{"1h 30m", 90 * time.Minute, "1h 30m"},
		{"2h 15m", 2*time.Hour + 15*time.Minute, "2h 15m"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ui.FormatHumanDuration(tt.duration)
			assert.Equal(t, tt.expected, result, "FormatHumanDuration(%v)", tt.duration)
		})
	}
}

func TestWriteMultiTablePlanOutput(t *testing.T) {
	// Test that multi-table schema changes are displayed clearly
	output := captureStdout(func() {
		// Header
		templates.WritePlanHeader(templates.PlanHeaderData{
			Database:    "testapp",
			SchemaName:  "testapp",
			Environment: "staging",
			IsMySQL:     true,
			IsApply:     false,
		})

		// Multiple changes: create users, create orders, alter products
		changes := []templates.DDLChange{
			{ChangeType: "CREATE", TableName: "users", DDL: "CREATE TABLE `users` (`id` bigint NOT NULL AUTO_INCREMENT, `email` varchar(255) NOT NULL, PRIMARY KEY (`id`))"},
			{ChangeType: "CREATE", TableName: "orders", DDL: "CREATE TABLE `orders` (`id` bigint NOT NULL AUTO_INCREMENT, `user_id` bigint NOT NULL, PRIMARY KEY (`id`))"},
			{ChangeType: "ALTER", TableName: "products", DDL: "ALTER TABLE `products` ADD INDEX `idx_category` (`category`)"},
		}

		templates.WriteSQLChanges(changes, schema.DialectMySQL)
		templates.WritePlanSummary(changes)
	})

	// Verify header is present
	assert.Contains(t, output, "MySQL Schema Change Plan", "Expected 'MySQL Schema Change Plan' header")

	// Verify database info
	assert.Contains(t, output, "Database: testapp", "Expected 'Database: testapp'")

	// Verify each table name with symbol on its own line
	plainOutput := stripAnsi(output)
	assert.Contains(t, plainOutput, "+ users", "Expected '+ users' (create symbol)")
	assert.Contains(t, plainOutput, "+ orders", "Expected '+ orders' (create symbol)")
	assert.Contains(t, plainOutput, "~ products", "Expected '~ products' (alter symbol)")

	// Verify summary shows correct counts with proper pluralization
	assert.Contains(t, output, "2 tables to create", "Expected '2 tables to create' (plural)")
	assert.Contains(t, output, "1 table to alter", "Expected '1 table to alter' (singular)")

	// Verify changes are visually separated (blank lines between)
	// For multi-line DDL statements, blank lines appear after the closing )
	// Just check that there are double newlines in the output (blank lines exist)
	assert.Contains(t, plainOutput, ");\n\n", "Expected blank lines between DDL statements for readability")
}

func TestWriteTimeInfo(t *testing.T) {
	t.Run("empty started_at", func(t *testing.T) {
		output := captureStdout(func() {
			templates.WriteTimeInfo("", "", "")
		})
		assert.Empty(t, output, "Expected empty output for empty started_at")
	})

	t.Run("running schema change", func(t *testing.T) {
		startedAt := time.Now().Add(-5 * time.Minute).Format(time.RFC3339)
		output := captureStdout(func() {
			templates.WriteTimeInfo(startedAt, "", state.Apply.Running)
		})
		assert.Contains(t, output, "Running for", "Expected 'Running for' in output")
	})

	t.Run("completed schema change", func(t *testing.T) {
		startedAt := time.Now().Add(-10 * time.Minute).Format(time.RFC3339)
		completedAt := time.Now().Add(-1 * time.Minute).Format(time.RFC3339)
		output := captureStdout(func() {
			templates.WriteTimeInfo(startedAt, completedAt, state.Apply.Completed)
		})
		assert.Contains(t, output, "Completed in", "Expected 'Completed in' in output")
	})

	t.Run("failed schema change", func(t *testing.T) {
		startedAt := time.Now().Add(-10 * time.Minute).Format(time.RFC3339)
		completedAt := time.Now().Add(-1 * time.Minute).Format(time.RFC3339)
		output := captureStdout(func() {
			templates.WriteTimeInfo(startedAt, completedAt, state.Apply.Failed)
		})
		assert.Contains(t, output, "Failed after", "Expected 'Failed after' in output")
	})
}

// Eight keyspaces run the same ALTER. The plan prints the ALTER once, under
// one header that counts the keyspaces and names every one of them.
func TestWriteNamespaceChanges_FoldsIdenticalKeyspaces(t *testing.T) {
	var namespaces []templates.NamespaceChange
	for i := range 8 {
		namespaces = append(namespaces, templates.NamespaceChange{
			Namespace: fmt.Sprintf("commerce_sharded_%03d", i),
			Changes: []templates.DDLChange{
				{ChangeType: "ALTER", TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `region` varchar(50) NULL"},
			},
		})
	}

	plainOutput := stripAnsi(captureStdout(func() {
		templates.WriteNamespaceChanges(namespaces, false, "commerce", schema.DialectMySQL)
	}))

	assert.Contains(t, plainOutput, "── 8 keyspaces ──\n  commerce_sharded_000, commerce_sharded_001, commerce_sharded_002, commerce_sharded_003, commerce_sharded_004, commerce_sharded_005, commerce_sharded_006, commerce_sharded_007\n", "%s", plainOutput)
	assert.Equal(t, 1, strings.Count(plainOutput, "ADD COLUMN"), "%s", plainOutput)
}

// Of four schemas, the first, second, and fourth run the same ALTER and the
// third runs another. The three print their ALTER once under a header naming
// them, wherever they sit in the list, and the third prints its own.
func TestWriteNamespaceChanges_FoldsIdenticalSchemasThatAreNotAdjacent(t *testing.T) {
	addX := templates.DDLChange{ChangeType: "ALTER", TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `x` int NULL"}
	addY := templates.DDLChange{ChangeType: "ALTER", TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `y` int NULL"}
	var namespaces []templates.NamespaceChange
	for i, change := range []templates.DDLChange{addX, addX, addY, addX} {
		namespaces = append(namespaces, templates.NamespaceChange{Namespace: fmt.Sprintf("app_%d", i), Changes: []templates.DDLChange{change}})
	}

	plainOutput := stripAnsi(captureStdout(func() {
		templates.WriteNamespaceChanges(namespaces, true, "app", schema.DialectMySQL)
	}))

	assert.Contains(t, plainOutput, "── 3 of 4 schemas ──\n  app_0, app_1, app_3\n", "%s", plainOutput)
	assert.Contains(t, plainOutput, "── app_2 ──", "%s", plainOutput)
	assert.Equal(t, 1, strings.Count(plainOutput, "ADD COLUMN `x`"), "%s", plainOutput)
	assert.Equal(t, 1, strings.Count(plainOutput, "ADD COLUMN `y`"), "%s", plainOutput)
}

// Plan output retains the target grammar and each statement while leaving
// the supplied API response unchanged, including for unknown database types.
func TestPlanOutputPreservesTargetDialect(t *testing.T) {
	for _, databaseType := range []string{"postgres", "custom"} {
		t.Run(databaseType, func(t *testing.T) {
			first := `ALTER TABLE "OrderHistory" ADD COLUMN "DeliveryNote" text DEFAULT 'Leave at reception, ring bell';`
			second := `ALTER TABLE "OrderHistory" ADD COLUMN "Archived" boolean DEFAULT false;`
			table := &apitypes.TableChangeResponse{TableName: "OrderHistory", ChangeType: "alter", DDL: first}
			result := &apitypes.PlanResponse{Database: "shop", DatabaseType: databaseType, Changes: []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{table, {TableName: "OrderHistory", ChangeType: "alter", DDL: second}}}}}
			output := captureOutput(t, func() { writePlanBody(result, "", false) })
			shownFirst, shownSecond := first, second
			if databaseType == "postgres" {
				shownFirst = `ALTER TABLE "OrderHistory"` + "\n           " + `ADD COLUMN "DeliveryNote" text DEFAULT 'Leave at reception, ring bell';`
				shownSecond = `ALTER TABLE "OrderHistory"` + "\n           " + `ADD COLUMN "Archived" boolean DEFAULT false;`
			}
			assert.Contains(t, stripANSI(output), shownFirst)
			assert.Contains(t, stripANSI(output), shownSecond)
			assert.Equal(t, first, table.DDL)
		})
	}
}

func TestWritePlanHeaderPostgres(t *testing.T) {
	for _, engine := range []string{"postgres", "PostgreSQL"} {
		output := captureStdout(func() {
			templates.WritePlanHeader(templates.PlanHeaderData{Database: "shop", Engine: engine, IsMySQL: true})
		})
		assert.Contains(t, output, "PostgreSQL Schema Change Plan")
		assert.NotContains(t, output, "MySQL Schema Change Plan")
	}
}

// Plans expose guidance for shown findings; apply output must not link an error
// finding whose unsafe section is rendered separately.
func TestOutputPlanResultRelatedGuidance(t *testing.T) {
	result := planWithTables(&apitypes.TableChangeResponse{TableName: "customers", DDL: "ALTER TABLE `customers` ADD COLUMN `name` varchar(64)", ChangeType: "alter"})
	result.DatabaseType = "mysql"
	result.LintResults = []*apitypes.LintViolationResponse{{Table: "customers", Linter: "primary_key", Severity: "warning", Message: "Primary key uses varchar"}}
	output := captureStdout(func() { OutputPlanResult(result, "shop", "staging", ".", false) })
	assert.Contains(t, output, "Primary key uses varchar")
	assert.Contains(t, output, "#choosing-a-primary-key")
	result.LintResults[0].Severity = "error"
	output = captureStdout(func() { OutputPlanResult(result, "shop", "staging", ".", true) })
	assert.NotContains(t, output, "#choosing-a-primary-key")
}

// Two environments plan the same table create in keyspace payments. In one the
// engine generated the VSchema change from the DDL, and the plan shows only the
// DDL; in the other the VSchema change has no diff and no marker, and the plan
// shows a VSchema change beside the DDL. They render differently, so they are not
// deduplicated into one section.
func TestPlanFingerprint_GeneratedVSchemaChangeDiffersFromAVSchemaChange(t *testing.T) {
	mk := func(metadata map[string]string) *apitypes.PlanResponse {
		plan := planWithTables(&apitypes.TableChangeResponse{DDL: "CREATE TABLE refunds (id BIGINT PRIMARY KEY)", ChangeType: "CREATE", TableName: "refunds"})
		plan.Changes[0].Namespace = "payments"
		plan.Changes[0].Metadata = metadata
		return plan
	}
	generated := mk(map[string]string{apitypes.VSchemaChangedMetadataKey: "true", apitypes.VSchemaGeneratedOnlyMetadataKey: "true", apitypes.NeedsFinalizerMetadataKey: "true"})
	unmarked := mk(map[string]string{apitypes.VSchemaChangedMetadataKey: "true", apitypes.NeedsFinalizerMetadataKey: "true"})

	assert.NotEqual(t, planFingerprint(generated), planFingerprint(unmarked))
}

// Two environments change keyspace payments' VSchema with no DDL, and only one
// engine asks to finalize the keyspace. Both print the same VSchema change and
// no finalize line, so they are deduplicated into one section.
func TestPlanFingerprint_FinalizeBesideVSchemaChangeRendersTheSame(t *testing.T) {
	mk := func(metadata map[string]string) *apitypes.PlanResponse {
		return &apitypes.PlanResponse{Database: "commerce", Changes: []*apitypes.SchemaChangeResponse{{Namespace: "payments", Metadata: metadata}}}
	}
	diff := "+  \"refunds\": {}"
	finalized := mk(map[string]string{apitypes.VSchemaChangedMetadataKey: "true", apitypes.VSchemaDiffMetadataKey: diff, apitypes.NeedsFinalizerMetadataKey: "true"})
	plain := mk(map[string]string{apitypes.VSchemaChangedMetadataKey: "true", apitypes.VSchemaDiffMetadataKey: diff})

	assert.Equal(t, planFingerprint(plain), planFingerprint(finalized))
}

// Two environments plan the same table create in keyspace payments, and only
// one engine asks to finalize the keyspace. The finalize is part of the DDL's
// work, so both render the same and are deduplicated into one section.
func TestPlanFingerprint_FinalizeBesideDDLRendersTheSame(t *testing.T) {
	cases := []struct {
		name            string
		tableNamespace  string
		changeNamespace string
	}{
		{name: "keyspace", tableNamespace: "payments", changeNamespace: "payments"},
		// A table with no namespace is listed under the database itself.
		{name: "database", tableNamespace: "", changeNamespace: "payments"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mk := func(metadata map[string]string) *apitypes.PlanResponse {
				plan := planWithTables(&apitypes.TableChangeResponse{DDL: "CREATE TABLE refunds (id BIGINT PRIMARY KEY)", ChangeType: "CREATE", TableName: "refunds", Namespace: tc.tableNamespace})
				plan.Database = "payments"
				plan.Changes[0].Namespace = tc.changeNamespace
				plan.Changes[0].Metadata = metadata
				return plan
			}
			finalized := mk(map[string]string{apitypes.NeedsFinalizerMetadataKey: "true"})
			plain := mk(nil)

			assert.Equal(t, planFingerprint(plain), planFingerprint(finalized))
		})
	}
}

// A repository names a leftover table from an earlier online schema change in
// drop_tables, so the plan drops `_jobs_old`. Its name matches the tables an
// online schema change works in, and the plan still shows the statement in
// both the plan and apply layouts, and lists the drop as unsafe in the plan
// layout (apply shows its own unsafe warning).
func TestWritePlanBody_ShowsDropOfUnderscoreTable(t *testing.T) {
	plan := planWithTablesAndEngine("spirit", &apitypes.TableChangeResponse{
		TableName:    "_jobs_old",
		DDL:          "DROP TABLE `_jobs_old`;",
		ChangeType:   "drop",
		IsUnsafe:     true,
		UnsafeReason: "DROP TABLE removes all data",
	})

	for name, isApply := range map[string]bool{"plan": false, "apply": true} {
		t.Run(name, func(t *testing.T) {
			out := stripAnsi(captureStdout(func() { writePlanBody(plan, "", isApply) }))
			assert.Contains(t, out, "- _jobs_old\n       DROP TABLE `_jobs_old`;", "the statement is shown under its table:\n%s", out)
			assert.Contains(t, out, "📋 Plan: 1 table to drop", "the summary counts the drop:\n%s", out)
			if !isApply {
				assert.Contains(t, out, "1. _jobs_old: DROP TABLE removes all data", "the drop is listed as unsafe:\n%s", out)
			}
		})
	}
}

// A plan holds a foreign-key drop the engine refuses and a column drop that
// needs consent. The refused drop is listed once, under what cannot be
// applied, and the unsafe changes list only the column drop that consent can
// make run. The PR comment renders the same plan the same way.
func TestOutputPlanResultListsARefusedUnsafeChangeOnce(t *testing.T) {
	output := captureStdout(func() { OutputPlanResult(refusedAndUnsafePlan(), "shop", "staging", ".", false) })
	unsafe, blocked, found := strings.Cut(output, "Cannot apply")
	require.True(t, found, "the refused change is listed as one the plan cannot apply:\n%s", output)
	assert.Contains(t, unsafe, "items: statement drops column \"legacy\" from table \"items\"")
	assert.NotContains(t, unsafe, refusedDropUnsafeReason, "the refused drop is not offered for consent")
	assert.Equal(t, 1, strings.Count(output, refusedDropCause), "the refused drop is listed once")
	assert.Contains(t, blocked, refusedDropCause)
}

const (
	refusedDropUnsafeReason = `statement drops foreign key "orders_region_id_fkey" from table "orders"`
	refusedDropCause        = `drops foreign key "orders_region_id_fkey", which a schema file cannot declare`
	refusedDropModeReason   = `statement for table "orders" ` + refusedDropCause
)

// refusedAndUnsafePlan is a PostgreSQL plan with one refused unsafe change and
// one unsafe change that consent can make run.
func refusedAndUnsafePlan() *apitypes.PlanResponse {
	return &apitypes.PlanResponse{
		Database:     "shop",
		DatabaseType: "postgres",
		Engine:       "postgres",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{
			{TableName: "orders", DDL: "ALTER TABLE public.orders DROP CONSTRAINT orders_region_id_fkey", ChangeType: "alter",
				IsUnsafe: true, UnsafeReason: refusedDropUnsafeReason, ExecutionMode: "blocked", ModeReason: refusedDropModeReason},
			{TableName: "items", DDL: "ALTER TABLE public.items DROP COLUMN legacy", ChangeType: "alter",
				IsUnsafe: true, UnsafeReason: `statement drops column "legacy" from table "items"`},
		}}},
	}
}

// The CLI plan prints the engine's notes about a change beneath its DDL, in
// the words the plan comment uses, outside the SQL (UX-10): an ℹ️ line, with
// each detail as a bullet beneath its text.
func TestWriteSQLChangesPrintsNotes(t *testing.T) {
	changes := []templates.DDLChange{{
		ChangeType: "ALTER", TableName: "events",
		DDL: "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events (name)",
		Notes: []string{
			"Rebuilds invalid index `public.events_name_key`:\n" +
				"Once no build is running on it, the apply drops the invalid copy and builds it again.",
		},
	}}
	output := stripAnsi(captureStdout(func() {
		templates.WriteSQLChanges(changes, schema.DialectPostgres)
	}))

	assert.Contains(t, output, "     ~ events\n       CREATE UNIQUE INDEX CONCURRENTLY events_name_key\n           ON public.events USING btree (name);\n       "+glyph.Info+" Rebuilds invalid index `public.events_name_key`:\n"+
		"          - Once no build is running on it, the apply drops the invalid copy and builds it again.\n")
}

// Two environments that run the same DDL but note different things about it
// render apart, so neither is shown under the other's note.
func TestPlanFingerprint_NotesSetPlansApart(t *testing.T) {
	change := func(notes ...string) *apitypes.TableChangeResponse {
		return &apitypes.TableChangeResponse{
			DDL: "CREATE INDEX CONCURRENTLY events_name_idx ON public.events (name)", ChangeType: "ALTER", TableName: "events",
			Notes: notes,
		}
	}
	assert.NotEqual(t, planFingerprint(planWithTables(change())), planFingerprint(planWithTables(change("rebuilds invalid index"))))
	assert.Equal(t, planFingerprint(planWithTables(change("rebuilds invalid index"))), planFingerprint(planWithTables(change("rebuilds invalid index"))))
}
