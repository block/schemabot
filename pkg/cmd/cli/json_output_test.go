package cli

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
)

// An apply or rollback run with -o json writes one JSON value on stdout,
// whatever happens: the JSON error when a freeze refuses it, the new apply
// when it is submitted, and the outcome when there is nothing to change. The
// plan, the lock lines and the progress notes go to stderr, where the person
// at the terminal still reads them. A freeze refusal carries its blockers and
// the override request SchemaBot recorded as fields, so a script acts on them
// without parsing the message.
func TestApplyAndRollbackJSONOutputIsOneJSONValue(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("SCHEMABOT_PROFILE", "")
	t.Setenv("SCHEMABOT_TOKEN", "fictional-json-output-test")
	schemaDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(schemaDir, "schemabot.yaml"), []byte("database: testdb\ntype: mysql\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(schemaDir, "users.sql"), []byte("CREATE TABLE `users` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"), 0o644))

	endsAt := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	blockers := []apitypes.ChangeGateBlocker{
		{Gate: "freeze", ID: "freeze-abc", Reason: "SEV-1234 payments latency"},
		{Gate: "freeze", ID: "freeze-def", Reason: "holiday freeze", EndsAt: &endsAt},
	}
	refusal := apitypes.ErrorResponse{
		Error:           "production is frozen",
		ErrorCode:       apitypes.ErrCodeChangeGateRefused,
		Blockers:        blockers,
		OverrideRequest: &apitypes.FreezeOverrideRequest{ID: "ovr-123"},
	}
	withChanges := apitypes.PlanResponse{PlanID: "plan-example-1", Engine: "mysql", Database: "testdb", DatabaseType: "mysql", Environment: "production",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "testdb", TableChanges: []*apitypes.TableChangeResponse{
			{TableName: "users", ChangeType: "CREATE", DDL: "CREATE TABLE users (id BIGINT PRIMARY KEY)"},
		}}}}
	noChanges := apitypes.PlanResponse{PlanID: "plan-example-2", Engine: "mysql", Database: "testdb", DatabaseType: "mysql", Environment: "production"}
	keeps := noChanges
	keeps.RollbackKeeps = []*apitypes.RollbackKeptChange{{Namespace: "testdb", Name: "order_status", DDL: "ALTER TYPE order_status ADD VALUE 'paid'", Label: "'paid'"}}
	keeps.RollbackKeepsPlanID = "plan-example-1"
	keeps.RollbackLeavesAlone = []*apitypes.RollbackLeftTable{{Namespace: "testdb", Name: "audit_log"}}

	refused := func(t *testing.T, stdout string) {
		var failure jsonError
		decodeOnlyJSONValue(t, stdout, &failure)
		assert.Equal(t, apitypes.ErrCodeChangeGateRefused, failure.Error.Code)
		assert.Contains(t, failure.Error.Message, "production is frozen. This change did not start.")
		assert.Equal(t, blockers, failure.Error.Blockers)
		require.NotNil(t, failure.Error.OverrideRequest)
		assert.Equal(t, "ovr-123", failure.Error.OverrideRequest.ID)
	}

	for name, tc := range map[string]struct {
		args       []string
		plan       apitypes.PlanResponse
		apply      func(w http.ResponseWriter)
		wantStatus int
		check      func(t *testing.T, stdout string)
		wantStderr []string
	}{
		"apply refused by a freeze": {
			args: []string{"apply", "-s", schemaDir, "-e", "production", "-y", "-o", "json", "--override", "SEV-1234"},
			plan: withChanges,
			apply: func(w http.ResponseWriter) {
				w.WriteHeader(http.StatusConflict)
				assert.NoError(t, json.NewEncoder(w).Encode(refusal))
			},
			wantStatus: 1,
			check:      refused,
			wantStderr: []string{"users", "Lock acquired for testdb", "Applying changes..."},
		},
		"rollback refused by a freeze": {
			args: []string{"rollback", "apply-example-90", "-e", "production", "-y", "-o", "json"},
			plan: withChanges,
			apply: func(w http.ResponseWriter) {
				w.WriteHeader(http.StatusConflict)
				assert.NoError(t, json.NewEncoder(w).Encode(refusal))
			},
			wantStatus: 1,
			check:      refused,
			wantStderr: []string{"users", "Lock acquired for testdb", "Applying rollback..."},
		},
		"apply submitted without a watch": {
			args: []string{"apply", "-s", schemaDir, "-e", "production", "-y", "-o", "json", "--no-watch"},
			plan: withChanges,
			apply: func(w http.ResponseWriter) {
				assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ApplyResponse{Accepted: true, ApplyID: "apply-example-91"}))
			},
			check: func(t *testing.T, stdout string) {
				var submitted map[string]string
				decodeOnlyJSONValue(t, stdout, &submitted)
				assert.Equal(t, map[string]string{"apply_id": "apply-example-91", "database": "testdb", "environment": "production"}, submitted)
			},
			wantStderr: []string{"users", "Lock acquired for testdb", "Applying changes..."},
		},
		"apply with nothing to change": {
			args: []string{"apply", "-s", schemaDir, "-e", "production", "-y", "-o", "json"},
			plan: noChanges,
			check: func(t *testing.T, stdout string) {
				var answer map[string]string
				decodeOnlyJSONValue(t, stdout, &answer)
				assert.Equal(t, map[string]string{"database": "testdb", "environment": "production", "outcome": "no_change"}, answer)
			},
			wantStderr: []string{"No changes. Your schema is up-to-date."},
		},
		"rollback with nothing to change": {
			args: []string{"rollback", "apply-example-90", "-e", "production", "-y", "-o", "json"},
			plan: noChanges,
			check: func(t *testing.T, stdout string) {
				var answer map[string]string
				decodeOnlyJSONValue(t, stdout, &answer)
				assert.Equal(t, map[string]string{"database": "testdb", "environment": "production", "outcome": "no_change"}, answer)
			},
			wantStderr: []string{"No changes. Schema is already at the original state."},
		},
		"rollback that keeps changes and has nothing else to run": {
			args: []string{"rollback", "apply-example-90", "-e", "production", "-y", "-o", "json"},
			plan: keeps,
			check: func(t *testing.T, stdout string) {
				var answer struct {
					Database            string                         `json:"database"`
					Environment         string                         `json:"environment"`
					Outcome             string                         `json:"outcome"`
					RollbackKeeps       []*apitypes.RollbackKeptChange `json:"rollback_keeps"`
					RollbackKeepsPlanID string                         `json:"rollback_keeps_plan_id"`
					RollbackLeavesAlone []*apitypes.RollbackLeftTable  `json:"rollback_leaves_alone"`
				}
				decodeOnlyJSONValue(t, stdout, &answer)
				assert.Equal(t, "testdb", answer.Database)
				assert.Equal(t, "production", answer.Environment)
				assert.Equal(t, "no_change", answer.Outcome)
				assert.Equal(t, keeps.RollbackKeeps, answer.RollbackKeeps)
				assert.Equal(t, "plan-example-1", answer.RollbackKeepsPlanID)
				assert.Equal(t, keeps.RollbackLeavesAlone, answer.RollbackLeavesAlone)
			},
			wantStderr: []string{presentation.RollbackNothingElse},
		},
	} {
		t.Run(name, func(t *testing.T) {
			endpoint := fakeApplyServer(t, tc.plan, tc.apply)

			stdout, stderr, status := runMain(t, append(tc.args, "--endpoint", endpoint)...)

			assert.Equal(t, tc.wantStatus, status, "stdout: %s\nstderr: %s", stdout, stderr)
			tc.check(t, stdout)
			for _, want := range tc.wantStderr {
				assert.Contains(t, stderr, want)
			}
		})
	}
}

// The database lock is held by a pull request, not by the person running the
// CLI. An apply or rollback run with -o json is refused with one JSON error
// carrying the code database_locked and the lock that refused it, whether the
// CLI saw the lock when it checked or only when its acquire lost a race for it,
// so a script tells a lock refusal from any other failure and learns who holds
// the database. The lock box still reaches the person at the terminal on stderr.
func TestApplyAndRollbackJSONLockRefusalNamesTheHolder(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("SCHEMABOT_PROFILE", "")
	t.Setenv("SCHEMABOT_TOKEN", "fictional-json-output-test")
	schemaDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(schemaDir, "schemabot.yaml"), []byte("database: testdb\ntype: mysql\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(schemaDir, "users.sql"), []byte("CREATE TABLE `users` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"), 0o644))
	plan := apitypes.PlanResponse{PlanID: "plan-example-1", Engine: "mysql", Database: "testdb", DatabaseType: "mysql", Environment: "production",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "testdb", TableChanges: []*apitypes.TableChangeResponse{
			{TableName: "users", ChangeType: "CREATE", DDL: "CREATE TABLE users (id BIGINT PRIMARY KEY)"},
		}}}}
	held := `{"id":7,"database":"testdb","database_type":"mysql","owner":"github:octo/shop#42","repository":"octo/shop","pull_request":42}`

	for name, tc := range map[string]struct {
		args        []string
		heldAtCheck bool
	}{
		"apply that finds the lock held":        {args: []string{"apply", "-s", schemaDir, "-e", "production", "-y", "-o", "json"}, heldAtCheck: true},
		"apply whose acquire loses the lock":    {args: []string{"apply", "-s", schemaDir, "-e", "production", "-y", "-o", "json"}},
		"rollback that finds the lock held":     {args: []string{"rollback", "apply-example-90", "-e", "production", "-y", "-o", "json"}, heldAtCheck: true},
		"rollback whose acquire loses the lock": {args: []string{"rollback", "apply-example-90", "-e", "production", "-y", "-o", "json"}},
	} {
		t.Run(name, func(t *testing.T) {
			endpoint := fakeLockedServer(t, plan, held, tc.heldAtCheck)

			stdout, stderr, status := runMain(t, append(tc.args, "--endpoint", endpoint)...)

			assert.Equal(t, 1, status, "stdout: %s\nstderr: %s", stdout, stderr)
			var failure struct {
				Error struct {
					Code        string          `json:"code"`
					Message     string          `json:"message"`
					CurrentLock json.RawMessage `json:"current_lock"`
				} `json:"error"`
			}
			decodeOnlyJSONValue(t, stdout, &failure)
			assert.Equal(t, apitypes.ErrCodeDatabaseLocked, failure.Error.Code)
			assert.Contains(t, failure.Error.Message, "is locked by another owner. Wait for their schema change to finish, or ask them to release the lock with `schemabot unlock -d ")
			assert.JSONEq(t, held, string(failure.Error.CurrentLock))
			assert.Contains(t, stderr, "Apply blocked: database locked")
			assert.Contains(t, stderr, "octo/shop#42")
		})
	}
}

// fakeLockedServer answers an apply or rollback of plan on a database whose
// lock another owner holds: every acquire is refused naming held, and a lock
// check sees held only when heldAtCheck is set, as when the lock was taken
// between the check and the acquire.
func fakeLockedServer(t *testing.T, plan apitypes.PlanResponse, held string, heldAtCheck bool) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var body string
		switch line := r.Method + " " + r.URL.Path; {
		case line == "POST /api/plan" || line == "POST /api/rollback/plan":
			assert.NoError(t, json.NewEncoder(w).Encode(plan))
			return
		case line == "GET /api/status":
			body = `{}`
		case line == "GET /api/locks/testdb/mysql" && heldAtCheck:
			body = `{"lock":` + held + `}`
		case line == "GET /api/locks/testdb/mysql":
			body = `{"lock":null}`
		case line == "POST /api/locks/acquire":
			w.WriteHeader(http.StatusConflict)
			body = `{"error":"lock is already held by another owner","error_code":"database_locked","current_lock":` + held + `}`
		default:
			assert.Fail(t, "unexpected request", line)
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		_, err := w.Write([]byte(body))
		assert.NoError(t, err)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// decodeOnlyJSONValue decodes stdout into v and fails unless stdout holds that
// one JSON value and nothing else.
func decodeOnlyJSONValue(t *testing.T, stdout string, v any) {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(stdout))
	require.NoError(t, decoder.Decode(v), "stdout is not JSON: %q", stdout)
	_, err := decoder.Token()
	require.ErrorIs(t, err, io.EOF, "stdout holds more than one JSON value: %q", stdout)
}

// fakeApplyServer answers the requests an auto-approved apply or rollback of
// plan sends, with apply answering its POST /api/apply.
func fakeApplyServer(t *testing.T, plan apitypes.PlanResponse, apply func(w http.ResponseWriter)) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch line := r.Method + " " + r.URL.Path; {
		case line == "POST /api/plan" || line == "POST /api/rollback/plan":
			assert.NoError(t, json.NewEncoder(w).Encode(plan))
		case line == "GET /api/status":
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.StatusResponse{}))
		case line == "GET /api/locks/testdb/mysql":
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"lock": nil}))
		case line == "POST /api/locks/acquire":
			_, err := w.Write([]byte(`{"lock":{"id":7,"database":"testdb","database_type":"mysql"},"created":true}`))
			assert.NoError(t, err)
		case line == "POST /api/apply":
			apply(w)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/locks"):
			_, err := w.Write([]byte(`{}`))
			assert.NoError(t, err)
		default:
			assert.Fail(t, "unexpected request", line)
			http.Error(w, "unexpected request", http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// runMain runs args the way Main does: it parses them, runs the command, and
// reports its failure. It returns what reached stdout and stderr, and the
// status the process would exit with.
func runMain(t *testing.T, args ...string) (stdout, stderr string, status int) {
	t.Helper()
	var cli CLI
	parser, err := kong.New(&cli, kong.Writers(io.Discard, io.Discard), kong.Vars{"cli_name": "schemabot"})
	require.NoError(t, err)
	ctx, err := parser.Parse(args)
	require.NoError(t, err)
	ctx.BindTo(t.Context(), (*context.Context)(nil))

	stdoutRead, stdoutWrite, err := os.Pipe()
	require.NoError(t, err)
	stderrRead, stderrWrite, err := os.Pipe()
	require.NoError(t, err)
	stdoutText, stderrText := readAllAsync(stdoutRead), readAllAsync(stderrRead)
	originalStdout, originalStderr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = stdoutWrite, stderrWrite
	func() {
		defer func() { os.Stdout, os.Stderr = originalStdout, originalStderr }()
		status = reportCommandFailure(os.Stdout, ctx, ctx.Run(&cli.Globals))
	}()
	require.NoError(t, stdoutWrite.Close())
	require.NoError(t, stderrWrite.Close())
	return <-stdoutText, <-stderrText, status
}

// readAllAsync reads r to its end in the background, so a command that writes
// more than a pipe holds never blocks, and closes it.
func readAllAsync(r *os.File) <-chan string {
	text := make(chan string, 1)
	go func() {
		data, err := io.ReadAll(r)
		if err != nil {
			data = append(data, []byte("\nread error: "+err.Error())...)
		}
		if err := r.Close(); err != nil {
			data = append(data, []byte("\nclose error: "+err.Error())...)
		}
		text <- string(data)
	}()
	return text
}
